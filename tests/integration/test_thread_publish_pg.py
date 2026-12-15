"""The conversation thread heads' publication on a Postgres database of its own beside the
test ClickHouse (server/knowledge/app/thread_publish.py in the delivery pass's publish
loop): a round reaches every org's heads in a few claim statements and one insert across
months, publications landing out of order converge on the newest head, a job whose head
moved to another user sends nothing, an expired head's removal version reads as no row
until a later head of the key, a refused insert retries its jobs and fails none, an erasure
racing a publication in flight leaves no projection row in any scope, and the retention
sweep deletes only the jobs no run of may still send."""

from __future__ import annotations

import os
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import ch, jobs, pg
from server.erasure.store import steps_ledgers, steps_pg
from server.knowledge.app import thread_publish
from server.knowledge.domain.conversations import TITLE_REFUSED
from server.knowledge.store import pg_threads
from server.knowledge.store.conversations import TITLED_ROW
from server.memory.workers import pg_delivery
from server.settings import settings
from server.workers import pg_publish_jobs as loop
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

_COLUMNS = (
    "org, namespace, thread_id, agent, title, metadata, run_id, user_id, created_at, updated_at"
)


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(loop, "_partitions", {})
        monkeypatch.setattr(loop, "_after", {})
        client = ch.get_client()
        await client.connect()
        try:
            yield dsn
        finally:
            await client.disconnect()
            await pg.close_pool()


async def _titled(org: str, thread_id: str, *, namespace: str = "n", user: str = "u") -> Any:
    return await pg_threads.create(
        org,
        namespace,
        thread_id,
        agent="a",
        title=f"title of {thread_id}",
        metadata='{"k": 1}',
        run_id="r",
        user_id=user,
    )


async def _publish(
    publishers: Sequence[loop.Publisher] = pg_delivery.PUBLISHERS,
) -> loop.PublishRun:
    return await loop.run(publishers, until=loop.budget_end())


def _publisher() -> loop.Publisher:
    (publisher,) = [p for p in pg_delivery.PUBLISHERS if p.kind == thread_publish.KIND]
    return publisher


def _utc(t: datetime) -> int:
    return int((t if t.tzinfo else t.replace(tzinfo=UTC)).timestamp())


async def _heads(orgs: Sequence[str]) -> dict[tuple[str, str, str], tuple[Any, ...]]:
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_threads WHERE org = ANY($1::text[])",
        list(orgs),
    )
    return {(r[0], r[1], r[2]): (*r[3:8], _utc(r[8]), _utc(r[9]), None) for r in rows}


def _projection(ch_client: Any, orgs: Sequence[str]) -> dict[tuple[str, str, str], tuple[Any, ...]]:
    rows = ch_client.query(
        f"SELECT {_COLUMNS}, tombstoned_at FROM loom.conversation_threads FINAL "
        "WHERE org IN {orgs:Array(String)} SETTINGS do_not_merge_across_partitions_select_final = 0",
        parameters={"orgs": list(orgs)},
    ).result_rows
    return {(r[0], r[1], r[2]): (*r[3:8], _utc(r[8]), _utc(r[9]), r[10]) for r in rows}


def _titled_rows(ch_client: Any, org: str) -> int:
    """The org's threads the projection's readers see: the titler's candidate scan leaves
    out, and the undo's scan takes, only rows that show the titler's work."""
    return int(
        ch_client.query(
            f"SELECT count() FROM loom.conversation_threads FINAL WHERE org = {{org:String}} "
            f"AND {TITLED_ROW}",
            parameters={"org": org, "refused": TITLE_REFUSED},
        ).result_rows[0][0]
    )


async def _claim(org: str) -> list[jobs.Job]:
    _, taken = await jobs.claim_spread(thread_publish.KIND, limit=100, lease_s=60)
    return [j for j in taken if j.org == org]


async def _read(batch: Sequence[jobs.Job]) -> list[dict[str, Any]]:
    return [row async for rows in thread_publish.publish_rows(batch, 500) for row in rows]


async def test_a_round_in_three_orgs_is_one_claim_and_one_insert_across_months(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    orgs = [unique_org("threads") for _ in range(3)]
    for n, org in enumerate(orgs):
        await _titled(org, "t1")
        await _titled(org, "t2", user="-")
        # Each org's heads in a month of their own.
        await pg.execute(
            "UPDATE loom.conversation_threads SET created_at = created_at - make_interval("
            "months => $2) WHERE org = $1",
            org,
            n * 2,
        )
    claims: list[int] = []
    fetch = pg.fetch

    async def counted(sql: str, *args: Any) -> Any:
        rows = await fetch(sql, *args)
        if sql in (jobs._SPREAD_FIRST, jobs._SPREAD_NEXT) and args[0] == thread_publish.KIND:
            claims.append(sum(r["id"] is not None for r in rows))
        return rows

    inserts: list[int] = []
    insert = loop._insert

    async def recorded(publisher: loop.Publisher, rows: list[dict[str, Any]]) -> None:
        inserts.append(len(rows))
        await insert(publisher, rows)

    monkeypatch.setattr(pg, "fetch", counted)
    monkeypatch.setattr(loop, "_insert", recorded)
    run = await _publish()
    assert (run.claimed, run.completed, run.retried) == (6, 6, 0)
    assert claims[0] == 6 and sum(claims) == 6 and inserts == [6]
    assert _projection(ch_client, orgs) == await _heads(orgs)
    months = ch_client.query(
        "SELECT uniqExact(_partition_id) FROM loom.conversation_threads "
        "WHERE org IN {orgs:Array(String)}",
        parameters={"orgs": orgs},
    ).result_rows[0][0]
    assert months == 3
    assert (await loop.backlog(_publisher(), 10)).pending == 0


async def test_publications_landing_out_of_order_converge_on_the_newest_head(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("threads")
    await _titled(org, "t")
    (first,) = await _claim(org)
    older = await _read([first])  # the run read the head, then stalled
    await pg_threads.update(org, "n", "t", "a", metadata='{"k": 2}')
    await pg_threads.update(org, "n", "t", "a", run_id="r2")  # within the same second
    run = await _publish()
    assert run.completed == 1  # the two updates folded into one job
    await ch.get_client().insert("loom.conversation_threads", older)  # lands last
    await jobs.complete_many([first])
    heads = await _heads([org])
    assert heads[org, "n", "t"][2:4] == ('{"k": 2}', "r2")
    assert _projection(ch_client, [org]) == heads


async def test_a_job_whose_head_moved_to_another_user_sends_nothing(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J_U, enqueued while the head was U's, runs after a create gave it to V. V's erasure
    cannot reach J_U (it names U), so its ClickHouse step can come between J_U's read and
    its send: J_U must not send V's title."""
    org = unique_org("threads")
    await _titled(org, "t", user="u")
    (job_u,) = await _claim(org)
    await pg_threads.create(
        org, "n", "t", agent="a", title="V's title", metadata="{}", run_id="-", user_id="v"
    )

    async def wait_out(leases: list[float]) -> None:
        return None  # no run of V's job started

    monkeypatch.setattr(pg, "wait_out", wait_out)
    rows = await _read([job_u])
    # V's erasure while J_U is held, then J_U sends what it read.
    assert await steps_pg.delete_pg_threads_by_user(org, "v") == 1
    await steps_pg.delete_pg_cell_jobs_by_user(org, "v")
    await steps_ledgers.delete_conversations_by_user(org, "v")
    await loop._insert(_publisher(), rows)
    assert await jobs.complete_many([job_u]) == 1
    assert _projection(ch_client, [org]) == {}
    assert rows == []
    assert (await steps_pg.pg_residue(org, "user", "v"))["pg:loom.conversation_threads"] == 0
    assert await pg.fetch("SELECT id FROM loom.jobs WHERE org = $1 AND state <> 'done'", org) == []


async def test_an_expired_heads_removal_reads_as_no_row_until_a_later_head(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("threads")
    await _titled(org, "t")
    # Unchanged for two days: past any retention window.
    await pg.execute(
        "UPDATE loom.conversation_threads SET created_at = created_at - interval '2 days', "
        "updated_at = updated_at - interval '2 days' WHERE org = $1",
        org,
    )
    (job,) = await _claim(org)
    late = await _read([job])  # a publication of the head's last version, landing late
    await jobs.complete_many([job])
    await ch.get_client().insert("loom.conversation_threads", late)
    assert _titled_rows(ch_client, org) == 1
    head = await pg_threads.fetch_head(org, "n", "t")
    assert head is not None
    expired = await pg_threads.expire(org, "n", [("t", head.updated_at)])
    assert [h.thread_id for h in expired] == ["t"]
    await _publish()
    await ch.get_client().insert("loom.conversation_threads", late)
    # The removal outranks the head's every version, and the readers see no row.
    assert _titled_rows(ch_client, org) == 0
    (row,) = _projection(ch_client, [org]).values()
    assert row[1:5] == ("", "{}", "-", "u") and row[6] == _utc(head.updated_at) + 1
    # A later head of the key outranks the removal.
    await _titled(org, "t")
    await _publish()
    assert _titled_rows(ch_client, org) == 1
    assert _projection(ch_client, [org]) == await _heads([org])


async def test_a_refused_insert_retries_its_jobs_and_fails_none(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("threads")
    for t in ("t1", "t2"):
        await _titled(org, t)

    async def refused(publisher: loop.Publisher, rows: list[dict[str, Any]]) -> None:
        raise ValueError("a row ClickHouse refused")

    monkeypatch.setattr(loop, "_insert", refused)
    run = await _publish()
    assert (run.claimed, run.completed, run.retried) == (2, 0, 2)
    rows = await pg.fetch(
        "SELECT state, attempts, last_error, extract(epoch FROM lease_until - now()) AS due_in "
        "FROM loom.jobs WHERE org = $1",
        org,
    )
    assert {(r["state"], r["attempts"], r["last_error"]) for r in rows} == {
        ("ready", 1, "ValueError")
    }
    assert all(0 < r["due_in"] <= settings.pg_delivery_interval_seconds for r in rows)
    backlog = await loop.backlog(_publisher(), 10)
    assert (backlog.pending, backlog.parked) == (2, 0)


@pytest.mark.parametrize("scope", ["namespace", "user", "session"])
async def test_an_erasure_racing_a_publication_in_flight_leaves_no_projection_row(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    org = unique_org("threads")
    await _titled(org, "t", user="u")
    await _titled(org, "kept", namespace="other", user="w")
    waited: list[list[float]] = []

    async def wait_out(leases: list[float]) -> None:
        waited.append(leases)

    monkeypatch.setattr(pg, "wait_out", wait_out)

    async def read_then_erase(
        batch: Sequence[jobs.Job], page: int
    ) -> AsyncIterator[list[dict[str, Any]]]:
        # The run read its heads; the erasure's Postgres steps run before it sends them.
        async for rows in thread_publish.publish_rows(batch, page):
            if scope == "session":
                await steps_pg.delete_pg_threads_by_session(org, "n", "t")
            elif scope == "user":
                await steps_pg.delete_pg_threads_by_user(org, "u")
                await steps_pg.delete_pg_cell_jobs_by_user(org, "u")
            else:
                await steps_pg.delete_pg_threads_by_namespace(org, "n")
                await steps_pg.delete_pg_cell_jobs_by_namespace(org, ["n"])
            yield rows

    publisher = loop.Publisher(thread_publish.KIND, thread_publish.PROJECTION, read_then_erase)
    run = await _publish([publisher])
    # The fenced job is left; the round completes the other.
    assert (run.claimed, run.completed) == (2, 1)
    # The step waited out the run in flight before its ClickHouse step, which removes what
    # the run sent.
    assert len(waited) == 1 and waited[0] and max(waited[0]) > 0
    assert {k[2] for k in _projection(ch_client, [org])} == {"t", "kept"}
    if scope == "session":
        await steps_ledgers.delete_conversations_by_session(org, "n", "t")
    elif scope == "user":
        await steps_ledgers.delete_conversations_by_user(org, "u")
    else:
        await steps_ledgers.delete_conversations_by_namespace(org, "n")
    assert {k[2] for k in _projection(ch_client, [org])} == {"kept"}
    assert {k[2] for k in await _heads([org])} == {"kept"}
    assert await pg.fetch("SELECT id FROM loom.jobs WHERE org = $1 AND namespace = 'n'", org) == []


async def test_the_retention_sweep_keeps_a_failed_job_and_one_a_run_may_still_send(
    stores: str,
) -> None:
    org = unique_org("threads")
    for t in ("done", "cancelled", "failed", "in_flight"):
        await _titled(org, t)
    by_thread = {j.payload["thread_id"]: j for j in await _claim(org)}
    await jobs.complete(by_thread["done"])
    assert await jobs.cancel(org, by_thread["cancelled"].id)
    await jobs.fail(by_thread["failed"], "for good")
    # Every run's lease and the insert bound past, but the one still in flight.
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() - interval '1 hour' "
        "WHERE payload->>'thread_id' <> 'in_flight'"
    )
    assert await jobs.cancel(org, by_thread["in_flight"].id)
    sweep = loop.sweep(_publisher())
    assert await sweep.due_age(None) > 0
    n, _ = await sweep.delete(10, None)
    assert n == 2
    left = await pg.fetch("SELECT payload->>'thread_id' AS t FROM loom.jobs ORDER BY 1")
    assert [r["t"] for r in left] == ["failed", "in_flight"]


async def test_a_round_of_500_thread_jobs(stores: str, ch_client: Any) -> None:
    """A full round of the kind in 50 orgs. The time it takes is printed for the record
    (`pytest -s`)."""
    orgs = [unique_org("threads") for _ in range(50)]
    for org in orgs:
        await pg.execute(
            "INSERT INTO loom.conversation_threads (org, namespace, thread_id, agent, title, "
            "user_id, created_at, updated_at, projected) SELECT $1, 'n', 't' || s, 'a', "
            "'title ' || s, 'u' || s, now(), now(), true FROM generate_series(1, 10) s",
            org,
        )
        for s in range(1, 11):
            await jobs.enqueue(
                org,
                thread_publish.KIND,
                {"thread_id": f"t{s}", "users": {f"u{s}": {}}},
                namespace="n",
            )
    started = time.monotonic()
    run = await loop.run(pg_delivery.PUBLISHERS, until=time.monotonic() + 600)
    seconds = time.monotonic() - started
    assert run.completed == 500
    assert len(_projection(ch_client, orgs)) == 500
    print(f"500 thread jobs: {seconds:.3f} s")
