"""The switch of conversation threads to their Postgres heads, on a Postgres database of its
own beside the test ClickHouse: writes of different fields keep both and never bring back
a deleted head, the titler's guarded write loses to a concurrent write and rolls back once
the turns it read are gone, an erasure's census waits for a title in flight in every
scope, the boot copy walks ClickHouse's live rows once across processes booting together,
erasure steps refuse while it runs, the retention walk deletes only heads past their
window whose turns are gone, the reconcile's rebuild writes the projected heads alone, and
the undo's left-titled scan takes a thread whose publication is still pending
(server/knowledge/app/thread_heads.py, conversation_titler.py, threads_boot.py,
thread_retention.py, thread_rebuild.py, conversation_undo.py)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import ch, pg
from server.core.errors import ValidationError
from server.erasure.store import steps_pg
from server.knowledge.api.models_conversations import ConversationUpdateInput
from server.knowledge.app import (
    thread_heads,
    thread_rebuild,
    thread_retention,
    threads_boot,
)
from server.knowledge.app.conversations import handle_conversation_update
from server.knowledge.domain.conversations import THREAD_PUBLISH_KIND, TITLE_REFUSED
from server.knowledge.store import conversation_batches, pg_threads, thread_turns
from server.knowledge.store.conversations import TITLED_ROW
from server.knowledge.workers import conversation_titler as titler
from server.settings import settings
from server.workers import pass_context
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio


async def _stores(monkeypatch: pytest.MonkeyPatch, *, copied: bool) -> AsyncIterator[str]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    async with own_database(threads_copied=copied) as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        client = ch.get_client()
        await client.connect()
        try:
            yield dsn
        finally:
            await client.disconnect()
            await pg.close_pool()


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async for dsn in _stores(monkeypatch, copied=True):
        yield dsn


@pytest.fixture
async def uncopied(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    """As `stores`, on a database whose copy of the thread rows has not run."""
    async for dsn in _stores(monkeypatch, copied=False):
        yield dsn


async def _create(org: str, thread_id: str = "t", **over: Any) -> pg_threads.Head:
    fields: dict[str, Any] = {
        "agent": "a",
        "title": "",
        "metadata": "{}",
        "run_id": "-",
        "user_id": "u",
        **over,
    }
    return await pg_threads.create(org, "n", thread_id, **fields)


async def _turn(org: str, thread_id: str, *, user_id: str = "u", **over: Any) -> None:
    row = {
        "org": org,
        "namespace": "n",
        "agent": "a",
        "thread_id": thread_id,
        "msg_id": uuid.uuid4().hex,
        "role": "user",
        "content": f"a turn of {thread_id}",
        "user_id": user_id,
        "ts": datetime.now(UTC).replace(tzinfo=None),
        **over,
    }
    await ch.get_client().insert("loom.conversations", [row])


async def _thread_jobs(org: str) -> list[dict[str, Any]]:
    rows = await pg.fetch(
        "SELECT state, payload FROM loom.jobs WHERE org = $1 AND kind = $2",
        org,
        THREAD_PUBLISH_KIND,
    )
    return [dict(r) for r in rows]


# --- the request path -------------------------------------------------------------------


async def test_two_concurrent_updates_of_different_fields_keep_both(stores: str) -> None:
    """Fails on main, where each update re-inserts the whole row it read."""
    org = unique_org("threads")
    await _create(org)
    ident = {"org": org, "namespace": "n", "agent": "a", "thread_id": "t"}
    await asyncio.gather(
        handle_conversation_update(ConversationUpdateInput(**ident, title="a title")),
        handle_conversation_update(ConversationUpdateInput(**ident, metadata={"k": 1})),
    )
    row = await thread_heads.fetch_thread(org, "n", None, "t")
    assert row is not None and row["title"] == "a title" and json.loads(row["metadata"]) == {"k": 1}


async def test_an_update_after_the_threads_erasure_brings_nothing_back(stores: str) -> None:
    """Fails on main, where an update that read the row before the delete re-inserts it."""
    org = unique_org("threads")
    await _create(org, title="a title")
    await steps_pg.delete_pg_threads_by_session(org, "n", "t")
    ident = {"org": org, "namespace": "n", "agent": "a", "thread_id": "t"}
    out = await handle_conversation_update(ConversationUpdateInput(**ident, title="later"))
    assert not out.updated
    assert await thread_heads.fetch_thread(org, "n", None, "t") is None


# --- the titler -------------------------------------------------------------------------


def _candidate(org: str, thread_id: str = "t") -> dict[str, Any]:
    return {
        "org": org,
        "namespace": "n",
        "thread_id": thread_id,
        "agent": "a",
        "n": 5,
        "created_at": datetime(2026, 1, 1, 0, 0, 0, 500),
    }


async def test_a_title_racing_an_update_keeps_the_update(stores: str) -> None:
    """Fails on main, whose titler re-inserts the row it read before the model call."""
    org = unique_org("threads")
    read = await _create(org)
    await _turn(org, "t")
    ident = {"org": org, "namespace": "n", "agent": "a", "thread_id": "t"}
    await handle_conversation_update(
        ConversationUpdateInput(**ident, title="mine", metadata={"k": 1}, run_id="r")
    )
    assert not await titler._store_head_title(
        _candidate(org), read, "u", "u", "the model's", refused=False
    )
    head = await pg_threads.fetch_head(org, "n", "t")
    assert head is not None and (head.title, head.metadata, head.run_id) == (
        "mine",
        '{"k": 1}',
        "r",
    )


async def test_a_title_whose_turns_went_rolls_back(stores: str) -> None:
    """Fails on main, whose title write commits after the turns' delete: the title of the
    erased turns comes back."""
    org = unique_org("threads")
    assert not await titler._store_head_title(
        _candidate(org), None, "u", "u", "a title", refused=False
    )
    assert await pg_threads.fetch_head(org, "n", "t") is None and await _thread_jobs(org) == []
    await _turn(org, "t", user_id="other")
    # A turn of another user does not keep a title written from the user's turns.
    assert not await titler._store_head_title(
        _candidate(org), None, "u", "u", "a title", refused=False
    )
    await _turn(org, "t")
    assert await titler._store_head_title(_candidate(org), None, "u", "u", "a title", refused=False)
    head = await pg_threads.fetch_head(org, "n", "t")
    assert head is not None and head.user_id == "u" and head.title == "a title" and head.projected
    assert head.created_at == datetime(2026, 1, 1, tzinfo=UTC)
    assert [j["payload"]["users"] for j in await _thread_jobs(org)] == [{"u": {}}]
    # The user's erasure takes the head the titler wrote from their turns.
    await steps_pg.delete_pg_threads_by_user(org, "u")
    assert await pg_threads.fetch_head(org, "n", "t") is None


@pytest.mark.parametrize("scope", ["namespace", "user_id", "session"])
async def test_a_census_waits_for_a_title_in_flight_and_counts_its_head(
    stores: str, monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    """Fails without the census's locks: the title commits after a count that saw none."""
    org = unique_org("threads")
    await _turn(org, "t")
    reading, release = asyncio.Event(), asyncio.Event()
    live = thread_turns.has_live_turn

    async def slow(*a: Any, **k: Any) -> bool:
        reading.set()
        await release.wait()
        return await live(*a, **k)

    monkeypatch.setattr(thread_turns, "has_live_turn", slow)
    title = asyncio.create_task(
        titler._store_head_title(_candidate(org), None, "u", "u", "a title", refused=False)
    )
    await reading.wait()
    value = {
        "namespace": "n",
        "user_id": "u",
        "session": json.dumps({"namespace": "n", "session_id": "t"}),
    }[scope]
    count = asyncio.create_task(steps_pg.pg_residue(org, scope, value))
    await asyncio.sleep(0.5)
    assert not count.done()
    release.set()
    assert await title
    assert (await count)["pg:loom.conversation_threads"] == 1


# --- the boot copy ----------------------------------------------------------------------


_COLUMNS = (
    "org, namespace, thread_id, agent, title, metadata, run_id, user_id, created_at, "
    "updated_at, projected"
)


def _ch_row(org: str, thread_id: str, **over: Any) -> dict[str, Any]:
    at = datetime(2026, 3, 4, 5, 6, 7)
    return {
        "org": org,
        "namespace": "n",
        "agent": "a",
        "thread_id": thread_id,
        "title": "",
        "metadata": "{}",
        "run_id": "-",
        "user_id": "u",
        "created_at": at,
        "updated_at": at,
        "tombstoned_at": None,
        **over,
    }


async def _ch_rows(*rows: dict[str, Any]) -> None:
    await ch.get_client().insert("loom.conversation_threads", list(rows))


async def _heads(org: str) -> dict[str, tuple[Any, ...]]:
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_threads WHERE org = $1 ORDER BY thread_id",
        org,
    )
    return {r["thread_id"]: tuple(r)[3:] for r in rows}


async def _walk_from(org: str) -> None:
    """Start the copy's walk at `org`'s first key, not ended: the test ClickHouse holds
    other tests' rows before it, which a walk from the first key would read too."""
    await pg.execute(
        "INSERT INTO loom.threads_backfill AS b (id, walk_started, walk_org) "
        "VALUES (true, now(), $1) ON CONFLICT (id) DO UPDATE SET copied_through = NULL, "
        "walk_started = now(), walk_org = $1, walk_namespace = '', walk_thread = ''",
        json.dumps(org),
    )


async def test_the_copy_takes_each_live_row_once_and_leaves_what_postgres_cannot_store(
    uncopied: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("threads")
    at = datetime(2026, 3, 4, 5, 6, 7)
    await _ch_rows(
        _ch_row(org, "t1", title="a title"),
        _ch_row(org, "t2", run_id="r"),
        _ch_row(org, "t3"),
        # A key Postgres cannot store, then one past the btree entry limit, each the last
        # row of its page: no row of the page is lost and the walk goes past it.
        _ch_row(org, "t3\x00"),
        _ch_row(org, "t4", tombstoned_at=at),
        _ch_row(org, "t5", metadata='{"k": "a\x00b"}'),
        _ch_row(org, "t5" + secrets.token_urlsafe(2880)),
        _ch_row(org, "t6", user_id="u\x00"),
        # Created again: the newer version sits in another month's partition.
        _ch_row(org, "t7", title="old"),
        _ch_row(
            org,
            "t7",
            title="new",
            created_at=at + timedelta(days=40),
            updated_at=at + timedelta(days=40),
        ),
    )
    monkeypatch.setattr(threads_boot, "PAGE_ROWS", 2)
    await _walk_from(org)
    copied = await threads_boot.copy_at_boot(ch.get_client())
    assert copied.skipped >= 4 and await pg_threads.copy_ended()
    heads = await _heads(org)
    aware = at.replace(tzinfo=UTC)
    assert heads["t1"] == ("a", "a title", "{}", "-", "u", aware, aware, True)
    assert heads["t2"][3] == "r" and heads["t2"][-1] is True
    # A row with the defaults holds only what a removal version leaves: not projected.
    assert heads["t3"][-1] is False
    assert sorted(heads) == ["t1", "t2", "t3", "t7"] and heads["t7"][1] == "new"
    # Ended: no later boot walks.
    assert await threads_boot.copy_at_boot(ch.get_client()) == threads_boot.Copied()


async def test_a_copy_cut_short_goes_on_from_its_position(
    uncopied: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("threads")
    await _ch_rows(*[_ch_row(org, f"t{i}", title=f"title {i}") for i in range(5)])
    monkeypatch.setattr(threads_boot, "PAGE_ROWS", 2)
    page = thread_turns.copy_page
    calls: list[int] = []

    async def cut(*a: Any, **k: Any) -> list[dict[str, Any]]:
        calls.append(1)
        if len(calls) == 2:
            raise ConnectionResetError("ClickHouse went away")
        return await page(*a, **k)

    monkeypatch.setattr(thread_turns, "copy_page", cut)
    await _walk_from(org)
    with pytest.raises(ConnectionResetError):
        await threads_boot.walk(ch.get_client())
    assert 0 < len(await _heads(org)) < 5 and not await pg_threads.copy_ended()
    await threads_boot.walk(ch.get_client())
    assert sorted(await _heads(org)) == [f"t{i}" for i in range(5)]


async def test_a_copy_page_reads_only_the_granules_past_its_key(uncopied: str) -> None:
    """Fails with the key compared as a tuple, which ClickHouse's primary index does not
    prune: every page read the whole table."""
    org = unique_org("threads")
    client = ch.get_client()
    await client.execute(
        "INSERT INTO loom.conversation_threads (org, namespace, agent, thread_id) "
        "SELECT {org:String}, 'n', 'a', concat('t', leftPad(toString(number), 6, '0')) "
        "FROM numbers(30000)",
        params={"org": org},
    )
    sent: list[tuple[str, dict[str, Any]]] = []

    class Recorder:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[Any]:
            sent.append((sql, params))
            return []

    await thread_turns.copy_page((org, "n", "t029990"), 5, ch=Recorder())  # type: ignore[arg-type]
    sql, params = sent[0]
    plan = "\n".join(
        str(next(iter(r.values())))
        for r in await client.query_all(f"EXPLAIN indexes = 1 {sql}", params=params)
    )
    primary = plan[plan.index("PrimaryKey") :]
    kept, total = map(int, re.search(r"Granules: (\d+)/(\d+)", primary).groups())  # type: ignore[union-attr]
    assert kept < total


async def test_a_key_at_the_bound_is_stored_and_published_and_one_past_it_is_refused(
    stores: str,
) -> None:
    """Fails without the bound: a longer key raised Postgres's index row size error."""
    org = unique_org("threads")
    room = pg_threads._KEY_MAX_BYTES - len(org) - len(json.dumps(["n", "", "u"]))
    # Random text, which Postgres cannot compress inside the index entry.
    thread_id = secrets.token_urlsafe(room)[:room]
    assert not pg_threads.key_too_long(org, "n", thread_id, "u")
    head = await _create(org, thread_id, title="a title")
    assert head.projected and len(await _thread_jobs(org)) == 1
    with pytest.raises(ValidationError) as caught:
        await _create(org, thread_id + "x", title="a title")
    assert caught.value.extra["field"] == "thread_id"


async def test_processes_booting_together_share_the_walk_without_a_deadlock(
    uncopied: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails with pages that lock the walk row FOR SHARE and then update it: 40P01."""
    org = unique_org("threads")
    await _ch_rows(*[_ch_row(org, f"t{i:02}", title="x") for i in range(12)])
    monkeypatch.setattr(threads_boot, "PAGE_ROWS", 3)
    for _ in range(4):
        await _walk_from(org)
        walks = await asyncio.gather(*(threads_boot.walk(ch.get_client()) for _ in range(3)))
        assert sum(w.pages for w in walks) >= 4
        assert len(await _heads(org)) == 12


async def test_erasure_steps_wait_for_a_page_and_refuse_until_the_copy_ends(
    uncopied: str,
) -> None:
    org = unique_org("threads")
    with pytest.raises(steps_pg.ThreadsCopyOpen):
        await steps_pg.delete_pg_threads_by_namespace(org, "n")
    with pytest.raises(steps_pg.ThreadsCopyOpen):
        await steps_pg.delete_pg_threads_by_session(org, "n", "t")
    # A page in flight holds the walk row, and its end is not committed: the step reads the
    # row as it stands, waits for no page, and refuses.
    async with pg.dedicated() as conn, conn.transaction():
        assert await pg_threads.lock_walk(conn) is not None
        await pg_threads.end_walk(conn)
        with pytest.raises(steps_pg.ThreadsCopyOpen):
            await asyncio.wait_for(steps_pg.delete_pg_threads_by_user(org, "u"), 5)
    assert await steps_pg.delete_pg_threads_by_user(org, "u") == 0
    # A page that finds the end rolls back.
    assert await threads_boot.walk(ch.get_client()) == threads_boot.Copied()


async def test_a_restarted_walk_takes_clickhouses_newer_version(
    uncopied: str,
) -> None:
    org = unique_org("threads")
    at = datetime(2026, 3, 4, 5, 6, 7)
    await _ch_rows(_ch_row(org, "t", title="older"))
    await threads_boot.walk(ch.get_client())
    later = at + timedelta(seconds=5)
    await _ch_rows(_ch_row(org, "t", title="newer", updated_at=later))
    await pg_threads.restart_walk()
    assert await pg_threads.copy_ended()  # ended: nothing restarts
    await pg.execute(
        "UPDATE loom.threads_backfill SET copied_through = NULL, walk_org = $1, "
        "walk_namespace = $2, walk_thread = $3",
        json.dumps(org),
        json.dumps("n"),
        json.dumps("t"),
    )
    await pg_threads.restart_walk()
    assert await pg.fetchval("SELECT walk_org FROM loom.threads_backfill") == ""
    await _walk_from(org)
    await threads_boot.walk(ch.get_client())
    assert (await _heads(org))["t"][1] == "newer"


# --- retention --------------------------------------------------------------------------


async def _age(org: str, thread_id: str, days: int) -> None:
    await pg.execute(
        "UPDATE loom.conversation_threads SET created_at = created_at - make_interval(days => $3), "
        "updated_at = updated_at - make_interval(days => $3) WHERE org = $1 AND thread_id = $2",
        org,
        thread_id,
        days,
    )


async def test_retention_deletes_heads_past_their_window_whose_turns_are_gone(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails on main, which keeps a thread's row for good."""
    org = unique_org("threads")
    await _create(org, "gone", title="a title")
    await _create(org, "plain")
    await _create(org, "live", title="a title")
    await _create(org, "young", title="a title")
    for thread_id in ("gone", "plain", "live"):
        await _age(org, thread_id, 3)
    await _turn(org, "live")
    await pg.execute("DELETE FROM loom.jobs WHERE org = $1", org)
    monkeypatch.setattr(settings, "retention_conversations_days", 2)
    pass_context.begin("knowledge_pg_retention_sweep")
    out = await thread_retention.walk(ch.get_client(), batch=2, until=float("inf"))
    assert out.deleted >= 2 and not out.part_way
    assert sorted(await _heads(org)) == ["live", "young"]
    # The projected head's row leaves the projection by a removal job; the plain one had none.
    removals = await _thread_jobs(org)
    assert [j["payload"]["thread_id"] for j in removals] == ["gone"]
    assert removals[0]["payload"]["gone"]["agent"] == "a"


async def test_a_namespace_with_no_window_keeps_its_heads(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("threads")
    await _create(org, "t", title="a title")
    await _age(org, "t", 400)
    monkeypatch.setattr(settings, "retention_conversations_days", 0)
    pass_context.begin("knowledge_pg_retention_sweep")
    await thread_retention.walk(ch.get_client(), batch=10, until=float("inf"))
    assert sorted(await _heads(org)) == ["t"]


# --- the reconcile's rebuild ------------------------------------------------------------


async def test_the_rebuild_writes_the_projected_heads_alone(stores: str, ch_client: Any) -> None:
    """On a table of the test's own, created as the projection is: the rebuild exchanges
    the table it is given."""
    org = unique_org("threads")
    table = f"loom.conversation_threads_it_{uuid.uuid4().hex[:8]}"
    ch_client.command(f"CREATE TABLE {table} AS loom.conversation_threads")
    try:
        ch_client.command(f"CREATE TABLE {table}_rebuild AS loom.conversation_threads")
        await _create(org, "titled", title="a title")
        await _create(org, "plain")
        # A removal version and a row of a head the restore lost.
        stale = _ch_row(org, "lost", title="lost")
        await ch.get_client().insert(
            table, [stale, _ch_row(org, "titled", updated_at=datetime(2099, 1, 1))]
        )
        rebuilt = await thread_rebuild.rebuild(ch.get_client(), table=table)
        assert rebuilt.rows is not None and rebuilt.rows >= 1
        rows = ch_client.query(
            f"SELECT thread_id, title FROM {table} FINAL WHERE org = {{org:String}} "
            f"AND {TITLED_ROW} ORDER BY thread_id",
            parameters={"org": org, "refused": TITLE_REFUSED},
        ).result_rows
        assert rows == [("titled", "a title")]
        left = ch_client.query(
            "SELECT count() FROM system.tables WHERE database = 'loom' AND name = {t:String}",
            parameters={"t": table.removeprefix("loom.") + "_rebuild"},
        ).result_rows[0][0]
        assert left == 0
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {table} SYNC")
        ch_client.command(f"DROP TABLE IF EXISTS {table}_rebuild SYNC")


async def test_before_the_copy_ends_the_rebuild_leaves_the_table_and_restarts_it(
    uncopied: str,
) -> None:
    await pg.execute(
        "INSERT INTO loom.threads_backfill (id, walk_org) VALUES (true, $1)", json.dumps("o")
    )
    rebuilt = await thread_rebuild.rebuild(ch.get_client(), table="loom.no_such_table")
    assert rebuilt.rows is None
    row = await pg.fetchrow("SELECT copied_through, walk_org FROM loom.threads_backfill")
    assert row["copied_through"] is None and row["walk_org"] == ""


# --- conversation.undo_import -----------------------------------------------------------


async def test_the_left_titled_scan_takes_a_thread_whose_publication_is_pending(
    stores: str,
) -> None:
    org = unique_org("threads")
    batch = "imp_" + uuid.uuid4().hex[:16]
    tombstoned = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    for thread_id in ("titled", "pending", "neither"):
        await _turn(
            org,
            thread_id,
            writer="w",
            metadata=json.dumps({"import_batch": batch}),
            tombstoned_at=tombstoned,
        )
    await _ch_rows(_ch_row(org, "titled", title="a title"))
    head = await _create(org, "pending", title="a title")
    pending = await pg_threads.pending_threads(org, "n", limit=10)
    assert pending == ["pending"] and head.projected
    found = await conversation_batches.left_titled_or_pending(
        org, "n", ["w"], batch, pending=pending, after="", threads=10
    )
    assert found == ["pending", "titled"]
    after = await conversation_batches.left_titled_or_pending(
        org, "n", ["w"], batch, pending=pending, after="pending", threads=10
    )
    assert after == ["titled"]
    blanked = await pg_threads.untitle(org, "n", found)
    assert [h.thread_id for h in blanked] == ["pending"]
