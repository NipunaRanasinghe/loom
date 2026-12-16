"""Coverage watches under the Postgres authority (`loom.code_coverage_watches`,
server/code/store/pg_coverage_watches.py), on a database of the test's own (LOOM_PG_DSN):
two racing watches of one key leave one row and answer it; a watch again restarts an
undelivered watch's 30 days; unwatch deletes; the delivered mark lands once; the notify
walk reads the undelivered watches by key from a cursor, leaving out refused and deleted
orgs; a pass deletes the watches delivered over 3 days ago and the undelivered ones last
watched over 30 days ago and keeps younger ones; a namespace's erasure deletes its
watches in `pg_cell_jobs.delete`; and the first boot's step copies the undelivered
ClickHouse watches page by page, keeping a row Postgres holds already."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.code.app import watches_boot
from server.code.store import coverage_watches, pg_coverage_watches
from server.core import mode_steps, pg
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import steps_pg
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

STEP = "queue_carried:code_coverage_watches"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


def _sha(i: int) -> str:
    return f"{i:040x}"


async def _keys() -> list[tuple[str, str, str, str]]:
    rows = await pg.fetch(
        "SELECT org, namespace, commit_sha, inbox FROM loom.code_coverage_watches "
        "ORDER BY org, namespace, commit_sha, inbox"
    )
    return [tuple(r) for r in rows]


async def test_two_racing_watches_of_a_key_leave_one_row_and_answer_it(dsn: str) -> None:
    first, second = await asyncio.gather(
        pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:alice"),
        pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:bob"),
    )

    assert pg_coverage_watches.key_of(first) == pg_coverage_watches.key_of(second)
    assert first.created_by == second.created_by
    assert first.created_by in ("user:alice", "user:bob") and first.delivered_at is None
    assert first.created_at.tzinfo is None  # naive UTC, as a ClickHouse row reads
    assert await _keys() == [("o", "code-a", _sha(1), "bot")]


async def test_a_watch_again_restarts_an_undelivered_watch_s_30_days(dsn: str) -> None:
    """Watched again on day 29, a watch waits 30 days more and keeps its creator; a
    delivered watch keeps its times."""
    await pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:alice")
    delivered = await pg_coverage_watches.watch("o", "code-a", _sha(2), "bot", "user:alice")
    marked = await pg_coverage_watches.mark_delivered(delivered)
    await pg.execute(
        "UPDATE loom.code_coverage_watches SET created_at = now() - make_interval(days => 29)"
    )

    again = await pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:bob")
    kept = await pg_coverage_watches.watch("o", "code-a", _sha(2), "bot", "user:bob")

    assert again.created_by == "user:alice"
    assert naive_utc_now() - again.created_at < timedelta(minutes=5)
    assert kept.delivered_at == marked
    assert naive_utc_now() - kept.created_at > timedelta(days=28)


async def test_unwatch_deletes_and_the_delivered_mark_lands_once(dsn: str) -> None:
    watch = await pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:alice")

    marked = await pg_coverage_watches.mark_delivered(watch)
    assert marked is not None
    assert await pg_coverage_watches.mark_delivered(watch) is None
    stored = await pg_coverage_watches.watch("o", "code-a", _sha(1), "bot", "user:alice")
    assert stored.delivered_at == marked

    assert await pg_coverage_watches.unwatch("o", "code-a", _sha(1), "bot")
    assert not await pg_coverage_watches.unwatch("o", "code-a", _sha(1), "bot")
    assert await pg_coverage_watches.mark_delivered(watch) is None
    assert await _keys() == []


async def test_the_walk_reads_undelivered_watches_by_key_from_its_cursor(dsn: str) -> None:
    await pg.execute("INSERT INTO loom.orgs (org, state, change_seq) VALUES ('gone', 'deleted', 1)")
    for org in ("a", "b", "gone", "paused"):
        for i in (1, 2):
            await pg_coverage_watches.watch(org, "code-a", _sha(i), "bot", "")
    delivered = await pg_coverage_watches.watch("b", "code-a", _sha(3), "bot", "")
    await pg_coverage_watches.mark_delivered(delivered)

    first = await pg_coverage_watches.pending(None, limit=3, refused=["paused"])
    after = pg_coverage_watches.key_of(first[-1])
    rest = await pg_coverage_watches.pending(after, limit=3, refused=["paused"])

    assert [pg_coverage_watches.key_of(w) for w in first] == [
        ("a", "code-a", _sha(1), "bot"),
        ("a", "code-a", _sha(2), "bot"),
        ("b", "code-a", _sha(1), "bot"),
    ]
    assert [pg_coverage_watches.key_of(w) for w in rest] == [("b", "code-a", _sha(2), "bot")]


async def test_a_pass_deletes_watches_past_their_time_and_keeps_younger_ones(dsn: str) -> None:
    for i in range(1, 5):
        await pg_coverage_watches.watch("o", "code-a", _sha(i), "bot", "")
    for i, delivered_days, created_days in (
        (1, 4, 5),  # delivered over 3 days ago: gone
        (2, 2, 5),  # delivered 2 days ago: kept
        (3, None, 31),  # undelivered, made over 30 days ago: gone
        (4, None, 29),  # undelivered, made 29 days ago: kept
    ):
        await pg.execute(
            "UPDATE loom.code_coverage_watches SET created_at = now() - make_interval(days => $2),"
            " delivered_at = now() - make_interval(days => $3) WHERE commit_sha = $1",
            _sha(i),
            created_days,
            delivered_days,
        )

    assert await pg_coverage_watches.expire() == 2

    assert await _keys() == [("o", "code-a", _sha(2), "bot"), ("o", "code-a", _sha(4), "bot")]
    assert await pg_coverage_watches.expire() == 0


async def test_a_namespace_erasure_deletes_its_watches(dsn: str) -> None:
    """The Postgres step `pg_cell_jobs.delete` deletes a namespace scope's watches; a
    user's scope holds none."""
    for org, ns in (("o", "code-a"), ("o", "code-b"), ("o", "code-c"), ("p", "code-a")):
        await pg_coverage_watches.watch(org, ns, _sha(1), "bot", "user:alice")

    assert await steps_pg.delete_pg_cell_jobs_by_user("o", "user:alice") == 0
    assert await steps_pg.delete_pg_cell_jobs_by_namespace("o", ["code-a", "code-b"]) == 2

    assert await _keys() == [("o", "code-c", _sha(1), "bot"), ("p", "code-a", _sha(1), "bot")]


async def test_the_first_boot_copies_the_undelivered_watches_once_page_by_page(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step's pages against a ClickHouse table of five watches, two a page: each
    cursor is JSON Postgres stores, a watch Postgres holds already stays as it is, a
    watch of an unfinished erasure is left out, and the clear runs once."""
    made = datetime.now(UTC).replace(tzinfo=None, microsecond=0) - timedelta(days=1)
    rows = [
        {
            "org": "o",
            "namespace": ns,
            "commit_sha": _sha(1),
            "inbox": "bot",
            "created_by": f"user:{ns}",
            "created_at": made,
        }
        for ns in ("code-a", "code-b", "code-c", "code-d", "code-e")
    ]
    held = await pg_coverage_watches.watch("o", "code-b", _sha(1), "bot", "user:kept")
    clears: list[bool] = []

    async def undelivered(after: Any, limit: int, *, since: datetime, ch: Any) -> Any:
        keys = [tuple(r[c] for c in pg_coverage_watches.KEY) for r in rows]
        start = 0 if after is None else next(i for i, k in enumerate(keys) if k > tuple(after))
        return rows[start : start + limit]

    async def clear(*, ch: Any) -> None:
        clears.append(True)

    monkeypatch.setattr(coverage_watches, "undelivered_watches", undelivered)
    monkeypatch.setattr(coverage_watches, "clear_watches", clear)
    monkeypatch.setattr(watches_boot, "_PAGE", 2)
    step = watches_boot.mode_step(None, Unfinished(namespaces=frozenset({("o", "code-c")})))

    copied = await mode_steps.run_once(STEP, step)
    again = await mode_steps.run_once(STEP, step)

    assert (copied, again, clears) == (3, 0, [True])
    stored = {
        r["namespace"]: (r["created_by"], to_naive_utc(r["created_at"]), r["delivered_at"])
        for r in await pg.fetch(
            "SELECT namespace, created_by, created_at, delivered_at FROM loom.code_coverage_watches"
        )
    }
    assert sorted(stored) == ["code-a", "code-b", "code-d", "code-e"]
    assert stored["code-b"] == ("user:kept", held.created_at, None)
    assert stored["code-d"] == ("user:code-d", made, None)
    assert await mode_steps.open_steps([STEP]) == []
