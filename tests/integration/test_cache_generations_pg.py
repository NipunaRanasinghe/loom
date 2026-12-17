"""Cache generations under the Postgres authority, on a database of the test's own
(LOOM_PG_DSN): many concurrent `grant_cache.writing` transactions over two orgs, each
recording its orgs in either order, all commit and bump every generation and policy once
each; a listener hears another process's notice without polling, and after its session is
ended from the server it opens another and reads a change made while it was gone; a
blacklist check reads again, with no statement, only the org whose generation it heard
move; and the blacklist generations read on the pool, every org's or some orgs'."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import asyncpg
import pytest

from server.core import grant_cache, pg, pg_generations, pg_listen
from server.core.grant_cache import COLLECTIONS, GRANTS, NAMESPACES
from server.memory.app import blacklist_guard
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

ORGS = ("cache-gen-a", "cache-gen-b")
WRITES = 200


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_pool_max_size", 16)
        monkeypatch.setattr(settings, "pg_acquire_wait_ms", 60_000)
        grant_cache.clear()
        try:
            yield target
        finally:
            grant_cache.clear()
            await pg.close_pool()


async def _rows(dsn: str, sql: str) -> dict[tuple[str, str], int]:
    conn = await asyncpg.connect(dsn)
    try:
        return {(r[0], r[1]): int(r[2]) for r in await conn.fetch(sql)}
    finally:
        await conn.close()


async def test_concurrent_writes_over_two_orgs_commit_and_count_every_change(
    dsn: str,
) -> None:
    async def write(i: int) -> None:
        orgs = ORGS if i % 2 else ORGS[::-1]
        async with grant_cache.writing() as tx:
            for org in orgs:
                tx.changing(org, [f"user-{i}"])
                if i % 4 == 0:
                    tx.changing(org, kind=NAMESPACES, namespace=f"ns-{i}")
                if i % 5 == 0:
                    tx.changing(org, kind=COLLECTIONS)

    await asyncio.gather(*(write(i) for i in range(WRITES)))

    generations = await _rows(dsn, "SELECT org, kind, generation FROM loom.cache_generations")
    policy = await _rows(
        dsn, "SELECT org, scope, generation FROM loom.scope_generations WHERE scope = '*'"
    )
    for org in ORGS:
        assert generations[(org, GRANTS)] == WRITES
        assert generations[(org, NAMESPACES)] == WRITES // 4
        assert generations[(org, COLLECTIONS)] == WRITES // 5
        assert policy[(org, "*")] == WRITES


@pytest.fixture
async def listener(
    dsn: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> AsyncIterator[Any]:
    """The process's listener, polling only every 30 s so a mark that moves sooner moved
    on a notice; the server pid of each listen session it opened, and a wait for its
    n-th verified session."""
    monkeypatch.setattr(settings, "acl_watermark_poll_seconds", 30.0)
    monkeypatch.setattr(settings, "acl_watermark_max_stale_seconds", 60.0)
    caplog.set_level(logging.INFO, logger=pg_listen.__name__)
    opened = pg.listen_session
    state = type("Listener", (), {})()
    state.pids = []

    @contextlib.asynccontextmanager
    async def recorded() -> AsyncIterator[Any]:
        async with opened() as conn:
            state.pids.append(conn.get_server_pid())
            yield conn

    def verified() -> int:
        return sum(r.getMessage() == "cache generations: listening" for r in caplog.records)

    async def verified_count(n: int) -> None:
        await _until(lambda: verified() >= n, 10)

    monkeypatch.setattr(pg, "listen_session", recorded)
    state.verified = verified_count
    await pg_listen.poll()
    task = pg_listen.start()
    try:
        yield state
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def _until(done: Callable[[], bool], seconds: float) -> None:
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.02)


async def _bump_elsewhere(dsn: str, org: str, kind: str, *, announce: bool) -> int:
    """What another process's change does: bump in a transaction, then announce."""
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            (notice,) = await pg_generations.bump(conn, org, [kind])
        if announce:
            await conn.execute("SELECT pg_notify($1, $2)", pg_generations.CHANNEL, notice)
        return int(notice.split(":")[1])
    finally:
        await conn.close()


async def test_the_listener_hears_another_process_and_rereads_after_a_lost_session(
    dsn: str, listener: Any
) -> None:
    await listener.verified(1)
    assert pg.pool_reading()["dedicated"]["listen"]["in_use"] == 1
    org = ORGS[0]

    generation = await _bump_elsewhere(dsn, org, GRANTS, announce=True)
    await _until(lambda: grant_cache._seen.get((org, GRANTS)) == generation, 1)
    assert grant_cache._marks[(org, GRANTS)] == 1

    # A change whose notice was lost: the session cannot hear it, and the next session's
    # whole read (or the poll before it) finds it once the server ends this one.
    missed = await _bump_elsewhere(dsn, org, GRANTS, announce=False)
    await asyncio.sleep(0.5)
    assert grant_cache._seen[(org, GRANTS)] == generation
    admin = await asyncpg.connect(dsn)
    try:
        assert await admin.fetchval("SELECT pg_terminate_backend($1)", listener.pids[0])
    finally:
        await admin.close()
    await listener.verified(2)
    await _until(lambda: grant_cache._seen.get((org, GRANTS)) == missed, 5)
    assert listener.pids[-1] != listener.pids[0]
    assert grant_cache._marks[(org, GRANTS)] == 2
    assert pg.pool_reading()["dedicated"]["listen"]["in_use"] == 1


@pytest.fixture
def guard(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The blacklist guard with an empty cache and no patterns, recording each pattern read
    by the orgs it named (None for every org's)."""
    reads: list[Any] = []

    async def patterns(*, orgs: Any = None, ch: Any = None) -> list[dict[str, Any]]:
        reads.append(None if orgs is None else sorted(orgs))
        return []

    for name, value in (("_cache", {}), ("_dirty", True), ("_covered", {}), ("_changed", {})):
        monkeypatch.setattr(blacklist_guard, name, value)
    monkeypatch.setattr(blacklist_guard._repo, "active_patterns", patterns)
    monkeypatch.setattr(blacklist_guard, "get_client", lambda: None)
    return reads


async def test_a_blacklist_check_reads_again_only_the_org_whose_generation_it_heard(
    dsn: str, listener: Any, guard: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    await listener.verified(1)
    org, other = ORGS
    assert await blacklist_guard.find_match(org=org, namespace="n", value="v") is None
    assert guard == [None]
    statements: list[str] = []
    fetch = pg.fetch

    async def counted(sql: str, *args: Any) -> list[Any]:
        statements.append(sql)
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", counted)
    generation = await _bump_elsewhere(dsn, org, "blacklist", announce=True)
    await _until(lambda: grant_cache.seen_generation(org, "blacklist") == generation, 1)
    assert await blacklist_guard.find_match(org=org, namespace="n", value="v") is None
    assert await blacklist_guard.find_match(org=other, namespace="n", value="v") is None
    assert guard == [None, [org]]
    assert statements == []


async def test_the_blacklist_generations_read_on_the_pool(dsn: str) -> None:
    org, other = ORGS
    assert await pg_generations.kind_rows("blacklist") == {}
    first = await _bump_elsewhere(dsn, org, "blacklist", announce=False)
    await _bump_elsewhere(dsn, other, "blacklist", announce=False)
    await _bump_elsewhere(dsn, org, GRANTS, announce=False)
    assert await pg_generations.kind_rows("blacklist") == {org: first, other: 1}
    assert await pg_generations.kind_rows("blacklist", [org, "absent"]) == {org: first}
    moved = await _bump_elsewhere(dsn, org, "blacklist", announce=False)
    assert await pg_generations.kind_rows("blacklist", [org]) == {org: moved}
