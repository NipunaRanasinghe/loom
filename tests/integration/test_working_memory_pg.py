"""working_memory.* under the Postgres authority, against Postgres, on a database of the
test's own (LOOM_PG_DSN): a write reads back field by field, concurrent appends keep every
piece, a write queued behind a delete starts the block again, a write updates its row in
place (HOT), the run and session reads use their indexes, an erasure page refuses the
scope's writes and deletes its blocks in pages, and the first boot's copy inserts its rows
and resumes from a key holding a NUL (server/memory/store/pg_working_memory.py,
server/erasure/store/steps_pg.py, server/memory/app/working_memory_boot.py)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import unfinished
from server.erasure.store import steps_pg
from server.erasure.store.consent import current_policy
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_working_memory import (
    WorkingMemoryAppendInput,
    WorkingMemoryGetInput,
    WorkingMemorySetInput,
)
from server.memory.app import working_memory as wm
from server.memory.app import working_memory_boot
from server.memory.store import pg_working_memory
from server.memory.store.refusals import RefusalLocked
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

IDENTITY = {
    "org": "o",
    "namespace": "n",
    "agent": "a",
    "user_id": "u",
    "session_id": "s",
    "run_id": "-",
}
KEY = [*IDENTITY.values(), "notes"]


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


def _input(model: Any, **fields: Any) -> Any:
    return model(**{**IDENTITY, **fields.pop("identity", {})}, block_key="notes", **fields)


async def _stored(**identity: str) -> dict[str, Any] | None:
    key = [*{**IDENTITY, **identity}.values(), "notes"]
    row = await pg.fetchrow(
        f"SELECT * FROM loom.working_memory WHERE {pg_working_memory._KEY_WHERE}", *key
    )
    return None if row is None else dict(row)


async def test_a_written_block_reads_back_field_by_field(dsn: str) -> None:
    before = datetime.now(UTC) - timedelta(seconds=1)
    out = await wm.handle_working_memory_set(
        _input(WorkingMemorySetInput, content="first", char_limit=100)
    )
    row = await _stored()
    assert row is not None
    assert {k: row[k] for k in IDENTITY} == IDENTITY
    assert row["block_key"] == "notes"
    assert (row["content"], row["char_limit"], row["version"]) == ("first", 100, out.version)
    assert before <= row["created_at"] == row["updated_at"]

    out = await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="second"))
    after = await _stored()
    assert after is not None
    assert (after["content"], after["char_limit"]) == ("first\nsecond", 100)
    assert after["version"] == out.version > row["version"]
    assert after["created_at"] == row["created_at"] <= after["updated_at"]

    got = await wm.handle_working_memory_get(_input(WorkingMemoryGetInput))
    assert (got.content, got.char_limit, got.version) == ("first\nsecond", 100, out.version)


async def test_concurrent_appends_to_a_new_block_keep_every_piece(dsn: str) -> None:
    pieces = [f"piece-{i:02d}" for i in range(16)]
    outs = await asyncio.gather(
        *(
            wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition=p))
            for p in pieces
        )
    )
    row = await _stored()
    assert row is not None
    assert sorted(row["content"].split("\n")) == pieces
    # Each append built on the one before it: sixteen distinct versions, the row the last.
    assert len({o.version for o in outs}) == 16
    assert row["version"] == max(o.version for o in outs)


async def _wait_for_lock_waiter(conn: Any) -> None:
    for _ in range(200):
        if await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity "
            "WHERE datname = current_database() AND wait_event_type = 'Lock'"
        ):
            return
        await asyncio.sleep(0.01)
    raise AssertionError("no write waited for the block's row")


async def test_a_write_queued_behind_a_delete_starts_the_block_again(dsn: str) -> None:
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="old text"))
    async with pg.dedicated() as conn:
        tx = conn.transaction()
        await tx.start()
        await conn.execute(pg_working_memory._LOCK, *KEY)
        await conn.execute(pg_working_memory._DELETE, *KEY)
        append = asyncio.create_task(
            wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="new"))
        )
        await _wait_for_lock_waiter(conn)
        await tx.commit()
        out = await append
    row = await _stored()
    assert row is not None
    assert (row["content"], row["version"]) == ("new", out.version)


async def test_a_write_updates_its_row_in_place(dsn: str) -> None:
    """No index holds a column a write changes, so each update is a HOT update: the
    indexes take no new entry per write."""
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="one"))
    async with pg.dedicated() as conn, conn.transaction():
        await conn.execute(pg_working_memory._UPDATE, *KEY, "two", 10, 2**62)
        updates = await conn.fetchrow(
            "SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_xact_user_tables "
            "WHERE schemaname = 'loom' AND relname = 'working_memory'"
        )
    assert tuple(updates) == (1, 1)


async def _plan(sql: str, args: list[Any]) -> str:
    rows = await pg.fetch(f"EXPLAIN {sql}", *args)
    return "\n".join(r[0] for r in rows)


async def test_the_run_and_session_reads_use_their_indexes(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Ten thousand users' notes outside any session and run, beside one run's blocks.
    async with pg.transaction() as conn:
        await conn.execute(
            "INSERT INTO loom.working_memory SELECT 'o', 'n', 'a', 'user-' || i, '-', '-', "
            "'notes', 'x', 100, now(), now(), i FROM generate_series(1, 10000) AS i"
        )
        await conn.execute(
            "INSERT INTO loom.working_memory SELECT 'o', 'n', 'a', 'u', 's', 'r', "
            "'k' || i, 'x', 100, now(), now(), i FROM generate_series(1, 20) AS i"
        )
        await conn.execute("ANALYZE loom.working_memory")
    reads: list[tuple[str, list[Any]]] = []
    fetch = pg.fetch

    async def recorded(sql: str, *args: Any) -> list[Any]:
        reads.append((sql, list(args)))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", recorded)
    # Session '-' naming a user and no agent, as memory.search and context.pack read it.
    session = await pg_working_memory.session_blocks(
        "o", "n", "-", agent="", user_id="user-5", scope=WHOLE_NAMESPACE, limit=20
    )
    run = await pg_working_memory.run_blocks("o", "n", "r", scope=WHOLE_NAMESPACE, limit=20)
    monkeypatch.setattr(pg, "fetch", fetch)
    assert len(session) == 1 and len(run) == 20
    plan = await _plan(*reads[0])
    assert "working_memory_by_session" in plan
    (cond,) = [line for line in plan.splitlines() if "Index Cond" in line]
    assert "user_id" in cond
    assert "working_memory_by_run" in await _plan(*reads[1])


async def test_an_erasure_page_refuses_the_users_writes(dsn: str) -> None:
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="mine"))
    async with pg.dedicated() as conn, conn.transaction():
        await current_policy().lock_erasure(conn, "o", "u")
        with pytest.raises(RefusalLocked):
            await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="more"))
        # Another user's write goes on.
        await wm.handle_working_memory_set(
            _input(WorkingMemorySetInput, content="theirs", identity={"user_id": "v"})
        )
    row = await _stored()
    assert row is not None and row["content"] == "mine"


async def test_the_erasure_steps_delete_their_scope_in_pages(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    for ns in ("n", "m", "kept"):
        for user in ("u", "v"):
            for session in ("s1", "s2", "s3"):
                await wm.handle_working_memory_set(
                    _input(
                        WorkingMemorySetInput,
                        content=f"{ns} {user} {session}",
                        identity={"namespace": ns, "user_id": user, "session_id": session},
                    )
                )

    assert await steps_pg.delete_pg_working_memory_by_user("o", "u") == 9
    assert await steps_pg.delete_pg_working_memory_by_namespace("o", ["n", "m"]) == 6
    left = await pg.fetch(
        "SELECT namespace, user_id FROM loom.working_memory ORDER BY namespace, user_id"
    )
    assert [tuple(r) for r in left] == [("kept", "v")] * 3


async def test_the_boot_copy_inserts_its_rows_and_resumes_from_a_nul_key(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    at = datetime(2026, 1, 2, 3, 4, 5)
    walked = [
        {
            **IDENTITY,
            "block_key": "notes",
            "content": "text",
            "char_limit": 100,
            "created_at": at,
            "updated_at": at + timedelta(seconds=1),
            "version": 7,
        },
        {
            **IDENTITY,
            "block_key": "zero",
            "content": "a\x00b",
            "char_limit": 0,
            "created_at": at,
            "updated_at": at,
            "version": 0,
        },
    ]
    cursor = json.dumps([*IDENTITY.values(), "nul\x00key"])
    afters: list[Any] = []

    async def walk(*args: Any, **_: Any) -> tuple[list[dict[str, Any]], str | None]:
        afters.append(args[4])
        if len(afters) == 1:
            return walked, cursor
        if len(afters) == 2:
            raise ConnectionError("stopped")
        return [], None

    monkeypatch.setattr(boot_copies, "walk", walk)
    with pytest.raises(ConnectionError):
        await mode_steps.run_once(
            "working_memory_copy", working_memory_boot.mode_step(None, unfinished([]))
        )
    step = working_memory_boot.mode_step(None, unfinished([]))
    assert await mode_steps.run_once("working_memory_copy", step) == 0
    # The cursor went into the step's jsonb record and came back as it was.
    assert afters == [None, cursor, cursor]

    rows = await pg.fetch("SELECT * FROM loom.working_memory ORDER BY block_key")
    utc = at.replace(tzinfo=UTC)
    assert [dict(r) for r in rows] == [
        {
            **IDENTITY,
            "block_key": "notes",
            "content": "text",
            "char_limit": 100,
            "created_at": utc,
            "updated_at": utc + timedelta(seconds=1),
            "version": 7,
        },
        {
            **IDENTITY,
            "block_key": "zero",
            "content": "a\ufffdb",
            "char_limit": 4096,
            "created_at": utc,
            "updated_at": utc,
            "version": 1,
        },
    ]
    # Copied at version 1, the block reads as stored, not as the write's placeholder.
    await wm.handle_working_memory_append(
        WorkingMemoryAppendInput(**IDENTITY, block_key="zero", addition="more")
    )
    got = await wm.handle_working_memory_get(WorkingMemoryGetInput(**IDENTITY, block_key="zero"))
    assert got.content == "a\ufffdb\nmore"
