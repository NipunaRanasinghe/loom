"""The one-time steps of a deployment's first boot under the Postgres authority. A step
carries the rows still owed of a table a full-stop release moved from ClickHouse to
Postgres: it copies them a page at a time and then empties the ClickHouse table or leaves
its rows frozen, or carries them its own way in one page call. A step that copies by pages
leaves out the rows of each erasure saga not completed, unless it orders itself against
erasure another way or says why it copies them, and its clear spares them while that
saga's ClickHouse step for the table still runs under the Postgres authority, unless the
rows expire on their own. `loom.mode_step_passes` records each step
(`boot.carry_moved_queues` runs them). `run_once` runs a step in one process; `run_split`
runs one too large for that in chunks every booting process takes. Why a step is sound and
what holds the erasure sagas back while one runs: docs/architecture/storage-layout.md, "How
a table moves".
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, NamedTuple

from server.core import pg
from server.core.ch import sequential_reads

log = logging.getLogger("loom.mode_steps")


class Page(NamedTuple):
    """One page of a step: `insert(conn)` runs in the transaction that advances the cursor
    and returns the rows it inserted; `last` is the last key the page read, which must be
    JSON that jsonb stores (a tuple comes back as a list, and no text may hold a NUL), or
    None once nothing is left. A page with no key ends the step, and its insert, if any, may
    run again after a stop, so it inserts nothing twice (`ON CONFLICT DO NOTHING`)."""

    insert: Callable[[Any], Awaitable[int]] | None
    last: Any


class Step(NamedTuple):
    """What a step does: `page(after)` reads the page past the key `after` (None at the
    start), and `clear()`, if the step has one, submits the deletes of the ClickHouse tables
    the pages read."""

    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None


def cursor(key: Sequence[str]) -> list[str]:
    """A page's last key as a step's record keeps it, each column the hex of its UTF-8: a
    name in ClickHouse may hold a NUL, which a Postgres jsonb value cannot."""
    return [part.encode().hex() for part in key]


def key_of(cursor: Sequence[str]) -> tuple[str, ...]:
    """The key a step's recorded `cursor` names."""
    return tuple(bytes.fromhex(part).decode() for part in cursor)


class Split(NamedTuple):
    """A step copied in chunks (`run_split`): `plan()` returns the first cursor of each
    chunk (JSON), read once; `page(cursor)` reads a chunk's page past `cursor` and returns
    the chunk's next cursor as its `last`, None once the chunk is done; `clear()` runs
    once every chunk has passed, before the step's pass is recorded."""

    plan: Callable[[], Awaitable[list[Any]]]
    page: Callable[[Any], Awaitable[Page]]
    clear: Callable[[], Awaitable[None]] | None = None


_LOCK = "SELECT pg_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_TRY_LOCK = "SELECT pg_try_advisory_lock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_UNLOCK = "SELECT pg_advisory_unlock(hashtextextended('loom.mode_step/' || $1::text, 0))"
_READ = "SELECT cursor, passed_at FROM loom.mode_step_passes WHERE step = $1"
_ADVANCE = (
    "INSERT INTO loom.mode_step_passes (step, cursor) VALUES ($1, $2) "
    "ON CONFLICT (step) DO UPDATE SET cursor = EXCLUDED.cursor"
)
_PASS = (
    "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now()) "
    "ON CONFLICT (step) DO UPDATE SET cursor = NULL, passed_at = EXCLUDED.passed_at"
)
_CHUNKS = (
    "SELECT step FROM loom.mode_step_passes "
    "WHERE starts_with(step, $1 || '/') AND passed_at IS NULL ORDER BY step"
)
_PASS_CHUNK = "UPDATE loom.mode_step_passes SET passed_at = now() WHERE step = $1"
_DROP_CHUNKS = "DELETE FROM loom.mode_step_passes WHERE starts_with(step, $1 || '/')"
# Seconds a process with no free chunk waits before it looks again.
# not a setting: a chunk takes seconds to minutes, and the wait delays only this boot
POLL_S = 2.0
_PASSED = (
    "SELECT step FROM loom.mode_step_passes WHERE step = ANY($1::text[]) AND passed_at IS NOT NULL"
)


async def run_once(name: str, step: Step) -> int:
    """Run the step `name` from its recorded cursor, under a session advisory lock on its
    name, unless it has passed; the rows it inserted."""
    copied = 0
    async with pg.migration_session() as conn:
        # Held until the session ends: a process booting beside this one waits here and
        # then finds the step passed.
        await conn.execute(_LOCK, name)
        row = await conn.fetchrow(_READ, name)
        if row is not None and row["passed_at"] is not None:
            return 0
        after = None if row is None else row["cursor"]
        while True:
            with sequential_reads():
                read = await step.page(after)
            async with conn.transaction():
                if read.insert is not None:
                    copied += await read.insert(conn)
                if read.last is not None:
                    await conn.execute(_ADVANCE, name, read.last)
            if read.last is None:
                break
            after = read.last
        if step.clear is not None:
            await step.clear()
        await conn.execute(_PASS, name)
    # A step that carries outside its pages' inserts logs its own counts.
    if copied:
        log.info("one-time step %s passed: %d rows copied", name, copied)
    else:
        log.info("one-time step %s passed", name)
    return copied


class StepOpen(RuntimeError):
    """A table a one-time step moves to Postgres was reached before the step passed."""

    def __init__(self, step: str) -> None:
        super().__init__(
            f"the first Postgres-mode boot has not passed its one-time step {step}: start a "
            "server of this build or run `loom migrate`, then try again"
        )


async def require_passed(step: str) -> None:
    """Raise StepOpen until `step` has passed, for code a command runs on the table the step
    copies: one record read."""
    if await open_steps([step]):
        raise StepOpen(step)


async def run_split(step: str, split: Split) -> int:
    """Run `step` in chunks, with every process booting beside this one, unless it has
    passed; the rows this process inserted."""
    copied = 0
    async with pg.migration_session() as conn:
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return 0
        if row is None:
            with sequential_reads():
                chunks = await split.plan()
            async with conn.transaction():
                for n, cursor in enumerate(chunks):
                    await conn.execute(_ADVANCE, f"{step}/{n}", cursor)
                # The step's own row says the chunks are written.
                await conn.execute(_ADVANCE, step, {"chunks": len(chunks)})
        await conn.execute(_UNLOCK, step)
        while names := [r["step"] for r in await conn.fetch(_CHUNKS, step)]:
            taken = None
            for name in names:
                if await conn.fetchval(_TRY_LOCK, name):
                    taken = name
                    break
            if taken is None:
                await asyncio.sleep(POLL_S)
                continue
            copied += await _run_chunk(conn, taken, split.page)
            await conn.execute(_UNLOCK, taken)
        await conn.execute(_LOCK, step)
        row = await conn.fetchrow(_READ, step)
        if row is not None and row["passed_at"] is not None:
            return copied
        if split.clear is not None:
            await split.clear()
        async with conn.transaction():
            await conn.execute(_PASS, step)
            await conn.execute(_DROP_CHUNKS, step)
    log.info("one-time step %s passed: %d rows copied by this process", step, copied)
    return copied


async def _run_chunk(conn: Any, name: str, page: Callable[[Any], Awaitable[Page]]) -> int:
    """The chunk `name` from its cursor, which this session's lock holds; nothing when
    another process passed it between the list and the lock."""
    row = await conn.fetchrow(_READ, name)
    if row is None or row["passed_at"] is not None:
        return 0
    cursor = row["cursor"]
    copied = 0
    while True:
        with sequential_reads():
            read = await page(cursor)
        async with conn.transaction():
            if read.insert is not None:
                copied += await read.insert(conn)
            if read.last is None:
                await conn.execute(_PASS_CHUNK, name)
            else:
                await conn.execute(_ADVANCE, name, read.last)
        if read.last is None:
            return copied
        cursor = read.last


async def open_steps(steps: Sequence[str]) -> list[str]:
    """The steps of `steps` with no passed record, in their order: every one while
    `loom.mode_step_passes` is not migrated yet."""
    import asyncpg

    if not steps:
        return []
    try:
        rows = await pg.fetch(_PASSED, list(steps))
    except asyncpg.exceptions.UndefinedTableError:
        return list(steps)
    passed = {r["step"] for r in rows}
    return [s for s in steps if s not in passed]
