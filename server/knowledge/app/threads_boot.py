"""The copy of ClickHouse's conversation thread rows into their Postgres heads, run once
before a process serves under the Postgres authority, or by `loom knowledge copy-threads`.

Under the Postgres authority a thread's title, metadata and run live in its head
(server/knowledge/store/pg_threads.py), and ClickHouse's `loom.conversation_threads` is
the heads' projection. A deployment that wrote that table before (an upgrade from 1.4.2,
or a move from the ClickHouse authority) holds its threads there. The first boot copies
its live rows: a walk in (org, namespace, thread_id) order, a page at a time, each page
one transaction that locks the walk row in `loom.threads_backfill`, reads its ClickHouse
page past the key the row holds, inserts the heads and saves its last key, or the end
once a page comes back short. The lock queues the pages of processes booting together,
so each takes the next page; a boot cut short goes on from the saved key. An erasure step
on the heads refuses while the copy has not ended (`pg_threads.delete`), so no page reads
rows back between an erasure's Postgres and ClickHouse steps. The release that brings the
heads is a full stop, so neither store has another writer during the copy.

A boot copies only a table that fits its share of the startup budget
(`THREADS_BOOT_COPY_MAX_ROWS`); a longer history is copied by the command with every
process stopped (docs/operations/upgrades.md).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.knowledge.store import pg_threads, thread_turns

log = logging.getLogger("loom.knowledge.threads_boot")

# The rows one walker copies in this copy's 240 s share of the 900 s startup budget,
# which the migrations, the suites copy and the other boot copies share, at a rate
# assumed low for hosted stores (about 4,200 rows a second). A count above it refuses
# the boot and names the command.
# not a setting: it sizes the copy to the startup probe's budget, which no setting moves
THREADS_BOOT_COPY_MAX_ROWS = 1_000_000
# not a setting: a page's rows, one ClickHouse read by key range and one insert
PAGE_ROWS = 5000
COMMAND = "loom knowledge copy-threads"


class ThreadsCopyTooLarge(RuntimeError):
    """The thread rows are more than a boot copies within its budget."""


@dataclass
class Copied:
    pages: int = 0
    rows: int = 0
    # Rows holding text Postgres cannot store, left in ClickHouse.
    skipped: int = 0


async def copy_at_boot(ch: Any) -> Copied:
    """Under the Postgres authority, copy ClickHouse's live thread rows into the heads
    unless the copy has ended; refuses the boot when the table is too large for it."""
    if not pg.enabled():
        return Copied()
    with query_tag("boot.threads_copy"):
        if await pg_threads.copy_ended():
            return Copied()
        rows = await thread_turns.thread_row_count(ch=ch)
        if rows > THREADS_BOOT_COPY_MAX_ROWS:
            raise ThreadsCopyTooLarge(
                f"loom.conversation_threads holds {rows} rows, more than a boot copies into "
                f"Postgres ({THREADS_BOOT_COPY_MAX_ROWS}): stop every process, run "
                f"`{COMMAND}` with this build, then start the servers"
            )
        copied = await walk(ch)
    if copied.rows or copied.skipped:
        log.info(
            "copied %d conversation thread rows into Postgres; %d left in ClickHouse, holding "
            "text Postgres cannot store",
            copied.rows,
            copied.skipped,
        )
    return copied


async def walk(ch: Any, *, say: Callable[[Copied], None] | None = None) -> Copied:
    """The walk from its saved key to the end; returns at once when it has ended, and
    once another process ended it. `say` hears the totals after each page."""
    copied = Copied()
    # The boot's own session: no statement timeout, so a page queued behind another
    # process's waits for it and never fails the boot.
    async with pg.migration_session() as conn:
        while True:
            async with conn.transaction():
                # Idle in the transaction while the ClickHouse read runs.
                idle_ms = pg.idle_across_ch_read_ms()
                await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
                after = await pg_threads.lock_walk(conn)
                if after is None:
                    return copied
                rows = await thread_turns.copy_page(after, PAGE_ROWS, ch=ch)
                stored = await pg_threads.copy_rows(conn, rows)
                if len(rows) < PAGE_ROWS:
                    await pg_threads.end_walk(conn)
                else:
                    last = rows[-1]
                    await pg_threads.advance_walk(
                        conn, (last["org"], last["namespace"], last["thread_id"])
                    )
            copied.pages += 1
            copied.rows += stored
            copied.skipped += sum(1 for r in rows if pg_threads.holds_unstorable(r))
            if say is not None:
                say(copied)
            if len(rows) < PAGE_ROWS:
                return copied
