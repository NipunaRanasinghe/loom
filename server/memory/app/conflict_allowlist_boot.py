"""The one-time step `conflict_allowlist_copy` of the first boot under the Postgres authority
(`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority the conflict allowlist is Postgres's
(`server/memory/store/pg_conflict_allowlist.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, holds it in ClickHouse's loom.conflict_allowlist, which is
not partitioned. The step copies the live pairs a page at a time in the table's key order
(`boot_copies.walk`). A removed pair is not copied: its tombstone keeps the note of the
remove, which nothing reads, and a pair an older erasure only stamped is a tombstone too. A
pair of a namespace an unfinished erasure will erase is left out: the pairs have no user,
so neither a user nor a session erasure names one. A pair whose key Postgres cannot store
is left out, since no request under the Postgres authority can address it; a text it cannot
store is copied with U+FFFD in its place. Both are counted in the log.

The step clears nothing: the ClickHouse rows stay, unread under the Postgres authority,
and the namespace erasure (`curation.tombstone`) and org deletion still delete them there.
A Postgres restore to a point before the step passed runs it again from them.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_conflict_allowlist

log = logging.getLogger("loom.memory.conflict_allowlist_boot")

STEP = "conflict_allowlist_copy"
KEY = pg_conflict_allowlist.KEY
TEXTS = pg_conflict_allowlist.TEXTS


def _copied(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, **{c: boot_copies.storable_text(str(row[c])) for c in TEXTS}}


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The step, refused before its first page while the erasure ledger holds a namespace
    list it cannot read or a scope type it does not know. A session scope it cannot read
    reaches no pair."""
    boot_copies.refuse_unreadable(STEP, unfinished.orgs)

    async def page(after: Any) -> mode_steps.Page:
        rows, last = await boot_copies.walk(
            ch,
            "loom.conflict_allowlist",
            KEY,
            pg_conflict_allowlist.COLUMNS,
            after,
            live="tombstoned_at IS NULL",
        )
        kept = [r for r in rows if not unfinished.covers(r["org"], r["namespace"], "-")]
        storable = [
            r for r in kept if not pg_conflict_allowlist.unstorable_pair(*(r[c] for c in KEY))
        ]
        if len(storable) < len(kept):
            log.warning(
                "conflict allowlist copy: %d pair(s) whose key Postgres cannot store left out",
                len(kept) - len(storable),
            )
        if replaced := sum(1 for r in storable if pg.unstorable([str(r[c]) for c in TEXTS])):
            log.warning(
                "conflict allowlist copy: %d pair(s) copied with U+FFFD for text Postgres "
                "cannot store",
                replaced,
            )
        copied = [_copied(r) for r in storable]

        async def insert(conn: Any) -> int:
            return await pg_conflict_allowlist.copy(conn, copied)

        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)
