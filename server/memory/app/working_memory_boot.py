"""The one-time step `working_memory_copy` of the first boot under the Postgres authority
(`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority the working-memory blocks are Postgres's
(`server/memory/store/pg_working_memory.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, holds them in ClickHouse's loom.working_memory. The step
copies the live blocks a page at a time in the table's key order (`boot_copies.walk`),
each with its version. A tombstone is not copied: it keeps the text a delete or an older
erasure removed, and no Postgres reader needs it. A block of an erasure the ledger has not
completed is left out, by its namespace or its user: the session is not passed, since a
session erasure deletes raw turns alone, never a block. A block whose key Postgres cannot
store is left out, since no request under the Postgres authority can address it; a text it
cannot store is copied with U+FFFD in its place. Both are counted in the log.

The step clears nothing: the ClickHouse rows stay, unread under the Postgres authority,
and erasure and org deletion still delete them there. A Postgres restore to a point
before the step passed runs it again from them.
"""

from __future__ import annotations

import logging
import re
from typing import Any

from server.core import boot_copies, mode_steps
from server.erasure.domain.scopes import Unfinished
from server.memory.api.models_working_memory import DEFAULT_CHAR_LIMIT, MAX_CHAR_LIMIT
from server.memory.store import pg_working_memory

log = logging.getLogger("loom.memory.working_memory_boot")

_UNSTORABLE = re.compile("[\x00\ud800-\udfff]")


def _storable_text(text: str) -> str:
    """`text` with U+FFFD for each NUL and lone surrogate."""
    return _UNSTORABLE.sub("�", text)


def _copied(row: dict[str, Any]) -> dict[str, Any]:
    # A limit outside the range Postgres keeps reads as the default, as a ClickHouse read
    # of 0 does, or as the most a write may set.
    limit = int(row["char_limit"]) or DEFAULT_CHAR_LIMIT
    return {
        **row,
        "content": _storable_text(str(row["content"])),
        "char_limit": min(limit, MAX_CHAR_LIMIT),
    }


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The step, refused before its first page while the erasure ledger holds a scope it
    cannot read: left out, that org's blocks would be hidden for good."""
    if unfinished.orgs:
        raise RuntimeError(
            "the erasure ledger holds an unfinished erasure whose scope cannot be read, of "
            f"org(s) {sorted(unfinished.orgs)!r}; correct it before this build serves "
            "(docs/operations/upgrades.md, the full stop from 1.4)"
        )

    async def page(after: Any) -> mode_steps.Page:
        rows, last = await boot_copies.walk(
            ch,
            "loom.working_memory",
            pg_working_memory.KEY,
            pg_working_memory.COLUMNS,
            after,
            partition=("org", "namespace"),
            live="tombstoned_at IS NULL",
        )
        kept = [r for r in rows if not unfinished.covers(r["org"], r["namespace"], r["user_id"])]
        storable = [r for r in kept if not pg_working_memory.unstorable_key(r, r["block_key"])]
        if len(storable) < len(kept):
            log.warning(
                "working-memory copy: %d block(s) whose key Postgres cannot store left out",
                len(kept) - len(storable),
            )
        if replaced := sum(1 for r in storable if _UNSTORABLE.search(str(r["content"]))):
            log.warning(
                "working-memory copy: %d block(s) copied with U+FFFD for text Postgres "
                "cannot store",
                replaced,
            )
        copied = [_copied(r) for r in storable]

        async def insert(conn: Any) -> int:
            return await pg_working_memory.copy(conn, copied)

        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)
