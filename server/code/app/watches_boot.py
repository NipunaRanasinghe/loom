"""The one-time step `queue_carried:code_coverage_watches` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority coverage watches are Postgres's
(`server/code/store/pg_coverage_watches.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, holds them in ClickHouse's loom.code_coverage_watches. The
step copies the live watches not delivered and made within the last 30 days, a page at a
time in the table's key order: a delivered watch is owed nothing, since a later watch of
its key finds its ready event and posts none, and an older one is past the deadline
Postgres gives a watch. It leaves out a watch in the scope of an erasure the ledger has
not completed, and one Postgres cannot store, which it counts in the log. Its clear then
deletes every row of the ClickHouse table, those it left out included.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from server.code.store import coverage_watches, pg_coverage_watches
from server.core import mode_steps
from server.core.datetimes import naive_utc_now
from server.erasure.domain.scopes import Unfinished

log = logging.getLogger("loom.code.watches_boot")

# Watches read a page: small rows, one ClickHouse read and one Postgres insert each.
_PAGE = 1000  # not a setting: a one-time copy's page


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    since = naive_utc_now() - timedelta(days=pg_coverage_watches.UNDELIVERED_DAYS)

    async def page(cursor: list[str] | None) -> mode_steps.Page:
        after = None if cursor is None else mode_steps.key_of(cursor)
        rows = await coverage_watches.undelivered_watches(after, _PAGE, since=since, ch=ch)
        # A watch names no user: only an org's or a namespace's scope reaches it.
        kept = [r for r in rows if not unfinished.covers(r["org"], r["namespace"], "-")]
        copied = [r for r in kept if pg_coverage_watches.storable(r)]
        if len(copied) < len(kept):
            log.warning(
                "coverage watches copy: %d watch(es) Postgres cannot store left out",
                len(kept) - len(copied),
            )

        async def insert(conn: Any) -> int:
            return await pg_coverage_watches.copy(conn, copied)

        # A short page is the last: nothing past it is left to read.
        if len(rows) < _PAGE:
            return mode_steps.Page(insert, None)
        key = [str(rows[-1][c]) for c in pg_coverage_watches.KEY]
        return mode_steps.Page(insert, mode_steps.cursor(key))

    async def clear() -> None:
        await coverage_watches.clear_watches(ch=ch)

    return mode_steps.Step(page, clear)
