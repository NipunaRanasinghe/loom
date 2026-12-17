"""The one-time step `queue_carried:memory_projection_failures` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a projection failure is a job of kind `projection_repair`
(`server/memory/app/projection_failures.py`). A deployment upgraded from 1.4, or moved
from the ClickHouse authority, holds them in ClickHouse's loom.memory_projection_failures.
The step copies the active and abandoned ones a page at a time in the table's key order,
each at its id and creation time (`projection_failures.carried_job`): a resolved failure
holds nothing the repair or an operator acts on again. A failure of a bulk write holds
every entry of it, so a page reads the sizes of up to `_ROWS` failures first, then reads
whole only those that fit `_BYTES` (at least one). No process writes the table during the
boot, so both reads find the same failures.

It leaves out a failure in the namespace or naming the user of an erasure the ledger has not
completed, as its writer or as the user of a row a retirement names (a session's erasure
deletes no failure), and one whose identity Postgres cannot store, which it counts in the
log. Its clear then deletes every row of the ClickHouse table but those of the unfinished
erasures, which their ClickHouse step deletes (`projection_failures.delete`). It refuses to
run while the ledger holds a namespace list it cannot read or a scope type no build knows,
as `heads_copied:working_memory` does: left out, that org's failures would never be
repaired.
"""

from __future__ import annotations

import logging
from typing import Any

from server.core import jobs, mode_steps
from server.erasure.domain.scopes import Unfinished
from server.memory.app import projection_failures as pf

log = logging.getLogger("loom.memory.projection_repair_boot")

# Not settings: a one-time copy's page. Failures whose sizes a page reads, and the bytes
# of text it copies (at least one failure).
_ROWS = 1000
_BYTES = 8 << 20


def _fitting(sizes: list[int]) -> int:
    """How many of the first failures, of these sizes, fit `_BYTES`: at least one."""
    total = 0
    for n, size in enumerate(sizes):
        total += size
        if n and total > _BYTES:
            return n
    return len(sizes)


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    unfinished.refuse_unread()

    async def page(cursor: list[str] | None) -> mode_steps.Page:
        after = None if cursor is None else mode_steps.key_of(cursor)
        sizes = await pf.carried_sizes(ch, after, _ROWS)
        taken = _fitting(sizes)
        rows = await pf.carried_failures(ch, after, taken) if taken else []
        carried: list[jobs.Carried] = []
        for row in rows:
            carried_row = pf.carried_job(row)
            job = carried_row.job
            named = pf.named_users(row["payload"])
            if not any(unfinished.covers(job.org, job.namespace, user) for user in named):
                carried.append(carried_row)

        async def insert(conn: Any) -> int:
            copied = await jobs.copy(conn, carried)
            if copied.skipped:
                log.warning(
                    "projection failures copy: %d Postgres cannot store left out", copied.skipped
                )
            return copied.inserted

        # A short read whose every failure fit is the last page.
        ended = len(sizes) < _ROWS and taken == len(sizes)
        last = None if ended or not rows else mode_steps.cursor(pf.carried_key(rows[-1]))
        return mode_steps.Page(insert, last)

    async def clear() -> None:
        await pf.clear_failures(ch, unfinished.namespaces, unfinished.users)

    return mode_steps.Step(page, clear)
