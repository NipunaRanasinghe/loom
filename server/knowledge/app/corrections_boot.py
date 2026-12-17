"""The one-time step `heads_copied:corrections` of the first boot under the Postgres
authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a correction is a Postgres head
(`server/knowledge/store/pg_corrections.py`). The step walks the ClickHouse corrections in
the table's key order and copies each correction's latest version there, a page per
transaction: the next keys with their sizes, cut at the store's PAGE_ROWS versions and
PAGE_BYTES (a larger correction a page alone, `mode_steps.page_of`), then those corrections
read FINAL over their key range. A correction holding text Postgres cannot store outside
its words, or a version past bigint, gets no head: it is left in ClickHouse, logged by its
key, and counted when the walk ends.

The step clears nothing. Under the Postgres authority no build writes the ClickHouse table,
the corrections' ClickHouse erasure steps still reach the rows there, and a Postgres restore
to before the step passed copies them again at the next boot.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from server.core import mode_steps
from server.erasure.domain.scopes import Unfinished
from server.knowledge.store import corrections as store
from server.knowledge.store import pg_corrections

log = logging.getLogger("loom.knowledge.corrections_boot")


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The step's pages. It copies the corrections of an unfinished erasure's scope too, an
    abandoned one's included, so `unfinished` is unused: a resumed saga runs
    `pg_corrections.delete`, which deletes or clears them in Postgres, and a user's erasure
    keeps the corrections they only decided, so a copy that left them out would lose them."""
    del unfinished
    skipped = 0

    async def page(after: Any) -> mode_steps.Page:
        nonlocal skipped
        keys = await store.copy_keys(tuple(json.loads(after)) if after else ("", "", ""), ch=ch)
        if not keys:
            # A boot that resumed the walk counts the pages it read; an earlier boot logged
            # the keys of its own.
            if skipped:
                log.warning(
                    "corrections copy: %d correction(s) Postgres cannot store left in ClickHouse",
                    skipped,
                )
            return mode_steps.Page(None, None)
        kept = mode_steps.page_of((key, key.size) for key in keys)
        rows = []
        for row in await store.copy_rows(kept[0], kept[-1], ch=ch):
            if pg_corrections.copyable(row):
                rows.append(row)
                continue
            skipped += 1
            log.warning(
                "corrections copy: correction %r holds text Postgres cannot store or a "
                "version past bigint; left in ClickHouse",
                tuple(str(row[c]) for c in pg_corrections.KEY),
            )

        async def insert(conn: Any) -> int:
            return await pg_corrections.copy(conn, rows)

        # One JSON string: its ASCII escapes let the jsonb cursor hold any text of a key.
        last = json.dumps([kept[-1].org, kept[-1].namespace, kept[-1].correction_id])
        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)
