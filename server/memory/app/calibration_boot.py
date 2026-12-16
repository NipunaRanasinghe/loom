"""The one-time steps `namespace_calibration_copy` and `embedder_calibration_copy` of the
first boot under the Postgres authority: each copies every row of its ClickHouse table into
Postgres and keeps the table (docs/architecture/storage-layout.md#how-a-table-moves).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import Any

from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_calibration

log = logging.getLogger("loom.memory.calibration_boot")

NAMESPACES = "namespace_calibration_copy"
EMBEDDERS = "embedder_calibration_copy"


def _step(
    ch: Any, ch_table: str, pg_table: str, key: Sequence[str], columns: Mapping[str, str]
) -> mode_steps.Step:
    """The step that copies `ch_table`'s rows into `pg_table`. A row whose key Postgres
    cannot store is left out, since no request can address it, and a text it cannot store is
    copied with U+FFFD in its place."""
    texts = [c for c, t in columns.items() if t == "text" and c not in key]

    async def page(after: Any) -> mode_steps.Page:
        rows, last = await boot_copies.walk(ch, ch_table, key, list(columns), after)
        storable = [r for r in rows if not pg.unstorable_key([str(r[c]) for c in key])]
        if len(storable) < len(rows):
            log.warning(
                "%s copy: %d row(s) whose key Postgres cannot store left out",
                ch_table,
                len(rows) - len(storable),
            )
        if replaced := sum(1 for r in storable if pg.unstorable([str(r[c]) for c in texts])):
            log.warning(
                "%s copy: %d row(s) copied with U+FFFD for text Postgres cannot store",
                ch_table,
                replaced,
            )
        copied = [
            {**r, **{c: boot_copies.storable_text(str(r[c])) for c in texts}} for r in storable
        ]

        async def insert(conn: Any) -> int:
            return await pg_calibration.copy(conn, pg_table, columns, copied)

        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)


def namespaces_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`namespace_calibration_copy`. `unfinished` is not applied: no erasure deletes a
    namespace's calibration."""
    return _step(
        ch,
        "loom.namespace_calibration_result",
        "loom.namespace_calibration",
        pg_calibration.NAMESPACE_KEY,
        pg_calibration.NAMESPACE,
    )


def embedders_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`embedder_calibration_copy`. `unfinished` is not applied: the rows have no org."""
    return _step(
        ch,
        "loom.embedder_calibration",
        "loom.embedder_calibration",
        pg_calibration.EMBEDDER_KEY,
        pg_calibration.EMBEDDER,
    )
