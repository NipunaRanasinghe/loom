"""The one-time steps `namespace_calibration_copy` and `embedder_calibration_copy` of the
first boot under the Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority the similarity calibrations are Postgres's
(`server/memory/store/pg_calibration.py`). A deployment upgraded from 1.4, or moved from
the ClickHouse authority, holds them in ClickHouse's loom.namespace_calibration_result and
loom.embedder_calibration, which are not partitioned. Each step copies its table's rows a
page at a time in its key order (`boot_copies.walk`), then truncates the table, which
nothing reads or writes under the Postgres authority again.

The rows hold thresholds and an embedding space's key, no memory content, and no erasure
deletes them in either store, so a step leaves no scope out for an unfinished erasure. A
row whose key Postgres cannot store is left out, since no request under the Postgres
authority can address it, and a text it cannot store is copied with U+FFFD in its place;
both are counted in the log. A Postgres restore to a point before a step passed loses the
rows the step copied: they are derived, and a recalibration writes them again.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_calibration

log = logging.getLogger("loom.memory.calibration_boot")

NAMESPACES = "namespace_calibration_copy"
EMBEDDERS = "embedder_calibration_copy"


def _step(
    ch: Any,
    table: str,
    key: Sequence[str],
    columns: Mapping[str, str],
    copy: Callable[[Any, Sequence[Mapping[str, Any]]], Awaitable[int]],
    truncate: str,
) -> mode_steps.Step:
    """The step that copies `table`'s rows with `copy`, then empties it by `truncate`."""
    texts = [c for c, t in columns.items() if t == "text" and c not in key]

    async def page(after: Any) -> mode_steps.Page:
        rows, last = await boot_copies.walk(ch, table, key, list(columns), after)
        storable = [r for r in rows if not pg.unstorable_key([str(r[c]) for c in key])]
        if len(storable) < len(rows):
            log.warning(
                "%s copy: %d row(s) whose key Postgres cannot store left out",
                table,
                len(rows) - len(storable),
            )
        if replaced := sum(1 for r in storable if pg.unstorable([str(r[c]) for c in texts])):
            log.warning(
                "%s copy: %d row(s) copied with U+FFFD for text Postgres cannot store",
                table,
                replaced,
            )
        copied = [
            {**r, **{c: boot_copies.storable_text(str(r[c])) for c in texts}} for r in storable
        ]

        async def insert(conn: Any) -> int:
            return await copy(conn, copied)

        return mode_steps.Page(insert, last)

    async def clear() -> None:
        await ch.execute(truncate)

    return mode_steps.Step(page, clear)


def namespaces_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`namespace_calibration_copy`. `unfinished` is not applied: no erasure deletes a
    namespace's calibration."""
    return _step(
        ch,
        "loom.namespace_calibration_result",
        pg_calibration.NAMESPACE_KEY,
        pg_calibration.NAMESPACE,
        pg_calibration.copy_namespaces,
        "TRUNCATE TABLE loom.namespace_calibration_result",
    )


def embedders_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`embedder_calibration_copy`. `unfinished` is not applied: the rows have no org."""
    return _step(
        ch,
        "loom.embedder_calibration",
        pg_calibration.EMBEDDER_KEY,
        pg_calibration.EMBEDDER,
        pg_calibration.copy_embedders,
        "TRUNCATE TABLE loom.embedder_calibration",
    )
