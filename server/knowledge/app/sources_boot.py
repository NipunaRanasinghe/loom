"""The one-time steps `heads_copied:knowledge_sources`, `heads_copied:knowledge_source_push`
and `heads_copied:knowledge_mirrors` of the first boot under the Postgres authority
(`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority the document-source registry, its push setup and its mirrors
are Postgres rows (`server/knowledge/store/pg_sources.py`, `pg_source_push.py`,
`pg_knowledge_mirrors.py`). Each step walks its ClickHouse table in key order and writes
each key's newest row to Postgres, retired sources and forgotten mirrors included: a
retired name still holds its source id, and a forgotten mirror its name, until the
namespace's erasure. A row holding text Postgres cannot store is left in ClickHouse and
counted in the log. A copied mirror keeps its ClickHouse version's time as its
`written_at`, so a restore's replay does not count it as written after an erasure.

Each step copies the rows of an unfinished erasure's scope too, an abandoned one's
included: a resumed saga's `pg_knowledge_sources.retire`, `pg_source_push.delete` and
`pg_knowledge_mirrors.forget` reach them in Postgres, so a copy that left them out would
free a name that saga has not retired yet.

None clears anything. Under the Postgres authority no request reads the copied rows
again; the erasure steps still retire, delete or forget them there, and a Postgres restore
to before a step passed copies them again, in `loom reconcile` (`copy_after_restore`) or at
the next boot.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.knowledge.store import pg_knowledge_mirrors, pg_source_push, pg_sources, registry_copies

log = logging.getLogger("loom.knowledge.sources_boot")

# Rows per page: a page is two ClickHouse reads and one Postgres transaction.
_PAGE = 1000  # not a setting: a one-time copy's page


_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _step(
    what: str,
    table: registry_copies.Table,
    storable: Callable[[dict[str, Any]], bool],
    copy: Callable[[Any, list[dict[str, Any]]], Awaitable[int]],
    ch: Any,
) -> mode_steps.Step:
    async def page(after: Any) -> mode_steps.Page:
        org, namespace, key = json.loads(after) if after else ("", "", "")
        read = await registry_copies.page(table, (org, namespace, key), _PAGE, ch=ch)
        kept = [r for r in read.rows if storable(r)]
        if len(kept) < len(read.rows):
            log.warning(
                "%s copy: %d row(s) Postgres cannot store left in ClickHouse",
                what,
                len(read.rows) - len(kept),
            )

        async def insert(conn: Any) -> int:
            return await copy(conn, kept)

        # JSON text inside the jsonb cursor, since jsonb refuses the escape of a NUL.
        last = None if read.last is None else json.dumps(list(read.last))
        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)


def _texts(row: dict[str, Any], columns: Sequence[str]) -> bool:
    return not any(pg.unstorable(row[c]) for c in columns)


async def _copy_push(conn: Any, rows: list[dict[str, Any]]) -> int:
    return await pg_source_push.copy(conn, [(r, r["updated_at"]) for r in rows])


async def _copy_mirrors(conn: Any, rows: list[dict[str, Any]]) -> int:
    # A mirror's version is its write time in nanoseconds since the epoch.
    found = [
        (
            r["org"],
            r["namespace"],
            r["mirror"],
            bool(r["deleted"]),
            _EPOCH + timedelta(microseconds=int(r["version"]) // 1000),
        )
        for r in rows
    ]
    return await pg_knowledge_mirrors.copy(conn, found)


def sources_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`heads_copied:knowledge_sources`: each source name's newest registry row."""
    del unfinished  # copied too: see the module's docstring
    return _step(
        "document sources", registry_copies.SOURCES, pg_sources.storable, pg_sources.copy, ch
    )


def push_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`heads_copied:knowledge_source_push`: each source's newest push setup."""
    del unfinished  # copied too: see the module's docstring
    columns = (*pg_source_push.COLUMNS, "source_class")
    return _step(
        "source push setups",
        registry_copies.PUSH,
        lambda r: _texts(r, columns),
        _copy_push,
        ch,
    )


def mirrors_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """`heads_copied:knowledge_mirrors`: each mirror's newest row, live or forgotten."""
    del unfinished  # copied too: see the module's docstring
    return _step(
        "mirrors",
        registry_copies.MIRRORS,
        lambda r: _texts(r, ("org", "namespace", "mirror")),
        _copy_mirrors,
        ch,
    )


# The steps above by their names in `boot.MODE_STEPS`, in its order.
STEPS: dict[str, Callable[[Any, Unfinished], mode_steps.Step]] = {
    "heads_copied:knowledge_sources": sources_step,
    "heads_copied:knowledge_source_push": push_step,
    "heads_copied:knowledge_mirrors": mirrors_step,
}


async def copy_after_restore(ch: Any) -> int:
    """`loom reconcile --restored postgres --apply`, before it reads a source: each step
    whose record the restore took back runs again, as the next boot would run it, so the
    reconcile finds the sources ClickHouse kept. The rows copied."""
    copied = 0
    for name, make in STEPS.items():
        copied += await mode_steps.run_once(name, make(ch, Unfinished()))
    return copied
