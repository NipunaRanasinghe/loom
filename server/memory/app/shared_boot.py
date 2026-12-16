"""The one-time steps `shared_copy` and `shared_unpartition` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a shared copy's head is Postgres's
(`server/memory/store/pg_shared.py`), and ClickHouse's loom.shared is its projection. A
deployment upgraded from 1.4, or moved from the ClickHouse authority, holds the copies in
loom.shared alone. `shared_copy` makes a head of each key's newest row, a page at a time in
the table's key order (`boot_copies.walk`): its row and version as stored, a new memory id,
actor `process:boot-copy` and class `imported` (loom.shared does not hold the promoted
source's class), and a source per `promoted_from` entry with the id of the memory head the
entry names. A tombstone's head keeps no value: its text is the demoted one, or one an older
build's erasure only stamped. It keeps its `promoted_from` and sources, so a user erasure
still reaches it, and its version keeps the key's next promotion above every row ClickHouse
holds.

A copy of an erasure the ledger has not completed is left out, kept in ClickHouse for that
saga's steps: by its namespace, and since a shared row has no user, by its sources: a row an
entry of which names, in its fourth field, the user of an unfinished user erasure, or is a
summary built from that user's memories. A row whose key or source Postgres cannot store is
left out, and a text it cannot store is copied with U+FFFD in its place; both are counted in
the log. The step writes no job (ClickHouse holds the rows) and clears nothing: loom.shared
stays as the heads' projection.

`shared_unpartition` then rebuilds loom.shared without the `PARTITION BY (org, namespace)`
an older cell created it with, a hundred partitions a page, into a twin it exchanges in at
the end (`pg_shared.unpartition_*`). Every stored row moves as it is, tombstones and the
rows the copy left out included. A cell whose table has no partition key does nothing but
drop a twin a stopped rebuild left."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from server.core import boot_copies, mode_steps, pg
from server.core.hashing import served_row_value, sha256_value
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_shared
from server.memory.store.shared import SHARED_PERSISTED_COLS

log = logging.getLogger("loom.memory.shared_boot")

COPY = pg_shared.COPY_STEP
UNPARTITION = "shared_unpartition"
KEY = ("org", "namespace", "memory_key")

# (org, user_id) -> the `promoted_from` entries of the summaries built from the user's
# memories that ClickHouse holds (`scope_reads.user_summary_rows`).
SummaryReader = Callable[[str, str], Awaitable[set[str]]]


def _mended(value: Any) -> Any:
    if isinstance(value, str):
        return boot_copies.storable_text(value)
    if isinstance(value, list):
        return [_mended(v) for v in value]
    return value


def _head(row: Mapping[str, Any]) -> dict[str, Any]:
    """The head of a copied row: its text mended, a tombstone's value dropped."""
    mended = {c: _mended(row[c]) for c in SHARED_PERSISTED_COLS}
    if mended["tombstoned_at"] is not None:
        mended["value"] = ""
        sha = ""
    else:
        sha = sha256_value(served_row_value(mended))
    return {
        "org": mended["org"],
        "namespace": mended["namespace"],
        "memory_key": mended["memory_key"],
        "version": int(mended["version"]),
        "content_sha256": sha,
        "row": mended,
    }


def _unstorable(row: Mapping[str, Any]) -> bool:
    """Whether Postgres cannot store the row's key or the key of one of its sources."""
    org, ns, key = (str(row[c]) for c in KEY)
    return pg.unstorable_key([org, ns, key]) or any(
        pg.unstorable_key([org, pg_shared.entry_user(e), ns, key, e])
        for e in row["promoted_from"] or []
    )


async def _partition(ch: Any) -> tuple[str, ...]:
    """The columns loom.shared is partitioned by, when it is partitioned by (org,
    namespace), the leading columns of its key; none otherwise."""
    row = await ch.query_one(
        "SELECT partition_key FROM system.tables "
        "WHERE database = currentDatabase() AND name = 'shared'"
    )
    key = str((row or {}).get("partition_key") or "").replace(" ", "").strip("()")
    return ("org", "namespace") if key == "org,namespace" else ()


def copy_step(ch: Any, unfinished: Unfinished, summaries: SummaryReader) -> mode_steps.Step:
    """The copy, refused before its first page while the erasure ledger holds a scope it
    cannot read."""
    boot_copies.refuse_unreadable(COPY, unfinished.orgs)
    left: dict[str, set[str]] | None = None
    partition: tuple[str, ...] = ()

    async def left_entries() -> dict[str, set[str]]:
        """The summary entries of each org's unfinished user erasures, read once."""
        nonlocal left, partition
        if left is None:
            partition = await _partition(ch)
            found: dict[str, set[str]] = {}
            for org, user in sorted(unfinished.users):
                entries = await summaries(org, user) | await pg_shared.summary_entries(org, user)
                found.setdefault(org, set()).update(entries)
            left = found
        return left

    def left_out(row: Mapping[str, Any], entries: Mapping[str, set[str]]) -> bool:
        org = str(row["org"])
        if unfinished.covers(org, str(row["namespace"]), "-"):
            return True
        of_org = entries.get(org, set())
        return any(
            (org, pg_shared.entry_user(e)) in unfinished.users or e in of_org
            for e in row["promoted_from"] or []
        )

    async def page(after: Any) -> mode_steps.Page:
        entries = await left_entries()
        rows, last = await boot_copies.walk(
            ch, "loom.shared", KEY, SHARED_PERSISTED_COLS, after, partition=partition
        )
        kept = [r for r in rows if not left_out(r, entries)]
        storable = [r for r in kept if not _unstorable(r)]
        if len(storable) < len(kept):
            log.warning(
                "shared copy: %d copies whose key or source Postgres cannot store left out",
                len(kept) - len(storable),
            )
        if replaced := sum(1 for r in storable if pg.unstorable(dict(r))):
            log.warning(
                "shared copy: %d copies copied with U+FFFD for text Postgres cannot store",
                replaced,
            )
        heads = [_head(r) for r in storable]

        async def insert(conn: Any) -> int:
            return await pg_shared.copy(conn, heads)

        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)


def unpartition_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    """The rebuild. Its cursor is the last partition id copied; each page reads the live
    layout first, so a run stopped after its exchange finds no partition key and only drops
    the twin, the old table."""

    async def page(after: Any) -> mode_steps.Page:
        if not await pg_shared.partitioned(ch):
            return mode_steps.Page(None, None)
        if after is None:
            await pg_shared.unpartition_start(ch)
        return mode_steps.Page(None, await pg_shared.unpartition_page(after, ch=ch))

    async def clear() -> None:
        if await pg_shared.partitioned(ch):
            await pg_shared.unpartition_finish(ch)
        else:
            await pg_shared.drop_twin(ch)

    return mode_steps.Step(page, clear)
