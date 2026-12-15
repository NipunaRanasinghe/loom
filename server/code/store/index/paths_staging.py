"""Staging of a shipped index: the batches another Loom instance uploads for an entry and
the parts of each, until the apply worker has merged a batch into the index tables.

A batch row's first version is written when part 0 arrives, with the shipment's header;
its later versions are the apply's (cursor, paths applied, outcome). The header and a
stored part never change, so the apply reads a batch that stands still. Every statement
binds its values and filters on the sort-key prefix (org, namespace, batch_id), but for
the apply worker's list of the namespaces that hold a batch to apply.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from datetime import datetime
from typing import Any, TypedDict, cast

from server.code.domain.index.blame_range import sha_text
from server.code.store.index.base import CodeRepoBase
from server.code.store.index.rows import version_now
from server.core import org_registry
from server.core.datetimes import naive_utc_now as _now

# Every column of loom.code_paths_batches: a version row carries them all.
BATCH_COLS: tuple[str, ...] = (
    "org",
    "namespace",
    "batch_id",
    "commit_sha",
    "base_sha",
    "complete",
    "total_parts",
    "header",
    "status",
    "error",
    "cursor",
    "paths_applied",
    "applied_at",
    "created_at",
    "version",
)
# What the apply writes. The rest is what the shipment is, fixed by its first version.
_APPLY_COLS = frozenset({"status", "error", "cursor", "paths_applied", "applied_at"})
# Where the first page of pending batches starts: before every batch's creation time,
# and a day past the epoch, which makes it a time in any zone a session reads it in.
_BEFORE_ANY = datetime(1970, 1, 2)


class PathsBatch(TypedDict):
    """One loom.code_paths_batches row. The FixedString shas may come back as bytes."""

    org: str
    namespace: str
    batch_id: uuid.UUID
    commit_sha: str | bytes
    base_sha: str | bytes
    complete: bool
    total_parts: int
    header: str
    status: str
    error: str
    cursor: str
    paths_applied: int
    applied_at: datetime | None
    created_at: datetime
    version: int


class PathsPart(TypedDict):
    """One stored part of a batch."""

    seq: int
    payload: str
    payload_hash: str | bytes


def _page_bound(after: PathsBatch | None) -> dict[str, Any]:
    """The parameters that bound a page of pending batches: the place of `after` in
    the list's order, or, with none, a place before every batch."""
    if after is None:
        return {
            "after_at": _BEFORE_ANY,
            "after_id": str(uuid.UUID(int=0)),
            "after_org": "",
            "after_ns": "",
        }
    return {
        "after_at": after["created_at"],
        "after_id": str(after["batch_id"]),
        "after_org": str(after["org"]),
        "after_ns": str(after["namespace"]),
    }


class PathsStagingMixin(CodeRepoBase):
    """Staged shipments of an index built by another Loom instance."""

    async def insert_paths_batch(
        self,
        org: str,
        ns: str,
        batch_id: str,
        *,
        header: str,
        commit_sha: str,
        base_sha: str,
        complete: bool,
        total_parts: int,
        created_at: datetime | None = None,
    ) -> None:
        """A batch's first version: pending, nothing applied. `created_at` orders a
        namespace's batches for the apply."""
        await self._ch.insert(
            "loom.code_paths_batches",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "batch_id": batch_id,
                    "commit_sha": commit_sha,
                    "base_sha": base_sha,
                    "complete": complete,
                    "total_parts": total_parts,
                    "header": header,
                    "status": "pending",
                    "error": "",
                    "cursor": "",
                    "paths_applied": 0,
                    "applied_at": None,
                    "created_at": created_at or _now(),
                    "version": version_now(),
                }
            ],
        )

    async def write_paths_batch(self, row: PathsBatch, **changes: Any) -> PathsBatch:
        """A newer version of `row` (as `get_paths_batch` read it) with the apply's
        `changes`: every column mirrored, the creation time kept, and a version past
        the one it was read at, whatever this host's clock. Returns the row written."""
        fixed = set(changes) - _APPLY_COLS
        if fixed:
            raise ValueError(f"code_paths_batches: {sorted(fixed)} do not change after part 0")
        read = cast(dict[str, Any], row)
        new = {col: read[col] for col in BATCH_COLS}
        # as text: ClickHouse hands the id back as a UUID and a FixedString as bytes
        new.update(
            batch_id=str(read["batch_id"]),
            commit_sha=sha_text(read["commit_sha"]),
            base_sha=sha_text(read["base_sha"]),
        )
        new.update(changes)
        new["version"] = max(version_now(), int(row["version"]) + 1)
        await self._ch.insert("loom.code_paths_batches", [new])
        return cast(PathsBatch, new)

    async def get_paths_batch(self, org: str, ns: str, batch_id: str) -> PathsBatch | None:
        row = await self._ch.query_one(
            """
            SELECT * FROM loom.code_paths_batches FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID}
            """,
            {"org": org, "ns": ns, "bid": batch_id},
        )
        return cast(PathsBatch, row) if row is not None else None

    async def newest_paths_batch_at(self, org: str, ns: str) -> datetime | None:
        """When the namespace's newest batch was created; None when it holds none."""
        row = await self._ch.query_one(
            """
            SELECT max(created_at) AS at, count() AS n FROM loom.code_paths_batches
            WHERE org = {org:String} AND namespace = {ns:String}
            """,
            {"org": org, "ns": ns},
        )
        return cast(datetime, row["at"]) if row and int(row["n"]) else None

    async def later_paths_batch_begun(self, org: str, ns: str, created_at: datetime) -> bool:
        """Whether the apply of a batch the namespace created after `created_at` has
        begun: one that is applied, or one whose row has a cursor, which the worker
        writes when it takes the batch, before it reads a part of it. A batch that
        was taken and then failed counts too, whether or not it wrote a row of the
        index. A namespace's creation times are distinct, a second or
        more apart (`code.paths_ingest` starts its batches one at a time), so the
        strict comparison leaves out exactly the batch asked about and the ones before
        it."""
        row = await self._ch.query_one(
            """
            SELECT batch_id FROM loom.code_paths_batches FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND created_at > {at:DateTime}
              AND (status = 'applied' OR cursor != '')
            LIMIT 1
            """,
            {"org": org, "ns": ns, "at": created_at},
        )
        return row is not None

    async def pending_paths_batches(
        self,
        org: str = "",
        ns: str = "",
        *,
        namespaces: int = 150,
        after: PathsBatch | None = None,
        refused: Collection[str] = (),
    ) -> list[PathsBatch]:
        """Each namespace's oldest ready batch, the oldest first: a page of at most
        `namespaces` namespaces, or, with `org` and `ns`, that namespace's alone, on
        the sort-key prefix of both tables. The apply worker lists the namespaces to
        visit with the first form and reads the batch to take, under the namespace's
        lease, with the second.

        `after` is the last batch of a page: the next page holds the namespaces whose
        oldest ready batch comes after it in the list's order. That order is by creation
        time and batch id, then by org and namespace: an uploader names its batches, so
        two namespaces can hold one id created in one second, and the list keeps them
        apart. The bound is put on each namespace's oldest ready batch, not on its
        batches, so a namespace of an earlier page is not named again by a younger batch
        while its oldest one is still ready.

        A pending batch is ready once every part of it has arrived: one still missing a
        part is passed over, so an upload that never finishes holds nothing back. A
        pending batch the worker has taken (its row has a cursor) is ready whatever
        parts are stored: one whose parts expired is then read again, fails in the
        apply and is settled, where it would stay pending and never be read.

        The batches of the `refused` orgs (`org_registry.work_refused`) are left out:
        they wait as they are and take no place on the page."""
        params: dict[str, Any] = {"org": org, "ns": ns, "lim": int(namespaces)}
        left_out = org_registry.ch_refused_sql("b.org", refused, params)
        rows = await self._ch.query_all(
            """
            SELECT *
            FROM (
                SELECT b.*
                FROM loom.code_paths_batches AS b FINAL
                LEFT JOIN (
                    SELECT org, namespace, batch_id, toUInt32(countDistinct(seq)) AS received
                    FROM loom.code_paths_parts
                    WHERE {ns:String} = '' OR (org = {org:String} AND namespace = {ns:String})
                    GROUP BY org, namespace, batch_id
                ) AS parts ON parts.batch_id = b.batch_id
                    AND parts.org = b.org AND parts.namespace = b.namespace
                WHERE b.status = 'pending'
                  AND (b.cursor != '' OR parts.received >= b.total_parts)
                  AND ({ns:String} = '' OR (b.org = {org:String} AND b.namespace = {ns:String}))"""
            + left_out
            + """
                ORDER BY b.created_at, b.batch_id
                LIMIT 1 BY b.org, b.namespace
            )
            WHERE (created_at, batch_id, org, namespace)
                > ({after_at:DateTime}, {after_id:UUID}, {after_org:String}, {after_ns:String})
            ORDER BY created_at, batch_id, org, namespace
            LIMIT {lim:UInt32}
            """,
            {**params, **_page_bound(after)},
        )
        return cast(list[PathsBatch], rows)

    async def insert_paths_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        await self._ch.insert(
            "loom.code_paths_parts",
            [
                {
                    "org": org,
                    "namespace": ns,
                    "batch_id": batch_id,
                    "seq": seq,
                    "payload": payload,
                    "payload_hash": payload_hash,
                    "created_at": _now(),
                }
            ],
        )

    async def paths_part_hash(self, org: str, ns: str, batch_id: str, seq: int) -> str:
        """The stored hash of one part; '' when the part is not stored."""
        row = await self._ch.query_one(
            """
            SELECT argMax(payload_hash, created_at) AS stored_hash, count() AS n
            FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID} AND seq = {seq:UInt32}
            """,
            {"org": org, "ns": ns, "bid": batch_id, "seq": int(seq)},
        )
        return sha_text(row["stored_hash"]) if row and int(row["n"]) else ""

    async def paths_parts_received(self, org: str, ns: str, batch_id: str) -> list[int]:
        """The numbers of the batch's stored parts, ascending."""
        rows = await self._ch.query_all(
            """
            SELECT DISTINCT seq FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID}
            ORDER BY seq
            """,
            {"org": org, "ns": ns, "bid": batch_id},
        )
        return [int(r["seq"]) for r in rows]

    async def paths_parts(
        self, org: str, ns: str, batch_id: str, first_seq: int, limit: int
    ) -> list[PathsPart]:
        """Up to `limit` stored parts of the batch from part `first_seq` on, in order."""
        rows = await self._ch.query_all(
            """
            SELECT seq, argMax(payload, created_at) AS payload,
                   argMax(payload_hash, created_at) AS payload_hash
            FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID} AND seq >= {first:UInt32}
            GROUP BY seq ORDER BY seq
            LIMIT {lim:UInt32}
            """,
            {"org": org, "ns": ns, "bid": batch_id, "first": int(first_seq), "lim": int(limit)},
        )
        return cast(list[PathsPart], rows)

    async def paths_parts_named(
        self, org: str, ns: str, batch_id: str, parts: Mapping[int, str]
    ) -> list[PathsPart]:
        """The batch's stored parts named by (seq, content hash), once each, in order:
        under the Postgres authority a `code_paths` job records the hash of each part
        it takes (`pg_paths_jobs`), and the apply reads those."""
        rows = await self._ch.query_all(
            """
            SELECT seq, payload, payload_hash FROM loom.code_paths_parts
            WHERE org = {org:String} AND namespace = {ns:String}
              AND batch_id = {bid:UUID}
              AND (seq, payload_hash) IN {parts:Array(Tuple(UInt32, String))}
            ORDER BY seq
            LIMIT 1 BY seq, payload_hash
            """,
            {"org": org, "ns": ns, "bid": batch_id, "parts": sorted(parts.items())},
        )
        return cast(list[PathsPart], rows)
