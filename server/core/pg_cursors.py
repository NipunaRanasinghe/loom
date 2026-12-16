"""Consumers' positions and states in Postgres mode (`loom.cursors`, with the entries of
each head's maps in `loom.cursor_entries`): every statement on both tables, the namespace
erasure's included. A head is one row keyed `(org, consumer, namespace, scope)`; each entry
of a map it keeps by document is one row under that key plus `(map, entry)`. The org
deletion's generic batch delete (`server/erasure/store/org_scope.py`) is the one statement
outside this module. The protocol is docs/architecture/storage-layout.md, "Cursors".

The module knows the tables' columns but no consumer's meaning of them: a writer passes
the columns already split (`Row`), a read that filters on a value takes it from its
caller, and the reads return the stored text. Each statement stands alone, or in
`copy_page`'s transaction. A ClickHouse-only deployment has no such tables.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, NamedTuple

from server.core import pg

# The record of a copy into these tables is the head of its consumer under org '',
# namespace '' and scope '': its value is `DONE` once the copy ended, else the key of the
# last page it committed.
DONE = "done"


class NotCopied(RuntimeError):
    """A consumer's copy into Postgres has not ended: nothing may read, write or erase its
    rows before it has."""


@dataclass(frozen=True, slots=True)
class Row:
    """A head's columns, and its members: map -> entry -> member text."""

    source_id: str = ""
    value: str = ""
    detail: str = ""
    status: str = ""
    last_synced_at: datetime | None = None
    verified_gap_s: int | None = None
    members: Mapping[str, Mapping[str, str]] = field(default_factory=dict)


class Head(NamedTuple):
    """A head as the keyed reads return it."""

    org: str
    namespace: str
    scope: str
    value: str
    detail: str


class Member(NamedTuple):
    org: str
    namespace: str
    scope: str
    map: str
    member: str


# The copies this process has seen end: a copy never runs again once it has, short of a
# Postgres restore, for which every process is stopped.
_done: set[str] = set()

_RECORD = (
    "SELECT value FROM loom.cursors "
    "WHERE org = '' AND consumer = $1 AND namespace = '' AND scope = ''"
)


async def require_done(record: str) -> None:
    """Raise NotCopied until the copy whose record is `record` has ended: one read of the
    record a process, kept once it reads `DONE`."""
    if record in _done:
        return
    if await pg.fetchval(_RECORD, record) != DONE:
        raise NotCopied(
            f"the copy of {record} into Postgres has not ended: run `loom migrate`, "
            "or start a server, which runs it at boot"
        )
    _done.add(record)


async def copy_position(conn: Any, record: str) -> str:
    """The position of the copy whose record is `record`, on `conn`: `DONE`, the key of its
    last committed page, or ''."""
    return str(await conn.fetchval(_RECORD, record) or "")


# The head upserted; the key's members the row no longer holds deleted; the rest written,
# but those whose text is unchanged, which never reach ON CONFLICT: its row lock would
# write WAL and dirty the page of every member a put sends.
_PUT = """
WITH head AS (
    INSERT INTO loom.cursors AS c (org, consumer, namespace, scope, source_id, value, detail,
        status, last_synced_at, verified_gap_s, updated_at)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, clock_timestamp())
    ON CONFLICT (org, consumer, namespace, scope) DO UPDATE SET
        source_id = EXCLUDED.source_id, value = EXCLUDED.value, detail = EXCLUDED.detail,
        status = EXCLUDED.status, last_synced_at = EXCLUDED.last_synced_at,
        verified_gap_s = EXCLUDED.verified_gap_s, updated_at = EXCLUDED.updated_at
), sent AS (
    SELECT * FROM unnest($11::text[], $12::text[], $13::text[]) AS s(map, entry, member)
), gone AS (
    DELETE FROM loom.cursor_entries e
    WHERE e.org = $1 AND e.consumer = $2 AND e.namespace = $3 AND e.scope = $4
      AND NOT EXISTS (SELECT 1 FROM sent s WHERE s.map = e.map AND s.entry = e.entry)
)
INSERT INTO loom.cursor_entries AS e (org, consumer, namespace, scope, map, entry, member)
SELECT $1, $2, $3, $4, s.map, s.entry, s.member FROM sent s
LEFT JOIN loom.cursor_entries o ON o.org = $1 AND o.consumer = $2 AND o.namespace = $3
    AND o.scope = $4 AND o.map = s.map AND o.entry = s.entry
WHERE o.member IS DISTINCT FROM s.member
ON CONFLICT (org, consumer, namespace, scope, map, entry) DO UPDATE SET member = EXCLUDED.member
"""


def _flat(members: Mapping[str, Mapping[str, str]]) -> tuple[list[str], list[str], list[str]]:
    maps: list[str] = []
    keys: list[str] = []
    texts: list[str] = []
    for name, held in members.items():
        for entry, text in held.items():
            maps.append(name)
            keys.append(entry)
            texts.append(text)
    return maps, keys, texts


async def put(org: str, consumer: str, namespace: str, scope: str, row: Row) -> None:
    """Write the head and its members in one statement: a member the row no longer holds
    is deleted, and one whose text is unchanged is not written."""
    await pg.execute(
        _PUT,
        org,
        consumer,
        namespace,
        scope,
        row.source_id,
        row.value,
        row.detail,
        row.status,
        row.last_synced_at,
        row.verified_gap_s,
        *_flat(row.members),
    )


_GET_MANY = """
SELECT k.org, k.namespace, k.scope, c.value, c.detail
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) AS k(org, namespace, scope, source_id)
JOIN loom.cursors c ON c.org = k.org AND c.consumer = $1 AND c.namespace = k.namespace
    AND c.scope = k.scope AND c.source_id = k.source_id
"""


async def get_many(consumer: str, keys: Sequence[tuple[str, str, str, str]]) -> list[Head]:
    """The heads of `keys`, each `(org, namespace, scope, source_id)`, in one statement: a
    head written for another source id is not among them."""
    if not keys:
        return []
    rows = await pg.fetch(
        _GET_MANY, consumer, *(list(column) for column in zip(*keys, strict=True))
    )
    return [Head(r["org"], r["namespace"], r["scope"], r["value"], r["detail"]) for r in rows]


async def members(consumer: str, org: str, namespace: str, scope: str) -> list[tuple[str, str]]:
    """Every member of a head, `(map, member text)`, in key order: one read of the head's
    primary-key range."""
    rows = await pg.fetch(
        "SELECT map, member FROM loom.cursor_entries "
        "WHERE org = $1 AND consumer = $2 AND namespace = $3 AND scope = $4 "
        "ORDER BY map, entry",
        org,
        consumer,
        namespace,
        scope,
    )
    return [(r["map"], r["member"]) for r in rows]


async def details(consumer: str, org: str, namespace: str) -> list[str]:
    """The `detail` of every head of a namespace, in scope order: one read of the primary
    key's `(org, consumer, namespace)` range. A head's maps by document are not in it."""
    rows = await pg.fetch(
        "SELECT detail FROM loom.cursors "
        "WHERE org = $1 AND consumer = $2 AND namespace = $3 ORDER BY scope",
        org,
        consumer,
        namespace,
    )
    return [r["detail"] for r in rows]


_ENTRIES = """
SELECT n.org, n.namespace, n.scope, e.map, e.member
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[])
    AS n(org, namespace, scope, map, entry)
JOIN loom.cursor_entries e ON e.org = n.org AND e.consumer = $1 AND e.namespace = n.namespace
    AND e.scope = n.scope AND e.map = n.map AND e.entry = n.entry
ORDER BY n.org, n.namespace, n.scope, e.map, e.entry
"""


async def entries(consumer: str, wanted: Sequence[tuple[str, str, str, str, str]]) -> list[Member]:
    """The named members, each `(org, namespace, scope, map, entry)`, by primary key in one
    statement; one that is not stored is left out."""
    if not wanted:
        return []
    rows = await pg.fetch(
        _ENTRIES, consumer, *(list(column) for column in zip(*wanted, strict=True))
    )
    return [Member(r["org"], r["namespace"], r["scope"], r["map"], r["member"]) for r in rows]


_COPY_HEADS = """
INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, value, detail, status,
    last_synced_at, verified_gap_s)
SELECT h.org, $1, h.namespace, h.scope, h.source_id, h.value, h.detail, h.status,
    h.last_synced_at, h.verified_gap_s
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[],
    $9::timestamptz[], $10::bigint[])
    AS h(org, namespace, scope, source_id, value, detail, status, last_synced_at, verified_gap_s)
ON CONFLICT (org, consumer, namespace, scope) DO NOTHING
RETURNING org, namespace, scope
"""
_SET_RECORD = """
INSERT INTO loom.cursors (org, consumer, namespace, scope, value) VALUES ('', $1, '', '', $2)
ON CONFLICT (org, consumer, namespace, scope)
DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp()
"""
_ENTRY_COLUMNS = ("org", "consumer", "namespace", "scope", "map", "entry", "member")


async def copy_page(
    conn: Any,
    consumer: str,
    heads: Sequence[tuple[tuple[str, str, str], Row]],
    *,
    record: str,
    position: str,
) -> tuple[int, int]:
    """One page of a copy in one transaction on `conn`: the heads Postgres does not hold
    yet, keyed `(org, namespace, scope)`, with their members, and the record moved to
    `position`. A head Postgres holds is kept with its members. The heads and members
    inserted."""
    async with conn.transaction():
        inserted: list[Any] = []
        if heads:
            rows = [
                (
                    org,
                    namespace,
                    scope,
                    row.source_id,
                    row.value,
                    row.detail,
                    row.status,
                    row.last_synced_at,
                    row.verified_gap_s,
                )
                for (org, namespace, scope), row in heads
            ]
            columns = [list(column) for column in zip(*rows, strict=True)]
            inserted = await conn.fetch(_COPY_HEADS, consumer, *columns)
        new = {(r["org"], r["namespace"], r["scope"]) for r in inserted}
        records = [
            (org, consumer, namespace, scope, name, entry, text)
            for (org, namespace, scope), row in heads
            if (org, namespace, scope) in new
            for name, held in row.members.items()
            for entry, text in held.items()
        ]
        if records:
            await conn.copy_records_to_table(
                "cursor_entries", schema_name="loom", records=records, columns=_ENTRY_COLUMNS
            )
        await conn.execute(_SET_RECORD, record, position)
    return len(new), len(records)


async def delete_namespaces(conn: Any, org: str, consumer: str, namespaces: Sequence[str]) -> int:
    """The consumer's heads and members in `namespaces` of `org`, deleted on `conn`: the
    namespace erasure's statements. The heads deleted."""
    names = sorted(set(namespaces))
    await conn.execute(
        "DELETE FROM loom.cursor_entries "
        "WHERE org = $1 AND consumer = $2 AND namespace = ANY($3::text[])",
        org,
        consumer,
        names,
    )
    return int(
        await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.cursors "
            "WHERE org = $1 AND consumer = $2 AND namespace = ANY($3::text[]) RETURNING 1) "
            "SELECT count(*) FROM gone",
            org,
            consumer,
            names,
        )
    )


__all__ = [
    "DONE",
    "Head",
    "Member",
    "NotCopied",
    "Row",
    "copy_page",
    "copy_position",
    "delete_namespaces",
    "entries",
    "get_many",
    "members",
    "put",
    "require_done",
]
