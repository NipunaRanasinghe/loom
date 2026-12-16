"""Context offload heads under the Postgres authority: `loom.context_offloads`, one per
(org, namespace, blob_key), holding the offload's metadata and where its bytes are
(docs/architecture/storage-layout.md, "Context offloads"). The offload's own statements on
the table are here; the erasure's are in server/erasure/store (`steps_pg`, `org_scope`),
which cannot import this module.

A head's `location` is an object in the document bucket (`s3://<bucket>/<key>`, the key
ending in the head's `write_id`) or a ClickHouse `loom.context_blobs` row (`ch:<key>`),
which its own TTL removes after `bytes_expires_at`. Times are whole seconds, as
ClickHouse's DateTime keeps them, so a head expires when the row it replaced would have.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Collection, Sequence
from dataclasses import astuple, dataclass, fields
from datetime import datetime
from typing import Any

from server.core import object_store, pg

CH_LOCATION = "ch:"
# The key of a ClickHouse row holding an offload's bytes: '#' is outside the caller's key
# pattern, so no caller's key is one.
CH_KEY_PREFIX = "#offload/"


@dataclass(frozen=True)
class Offload:
    """What a write of an offload sets: all of its head but where its bytes are."""

    org: str
    namespace: str
    blob_key: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    summary: str
    content_type: str
    sha256: str
    content_bytes: int
    created_at: datetime
    expires_at: datetime


@dataclass(frozen=True)
class Head(Offload):
    """A key's head: the write's fields and the bytes they name."""

    write_id: uuid.UUID
    location: str
    # The expiry of a `ch:` location's row; None for an object, which has no TTL.
    bytes_expires_at: datetime | None


_COLUMNS = tuple(f.name for f in fields(Head))
_SELECT = f"SELECT {', '.join(_COLUMNS)} FROM loom.context_offloads"
_KEY = "org = $1 AND namespace = $2 AND blob_key = $3"


def _head(row: Any) -> Head:
    return Head(**{c: row[c] for c in _COLUMNS})


def ch_location(blob_key: str) -> str:
    return CH_LOCATION + blob_key


def ch_key(location: str) -> str | None:
    """The `loom.context_blobs` key a `ch:` location names; None for an object."""
    return location[len(CH_LOCATION) :] if location.startswith(CH_LOCATION) else None


async def read(org: str, namespace: str, blob_key: str) -> Head | None:
    """The key's head while it has not expired."""
    row = await pg.fetchrow(
        f"{_SELECT} WHERE {_KEY} AND expires_at > now()", org, namespace, blob_key
    )
    return None if row is None else _head(row)


async def refresh(held: Head, new: Offload) -> bool:
    """A repeat of the content `held` holds: its expiry, summary, type, writer and time take
    `new`'s, unless the head has moved to another write or expired since it was read.
    Whether it did."""
    status = await pg.execute(
        "UPDATE loom.context_offloads SET expires_at = $5, summary = $6, content_type = $7, "
        f"agent = $8, session_id = $9, run_id = $10, created_at = $11 WHERE {_KEY} "
        "AND write_id = $4 AND expires_at > now()",
        held.org,
        held.namespace,
        held.blob_key,
        held.write_id,
        new.expires_at,
        new.summary,
        new.content_type,
        new.agent,
        new.session_id,
        new.run_id,
        new.created_at,
    )
    return status == "UPDATE 1"


_INSERT = (
    f"INSERT INTO loom.context_offloads ({', '.join(_COLUMNS)}) "
    f"VALUES ({', '.join(f'${n}' for n in range(1, len(_COLUMNS) + 1))}) "
    "ON CONFLICT (org, namespace, blob_key) DO NOTHING RETURNING write_id"
)
_REPLACE = (
    "UPDATE loom.context_offloads SET "
    + ", ".join(f"{c} = ${n}" for n, c in enumerate(_COLUMNS, 1) if n > 3)
    + f" WHERE {_KEY}"
)


async def write(head: Head) -> str | None:
    """`head` as the key's head, in one transaction: the location of the write it replaced,
    or None for a key that had none. A concurrent first write of the key waits on the row
    the other inserted, then replaces it, so each replaced location is returned to one
    writer alone."""
    async with pg.transaction() as conn:
        while True:
            if await conn.fetchval(_INSERT, *astuple(head)) is not None:
                return None
            replaced = await conn.fetchval(
                f"SELECT location FROM loom.context_offloads WHERE {_KEY} FOR UPDATE",
                head.org,
                head.namespace,
                head.blob_key,
            )
            if replaced is not None:
                await conn.execute(_REPLACE, *astuple(head))
                return str(replaced)
            # Deleted (expired, erased) between the insert and the lock: insert again.


# --- retention: the memory plane's Postgres retention worker ------------------------------

_EXPIRED = (
    "SELECT org, namespace, blob_key, location, expires_at "
    "FROM loom.context_offloads WHERE expires_at < now() "
    "AND expires_at >= coalesce($2::timestamptz, '-infinity') ORDER BY expires_at LIMIT $1"
)
# The heads picked that are still expired: a write since replaced the head with one that
# expires later.
_DELETE_PICKED = """
WITH gone AS (
    DELETE FROM loom.context_offloads c
    USING unnest($1::text[], $2::text[], $3::text[]) AS p(org, namespace, blob_key)
    WHERE c.org = p.org AND c.namespace = p.namespace AND c.blob_key = p.blob_key
      AND c.expires_at < now()
    RETURNING 1
)
SELECT count(*) FROM gone
"""


async def sweep_expired(limit: int, after: datetime | None = None) -> tuple[int, datetime | None]:
    """Delete up to `limit` expired heads, oldest first from `after` (the worker's cursor),
    their objects first: a head that expired is never refreshed again, so its object is no
    longer read. A head a write replaced since the read is kept, and that write deletes the
    object it replaced. Returns how many heads went and the latest expiry read."""
    rows = await pg.fetch(_EXPIRED, limit, after)
    if not rows:
        return 0, None
    await object_store.delete_locations([r["location"] for r in rows])
    gone = await pg.fetchval(
        _DELETE_PICKED,
        [r["org"] for r in rows],
        [r["namespace"] for r in rows],
        [r["blob_key"] for r in rows],
    )
    return int(gone or 0), max(r["expires_at"] for r in rows)


async def expired_age(after: datetime | None = None) -> float:
    """Seconds since the first head `sweep_expired` would delete from `after` expired; 0 for
    none."""
    age = await pg.fetchval(
        "SELECT extract(epoch FROM now() - expires_at) FROM loom.context_offloads "
        "WHERE expires_at < now() AND expires_at >= coalesce($1::timestamptz, '-infinity') "
        "ORDER BY expires_at LIMIT 1",
        after,
    )
    return float(age or 0)


_Write = tuple[str, str, uuid.UUID]


async def named(writes: Collection[_Write]) -> set[_Write]:
    """The (org, namespace, write id) of `writes` a head names: one probe of the write id
    index."""
    if not writes:
        return set()
    rows = await pg.fetch(
        "SELECT c.org, c.namespace, c.write_id FROM loom.context_offloads c "
        "JOIN unnest($1::text[], $2::text[], $3::uuid[]) AS w(org, namespace, write_id) "
        "ON c.org = w.org AND c.namespace = w.namespace AND c.write_id = w.write_id",
        [w[0] for w in writes],
        [w[1] for w in writes],
        [w[2] for w in writes],
    )
    return {(r["org"], r["namespace"], r["write_id"]) for r in rows}


# --- the first boot's copy of ClickHouse's offloads -----------------------------------------

_COPY_WALK = ("walk_org", "walk_namespace", "walk_key")


async def lock_copy(conn: Any) -> tuple[str, str, str] | None:
    """In `conn`'s transaction, the copy's walk row locked, so the pages of processes
    booting together queue: the last (org, namespace, blob_key) a page copied, ('', '', '')
    at the start, or None once the copy has ended."""
    await conn.execute(
        "INSERT INTO loom.offloads_backfill (id) VALUES (true) ON CONFLICT (id) DO NOTHING"
    )
    row = await conn.fetchrow(
        "SELECT copied_through, walk_org, walk_namespace, walk_key "
        "FROM loom.offloads_backfill WHERE id FOR NO KEY UPDATE"
    )
    if row["copied_through"] is not None:
        return None
    org, namespace, key = (json.loads(row[c]) if row[c] else "" for c in _COPY_WALK)
    return org, namespace, key


async def advance_copy(conn: Any, last: tuple[str, str, str]) -> None:
    """Save `last`, the page's last key, as JSON: a key Postgres cannot store as text still
    saves."""
    await conn.execute(
        "UPDATE loom.offloads_backfill SET walk_org = $1, walk_namespace = $2, walk_key = $3 "
        "WHERE id",
        *(json.dumps(part) for part in last),
    )


async def end_copy(conn: Any) -> None:
    await conn.execute(
        "UPDATE loom.offloads_backfill SET copied_through = now(), walk_org = '', "
        "walk_namespace = '', walk_key = '' WHERE id"
    )


async def copy_ended() -> bool:
    """Whether the copy has ended; no row is a copy not started."""
    return bool(await pg.fetchval("SELECT copied_through IS NOT NULL FROM loom.offloads_backfill"))


async def insert_copied(conn: Any, heads: Sequence[Head]) -> int:
    """Insert the copied heads, each kept where its key has a head (a page read again after
    a stop); returns how many."""
    if not heads:
        return 0
    columns = list(zip(*(astuple(h) for h in heads), strict=True))
    types = {
        "content_bytes": "bigint",
        "created_at": "timestamptz",
        "expires_at": "timestamptz",
        "write_id": "uuid",
        "bytes_expires_at": "timestamptz",
    }
    unnest = ", ".join(f"${n}::{types.get(c, 'text')}[]" for n, c in enumerate(_COLUMNS, 1))
    n = await conn.fetchval(
        f"WITH added AS (INSERT INTO loom.context_offloads ({', '.join(_COLUMNS)}) "
        f"SELECT * FROM unnest({unnest}) ON CONFLICT (org, namespace, blob_key) DO NOTHING "
        "RETURNING 1) SELECT count(*) FROM added",
        *(list(c) for c in columns),
    )
    return int(n or 0)


# --- loom reconcile --------------------------------------------------------------------------


async def orgs_with_heads() -> list[str]:
    """Every org holding a head, live or not."""
    rows = await pg.fetch("SELECT DISTINCT org FROM loom.context_offloads ORDER BY org")
    return [str(r["org"]) for r in rows]


async def bucket_heads(org: str, under: str) -> AsyncIterator[Any]:
    """`org`'s live heads whose bytes are objects under `under` (`s3://<bucket>/<prefix>`),
    in their keys' byte order, the order a bucket lists keys in: one statement, read
    through a cursor."""
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        async for row in conn.cursor(
            "SELECT namespace, blob_key, write_id, location FROM loom.context_offloads "
            "WHERE org = $1 AND starts_with(location, $2) AND expires_at > now() "
            'ORDER BY location COLLATE "C"',
            org,
            under,
        ):
            yield row


async def row_heads(org: str, *, after: tuple[str, str], limit: int) -> list[Any]:
    """A page of `org`'s live heads whose bytes are ClickHouse rows, past
    (namespace, blob_key) `after` in key order."""
    return await pg.fetch(
        "SELECT namespace, blob_key, write_id, location, sha256 FROM loom.context_offloads "
        f"WHERE org = $1 AND starts_with(location, '{CH_LOCATION}') AND expires_at > now() "
        "AND (namespace, blob_key) > ($2, $3) ORDER BY namespace, blob_key LIMIT $4",
        org,
        after[0],
        after[1],
        limit,
    )


async def delete_heads(org: str, gone: Sequence[tuple[str, str, uuid.UUID]]) -> int:
    """The heads of `org` keyed (namespace, blob_key) that still name write `write_id`."""
    if not gone:
        return 0
    n = await pg.fetchval(
        "WITH gone AS (DELETE FROM loom.context_offloads c "
        "USING unnest($2::text[], $3::text[], $4::uuid[]) AS g(namespace, blob_key, write_id) "
        "WHERE c.org = $1 AND c.namespace = g.namespace AND c.blob_key = g.blob_key "
        "AND c.write_id = g.write_id RETURNING 1) SELECT count(*) FROM gone",
        org,
        [g[0] for g in gone],
        [g[1] for g in gone],
        [g[2] for g in gone],
    )
    return int(n or 0)
