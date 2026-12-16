"""Working-memory blocks under the Postgres authority: one row of `loom.working_memory` per
live block, written in one transaction and read by key (schemas/pg_migrations/
059_working_memory.sql). A delete removes the row. ClickHouse holds none of these writes.

A write takes the refusal locks of the block's namespace and user (`refusals.lock_postgres`,
so an erasure running a page refuses it at once), then holds the block's row lock from its
read to its commit: concurrent writes to one block each build on the last. A missing block
is first inserted as a placeholder (`_PLACEHOLDER_VERSION`), so two first writes find one
row to lock, and a write queued behind a delete inserts it again. The placeholder never
commits: the write replaces it, or rolls back with it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc, to_naive_utc_second
from server.core.errors import ValidationError
from server.identity.domain.read_scope import ReadFilters, pg_scope_and
from server.memory.store import refusals
from server.memory.store.rows import next_version, version_over

IDENTITY = ("org", "namespace", "agent", "user_id", "session_id", "run_id")
KEY = (*IDENTITY, "block_key")
COLUMNS = (*KEY, "content", "char_limit", "created_at", "updated_at", "version")
# Postgres refuses a btree entry over 2,704 bytes; the key's columns stay within this bound,
# which leaves room for the entry's headers.
# not a setting: Postgres's btree entry limit fixes it
_KEY_MAX_BYTES = 2560

# The version of the placeholder a write inserts for a missing block, which no committed row
# holds: a copied block is stored at version 1 at least.
_PLACEHOLDER_VERSION = 0

_KEY_WHERE = " AND ".join(f"{c} = ${i}" for i, c in enumerate(KEY, start=1))
# A missing block inserted as a placeholder, or the stored one locked, in one statement:
# `WHERE false` updates nothing but locks the conflicting row, and a row deleted while the
# statement waited for it sends the statement back to the insert. The placeholder's
# char_limit of 1 only passes the table's CHECK.
_LOCK = (
    f"INSERT INTO loom.working_memory ({', '.join(COLUMNS)}) "
    f"VALUES ($1, $2, $3, $4, $5, $6, $7, '', 1, now(), now(), {_PLACEHOLDER_VERSION}) "
    f"ON CONFLICT ({', '.join(KEY)}) DO UPDATE SET version = EXCLUDED.version WHERE false"
)
_HEAD = (
    f"SELECT content, char_limit, version, created_at FROM loom.working_memory WHERE {_KEY_WHERE}"
)
_UPDATE = (
    "UPDATE loom.working_memory SET content = $8, char_limit = $9, updated_at = now(), "
    f"version = $10 WHERE {_KEY_WHERE}"
)
_DELETE = f"DELETE FROM loom.working_memory WHERE {_KEY_WHERE}"

# A change: the new content and char_limit from the live head (None for a missing or
# deleted block), raising to write nothing. Both stores' writes take one.
Change = Callable[[dict[str, Any] | None], tuple[str, int]]


def unstorable_key(identity: Mapping[str, Any], block_key: str) -> bool:
    """Whether Postgres cannot store or index the block's key: a NUL or a lone surrogate in
    one of its columns, or a key over `_KEY_MAX_BYTES`. No row holds such a key."""
    parts = _key(identity, block_key)
    if pg.unstorable(parts):
        return True
    return sum(len(p.encode()) for p in parts) > _KEY_MAX_BYTES


def _key(identity: Mapping[str, Any], block_key: str) -> list[str]:
    return [str(identity[c]) for c in IDENTITY] + [block_key]


async def write(
    identity: Mapping[str, Any], block_key: str, change: Change, *, delete: bool = False
) -> dict[str, Any]:
    """Write the block from its live head in one transaction: `change(head)`, then the row
    updated to its result, or deleted with `delete`. Returns the row written (for a delete,
    the head it removed). A write whose commit's answer was lost raises
    `pg.PostgresUnavailableError` with `outcome_unknown`; every other failure wrote
    nothing. The content is checked for what Postgres cannot store before the update."""
    key = _key(identity, block_key)
    async with pg.transaction() as conn:
        await refusals.lock_postgres(conn, [identity])
        await conn.execute(_LOCK, *key)
        stored = await conn.fetchrow(_HEAD, *key)
        head = None if stored["version"] == _PLACEHOLDER_VERSION else dict(stored)
        content, char_limit = change(head)
        row = {
            "block_key": block_key,
            "content": content,
            "char_limit": char_limit,
            "version": version_over(int(stored["version"])) if head else next_version(),
        }
        if delete:
            await conn.execute(_DELETE, *key)
            return row
        if pg.unstorable(content):
            raise ValidationError(
                "content holds a NUL character or a lone surrogate, which Postgres cannot store"
            )
        await conn.execute(_UPDATE, *key, content, char_limit, row["version"])
    return row


def _block(row: Mapping[str, Any]) -> dict[str, Any]:
    """A read row as the ClickHouse read returns it: times as naive UTC to the second."""
    out = dict(row)
    for c in ("created_at", "updated_at"):
        if out.get(c) is not None:
            out[c] = to_naive_utc_second(out[c])
    return out


async def get(identity: Mapping[str, Any], block_key: str) -> dict[str, Any] | None:
    """The block's row; None for a missing block or a key no row can hold."""
    if unstorable_key(identity, block_key):
        return None
    row = await pg.fetchrow(
        "SELECT block_key, content, char_limit, version, created_at, updated_at "
        f"FROM loom.working_memory WHERE {_KEY_WHERE}",
        *_key(identity, block_key),
    )
    return None if row is None else _block(row)


async def blocks(
    identity: Mapping[str, Any], block_keys: Sequence[str], limit: int
) -> list[dict[str, Any]]:
    """The identity's blocks in `block_key` order, only `block_keys` when given."""
    if unstorable_key(identity, ""):
        return []
    args: list[Any] = [str(identity[c]) for c in IDENTITY]
    where = " AND ".join(f"{c} = ${i}" for i, c in enumerate(IDENTITY, start=1))
    if block_keys:
        args.append([k for k in block_keys if not pg.unstorable(k)])
        where += f" AND block_key = ANY(${len(args)}::text[])"
    args.append(limit)
    rows = await pg.fetch(
        "SELECT block_key, content, char_limit, version, updated_at FROM loom.working_memory "
        f"WHERE {where} ORDER BY block_key LIMIT ${len(args)}",
        *args,
    )
    return [_block(r) for r in rows]


async def _newest(
    where: str, args: list[Any], scope: ReadFilters, limit: int
) -> list[dict[str, Any]]:
    """Blocks matching `where`, newest first, inside the read scope `scope`."""
    where += pg_scope_and(scope, args)
    if pg.unstorable(args):
        return []  # no row holds what Postgres cannot store
    args.append(limit)
    rows = await pg.fetch(
        "SELECT block_key, content, version, updated_at FROM loom.working_memory "
        f"WHERE {where} ORDER BY updated_at DESC, block_key LIMIT ${len(args)}",
        *args,
    )
    return [_block(r) for r in rows]


async def run_blocks(
    org: str, namespace: str, run_id: str, *, scope: ReadFilters, limit: int
) -> list[dict[str, Any]]:
    """The run's blocks (`working_memory_by_run`), newest first."""
    where = "org = $1 AND namespace = $2 AND run_id = $3 AND run_id <> '-'"
    return await _newest(where, [org, namespace, run_id], scope, limit)


async def session_blocks(
    org: str,
    namespace: str,
    session_id: str,
    *,
    agent: str,
    user_id: str,
    scope: ReadFilters,
    limit: int,
) -> list[dict[str, Any]]:
    """The session's blocks written without a run (`working_memory_by_session`), newest
    first, of the user and the agent when named ('' names neither)."""
    where = "org = $1 AND namespace = $2 AND session_id = $3 AND run_id = '-'"
    args: list[Any] = [org, namespace, session_id]
    if user_id:
        args.append(user_id)
        where += f" AND user_id = ${len(args)}"
    if agent:
        args.append(agent)
        where += f" AND agent = ${len(args)}"
    return await _newest(where, args, scope, limit)


async def counts(orgs: Sequence[str], keys: Sequence[str] | None) -> list[dict[str, Any]]:
    """The blocks per (org, namespace) of `orgs`, of the `org/namespace` pairs `keys` only
    when given: what an instance export leaves behind."""
    args: list[Any] = [[o for o in orgs if not pg.unstorable(o)]]
    where = "org = ANY($1::text[])"
    if keys is not None:
        args.append([k for k in keys if not pg.unstorable(k)])
        where += " AND org || '/' || namespace = ANY($2::text[])"
    rows = await pg.fetch(
        f"SELECT org, namespace, count(*) AS n FROM loom.working_memory WHERE {where} "
        "GROUP BY org, namespace",
        *args,
    )
    return [dict(r) for r in rows]


async def copy(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Insert copied rows, each kept as it is if its block is already stored; the rows
    inserted. Every key and text is storable, and the times naive UTC."""
    if not rows:
        return 0
    columns = [[r[c] for r in rows] for c in KEY + ("content",)]
    status = await conn.execute(
        f"INSERT INTO loom.working_memory ({', '.join(COLUMNS)}) "
        "SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], "
        "$6::text[], $7::text[], $8::text[], $9::int[], $10::timestamptz[], "
        "$11::timestamptz[], $12::bigint[]) ON CONFLICT DO NOTHING",
        *columns,
        [int(r["char_limit"]) for r in rows],
        [as_aware_utc(r["created_at"]) for r in rows],
        [as_aware_utc(r["updated_at"]) for r in rows],
        [int(r["version"]) for r in rows],
    )
    return int(status.split()[-1])
