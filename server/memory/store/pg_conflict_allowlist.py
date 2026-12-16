"""The conflict allowlist under the Postgres authority: one row of `loom.conflict_allowlist`
per live pair of memory keys, in (min, max) order, written in one transaction and read by
key (schemas/pg_migrations/060_conflict_allowlist.sql). ClickHouse holds none of these
writes.

A write takes the refusal locks of the pair's namespace with user '-' (the pairs are an
administrator's curation, with no user axis), so an erasure page of the namespace refuses
it at once. An allow upserts the pair by ReplacingMergeTree(allowed_at)'s rule, the later
statement winning a tie; `allowed_at` is kept to the second, as ClickHouse's DateTime keeps
it. A remove deletes the row: no reader reads a removed pair.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc, to_naive_utc_second
from server.core.errors import ValidationError
from server.memory.store import refusals

KEY = ("org", "namespace", "memory_key_a", "memory_key_b")
HASHES = ("content_sha256_a", "content_sha256_b", "confirmed_sha256_a", "confirmed_sha256_b")
TEXTS = ("allowed_by", "reason", *HASHES)
COLUMNS = (*KEY, "allowed_at", *TEXTS)

_ROWS = (
    "SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::timestamptz[], "
    "$6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[])"
)
# A pair replaced whole, as a ReplacingMergeTree(allowed_at) row is, unless the stored one
# was allowed later.
UPSERT = (
    f"INSERT INTO loom.conflict_allowlist AS stored ({', '.join(COLUMNS)}) {_ROWS} "
    f"ON CONFLICT ({', '.join(KEY)}) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[len(KEY) :])
    + " WHERE EXCLUDED.allowed_at >= stored.allowed_at"
)
DELETE = (
    "DELETE FROM loom.conflict_allowlist "
    "WHERE org = $1 AND namespace = $2 AND memory_key_a = $3 AND memory_key_b = $4"
)
# A confirmation that two definitions disagree exempts no write and is not listed.
_EXEMPTS = "confirmed_sha256_a = '' AND confirmed_sha256_b = ''"


def unstorable_pair(org: str, namespace: str, key_a: str, key_b: str) -> bool:
    """Whether Postgres cannot store or index the pair's key (`pg.unstorable_key`)."""
    return pg.unstorable_key([org, namespace, key_a, key_b])


def _second(at: datetime) -> datetime:
    return as_aware_utc(to_naive_utc_second(at))


def _row(row: Mapping[str, Any]) -> dict[str, Any]:
    """A read row as the ClickHouse read returns it: `allowed_at` as naive UTC."""
    out = dict(row)
    if out.get("allowed_at") is not None:
        out["allowed_at"] = to_naive_utc_second(out["allowed_at"])
    return out


def _columns(rows: Sequence[Mapping[str, Any]]) -> list[list[Any]]:
    """The rows as the arrays `_ROWS` reads, a missing text as ''."""
    return [
        *([str(r[c]) for r in rows] for c in KEY),
        [_second(r["allowed_at"]) for r in rows],
        *([str(r.get(c) or "") for r in rows] for c in TEXTS),
    ]


def _identities(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, str]]:
    """The refusal lock rows of the namespaces `rows` touch, with no user."""
    namespaces = {(str(r["org"]), str(r["namespace"])) for r in rows}
    return [{"org": o, "namespace": n, "user_id": "-"} for o, n in sorted(namespaces)]


async def upsert(rows: Sequence[Mapping[str, Any]]) -> None:
    """Allow each pair of `rows` in one transaction, a pair named twice by its last row.
    Refuses a pair whose key or text Postgres cannot store, writing none."""
    by_key = {tuple(str(r[c]) for c in KEY): r for r in rows}
    if not by_key:
        return
    if any(pg.unstorable_key(list(k)) for k in by_key):
        raise ValidationError(
            "a memory key of the pair holds a NUL character or a lone surrogate, or the two "
            "keys are longer than Postgres can index"
        )
    kept = list(by_key.values())
    if pg.unstorable([str(r.get(c) or "") for r in kept for c in TEXTS]):
        raise ValidationError(
            "the reason holds a NUL character or a lone surrogate, which Postgres cannot store"
        )
    async with pg.transaction() as conn:
        await refusals.lock_postgres(conn, _identities(kept))
        await conn.execute(UPSERT, *_columns(kept))


async def remove(org: str, namespace: str, key_a: str, key_b: str) -> None:
    """Delete the pair under its namespace's refusal locks."""
    if unstorable_pair(org, namespace, key_a, key_b):
        return  # no row holds what Postgres cannot store
    async with pg.transaction() as conn:
        await refusals.lock_postgres(conn, _identities([{"org": org, "namespace": namespace}]))
        await conn.execute(DELETE, org, namespace, key_a, key_b)


async def listed(org: str, namespace: str, limit: int) -> list[dict[str, Any]]:
    """The namespace's exceptions, newest first, each with `bound`: it holds a content
    hash."""
    if pg.unstorable((org, namespace)):
        return []
    rows = await pg.fetch(
        "SELECT memory_key_a, memory_key_b, allowed_at, allowed_by, reason, "
        "(content_sha256_a <> '' OR content_sha256_b <> '') AS bound "
        f"FROM loom.conflict_allowlist WHERE org = $1 AND namespace = $2 AND {_EXEMPTS} "
        "ORDER BY allowed_at DESC, memory_key_a, memory_key_b LIMIT $3",
        org,
        namespace,
        limit,
    )
    return [_row(r) for r in rows]


async def pairs_of(
    org: str, namespace: str, pairs: Sequence[tuple[str, str]]
) -> list[dict[str, Any]]:
    """The content hashes of each stored pair of `pairs`."""
    wanted = [p for p in pairs if not unstorable_pair(org, namespace, *p)]
    if not wanted:
        return []
    rows = await pg.fetch(
        "SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b "
        "FROM loom.conflict_allowlist WHERE org = $1 AND namespace = $2 "
        "AND (memory_key_a, memory_key_b) IN (SELECT * FROM unnest($3::text[], $4::text[]))",
        org,
        namespace,
        [a for a, _ in wanted],
        [b for _, b in wanted],
    )
    return [dict(r) for r in rows]


async def exists(org: str, namespace: str, key_a: str, key_b: str) -> bool:
    if unstorable_pair(org, namespace, key_a, key_b):
        return False
    row = await pg.fetchrow(
        "SELECT 1 FROM loom.conflict_allowlist "
        "WHERE org = $1 AND namespace = $2 AND memory_key_a = $3 AND memory_key_b = $4",
        org,
        namespace,
        key_a,
        key_b,
    )
    return row is not None


async def peers(org: str, namespace: str, memory_key: str) -> list[dict[str, Any]]:
    """The exceptions that join `memory_key` to another key, through the primary key for
    the first side and `conflict_allowlist_by_key_b` for the second."""
    if pg.unstorable((org, namespace, memory_key)):
        return []
    rows = await pg.fetch(
        "SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b "
        "FROM loom.conflict_allowlist WHERE org = $1 AND namespace = $2 "
        f"AND (memory_key_a = $3 OR memory_key_b = $3) AND {_EXEMPTS}",
        org,
        namespace,
        memory_key,
    )
    return [dict(r) for r in rows]


async def among(org: str, namespace: str, keys: Sequence[str]) -> list[dict[str, Any]]:
    """The pairs whose two keys are both among `keys`, every column but the namespace's,
    in key order."""
    names = [k for k in keys if not pg.unstorable(k)]
    if len(names) < 2 or pg.unstorable((org, namespace)):
        return []
    rows = await pg.fetch(
        "SELECT memory_key_a, memory_key_b, content_sha256_a, content_sha256_b, "
        "confirmed_sha256_a, confirmed_sha256_b, allowed_at, allowed_by, reason "
        "FROM loom.conflict_allowlist WHERE org = $1 AND namespace = $2 "
        "AND memory_key_a = ANY($3::text[]) AND memory_key_b = ANY($3::text[]) "
        "ORDER BY memory_key_a, memory_key_b",
        org,
        namespace,
        names,
    )
    return [_row(r) for r in rows]


async def counts(orgs: Sequence[str], keys: Sequence[str] | None) -> list[dict[str, Any]]:
    """The pairs per (org, namespace) of `orgs`, of the `org/namespace` pairs `keys` only
    when given: what an instance export leaves behind."""
    args: list[Any] = [[o for o in orgs if not pg.unstorable(o)]]
    where = "org = ANY($1::text[])"
    if keys is not None:
        args.append([k for k in keys if not pg.unstorable(k)])
        where += " AND org || '/' || namespace = ANY($2::text[])"
    rows = await pg.fetch(
        f"SELECT org, namespace, count(*) AS n FROM loom.conflict_allowlist WHERE {where} "
        "GROUP BY org, namespace",
        *args,
    )
    return [dict(r) for r in rows]


async def copy(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Insert copied rows, each kept as it is if its pair is already stored; the rows
    inserted. Every key and text is storable."""
    if not rows:
        return 0
    status = await conn.execute(
        f"INSERT INTO loom.conflict_allowlist ({', '.join(COLUMNS)}) {_ROWS} "
        "ON CONFLICT DO NOTHING",
        *_columns(rows),
    )
    return int(status.split()[-1])
