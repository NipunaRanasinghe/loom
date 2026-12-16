"""The document-source registry under the Postgres authority: loom.knowledge_sources, one
row a source name of a namespace (`server/knowledge/store/sources.py` branches here). A
write rewrites the row in place where ClickHouse appends a version row, so a read is one
key read with no FINAL, and what ClickHouse kept as raw history (a name's earlier
registrations, the versions an owner's deletion removed) is the one row a key holds.

Rows come back in ClickHouse's shape: the source id as text and the times as naive UTC,
so `sources._source` builds the same `KnowledgeSource` from either store. A read binding
text Postgres cannot store answers as for no row, since no row holds it; a write refuses
it with 422 before any statement (`upsert`).
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.errors import ValidationError
from server.core.naming import NOT_RESERVED_PG
from server.knowledge.domain.source_bindings import WORKER_ASSIGNMENT, WORKER_HISTORY
from server.knowledge.domain.sources import NAMESPACE_ACCESS

TABLE = "loom.knowledge_sources"

# Every column but `org_cursor`, as ClickHouse names and orders them.
COLUMNS = (
    "org",
    "namespace",
    "name",
    "source_id",
    "kind",
    "source_kind",
    "config_json",
    "items_json",
    "credential_enc",
    "secret_enc",
    "access",
    "credential_mode",
    "owner_subject",
    "connection_id",
    "options_json",
    "registrant_subject",
    "approval_enc",
    "crawl_generation",
    "crawl_customer_id",
    "crawl_credential_hash",
    "worker_subject",
    "created_by",
    "active",
    "pending_delete",
    "created_at",
    "updated_at",
    "version",
)
_TYPED = {
    "source_id": "uuid",
    "active": "boolean",
    "pending_delete": "boolean",
    "created_at": "timestamptz",
    "updated_at": "timestamptz",
    "version": "bigint",
}
_TEXT = tuple(c for c in COLUMNS if c not in _TYPED)
_SELECT = ", ".join("source_id::text AS source_id" if c == "source_id" else c for c in COLUMNS)

# The active sources assigned to a worker subject (`sources._ASSIGNED_WHERE`).
ASSIGNED = (
    f"active AND credential_mode = 'worker' AND access = '{NAMESPACE_ACCESS}' "
    "AND worker_subject <> ''"
)
# A connection id no worker account can vouch for (`WORKER_UNVERIFIABLE`): no owner, or not
# the canonical text of a UUID other than zero.
_UNVERIFIABLE = (
    "(owner_subject = '' OR connection_id = '00000000-0000-0000-0000-000000000000' "
    "OR connection_id !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$')"
)
# The version a write stamps, above the row's own: the Postgres clock in nanoseconds, as
# ClickHouse's column DEFAULT stamps the servers' clocks.
_NOW_NS = "(extract(epoch FROM clock_timestamp()) * 1000000000)::bigint"


def org_cursor(org: str) -> str:
    """`hex(SHA256(org))` as ClickHouse spells it."""
    return hashlib.sha256(org.encode()).hexdigest().upper()


def _row(record: Any) -> dict[str, Any]:
    row = dict(record)
    for col, value in row.items():
        if isinstance(value, datetime):
            row[col] = to_naive_utc(value)
    return row


def _held(*values: Any) -> bool:
    """Whether a row can hold `values`: no row holds text Postgres cannot store."""
    return not pg.unstorable(list(values))


def _names(values: Sequence[str]) -> list[str]:
    return [v for v in values if not pg.unstorable(v)]


async def rows(
    where: str, *args: Any, order: str = "org, namespace, name", limit: int | None = None
) -> list[dict[str, Any]]:
    """Every column of the rows `where` matches, in `order`, `limit` at most."""
    tail = "" if limit is None else f" LIMIT ${len(args) + 1}"
    found = await pg.fetch(
        f"SELECT {_SELECT} FROM {TABLE} WHERE {where} ORDER BY {order}{tail}",
        *args,
        *([] if limit is None else [limit]),
    )
    return [_row(r) for r in found]


async def by_key(org: str, namespace: str, name: str, *, active: bool) -> dict[str, Any] | None:
    """The row of a name, or with `active` only while it is active."""
    if not _held(org, namespace, name):
        return None
    live = " AND active" if active else ""
    found = await rows(f"org = $1 AND namespace = $2 AND name = $3{live}", org, namespace, name)
    return found[0] if found else None


async def in_namespaces(
    org: str, namespaces: Sequence[str], *, active: bool, order: str = "namespace, name"
) -> list[dict[str, Any]]:
    names = _names(namespaces)
    if not names or not _held(org):
        return []
    live = " AND active" if active else ""
    return await rows(f"org = $1 AND namespace = ANY($2::text[]){live}", org, names, order=order)


async def names_in(org: str, namespaces: Sequence[str]) -> list[tuple[str, str]]:
    names = _names(namespaces)
    if not names or not _held(org):
        return []
    found = await pg.fetch(
        f"SELECT namespace, name FROM {TABLE} WHERE org = $1 AND namespace = ANY($2::text[]) "
        "ORDER BY namespace, name",
        org,
        names,
    )
    return [(str(r["namespace"]), str(r["name"])) for r in found]


async def reads_through(org: str, namespace: str, connection_ids: Sequence[str]) -> bool:
    ids = _names(connection_ids)
    if not ids or not _held(org, namespace):
        return False
    found = await pg.fetchval(
        f"SELECT 1 FROM {TABLE} WHERE org = $1 AND namespace = $2 AND active "
        "AND connection_id = ANY($3::text[]) LIMIT 1",
        org,
        namespace,
        ids,
    )
    return found is not None


async def collection_sources(
    org: str, *, collection: str, personal: str, hidden: Sequence[str], limit: int
) -> list[dict[str, Any]]:
    if not _held(org):
        return []
    found = await pg.fetch(
        "SELECT namespace, name, kind, source_kind, credential_mode "
        f"FROM {TABLE} WHERE org = $1 AND starts_with(namespace, $2) "
        "AND NOT starts_with(namespace, $3) AND active AND NOT (namespace = ANY($4::text[])) "
        "ORDER BY namespace, name LIMIT $5",
        org,
        collection,
        personal,
        _names(hidden),
        limit,
    )
    return [dict(r) for r in found]


async def connected_sources(org: str, subject: str, *, limit: int) -> list[dict[str, Any]]:
    if not _held(org, subject):
        return []
    return await rows(
        f"org = $1 AND credential_mode = 'connected' AND owner_subject = $2 "
        f"AND NOT {WORKER_HISTORY}",
        org,
        subject,
        order="namespace, name",
        limit=limit,
    )


async def active_count(org: str, namespace: str, *, connected: bool, owner_subject: str) -> int:
    if not _held(org, namespace, owner_subject):
        return 0
    n = await pg.fetchval(
        f"SELECT count(*) FROM {TABLE} WHERE org = $1 AND namespace = $2 AND active "
        "AND (credential_mode IN ('connected', 'worker') AND owner_subject <> '') = $3 "
        "AND ($4 = '' OR owner_subject = $4)",
        org,
        namespace,
        connected,
        owner_subject,
    )
    return int(n or 0)


# A native connected row bound to the kind `$3` of the owner `$2` (`NATIVE_ACCOUNT_BINDING`).
_NATIVE_BINDING = (
    "org = $1 AND owner_subject = $2 AND credential_mode = 'connected' "
    f"AND source_kind = $3 AND NOT {WORKER_HISTORY}"
)


async def connected_owner_namespaces(org: str, subject: str, kind: str, *, limit: int) -> list[str]:
    if not _held(org, subject, kind):
        return []
    found = await pg.fetch(
        f"SELECT DISTINCT namespace FROM {TABLE} WHERE {_NATIVE_BINDING} "
        "ORDER BY namespace LIMIT $4",
        org,
        subject,
        kind,
        limit,
    )
    return [str(r["namespace"]) for r in found]


async def erase_connected_owner(org: str, namespace: str, subject: str, kind: str) -> None:
    if _held(org, namespace, subject, kind):
        await pg.execute(
            f"DELETE FROM {TABLE} WHERE {_NATIVE_BINDING} AND namespace = $4",
            org,
            subject,
            kind,
            namespace,
        )


def _worker_owner(before: int | None, first: int) -> tuple[str, list[Any]]:
    """`worker_owner_rows(before)` over `$1` (org) and `$2` (owner), with `before` bound
    as `$first` when given."""
    where = f"org = $1 AND owner_subject = $2 AND {WORKER_HISTORY}"
    if before is None:
        return where, []
    return where + f" AND floor(extract(epoch FROM created_at)) < ${first}", [before]


async def worker_owner_namespaces(
    org: str, subject: str, *, before: int | None, limit: int
) -> list[str]:
    if not _held(org, subject):
        return []
    where, args = _worker_owner(before, 3)
    found = await pg.fetch(
        f"SELECT DISTINCT namespace FROM {TABLE} WHERE {where} "
        f"ORDER BY namespace LIMIT ${3 + len(args)}",
        org,
        subject,
        *args,
        limit,
    )
    return [str(r["namespace"]) for r in found]


async def worker_owner_sources(
    org: str, namespace: str, subject: str, *, before: int | None
) -> list[tuple[str, str]]:
    if not _held(org, namespace, subject):
        return []
    where, args = _worker_owner(before, 4)
    found = await pg.fetch(
        f"SELECT name, source_id::text AS source_id FROM {TABLE} "
        f"WHERE namespace = $3 AND {where} ORDER BY name, source_id",
        org,
        subject,
        namespace,
        *args,
    )
    return [(str(r["name"]), str(r["source_id"])) for r in found]


async def erase_worker_owner(org: str, namespace: str, subject: str, *, before: int | None) -> None:
    if _held(org, namespace, subject):
        where, args = _worker_owner(before, 4)
        await pg.execute(
            f"DELETE FROM {TABLE} WHERE namespace = $3 AND {where}",
            org,
            subject,
            namespace,
            *args,
        )


async def holds_assigned(org: str, namespace: str) -> bool:
    if not _held(org, namespace):
        return False
    found = await pg.fetchval(
        f"SELECT 1 FROM {TABLE} WHERE org = $1 AND namespace = $2 AND {ASSIGNED} LIMIT 1",
        org,
        namespace,
    )
    return found is not None


async def assigned_in(org: str, namespaces: Sequence[str], *, limit: int) -> list[dict[str, Any]]:
    names = _names(namespaces)
    if not names or not _held(org):
        return []
    found = await pg.fetch(
        f"SELECT namespace, name, source_id::text AS source_id, created_at FROM {TABLE} "
        f"WHERE org = $1 AND namespace = ANY($2::text[]) AND {ASSIGNED} "
        "ORDER BY namespace, name LIMIT $3",
        org,
        names,
        limit,
    )
    return [dict(r) for r in found]


async def assigned_to(
    org: str, namespace: str, subject: str, *, limit: int
) -> list[dict[str, Any]]:
    if not _held(org, namespace, subject):
        return []
    return await rows(
        f"org = $1 AND namespace = $2 AND {ASSIGNED} AND worker_subject = $3",
        org,
        namespace,
        subject,
        order="name",
        limit=limit,
    )


async def assigned_across(org: str, subject: str, *, limit: int) -> list[dict[str, Any]]:
    if not _held(org, subject):
        return []
    found = await pg.fetch(
        "SELECT namespace, name, version, config_json, source_id::text AS source_id "
        f"FROM {TABLE} WHERE org = $1 AND {ASSIGNED} AND worker_subject = $2 "
        "ORDER BY namespace, name LIMIT $3",
        org,
        subject,
        limit,
    )
    return [dict(r) for r in found]


async def assigned_page(after: tuple[str, str, str], *, limit: int) -> list[dict[str, Any]]:
    """The active assigned sources of every org past `after` (an org's hash, a namespace,
    a name), over the index of that walk."""
    if not _held(*after):
        return []
    found = await pg.fetch(
        "SELECT org, namespace, name, source_id::text AS source_id, created_at, org_cursor, "
        f"config_json FROM {TABLE} WHERE {ASSIGNED} "
        "AND (org_cursor, namespace, name) > ($1, $2, $3) "
        "ORDER BY org_cursor, namespace, name LIMIT $4",
        *after,
        limit,
    )
    return [dict(r) for r in found]


async def crawl_approval_page(
    after: tuple[str, str, str], *, limit: int
) -> list[tuple[str, str, str]]:
    if not _held(*after):
        return []
    found = await pg.fetch(
        f"SELECT org, namespace, name FROM {TABLE} "
        "WHERE (org, namespace, name) > ($1, $2, $3) AND approval_enc <> '' "
        "ORDER BY org, namespace, name LIMIT $4",
        *after,
        limit,
    )
    return [(str(r["org"]), str(r["namespace"]), str(r["name"])) for r in found]


async def crawl_approval_values(
    org: str, namespace: str, name: str, *, limit: int
) -> list[dict[str, Any]]:
    if not _held(org, namespace, name):
        return []
    found = await pg.fetch(
        f"SELECT source_id::text AS source_id, approval_enc FROM {TABLE} "
        "WHERE org = $1 AND namespace = $2 AND name = $3 AND credential_mode = 'crawl' "
        "AND approval_enc <> '' LIMIT $4",
        org,
        namespace,
        name,
        limit,
    )
    return [dict(r) for r in found]


async def reseal_crawl_approval(
    org: str, namespace: str, source_id: str, before: str, after: str
) -> None:
    """The approval sealed again in place, only while the row still holds `before`."""
    if _held(org, namespace, source_id):
        await pg.execute(
            f"UPDATE {TABLE} SET approval_enc = $5 WHERE org = $1 AND namespace = $2 "
            "AND source_id::text = $3 AND credential_mode = 'crawl' AND approval_enc = $4",
            org,
            namespace,
            source_id,
            before,
            after,
        )


async def crawl_history(org: str, *, limit: int) -> list[dict[str, Any]]:
    if not _held(org):
        return []
    return await rows(
        "org = $1 AND credential_mode = 'crawl'",
        org,
        order="namespace, name, source_id, updated_at",
        limit=limit,
    )


async def crawl_orgs(*, limit: int) -> list[str]:
    found = await pg.fetch(
        f"SELECT DISTINCT org FROM {TABLE} WHERE credential_mode = 'crawl' ORDER BY org LIMIT $1",
        limit,
    )
    return [str(r["org"]) for r in found]


async def invalidate_crawl_approvals(org: str) -> None:
    """Every crawl row of the org inactive, with no approval and no generation."""
    if _held(org):
        await pg.execute(
            f"UPDATE {TABLE} SET active = false, approval_enc = '', crawl_generation = '' "
            "WHERE org = $1 AND credential_mode = 'crawl' "
            "AND (active OR approval_enc <> '' OR crawl_generation <> '')",
            org,
        )


async def worker_restore_inventory(*, limit: int) -> list[dict[str, Any]]:
    found = await pg.fetch(
        f"SELECT org, connection_id, count(*) FILTER (WHERE {_UNVERIFIABLE}) AS unreadable "
        f"FROM {TABLE} WHERE {WORKER_HISTORY} AND NOT {WORKER_ASSIGNMENT} "
        "GROUP BY org, connection_id ORDER BY org, connection_id LIMIT $1",
        limit,
    )
    return [dict(r) for r in found]


# The org's worker rows bound to one of the accounts `$2` (`WORKER_ACCOUNT_ROWS`).
_ACCOUNT_ROWS = (
    f"org = $1 AND {WORKER_HISTORY} AND owner_subject <> '' AND connection_id = ANY($2::text[])"
)


async def worker_account_sources(
    org: str, connections: Sequence[str], *, limit: int
) -> list[tuple[str, str, str]]:
    ids = _names(connections)
    if not ids or not _held(org):
        return []
    found = await pg.fetch(
        f"SELECT namespace, name, source_id::text AS source_id FROM {TABLE} "
        f"WHERE {_ACCOUNT_ROWS} ORDER BY namespace, name, source_id LIMIT $3",
        org,
        ids,
        limit,
    )
    return [(str(r["namespace"]), str(r["name"]), str(r["source_id"])) for r in found]


async def erase_worker_accounts(org: str, namespace: str, connections: Sequence[str]) -> None:
    ids = _names(connections)
    if ids and _held(org, namespace):
        await pg.execute(
            f"DELETE FROM {TABLE} WHERE {_ACCOUNT_ROWS} AND namespace = $3", org, ids, namespace
        )


async def worker_history_owners(*, org: str | None, limit: int) -> list[tuple[str, str]]:
    if org is not None and not _held(org):
        return []
    scoped = "" if org is None else " AND org = $2"
    found = await pg.fetch(
        f"SELECT DISTINCT org, owner_subject FROM {TABLE} WHERE {WORKER_HISTORY} "
        f"AND owner_subject <> ''{scoped} ORDER BY org, owner_subject LIMIT $1",
        limit,
        *([] if org is None else [org]),
    )
    return [(str(r["org"]), str(r["owner_subject"])) for r in found]


async def connected_history(
    *, owner: tuple[str, str, str] | None, limit: int
) -> list[dict[str, Any]]:
    if owner is not None and not _held(*owner):
        return []
    scoped = "" if owner is None else " AND (org, owner_subject, source_kind) = ($2, $3, $4)"
    found = await pg.fetch(
        "SELECT org, namespace, name, source_id::text AS source_id, source_kind, owner_subject, "
        f"connection_id FROM {TABLE} WHERE credential_mode = 'connected' "
        f"AND NOT {WORKER_HISTORY}{scoped} ORDER BY org, owner_subject, source_kind, "
        "namespace, name, source_id, connection_id LIMIT $1",
        limit,
        *(owner or ()),
    )
    return [dict(r) for r in found]


async def mirrored_registrations(
    org: str, namespaces: Sequence[str], *, workers: bool
) -> list[dict[str, Any]]:
    """The active mirrored rows of `namespaces`: the native ones, and with `workers` every
    worker row too, with its config, which the caller filters (`source_access`)."""
    names = _names(namespaces)
    if not names or not _held(org):
        return []
    rows_ = (
        f"(NOT {WORKER_HISTORY} OR credential_mode = 'worker')"
        if workers
        else (f"NOT {WORKER_HISTORY}")
    )
    found = await pg.fetch(
        "SELECT namespace, name, credential_mode, source_id::text AS source_id, owner_subject, "
        f"config_json FROM {TABLE} WHERE org = $1 AND namespace = ANY($2::text[]) "
        f"AND active AND access = 'mirrored' AND {rows_} ORDER BY namespace, name",
        org,
        sorted(set(names)),
    )
    return [dict(r) for r in found]


def _failing(scope: str) -> str:
    """The org's sources every reader of their namespace sees whose last turn failed, with
    their heads (`sources._failing_sources_sql`): the registry's filters, `scope` among
    them, inside; the heads' status outside."""
    return f"""
SELECT s.namespace, s.name, c.status, count(*) OVER () AS failing
FROM (
    SELECT org, namespace, name, source_id::text AS source_id FROM {TABLE}
    WHERE org = $1 AND active AND access = '{NAMESPACE_ACCESS}' AND credential_mode = 'shared'
      AND NOT {WORKER_HISTORY} AND {NOT_RESERVED_PG}
      AND NOT (namespace = ANY($3::text[])){scope}
) s
JOIN loom.cursors c ON c.org = s.org AND c.consumer = $2 AND c.namespace = s.namespace
    AND c.scope = s.name AND c.source_id = s.source_id
WHERE c.status <> ALL($4::text[])
ORDER BY c.last_synced_at DESC NULLS LAST, s.namespace, s.name
LIMIT $5
"""


async def failing_sources(
    org: str,
    consumer: str,
    *,
    inactive: Sequence[str],
    readable: Mapping[str, Any] | None,
    passed: Sequence[str],
    limit: int,
) -> tuple[int, list[dict[str, str]]]:
    """One statement over the registry and the sync heads; `readable` leaves out the
    collections the caller cannot read ({col_prefix, col_readable}, `collection_clause`),
    None for a caller that reads every one."""
    if not _held(org):
        return 0, []
    scope, extra = "", []
    if readable is not None:
        scope = " AND (NOT starts_with(namespace, $6) OR namespace = ANY($7::text[]))"
        extra = [str(readable["col_prefix"]), _names(readable["col_readable"])]
    found = await pg.fetch(
        _failing(scope),
        org,
        consumer,
        _names(inactive),
        list(passed),
        limit,
        *extra,
    )
    failing = int(found[0]["failing"]) if found else 0
    return failing, [
        {"namespace": str(r["namespace"]), "name": str(r["name"]), "status": str(r["status"])}
        for r in found
    ]


_GAP_ABOVE = f"""
SELECT s.org, s.namespace, s.name, c.verified_gap_s, count(*) OVER () AS found
FROM (SELECT org, namespace, name, source_id::text AS source_id FROM {TABLE} WHERE {ASSIGNED}) s
JOIN loom.cursors c ON c.org = s.org AND c.consumer = $1 AND c.namespace = s.namespace
    AND c.scope = s.name AND c.source_id = s.source_id
WHERE c.verified_gap_s > $2
ORDER BY s.org, s.namespace, s.name
LIMIT $3
"""


async def gap_above(
    consumer: str, bound: int, *, limit: int
) -> tuple[int, list[tuple[str, str, str, int]]]:
    """One statement over the active assigned sources and their sync heads."""
    found = await pg.fetch(_GAP_ABOVE, consumer, bound, limit)
    n = int(found[0]["found"]) if found else 0
    return n, [
        (str(r["org"]), str(r["namespace"]), str(r["name"]), int(r["verified_gap_s"]))
        for r in found
    ]


async def active_by(
    names: Sequence[tuple[str, str, str]], ids: Sequence[tuple[str, str]]
) -> list[dict[str, Any]]:
    """The active rows of `names` ((org, namespace, name)) or `ids` ((org, source id)), by
    org, namespace and name."""
    names = [k for k in names if _held(*k)]
    ids = [k for k in ids if _held(*k)]
    if not names and not ids:
        return []
    by_name = [list(c) for c in zip(*names, strict=True)] if names else [[], [], []]
    by_id = [list(c) for c in zip(*ids, strict=True)] if ids else [[], []]
    return await rows(
        "active AND ((org, namespace, name) IN "
        "(SELECT * FROM unnest($1::text[], $2::text[], $3::text[])) "
        "OR (org, source_id::text) IN (SELECT * FROM unnest($4::text[], $5::text[])))",
        *by_name,
        *by_id,
    )


async def resynced_tags(orgs: Sequence[str]) -> list[str]:
    """`org/namespace/source:<name>` of each source of `orgs` registered or removed with
    its copies to retire (`instance_export._RESYNCED`)."""
    found = await pg.fetch(
        f"SELECT org || '/' || namespace || '/source:' || name AS tag FROM {TABLE} "
        "WHERE org = ANY($1::text[]) AND (active OR pending_delete) ORDER BY tag",
        _names(orgs),
    )
    return [str(r["tag"]) for r in found]


async def to_register(orgs: Sequence[str], keys: Sequence[str] | None) -> list[dict[str, Any]]:
    """The active sources of `orgs` not waiting to be retired, or with `keys` those of the
    `org/namespace` keys alone: what an instance transfer's target registers again."""
    scoped = "" if keys is None else " AND org || '/' || namespace = ANY($2::text[])"
    found = await pg.fetch(
        f"SELECT org, namespace, name, kind FROM {TABLE} WHERE org = ANY($1::text[]) "
        f"AND active AND NOT pending_delete{scoped} ORDER BY org, namespace, name",
        _names(orgs),
        *([] if keys is None else [_names(keys)]),
    )
    return [dict(r) for r in found]


def storable(row: Mapping[str, Any]) -> bool:
    """Whether Postgres can store each text of `row`."""
    return not any(pg.unstorable(row.get(col)) for col in _TEXT)


def _refuse_unstorable(row: Mapping[str, Any]) -> None:
    for col in _TEXT:
        if pg.unstorable(row.get(col)):
            raise ValidationError(
                f"{col} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )


_UPSERT = f"""
INSERT INTO {TABLE} AS s ({", ".join(COLUMNS)}, org_cursor)
VALUES ({", ".join(f"${n}" for n in range(1, len(COLUMNS)))}, {_NOW_NS}, ${len(COLUMNS)})
ON CONFLICT (org, namespace, name) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS[3:-1])},
    version = greatest(s.version + 1, EXCLUDED.version)
WHERE NOT s.active OR s.source_id = EXCLUDED.source_id
RETURNING 1
"""


def _values(row: Mapping[str, Any]) -> list[Any]:
    out: list[Any] = []
    for col in COLUMNS[:-1]:
        value = row[col]
        if col in ("created_at", "updated_at"):
            value = as_aware_utc(value)
        elif col in _TEXT or col == "source_id":
            value = str(value or "")
        else:
            value = bool(value)
        out.append(value)
    return out


async def upsert(row: Mapping[str, Any]) -> None:
    """Write `row` ({column: value}, `version` aside) over its name's row. It never
    replaces an active source with another (a new source id): that name is taken, and the
    write answers SOURCE_EXISTS, whatever the caller's checks read."""
    _refuse_unstorable(row)
    written = await pg.fetchval(_UPSERT, *_values(row), org_cursor(str(row["org"])))
    if written is None:
        raise ValidationError(
            f"a source named {row['name']!r} exists in {row['namespace']!r}",
            code="SOURCE_EXISTS",
        )


async def copy(conn: Any, found: Sequence[Mapping[str, Any]]) -> int:
    """Rows Postgres does not hold yet, each with its own version: a row a write made since
    the copy began is newer, and kept."""
    if not found:
        return 0
    values = [[*_values(r), int(r["version"]), org_cursor(str(r["org"]))] for r in found]
    columns = [list(c) for c in zip(*values, strict=True)]
    types = [*(_TYPED.get(c, "text") for c in COLUMNS), "text"]
    unnest = ", ".join(f"${n}::{t}[]" for n, t in enumerate(types, start=1))
    # No conflict target: the key and the source id are both unique.
    inserted = await conn.fetch(
        f"INSERT INTO {TABLE} ({', '.join(COLUMNS)}, org_cursor) SELECT * FROM unnest({unnest}) "
        "ON CONFLICT DO NOTHING RETURNING 1",
        *columns,
    )
    return len(inserted)


__all__ = ["ASSIGNED", "COLUMNS", "TABLE", "copy", "org_cursor", "rows", "storable", "upsert"]
