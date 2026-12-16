"""The repository registry under the Postgres authority: `loom.code_repos` is a Postgres head
that holds each self-service repository entry with its sealed fetch token, and its
ClickHouse table of the same name a security mirror (`server.core.pg_mirrors`) without
`github_token_enc`, which only the table's sender writes (docs/architecture/storage-layout.md,
"Mirrors"). The SQL surface views read the mirror's restricted rows.

Every write is one transaction: the head row, versioned under its row lock above both its
last version and the Postgres clock in nanoseconds, its mirror delivery, and its org's mark
in `loom.code_repos_changes` (`mark`), through which a process re-reads only the orgs whose
rows changed. A write that leaves a row active and restricted answers once the sender
landed it (`pg_mirrors.landed`, which a code op defers to its end); any other only owes its
delivery.

The first boot of this build copies ClickHouse's rows here and swaps in the mirror without
the token column (`copy_step`, the one-time step `STEP`). Until that step has passed every
statement on the head refuses (`mode_steps.require_passed`): a reader before it would find
an empty registry.

ClickHouse-only deployments never reach this module: each caller branches on `pg.enabled()`.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from server.core import ch_names, mode_steps, pg, pg_mirrors, pg_registry
from server.core.errors import ValidationError
from server.core.logging_config import log_value

log = logging.getLogger(__name__)

TABLE = "loom.code_repos"
TOKEN = "github_token_enc"
# The one-time step that fills the head (`server.boot.COPY_CODE_REPOS`).
STEP = "head_copied:code_repos"

# Every column of the ClickHouse table, in its order, with its ClickHouse type. The
# Postgres table has the same columns (tests/unit/test_pg_code_repos.py checks both).
COLUMNS: tuple[tuple[str, str], ...] = (
    ("org", "LowCardinality(String)"),
    ("namespace", "LowCardinality(String)"),
    ("repo", "String"),
    ("git_remote", "String"),
    ("git_branch", "String"),
    ("path_prefixes", "Array(String)"),
    ("exclude", "Array(String)"),
    ("classification", "LowCardinality(String)"),
    ("join_policy", "LowCardinality(String)"),
    ("github_token_enc", "String"),
    ("created_by", "String"),
    ("active", "Bool"),
    ("created_at", "DateTime"),
    ("updated_at", "DateTime"),
    ("version", "UInt64"),
    ("exclude_generated", "Bool"),
    ("scip_producer", "LowCardinality(String)"),
    ("row_kind", "LowCardinality(String)"),
    ("git_proxy_identity", "String"),
    ("base_namespace", "LowCardinality(String)"),
    ("embed_exclude", "Array(String)"),
    ("forge", "LowCardinality(String)"),
    ("depends_on", "Array(String)"),
    ("scip_extra_producers", "Array(String)"),
    ("scip_ts_projects", "Array(String)"),
    ("include_contrib", "UInt8"),
    ("include_contrib_paths", "Array(String)"),
    ("ignore_file", "Nullable(String)"),
)
TYPES = dict(COLUMNS)
NAMES = tuple(TYPES)
# The mirror's columns: the sealed token stays in Postgres.
MIRRORED = tuple(c for c in NAMES if c != TOKEN)
_BIGINT_MAX = 2**63 - 1
_CLOCK = "(extract(epoch FROM clock_timestamp()) * 1e9)::bigint"
# Postgres sets it: neither a writer's clock nor a delivery landing late orders two writes.
_NEXT_VERSION = f"GREATEST(c.version + 1, {_CLOCK})"
_PAGE = 1000  # not a setting: rows a page of the copy reads


def _kind(column: str) -> str:
    t = TYPES[column]
    if t.startswith("Array("):
        return "list"
    if t == "DateTime":
        return "seconds"
    if t.startswith("UInt"):
        return "int"
    if t == "Bool":
        return "bool"
    if t.startswith("Nullable("):
        return "nullable"
    return "text"


def head_values(row: Mapping[str, Any]) -> dict[str, Any]:
    """A registry row as a writer builds it for ClickHouse, as the head's values: times
    aware UTC in whole seconds. A column the table lacks, or text Postgres cannot store,
    is refused (ValidationError naming the field) before anything is written."""
    out: dict[str, Any] = {}
    for column, value in row.items():
        if column not in TYPES:
            raise ValidationError(f"loom.code_repos has no column {column!r}")
        pg.refuse_unstorable({column: value})
        kind = _kind(column)
        if kind == "seconds":
            value = value if isinstance(value, datetime) else datetime.fromtimestamp(0, UTC)
            value = (value if value.tzinfo else value.replace(tzinfo=UTC)).replace(microsecond=0)
        elif kind == "list":
            value = [str(v) for v in value or []]
        elif kind == "int":
            value = int(value or 0)
        elif kind == "bool":
            value = bool(value)
        elif kind == "text":
            value = "" if value is None else str(value)
        elif value is not None:
            value = str(value)
        out[column] = value
    if not out.get("org") or not out.get("namespace"):
        raise ValidationError("a registry row names its org and namespace")
    return out


def as_row(record: Mapping[str, Any]) -> dict[str, Any]:
    """A head row as a ClickHouse read of the table returns it: times naive UTC, arrays as
    lists."""
    out = dict(record)
    for column, value in out.items():
        if isinstance(value, datetime):
            out[column] = value.astimezone(UTC).replace(tzinfo=None)
        elif column in TYPES and _kind(column) == "list":
            out[column] = list(value or [])
    return out


async def _copied() -> None:
    """Refuse until the boot step that fills the head has passed."""
    await mode_steps.require_passed(STEP)


# -- reads --------------------------------------------------------------------------------

# A removed row's repository, remote, branch, paths, token, git proxy identity and base
# namespace read empty, as the ClickHouse statement reads them.
_REGISTRY = """
SELECT org, namespace,
       CASE WHEN active THEN repo ELSE '' END AS repo,
       CASE WHEN active THEN git_remote ELSE '' END AS git_remote,
       CASE WHEN active THEN git_branch ELSE '' END AS git_branch,
       CASE WHEN active THEN path_prefixes ELSE '{}' END AS path_prefixes,
       CASE WHEN active THEN exclude ELSE '{}' END AS exclude,
       CASE WHEN active THEN embed_exclude ELSE '{}' END AS embed_exclude,
       classification, join_policy,
       CASE WHEN active THEN github_token_enc ELSE '' END AS github_token_enc,
       CASE WHEN active THEN git_proxy_identity ELSE '' END AS git_proxy_identity,
       CASE WHEN active THEN base_namespace ELSE '' END AS base_namespace,
       exclude_generated, scip_producer,
       CASE WHEN active THEN forge ELSE '' END AS forge,
       CASE WHEN active THEN depends_on ELSE '{}' END AS depends_on,
       CASE WHEN active THEN scip_extra_producers ELSE '{}' END AS scip_extra_producers,
       CASE WHEN active THEN scip_ts_projects ELSE '{}' END AS scip_ts_projects,
       include_contrib,
       CASE WHEN active THEN include_contrib_paths ELSE '{}' END AS include_contrib_paths,
       ignore_file, row_kind, active
FROM loom.code_repos
"""


async def registry_rows(orgs: Sequence[str] | None = None) -> list[dict[str, Any]]:
    """The rows the registry snapshot is read from: every active row and the removed page
    rows, in key order; of `orgs` alone when given."""
    await _copied()
    if orgs is None:
        rows = await pg.fetch(
            _REGISTRY + "WHERE active OR row_kind = 'page' ORDER BY org, namespace"
        )
    else:
        rows = await pg.fetch(
            _REGISTRY + "WHERE (active OR row_kind = 'page') AND org = ANY($1::text[]) "
            "ORDER BY org, namespace",
            list(orgs),
        )
    return [as_row(r) for r in rows]


# -- the change table ---------------------------------------------------------------------

# Every writer takes it after its head rows and holds it to its commit, so change seqs
# commit in order: a reader that has seen seq N has seen every change below it.
_CHANGE_LOCK = "SELECT pg_advisory_xact_lock(hashtextextended('loom.code_repos_changes', 0))"


async def mark(conn: Any, org: str) -> None:
    """Record, last in a write's transaction on `conn`, that `org`'s registry rows changed:
    a process re-reads the org at its next read (`changes_after`)."""
    await conn.execute(_CHANGE_LOCK)
    await conn.execute(
        "INSERT INTO loom.code_repos_changes (org, change_seq) "
        "VALUES ($1, nextval('loom.code_repos_change_seq')) "
        "ON CONFLICT (org) DO UPDATE SET change_seq = EXCLUDED.change_seq",
        org,
    )


async def change_cursor() -> int:
    """The largest change seq committed: a process's cursor, read before its first whole
    read, so a write between the two is read again."""
    await _copied()
    return int(
        await pg.fetchval("SELECT coalesce(max(change_seq), 0) FROM loom.code_repos_changes")
    )


async def changes_after(cursor: int) -> list[tuple[str, int]]:
    """The orgs whose registry rows changed past `cursor`, with their seqs, in seq order."""
    await _copied()
    rows = await pg.fetch(
        "SELECT org, change_seq FROM loom.code_repos_changes WHERE change_seq > $1 "
        "ORDER BY change_seq",
        cursor,
    )
    return [(str(r["org"]), int(r["change_seq"])) for r in rows]


async def active_count(org: str) -> int:
    """The org's active rows but a maintainer's access rows."""
    await _copied()
    if pg.unstorable(org):
        return 0
    n = await pg.fetchval(
        "SELECT count(*) FROM loom.code_repos WHERE org = $1 AND active AND row_kind <> 'access'",
        org,
    )
    return int(n or 0)


async def row(org: str, namespace: str) -> dict[str, Any] | None:
    """The namespace's head row, every column; None for none."""
    await _copied()
    if pg.unstorable((org, namespace)):
        return None
    found = await pg.fetchrow(
        "SELECT * FROM loom.code_repos WHERE org = $1 AND namespace = $2", org, namespace
    )
    return None if found is None else as_row(found)


async def is_registered(org: str, namespace: str) -> bool:
    """Whether the namespace holds an active row that is not a maintainer's access row."""
    await _copied()
    if pg.unstorable((org, namespace)):
        return False
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.code_repos WHERE org = $1 AND namespace = $2 "
            "AND active AND row_kind <> 'access')",
            org,
            namespace,
        )
    )


async def holds(org: str, namespace: str) -> bool:
    """Whether the namespace holds an active row, a maintainer's access row included: a
    later owner of the name would inherit the entry (the name-in-use check)."""
    await _copied()
    if pg.unstorable((org, namespace)):
        return False
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.code_repos WHERE org = $1 AND namespace = $2 "
            "AND active)",
            org,
            namespace,
        )
    )


async def registered_namespaces(org: str) -> frozenset[str]:
    """The namespaces of `org` that `is_registered` answers True for."""
    await _copied()
    if pg.unstorable(org):
        return frozenset()
    rows = await pg.fetch(
        "SELECT namespace FROM loom.code_repos WHERE org = $1 AND active AND row_kind <> 'access'",
        org,
    )
    return frozenset(str(r["namespace"]) for r in rows)


async def restricted(org: str) -> set[tuple[str, str]]:
    """The (org, namespace) of every row classified restricted, of `org` or of every org
    for '*': the head, so a restriction committed and not yet delivered counts."""
    await _copied()
    if org == "*":
        sql = "SELECT org, namespace FROM loom.code_repos WHERE classification = 'restricted'"
        rows = await pg.fetch(sql)
    elif pg.unstorable(org):
        return set()
    else:
        sql = (
            "SELECT org, namespace FROM loom.code_repos "
            "WHERE org = $1 AND classification = 'restricted'"
        )
        rows = await pg.fetch(sql, org)
    return {(str(r["org"]), str(r["namespace"])) for r in rows}


async def active_entries(orgs: Sequence[str], keys: Sequence[str] | None) -> list[dict[str, Any]]:
    """The active rows of `orgs` (with `keys`, of those `<org>/<namespace>` alone): org,
    namespace, repository and remote."""
    await _copied()
    sql = (
        "SELECT org, namespace, repo, git_remote FROM loom.code_repos "
        "WHERE org = ANY($1::text[]) AND active"
    )
    args: list[Any] = [list(orgs)]
    if keys is not None:
        sql += " AND org || '/' || namespace = ANY($2::text[])"
        args.append(list(keys))
    return [dict(r) for r in await pg.fetch(sql + " ORDER BY org, namespace", *args)]


async def _read_keys(conn: Any, keys: list[tuple[str, ...]]) -> list[dict[str, Any]]:
    """The mirror's read: the head rows of these `(org, namespace)` keys, less the token."""
    rows = await conn.fetch(
        f"SELECT {', '.join(MIRRORED)} FROM loom.code_repos WHERE (org, namespace) IN "
        "(SELECT * FROM unnest($1::text[], $2::text[]))",
        [k[0] for k in keys],
        [k[1] for k in keys],
    )
    return [as_row(r) for r in rows]


# The ClickHouse table is ordered by (org, namespace) and has no partition key.
MIRROR = pg_mirrors.Mirror(TABLE, ("namespace",), _read_keys, partition=None)


def register_mirror() -> None:
    """Make the ClickHouse table a security mirror of the head (Postgres mode only)."""
    pg_mirrors.register(MIRROR)


# -- writes -------------------------------------------------------------------------------


def _upsert_sql(columns: Sequence[str]) -> str:
    """Insert a row of `columns`, or replace the row of its key whole: every column it
    leaves out takes its default, as a newer version does in ClickHouse."""
    values = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
    kept = [c for c in NAMES if c not in ("org", "namespace", "version", "updated_at")]
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in kept)
    return (
        f"INSERT INTO loom.code_repos AS c ({', '.join(columns)}, version, updated_at) "
        f"VALUES ({values}, {_CLOCK}, now()) ON CONFLICT (org, namespace) DO UPDATE SET "
        f"{sets}, updated_at = now(), version = {_NEXT_VERSION}"
    )


async def _answer(org: str, seq: int, *, narrowing: bool) -> None:
    # A row registered or made restricted answers once the views can leave it out.
    if narrowing:
        await pg_mirrors.landed(org, [seq])


async def put(row: Mapping[str, Any]) -> None:
    """Write a registry row whole, owing its mirror delivery: an add, an operator entry's
    retirement, or an access row with no row to change."""
    await _copied()
    head = head_values(row)
    head.pop("version", None)
    head.pop("updated_at", None)
    async with pg.transaction() as conn:
        await conn.execute(_upsert_sql(list(head)), *head.values())
        seq = await pg_mirrors.owe(conn, head["org"], TABLE, [head["namespace"]])
        await mark(conn, head["org"])
    narrowing = head.get("active", True) and head.get("classification") == "restricted"
    await _answer(head["org"], seq, narrowing=bool(narrowing))


async def change_access(
    org: str, namespace: str, *, classification: str, join_policy: str, created_by: str
) -> bool:
    """Set the active row's access fields in place, so every other column (a token a reseal
    rewrote since it was read included) stays as stored; False when the key has no row."""
    await _copied()
    pg.refuse_unstorable(
        {
            "org": org,
            "namespace": namespace,
            "classification": classification,
            "join_policy": join_policy,
            "created_by": created_by,
        }
    )
    async with pg.transaction() as conn:
        changed = await conn.fetchval(
            "UPDATE loom.code_repos AS c SET classification = $3, join_policy = $4, "
            f"created_by = $5, active = true, updated_at = now(), version = {_NEXT_VERSION} "
            "WHERE org = $1 AND namespace = $2 RETURNING true",
            org,
            namespace,
            classification,
            join_policy,
            created_by,
        )
        if not changed:
            return False
        seq = await pg_mirrors.owe(conn, org, TABLE, [namespace])
        await mark(conn, org)
    await _answer(org, seq, narrowing=classification == "restricted")
    return True


async def deactivate(org: str, namespace: str) -> bool:
    """The active row set `active = false`, every other column kept; False when the
    namespace has no active row. A removal narrows nothing the views read: they leave out
    a restricted row whether or not it is active."""
    await _copied()
    if pg.unstorable((org, namespace)):
        return False
    async with pg.transaction() as conn:
        changed = await conn.fetchval(
            "UPDATE loom.code_repos AS c SET active = false, updated_at = now(), "
            f"version = {_NEXT_VERSION} WHERE org = $1 AND namespace = $2 AND active "
            "RETURNING true",
            org,
            namespace,
        )
        if not changed:
            return False
        await pg_mirrors.owe(conn, org, TABLE, [namespace])
        await mark(conn, org)
    return True


# -- the boot's copy and the mirror's rebuild ---------------------------------------------


async def _clickhouse_columns(ch: Any) -> list[str]:
    """The head's columns the ClickHouse table has, in their order: every one before the
    rebuild, all but the token after it."""
    rows = await ch.query_all(
        "SELECT name FROM system.columns WHERE database = {db:String} AND table = 'code_repos'",
        params={"db": ch_names.database()},
    )
    present = {str(r["name"]) for r in rows}
    return [c for c in NAMES if c in present]


def copy_step(ch: Any, past_batches: Callable[[], Awaitable[frozenset[str]]]) -> mode_steps.Step:
    """The one-time step that copies ClickHouse's rows into the head, a page at a time in
    key order, inactive and page rows included and each version kept, then rebuilds the
    ClickHouse table from the head without the token (`rebuild_mirror`). Each page reads
    the ClickHouse table as its source (`pg_mirrors.source_read`), so it waits on no
    delivery. A row already in the head is left as it is.

    The rows of an org whose deletion has passed its Postgres batches (`past_batches()`,
    read once) are left out: the deletion would delete no row copied now, and its count
    would find it. The rebuild then leaves them out of ClickHouse too, as the deletion's own
    delete would.

    A ClickHouse table that is already the mirror (a Postgres restored to before the step
    passed) is copied too, with no token: a row the head lacks then comes back from the
    mirror, and an active entry's key is logged, so its token is entered again."""
    columns: list[str] = []
    deleting: set[str] = set()

    async def page(after: Any) -> mode_steps.Page:
        if not columns:
            columns.extend(await _clickhouse_columns(ch))
            deleting.update(await past_batches())
        org, namespace = after if after else ("", "")
        with pg_mirrors.source_read():
            rows = await ch.query_all(
                f"SELECT {', '.join(columns)} FROM loom.code_repos FINAL "
                "WHERE (org, namespace) > ({org:String}, {ns:String}) "
                "ORDER BY org, namespace LIMIT {n:UInt32}",
                params={"org": org, "ns": namespace, "n": _PAGE},
            )
        if not rows:
            return mode_steps.Page(None, None)
        last = [str(rows[-1]["org"]), str(rows[-1]["namespace"])]
        kept = [r for r in rows if r["org"] not in deleting]

        async def insert(conn: Any) -> int:
            return await _copy_page(conn, kept, tokens=TOKEN in columns)

        return mode_steps.Page(insert, last)

    async def clear() -> None:
        await rebuild_mirror(ch)

    return mode_steps.Step(page, clear)


async def _copy_page(conn: Any, rows: list[dict[str, Any]], *, tokens: bool) -> int:
    copied = 0
    for source in rows:
        key = f"{log_value(source['org'])}/{log_value(source['namespace'])}"
        if pg.unstorable((source["org"], source["namespace"])):
            # Names are checked at their write (server/core/naming.py); none should reach here.
            log.error("the repository registry copy skips %s: Postgres cannot store its name", key)
            continue
        if int(source["version"]) > _BIGINT_MAX:
            raise ValidationError(
                f"loom.code_repos {key}: version {source['version']} is past bigint"
            )
        clean, changed = pg_registry.sanitized(source)
        head = head_values(clean)
        got = await conn.fetchval(
            f"INSERT INTO loom.code_repos ({', '.join(head)}) "
            f"VALUES ({', '.join(f'${i}' for i in range(1, len(head) + 1))}) "
            "ON CONFLICT (org, namespace) DO NOTHING RETURNING namespace",
            *head.values(),
        )
        if got is None:
            continue
        copied += 1
        if changed:
            log.warning(
                "the repository registry copy stored %s without text Postgres cannot hold", key
            )
        if not tokens and head.get("active") and head.get("row_kind") != "access":
            log.warning(
                "the repository registry copy took %s from its mirror, which holds no fetch "
                "token: if the repository is private, enter its token again",
                key,
            )
    return copied


async def rebuild_mirror(ch: Any) -> int:
    """Make the ClickHouse table the head's mirror without the token, with every process
    stopped (`pg_mirrors.rebuild`): the old table, with its tokens, is dropped. The rows
    sent."""
    return await pg_mirrors.rebuild(ch, MIRROR, MIRRORED, as_row, left_out=(TOKEN,))
