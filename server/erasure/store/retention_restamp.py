"""Statements of the retention restamp worker: the changes pending on a table, the
restamp statements and the patch parts they leave.

A restamp writes a namespace's own retention (or an org's default) onto the rows written
before the change. On a table whose TTL reads the stamps it is a lightweight UPDATE,
which writes a patch part of the matched rows; on `memory_embeddings`, `chunks`, a
table without the block-number columns or a server without lightweight updates it is an
ALTER UPDATE mutation, submitted and looked for by its tag at the next pass. Only the
supervisor-lease holder writes the ledger.
"""

from __future__ import annotations

from typing import Any

from server.core import pg_registry
from server.core.ch_names import split_table
from server.core.ch_params import chunks_multi, rendered_width
from server.core.repo_base import _CHClient, _default_client
from server.core.retention_stamps import read_time
from server.core.table_settings import table_setting
from server.erasure.domain.retention_restamp import Entry, Statement, key

# The registry columns `pending` reads, an org owing a mirror delivery's from Postgres.
_CHANGED = (
    "org",
    "namespace",
    "retention_changed_at",
    "retention_lowered_at",
    "retention_lengthened_at",
    "retention_days",
    "warm_days",
)


async def pending(table: str, *, ch: _CHClient | None = None) -> list[Entry]:
    """The namespaces and org defaults whose last retention change `table` has not
    restamped, or whose restamp is in flight, oldest change first. A namespace that
    never changed is never read."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"t": table}
    with pg_registry.patching(_CHANGED, "retention_changed_at > 'epoch'") as registry:
        source = await registry.source(params)
        rows = await ch.query_all(
            """
            SELECT n.org AS org, n.namespace AS namespace, n.changed_at AS changed_at,
                   n.lowered_at AS lowered_at, n.lengthened_at AS lengthened_at,
                   n.days AS days, n.warm AS warm,
                   r.done_changed_at AS done_changed_at,
                   r.issued_changed_at AS issued_changed_at, r.issued_tag AS issued_tag,
                   r.issued_at AS issued_at, r.recalc_lowered_at AS recalc_lowered_at,
                   r.recalc_issued_lowered_at AS recalc_issued_lowered_at,
                   r.recalc_issued_at AS recalc_issued_at
            FROM (
                SELECT org, namespace, retention_changed_at AS changed_at,
                       retention_lowered_at AS lowered_at,
                       retention_lengthened_at AS lengthened_at,
                       retention_days AS days, warm_days AS warm
                FROM {namespaces}
                WHERE retention_changed_at > 0
                UNION ALL
                SELECT org, '' AS namespace, retention_changed_at AS changed_at,
                       retention_lowered_at AS lowered_at,
                       retention_lengthened_at AS lengthened_at,
                       retention_days AS days, toUInt16(0) AS warm
                FROM loom.org_retention FINAL
                WHERE retention_changed_at > 0
            ) AS n
            LEFT JOIN (
                SELECT org, namespace, done_changed_at, issued_changed_at, issued_tag,
                       issued_at, recalc_lowered_at, recalc_issued_lowered_at,
                       recalc_issued_at
                FROM loom.retention_restamps FINAL
                WHERE table_name = {t:String}
            ) AS r ON r.org = n.org AND r.namespace = n.namespace
            WHERE n.changed_at > r.done_changed_at OR r.issued_tag != ''
            ORDER BY changed_at, org, namespace
            SETTINGS select_sequential_consistency = 1, join_use_nulls = 0
            """.replace("{namespaces}", source),
            params=params,
        )
    return [
        Entry(
            org=str(r["org"]),
            namespace=str(r["namespace"]),
            changed_at=read_time(r["changed_at"]),
            days=int(r["days"] or 0),
            warm=int(r["warm"] or 0),
            lowered_at=read_time(r["lowered_at"]),
            lengthened_at=read_time(r["lengthened_at"]),
            done_changed_at=read_time(r["done_changed_at"]),
            issued_changed_at=read_time(r["issued_changed_at"]),
            issued_tag=str(r["issued_tag"] or ""),
            issued_at=read_time(r["issued_at"]),
            recalc_lowered_at=read_time(r["recalc_lowered_at"]),
            recalc_issued_lowered_at=read_time(r["recalc_issued_lowered_at"]),
            recalc_issued_at=read_time(r["recalc_issued_at"]),
        )
        for r in rows
    ]


async def recalc_in_flight(table: str, *, ch: _CHClient | None = None) -> bool:
    """Whether a TTL recalculation of `table` has started and not finished."""
    ch = ch or _default_client()
    row = await ch.query_one(
        "SELECT count() AS n FROM loom.retention_restamps FINAL"
        " WHERE table_name = {t:String} AND recalc_issued_lowered_at > recalc_lowered_at"
        " SETTINGS select_sequential_consistency = 1",
        params={"t": table},
    )
    return bool(int((row or {}).get("n") or 0))


def statements(entries: list[Entry], *, warm: bool) -> list[Statement]:
    """`entries` cut into statements, the namespaces' before the org defaults' so no
    org default of a run goes before a namespace change the same run takes. Each list a
    statement binds (keys, pairs, days and warm days; or orgs and days) fits one form
    field (`server/core/ch_params.py`), which keeps it under `STATEMENT_BYTES`."""
    pairs = [e for e in entries if not e.is_org]
    orgs = [e for e in entries if e.is_org]

    def pair_widths(e: Entry) -> tuple[int, ...]:
        widths = (
            rendered_width(key(e.org, e.namespace)),
            rendered_width((e.org, e.namespace)),
            rendered_width(e.days),
        )
        return (*widths, rendered_width(e.warm)) if warm else widths

    def org_widths(e: Entry) -> tuple[int, ...]:
        return (rendered_width(e.org), rendered_width(e.days))

    out = [Statement(tuple(c)) for c in chunks_multi(pairs, widths=pair_widths)]
    out += [Statement(tuple(c)) for c in chunks_multi(orgs, widths=org_widths)]
    return out


def restamp_sql(
    statement: Statement, *, retention: bool, warm: bool
) -> tuple[str, str, dict[str, Any]]:
    """The SET and WHERE of a restamp and their values; ('', '', {}) when the statement
    has no stamp of the table to write. Only the stamps the table's clause reads are
    set, and only rows whose stamp differs from the new value match, as in the backfill:
    a part with no wrong stamp is not touched, and the patch guard counts real changes."""
    entries = statement.entries
    if statement.orgs:
        if not retention:
            return "", "", {}
        new = "transform(org, {orgs:Array(String)}, {days:Array(UInt16)}, org_retention_days)"
        return (
            f"org_retention_days = {new}",
            f"org IN {{orgs:Array(String)}} AND org_retention_days != {new}",
            {"orgs": [e.org for e in entries], "days": [e.days for e in entries]},
        )
    params: dict[str, Any] = {
        "keys": [key(e.org, e.namespace) for e in entries],
        "pairs": [(e.org, e.namespace) for e in entries],
    }
    row_key = "concat(org, '\\0', namespace)"
    columns = []
    if retention:
        columns.append(("retention_days", "days"))
        params["days"] = [e.days for e in entries]
    if warm:
        columns.append(("warm_days", "warm"))
        params["warm"] = [e.warm for e in entries]
    if not columns:
        return "", "", {}
    values = {
        column: f"transform({row_key}, {{keys:Array(String)}}, {{{name}:Array(UInt16)}}, {column})"
        for column, name in columns
    }
    differs = " OR ".join(f"{column} != {value}" for column, value in values.items())
    return (
        ", ".join(f"{column} = {value}" for column, value in values.items()),
        f"(org, namespace) IN {{pairs:Array(Tuple(String, String))}} AND ({differs})",
        params,
    )


async def lightweight_update(
    table: str,
    set_clause: str,
    where: str,
    params: dict[str, Any],
    *,
    partition: str | None = None,
    ch: _CHClient | None = None,
) -> None:
    """A lightweight UPDATE: a patch part of the matched rows, applied by reads, merges
    and mutations; `partition` limits it to one partition."""
    ch = ch or _default_client()
    scope = ""
    if partition is not None:
        scope = " IN PARTITION ID {p:String}"
        params = {**params, "p": partition}
    await ch.execute(f"UPDATE {table} SET {set_clause}{scope} WHERE {where}", params=params)


async def matched_rows(
    table: str, where: str, params: dict[str, Any], *, ch: _CHClient | None = None
) -> dict[str, int]:
    """The rows a restamp's WHERE matches, per partition: a primary-key read."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT _partition_id AS p, count() AS n FROM {table} WHERE {where} GROUP BY p ORDER BY p",
        params=params,
    )
    return {str(r["p"]): int(r["n"]) for r in rows}


async def patch_bytes(table: str, *, ch: _CHClient | None = None) -> tuple[int, int]:
    """(uncompressed bytes, rows) of `table`'s active patch parts."""
    ch = ch or _default_client()
    db, name = split_table(table)
    row = await ch.query_one(
        "SELECT sum(data_uncompressed_bytes) AS b, sum(rows) AS r FROM system.parts"
        " WHERE database = {db:String} AND table = {t:String} AND active"
        " AND startsWith(name, 'patch-')",
        params={"db": db, "t": name},
    )
    return int((row or {}).get("b") or 0), int((row or {}).get("r") or 0)


async def patch_limit(table: str, *, ch: _CHClient | None = None) -> int:
    """`max_uncompressed_bytes_in_patches` of `table`: its own setting, else the
    server's."""
    return await table_setting(ch or _default_client(), table, "max_uncompressed_bytes_in_patches")


async def patched_partitions(
    table: str, *, older_than_s: int | None = None, ch: _CHClient | None = None
) -> list[str]:
    """The partitions of `table` with an active patch part, or with one older than
    `older_than_s`."""
    ch = ch or _default_client()
    db, name = split_table(table)
    age = ""
    params: dict[str, Any] = {"db": db, "t": name}
    if older_than_s is not None:
        age = " HAVING min(modification_time) < now() - toIntervalSecond({age:UInt32})"
        params["age"] = older_than_s
    rows = await ch.query_all(
        # A patch part's partition id is `patch-<hash>-<partition id>`.
        "SELECT replaceRegexpOne(partition_id, '^patch-[0-9a-f]+-', '') AS p FROM system.parts"
        " WHERE database = {db:String} AND table = {t:String} AND active"
        f" AND startsWith(name, 'patch-') GROUP BY p{age} ORDER BY p",
        params=params,
    )
    return [str(r["p"]) for r in rows]
