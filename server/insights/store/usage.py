"""The statements behind each org's cost (docs/operations/billing.md, "Cost per org"): the
hourly rollup's reads of ClickHouse's own logs (`system.query_log`, `system.part_log`)
on every replica, the daily byte gauges of ClickHouse, the document bucket and Postgres,
the marks of what was rolled up, and `usage.month`'s one read of a month's meters. The
rollup worker and the op's handler decide what to read and fold the rows
(`server.insights.domain.usage_cost`)."""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

from server.core import ch_names, pg, pg_mirrors
from server.core.ch_errors import error_code
from server.core.repo_base import _CHClient
from server.core.schema.preflight import CLUSTER_DOESNT_EXIST
from server.insights.domain import usage_cost
from server.observability import usage_meter
from server.settings import settings

_CPU = "ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']"

# One hour of every replica's statements, grouped by the quota key's org, by kind (a
# publication lane's statement carries no org; a worker pass's names `worker.<name>`)
# and by the table an insert names, which `tables` lists beside its views' targets and
# the tables it reads. Finished and failed statements both count. An insert's written
# rows are counted once: from its flush row (`AsyncInsertFlush`, which carries the
# settings, quota key included, of the inserts it flushed) when it was async, else from
# its own row; an async insert's own row repeats them and is skipped. They include the
# rows its views wrote. Read bytes are read statements' alone, as the law's per-MiB
# constant was fitted (an insert's row counts its payload).
_LOG_SQL = f"""
WITH query_kind = 'AsyncInsertFlush'
         OR (query_kind = 'Insert' AND ProfileEvents['AsyncInsertQuery'] = 0) AS wrote,
     replaceRegexpAll(extract(query, {{insert_into:String}}), '[`"]', '') AS named
SELECT splitByChar(':', quota_key)[1] AS org,
       multiIf(org = '' AND startsWith(log_comment, {{lane:String}}), '{usage_cost.LANE}',
               startsWith(log_comment, 'worker.'), '{usage_cost.WORKER}', '') AS kind,
       if(wrote AND has(tables, named), named, '') AS target,
       toInt64(sum({_CPU})) AS cpu_us,
       toInt64(sumIf(read_bytes, query_kind = 'Select')) AS read_bytes,
       toInt64(countIf(query_kind = 'Select')) AS reads,
       toInt64(countIf(query_kind = 'Insert')) AS inserts,
       toInt64(sumIf(written_rows, wrote)) AS written
FROM {{source}}
WHERE event_date >= toDate(toDateTime({{lo:UInt32}}))
  AND event_date <= toDate(toDateTime({{hi:UInt32}}))
  AND event_time >= toDateTime({{lo:UInt32}}) AND event_time < toDateTime({{hi:UInt32}})
  AND type != 'QueryStart'
GROUP BY org, kind, target
"""
# The table after INSERT INTO, as written or as the server formats a flush.
_INSERT_INTO = r"^\s*(?i:INSERT\s+INTO)\s+(?i:TABLE\s+)?([^\s(]+)"

# One hour of every replica's merges in the schema's database, by table.
_MERGES_SQL = f"""
SELECT concat(database, '.', table) AS target, toInt64(sum({_CPU})) AS cpu_us
FROM {{source}}
WHERE event_date >= toDate(toDateTime({{lo:UInt32}}))
  AND event_date <= toDate(toDateTime({{hi:UInt32}}))
  AND event_time >= toDateTime({{lo:UInt32}}) AND event_time < toDateTime({{hi:UInt32}})
  AND event_type = 'MergeParts' AND database = {{db:String}}
GROUP BY target
"""

# The schema's materialized views an insert fires, each by the table it reads, and the
# table each fills: the formatted CREATE names it right after the view (`TO`).
_VIEWS_SQL = """
SELECT database, name, dependencies_database, dependencies_table,
       replaceRegexpAll(extract(create_table_query, {view_target:String}), '[`"]', '') AS target
FROM system.tables
WHERE database = {db:String} AND (notEmpty(dependencies_table) OR engine = 'MaterializedView')
"""
_VIEW_TARGET = r"^CREATE MATERIALIZED VIEW \S+ TO (\S+)"

# One day's meter as billing.md reads it: each process's latest total, summed.
_DAY_SQL = """
SELECT org, toInt64(sum(v)) AS value
FROM
(
    SELECT org, process, argMax(value, version) AS v
    FROM loom.usage_meter
    WHERE day = {day:Date} AND meter = {meter:String}
    GROUP BY org, process
)
GROUP BY org
"""

# The rollup's marks since a day: a prefix of the sort key, UNATTRIBUTED's rows alone.
_MARKS_SQL = """
SELECT DISTINCT meter, process
FROM loom.usage_meter
WHERE org = {org:String} AND day >= {since:Date} AND meter IN {meters:Array(String)}
"""

# The schema's tables that keep an `org` column, with their active parts' rows and bytes.
_ORG_TABLES_SQL = """
SELECT table, toInt64(sum(rows)) AS rows, toInt64(sum(bytes_on_disk)) AS bytes
FROM system.parts
WHERE active AND database = {db:String}
  AND table IN (SELECT table FROM system.columns WHERE database = {db:String} AND name = 'org')
GROUP BY table
HAVING rows > 0
ORDER BY table
"""

# The originals each org keeps in the document bucket (a row with a location; with the
# `clickhouse` object store the bytes are in the row, which `held.ch_bytes` counts).
_BUCKET_SQL = """
SELECT org, toInt64(sum(size)) AS bytes
FROM loom.document_blobs FINAL
WHERE location != ''
GROUP BY org
"""

# The tables whose rows each org keeps in Postgres: its memory heads, revisions and
# journal, and its document heads.
_HELD_PG_TABLES = ("memory_current", "memory_revisions", "memory_journal", "knowledge_heads")

_PG_COLUMNS_SQL = """
SELECT c.relname AS name, array_agg(quote_ident(a.attname) ORDER BY a.attnum) AS columns
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
WHERE c.relnamespace = 'loom'::regnamespace AND c.relname = ANY($1::text[])
  AND a.attnum > 0 AND NOT a.attisdropped
GROUP BY c.relname
"""


def _held_pg_sql(columns: dict[str, list[str]]) -> str:
    """Each org's bytes in the tables of `columns`: `pg_column_size` of each column on its
    own, which reads an out-of-line value's stored size without fetching it (a whole-row
    `pg_column_size(t.*)` fetches every one). Sequential scans, which go through
    Postgres's small ring buffer and leave the cached heads in shared buffers."""
    scans = [
        f"SELECT org, {' + '.join(f'coalesce(pg_column_size({c}), 0)' for c in cols)} AS n "
        f"FROM loom.{table}"
        for table, cols in sorted(columns.items())
    ]
    return f"SELECT org, sum(n)::bigint AS bytes FROM ({' UNION ALL '.join(scans)}) s GROUP BY org"


# A month of meters, each process's latest total summed per (org, meter), with the
# cell's whole per meter (org '' in the second grouping set), and the rollup's process
# keys, which name the hours it rolled up. The inner aggregation is the sort key, so it
# runs in key order as the rows stream.
_MONTH_SQL = """
SELECT org, meter, toInt64(sum(v)) AS value,
       groupUniqArrayIf(process, org = {none:String} AND meter = {mark:String}) AS rolled
FROM
(
    SELECT org, day, meter, process, argMax(value, version) AS v
    FROM loom.usage_meter
    WHERE day >= {first:Date} AND day < {after:Date}
    GROUP BY org, day, meter, process
)
GROUP BY GROUPING SETS ((org, meter), (meter))
HAVING org IN ('', {none:String}) OR empty({orgs:Array(String)}) OR has({orgs:Array(String)}, org)
ORDER BY org, meter
SETTINGS optimize_aggregation_in_order = 1
"""


async def _on_every_replica(
    ch: _CHClient, sql: str, table: str, params: dict[str, Any]
) -> list[dict[str, Any]]:
    """`sql` over `table` on every replica of LOOM_CH_CLUSTER (`clusterAllReplicas`), or
    on the connected server alone when no cluster is set or the server does not know it.
    A replica that does not answer fails the read: an hour read without it would be
    short."""
    cluster = settings.ch_cluster
    if cluster:
        source = f"clusterAllReplicas({{cluster:String}}, {table})"
        try:
            return await ch.query_all(
                sql.replace("{source}", source), {**params, "cluster": cluster}
            )
        except Exception as e:
            if error_code(e) != CLUSTER_DOESNT_EXIST:
                raise
    return await ch.query_all(sql.replace("{source}", table), params)


async def read_log(
    ch: _CHClient, lo: datetime, hi: datetime, *, lane: str
) -> list[usage_cost.LogRow]:
    """The query_log groups of [lo, hi); `lane` is the publication lanes' query tag."""
    params = {
        "lo": int(lo.timestamp()),
        "hi": int(hi.timestamp()),
        "lane": lane,
        "insert_into": _INSERT_INTO,
    }
    rows = await _on_every_replica(ch, _LOG_SQL, "system.query_log", params)
    return [
        usage_cost.LogRow(
            org=str(r["org"]),
            kind=str(r["kind"]),
            table=str(r["target"]),
            cpu_us=int(r["cpu_us"]),
            read_bytes=int(r["read_bytes"]),
            reads=int(r["reads"]),
            inserts=int(r["inserts"]),
            written_rows=int(r["written"]),
        )
        for r in rows
    ]


async def read_merges(ch: _CHClient, lo: datetime, hi: datetime) -> dict[str, float]:
    """Merge CPU of [lo, hi), µs, by table (`db.table`)."""
    params = {"lo": int(lo.timestamp()), "hi": int(hi.timestamp()), "db": ch_names.database()}
    rows = await _on_every_replica(ch, _MERGES_SQL, "system.part_log", params)
    return {str(r["target"]): float(r["cpu_us"]) for r in rows}


async def view_sources(ch: _CHClient) -> dict[str, list[str]]:
    """The tables whose inserts fill each table through materialized views, by that
    table (`db.table`)."""
    params = {"db": ch_names.database(), "view_target": _VIEW_TARGET}
    rows = await ch.query_all(_VIEWS_SQL, params)
    target = {f"{r['database']}.{r['name']}": str(r["target"]) for r in rows if r["target"]}
    sources: dict[str, list[str]] = {}
    for r in rows:
        for db, view in zip(r["dependencies_database"], r["dependencies_table"], strict=True):
            source = f"{r['database']}.{r['name']}"
            filled = target.get(f"{db}.{view}")
            if filled and source not in sources.get(filled, []):
                sources.setdefault(filled, []).append(source)
    return sources


async def day_meter(ch: _CHClient, day: date, meter: str) -> dict[str, int]:
    """One day's total of `meter` per org, as far as the processes have flushed it."""
    rows = await ch.query_all(_DAY_SQL, {"day": day, "meter": meter})
    return {str(r["org"]): int(r["value"]) for r in rows}


async def marks(ch: _CHClient, since: date) -> set[tuple[str, uuid.UUID]]:
    """The (meter, process key) of every mark the rollup wrote since `since`."""
    rows = await ch.query_all(
        _MARKS_SQL,
        {
            "org": usage_cost.UNATTRIBUTED,
            "since": since,
            "meters": [usage_cost.CPU, usage_cost.HELD_CH],
        },
    )
    return {(str(r["meter"]), uuid.UUID(str(r["process"]))) for r in rows}


async def write(
    ch: _CHClient, day: date, process: uuid.UUID, meters: dict[str, dict[str, int]]
) -> None:
    """The rollup's rows for one hour or one day's gauges, under `process` and a version
    of the write time: a rerun replaces them."""
    version = time.time_ns() // 1000
    rows = [
        {
            "org": org,
            "day": day,
            "meter": meter,
            "process": process,
            "version": version,
            "value": value,
        }
        for org, values in sorted(meters.items())
        for meter, value in sorted(values.items())
    ]
    await ch.insert(usage_meter.TABLE, rows)


async def held_ch_bytes(ch: _CHClient) -> dict[str, int]:
    """Each org's bytes in the schema's tables: per table, its rows by org times the
    table's mean bytes a row on disk. Rows of no org count under UNATTRIBUTED. A security
    mirror's count leaves out the orgs still owed rows of it, which the next reading
    counts."""
    db = ch_names.database()
    held: dict[str, float] = {}
    for t in await ch.query_all(_ORG_TABLES_SQL, {"db": db}):
        per_row = int(t["bytes"]) / int(t["rows"])
        table = f"{ch_names.quote(db)}.{ch_names.quote(str(t['table']))}"
        mirror = f"{ch_names.SCHEMA}.{t['table']}"
        with pg_mirrors.reading(pg_mirrors.skip("org")):
            params: dict[str, Any] = {}
            where = ""
            if pg_mirrors.mirrored(mirror):
                where = " WHERE 1" + await pg_mirrors.behind([mirror], params)
            counted = await ch.query_all(
                f"SELECT org, count() AS n FROM {table}{where} GROUP BY org", params or None
            )
        for r in counted:
            org = _org(str(r["org"]))
            held[org] = held.get(org, 0.0) + int(r["n"]) * per_row
    return {org: round(n) for org, n in held.items()}


async def held_bucket_bytes(ch: _CHClient) -> dict[str, int]:
    """Each org's originals in the document bucket, bytes."""
    return {_org(str(r["org"])): int(r["bytes"]) for r in await ch.query_all(_BUCKET_SQL)}


async def held_pg_bytes(timeout_s: float) -> dict[str, int]:
    """Each org's bytes in Postgres, read within `timeout_s`."""
    async with pg.dedicated(
        statement_timeout_ms=int(timeout_s * 1000), session_class="long"
    ) as conn:
        found = await conn.fetch(_PG_COLUMNS_SQL, list(_HELD_PG_TABLES))
        rows = await conn.fetch(_held_pg_sql({r["name"]: list(r["columns"]) for r in found}))
    held: dict[str, int] = {}
    for r in rows:
        org = _org(str(r["org"]))
        held[org] = held.get(org, 0) + int(r["bytes"])
    return held


def _org(org: str) -> str:
    return usage_cost.UNATTRIBUTED if org in usage_cost.NO_ORG else org


async def month(
    ch: _CHClient, first: date, after: date, orgs: Sequence[str]
) -> list[dict[str, Any]]:
    """`usage.month`'s read: (org, meter, value) of the named orgs, or of every org
    when none is named, beside UNATTRIBUTED's and the cell's whole (org ''), and the
    rollup's process keys on the mark rows (`rolled`)."""
    return await ch.query_all(
        _MONTH_SQL,
        {
            "first": first,
            "after": after,
            "orgs": list(orgs),
            "none": usage_cost.UNATTRIBUTED,
            "mark": usage_cost.CPU,
        },
    )
