"""Namespace registry census — who holds live memory without an owner row,
whether a name is in use with or without one, and which registered bench
namespaces have gone idle.
"""

from __future__ import annotations

from typing import Any

from clickhouse_connect.driver.exceptions import DatabaseError

from server.core import ch_names, pg, pg_mirrors, pg_registry
from server.core.cell_ch import LOG_TABLES, databases
from server.core.ch_errors import UNKNOWN_TABLE_CODE, error_code
from server.core.grant_sql import LIVE_GRANT
from server.core.repo_base import _CHClient, _default_client
from server.erasure.domain.ledger_sql import LIVE_SESSION_ROWS
from server.identity.domain.census import BenchGcCandidate, UnregisteredNamespace

# Every (org, namespace) holding a live memory row and no loom.namespaces row of any
# version: a FINAL scan of every tenant's memory, run by hand from `loom namespaces-adopt`.
# Over a full rotation, the invariants census in server/observability/otel_probes.py must
# count the same names (tests/integration/test_state_census_one_pass.py).
UNREGISTERED_LIVE_SQL = """
SELECT m.org AS org, m.namespace AS namespace, count() AS live_rows,
       max(m.created_at) AS last_write
FROM loom.memory AS m FINAL
LEFT ANTI JOIN (SELECT org, namespace FROM loom.namespaces) AS n
  ON m.org = n.org AND m.namespace = n.namespace
WHERE m.tombstoned_at IS NULL
GROUP BY m.org, m.namespace
"""

# A candidate is a registered bench namespace that still holds live memory and whose
# registry row is older than the idle window, so a name registered or re-registered as
# bench over old memory waits out the window first. Its newest write mark and newest live
# memory row must be older than the window too. `bench` is inlined at both references, so
# a pass reads the registry twice and the write marks once.
BENCH_GC_CANDIDATES_SQL = """
WITH bench AS (
    SELECT org, namespace FROM loom.namespaces FINAL
    WHERE kind = 'bench' AND created_at < now() - INTERVAL {idle:UInt32} HOUR
      AND ({org:String} = '' OR org = {org:String})
      AND (empty({nss:Array(String)}) OR has({nss:Array(String)}, namespace))
)
SELECT org, namespace, count() AS live_rows, max(created_at) AS last_created
FROM loom.memory FINAL
WHERE (org, namespace) IN bench
  AND (org, namespace) NOT IN (
      SELECT org, namespace FROM loom.namespace_write_marks
      WHERE (org, namespace) IN bench
        AND last_write >= now64(3) - INTERVAL {idle:UInt32} HOUR)
  AND tombstoned_at IS NULL
GROUP BY org, namespace
HAVING last_created < now() - INTERVAL {idle:UInt32} HOUR
ORDER BY last_created, org, namespace
LIMIT {lim:UInt32}
"""


async def unregistered_live(
    *, org: str | None = None, ch: _CHClient | None = None
) -> list[UnregisteredNamespace]:
    """One row per unregistered live namespace, largest first."""
    ch = ch or _default_client()
    where = "WHERE org = {org:String}" if org else ""
    params: dict[str, Any] = {"org": org} if org else {}
    # An org owing a delivery has its names from the head: one just registered is not
    # unregistered.
    with pg_registry.patching(("org", "namespace")) as registry:
        source = await registry.source(params, "loom.namespaces")
        live = UNREGISTERED_LIVE_SQL.replace("loom.namespaces", source)
        rows = await ch.query_all(
            f"SELECT org, namespace, live_rows, last_write FROM ({live}) "
            f"{where} ORDER BY live_rows DESC, namespace",
            params,
        )
    return [UnregisteredNamespace.from_row(r) for r in rows]


_AT = "org = {org:String} AND namespace = {ns:String}"
# Reads only the columns of erasure_requests' by_scope projection, so the inner read of
# STATE_TABLES stays on it. Never add `requested_at` (SESSION_ROW_LIVE) here: the read would
# fall back to the table, sorted by id, and read every org's ledger rows.
_ERASURE_SCOPE = (
    "((scope_type = 'namespace' AND scope_value = {ns:String})"
    " OR (scope_type = 'namespace_list' AND has(if(JSONType(scope_value) = 'Array',"
    " JSONExtract(scope_value, 'Array(String)'),"
    " JSONExtract(scope_value, 'namespaces', 'Array(String)')), {ns:String}))"
    " OR (scope_type = 'session' AND JSONExtractString(scope_value, 'namespace') = {ns:String}))"
)
# Tables outside the erasure census whose live rows a later owner of the name would
# inherit (a grant, an outside target, a source, a mirror, a tree node, an identity
# link, an open erasure), each with the condition that makes its row live. Every other
# table keyed by namespace is counted by the census or exempt with a reason
# (tests/unit/test_in_use_coverage.py).
STATE_TABLES: dict[str, str] = {
    "loom.namespace_grants": f"FINAL WHERE {_AT} AND {LIVE_GRANT}",
    "loom.memory_webhooks": f"FINAL WHERE {_AT} AND is_deleted = 0",
    "loom.task_inboxes": "FINAL WHERE org = {org:String} AND owner_namespace = {ns:String}"
    " AND is_deleted = 0",
    "loom.knowledge_sources": f"FINAL WHERE {_AT} AND active",
    "loom.query_history_sources": f"FINAL WHERE {_AT} AND tombstoned_at IS NULL",
    # A mirror outlives a deleted name until a namespace erasure: a new owner of the name
    # would inherit its mirrored documents.
    "loom.knowledge_mirrors": f"FINAL WHERE {_AT} AND NOT deleted",
    "loom.code_repos": f"FINAL WHERE {_AT} AND active",
    "loom.qa_sources": "FINAL WHERE org = {org:String} AND active"
    " AND JSONHas(namespaces_json, {ns:String})",
    "loom.collections": f"FINAL WHERE {_AT} AND NOT deleted",
    # sso_links, sql_access and erasure_requests are not sorted by the name. Each lists
    # the keys that ever had a row of the name, from a projection sorted by it (migration
    # 187), then reads those keys' newest versions through the table's own key. The
    # inner filter is part of the outer one, so a key whose newest version is live is
    # always listed.
    "loom.sso_links": "FINAL WHERE email IN (SELECT email FROM loom.sso_links"
    f" WHERE {_AT}) AND {_AT} AND linked = 1",
    # A SQL user granted the name would read a new owner's rows through the SQL surface.
    "loom.sql_access": "FINAL WHERE user_name IN (SELECT user_name FROM loom.sql_access"
    f" WHERE {_AT}) AND {_AT} AND granted",
    # An open erasure of the name, alone, in a list (an array or {"namespaces": [...]}) or
    # as a session's namespace, would sweep a new owner's rows as its own. The inner read
    # takes only by_scope's columns, so it stays on that projection; the 6-day bound on
    # session rows reads requested_at, so it goes on the outer key read.
    "loom.erasure_requests": "FINAL WHERE id IN (SELECT id FROM loom.erasure_requests"
    f" WHERE org = {{org:String}} AND {_ERASURE_SCOPE})"
    f" AND org = {{org:String}} AND status != 'completed' AND {_ERASURE_SCOPE}"
    f" AND {LIVE_SESSION_ROWS}",
}

# The tables whose rows live in Postgres under its authority, their ClickHouse rows left
# frozen by their copy: the state legs of `in_use` and the org probe leave them out, and
# the Postgres in-use reads (`steps_pg.pg_holds_namespace`, `pg_holds_org`) take their
# place. `loom.principal_groups` is not a state table; only the org probe reads it.
POSTGRES_HEADS = frozenset({"loom.namespace_grants", "loom.collections", "loom.principal_groups"})

# The census tables a request writes a row about itself in, under the name it names,
# registered or not: a latency reading, an exposure, a search's trace. They record that
# a request ran, not what the namespace holds, so a workload trust makes an agent's
# namespace over them.
REQUEST_TRACES: frozenset[str] = frozenset(
    {
        "loom.events",
        "loom.memory_exposures",
        "loom.read_receipts",
        "loom.search_trace_log",
        "loom.code_search_trace",
        "loom.code_search_outcome",
        "loom.code_hook_events",
    }
)


async def in_use(
    org: str, namespace: str, tables: list[str], *, ch: _CHClient | None = None
) -> bool:
    """Whether (org, namespace) holds a row in any of `tables` or a live row in
    `STATE_TABLES`, registered or not. A data row counts whether or not it is
    tombstoned, as a stored row of the name.

    One statement, each branch stopping at one row. A fresh name matches nothing, so
    each branch reads to the end of its range: the name's (org, namespace) range, or the
    org's rows for the few tables keyed by org alone (listed in the sort-key test), and
    never another org's. On a replicated or shared table, each table read under
    `sequential_reads` costs a Keeper round trip, and three state tables are read twice."""
    ch = ch or _default_client()
    heads = POSTGRES_HEADS if pg.enabled() else frozenset()
    branches = [
        f"(SELECT 1 FROM {t} {cond} LIMIT 1)" for t, cond in STATE_TABLES.items() if t not in heads
    ]
    # The table names come from the erasure registry (census.namespace_tables), never
    # from a request.
    branches += [f"(SELECT 1 FROM {table} WHERE {_AT} LIMIT 1)" for table in tables]
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await ch.query_one(
            f"SELECT 1 AS in_use FROM ({' UNION ALL '.join(branches)}) LIMIT 1",
            params={"org": org, "ns": namespace},
        )
    return row is not None


# With no router, the tables whose rows say an org is taken: every MergeTree or KeeperMap
# table of Loom's databases with an `org` column, a refreshable view's exchange table left
# out. Less `LOG_TABLES`, it is the set the first cell attach scans
# (server/cli/cell_scan.py). A provider transition's copies are left out too: its cleanup
# drops several copies of each rebuilt table one after another, so the one retry in
# `org_in_use` could meet another drop. They hold only rows copied from a listed table.
_ORG_TABLES_SQL = """
SELECT database, name FROM system.tables
WHERE database IN {dbs:Array(String)}
  AND (endsWith(engine, 'MergeTree') OR engine = 'KeeperMap')
  AND NOT startsWith(name, '.')
  AND NOT startsWith(name, {copy:String})
  AND (database, name) IN (
      SELECT database, table FROM system.columns
      WHERE database IN {dbs:Array(String)} AND name = 'org')
"""


async def org_in_use(org: str, *, ch: _CHClient | None = None) -> bool:
    """Whether `org` holds any row, live or not, in a table `_ORG_TABLES_SQL` lists but the
    log tables: an org with no router exists only as the claim its tokens carry, so its
    rows are what say it is taken. Two statements: the listing, then one probe whose
    branches each stop at one row; both again once if a listed table is gone by the probe."""
    ch = ch or _default_client()
    try:
        return await _org_probe(org, ch)
    except DatabaseError as e:
        # A table dropped between the listing and the probe, such as a table rebuild's
        # twin, which holds only copies of a listed table's rows. An operator rebuild run
        # drops one twin, so one retry covers it. List again.
        if error_code(e) != UNKNOWN_TABLE_CODE:
            raise
        return await _org_probe(org, ch)


async def _org_probe(org: str, ch: _CHClient) -> bool:
    listed = await ch.query_all(
        _ORG_TABLES_SQL, {"dbs": databases(), "copy": ch_names.PROVIDER_COPY_PREFIX}
    )
    names = [f"{ch_names.logical(r['database'])}.{r['name']}" for r in listed]
    heads = POSTGRES_HEADS if pg.enabled() else frozenset()
    # The table names come from system.tables, never from a request.
    branches = [
        f"(SELECT 1 FROM {t} WHERE org = {{org:String}} LIMIT 1)"
        for t in names
        if t not in LOG_TABLES and t not in heads
    ]
    # One org's rows: a security mirror among the tables waits for that org's deliveries
    # alone, so another org's backlog never holds a sign-up.
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await ch.query_one(
            f"SELECT 1 AS in_use FROM ({' UNION ALL '.join(branches)}) LIMIT 1",
            params={"org": org},
        )
    return row is not None


async def bench_gc_candidates(
    *,
    idle_hours: int,
    limit: int,
    org: str | None = None,
    namespaces: tuple[str, ...] = (),
    ch: _CHClient | None = None,
) -> list[BenchGcCandidate]:
    """The rows of `BENCH_GC_CANDIDATES_SQL`. `org` / `namespaces` narrow the scan (the
    CLI's one-off run); `limit` bounds a pass."""
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "idle": idle_hours,
        "org": org or "",
        "nss": list(namespaces),
        "lim": limit,
    }
    # An org owing a delivery has its bench names from the head, so a name registered
    # again under another kind is never collected.
    with pg_registry.patching(
        ("org", "namespace", "kind", "created_at"), "kind = 'bench'"
    ) as registry:
        source = await registry.source(params)
        sql = BENCH_GC_CANDIDATES_SQL.replace("loom.namespaces FINAL", source)
        rows = await ch.query_all(sql, params)
    return [BenchGcCandidate.from_row(r) for r in rows]
