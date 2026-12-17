"""Repository for /v1/admin/* operator-surface queries.

Functions accept wire-shape parameters directly and return raw CH row
dicts; the handler builds the wire Pydantic shape on top.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from server.core import pg_registry
from server.core.ch_names import SCHEMA, database, logical, telemetry_database
from server.core.ch_params import none_of
from server.core.event_source import ALL_EVENTS
from server.core.naming import not_reserved_sql
from server.core.repo_base import _CHClient, _default_client
from server.observability.store.event_reads import MASKED_EVENTS

# The pairs a read leaves out: `admin_routes.hidden_namespaces`.
Hidden = Sequence[tuple[str, str]]


def _orgs_terms(orgs: Sequence[str], hidden: Hidden) -> tuple[list[str], dict[str, Any]]:
    """The terms and parameters that keep a read to the orgs its caller may read (`orgs`),
    without the namespaces of them it may not (`hidden`, as `(org, namespace)`: a name is
    another org's too). The pair list is bound in as many parameters as it needs, when it
    is empty too, so two reads whose pair lists each fit one parameter send one statement
    text."""
    not_hidden, pairs = none_of("(org, namespace)", hidden, "ns_hidden", of="Tuple(String, String)")
    return ["org IN {orgs:Array(String)}", not_hidden], {"orgs": list(orgs), **pairs}


def _orgs_filter(orgs: Sequence[str] | None, hidden: Hidden = ()) -> tuple[str, dict[str, Any]]:
    """`_orgs_terms` as `AND` terms with their parameters; nothing for None, a read of
    every org, which binds neither list."""
    if orgs is None:
        return "", {}
    terms, params = _orgs_terms(orgs, hidden)
    return "".join(f" AND {term}" for term in terms), params


# ----------------------------------------------------------------------
# Schema.status — diff migrations against system.tables
# ----------------------------------------------------------------------


async def list_loom_tables(*, ch: _CHClient | None = None) -> list[str]:
    """Names of tables in the schema database, and `loom_telemetry.<name>` for
    the telemetry database (excluding CH MV inner_id bookkeeping). Backs
    /v1/admin/schema.status."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        "SELECT database, name FROM system.tables WHERE database IN {dbs:Array(String)}",
        {"dbs": [database(), telemetry_database()]},
    )
    return [
        r["name"] if logical(r["database"]) == SCHEMA else f"{logical(r['database'])}.{r['name']}"
        for r in rows
        if not r["name"].startswith(".inner")
    ]


# ----------------------------------------------------------------------
# Audit + events tail
# ----------------------------------------------------------------------


async def audit_summary(
    since_seconds: int,
    *,
    org: str | None = None,
    namespace: str | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Aggregate audit_log by org and event_type over a window; the caller sums each
    event type over the orgs it may read."""
    ch = ch or _default_client()
    where = [
        "ts >= toDateTime64(now() - INTERVAL {since:UInt32} SECOND, 3, 'UTC')",
        not_reserved_sql(),
    ]
    params: dict[str, Any] = {"since": int(since_seconds)}
    if org:
        where.append("org = {p_org:String}")
        params["p_org"] = org
    if namespace:
        where.append("namespace = {p_ns:String}")
        params["p_ns"] = namespace
    return await ch.query_all(
        f"""
        SELECT org,
               event_type,
               count() AS cnt,
               min(ts) AS first_ts,
               max(ts) AS last_ts
        FROM loom.audit_log
        WHERE {" AND ".join(where)}
        GROUP BY org, event_type
        """,
        params=params,
    )


async def setting_changes(
    event_type: str, name: str, limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The deployment-wide `event_type` rows (org and namespace `-`) of setting
    `name` ("" = all), newest first; the sort key's prefix bounds the read."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT ts, actor, subject
        FROM loom.audit_log
        WHERE org = '-' AND namespace = '-' AND event_type = {event:String}
          AND ({name:String} = '' OR JSONExtractString(subject, 'name') = {name:String})
        ORDER BY ts DESC
        LIMIT {limit:UInt32}
        """,
        params={"event": event_type, "name": name, "limit": int(limit)},
    )


async def events_tail(
    since_seconds: int,
    limit: int,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    filters: dict[str, str | bool] | None = None,
    operator: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Recent rows from loom.agent_events for live debugging, of `orgs` (None: every org)
    without the `hidden` namespaces.

    `filters` keys: namespace, agent, operation (str), success (bool).
    Unknown keys are ignored — caller validates.

    `pack_tokens` and `pack_sections` are the size a `context.pack` row recorded
    (`event_args._pack_size_columns`): the count when the stored text is digits, and the
    sections whose value is digits (a pair the map's bound cut is not). NULL and an empty
    map on any other row.
    """
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    where = [
        "ts >= toDateTime64(now() - INTERVAL {since:UInt32} SECOND, 3, 'UTC')",
        not_reserved_sql(),
    ]
    params: dict[str, Any] = {"since": int(since_seconds), "lim": int(limit)}
    if orgs is not None:
        terms, bound = _orgs_terms(orgs, hidden)
        where += terms
        params |= bound
    filters = filters or {}
    for key in ("namespace", "agent", "operation"):
        val = filters.get(key)
        if val:
            where.append(f"{key} = {{p_{key}:String}}")
            params[f"p_{key}"] = str(val)
    if "success" in filters:
        where.append("success = {p_success:Bool}")
        params["p_success"] = bool(filters["success"])
    return await ch.query_all(
        f"""
        SELECT ts, org, namespace, agent, operation, latency_ms,
               success, error_code, request_id, trace_id,
               if(match(args['out_pack_tokens'], '^[0-9]+$'),
                  toUInt64OrNull(args['out_pack_tokens']), NULL) AS pack_tokens,
               mapApply((k, v) -> (k, toUInt64OrZero(v)),
                        mapFilter((k, v) -> match(v, '^[0-9]+$'),
                                  extractKeyValuePairs(args['out_pack_sections'], '=', ',')))
                   AS pack_sections
        FROM {ALL_EVENTS if operator else MASKED_EVENTS}
        WHERE {" AND ".join(where)}
        ORDER BY ts DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


# ----------------------------------------------------------------------
# Budget violations
# ----------------------------------------------------------------------


async def budget_violations(
    since_seconds: int,
    limit: int,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The violations of `orgs` (None: every org) without the `hidden` namespaces."""
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    extra_where, params = _orgs_filter(orgs, hidden)
    params.update(since=int(since_seconds), lim=int(limit))
    return await ch.query_all(budget_violations_sql(extra_where), params=params)


def budget_violations_sql(extra_where: str = "") -> str:
    """The `/v1/admin/budget.violations` read: budget violations are
    `budget_violation` events on the loom.events stream, the reading in the
    JSON payload, identity typed. Sorting key
    `(org, namespace, kind, ts)`: an org-scoped read is a key-range scan."""
    return f"""
        SELECT namespace,
               JSONExtractString(payload, 'operation')         AS operation,
               toUInt64(sum(1 + JSONExtractUInt(payload, 'suppressed_since_last')))
                                                                AS violations,
               max(JSONExtractFloat(payload, 'overage_ratio'))  AS max_overage_ratio,
               round(avg(JSONExtractFloat(payload, 'overage_ratio')), 3)
                                                                AS avg_overage_ratio,
               max(toDateTime(ts))                              AS last_violation_at
        FROM loom.events
        WHERE kind = 'budget_violation'
          AND ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
          AND {not_reserved_sql()}
          {extra_where}
        GROUP BY namespace, operation
        ORDER BY violations DESC
        LIMIT {{lim:UInt32}}
        """


# The request's consumer: the column, or when it is empty the request's own
# `args.consumer`.
_CONSUMER_KEY = "if(consumer = '', args['consumer'], consumer)"


async def consumers(
    since_seconds: int,
    limit: int,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    operator: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Per-consumer calls, errors, latency and spend over a window.

    Reads the `consumer` column; a row with an empty column falls back to the
    request's own `args.consumer`. Request rows
    only — a worker pass is nobody's consumer. `claimed_calls` /
    `claimed_spend_usd` count the rows whose tag a token claim bound
    (`args['consumer_source'] = 'claimed'`); the rest were the request's own
    word or the subject class. The rows of the `hidden` namespaces count in no number."""
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    extra_where, params = _orgs_filter(orgs, hidden)
    params.update(since=int(since_seconds), lim=int(limit))
    consumer_key = _CONSUMER_KEY
    return await ch.query_all(
        f"""
        SELECT {consumer_key}                                    AS consumer_key,
               count()                                          AS calls,
               countIf(NOT success)                             AS errors,
               countIf(NOT success AND error_code = 'INTERNAL_ERROR') AS server_errors,
               round(errors / calls, 4)                         AS error_rate,
               quantileExact(0.5)(latency_ms)                   AS p50_ms,
               quantile(0.95)(latency_ms)                       AS p95_ms,
               round(sum(upstream_cost_usd), 6)                 AS spend_usd,
               countIf(operation = 'code.outcome')              AS outcome_calls,
               uniqExact(namespace)                             AS namespaces,
               uniqExact(operation)                             AS ops_distinct,
               countIf(args['consumer_source'] = 'claimed')     AS claimed_calls,
               round(sumIf(upstream_cost_usd, args['consumer_source'] = 'claimed'), 6)
                                                                AS claimed_spend_usd,
               max(ts)                                          AS last_seen
        FROM {ALL_EVENTS if operator else MASKED_EVENTS}
        WHERE kind = 'request'
          {"" if operator else "AND mirror_marked = 0"}
          AND ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
          AND {not_reserved_sql()}
          {extra_where}
        GROUP BY consumer_key
        ORDER BY calls DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


# The `consumer` values that are the subject-class fallback, not a tag a
# client sent (server/observability/consumer.py::subject_class).
_UNTAGGED_CONSUMERS = ("", "anonymous", "user", "service-account")


async def consumer_tagging(
    since_seconds: int,
    limit: int,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    operator: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Per (org, agent) — the identity a token's calls are
    written under — how many request rows carried an explicit `consumer` tag
    and how many fell back to the subject class, so a client that tags only
    some of its calls reads as one row with a ratio, not two consumers."""
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    extra_where, params = _orgs_filter(orgs, hidden)
    params.update(since=int(since_seconds), lim=int(limit))
    consumer_key = _CONSUMER_KEY
    return await ch.query_all(
        f"""
        SELECT org, agent,
               count()                                                   AS calls,
               countIf({consumer_key} NOT IN {{untagged:Array(String)}}) AS tagged,
               calls - tagged                                          AS untagged,
               round(tagged / calls, 4)                                AS tagged_ratio,
               anyIf({consumer_key},
                     {consumer_key} NOT IN {{untagged:Array(String)}})  AS tag,
               uniqExactIf(operation,
                           {consumer_key} NOT IN {{untagged:Array(String)}}) AS tagged_ops,
               uniqExactIf(operation,
                           {consumer_key} IN {{untagged:Array(String)}})     AS untagged_ops
        FROM {ALL_EVENTS if operator else MASKED_EVENTS}
        WHERE kind = 'request'
          {"" if operator else "AND mirror_marked = 0"}
          AND ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
          AND {not_reserved_sql()}
          {extra_where}
        GROUP BY org, agent
        ORDER BY calls DESC
        LIMIT {{lim:UInt32}}
        """,
        params={**params, "untagged": list(_UNTAGGED_CONSUMERS)},
    )


async def consumer_outcomes(
    since_seconds: int,
    limit: int,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Outcome feedback per client over a window: the `source` a code.outcome
    row names is the consumer tag by convention (plugin_hook, the shunt, an
    external client's name), so the two sides join by name."""
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    extra_where, params = _orgs_filter(orgs, hidden)
    params.update(since=int(since_seconds), lim=int(limit))
    return await ch.query_all(
        f"""
        SELECT source                                              AS consumer_key,
               count()                                             AS outcome_rows,
               countIf(action IN ('opened_file', 'used_in_answer')) AS outcome_positive,
               countIf(action IN ('fell_back_grep', 'ignored'))     AS outcome_negative,
               countIf(action IN ('shunt_hit', 'shunt_pass'))       AS shunt_rows,
               sum(tokens_saved)                                    AS tokens_saved
        FROM loom.code_search_outcome
        WHERE ts >= toDateTime(now() - INTERVAL {{since:UInt32}} SECOND, 'UTC')
          AND {not_reserved_sql()}
          {extra_where}
        GROUP BY source
        ORDER BY outcome_rows DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


# ----------------------------------------------------------------------
# The orgs a platform-admin read naming no org would read: each is checked for
# the caller first, and the read keeps to the ones that pass
# (`admin_routes.admitted_orgs`).
# ----------------------------------------------------------------------


async def _orgs(sql: str, since_seconds: int, ch: _CHClient | None) -> list[str]:
    ch = ch or _default_client()
    rows = await ch.query_all(sql, params={"since": int(since_seconds)})
    return [str(r["org"]) for r in rows]


async def event_orgs(since_seconds: int, *, ch: _CHClient | None = None) -> list[str]:
    """The orgs `events_tail` reads over the window."""
    return await _orgs(
        f"""
        SELECT DISTINCT org FROM {ALL_EVENTS}
        WHERE ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
          AND {not_reserved_sql()}
        """,
        since_seconds,
        ch,
    )


async def budget_violation_orgs(since_seconds: int, *, ch: _CHClient | None = None) -> list[str]:
    """The orgs `budget_violations` reads over the window."""
    return await _orgs(
        f"""
        SELECT DISTINCT org FROM loom.events
        WHERE kind = 'budget_violation'
          AND ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
          AND {not_reserved_sql()}
        """,
        since_seconds,
        ch,
    )


async def consumer_orgs(since_seconds: int, *, ch: _CHClient | None = None) -> list[str]:
    """The orgs `consumers`, `consumer_tagging` and `consumer_outcomes` read over the
    window."""
    return await _orgs(
        f"""
        SELECT DISTINCT org FROM (
            SELECT org FROM {ALL_EVENTS}
            WHERE kind = 'request'
              AND ts >= toDateTime64(now() - INTERVAL {{since:UInt32}} SECOND, 3, 'UTC')
              AND {not_reserved_sql()}
            UNION ALL
            SELECT org FROM loom.code_search_outcome
            WHERE ts >= toDateTime(now() - INTERVAL {{since:UInt32}} SECOND, 'UTC')
              AND {not_reserved_sql()}
        )
        """,
        since_seconds,
        ch,
    )


async def directory_orgs(*, ch: _CHClient | None = None) -> list[str]:
    """The orgs of the namespace directory, for what is served only where every org
    admits the caller (`admin_routes.every_org_admits`). Every row counts, whatever its
    state: an org too many is asked its decision, and no directory org is missed. Under
    Postgres an org owing the mirror a delivery has its rows from the head."""
    ch = ch or _default_client()
    params: dict[str, Any] = {}
    with pg_registry.patching(("org",)) as registry:
        source = await registry.source(params, "loom.namespaces")
        rows = await ch.query_all(f"SELECT DISTINCT org FROM {source}", params)
    return [str(r["org"]) for r in rows]


# ----------------------------------------------------------------------
# Fleet observability
# ----------------------------------------------------------------------


async def fleet_cost(
    since_seconds: int,
    top_n: int,
    group_by: str,
    *,
    orgs: Sequence[str] | None = None,
    hidden: Hidden = (),
    operator: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Top-N rollup over agent_events of `orgs` (None: every org) without the `hidden`
    namespaces. group_by ∈ {namespace, agent, org}."""
    if orgs is not None and not orgs:
        return []  # no org to read
    ch = ch or _default_client()
    extra_where, params = _orgs_filter(orgs, hidden)
    params.update(since=int(since_seconds), top_n=int(top_n))
    namespaces_select = (
        ", uniqExact(namespace) AS namespaces_distinct" if group_by != "namespace" else ""
    )
    return await ch.query_all(
        f"""
        SELECT
            {group_by}            AS key,
            sum(upstream_cost_usd) AS total_cost_usd,
            count()                AS total_calls,
            uniqExact(operation)   AS ops_distinct
            {namespaces_select}
        FROM {ALL_EVENTS if operator else MASKED_EVENTS}
        WHERE ts >= now() - INTERVAL {{since:UInt32}} SECOND AND {not_reserved_sql()}
          {"" if operator else "AND mirror_marked = 0"}
          {extra_where}
        GROUP BY {group_by}
        ORDER BY total_cost_usd DESC
        LIMIT {{top_n:UInt32}}
        """,
        params=params,
    )
