"""Compose retention + tiering TTL clauses from global env vars and
per-namespace overrides from loom.namespaces.

Two layers stack: global env vars (LOOM_RETENTION_<TABLE>_DAYS,
LOOM_TIERING_<TABLE>_WARM_DAYS) are the default for any row whose
(org, namespace) has no override; per-namespace overrides are rows in
loom.namespaces with non-zero `retention_days` / `warm_days`. Under the
Postgres authority each org's default retention (`fetch_org_defaults`) sits
between them: it applies to the org's namespaces that have no value of their own.

Each managed table gets ONE `ALTER TABLE … MODIFY TTL`. With overrides
present, the TTL uses `multiIf` to dispatch on (org, namespace) — first
match wins, else the global default. No override and no global env var
means no TTL: a table that still carries one from an earlier pass gets
`ALTER TABLE … REMOVE TTL` (none of the managed tables has a schema TTL).

Namespace retention never expires audit rows; their retention comes only from
the audit setting. Namespace tiering may still move them to warm storage.

Once a table's backfill has set every row's retention stamps (`retention_state`), its
clause reads the stamps instead (`_fixed_ttl`): the same size for any number of
namespaces, with a hold list of hashed namespaces and orgs whose retention was
lengthened and whose rows still carry the shorter stamp.

`loom.memory_usage_events` takes one global window and no namespace's: its readers sum
credits across namespaces under one bound (`server/memory/store/usage.py::USAGE_WINDOW`),
so its clause is `ts + INTERVAL N DAY DELETE` whatever the overrides, and it carries no
stamps.

The memory window reaches `loom.memory_versions`: a key's versions leave
`created_at + N days` after the key's first write, the instant a read at another
time stops serving them (`server/memory/app/past_time.py::aged_out`). The
history has no warm tier. The search documents' window reaches their vector copies
in `loom.memory_vectors`, which carry the source row's `created_at`; they have no
warm tier either.
"""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from server.core import pg, pg_registry
from server.core.ch_errors import error_code
from server.core.ch_names import split_table
from server.core.ch_params import FIELD_BYTES
from server.core.retention_stamps import FOREVER_DAYS
from server.core.ttl_cache import TtlCache
from server.settings import settings
from server.storage import retention_state
from server.storage.retention_state import RETENTION, WARM, Hold

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RetentionTarget:
    """One table's retention configuration.

    `ttl_column_expr` is the SQL expression the TTL is keyed on —
    usually a column name (`ts`, `created_at`, `ingested_at`), but
    for loom.memory it's `coalesce(expires_at, created_at)` so caller
    expires_at wins over the operator backstop. `retention_days` and
    `warm_days` read the table's two global settings. `per_namespace` False keeps a
    namespace's and an org's retention and warm days off the table, with no stamps.
    """

    table: str
    ttl_column_expr: str
    retention_days: Callable[[Any], int]
    warm_days: Callable[[Any], int]
    per_namespace: bool = True


# Tables this module manages; each reads its retention_<t>_days and
# tiering_<t>_warm_days setting (server/settings/catalog.py).
TARGETS: tuple[RetentionTarget, ...] = (
    RetentionTarget(
        "loom.audit_log",
        "ts",
        lambda s: s.retention_audit_log_days,
        lambda s: s.tiering_audit_log_warm_days,
    ),
    RetentionTarget(
        "loom.agent_events",
        "ts",
        lambda s: s.retention_agent_events_days,
        lambda s: s.tiering_agent_events_warm_days,
    ),
    RetentionTarget(
        "loom.agent_events_private",
        "ts",
        lambda s: s.retention_agent_events_days,
        lambda s: s.tiering_agent_events_warm_days,
    ),
    RetentionTarget(
        "loom.memory",
        "coalesce(expires_at, created_at)",
        lambda s: s.retention_memory_days,
        lambda s: s.tiering_memory_warm_days,
    ),
    # Every version of one life of a key carries the `created_at` of the key's first
    # write, so they share one expiry and leave together. A version's `expires_at` is
    # its own: the head's `coalesce` here would split a key.
    RetentionTarget(
        "loom.memory_versions",
        "created_at",
        lambda s: s.retention_memory_days,
        lambda s: 0,
    ),
    RetentionTarget(
        "loom.memory_embeddings",
        "created_at",
        lambda s: s.retention_memory_embeddings_days,
        lambda s: s.tiering_memory_embeddings_warm_days,
    ),
    # The memory vector index's copy of each search document's vector carries its
    # source row's `created_at`, so it leaves with it: the same window, the same
    # namespace overrides. No warm tier: the graphs stay on the hot volume.
    RetentionTarget(
        "loom.memory_vectors",
        "created_at",
        lambda s: s.retention_memory_embeddings_days,
        lambda s: 0,
    ),
    RetentionTarget(
        "loom.conversations",
        "ts",
        lambda s: s.retention_conversations_days,
        lambda s: s.tiering_conversations_warm_days,
    ),
    RetentionTarget(
        "loom.chunks",
        "created_at",
        lambda s: s.retention_chunks_days,
        lambda s: s.tiering_chunks_warm_days,
    ),
    RetentionTarget(
        "loom.documents",
        "ingested_at",
        lambda s: s.retention_documents_days,
        lambda s: s.tiering_documents_warm_days,
    ),
    # Keyed on ts, which the table is partitioned by, so its parts expire whole
    # (ttl_only_drop_parts). Never on credited_at: a compensation's ts is later.
    RetentionTarget(
        "loom.memory_usage_events",
        "ts",
        lambda s: s.retention_memory_usage_events_days,
        lambda s: 0,
        per_namespace=False,
    ),
)

# Tables whose one window covers every namespace.
_GLOBAL_ONLY = frozenset(t.table for t in TARGETS if not t.per_namespace)


# Tables a namespace's warm_days never moves: no history and no index graph (their
# `warm_days` setting is 0). The ALTER would fail where the warm volume is absent.
_NO_WARM_TIER = ("loom.memory_versions", "loom.memory_vectors")

# Tables a retention TTL must not touch under the Postgres authority: it would delete
# ClickHouse's copy of rows Postgres still serves, or the vectors of live memories.
_PG_HELD = (
    "loom.memory",
    "loom.memory_versions",
    "loom.memory_embeddings",
    "loom.memory_vectors",
    "loom.documents",
)


def _warm_volume_name(settings_obj: Any) -> str:
    """Cluster operator can name the volume anything; default 'warm'."""
    name = settings_obj.tiering_warm_volume_name
    return name.strip() or "warm"


def _sql_quote(s: str) -> str:
    """Single-quote a string literal for embedding in a CH expression.

    org and namespace values come from operator-controlled wire ops,
    but escape defensively — a stray apostrophe must not corrupt the
    ALTER statement.
    """
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


# A row whose namespace has no override and no global default never expires
# (ClickHouse's DateTime ceiling is 2106).
_NEVER = "toDateTime('2099-12-31 23:59:59')"


def _per_namespace(
    overrides: list[dict[str, Any]],
    field: str,
    *,
    global_days: int,
    per_row_expr: Callable[[int], str],
    org_defaults: dict[str, int] | None = None,
) -> str | None:
    """The TTL expression for one side (retention or tiering): the global
    default alone, or a `multiIf` that gives each namespace with a non-zero
    `field` its own day count, then each org of `org_defaults` its default
    (first match wins), and every other row the global default. None when
    nothing is set."""
    with_days = [o for o in overrides if int(o.get(field) or 0) > 0]
    orgs = sorted((org_defaults or {}).items())
    if not with_days and not orgs and global_days <= 0:
        return None
    default = per_row_expr(global_days) if global_days > 0 else _NEVER
    if not with_days and not orgs:
        return default
    cases: list[str] = []
    for ovr in with_days:
        cases.append(_namespace_case(ovr["org"], ovr["namespace"]))
        cases.append(per_row_expr(int(ovr[field])))
    for org, days in orgs:
        cases.append(f"org = {_sql_quote(org)}")
        cases.append(per_row_expr(days))
    return f"multiIf({', '.join(cases)}, {default})"


def _namespace_case(org: str, namespace: str) -> str:
    return f"org = {_sql_quote(org)} AND namespace = {_sql_quote(namespace)}"


def _expires(target: RetentionTarget, days: int) -> str:
    """When a row of `target` expires under a retention of `days`."""
    if target.table == "loom.memory":
        # caller expires_at wins; operator N-day backstops rows without one
        return f"coalesce(expires_at, created_at + INTERVAL {days} DAY)"
    return f"{target.ttl_column_expr} + INTERVAL {days} DAY"


def _retention_clause(
    target: RetentionTarget,
    *,
    global_days: int,
    namespace_overrides: list[dict[str, Any]],
    org_defaults: dict[str, int] | None = None,
) -> str | None:
    """DELETE-side TTL expression; None if nothing should expire."""
    expr = _per_namespace(
        namespace_overrides,
        "retention_days",
        global_days=global_days,
        per_row_expr=lambda days: _expires(target, days),
        org_defaults=org_defaults,
    )
    return None if expr is None else f"{expr} DELETE"


def _tiering_clause(
    target: RetentionTarget,
    *,
    global_days: int,
    namespace_overrides: list[dict[str, Any]],
    warm_volume: str,
) -> str | None:
    """TO VOLUME side, same shape as _retention_clause. Tiering keys on the
    column expression even for memory: moving a caller-expiring row to warm
    before its own expiry is wasteful, and operator tiering is for cost, not
    compliance."""
    expr = _per_namespace(
        namespace_overrides,
        "warm_days",
        global_days=global_days,
        per_row_expr=lambda days: f"{target.ttl_column_expr} + INTERVAL {days} DAY",
    )
    return None if expr is None else f"{expr} TO VOLUME '{warm_volume}'"


def _fixed_retention(target: RetentionTarget, global_days: int, hold: Hold) -> str:
    """DELETE side that reads the row's stamps: its namespace's own days, else its org's
    default, else the table's (`FOREVER_DAYS` when none), held at the days a lengthening
    asked until its restamp. The time is widened to DateTime64 so 36,500 days stays
    below DateTime's 2106 ceiling."""
    fallback = global_days or FOREVER_DAYS
    days = (
        "if(retention_days > 0, retention_days, "
        f"if(org_retention_days > 0, org_retention_days, {fallback}))"
    )
    held = _held(hold, fallback)
    if held:
        days = f"greatest({days}, {held})"
    d = _DAYS_PARAM
    # Under the Postgres authority no memory table reads a retention stamp
    # (`namespace_retention_applies`), so the key is a plain column.
    expiry = f"toDateTime64({target.ttl_column_expr}, 3) + toIntervalDay({d})"
    # The days are read twice, and a TTL takes no alias: a one-element arrayMap binds
    # them once, so the hold list renders once in the clause.
    return (
        f"arrayElement(arrayMap({d} -> if({d} = {FOREVER_DAYS}, {_NEVER}, {expiry}),"
        f" [{days}]), 1) DELETE"
    )


# The lambda parameter that holds a row's retention days; no managed table has the column.
_DAYS_PARAM = "retention_ttl_days"


def _held(hold: Hold, fallback: int) -> str:
    """The held days of a row, or '' with nothing held. A pair entry holds every row of
    its namespace; an org entry only rows without a value of their own. A hash collision
    can only keep a row longer, never shorter."""
    parts = []
    if hold.pairs:
        by_hash: dict[int, int] = {}
        for p in hold.pairs:
            days = p.own_days or p.org_days or fallback
            by_hash[p.hash] = max(days, by_hash.get(p.hash, 0))
        parts.append(f"transform(cityHash64(org, namespace), {_lists(by_hash)}, 0)")
    if hold.orgs:
        by_org: dict[int, int] = {}
        for o in hold.orgs:
            by_org[o.hash] = max(o.org_days or fallback, by_org.get(o.hash, 0))
        parts.append(f"if(retention_days = 0, transform(cityHash64(org), {_lists(by_org)}, 0), 0)")
    if len(parts) == 2:
        return f"greatest({parts[0]}, {parts[1]})"
    return parts[0] if parts else ""


def _lists(days_by_hash: dict[int, int]) -> str:
    keys = sorted(days_by_hash)
    return f"[{', '.join(map(str, keys))}], [{', '.join(str(days_by_hash[k]) for k in keys)}]"


def _fixed_tiering(target: RetentionTarget, global_days: int, warm_volume: str) -> str:
    """TO VOLUME side that reads the row's warm_days, else the table's default. With no
    default a row stays where it is: `T + 0` would move it at once."""
    t = target.ttl_column_expr
    default = f"{t} + toIntervalDay({global_days})" if global_days > 0 else _NEVER
    return f"if(warm_days > 0, {t} + toIntervalDay(warm_days), {default}) TO VOLUME '{warm_volume}'"


def _fixed_ttl(
    target: RetentionTarget,
    stamps: frozenset[str],
    *,
    retention_days: int,
    tiering_days: int,
    warm_volume: str,
    hold: Hold,
) -> str | None:
    """The clause of a table whose TTL reads `stamps`; a side without its stamp keeps
    the table default alone."""
    if RETENTION in stamps:
        retention_part: str | None = _fixed_retention(target, retention_days, hold)
    else:
        retention_part = _retention_clause(
            target, global_days=retention_days, namespace_overrides=[]
        )
    if WARM in stamps:
        tiering_part: str | None = _fixed_tiering(target, tiering_days, warm_volume)
    else:
        tiering_part = _tiering_clause(
            target, global_days=tiering_days, namespace_overrides=[], warm_volume=warm_volume
        )
    parts = [p for p in (tiering_part, retention_part) if p]
    return "TTL " + ", ".join(parts) if parts else None


def _compose_ttl(
    target: RetentionTarget,
    *,
    retention_days: int,
    tiering_days: int,
    warm_volume: str,
    namespace_overrides: list[dict[str, Any]],
    org_defaults: dict[str, int] | None = None,
) -> str | None:
    """Compose the full TTL clause (retention + tiering)."""
    retention_part = _retention_clause(
        target,
        global_days=retention_days,
        namespace_overrides=namespace_overrides,
        org_defaults=org_defaults,
    )
    tiering_part = _tiering_clause(
        target,
        global_days=tiering_days,
        namespace_overrides=namespace_overrides,
        warm_volume=warm_volume,
    )

    parts = []
    if tiering_part:
        parts.append(tiering_part)
    if retention_part:
        parts.append(retention_part)
    if not parts:
        return None
    return "TTL " + ", ".join(parts)


async def fetch_namespace_overrides(ch: Any) -> list[dict[str, Any]]:
    """One dict per (org, namespace) with a non-zero retention/warm. Read with sequential
    consistency, as the recalculation worker reads the lowerings, so a clause planned
    after that read holds each of them. Under the Postgres authority the head's rows, which
    `namespaces_retention` indexes."""
    if pg.enabled():
        return await pg_registry.select(
            ("org", "namespace", "retention_days", "warm_days"),
            "retention_days > 0 OR warm_days > 0",
            order=("org", "namespace"),
        )
    rows: list[dict[str, Any]] = await ch.query_all(
        """
        SELECT org, namespace, retention_days, warm_days
        FROM loom.namespaces FINAL
        WHERE retention_days > 0 OR warm_days > 0
        ORDER BY org, namespace
        SETTINGS select_sequential_consistency = 1
        """,
    )
    return rows


async def fetch_org_defaults(ch: Any) -> dict[str, int]:
    """Each org's default retention, read as consistently as the overrides. Only the
    Postgres mode has org defaults (`org.set_retention`)."""
    rows = await ch.query_all(
        "SELECT org, retention_days FROM loom.org_retention FINAL WHERE retention_days > 0"
        " SETTINGS select_sequential_consistency = 1"
    )
    return {str(r["org"]): int(r["retention_days"]) for r in rows}


def compute_alters(
    settings_obj: Any,
    *,
    namespace_overrides: list[dict[str, Any]] | None = None,
    stamps: dict[str, frozenset[str]] | None = None,
    holds: dict[str, Hold] | None = None,
    org_defaults: dict[str, int] | None = None,
) -> list[tuple[RetentionTarget, str, dict[str, Any]]]:
    """Return (target, alter_sql, debug_params) tuples. Pure function —
    tests pass an explicit namespace_overrides list. A table named in `stamps` gets the
    clause that reads those stamps, holding its entry of `holds`. Any other table where a
    namespace's retention applies names each namespace, then each org of `org_defaults`
    (`fetch_org_defaults`)."""
    ovr_all = namespace_overrides or []
    warm_volume = _warm_volume_name(settings_obj)
    out: list[tuple[RetentionTarget, str, dict[str, Any]]] = []

    from server.core import pg

    for target in TARGETS:
        r_days = max(0, target.retention_days(settings_obj) or 0)
        t_days = max(0, target.warm_days(settings_obj) or 0)
        overrides = ovr_all
        if target.table == "loom.audit_log":
            # Memory retention must not erase the evidence of its own deletion.
            overrides = [{**o, "retention_days": 0} for o in ovr_all]
        if target.table in _NO_WARM_TIER:
            overrides = [{**o, "warm_days": 0} for o in ovr_all]
        if not target.per_namespace:
            overrides = []
        if target.table in (*_PG_HELD, "loom.chunks") and pg.enabled():
            # Postgres holds memory and document heads: a TTL here would delete only
            # ClickHouse's copy (or only its vectors, leaving live memories search no
            # longer finds), and the text would stay in Postgres. A namespace's
            # retention_days leaves a document's chunks with it; LOOM_RETENTION_CHUNKS_DAYS,
            # set alone, expires chunks alone under either authority.
            overrides = [{**o, "retention_days": 0} for o in overrides]
            if target.table in _PG_HELD:
                r_days = 0

        read = (stamps or {}).get(target.table)
        if read:
            ttl_clause = _fixed_ttl(
                target,
                read,
                retention_days=r_days,
                tiering_days=t_days,
                warm_volume=warm_volume,
                hold=(holds or {}).get(target.table, Hold()),
            )
        else:
            ttl_clause = _compose_ttl(
                target,
                retention_days=r_days,
                tiering_days=t_days,
                warm_volume=warm_volume,
                namespace_overrides=overrides,
                org_defaults=org_defaults if namespace_retention_applies(target.table) else None,
            )
        if ttl_clause is None:
            continue
        alter_sql = f"ALTER TABLE {target.table} MODIFY {ttl_clause}"
        out.append(
            (
                target,
                alter_sql,
                {
                    "retention_global": r_days,
                    "tiering_global": t_days,
                    "overrides": len(overrides),
                },
            )
        )

    return out


# Where a namespace's retention applies only under the ClickHouse authority.
_CH_ONLY_RETENTION = (*_PG_HELD, "loom.chunks")


def namespace_retention_applies(table: str) -> bool:
    """Whether a namespace's `retention_days` reaches `table`'s TTL. Mirrors
    `compute_alters`: never on audit_log or a table with one global window, and not on
    memory, its history, its vectors, documents or chunks under the Postgres authority."""
    from server.core import pg

    if table == "loom.audit_log" or table in _GLOBAL_ONLY:
        return False
    return not (table in _CH_ONLY_RETENTION and pg.enabled())


def _shortens(settings_obj: Any, before: tuple[int, int], after: tuple[int, int]) -> bool:
    """Whether rows whose (own, org default) retention goes from `before` to `after` keep
    less on any table where a namespace's retention applies, given each table's own
    default (0 at every level is forever)."""

    def effective(own_org: tuple[int, int], table_days: int) -> float:
        return own_org[0] or own_org[1] or table_days or float("inf")

    return any(
        effective(after, t.retention_days(settings_obj) or 0)
        < effective(before, t.retention_days(settings_obj) or 0)
        for t in TARGETS
        if namespace_retention_applies(t.table)
    )


def lowers_retention(settings_obj: Any, old_days: int, new_days: int, org_days: int) -> bool:
    """Whether a namespace's own retention going from `old_days` to `new_days` shortens
    what its rows keep on any table where it applies, given its org's default and each
    table's own default (0 at every level is forever)."""
    return _shortens(settings_obj, (old_days, org_days), (new_days, org_days))


def lengthens_retention(settings_obj: Any, old_days: int, new_days: int, org_days: int) -> bool:
    """Whether that change keeps its rows longer on any table: the rows still stamped
    with the old value are held at the new one until their restamp."""
    return _shortens(settings_obj, (new_days, org_days), (old_days, org_days))


def org_lowers_retention(settings_obj: Any, old_days: int, new_days: int) -> bool:
    """Whether an org default going from `old_days` to `new_days` shortens what the rows
    of its namespaces without their own value keep on any table."""
    return _shortens(settings_obj, (0, old_days), (0, new_days))


def org_lengthens_retention(settings_obj: Any, old_days: int, new_days: int) -> bool:
    return _shortens(settings_obj, (0, new_days), (0, old_days))


def stamp_targets(table: str, warm_tables: frozenset[str]) -> frozenset[str]:
    """The stamps `table`'s fixed clause reads: `retention` where a namespace's retention
    applies (`namespace_retention_applies`), `warm` where the table's storage policy has
    the warm volume and a namespace's warm_days moves its rows (`_NO_WARM_TIER`)."""
    out = set()
    if namespace_retention_applies(table):
        out.add(RETENTION)
    if table in warm_tables and table not in (*_NO_WARM_TIER, *_GLOBAL_ONLY):
        out.add(WARM)
    return frozenset(out)


# The managed tables with the warm volume, per volume name; each process reads its own.
_WARM_TABLES: TtlCache[str, frozenset[str]] = TtlCache(
    lambda: settings.retention_reconcile_interval_seconds,
    name="storage.warm_volume_tables",
    maxsize=4,
)


async def warm_volume_tables(ch: Any, settings_obj: Any) -> frozenset[str]:
    """The managed tables whose storage policy has the warm volume, read at most once
    per `retention_reconcile_interval_seconds` in this process. Raises when the read
    fails."""
    volume = _warm_volume_name(settings_obj)
    found = _WARM_TABLES.get(volume)
    if found is not None:
        return found
    rows = await ch.query_all(
        "SELECT DISTINCT t.name AS name FROM system.tables AS t"
        " INNER JOIN system.storage_policies AS p ON t.storage_policy = p.policy_name"
        " WHERE t.database = {db:String} AND t.name IN {names:Array(String)}"
        " AND p.volume_name = {warm:String}",
        {
            "db": split_table(TARGETS[0].table)[0],
            "names": [split_table(t.table)[1] for t in TARGETS],
            "warm": volume,
        },
    )
    found = frozenset(f"loom.{r['name']}" for r in rows)
    _WARM_TABLES.put(volume, found)
    return found


async def backfilled_stamps(
    settings_obj: Any, ch: Any, *, fresh: bool = False
) -> dict[str, frozenset[str]]:
    """The tables whose every stamp is backfilled (`retention_state.reads_stamps`), with
    those stamps: the restamps keep them current. None on a ClickHouse-only deployment
    (`retention_state.stamped_clauses`), which reads nothing here. Raises when the warm
    volume or the backfill markers cannot be read."""
    if not retention_state.stamped_clauses():
        return {}
    warm = await warm_volume_tables(ch, settings_obj)
    done = await retention_state.backfilled(ch, fresh=fresh)
    out = {}
    for target in TARGETS:
        targets = stamp_targets(target.table, warm)
        if retention_state.reads_stamps(targets, done, target.table):
            out[target.table] = targets
    return out


async def _stamped(
    settings_obj: Any, ch: Any, *, fresh: bool
) -> tuple[dict[str, frozenset[str]], dict[str, Hold]]:
    """The tables whose clause reads their stamps, and the hold list of every
    backfilled table. A table whose list is past a cap keeps the clause that names each
    namespace, which applies a lengthening at once, until its restamps empty the list:
    a clause that left entries out would delete their rows by the shorter stamp."""
    backfilled = await backfilled_stamps(settings_obj, ch, fresh=fresh)
    holds = await retention_state.holds(ch, [t for t, s in backfilled.items() if RETENTION in s])
    stamps = {t: s for t, s in backfilled.items() if holds.get(t, Hold()).fits()}
    return stamps, holds


async def reading_stamps(
    settings_obj: Any, ch: Any, *, fresh: bool = False
) -> dict[str, frozenset[str]]:
    """The tables whose clause reads their stamps, with the stamps it reads."""
    return (await _stamped(settings_obj, ch, fresh=fresh))[0]


@dataclass(frozen=True)
class Plan:
    """The MODIFY TTL each managed table should carry now and its debug params, the
    stamps each fixed clause reads, and each backfilled table's hold list."""

    alters: dict[str, tuple[str, dict[str, Any]]]
    stamps: dict[str, frozenset[str]]
    holds: dict[str, Hold]


async def _plan(
    settings_obj: Any, ch: Any, namespace_overrides: list[dict[str, Any]] | None = None
) -> Plan:
    """The reconcile pass and the recalculation worker both plan here."""
    if namespace_overrides is None:
        namespace_overrides = await fetch_namespace_overrides(ch)
    stamps, holds = await _stamped(settings_obj, ch, fresh=True)
    # A table that names each namespace while its backfill walks (again, after an
    # older build was live) carries the org defaults its rows follow.
    named = any(namespace_retention_applies(t.table) and t.table not in stamps for t in TARGETS)
    org_defaults = (
        await fetch_org_defaults(ch) if named and retention_state.stamped_clauses() else {}
    )
    alters = {
        target.table: (sql, params)
        for target, sql, params in compute_alters(
            settings_obj,
            namespace_overrides=namespace_overrides,
            stamps=stamps,
            holds=holds,
            org_defaults=org_defaults,
        )
    }
    return Plan(alters, stamps, holds)


async def planned_alters(settings_obj: Any, ch: Any) -> dict[str, str]:
    """The MODIFY TTL each managed table should carry now, by table."""
    return {table: sql for table, (sql, _) in (await _plan(settings_obj, ch)).alters.items()}


async def _formatted(ch: Any, sql: str) -> str:
    """ClickHouse's own canonical single-line form of a statement, so the
    TTL we want and the TTL the table has are compared after the same
    formatter (spacing, parentheses and literal quoting all normalise). A long
    clause is bound in pieces that each fit one form field (`server/core/ch_params.py`)."""
    pieces = [sql[i : i + _PIECE_CHARS] for i in range(0, len(sql), _PIECE_CHARS)] or [""]
    params = {f"q{i}": piece for i, piece in enumerate(pieces)}
    arg = ", ".join(f"{{{name}:String}}" for name in params)
    if len(pieces) > 1:
        arg = f"concat({arg})"
    row = await ch.query_one(f"SELECT formatQuerySingleLine({arg}) AS f", params)
    return str((row or {}).get("f") or "").strip()


# Characters per bound piece: four bytes each at most, so a piece fits FIELD_BYTES.
_PIECE_CHARS = FIELD_BYTES // 4


async def current_ttl(ch: Any, table: str) -> str:
    """The TTL clause `table` carries now (after `TTL `, before `SETTINGS`),
    or '' when it has none. Raises when system.tables cannot be read."""
    db, name = split_table(table)
    row = await ch.query_one(
        "SELECT engine_full FROM system.tables "
        "WHERE database = {db:String} AND name = {name:String}",
        {"db": db, "name": name},
    )
    engine_full = str((row or {}).get("engine_full") or "")
    if " TTL " not in engine_full:
        return ""
    current = engine_full.split(" TTL ", 1)[1]
    for stop in (" SETTINGS ", "\nSETTINGS "):
        if stop in current:
            current = current.split(stop, 1)[0]
    return current.strip()


async def current_ttl_matches(ch: Any, table: str, alter_sql: str) -> bool | None:
    """True when `table` already carries exactly the TTL that `alter_sql`
    would set, False when it differs or has none, None when the check
    itself failed (the caller applies it — fail-open).

    A MODIFY TTL is a full-table mutation on ClickHouse
    Cloud (materialize_ttl_after_modify); re-issuing it from every process at
    boot piles up TTL mutations per table and draws code 517 ("previous
    mutations not finished") once a rewrite outlives the next restart."""
    try:
        have = await installed_ttl(ch, table)
        if not have:
            return False
        want = await _formatted(ch, alter_sql)
        return bool(want) and want == have
    except Exception as e:  # noqa: BLE001 — the comparison never blocks the ALTER
        log.warning("retention/tiering: TTL comparison failed for %s (%s); applying", table, e)
        return None


async def installed_ttl(ch: Any, table: str) -> str:
    """`table`'s installed TTL after ClickHouse's formatter, as `retention_case` is;
    '' when it has none. Raises when it cannot be read."""
    current = await current_ttl(ch, table)
    return await _formatted(ch, f"ALTER TABLE {table} MODIFY TTL {current}") if current else ""


async def retention_case(ch: Any, table: str, org: str, namespace: str, days: int) -> str:
    """The case that gives (`org`, `namespace`) a retention of `days` in `table`'s clause
    that names each namespace, after ClickHouse's formatter. `carries` finds it in an
    installed TTL whatever the rest of the clause holds, which depends on the other
    namespaces and on the settings of the process that planned it."""
    target = next(t for t in TARGETS if t.table == table)
    case = f"{_namespace_case(org, namespace)}, {_expires(target, days)}"
    formatted = await _formatted(ch, f"SELECT multiIf({case}, 0)")
    return formatted.removeprefix("SELECT multiIf(").removesuffix(", 0)")


def carries(installed: str, case: str) -> bool:
    """Whether a formatted TTL (`installed_ttl`) holds a formatted case: the first of a
    `multiIf` or a later one, always followed by another argument."""
    return f"multiIf({case}, " in installed or f", {case}, " in installed


MATERIALIZE_OFF = " SETTINGS materialize_ttl_after_modify = 0"


def alter_statement(alter_sql: str) -> str:
    """The statement actually sent for a planned ALTER.

    The planned SQL is kept bare so `current_ttl_matches` can compare it
    with the table's own clause; the executed statement adds
    `materialize_ttl_after_modify = 0`. A MODIFY TTL is then a metadata
    change, not a rewrite of every part per namespace registration: rows
    already past the new TTL leave at a TTL merge once their part records the
    new expiry, after its next merge or a `MATERIALIZE TTL`, which only
    recalculates (`materialize_ttl_recalculate_only = 1`)."""
    return alter_sql + MATERIALIZE_OFF


# ClickHouse's answer to REMOVE TTL on a table that has none (code 36).
_NO_TTL_TO_REMOVE = "doesn't have any table TTL expression"


# ClickHouse refuses a metadata ALTER it cannot assign yet: the table is altered at the
# next pass.
_CANNOT_ASSIGN_ALTER = 517


async def apply(
    settings_obj: Any,
    ch: Any | None = None,
    *,
    namespace_overrides: list[dict[str, Any]] | None = None,
    leader: bool,
) -> int:
    """Apply every retention/tiering override against CH, returning the
    count of ALTERs issued. namespace_overrides defaults to a fetch from
    loom.namespaces. Per-ALTER failures are logged + swallowed so one bad
    override can't crash boot.

    Only the process holding the supervisor lease alters
    tables (`leader`), and a table whose TTL already equals the composed clause is skipped —
    a MODIFY TTL rewrites the table on ClickHouse Cloud, so an unchanged
    override must cost nothing. A table with no composed clause that still
    carries a TTL gets REMOVE TTL, so a cleared window stops deleting rows."""
    if not leader:
        log.info(
            "retention/tiering: not the supervisor leader in pid %s; ALTERs skipped",
            os.getpid(),
        )
        return 0
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()

    plan = await _plan(settings_obj, ch, namespace_overrides)
    planned = plan.alters
    try:
        await retention_state.note_defaults(
            ch,
            {
                t.table: planned[t.table][1]["retention_global"] if t.table in planned else 0
                for t in TARGETS
            },
        )
    except Exception:  # a failed record must not stop the TTL ALTERs
        log.exception("retention/tiering: the table defaults could not be recorded")

    issued = 0
    unsent: dict[tuple[tuple[str, str], ...], float] = {}
    for target in TARGETS:
        unsent[(("table", target.table),)] = 0.0
        if target.table in planned:
            alter_sql, params = planned[target.table]
            if await current_ttl_matches(ch, target.table, alter_sql):
                log.info("retention/tiering: %s TTL unchanged; no ALTER", target.table)
                continue
            statement = alter_statement(alter_sql)
            change = (
                f"global_retention={params['retention_global']}, "
                f"global_warm={params['tiering_global']}, "
                f"per-namespace overrides={params['overrides']}"
            )
        else:
            # A failed read defers the removal to the next pass: REMOVE TTL on
            # a table without one is an error.
            try:
                if not await current_ttl(ch, target.table):
                    continue
            except Exception as e:  # noqa: BLE001 — an unreadable table is retried next pass
                log.warning(
                    "retention/tiering: TTL lookup failed for %s (%s); not removed",
                    target.table,
                    e,
                )
                continue
            statement = f"ALTER TABLE {target.table} REMOVE TTL"
            change = "no window set; removing its TTL"
        # Sent whatever mutations are pending: a metadata-only MODIFY TTL or REMOVE TTL
        # creates none, and waiting behind recalculations or erasure would keep deleting
        # at a window a namespace has just lengthened.
        log.info("retention/tiering: %s -> %s", target.table, change)
        try:
            await ch.execute(statement)
            issued += 1
        except Exception as e:  # one table's ALTER never stops the others or boot
            if target.table not in planned and _NO_TTL_TO_REMOVE in str(e):
                # an overlapping pass removed it first
                log.info("retention/tiering: %s TTL already removed", target.table)
                continue
            unsent[(("table", target.table),)] = 1.0
            if error_code(e) == _CANNOT_ASSIGN_ALTER:
                log.info("retention/tiering: %s ALTER not assigned yet; next pass", target.table)
                continue
            log.exception(
                "retention/tiering: ALTER failed for %s; continuing",
                target.table,
            )
    retention_state.publish("retention_reconcile", "ttl_unapplied", unsent)
    await _publish_holds(ch, plan)
    return issued


async def _publish_holds(ch: Any, plan: Plan) -> None:
    """The hold gauges: entries per backfilled table and kind, and how many of them the
    installed clause of a table that reads its stamps lacks (an ALTER refused, failed or
    not assigned yet)."""
    entries: dict[tuple[tuple[str, str], ...], float] = {}
    unapplied: dict[tuple[tuple[str, str], ...], float] = {}
    last = retention_state.readings("hold_unapplied_namespaces")
    for table, hold in plan.holds.items():
        entries[(("table", table), ("kind", "pair"))] = len(hold.pairs)
        entries[(("table", table), ("kind", "org"))] = len(hold.orgs)
        if table not in plan.stamps:
            continue  # its clause names each namespace: a lengthening applies at once
        key = (("table", table),)
        try:
            installed = await current_ttl(ch, table)
        except Exception:  # noqa: BLE001 — the gauge keeps its last reading
            log.warning("retention/tiering: TTL lookup failed for %s", table)
            if key in last:
                unapplied[key] = last[key]
            continue
        numbers = set(re.findall(r"\d+", installed))
        hashes = [p.hash for p in hold.pairs] + [o.hash for o in hold.orgs]
        unapplied[key] = sum(str(h) not in numbers for h in hashes)
    retention_state.publish("retention_reconcile", "hold_entries", entries)
    retention_state.publish("retention_reconcile", "hold_unapplied_namespaces", unapplied)


__all__ = [
    "MATERIALIZE_OFF",
    "TARGETS",
    "RetentionTarget",
    "alter_statement",
    "apply",
    "backfilled_stamps",
    "carries",
    "compute_alters",
    "current_ttl",
    "current_ttl_matches",
    "fetch_namespace_overrides",
    "fetch_org_defaults",
    "installed_ttl",
    "lengthens_retention",
    "lowers_retention",
    "namespace_retention_applies",
    "org_lengthens_retention",
    "org_lowers_retention",
    "planned_alters",
    "reading_stamps",
    "retention_case",
    "stamp_targets",
    "warm_volume_tables",
]
