"""Whether a retention change fits the table TTLs, and when it reaches the rows written
before it.

Under the Postgres authority, a lengthening on a backfilled table takes an entry in that
table's hold list until its restamp: at most `HOLD_PAIRS_CAP` namespace entries, of them at
most `retention_hold_pairs_per_org` of one org, and at most `HOLD_ORGS_CAP` org entries, so
the clause stays under the statement bound whatever the names. A lengthening that finds a
list full answers 503 with a Retry-After of the time to that table's next hold restamp.
An org that lengthens more namespaces at once sets its org default instead.

On a ClickHouse-only deployment each namespace with its own value is a branch of every
table's TTL, so a value that would render one past the server's `max_query_size` is
refused (409): that ALTER would fail, and the table would keep its last TTL for every
namespace.

Both checks run under `grant_claims.retention_clauses_change` with the write they admit.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from server.core import pg_mirrors
from server.core.datetimes import naive_utc_now
from server.core.errors import OverloadedError, PreconditionFailedError
from server.core.table_settings import table_setting
from server.settings import settings
from server.storage import retention_overrides, retention_state
from server.storage.retention_state import HOLD_ORGS_CAP, HOLD_PAIRS_CAP, RETENTION


async def held_tables(ch: Any) -> list[str]:
    """The backfilled tables under namespace retention: their clause holds lengthenings,
    or will once their hold list fits it."""
    stamped = await retention_overrides.backfilled_stamps(settings, ch, fresh=True)
    return sorted(t for t, stamps in stamped.items() if RETENTION in stamps)


async def admit(ch: Any, org: str, namespace: str | None) -> None:
    """Refuse a lengthening of `namespace`'s own retention (None: of `org`'s default)
    that a full hold list cannot take, with a Retry-After of the time to the next hold
    restamp of the table that takes longest. A namespace or org already held keeps its
    entry."""
    tables = await held_tables(ch)
    if not tables:
        return  # every clause still names each namespace: a change applies at once
    holds = await retention_state.holds(ch, tables)
    full = []
    for table in tables:
        hold = holds[table]
        if namespace is None:
            if org not in {o.org for o in hold.orgs} and len(hold.orgs) >= HOLD_ORGS_CAP:
                full.append(table)
            continue
        if (org, namespace) in {(p.org, p.namespace) for p in hold.pairs}:
            continue
        of_org = sum(p.org == org for p in hold.pairs)
        if len(hold.pairs) >= HOLD_PAIRS_CAP or of_org >= settings.retention_hold_pairs_per_org:
            full.append(table)
    if not full:
        return
    waits = await _next_hold_restamps(ch, full)
    raise OverloadedError(
        "the retention hold list is full until the next hold restamp; retry then, or set "
        "the org's default retention to lengthen many namespaces at once",
        retry_after_s=max(waits.values()),
    )


async def _next_hold_restamps(ch: Any, tables: list[str]) -> dict[str, int]:
    """Seconds until each table's next hold restamp may start: on the lightweight path
    an hour after the last one (a full list starts it early), else its rewrite run."""
    states = await retention_state.table_states(ch)
    lightweight = await retention_state.lightweight_tables(ch)
    now = naive_utc_now()
    out = {}
    for table in tables:
        state = states.get(table, retention_state.TableState(table))
        if retention_state.rewrite_path(table, lightweight):
            due = state.daily_at + timedelta(seconds=settings.retention_restamp_rewrite_interval_s)
        else:
            due = state.hold_at + timedelta(seconds=retention_state.EARLY_HOLD_S)
        # The run starts at the first pass at or after `due`; a past one, at the next.
        wait = max(0.0, (due - now).total_seconds()) + settings.retention_reconcile_interval_seconds
        out[table] = math.ceil(wait)
    return out


async def admit_named(
    ch: Any, org: str, namespace: str, retention_days: int, warm_days: int
) -> None:
    """Refuse a namespace's own values when the TTL that names each namespace would
    then render past the server's `max_query_size` on some table: the ALTER would fail,
    and that table's retention would stop following any change."""
    value = {
        "org": org,
        "namespace": namespace,
        "retention_days": retention_days,
        "warm_days": warm_days,
    }
    if past := await named_overflow(ch, [value]):
        raise PreconditionFailedError(
            f"{past.namespaces} namespaces with their own retention_days or warm_days "
            f"would render the TTL of {past.table} past the server's max_query_size "
            f"({past.limit} bytes) on this ClickHouse-only deployment; clear the value of a "
            "namespace that no longer needs one, or raise max_query_size"
        )


class Overflow(NamedTuple):
    table: str  # the first table whose TTL would pass the limit
    namespaces: int  # namespaces with their own values, the given ones included
    limit: int  # the server's max_query_size


async def named_overflow(ch: Any, values: list[dict[str, Any]]) -> Overflow | None:
    """The first table whose TTL that names each namespace would render past the
    server's `max_query_size` once each of `values` (org, namespace, retention_days,
    warm_days) replaces that namespace's own values; None when every table fits."""
    given = {(v["org"], v["namespace"]) for v in values}
    overrides = [
        o
        for o in await retention_overrides.fetch_namespace_overrides(ch)
        if (o["org"], o["namespace"]) not in given
    ]
    overrides += values
    limit = await _max_query_size(ch)
    for target, sql, _ in retention_overrides.compute_alters(
        settings, namespace_overrides=overrides
    ):
        if len(retention_overrides.alter_statement(sql).encode()) > limit:
            return Overflow(target.table, len(overrides), limit)
    return None


async def _max_query_size(ch: Any) -> int:
    row = await ch.query_one("SELECT value FROM system.settings WHERE name = 'max_query_size'")
    return int((row or {}).get("value") or 262_144)  # ClickHouse's default


async def applies_by(ch: Any, org: str, *, lowers: bool, lengthens: bool) -> datetime | None:
    """When a retention change of `org` (a namespace's own value or the org's default)
    reaches the rows written before it on its slowest table, as an estimate; None for no
    change. A lengthening holds the rows at the next reconcile pass. A lowering reaches
    them after the eligibility delay, the table's next restamp run plus one run per
    share of the org's backlog, and the TTL merge its recalculation schedules, within
    that table's own `merge_with_ttl_timeout`."""
    if not (lowers or lengthens):
        return None
    now = naive_utc_now()
    interval = timedelta(seconds=settings.retention_reconcile_interval_seconds)
    if not lowers:
        return (now + interval).replace(tzinfo=UTC)
    merges = await _merge_with_ttl_timeouts(ch)
    tables = await held_tables(ch)
    # A table whose clause names each namespace takes it at the next reconcile pass, and
    # its recalculation follows.
    latest = max(
        (now + 2 * interval + merge for table, merge in merges.items() if table not in tables),
        default=now,
    )
    if not tables:
        return latest.replace(tzinfo=UTC)
    states = await retention_state.table_states(ch)
    lightweight = await retention_state.lightweight_tables(ch)
    backlog = await _org_backlog(ch, org, tables)
    delay = timedelta(seconds=retention_state.eligibility_delay_s())
    for table in tables:
        state = states.get(table, retention_state.TableState(table))
        rewrite = retention_state.rewrite_path(table, lightweight)
        every = timedelta(
            seconds=settings.retention_restamp_rewrite_interval_s
            if rewrite
            else settings.retention_restamp_interval_s
        )
        first = max(now + delay, state.daily_at + every)
        share = settings.retention_restamp_pairs_per_org
        extra_runs = max(0, math.ceil(backlog.get(table, 1) / share) - 1)
        latest = max(latest, first + extra_runs * every + interval + merges[table])
    return latest.replace(tzinfo=UTC)


async def _merge_with_ttl_timeouts(ch: Any) -> dict[str, timedelta]:
    """Per table a namespace's retention reaches, the least time between two of its
    TTL merges: its own `merge_with_ttl_timeout` (a day on the event ledgers), else the
    server's."""
    tables = [
        t.table
        for t in retention_overrides.TARGETS
        if retention_overrides.namespace_retention_applies(t.table)
    ]
    return {
        t: timedelta(seconds=await table_setting(ch, t, "merge_with_ttl_timeout")) for t in tables
    }


async def _org_backlog(ch: Any, org: str, tables: list[str]) -> dict[str, int]:
    """Per table, the org's changes that the table has not restamped yet."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await ch.query_all(
            """
            SELECT n.table_name AS table_name, count() AS n
            FROM (
                SELECT namespace, retention_changed_at AS changed_at,
                       arrayJoin({tables:Array(String)}) AS table_name
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND retention_changed_at > 0
            ) AS n
            LEFT JOIN (
                SELECT namespace, table_name, done_changed_at
                FROM loom.retention_restamps FINAL
                WHERE org = {org:String}
            ) AS r ON r.namespace = n.namespace AND r.table_name = n.table_name
            WHERE n.changed_at > r.done_changed_at
            GROUP BY table_name
            SETTINGS join_use_nulls = 0
            """,
            params={"org": org, "tables": tables},
        )
    return {str(r["table_name"]): int(r["n"]) for r in rows}
