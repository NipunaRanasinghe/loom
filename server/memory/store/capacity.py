"""Bounded, opt-in capacity observations; no diagnostic creates a counter or row."""

from __future__ import annotations

import math
from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.identity.domain.read_scope import ReadFilters, pg_scope_and, scope_and
from server.memory.domain.temporal_sql import SERVED_STATUSES
from server.memory.store import pg_memory
from server.memory.store.reads import _SERVED_ROWS
from server.settings import settings


class StatementDeadline(Exception):
    """A capacity statement stopped at its native deadline (the scan budget)."""


def native_deadline_s() -> float:
    """The statement deadline: no longer than the outer one, so no statement outlives the
    observation that admitted it (ClickHouse keeps running a read its client left)."""
    return min(settings.capacity_read_max_execution_s, settings.capacity_observation_timeout_s)


def _ch_bounds() -> str:
    """The operator's diagnostic ceilings, applied to every bounded read: time, bytes read
    and memory. No physical-row ceiling, which would refuse a count past the threshold
    before its `LIMIT` could report it as `at_least`."""
    return (
        f" SETTINGS max_execution_time = {native_deadline_s():g}, "
        f"max_bytes_to_read = {settings.capacity_read_max_bytes}, "
        f"max_memory_usage = {settings.capacity_read_max_bytes}, "
        "read_overflow_mode = 'throw', timeout_overflow_mode = 'throw', max_threads = 1"
    )


async def write_requests(
    single: list[str], bulk: list[str], *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """Successful requests (not versions or committed rows) to the `single` and `bulk`
    operations over the five whole minutes ending one minute before the minute of the
    rollup's ingest watermark, so the minute still being ingested is left out."""
    return await (ch or _default_client()).query_one(
        """
        WITH (
            SELECT maxOrNull(ingested_hwm) FROM loom_telemetry.sli_minute
            WHERE slo_class = '' AND minute >= toStartOfMinute(now() - INTERVAL 31 DAY)
        ) AS mark, toStartOfMinute(mark) - INTERVAL 1 MINUTE AS until
        SELECT mark AS ingested_hwm, now64(3) AS observed_at,
               until - INTERVAL 5 MINUTE AS window_start, until AS window_end,
               sumIf(requests - least(requests, server_errors + client_errors),
                     operation IN {single:Array(String)}) AS single_requests,
               sumIf(requests - least(requests, server_errors + client_errors),
                     operation IN {bulk:Array(String)}) AS bulk_requests
        FROM loom_telemetry.sli_minute
        WHERE slo_class != '' AND minute >= until - INTERVAL 5 MINUTE AND minute < until
          AND (operation IN {single:Array(String)} OR operation IN {bulk:Array(String)})
        """
        + _ch_bounds(),
        {"single": single, "bulk": bulk},
    )


async def _pg_live_heads(args: list[Any], where: str, statement_ms: int) -> dict[str, Any] | None:
    async with pg.dedicated(statement_timeout_ms=statement_ms) as conn, conn.transaction():
        await conn.execute("SET LOCAL transaction_read_only = on")
        await conn.execute(f"SET LOCAL work_mem = '{settings.capacity_pg_work_mem_mib}MB'")
        row = await conn.fetchrow(
            "SELECT count(*) AS n, statement_timestamp() AS observed_at FROM ("
            "SELECT 1 FROM loom.memory_current WHERE org = $1 AND namespace = $2"
            # The authority's own live-head rule; expiry waits for its sweep.
            + pg_memory._live_sql(include_tombstoned=False, include_expired=True)
            # A row an older build stored without `status` is served as active.
            + " AND coalesce(row->>'status', 'active') = ANY($4::text[])"
            + where
            + " LIMIT $3) AS heads",
            *args,
        )
        return dict(row) if row is not None else None


async def live_heads(
    org: str, namespace: str, *, scope: ReadFilters, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """Current served heads, with the same status/tombstone predicates as inventory."""
    if pg.enabled():
        args: list[Any] = [
            org,
            namespace,
            settings.capacity_scope_max_rows + 1,
            list(SERVED_STATUSES),
        ]
        where = pg_scope_and(scope, args)
        # A positive native deadline rounds up to at least PostgreSQL's 1 ms unit.
        statement_ms = math.ceil(native_deadline_s() * 1000)
        try:
            return await _pg_live_heads(args, where, statement_ms)
        except Exception as e:
            # SQLSTATE 57014, query_canceled: the statement deadline, the native budget.
            if getattr(e, "sqlstate", None) == "57014":
                raise StatementDeadline from e
            raise
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "cap": settings.capacity_scope_max_rows + 1,
    }
    return await (ch or _default_client()).query_one(
        "SELECT count() AS n, now64(3) AS observed_at FROM (SELECT 1 FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} AND "
        + _SERVED_ROWS
        + scope_and(scope, params)
        + " LIMIT {cap:UInt32})"
        + _ch_bounds(),
        params,
    )


async def vector_rows(
    org: str, namespace: str, *, scope: ReadFilters, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """Physical memory-vector rows, including versions/tombstones; not served heads."""
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "cap": settings.capacity_scope_max_rows + 1,
    }
    return await (ch or _default_client()).query_one(
        "SELECT count() AS n, now64(3) AS observed_at FROM ("
        "SELECT 1 FROM loom.memory_embeddings WHERE org = {org:String} AND namespace = {ns:String}"
        + scope_and(scope, params)
        + " LIMIT {cap:UInt32})"
        + _ch_bounds(),
        params,
    )
