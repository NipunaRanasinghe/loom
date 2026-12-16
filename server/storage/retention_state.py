"""What the retention TTL clauses and their admission read beside the settings.

A table's TTL reads the retention stamps on its rows (`server/core/retention_stamps.py`)
once its backfill has set every row's stamps from the directory: `loom.retention_backfills`
holds a finished row per (table, stamp). A namespace or org whose retention was
lengthened is held in that clause at its new value until the restamp of its rows on the
table has finished (`loom.retention_restamps.done_changed_at`). `loom.retention_tables`
holds, per table, the default its installed TTL carries, when its restamp runs started
and the patch fold in flight. Only the supervisor-lease holder writes the last two.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from server.core import pg_registry
from server.core.retention_stamps import EPOCH, FOREVER_DAYS, read_time
from server.core.ttl_cache import TtlCache
from server.settings import settings

log = logging.getLogger(__name__)

# The migration this release adds: the backfill, the restamps and the fixed clauses wait
# until no live process runs a schema below it.
RESTAMP_MIGRATION = 176

RETENTION = "retention"  # retention_days with org_retention_days
WARM = "warm"  # warm_days

# Entries one clause holds at most, which keeps its ALTER under STATEMENT_BYTES whatever
# the names. A table whose list is longer keeps the clause that names each namespace.
HOLD_PAIRS_CAP = 2000  # not a setting: the clause size measured on ClickHouse
HOLD_ORGS_CAP = 2000  # not a setting: the clause size measured on ClickHouse

# The earliest a hold run starts after the last one when the hold list fills.
EARLY_HOLD_S = 3_600  # not a setting: the floor of retention_hold_restamp_interval_s

# Tables a restamp rewrites (an ALTER UPDATE) even with lightweight updates on: a patch
# part there turns off the codes-first vector read.
REWRITE_TABLES = frozenset({"loom.memory_embeddings", "loom.chunks"})

# Two replicas' clocks can differ by this much: it widens the eligibility delay and the
# bounds a worker matches a mutation's create_time against.
CLOCK_MARGIN_S = 5  # not a setting: a bound on clock skew between replicas, not a policy

# A submitted mutation can take this long to show in system.mutations.
FIRST_SEEN_S = 15  # not a setting: how late ClickHouse lists a new mutation


def stamped_clauses() -> bool:
    """Whether this deployment's TTL clauses move to the retention stamps: the
    ClickHouse + Postgres mode, which serves many tenants. A ClickHouse-only deployment
    keeps the clauses that name each namespace, which apply a change at the next
    reconcile pass, and runs no backfill or restamp."""
    from server.core import pg

    return pg.enabled()


def eligibility_delay_s() -> int:
    """Seconds after a change before its restamp may start."""
    from server.core.retention_stamps import cache_cap_s

    return cache_cap_s() + int(settings.ch_timeout_write_s) + CLOCK_MARGIN_S


_BACKFILLED: TtlCache[str, frozenset[tuple[str, str]]] = TtlCache(
    lambda: settings.retention_reconcile_interval_seconds,
    name="storage.retention_backfills",
    maxsize=1,
)


async def backfilled(ch: Any, *, fresh: bool = False) -> frozenset[tuple[str, str]]:
    """The (table, stamp) pairs whose backfill finished, read at most once per
    `retention_reconcile_interval_seconds` in this process unless `fresh`. A walk counts
    only if it started after the last beat of every process of an older build
    (`walks_trusted_after`): no pair while one is live, and every table keeps the clause
    that names each namespace until the backfill has walked again (`retention_backfill`)."""
    found = None if fresh else _BACKFILLED.get("all")
    if found is not None:
        return found
    since = await walks_trusted_after(ch)
    if since is None:
        found = frozenset()
    else:
        rows = await ch.query_all(
            "SELECT table_name, stamp FROM loom.retention_backfills FINAL"
            " WHERE finished_at > 0 AND started_at > {since:DateTime64(3)}"
            " SETTINGS select_sequential_consistency = 1",
            params={"since": since},
        )
        found = frozenset((str(r["table_name"]), str(r["stamp"])) for r in rows)
    _BACKFILLED.put("all", found)
    return found


def reads_stamps(targets: frozenset[str], done: frozenset[tuple[str, str]], table: str) -> bool:
    """Whether `table`'s clause reads its stamps: it has some, and every one of them is
    backfilled. Until then it keeps its multiIf clause."""
    return bool(targets) and all((table, stamp) in done for stamp in targets)


async def older_build_live(ch: Any) -> bool:
    """Whether a live process of any deployment on this ClickHouse runs a schema below
    this release's: its writers stamp without the send deadline and its leader could
    put a multiIf clause back."""
    from server.core import instances

    _, live = await instances.read_below(ch, RESTAMP_MIGRATION)
    return live


async def walks_trusted_after(ch: Any) -> datetime | None:
    """The time a backfill walk must start after to trust the stamps: the last beat of
    any process of an older build, by this process's clock, plus the clock margin.
    None while one is live, or while that time is still ahead: a walk started then
    would not count. A process that stopped, crashed or held the lease all along still
    sends a walk that started before its last beat back to the start, however long
    ago it stopped: the leader keeps the newest row of each schema version
    (`instances._prune`)."""
    from server.core import instances
    from server.core.datetimes import naive_utc_now

    age_ms, live = await instances.read_below(ch, RESTAMP_MIGRATION)
    if live or age_ms < CLOCK_MARGIN_S * 1000:
        return None
    last_beat = naive_utc_now() - timedelta(milliseconds=age_ms)
    return last_beat + timedelta(seconds=CLOCK_MARGIN_S)


@dataclass(frozen=True)
class HoldPair:
    org: str
    namespace: str
    hash: int  # cityHash64(org, namespace)
    own_days: int
    org_days: int


@dataclass(frozen=True)
class HoldOrg:
    org: str
    hash: int  # cityHash64(org)
    org_days: int


@dataclass(frozen=True)
class Hold:
    """The lengthened namespaces and org defaults a table's clause holds."""

    pairs: tuple[HoldPair, ...] = ()
    orgs: tuple[HoldOrg, ...] = ()

    def fits(self) -> bool:
        """Whether the clause can hold every entry. Admission keeps a list that the
        clause reads under its caps; one that grew past them while the table kept the
        clause naming each namespace (its backfill running) is emptied by its restamp."""
        return len(self.pairs) <= HOLD_PAIRS_CAP and len(self.orgs) <= HOLD_ORGS_CAP


# The registry columns `holds` reads, an org owing a mirror delivery's from Postgres.
_LENGTHENED = ("org", "namespace", "retention_days", "retention_lengthened_at")


async def holds(ch: Any, tables: list[str]) -> dict[str, Hold]:
    """Per table of `tables`, the namespaces and orgs lengthened since the last restamp
    of their rows there finished."""
    if not tables:
        return {}
    params: dict[str, Any] = {"tables": tables}
    with pg_registry.patching(_LENGTHENED, "retention_lengthened_at > 'epoch'") as registry:
        source = await registry.source(params)
        pairs = await ch.query_all(
            """
            SELECT n.table_name AS table_name, n.org AS org, n.namespace AS namespace,
                   cityHash64(n.org, n.namespace) AS h, n.retention_days AS own_days,
                   o.retention_days AS org_days
            FROM (
                SELECT org, namespace, retention_days, retention_lengthened_at,
                       arrayJoin({tables:Array(String)}) AS table_name
                FROM {namespaces}
                WHERE retention_lengthened_at > 0
            ) AS n
            LEFT JOIN (
                SELECT org, namespace, table_name, done_changed_at
                FROM loom.retention_restamps FINAL
                WHERE table_name IN {tables:Array(String)} AND namespace != ''
            ) AS r ON r.org = n.org AND r.namespace = n.namespace AND r.table_name = n.table_name
            LEFT JOIN (
                SELECT org, retention_days FROM loom.org_retention FINAL
            ) AS o ON o.org = n.org
            WHERE n.retention_lengthened_at > r.done_changed_at
            ORDER BY table_name, org, namespace
            SETTINGS select_sequential_consistency = 1, join_use_nulls = 0
            """.replace("{namespaces}", source),
            params=params,
        )
    orgs = await ch.query_all(
        """
        SELECT o.table_name AS table_name, o.org AS org, cityHash64(o.org) AS h,
               o.retention_days AS org_days
        FROM (
            SELECT org, retention_days, retention_lengthened_at,
                   arrayJoin({tables:Array(String)}) AS table_name
            FROM loom.org_retention FINAL
            WHERE retention_lengthened_at > 0
        ) AS o
        LEFT JOIN (
            SELECT org, table_name, done_changed_at
            FROM loom.retention_restamps FINAL
            WHERE table_name IN {tables:Array(String)} AND namespace = ''
        ) AS r ON r.org = o.org AND r.table_name = o.table_name
        WHERE o.retention_lengthened_at > r.done_changed_at
        ORDER BY table_name, org
        SETTINGS select_sequential_consistency = 1, join_use_nulls = 0
        """,
        params={"tables": tables},
    )
    out: dict[str, Hold] = {t: Hold() for t in tables}
    for r in pairs:
        t = str(r["table_name"])
        entry = HoldPair(
            str(r["org"]),
            str(r["namespace"]),
            int(r["h"]),
            int(r["own_days"] or 0),
            int(r["org_days"] or 0),
        )
        out[t] = replace(out[t], pairs=(*out[t].pairs, entry))
    for r in orgs:
        t = str(r["table_name"])
        org_entry = HoldOrg(str(r["org"]), int(r["h"]), int(r["org_days"] or 0))
        out[t] = replace(out[t], orgs=(*out[t].orgs, org_entry))
    return out


@dataclass(frozen=True)
class TableState:
    """A table's row of `loom.retention_tables`."""

    table: str
    default_days: int = 0  # 0: not recorded yet; FOREVER_DAYS: no default
    default_lowered_at: datetime = EPOCH
    recalc_lowered_at: datetime = EPOCH
    recalc_issued_lowered_at: datetime = EPOCH
    recalc_issued_at: datetime = EPOCH
    daily_at: datetime = EPOCH
    hold_at: datetime = EPOCH
    fold_at: datetime = EPOCH

    @property
    def default_due(self) -> bool:
        return self.default_lowered_at > self.recalc_lowered_at

    @property
    def default_in_flight(self) -> bool:
        return self.recalc_issued_lowered_at > self.recalc_lowered_at


_STATE_COLUMNS = (
    "default_days",
    "default_lowered_at",
    "recalc_lowered_at",
    "recalc_issued_lowered_at",
    "recalc_issued_at",
    "daily_at",
    "hold_at",
    "fold_at",
)


async def table_states(ch: Any) -> dict[str, TableState]:
    rows = await ch.query_all(
        f"SELECT table_name, {', '.join(_STATE_COLUMNS)} FROM loom.retention_tables FINAL"
        " SETTINGS select_sequential_consistency = 1"
    )
    out = {}
    for r in rows:
        table = str(r["table_name"])
        out[table] = TableState(
            table,
            int(r["default_days"] or 0),
            *(read_time(r[c]) for c in _STATE_COLUMNS[1:]),
        )
    return out


async def write_table_state(ch: Any, state: TableState) -> None:
    from server.core.datetimes import naive_utc_now

    row: dict[str, Any] = {"table_name": state.table}
    row.update({c: getattr(state, c) for c in _STATE_COLUMNS})
    row["updated_at"] = naive_utc_now()
    await ch.insert("loom.retention_tables", [row], settings={"async_insert": 0})


async def note_defaults(ch: Any, defaults: dict[str, int]) -> None:
    """Record the default each table's installed TTL is about to carry (days, 0 for
    none). A lower one than recorded starts a recalculation of every partition of the
    table (`retention_recalc`): rows that follow it would keep the later expiry their
    parts recorded."""
    from server.core.datetimes import naive_utc_now

    states = await table_states(ch)
    now = naive_utc_now()
    for table, days in defaults.items():
        days = days or FOREVER_DAYS
        state = states.get(table, TableState(table))
        if state.default_days == days:
            continue
        lowered = bool(state.default_days) and days < state.default_days
        await write_table_state(
            ch,
            replace(
                state,
                default_days=days,
                default_lowered_at=now if lowered else state.default_lowered_at,
            ),
        )


async def lightweight_tables(ch: Any) -> frozenset[str]:
    """The tables a lightweight UPDATE can patch: none where the server runs none
    (`enable_lightweight_update`), else those that carry the block-number columns a
    patch part names its rows by. A table created without them keeps that layout on a
    ClickHouse that sets them only at creation (`server/core/schema/block_columns.py`)."""
    from server.core.ch_names import SCHEMA, database
    from server.core.schema.block_columns import CARRIERS_SQL

    row = await ch.query_one(
        "SELECT value FROM system.settings WHERE name = 'enable_lightweight_update'"
    )
    if str((row or {}).get("value")) not in ("1", "true"):
        return frozenset()
    rows = await ch.query_all(CARRIERS_SQL, params={"db": database()})
    return frozenset(f"{SCHEMA}.{r['name']}" for r in rows)


def rewrite_path(table: str, lightweight: frozenset[str]) -> bool:
    """Whether a restamp of `table` rewrites its parts instead of writing a patch;
    `lightweight` is what `lightweight_tables` answered."""
    return table not in lightweight or table in REWRITE_TABLES


# Readings of the retention workers, for the state gauges: {name: {table: value}},
# with when the worker last published them (monotonic). A process that stops running
# the workers, or loses the lease, stops reporting after three passes.
_readings: dict[str, dict[tuple[tuple[str, str], ...], float]] = {}
_published_at: dict[str, float] = {}


def publish(worker: str, name: str, values: dict[tuple[tuple[str, str], ...], float]) -> None:
    """Replace one gauge's readings; each key is its attribute pairs."""
    _readings[f"{worker}:{name}"] = dict(values)
    _published_at[worker] = time.monotonic()


def readings(name: str) -> dict[tuple[tuple[str, str], ...], float]:
    """The current readings of gauge `name`, from every worker that publishes it."""
    stale = 3 * max(1, settings.retention_reconcile_interval_seconds)
    out: dict[tuple[tuple[str, str], ...], float] = {}
    for key, values in _readings.items():
        worker, _, gauge = key.partition(":")
        if gauge == name and time.monotonic() - _published_at.get(worker, 0.0) < stale:
            out.update(values)
    return out


__all__ = [
    "CLOCK_MARGIN_S",
    "EARLY_HOLD_S",
    "FIRST_SEEN_S",
    "HOLD_ORGS_CAP",
    "HOLD_PAIRS_CAP",
    "RESTAMP_MIGRATION",
    "RETENTION",
    "WARM",
    "Hold",
    "HoldOrg",
    "HoldPair",
    "TableState",
    "backfilled",
    "eligibility_delay_s",
    "holds",
    "lightweight_tables",
    "note_defaults",
    "older_build_live",
    "publish",
    "readings",
    "reads_stamps",
    "rewrite_path",
    "stamped_clauses",
    "table_states",
    "walks_trusted_after",
    "write_table_state",
]
