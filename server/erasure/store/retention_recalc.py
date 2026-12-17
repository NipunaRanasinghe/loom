"""Statements of the retention recalculation worker: the ledger, the namespaces whose
lowering a table has not recalculated, and the TTL recalculation of a partition.

`loom.retention_restamps` holds one row per (org, namespace, table), `namespace` '' for an
org default: the lowering the table's last finished recalculation covered
(`recalc_lowered_at`), and the one in flight (`recalc_issued_lowered_at`, started at
`recalc_issued_at`); the change its last finished restamp applied (`done_changed_at`), and
the one in flight (`issued_*`). Each row is an `Entry`, written whole by `record`. Only the
supervisor-lease holder writes it.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from server.core import pg_registry
from server.core.ch_names import split_table
from server.core.ch_params import chunks
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client
from server.core.retention_stamps import read_time
from server.erasure.domain.retention_restamp import Entry
from server.erasure.store.mutations import MutationFailed, kill_mutation, latest_mutation

LEDGER = "loom.retention_restamps"


# The registry columns `due` reads, an org owing a mirror delivery's from Postgres.
_LOWERED = ("org", "namespace", "retention_changed_at", "retention_days", "retention_lowered_at")


async def due(tables: list[str], *, ch: _CHClient | None = None) -> dict[str, list[Entry]]:
    """Per table of `tables`, the namespaces and org defaults whose last lowering it has
    not recalculated yet. The directory is read once for all of them, and one whose
    recalculation finished is not read."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"tables": tables}
    with pg_registry.patching(_LOWERED, "retention_lowered_at > 'epoch'") as registry:
        source = await registry.source(params)
        rows = await ch.query_all(
            """
            SELECT n.table_name AS table_name, n.org AS org, n.namespace AS namespace,
                   n.changed_at AS changed_at, n.days AS days, n.lowered_at AS lowered_at,
                   r.recalc_lowered_at AS recalc_lowered_at,
                   r.recalc_issued_lowered_at AS recalc_issued_lowered_at,
                   r.recalc_issued_at AS recalc_issued_at,
                   r.done_changed_at AS done_changed_at,
                   r.issued_changed_at AS issued_changed_at, r.issued_tag AS issued_tag,
                   r.issued_at AS issued_at
            FROM (
                SELECT org, namespace, retention_changed_at AS changed_at,
                       retention_days AS days, retention_lowered_at AS lowered_at,
                       arrayJoin({tables:Array(String)}) AS table_name
                FROM {namespaces}
                WHERE retention_lowered_at > 0
                UNION ALL
                SELECT org, '' AS namespace, retention_changed_at AS changed_at,
                       retention_days AS days, retention_lowered_at AS lowered_at,
                       arrayJoin({tables:Array(String)}) AS table_name
                FROM loom.org_retention FINAL
                WHERE retention_lowered_at > 0
            ) AS n
            LEFT JOIN (
                SELECT org, namespace, table_name, recalc_lowered_at, recalc_issued_lowered_at,
                       recalc_issued_at, done_changed_at, issued_changed_at, issued_tag,
                       issued_at
                FROM loom.retention_restamps FINAL
                WHERE table_name IN {tables:Array(String)}
            ) AS r
                ON r.org = n.org AND r.namespace = n.namespace AND r.table_name = n.table_name
            WHERE n.lowered_at > r.recalc_lowered_at
            ORDER BY table_name, org, namespace
            SETTINGS select_sequential_consistency = 1, join_use_nulls = 0
            """.replace("{namespaces}", source),
            params=params,
        )
    out: dict[str, list[Entry]] = {}
    for r in rows:
        out.setdefault(str(r["table_name"]), []).append(
            Entry(
                org=str(r["org"]),
                namespace=str(r["namespace"]),
                changed_at=read_time(r["changed_at"]),
                days=int(r["days"] or 0),
                lowered_at=read_time(r["lowered_at"]),
                recalc_lowered_at=read_time(r["recalc_lowered_at"]),
                recalc_issued_lowered_at=read_time(r["recalc_issued_lowered_at"]),
                recalc_issued_at=read_time(r["recalc_issued_at"]),
                done_changed_at=read_time(r["done_changed_at"]),
                issued_changed_at=read_time(r["issued_changed_at"]),
                issued_tag=str(r["issued_tag"] or ""),
                issued_at=read_time(r["issued_at"]),
            )
        )
    return out


# The ledger columns an Entry carries, beside its key.
_LEDGER_COLUMNS = (
    "done_changed_at",
    "issued_changed_at",
    "issued_tag",
    "issued_at",
    "recalc_lowered_at",
    "recalc_issued_lowered_at",
    "recalc_issued_at",
)


async def record(table: str, rows: list[Entry], *, ch: _CHClient | None = None) -> None:
    """Write the ledger rows of `rows` for `table` as they now stand, every column: the
    ledger is a ReplacingMergeTree, so a column left out reads 0. The retention workers
    take turns (`retention_recalc.ledger_turn`), so no other write lands between the
    read of a row and this one."""
    if not rows:
        return
    ch = ch or _default_client()
    now = naive_utc_now()
    await ch.insert(
        LEDGER,
        [
            {
                "org": e.org,
                "namespace": e.namespace,
                "table_name": table,
                **{c: getattr(e, c) for c in _LEDGER_COLUMNS},
                "updated_at": now,
            }
            for e in rows
        ],
        settings={"async_insert": 0},
    )


async def partitions(table: str, rows: list[Entry], *, ch: _CHClient | None = None) -> list[str]:
    """The partitions of `table` that hold rows of `rows`' namespaces, and of every
    namespace of an org default among them."""
    ch = ch or _default_client()
    found: set[str] = set()
    for chunk in chunks([(e.org, e.namespace) for e in rows if e.namespace]):
        got = await ch.query_all(
            f"SELECT DISTINCT _partition_id AS p FROM {table}"
            " WHERE (org, namespace) IN {pairs:Array(Tuple(String, String))}",
            params={"pairs": chunk},
        )
        found.update(str(r["p"]) for r in got)
    for org_chunk in chunks([e.org for e in rows if not e.namespace]):
        got = await ch.query_all(
            f"SELECT DISTINCT _partition_id AS p FROM {table} WHERE org IN {{orgs:Array(String)}}",
            params={"orgs": org_chunk},
        )
        found.update(str(r["p"]) for r in got)
    return sorted(found)


async def all_partitions(table: str, *, ch: _CHClient | None = None) -> list[str]:
    """Every partition of `table` with an active part."""
    ch = ch or _default_client()
    db, name = split_table(table)
    got = await ch.query_all(
        "SELECT DISTINCT partition_id AS p FROM system.parts WHERE database = {db:String}"
        " AND table = {t:String} AND active AND NOT startsWith(name, 'patch-') ORDER BY p",
        params={"db": db, "t": name},
    )
    return [str(r["p"]) for r in got]


async def server_now(*, ch: _CHClient | None = None) -> datetime:
    ch = ch or _default_client()
    row = await ch.query_one("SELECT now() AS now")
    return read_time((row or {}).get("now"))


def _materialize_tag(partition: str) -> str:
    return f"MATERIALIZE TTL IN PARTITION ID '{partition}'"


async def check_or_submit_recalculation(
    table: str, partition: str, *, since: datetime, ch: _CHClient | None = None
) -> bool:
    """Whether a recalculation of `partition` created at or after `since` has finished.
    When none was created since, this submits one and answers False: the next pass
    looks again. A failing one is killed and raises MutationFailed.
    `materialize_ttl_recalculate_only` makes it rewrite each part's recorded expiry
    under the clause the table has now and leave the rows to the next TTL merge."""
    ch = ch or _default_client()
    row = await latest_mutation(table, _materialize_tag(partition), since=since, ch=ch)
    if row is None:
        await ch.execute(
            f"ALTER TABLE {table} MATERIALIZE TTL IN PARTITION ID {{p:String}}"
            " SETTINGS mutations_sync = 0",
            params={"p": partition},
        )
        return False
    if int(row.get("is_done") or 0):
        return True
    reason = str(row.get("latest_fail_reason") or "")
    if reason:
        # A failing mutation holds back every later one on the table, erasure's included;
        # a recalculation is safe to drop, and the next pass submits it again.
        await kill_mutation(table, str(row.get("mutation_id") or ""), ch=ch)
        raise MutationFailed(f"mutation {row.get('mutation_id')} on {table} failed: {reason}")
    return False
