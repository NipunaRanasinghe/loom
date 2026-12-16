"""Statements of the retention backfill worker: its markers, the directory ranges it walks
and the statement that sets one range's stamps.

Before a table's TTL reads a stamp, every row's stamp is set from the directory: a row
written before stamping, by a build that copied another scope's stamp, or by the history
view from such a row, carries a wrong one. The walk takes the key space in
(org, namespace) ranges, each bounded by the namespaces with a value or a change in it,
and sets every row of a range whose stamp differs from its namespace's (0 for one
without), so a part with no wrong stamp matches nothing.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any

from server.core import pg, pg_registry
from server.core.ch_params import chunks_multi, rendered_width
from server.core.datetimes import naive_utc_now
from server.core.repo_base import _CHClient, _default_client
from server.core.retention_stamps import EPOCH, read_time
from server.erasure.domain.retention_restamp import Entry, key
from server.storage.retention_state import RETENTION

MARKERS = "loom.retention_backfills"

# Directory rows one range read takes; a statement's lists fill well before this.
_READ_ROWS = 20_000  # not a setting: a bound on one read, not on the walk


@dataclass(frozen=True)
class Marker:
    """Where one (table, stamp)'s walk stands: it resumes at `next_*`, and the range
    statement in flight (`issued_*`) runs from there to `issued_hi_*`, an empty org for
    the end of the key space."""

    table: str
    stamp: str
    started_at: datetime = EPOCH
    finished_at: datetime = EPOCH
    next_org: str = ""
    next_namespace: str = ""
    issued_tag: str = ""
    issued_at: datetime = EPOCH
    issued_hi_org: str = ""
    issued_hi_namespace: str = ""

    @property
    def finished(self) -> bool:
        return self.finished_at > EPOCH

    @property
    def lo(self) -> tuple[str, str]:
        return (self.next_org, self.next_namespace)

    @property
    def issued_hi(self) -> tuple[str, str] | None:
        return (self.issued_hi_org, self.issued_hi_namespace) if self.issued_hi_org else None


_MARKER_COLUMNS = (
    "started_at",
    "finished_at",
    "next_org",
    "next_namespace",
    "issued_tag",
    "issued_at",
    "issued_hi_org",
    "issued_hi_namespace",
)


async def markers(*, ch: _CHClient | None = None) -> dict[tuple[str, str], Marker]:
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"SELECT table_name, stamp, {', '.join(_MARKER_COLUMNS)}"
        " FROM loom.retention_backfills FINAL SETTINGS select_sequential_consistency = 1"
    )
    return {
        (str(r["table_name"]), str(r["stamp"])): Marker(
            str(r["table_name"]),
            str(r["stamp"]),
            started_at=read_time(r["started_at"]),
            finished_at=read_time(r["finished_at"]),
            next_org=str(r["next_org"] or ""),
            next_namespace=str(r["next_namespace"] or ""),
            issued_tag=str(r["issued_tag"] or ""),
            issued_at=read_time(r["issued_at"]),
            issued_hi_org=str(r["issued_hi_org"] or ""),
            issued_hi_namespace=str(r["issued_hi_namespace"] or ""),
        )
        for r in rows
    }


async def write_marker(marker: Marker, *, ch: _CHClient | None = None) -> None:
    """Write the marker whole: the table is a ReplacingMergeTree, so a column left out
    reads 0."""
    ch = ch or _default_client()
    row: dict[str, Any] = {"table_name": marker.table, "stamp": marker.stamp}
    row.update({c: getattr(marker, c) for c in _MARKER_COLUMNS})
    row["updated_at"] = naive_utc_now()
    await ch.insert(MARKERS, [row], settings={"async_insert": 0})


@dataclass(frozen=True)
class Item:
    """A namespace with a value or a change, or an org default (`namespace` '')."""

    org: str
    namespace: str
    days: int
    changed_at: datetime


@dataclass(frozen=True)
class Range:
    """One statement's part of the walk: [lo, hi), hi None for the end of the key space,
    and the values it writes."""

    lo: tuple[str, str]
    hi: tuple[str, str] | None
    pairs: tuple[Item, ...]
    orgs: tuple[Item, ...]


async def next_range(stamp: str, lo: tuple[str, str], *, ch: _CHClient | None = None) -> Range:
    """The range that starts at `lo`: the directory rows from there with a value or a
    change, as many as one statement's lists carry."""
    ch = ch or _default_client()
    items = await _pair_items(stamp, lo, None, ch)
    # A read that stopped short of the end: its last row starts the next range.
    bound = (items[-1].org, items[-1].namespace) if len(items) == _READ_ROWS else None
    if stamp == RETENTION:
        orgs = await _org_items(lo, None, ch)
        if len(orgs) == _READ_ROWS:
            last = (orgs[-1].org, "")
            bound = last if bound is None else min(bound, last)
        items += orgs
    if bound is not None:
        items = [i for i in items if (i.org, i.namespace) < bound]
    items.sort(key=lambda i: (i.org, i.namespace))
    chunk = next(iter(chunks_multi(items, widths=_widths)), [])
    hi = (items[len(chunk)].org, items[len(chunk)].namespace) if len(chunk) < len(items) else bound
    # The org of `lo` is read whole, so a range that starts inside an org also writes
    # that org's default.
    pairs = tuple(i for i in chunk if i.namespace)
    return Range(lo, hi, pairs, tuple(i for i in chunk if not i.namespace))


async def range_at(
    stamp: str, lo: tuple[str, str], hi: tuple[str, str] | None, *, ch: _CHClient | None = None
) -> Range:
    """The range [lo, hi) of a statement sent earlier, as the directory holds it now:
    an item changed before the statement was sent is in it unchanged."""
    ch = ch or _default_client()
    items = await _pair_items(stamp, lo, hi, ch)
    orgs = await _org_items(lo, hi, ch) if stamp == RETENTION else []
    return Range(lo, hi, tuple(items), tuple(orgs))


def _below(hi: tuple[str, str] | None, key: str) -> tuple[str, dict[str, Any]]:
    if hi is None:
        return "", {}
    return f" AND {key} < ({{hi_org:String}}, {{hi_ns:String}})", {"hi_org": hi[0], "hi_ns": hi[1]}


async def _pair_items(
    stamp: str, lo: tuple[str, str], hi: tuple[str, str] | None, ch: _CHClient
) -> list[Item]:
    """Namespaces with a value or a change from `lo` on, below `hi`."""
    column = "retention_days" if stamp == RETENTION else "warm_days"
    if pg.enabled():
        return await _head_pair_items(column, lo, hi)
    below, params = _below(hi, "(org, namespace)")
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, {column} AS days, retention_changed_at AS changed_at
        FROM loom.namespaces FINAL
        WHERE (org, namespace) >= ({{lo_org:String}}, {{lo_ns:String}}){below}
          AND ({column} != 0 OR retention_changed_at > 0)
        ORDER BY org, namespace
        LIMIT {{n:UInt32}}
        SETTINGS select_sequential_consistency = 1
        """,
        params={"lo_org": lo[0], "lo_ns": lo[1], "n": _READ_ROWS, **params},
    )
    return [
        Item(str(r["org"]), str(r["namespace"]), int(r["days"] or 0), read_time(r["changed_at"]))
        for r in rows
    ]


async def _head_pair_items(
    column: str, lo: tuple[str, str], hi: tuple[str, str] | None
) -> list[Item]:
    """`_pair_items` from the Postgres head, which a backfill must not read behind."""
    where = f"(org, namespace) >= ($1, $2) AND ({column} <> 0 OR retention_changed_at > 'epoch')"
    args: list[Any] = [lo[0], lo[1]]
    if hi is not None:
        where += " AND (org, namespace) < ($3, $4)"
        args += [hi[0], hi[1]]
    rows = await pg_registry.select(
        ("org", "namespace", column, "retention_changed_at"),
        where,
        *args,
        order=("org", "namespace"),
        limit=_READ_ROWS,
    )
    return [
        Item(str(r["org"]), str(r["namespace"]), r[column], read_time(r["retention_changed_at"]))
        for r in rows
    ]


async def _org_items(lo: tuple[str, str], hi: tuple[str, str] | None, ch: _CHClient) -> list[Item]:
    """Org defaults with a value or a change from `lo`'s org on, below `hi`."""
    below, params = _below(hi, "(org, '')")
    rows = await ch.query_all(
        f"""
        SELECT org, retention_days AS days, retention_changed_at AS changed_at
        FROM loom.org_retention FINAL
        WHERE org >= {{lo:String}}{below}
          AND (retention_days != 0 OR retention_changed_at > 0)
        ORDER BY org
        LIMIT {{n:UInt32}}
        SETTINGS select_sequential_consistency = 1
        """,
        params={"lo": lo[0], "n": _READ_ROWS, **params},
    )
    return [Item(str(r["org"]), "", int(r["days"] or 0), read_time(r["changed_at"])) for r in rows]


def _widths(item: Item) -> tuple[int, int, int, int]:
    if item.namespace:
        return (rendered_width(key(item.org, item.namespace)), rendered_width(item.days), 0, 0)
    return (0, 0, rendered_width(item.org), rendered_width(item.days))


def range_sql(stamp: str, r: Range) -> tuple[str, str, dict[str, Any]]:
    """The SET and WHERE of a range's statement and their values: every row of the range
    whose stamp is not its namespace's (and org's) current value."""
    row_key = "concat(org, '\\0', namespace)"
    own = f"transform({row_key}, {{keys:Array(String)}}, {{days:Array(UInt16)}}, toUInt16(0))"
    params: dict[str, Any] = {
        "lo_org": r.lo[0],
        "lo_ns": r.lo[1],
        "keys": [key(i.org, i.namespace) for i in r.pairs],
        "days": [i.days for i in r.pairs],
    }
    where = "(org, namespace) >= ({lo_org:String}, {lo_ns:String})"
    if r.hi is not None:
        where += " AND (org, namespace) < ({hi_org:String}, {hi_ns:String})"
        params.update(hi_org=r.hi[0], hi_ns=r.hi[1])
    if stamp != RETENTION:
        return f"warm_days = {own}", f"{where} AND warm_days != {own}", params
    org = "transform(org, {orgs:Array(String)}, {odays:Array(UInt16)}, toUInt16(0))"
    params.update(orgs=[i.org for i in r.orgs], odays=[i.days for i in r.orgs])
    return (
        f"retention_days = {own}, org_retention_days = {org}",
        f"{where} AND (retention_days != {own} OR org_retention_days != {org})",
        params,
    )


async def ledger_rows(
    table: str, keys: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], Entry]:
    """The ledger rows `table` holds for `keys`, as restamp entries."""
    from server.core.ch_params import chunks

    ch = ch or _default_client()
    out: dict[tuple[str, str], Entry] = {}
    for chunk in chunks(keys):
        rows = await ch.query_all(
            """
            SELECT org, namespace, done_changed_at, issued_changed_at, issued_tag, issued_at,
                   recalc_lowered_at, recalc_issued_lowered_at, recalc_issued_at
            FROM loom.retention_restamps FINAL
            WHERE table_name = {t:String}
              AND (org, namespace) IN {keys:Array(Tuple(String, String))}
            SETTINGS select_sequential_consistency = 1
            """,
            params={"t": table, "keys": chunk},
        )
        for r in rows:
            k = (str(r["org"]), str(r["namespace"]))
            out[k] = Entry(
                org=k[0],
                namespace=k[1],
                changed_at=EPOCH,
                days=0,
                done_changed_at=read_time(r["done_changed_at"]),
                issued_changed_at=read_time(r["issued_changed_at"]),
                issued_tag=str(r["issued_tag"] or ""),
                issued_at=read_time(r["issued_at"]),
                recalc_lowered_at=read_time(r["recalc_lowered_at"]),
                recalc_issued_lowered_at=read_time(r["recalc_issued_lowered_at"]),
                recalc_issued_at=read_time(r["recalc_issued_at"]),
            )
    return out


def covered(entry: Entry, changed_at: datetime) -> Entry:
    """`entry` with the change the backfill wrote recorded as restamped."""
    return replace(entry, done_changed_at=max(entry.done_changed_at, changed_at))
