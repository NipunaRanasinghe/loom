"""The corrections under the Postgres authority: loom.corrections in Postgres, one row per
correction, its head (schemas/pg_migrations/088_corrections.sql), beside the ClickHouse
table of the same name, which no build writes there once the first boot copied it
(`server/knowledge/app/corrections_boot.py`). Each read of
`server/knowledge/store/corrections.py` answers from here under the Postgres authority,
with the same arguments and the same rows.

A correction's first version is an insert that an open of the same attempt meets as a
primary-key conflict (`insert_new`); every later version replaces the head under the
version it was read at, so a writer that read an older head changes nothing
(`update_at_version`). Each write runs under the correction's claim, in a transaction that
holds the org's corrections lock shared (`pg.CORRECTIONS_LOCK_KEY`,
`record_writes.committed`); each transaction of the erasure step `pg_corrections.delete`
holds it alone.

The row codec keeps what ClickHouse answers: a read returns the ClickHouse columns, times
naive UTC and arrays as lists. The people's words (`WORDS`) are stored as json.dumps of
their text, so a NUL in them round-trips; `inputs`, `limits`, `stages`, `plan` and
`outcomes` are stored as the JSON text the writer gives, which `plan_sha256` is taken over.
Every other text a write binds is checked first: text Postgres cannot store is refused with
422 naming its column (`refuse_unstorable`), and a read that binds such text answers as for
no row, since no row holds it. `person_keys` is computed from the columns a user erasure
reads on every write (`corrections.row_person_keys`).

A namespace's corrections grow with its reports, so a page of the list walks one index in
the list's order, under its own predicate, at most `knowledge_corrections_scan_cap` rows,
and applies the caller's other filters to the rows it walked: what it reads is bounded
whatever the filters match, and a walk that stopped at the cap names where it stopped
(`CorrectionPage.resume`). A report's corrections are read through the GIN index on
`report_ids`. A statement that the waiting index serves writes its predicate as literals,
which a generic plan can prove.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, NamedTuple

from server.core import pg
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.errors import OverloadedError, ValidationError
from server.knowledge.domain.corrections import RESUMED_PLAN_STATES, row_person_keys
from server.settings import settings

TABLE = "loom.corrections"
KEY = ("org", "namespace", "correction_id")
# The ClickHouse table's columns, in its order (`corrections.COLUMNS`, which a unit test
# ties to this): what a write stores and a read answers.
COLUMNS: tuple[str, ...] = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "correction_id",
    "version",
    "attempt",
    "opened_by",
    "people",
    "report_ids",
    "run_id",
    "inputs",
    "limits",
    "max_idle_s",
    "state",
    "result",
    "reason",
    "stages",
    "cost_usd",
    "plan",
    "plan_sha256",
    "plan_state",
    "plan_items",
    "applied_items",
    "outcomes",
    "decided_by",
    "decision_reason",
    "actor",
    "source_class",
    "opened_at",
    "updated_at",
)
# The canceller's and the reviewer's words, stored as json.dumps of their text.
WORDS = frozenset({"reason", "decision_reason"})
_TIMES = ("opened_at", "updated_at")
_ARRAYS = ("people", "report_ids")
# The integer columns: UInt64, UInt32 and UInt8 in ClickHouse, bigint and smallint here.
_INTS = {
    "version": "bigint",
    "attempt": "bigint",
    "max_idle_s": "bigint",
    "plan_items": "smallint",
    "applied_items": "smallint",
}
_BIGINT_MAX = 2**63 - 1  # not a setting: the bigint column bounds it
# What a write stores: the columns, then the keys computed from them.
_STORED = (*COLUMNS, "person_keys")

_SELECT = ", ".join(COLUMNS)
_LATEST = f"SELECT {_SELECT} FROM {TABLE} WHERE org = $1 AND namespace = $2 AND correction_id = $3"
# The newest attempt of an id base: a range of the primary key.
_NEWEST_ATTEMPT = (
    f"SELECT {_SELECT} FROM {TABLE} WHERE org = $1 AND namespace = $2 "
    "AND correction_id >= $3 AND correction_id < $4 ORDER BY correction_id DESC LIMIT 1"
)
_INSERT_NEW = (
    f"INSERT INTO {TABLE} ({', '.join(_STORED)}) "
    f"VALUES ({', '.join(f'${i}' for i in range(1, len(_STORED) + 1))}) "
    f"ON CONFLICT ({', '.join(KEY)}) DO NOTHING RETURNING version"
)
_UPDATE_AT_VERSION = (
    f"UPDATE {TABLE} SET "
    + ", ".join(f"{c} = ${i + 1}" for i, c in enumerate(_STORED) if c not in KEY)
    + " WHERE "
    + " AND ".join(f"{c} = ${_STORED.index(c) + 1}" for c in KEY)
    + f" AND version = ${len(_STORED) + 1} RETURNING 1"
)
# The boot's copy of a page: one array a column, a text[] column's as one JSON array text a
# row, since unnest cannot take a ragged two-dimensional array.
_COPY_TYPES = {
    **dict.fromkeys(_STORED, "text"),
    **_INTS,
    "cost_usd": "double precision",
    **dict.fromkeys(_TIMES, "timestamptz"),
}
_JSON_ARRAYS = (*_ARRAYS, "person_keys")
_COPY = (
    f"INSERT INTO {TABLE} ({', '.join(_STORED)}, copied_at) SELECT "
    + ", ".join(
        f"ARRAY(SELECT jsonb_array_elements_text(r.{c}::jsonb))::text[]"
        if c in _JSON_ARRAYS
        else f"r.{c}"
        for c in _STORED
    )
    + ", now() FROM unnest("
    + ", ".join(f"${i + 1}::{_COPY_TYPES[c]}[]" for i, c in enumerate(_STORED))
    + f") AS r({', '.join(_STORED)}) ON CONFLICT ({', '.join(KEY)}) DO NOTHING"
)
_COPIED = (
    f"SELECT copied_at IS NOT NULL FROM {TABLE} "
    "WHERE org = $1 AND namespace = $2 AND correction_id = $3"
)


class CorrectionsBusy(OverloadedError):
    """A correction write waited past `pg_commit_lock_timeout_ms` for the org's corrections
    lock, which a page of an erasure holds, or for the correction's row, which another
    write holds."""


class CorrectionPage(NamedTuple):
    """The rows of a list page, and where its walk stopped when it read the scan cap's rows
    with more in its range (`resume`, the last row read's `(updated_at, correction_id)`):
    the page may then hold fewer rows than asked while more match past it. ClickHouse-only
    reads the namespace whole and answers `resume` None."""

    rows: list[dict[str, Any]]
    resume: tuple[datetime, str] | None = None


def refuse_unstorable(row: Mapping[str, Any]) -> None:
    """ValidationError (422), before any statement, naming the first column of `row` that
    holds text Postgres cannot store or a version past bigint. The words are stored as
    JSON, which holds any text."""
    pg.refuse_unstorable({c: row[c] for c in COLUMNS if c not in WORDS})
    if int(row["version"]) > _BIGINT_MAX:
        raise ValidationError(f"version is larger than Postgres stores ({_BIGINT_MAX})")


def copyable(row: Mapping[str, Any]) -> bool:
    """Whether the boot can copy `row`, a ClickHouse version: no text Postgres cannot
    store outside the words, and no version past bigint. Every other number of a
    ClickHouse row fits its column."""
    return not any(pg.unstorable(row[c]) for c in COLUMNS if c not in WORDS) and (
        int(row["version"]) <= _BIGINT_MAX
    )


def _millisecond(value: datetime) -> datetime:
    """`value` aware UTC, cut to the millisecond as ClickHouse's DateTime64(3) cuts it;
    timestamptz(3) would round it."""
    return as_aware_utc(value.replace(microsecond=value.microsecond // 1000 * 1000))


def _values(row: Mapping[str, Any]) -> list[Any]:
    """What a write binds for `row`, in `_STORED`'s order."""
    out: list[Any] = []
    for c in COLUMNS:
        val = row[c]
        if c in WORDS:
            val = json.dumps(str(val))
        elif c in _TIMES:
            val = _millisecond(val)
        elif c in _ARRAYS:
            val = [str(v) for v in val]
        elif c in _INTS:
            val = int(val)
        elif c == "cost_usd":
            val = float(val)
        out.append(val)
    out.append(row_person_keys(row))
    return out


def _out(record: Any) -> dict[str, Any]:
    """A head read back as the ClickHouse read answers it: the words decoded, times naive
    UTC, arrays as lists."""
    row = {c: record[c] for c in COLUMNS}
    for c in WORDS:
        row[c] = json.loads(row[c])
    for c in _TIMES:
        row[c] = to_naive_utc(row[c])
    for c in _ARRAYS:
        row[c] = list(row[c])
    return row


async def insert_new(conn: Any, row: Mapping[str, Any]) -> int | None:
    """`row` as its correction's first head; None, writing nothing, when the correction
    has one."""
    version = await conn.fetchval(_INSERT_NEW, *_values(row))
    return None if version is None else int(version)


async def update_at_version(conn: Any, row: Mapping[str, Any], read_version: int) -> bool:
    """`row` over its correction's head while the head is still at `read_version`; False,
    writing nothing, once another write changed it or the correction is gone."""
    return await conn.fetchval(_UPDATE_AT_VERSION, *_values(row), int(read_version)) is not None


async def latest(org: str, namespace: str, correction_id: str) -> dict[str, Any] | None:
    """The correction's head, or None when it does not exist."""
    key = (org, namespace, correction_id)
    if pg.unstorable(key):
        return None
    row = await pg.fetchrow(_LATEST, *key)
    return None if row is None else _out(row)


async def newest_attempt(
    org: str, namespace: str, base: str, base_end: str
) -> dict[str, Any] | None:
    """The head of the newest attempt whose id is in [`base`, `base_end`), or None when
    the range holds none."""
    bound = (org, namespace, base, base_end)
    if pg.unstorable(bound):
        return None
    row = await pg.fetchrow(_NEWEST_ATTEMPT, *bound)
    return None if row is None else _out(row)


async def copied(org: str, namespace: str, correction_id: str) -> bool:
    """Whether the correction's head is one the boot copied from ClickHouse, whose
    versions are still there."""
    key = (org, namespace, correction_id)
    return not pg.unstorable(key) and bool(await pg.fetchval(_COPIED, *key))


async def copy(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """The boot's copy of a page of ClickHouse heads, each `copyable`, in one statement; a
    correction that already has a head keeps it. The rows inserted."""
    if not rows:
        return 0
    columns: list[list[Any]] = [[] for _ in _STORED]
    for row in rows:
        for i, (c, val) in enumerate(zip(_STORED, _values(row), strict=True)):
            columns[i].append(json.dumps(val) if c in _JSON_ARRAYS else val)
    status = await conn.execute(_COPY, *columns)
    return int(status.split()[-1])


# ---- the reads of a namespace's corrections ----------------------------------------------

# `domain.corrections.interrupted` on the store's clock, as `corrections.INTERRUPTED` spells
# it for ClickHouse (tests/unit/test_corrections_list_sql.py ties the two).
INTERRUPTED = "(state = 'open' AND updated_at < now() - make_interval(secs => max_idle_s))"
# The waiting index's predicate, and RESUMED_PLAN_STATES, as literals (a unit test ties
# them to the migration and the domain).
_WAITING = "(state = 'open' OR plan_state IN ('awaiting_review', 'partly_applied'))"
_RESUMED = "plan_state IN ('awaiting_review', 'partly_applied')"
# What a list row holds, `corrections.LIST_COLUMNS` (a unit test ties the two).
LIST_COLUMNS: tuple[str, ...] = (
    "correction_id",
    "version",
    "state",
    "result",
    "plan_state",
    "plan_items",
    "applied_items",
    "opened_by",
    "report_ids",
    "attempt",
    "cost_usd",
    "max_idle_s",
    "opened_at",
    "updated_at",
)
_LISTED = ", ".join(LIST_COLUMNS)
_NEWEST = "updated_at DESC, correction_id DESC"
# Whether more corrections name a report than the scan cap.
_NAMED_PAST_CAP = (
    f"SELECT 1 FROM {TABLE} WHERE org = $1 AND namespace = $2 "
    "AND report_ids @> ARRAY[$3]::text[] OFFSET $4 LIMIT 1"
)
_WAITING_ROWS = (
    "SELECT correction_id, plan_state, plan_items, applied_items, updated_at, "
    f"{INTERRUPTED} AS interrupted, count(*) OVER () AS total FROM {TABLE} "
    f"WHERE org = $1 AND namespace = $2 AND {_WAITING} AND ({INTERRUPTED} OR {_RESUMED})"
)
_NEWEST_BY_REPORTS = (
    "SELECT DISTINCT ON (r) r AS report_id, correction_id, state, result, plan_state, "
    f"opened_by, updated_at FROM {TABLE}, unnest(report_ids) AS r "
    "WHERE org = $1 AND namespace = $2 AND report_ids && $3::text[] AND r = ANY($3::text[]) "
    "ORDER BY r, updated_at DESC, correction_id DESC"
)


class _Args:
    """A statement's parameters, numbered as they are bound."""

    def __init__(self, *first: Any) -> None:
        self.values: list[Any] = list(first)

    def __call__(self, value: Any) -> str:
        self.values.append(value)
        return f"${len(self.values)}"


@asynccontextmanager
async def _snapshot() -> AsyncIterator[Any]:
    """A read-only transaction whose statements read one snapshot."""
    async with pg.connection() as conn:
        try:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                yield conn
        except Exception as e:
            pg.raise_if_unavailable_on(conn, e)
            raise


def _listed(record: Any) -> dict[str, Any]:
    """A list row as the ClickHouse list answers it: times naive UTC, ids as a list."""
    row = dict(record)
    for c in _TIMES:
        row[c] = to_naive_utc(row[c])
    row["report_ids"] = list(row["report_ids"])
    return row


def _filters(
    opener: str | None,
    states: Sequence[str] | None,
    plan_states: Sequence[str] | None,
    interrupted: bool | None,
    report_id: str,
) -> dict[str, tuple[str, Any]]:
    """The list's filters the caller sent, by name, each a predicate over a walked row
    with `{}` for its parameter: those of the ClickHouse list one for one."""
    out: dict[str, tuple[str, Any]] = {}
    if opener is not None:
        out["opener"] = ("opened_by = {}", opener)
    if states is not None:
        out["states"] = ("state = ANY({}::text[])", list(states))
    if plan_states is not None:
        out["plan_states"] = ("plan_state = ANY({}::text[])", list(plan_states))
    if interrupted is not None:
        out["interrupted"] = ("interrupted = {}::boolean", interrupted)
    if report_id:
        out["report_id"] = ("report_ids @> ARRAY[{}]::text[]", report_id)
    return out


def _walk(f: Mapping[str, tuple[str, Any]], args: _Args) -> tuple[str, str]:
    """The index a page walks, the first that applies, as its predicate past org and
    namespace and the filter that predicate holds: an opener's corrections; the waiting
    ones, when every match waits (plan states among RESUMED_PLAN_STATES, the open state
    alone, or interrupted ones); else every correction of the namespace."""
    if "opener" in f:
        return f"opened_by = {args(f['opener'][1])}", "opener"
    plan_states = set(f["plan_states"][1]) if "plan_states" in f else set()
    states = set(f["states"][1]) if "states" in f else set()
    interrupted = "interrupted" in f and f["interrupted"][1]
    if (plan_states and plan_states <= RESUMED_PLAN_STATES) or states == {"open"} or interrupted:
        return _WAITING, ""
    return "TRUE", ""


def _walked(where: str, after: tuple[datetime, str] | None, args: _Args) -> str:
    """The walk's rows past the cursor `after`, in the list's order."""
    sql = f"FROM {TABLE} WHERE org = $1 AND namespace = $2 AND {where}"
    if after is not None:
        at, ident = after
        sql += f" AND (updated_at, correction_id) < ({args(_millisecond(at))}, {args(ident)})"
    return f"{sql} ORDER BY {_NEWEST}"


async def _resume(
    conn: Any, org: str, namespace: str, f: Mapping[str, tuple[str, Any]], after: Any, cap: int
) -> tuple[datetime, str] | None:
    """The key of the walk's last row when its range holds more rows than `cap`, so a
    page continues past it: one index-only read."""
    args = _Args(org, namespace)
    where, _ = _walk(f, args)
    sql = (
        f"SELECT updated_at, correction_id {_walked(where, after, args)} "
        f"OFFSET {args(cap - 1)} LIMIT 2"
    )
    rows = await conn.fetch(sql, *args.values)
    if len(rows) < 2:
        return None
    return to_naive_utc(rows[0]["updated_at"]), str(rows[0]["correction_id"])


async def _report_corrections(
    conn: Any, org: str, namespace: str, f: Mapping[str, tuple[str, Any]], after: Any, limit: int
) -> list[dict[str, Any]]:
    """The page among the corrections that name one report, read through the GIN index on
    `report_ids` with no order, then filtered, sorted and cut: the caller has checked that
    at most the scan cap's corrections name it."""
    args = _Args(org, namespace)
    named = (
        f"SELECT {_LISTED}, {INTERRUPTED} AS interrupted FROM {TABLE} "
        f"WHERE org = $1 AND namespace = $2 AND report_ids @> ARRAY[{args(f['report_id'][1])}]"
        "::text[]"
    )
    rest = [sql.format(args(v)) for name, (sql, v) in f.items() if name != "report_id"]
    if after is not None:
        at, ident = after
        rest.append(f"(updated_at, correction_id) < ({args(_millisecond(at))}, {args(ident)})")
    where = f" WHERE {' AND '.join(rest)}" if rest else ""
    sql = (
        f"WITH named AS MATERIALIZED ({named}) SELECT * FROM named{where} "
        f"ORDER BY {_NEWEST} LIMIT {args(limit)}"
    )
    return [_listed(r) for r in await conn.fetch(sql, *args.values)]


async def list_corrections(
    org: str,
    namespace: str,
    *,
    limit: int,
    opener: str | None = None,
    states: Sequence[str] | None = None,
    plan_states: Sequence[str] | None = None,
    interrupted: bool | None = None,
    report_id: str = "",
    after: tuple[datetime, str] | None = None,
) -> CorrectionPage:
    """The ClickHouse list (`corrections.list_corrections`) over at most
    `knowledge_corrections_scan_cap` rows, newest change first, each with `interrupted`.

    The corrections that name `report_id` are read through its GIN index when at most the
    cap's corrections name it. Any other page walks one index in the list's order from
    `after` (`_walk`), reads at most the cap's rows and applies the other filters to them:
    a page short of `limit` whose walk read the cap with more rows past it names the last
    row it read (`resume`), where the next page goes on. Both statements read one
    snapshot."""
    bound = (org, namespace, opener or "", states or [], plan_states or [], report_id)
    if pg.unstorable(bound) or (after is not None and pg.unstorable(after[1])):
        return CorrectionPage([])
    f = _filters(opener, states, plan_states, interrupted, report_id)
    cap = settings.knowledge_corrections_scan_cap
    async with _snapshot() as conn:
        if (
            report_id
            and await conn.fetchval(_NAMED_PAST_CAP, org, namespace, report_id, cap) is None
        ):
            return CorrectionPage(await _report_corrections(conn, org, namespace, f, after, limit))
        args = _Args(org, namespace)
        where, holds = _walk(f, args)
        inner = f"SELECT {_LISTED}, {INTERRUPTED} AS interrupted {_walked(where, after, args)}"
        inner += f" LIMIT {args(cap)}"
        rest = [sql.format(args(v)) for name, (sql, v) in f.items() if name != holds]
        outer = f" WHERE {' AND '.join(rest)}" if rest else ""
        sql = f"SELECT * FROM ({inner}) w{outer} ORDER BY {_NEWEST} LIMIT {args(limit)}"
        rows = [_listed(r) for r in await conn.fetch(sql, *args.values)]
        # A full page goes on from its own last row; a short one walked to its range's end
        # unless a filter dropped walked rows or the walk read the cap.
        resume = None
        if len(rows) < limit and (rest or len(rows) >= cap):
            resume = await _resume(conn, org, namespace, f, after, cap)
    return CorrectionPage(rows, resume)


async def waiting_corrections(
    org: str, namespace: str, *, opened_by: str | None, limit: int
) -> list[dict[str, Any]]:
    """The ClickHouse read of the corrections that wait (`corrections.waiting_corrections`)
    over the waiting index, oldest change first: each row with `interrupted` and `total`,
    the count of every correction that waits. It reads every waiting correction of the
    namespace, which the count needs."""
    if pg.unstorable((org, namespace, opened_by or "")):
        return []
    args = _Args(org, namespace)
    sql = _WAITING_ROWS
    if opened_by is not None:
        sql += f" AND opened_by = {args(opened_by)}"
    sql += f" ORDER BY updated_at, correction_id LIMIT {args(int(limit))}"
    rows = await pg.fetch(sql, *args.values)
    return [{**dict(r), "updated_at": to_naive_utc(r["updated_at"])} for r in rows]


async def newest_by_reports(
    org: str, namespace: str, report_ids: Sequence[str]
) -> list[dict[str, Any]]:
    """For each of `report_ids` a correction of the namespace names, the correction that
    changed last, then the higher id (`corrections.newest_by_reports`): the corrections
    that name an asked report, read through the GIN index on `report_ids`, and no other."""
    ids = [r for r in report_ids if not pg.unstorable(r)]
    if not ids or pg.unstorable((org, namespace)):
        return []
    rows = await pg.fetch(_NEWEST_BY_REPORTS, org, namespace, ids)
    return [{**dict(r), "updated_at": to_naive_utc(r["updated_at"])} for r in rows]
