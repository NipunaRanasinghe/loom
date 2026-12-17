"""The corrections under the Postgres authority: loom.corrections in Postgres, one row per
correction, its head (schemas/pg_migrations/088_corrections.sql), beside the ClickHouse
table of the same name (`server/knowledge/store/corrections.py`). These are the statements
of the correction writers and of the first boot's copy of the ClickHouse heads; no op
calls them yet, so only the erasure step `pg_corrections.delete` reads the table.

A correction's first version is an insert that an open of the same attempt meets as a
primary-key conflict (`insert_new`); every later version replaces the head under the
version it was read at, so a writer that read an older head changes nothing
(`update_at_version`). Neither takes a lock: its caller runs it in a transaction that
holds the org's corrections lock shared (`pg.CORRECTIONS_LOCK_KEY`), which each
transaction of the erasure step `pg_corrections.delete` holds alone.

The row codec keeps what ClickHouse answers: a read returns the ClickHouse columns, times
naive UTC and arrays as lists. The people's words (`WORDS`) are stored as json.dumps of
their text, so a NUL in them round-trips; `inputs`, `limits`, `stages`, `plan` and
`outcomes` are stored as the JSON text the writer gives, which `plan_sha256` is taken over.
Every other text a write binds is checked first: text Postgres cannot store is refused with
422 naming its column (`refuse_unstorable`), and a read that binds such text answers as for
no row, since no row holds it. `person_keys` is computed from the columns a user erasure
reads on every write (`corrections.row_person_keys`).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.errors import ValidationError
from server.knowledge.domain.corrections import row_person_keys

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
