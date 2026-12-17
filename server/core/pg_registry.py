"""The namespace registry under the Postgres authority: `loom.namespaces` is a Postgres head,
and its ClickHouse table of the same name a security mirror (`server.core.pg_mirrors`) that
only the table's sender writes (docs/architecture/storage-layout.md, "Mirrors").

Every write is one transaction: the head row, versioned under its row lock on the Postgres
clock (`updated_at`, whole seconds, a second past the row it replaces), its mirror delivery,
but for an autoregistration the org's `namespaces` generation, which names the namespace so
the registry caches of every process drop that row alone, and, for a row the claim cap reads
account ties from (`grants`), the org's grants generation and policy. A writer answers once
the sender landed its row, as its last step (`landing`), so the SQL surface, which reads
the mirror outside Loom's barrier, sees it as on main. A row is written whole, as an insert
replaces it in ClickHouse: a column it leaves out takes the table's default.

ClickHouse-only deployments never run this module's statements: each caller branches on
`pg.enabled()`. A `landing` block runs in both modes and, with nothing written, waits on
nothing.
"""

from __future__ import annotations

import contextlib
import logging
import math
from collections.abc import AsyncIterator, Callable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

from server.core import (
    boot_copies,
    ch_params,
    grant_cache,
    mode_steps,
    pg,
    pg_generations,
    pg_mirrors,
)
from server.core.errors import ValidationError
from server.core.logging_config import log_value
from server.core.numbers import FLOAT32_MAX

log = logging.getLogger(__name__)

TABLE = "loom.namespaces"

# Every column of the ClickHouse table, in its order, with its ClickHouse type. The
# Postgres table has the same columns (tests/unit/test_pg_registry.py checks both).
COLUMNS: tuple[tuple[str, str], ...] = (
    ("org", "LowCardinality(String)"),
    ("namespace", "String"),
    ("owner_email", "String"),
    ("description", "String"),
    ("title", "String"),
    ("tags", "Array(LowCardinality(String))"),
    ("active", "Bool"),
    ("auto_promote_enabled", "Bool"),
    ("created_at", "DateTime"),
    ("updated_at", "DateTime"),
    ("learnings_review_enabled", "Bool"),
    ("conflict_threshold", "Nullable(Float32)"),
    ("retention_days", "UInt16"),
    ("warm_days", "UInt16"),
    ("conversation_seeder_enabled", "Bool"),
    ("duplicate_threshold", "Nullable(Float32)"),
    ("visibility", "Enum8('private' = 0, 'public' = 1)"),
    ("kind", "LowCardinality(String)"),
    ("rerank_endpoint", "String"),
    ("rerank_prompt_template", "String"),
    ("default_conflict_policy", "LowCardinality(String)"),
    ("auto_promote_gate", "LowCardinality(String)"),
    ("evidence_threshold", "UInt32"),
    ("classify_endpoint", "String"),
    ("classify_prompt_template", "String"),
    ("password_hash", "String"),
    ("requires_approval", "Bool"),
    ("daily_cost_cap_usd", "Float32"),
    ("consolidation_enabled", "Bool"),
    ("contact_email", "String"),
    ("conversation_logging_enabled", "Bool"),
    ("capture_generation_io", "Nullable(Bool)"),
    ("coverage_sweep", "Nullable(Bool)"),
    ("classification", "Enum8('standard' = 0, 'restricted' = 1)"),
    ("join_policy", "Enum8('inherit' = 0, 'open' = 1, 'approval' = 2, 'closed' = 3)"),
    ("retrieval_defaults", "String"),
    ("proposal_policy", "String"),
    ("code_change_policy", "LowCardinality(String)"),
    ("released_aliases", "Array(String)"),
    ("daily_user_cost_cap_usd", "Float64"),
    ("budget_alert_inbox", "String"),
    ("curator_mode", "LowCardinality(String)"),
    ("reminder_inbox", "String"),
    ("retention_changed_at", "DateTime64(3)"),
    ("retention_lowered_at", "DateTime64(3)"),
    ("retention_lengthened_at", "DateTime64(3)"),
    ("captured_conflict_policy", "LowCardinality(String)"),
    ("captured_conflict_confidence", "Float64"),
    ("review_policy", "LowCardinality(String)"),
    ("conversation_logging_set_at", "UInt64"),
    ("user_corrections", "Nullable(Bool)"),
    ("link_suggestions", "Nullable(Bool)"),
)
TYPES = dict(COLUMNS)
NAMES = tuple(TYPES)
# The range each unsigned column holds in ClickHouse, which its head's CHECK repeats. A
# UInt64 is held to bigint's: no writer stores more (epoch milliseconds).
RANGES = {
    "retention_days": (0, 65535),
    "warm_days": (0, 65535),
    "evidence_threshold": (0, 4294967295),
    "conversation_logging_set_at": (0, 2**63 - 1),
}
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_WALK_PAGE = 5000  # not a setting: rows a page of a cell-wide read of the head
# The columns that name a person: one Postgres cannot store is copied as '' (the row is
# then ownerless, so only an admin completes it).
_PEOPLE = frozenset({"owner_email", "contact_email"})
# Postgres sets it: a writer's own clock never orders two writes.
_VERSION = "updated_at"
_NEXT_VERSION = (
    "GREATEST(n.updated_at + interval '1 second', date_trunc('second', clock_timestamp()))"
)


def _kind(column: str) -> str:
    t = TYPES[column]
    if t.startswith("Array("):
        return "list"
    if t == "DateTime":
        return "seconds"
    if t == "DateTime64(3)":
        return "millis"
    if "Float" in t:
        return "float"
    if "UInt" in t:
        return "int"
    if "Bool" in t:
        return "bool"
    return "text"


def _time(column: str, value: Any) -> datetime:
    if value in (None, 0, ""):
        return _EPOCH
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        raise ValidationError(f"{column} is not a time")
    aware = value if value.tzinfo else value.replace(tzinfo=UTC)
    if _kind(column) == "seconds":
        return aware.replace(microsecond=0)
    return aware.replace(microsecond=aware.microsecond // 1000 * 1000)


def head_values(row: Mapping[str, Any]) -> dict[str, Any]:
    """A registry row as a writer builds it for ClickHouse, as the head's values: times
    aware UTC at their column's precision. A column the table lacks, text Postgres cannot
    store or a number its columns cannot hold is refused (ValidationError), before anything
    is written. NaN and infinities pass: both stores hold them."""
    out: dict[str, Any] = {}
    for column, value in row.items():
        if column not in TYPES:
            raise ValidationError(f"loom.namespaces has no column {column!r}")
        if pg.unstorable(value):
            raise ValidationError(
                f"{column} holds a NUL character or a lone surrogate, which Postgres cannot store"
            )
        kind = _kind(column)
        if kind in ("seconds", "millis"):
            value = _time(column, value)
        elif kind == "list":
            value = [str(v) for v in value or []]
        elif kind == "int":
            value = int(value or 0)
            low, high = RANGES[column]
            if not low <= value <= high:
                raise ValidationError(f"{column} must be between {low} and {high}")
        elif kind == "float" and value is not None:
            value = float(value)
            if "Float32" in TYPES[column] and math.isfinite(value) and abs(value) > FLOAT32_MAX:
                raise ValidationError(f"{column} is past what a 32-bit float holds")
        elif kind == "bool" and value is not None:
            value = bool(value)
        elif kind == "text":
            value = "" if value is None else str(value)
        out[column] = value
    if not out.get("org") or not out.get("namespace"):
        raise ValidationError("a registry row names its org and namespace")
    return out


def as_row(record: Mapping[str, Any]) -> dict[str, Any]:
    """A head row as a ClickHouse read of the mirror returns it: times naive UTC, every
    column present."""
    out = dict(record)
    for column in NAMES:
        value = out.get(column)
        if isinstance(value, datetime):
            out[column] = value.astimezone(UTC).replace(tzinfo=None)
        elif _kind(column) == "list":
            out[column] = list(value or [])
    return out


# -- reads --------------------------------------------------------------------------------

_ROW = "SELECT * FROM loom.namespaces WHERE org = $1 AND namespace = $2"


async def fetch(
    conn: Any, org: str, namespace: str, *, lock: bool = False
) -> dict[str, Any] | None:
    """The head row of (org, namespace) on `conn`, locked for the transaction with `lock`."""
    if pg.unstorable((org, namespace)):
        return None
    row = await conn.fetchrow(_ROW + (" FOR UPDATE" if lock else ""), org, namespace)
    return None if row is None else as_row(row)


async def row(org: str, namespace: str) -> dict[str, Any] | None:
    """The head row of (org, namespace), active or not; None for a name never registered."""
    if pg.unstorable((org, namespace)):
        return None
    found = await pg.fetchrow(_ROW, org, namespace)
    return None if found is None else as_row(found)


async def exists(org: str, namespace: str) -> bool:
    if pg.unstorable((org, namespace)):
        return False
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.namespaces WHERE org = $1 AND namespace = $2)",
            org,
            namespace,
        )
    )


async def select(
    columns: Sequence[str],
    where: str,
    *args: Any,
    order: Sequence[str] = (),
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """`columns` of the head rows matching `where` (a predicate on the head's columns, its
    arguments `$1`...), sorted by the columns `order` names and at most `limit` of them, as
    a mirror read returns them."""
    names = ", ".join(_column(c) for c in columns)
    sql = f"SELECT {names} FROM loom.namespaces WHERE {where}"
    if order:
        sql += " ORDER BY " + ", ".join(_column(c) for c in order)
    if limit is not None:
        args = (*args, limit)
        sql += f" LIMIT ${len(args)}"
    return [as_row(r) for r in await pg.fetch(sql, *args)]


async def orgs() -> list[str]:
    """Every org holding a head row, whatever its state, in order: one descent of the
    primary key per org, however many namespaces each holds."""
    rows = await pg.fetch(
        """
        WITH RECURSIVE o(org) AS (
            (SELECT org FROM loom.namespaces ORDER BY org LIMIT 1)
            UNION ALL
            SELECT n.org FROM o, LATERAL (
                SELECT t.org FROM loom.namespaces t WHERE t.org > o.org ORDER BY t.org LIMIT 1
            ) n
        )
        SELECT org FROM o
        """
    )
    return [str(r["org"]) for r in rows]


async def walk(
    columns: Sequence[str], where: str = "true", *args: Any
) -> AsyncIterator[dict[str, Any]]:
    """`columns` of every head row matching `where` (its arguments `$1`...), with `org`
    and `namespace`, in key order, a page at a time: a cell-wide read of the head."""
    names = ", ".join(dict.fromkeys(["org", "namespace", *(_column(c) for c in columns)]))
    n = len(args)
    sql = (
        f"SELECT {names} FROM loom.namespaces WHERE ({where}) "
        f"AND (org, namespace) > (${n + 1}, ${n + 2}) ORDER BY org, namespace LIMIT ${n + 3}"
    )
    after = ("", "")
    while True:
        rows = await pg.fetch(sql, *args, after[0], after[1], _WALK_PAGE)
        for r in rows:
            yield as_row(r)
        if len(rows) < _WALK_PAGE:
            return
        after = (str(rows[-1]["org"]), str(rows[-1]["namespace"]))


def _column(name: str) -> str:
    if name not in TYPES:
        raise ValueError(f"loom.namespaces has no column {name!r}")
    return name


async def _read_keys(conn: Any, keys: list[tuple[str, ...]]) -> list[dict[str, Any]]:
    """The mirror's read: the head rows of these `(org, namespace)` keys."""
    rows = await conn.fetch(
        "SELECT * FROM loom.namespaces WHERE (org, namespace) IN "
        "(SELECT * FROM unnest($1::text[], $2::text[]))",
        [k[0] for k in keys],
        [k[1] for k in keys],
    )
    return [as_row(r) for r in rows]


MIRROR = pg_mirrors.Mirror(TABLE, ("namespace",), _read_keys)


def register_mirror() -> None:
    """Make the ClickHouse table a security mirror of the head (Postgres mode only)."""
    pg_mirrors.register(MIRROR)


# -- writes -------------------------------------------------------------------------------


def _upsert_sql(columns: Sequence[str], *, versioned: bool) -> str:
    """Insert a row of `columns`, or replace the row of its key whole: every column it
    leaves out takes its default, as in ClickHouse. `versioned`: the row carries its own
    `updated_at` and replaces only a row of a lower one (an autoregistration)."""
    values = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
    kept = [c for c in NAMES if c not in ("org", "namespace", _VERSION)]
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in kept)
    if versioned:
        tail = f", {_VERSION} = EXCLUDED.{_VERSION} WHERE n.{_VERSION} < EXCLUDED.{_VERSION}"
    else:
        tail = f", {_VERSION} = {_NEXT_VERSION}"
    return (
        f"INSERT INTO loom.namespaces AS n ({', '.join(columns)}) VALUES ({values}) "
        f"ON CONFLICT (org, namespace) DO UPDATE SET {sets}{tail} RETURNING namespace"
    )


class _Owed:
    """The deliveries the registry writes of one `landing` block owe, their seqs by org."""

    def __init__(self) -> None:
        self.seqs: dict[str, list[int]] = {}
        self.open = True


_landing: ContextVar[_Owed | None] = ContextVar("registry_landing", default=None)


@contextlib.asynccontextmanager
async def landing() -> AsyncIterator[None]:
    """The registry writes in this block wait for the sender to land their rows at its end,
    after the block's other steps (503 PUBLICATION_PENDING, `committed: true`, past
    `pg_mirror_wait_s`): the error tells the caller not to repeat the call, so it comes only
    once every step ran. A block that raises waits on nothing, and one inside another leaves
    its wait to the outer one when it ends. As a decorator, each call of the function is a
    block."""
    owed = _Owed()
    token = _landing.set(owed)
    try:
        yield
    finally:
        owed.open = False  # a task the block started writes after it: that write waits
        _landing.reset(token)
    await _land(owed.seqs)


async def _land(owed: dict[str, list[int]]) -> None:
    """Leave `owed` to the enclosing `landing` block, or with none wait for it now."""
    block = _landing.get()
    if block is not None and block.open:
        for org, seqs in owed.items():
            block.seqs.setdefault(org, []).extend(seqs)
        return
    for org, seqs in owed.items():
        await pg_mirrors.landed(org, seqs)


async def put(
    w: grant_cache.Writing, rows: Sequence[Mapping[str, Any]], *, grants: bool = False
) -> dict[str, list[int]]:
    """Write `rows` whole in the `writing` transaction `w`, in key order (the lock order),
    each owing its mirror delivery and recording its change, and with `grants` a change of
    every grant map of each org written; the deliveries' seqs by org."""
    heads = sorted((head_values(r) for r in rows), key=lambda h: (h["org"], h["namespace"]))
    owed: dict[str, list[int]] = {}
    for head in heads:
        head.pop(_VERSION, None)
        columns = list(head)
        await w.conn.execute(_upsert_sql(columns, versioned=False), *head.values())
        org, namespace = head["org"], head["namespace"]
        owed.setdefault(org, []).append(await pg_mirrors.owe(w.conn, org, TABLE, [namespace]))
        w.changing(org, kind=grant_cache.NAMESPACES, namespace=namespace)
    if grants:
        for org in owed:
            w.changing(org)
    return owed


async def write(rows: Sequence[Mapping[str, Any]], *, grants: bool = False) -> None:
    """Write registry rows whole, in one transaction, and answer once the sender landed
    them, at the end of the enclosing `landing` block if any. `grants`: the claim cap reads
    account ties from these rows, so the org's grant maps and policy move in the same
    transaction, where ClickHouse-only calls `grant_cache.changed` after its insert."""
    if not rows:
        return
    async with grant_cache.writing() as w:
        owed = await put(w, rows, grants=grants)
    await _land(owed)


Change = Callable[[dict[str, Any] | None], dict[str, Any] | None]


async def change(
    org: str, namespace: str, edit: Change, *, grants: bool = False
) -> dict[str, Any] | None:
    """Read (org, namespace)'s head row under its lock and write the whole row `edit(row)`
    returns (the row as read, None for none; nothing when it returns None), as `write`;
    the row written, or None."""
    written = await change_all(org, [namespace], edit, grants=grants)
    return written[0] if written else None


async def change_all(
    org: str, namespaces: Sequence[str], edit: Change, *, grants: bool = False
) -> list[dict[str, Any]]:
    """`change` for each of `namespaces` of `org`, in one transaction that locks them in
    key order; the rows written."""
    async with grant_cache.writing() as w:
        rows = []
        for namespace in sorted(set(namespaces)):
            new = edit(await fetch(w.conn, org, namespace, lock=True))
            if new is not None:
                rows.append(new)
        owed = await put(w, rows, grants=grants)
    await _land(owed)
    return rows


async def autoregister(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """Insert rows that carry their own `updated_at` (an autoregistration's versions below
    any explicit row's): each replaces only a row of a lower version, as FINAL decides in
    ClickHouse, and owes its delivery. No generation moves (a harness mints a namespace a
    task); a bench row, which narrows a search fan-out, sends a name-only notice after the
    commit. The namespaces written. Never waits for the sender."""
    heads = sorted((head_values(r) for r in rows), key=lambda h: (h["org"], h["namespace"]))
    written: list[str] = []
    named: list[str] = []
    async with pg.transaction() as conn:
        for head in heads:
            columns = list(head)
            got = await conn.fetchval(_upsert_sql(columns, versioned=True), *head.values())
            if got is None:
                continue
            org, namespace = head["org"], head["namespace"]
            await pg_mirrors.owe(conn, org, TABLE, [namespace])
            written.append(namespace)
            if head.get("kind") == "bench":
                named.append(pg_generations.notice(grant_cache.NAMESPACES, 0, org, namespace))
    await pg_generations.notify(named)
    return written


async def rewrite(org: str, where: str, sets: str, *args: Any) -> list[str]:
    """Update the head rows of `org` matching `where` (`$1` is the org, `args` from `$2`)
    with `sets` (SQL on the row's own columns, with no parameter), each to a new version
    owing its delivery, in one `writing` transaction that bumps the org's generation: an
    erasure step's rewrite. The namespaces rewritten; their deliveries are left to the
    sender."""
    async with grant_cache.writing() as w:
        names = [
            str(r["namespace"])
            for r in await w.conn.fetch(
                f"SELECT namespace FROM loom.namespaces WHERE org = $1 AND ({where}) "
                "ORDER BY namespace FOR UPDATE",
                org,
                *args,
            )
        ]
        if not names:
            return []
        await w.conn.execute(
            f"UPDATE loom.namespaces AS n SET {sets}, {_VERSION} = {_NEXT_VERSION} "
            "WHERE org = $1 AND namespace = ANY($2::text[])",
            org,
            names,
        )
        for namespace in names:
            await pg_mirrors.owe(w.conn, org, TABLE, [namespace])
            w.changing(org, kind=grant_cache.NAMESPACES, namespace=namespace)
    return names


# -- cell-wide statements that read the mirror beside a ClickHouse table ----------------


class Patching:
    """A `patch` site's block (`patching`): `source(params)` is what its statement reads
    in place of `loom.namespaces FINAL`."""

    def __init__(self, columns: Sequence[str], scope: pg_mirrors.Scope | None) -> None:
        self.columns = tuple(columns)
        self.scope = scope

    async def source(self, params: dict[str, Any], unpatched: str = "loom.namespaces FINAL") -> str:
        """`unpatched`, the statement's own read of the table, under ClickHouse-only and
        under Postgres while no org owes a delivery; else the mirror's `columns` with the
        owing orgs left out (bound in `params`) and those orgs' head rows unioned in, bound
        as `pg_mirrors.PATCH_PARAM` and a number, as many parameters as they fill."""
        if self.scope is None:
            return unpatched
        term = await pg_mirrors.behind([TABLE], params)
        rows = params.pop(pg_mirrors.PATCH_PARAM, [])
        if not term:
            return unpatched
        names = ", ".join(self.columns)
        types = ", ".join(TYPES[c] for c in self.columns)
        picks = ", ".join(f"tupleElement(p, {i}) AS {c}" for i, c in enumerate(self.columns, 1))
        parts = [f"SELECT {names} FROM loom.namespaces FINAL WHERE 1{term}"]
        # A parameter per form field's worth: ClickHouse refuses a field past 128 KiB.
        for n, some in enumerate(ch_params.chunks(rows)):
            key = f"{pg_mirrors.PATCH_PARAM}{n}"
            params[key] = some
            parts.append(
                f"SELECT {picks} FROM (SELECT arrayJoin({{{key}:Array(Tuple({types}))}}) AS p)"
            )
        return "(" + " UNION ALL ".join(parts) + ")"


@contextlib.contextmanager
def patching(columns: Sequence[str], where: str = "", *args: Any) -> Iterator[Patching]:
    """A cell-wide statement over the mirror whose dropped org would widen what it
    admits or deletes (a `patch` scope): under Postgres the orgs owing a delivery are read
    from the head instead, their `columns`, the rows matching `where` (a predicate on the
    head's columns; `$1` is the orgs, `args` from `$2`) alone. Under ClickHouse-only it
    reads the table as ever."""
    if not pg.enabled():
        yield Patching(columns, None)
        return
    names = ", ".join(_column(c) for c in columns)
    sql = f"SELECT {names} FROM loom.namespaces WHERE org = ANY($1::text[])"
    if where:
        sql += f" AND ({where})"

    async def read(orgs: list[str]) -> list[Any]:
        rows = [as_row(r) for r in await pg.fetch(sql, orgs, *args)]
        return [tuple(r[c] for c in columns) for r in rows]

    scope = pg_mirrors.patch("org", read)
    with pg_mirrors.reading(scope):
        yield Patching(columns, scope)


class Skipping:
    """A `skip` site's block (`skipping`): `term(params)` is what its statement adds to its
    WHERE."""

    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled

    async def term(self, params: dict[str, Any]) -> str:
        """'' under ClickHouse-only; under Postgres ' AND <column> NOT IN ...', leaving out
        the orgs owing a delivery of the registry (bound in `params`), or '' for none."""
        if not self.enabled:
            return ""
        return await pg_mirrors.behind([TABLE], params)


@contextlib.contextmanager
def skipping(column: str = "org") -> Iterator[Skipping]:
    """A cell-wide scan over the mirror that may leave out the orgs owing a delivery (a
    `skip` scope, by `column`): their work waits for a later pass. Under ClickHouse-only
    it reads the table as ever."""
    if not pg.enabled():
        yield Skipping(False)
        return
    with pg_mirrors.reading(pg_mirrors.skip(column)):
        yield Skipping(True)


# -- the boot's copy ----------------------------------------------------------------------


def sanitized(row: Mapping[str, Any]) -> tuple[dict[str, Any], bool]:
    """A ClickHouse row as the copy stores it, and whether it changed anything: free text
    loses its NULs and holds U+FFFD for a lone surrogate, a person's address Postgres
    cannot store becomes '' and such a released alias is dropped. A UInt64 past bigint
    stops the copy (ValidationError) rather than storing another value."""
    out = dict(row)
    changed = False
    for column, value in row.items():
        if not pg.unstorable(value):
            continue
        changed = True
        if column in _PEOPLE:
            out[column] = ""
        elif column == "released_aliases":
            out[column] = [v for v in value if not pg.unstorable(v)]
        elif isinstance(value, list):
            out[column] = [_surrogates_out(v) for v in value]
        else:
            out[column] = _surrogates_out(value)
    return out, changed


def _surrogates_out(text: str) -> str:
    """Free text as Postgres can store it: no NUL, a lone surrogate as U+FFFD."""
    return "".join("\ufffd" if 0xD800 <= ord(c) <= 0xDFFF else c for c in text if c != "\x00")


def copy_step(ch: Any) -> mode_steps.Step:
    """The one-time step that copies ClickHouse's rows into the head, a page at a time in
    key order (`server.core.mode_steps`, `server.core.boot_copies`), at the first boot of
    this build. Each page reads the ClickHouse table as its source
    (`pg_mirrors.source_read`), so it waits on no delivery; a row the copy had to change
    owes its delivery, so the mirror then holds what Postgres does. A row already copied
    is left as it is."""

    async def page(after: Any) -> mode_steps.Page:
        with pg_mirrors.source_read():
            rows, last = await boot_copies.walk(
                ch, TABLE, ("org", "namespace"), NAMES, after, partition=("org",)
            )

        async def insert(conn: Any) -> int:
            return await _copy_page(conn, rows)

        return mode_steps.Page(insert, last)

    return mode_steps.Step(page)


async def _copy_page(conn: Any, rows: list[dict[str, Any]]) -> int:
    copied = 0
    for source in rows:
        if pg.unstorable((source["org"], source["namespace"])):
            # Names are checked at their write (server/core/naming.py); none should reach here.
            log.error(
                "the registry copy skips %s/%s: Postgres cannot store its name",
                log_value(source["org"]),
                log_value(source["namespace"]),
            )
            continue
        value = int(source.get("conversation_logging_set_at") or 0)
        if value > RANGES["conversation_logging_set_at"][1]:
            raise ValidationError(
                f"loom.namespaces {source['org']}/{source['namespace']}: "
                f"conversation_logging_set_at {value} is past what Postgres stores"
            )
        clean, changed = sanitized(source)
        head = head_values({c: clean[c] for c in NAMES if c in clean})
        got = await conn.fetchval(
            f"INSERT INTO loom.namespaces ({', '.join(head)}) "
            f"VALUES ({', '.join(f'${i}' for i in range(1, len(head) + 1))}) "
            "ON CONFLICT (org, namespace) DO NOTHING RETURNING namespace",
            *head.values(),
        )
        if got is None:
            continue
        copied += 1
        if changed:
            log.warning(
                "the registry copy stored %s/%s without text Postgres cannot hold",
                log_value(head["org"]),
                log_value(head["namespace"]),
            )
            await pg_mirrors.owe(conn, head["org"], TABLE, [head["namespace"]])
    return copied


async def rebuild_mirror(ch: Any) -> int:
    """Make the mirror equal the head after a restore, with every process stopped: the head
    rows into a twin, exchanged for the mirror, and then every delivery of the table, which
    the rebuild satisfied, deleted. The rows sent."""
    twin = "loom.namespaces_rebuild"
    sent = 0
    # The twin's CREATE names the mirror, and the EXCHANGE writes it.
    with pg_mirrors.publishing():
        await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
        await ch.execute(f"CREATE TABLE {twin} AS {TABLE}")
        after = ("", "")
        while True:
            rows = await pg.fetch(
                "SELECT * FROM loom.namespaces WHERE (org, namespace) > ($1, $2) "
                "ORDER BY org, namespace LIMIT $3",
                after[0],
                after[1],
                _WALK_PAGE,
            )
            if not rows:
                break
            await ch.insert(twin, [as_row(r) for r in rows], settings={"async_insert": 0})
            sent += len(rows)
            after = (str(rows[-1]["org"]), str(rows[-1]["namespace"]))
        await ch.execute(f"EXCHANGE TABLES {TABLE} AND {twin}")
        await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
    await pg.execute("DELETE FROM loom.mirror_deliveries WHERE tbl = $1", TABLE)
    return sent
