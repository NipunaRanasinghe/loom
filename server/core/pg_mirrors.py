"""Security mirrors under the Postgres authority: ClickHouse tables whose head is a
Postgres table and that Loom's statements admit or filter rows through, so a stale mirror
row is an open grant. This module holds the registry (`register`), the deliveries a head's
transaction owes (`owe`), each table's one sender (`send_pass`, run by
`server.memory.app.pg_lanes`), and `guard`, which the ClickHouse client runs before every
statement in Postgres mode: a write to a mirror outside `publishing()` raises, and a read
waits behind the barrier of the scope its call site declares (`reading`).
The design: docs/architecture/storage-layout.md, "Mirrors" under "Deliveries"."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import functools
import logging
import operator
import re
import sys
import threading
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Literal

from server.core import ch_errors, ch_names, org_registry, pg, pg_lease
from server.core.ch_writes import partition_blocks
from server.core.error_summary import error_summary
from server.core.errors import LoomServerError
from server.core.sql_comments import LEADING_COMMENTS
from server.settings import settings

log = logging.getLogger(__name__)

TABLE = "loom.mirror_deliveries"
# The lease each table's one sender holds (`server.memory.app.pg_lanes`).
SENDER = "mirror_sender/"
# The parameter `behind` binds the orgs it leaves out under, and the one a `patch` site
# reads its head rows from.
BEHIND_PARAM = "mirror_behind"
PATCH_PARAM = "mirror_patch"
# not a setting: how often a barrier or a waiting writer reads the deliveries again
POLL_S = 0.05
# Codes that say neither that the rows landed nor that they were refused: 286
# UNSATISFIED_QUORUM_FOR_PREVIOUS_WRITE (another quorum insert into the table is still
# open) and 319 UNKNOWN_STATUS_OF_INSERT.
_NO_OUTCOME_CODES = frozenset({286, 319})
# not a setting: the longest a refused row waits before its next attempt
_BACKOFF_MAX_S = 30.0


class MirrorBehindError(LoomServerError):
    """503 — a security mirror in ClickHouse does not yet hold every change its Postgres
    head committed for an org the read covers, so the read could admit what the change
    took away. Retry after `retry_after_s`."""

    code = "MIRROR_BEHIND"
    status_code = 503

    def __init__(self, message: str = "") -> None:
        super().__init__(message, retry_after_s=1)


class MirrorWriteRefused(RuntimeError):
    """A write to a security mirror outside its sender (`publishing()`): only the sender,
    org deletion and the restore rebuild write a mirror under the Postgres authority."""


# The Postgres read of a mirror's current head rows: (connection, keys) to the ClickHouse
# rows of the keys that still have a head row, each key `(org, *row_key)` as text.
ReadRows = Callable[[Any, list[tuple[str, ...]]], Awaitable[list[dict[str, Any]]]]


@dataclass(frozen=True)
class Mirror:
    """A registered mirror: its ClickHouse table as statements name it (`loom.<name>`),
    its key columns after `org`, in `row_key` order, the read of its head rows and the
    column its ClickHouse table is partitioned by (None: unpartitioned)."""

    table: str
    key: tuple[str, ...]
    read: ReadRows
    partition: str | None = "org"

    def key_of(self, row: dict[str, Any]) -> tuple[str, ...]:
        return (str(row["org"]), *(str(row[c]) for c in self.key))


_mirrors: dict[str, Mirror] = {}


def register(mirror: Mirror) -> None:
    _mirrors[mirror.table] = mirror


def unregister(table: str) -> None:
    _mirrors.pop(table, None)


def tables() -> list[str]:
    """The registered mirror tables."""
    return sorted(_mirrors)


def mirrored(table: str) -> bool:
    """Whether `table` (`loom.<name>`) is a registered mirror in Postgres mode."""
    return table in _mirrors and pg.enabled()


# -- which statements name a mirror -----------------------------------------------------


def _spellings(name: str) -> str:
    e = re.escape(name)
    return f'(?:{e}|`{e}`|"{e}")'


@functools.lru_cache(maxsize=64)
def _table_pattern(table: str, database: str) -> re.Pattern[str]:
    alias, name = table.split(".", 1)
    databases = "|".join(_spellings(d) for d in dict.fromkeys((alias, database)))
    return re.compile(rf'(?<![\w.`"])(?:{databases})\s*\.\s*{_spellings(name)}(?![\w`"])')


def named(sql: str) -> list[str]:
    """The registered mirror tables `sql` names as a whole identifier."""
    database = ch_names.database()
    return [
        t for t in _mirrors if t.split(".", 1)[1] in sql and _table_pattern(t, database).search(sql)
    ]


_IDENT = r'[\w`"]+(?:\s*\.\s*[\w`"]+)?'
_ON_CLUSTER = r"(?:\s+ON\s+CLUSTER\s+\S+)?"
# The table a statement writes or removes rows of: INSERT, DELETE, a lightweight UPDATE
# or TRUNCATE. ALTER is matched apart (`_ALTER`); other DDL (CREATE, EXCHANGE) is not a write.
_WRITE_TARGET = re.compile(
    LEADING_COMMENTS + rf"(?:INSERT\s+INTO(?:\s+TABLE)?\s+(?P<insert>{_IDENT})"
    rf"|DELETE\s+FROM\s+(?P<delete>{_IDENT})"
    rf"|UPDATE\s+(?P<update>{_IDENT}){_ON_CLUSTER}\s+SET\b"
    rf"|TRUNCATE(?:\s+TEMPORARY)?(?:\s+TABLE)?(?:\s+IF\s+EXISTS)?\s+(?P<truncate>{_IDENT}))",
    re.IGNORECASE,
)
_ALTER = re.compile(
    LEADING_COMMENTS + rf"ALTER\s+TABLE\s+(?P<table>{_IDENT}){_ON_CLUSTER}\s+(?P<commands>.*)",
    re.IGNORECASE | re.DOTALL,
)
# An ALTER command, first or after a comma, that changes or removes the table's rows.
_ALTER_WRITE = re.compile(
    r"(?:^|,)\s*\(?\s*(?:UPDATE|DELETE|CLEAR\s+COLUMN"
    r"|(?:DROP|DETACH|ATTACH|REPLACE|MOVE)\s+PART(?:ITION)?)\b",
    re.IGNORECASE,
)
# The table `MOVE PARTITION ... TO TABLE` moves rows into.
_TO_TABLE = re.compile(rf"\bTO\s+TABLE\s+({_IDENT})", re.IGNORECASE)
# Statements that read no table rows, unless they fill a table from the rows they name
# (`_COPIES_ROWS`). Any other statement naming a mirror reads its rows, whatever it starts
# with (a parenthesised SELECT included).
_NO_ROWS = re.compile(
    LEADING_COMMENTS + r"(?:ALTER|ATTACH|CHECK|CREATE|DESC|DESCRIBE|DETACH|DROP|EXCHANGE"
    r"|EXISTS|EXPLAIN|GRANT|KILL|OPTIMIZE|RENAME|REVOKE|SHOW|SYSTEM)\b",
    re.IGNORECASE,
)
_COPIES_ROWS = re.compile(
    r"\bPOPULATE\b|\bCLONE\s+AS\b|\bAS\s*[(\s]*(?:SELECT|WITH)\b", re.IGNORECASE
)


def _write_targets(sql: str) -> list[str]:
    """The tables `sql` writes or removes rows of."""
    m = _WRITE_TARGET.match(sql)
    if m is not None:
        return [next(g for g in m.groups() if g)]
    m = _ALTER.match(sql)
    if m is None:
        return []
    commands = m["commands"]
    altered = [m["table"]] if _ALTER_WRITE.search(commands) else []
    return altered + _TO_TABLE.findall(commands)


def _reads_no_rows(sql: str) -> bool:
    return _NO_ROWS.match(sql) is not None and _COPIES_ROWS.search(sql) is None


# -- scopes -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Scope:
    """What a call site declares its mirror reads cover. Built only by `orgs`, `skip`,
    `patch` and `source_read`; `read` is set for `patch` alone."""

    kind: Literal["orgs", "skip", "patch", "source"]
    orgs: tuple[str, ...] = ()
    column: str = ""
    read: Callable[[list[str]], Awaitable[list[Any]]] | None = None


def orgs(names: Iterable[str]) -> Scope:
    """The statement reads only these orgs' mirror rows."""
    return Scope("orgs", orgs=tuple(dict.fromkeys(names)))


def skip(column: str) -> Scope:
    """A cell-wide scan that leaves out the orgs `behind` lists, by `column`: their work
    waits for a later pass. Only the sites the census lists declare it."""
    return Scope("skip", column=column)


def patch(column: str, read: Callable[[list[str]], Awaitable[list[Any]]]) -> Scope:
    """A cell-wide statement that leaves out the orgs `behind` lists, by `column`, and
    unions in their rows `read(orgs)` takes from the Postgres head, bound as
    `PATCH_PARAM`."""
    return Scope("patch", column=column, read=read)


@dataclass
class _Reading:
    scope: Scope
    # The tables a `behind` call covered in this block.
    covered: set[str] = field(default_factory=set)


_reading: ContextVar[_Reading | None] = ContextVar("mirror_reading", default=None)
_publishing: ContextVar[bool] = ContextVar("mirror_publishing", default=False)


@contextlib.contextmanager
def reading(scope: Scope) -> Iterator[None]:
    """Every mirror read in this block is under `scope`."""
    token = _reading.set(_Reading(scope))
    try:
        yield
    finally:
        _reading.reset(token)


def source_read() -> contextlib.AbstractContextManager[None]:
    """A read of a mirror's ClickHouse rows as they stand, with no barrier: the boot
    copy's read of the table it copies to its head (`server.core.pg_registry.copy_step`),
    and the held-bytes meter's row count, which a stale row does not change. Only the
    modules the census lists in SOURCE_READERS enter it
    (tests/unit/test_mirror_system_tables.py)."""
    return reading(Scope("source"))


@contextlib.contextmanager
def publishing() -> Iterator[None]:
    """The writes in this block may reach a mirror: the sender's, org deletion's and the
    restore rebuild's."""
    token = _publishing.set(True)
    try:
        yield
    finally:
        _publishing.reset(token)


# -- the guard --------------------------------------------------------------------------


async def guard(sql: str, table: str | None, extra: dict[str, Any] | None) -> dict[str, Any] | None:
    """The ClickHouse client's statement guard in Postgres mode: refuses a write to a
    mirror outside `publishing()`, and runs a statement that reads one behind its
    scope's barrier with sequential consistency. Others pass unchanged."""
    if not _mirrors:
        return extra
    if table is not None:  # `CHClient.insert`
        if named(table) and not _publishing.get():
            raise MirrorWriteRefused(f"{table} is written by its mirror sender alone")
        return extra
    found = named(sql)
    if not found:
        return extra
    targets = _write_targets(sql)
    written = [t for t in targets if named(t)]
    if written:
        if not _publishing.get():
            raise MirrorWriteRefused(f"{written[0]} is written by its mirror sender alone")
        return extra
    if not targets and _reads_no_rows(sql):
        return extra
    await _barrier(found)
    return {**(extra or {}), "select_sequential_consistency": 1}


async def _barrier(found: list[str]) -> None:
    current = _reading.get()
    scope = None if current is None else current.scope
    if scope is not None and scope.kind == "source":
        return
    if scope is not None and scope.kind == "orgs":
        await _wait(found, scope.orgs)
        return
    if current is not None and current.covered.issuperset(found):
        return  # a `skip` or `patch` site left out the orgs `behind` found owing
    site = _site()
    _note_undeclared(site)
    await _wait(found, None)


_OWED = """
WITH c AS (SELECT coalesce($3::timestamptz, clock_timestamp()) AS at)
SELECT c.at, EXISTS (
    SELECT 1 FROM loom.mirror_deliveries d
    WHERE d.org = ANY($1::text[]) AND d.tbl = ANY($2::text[]) AND d.committed_at <= c.at
) AS owed FROM c
"""
_OWED_CELL = """
WITH c AS (SELECT coalesce($2::timestamptz, clock_timestamp()) AS at)
SELECT c.at, EXISTS (
    SELECT 1 FROM loom.mirror_deliveries d
    WHERE d.tbl = ANY($1::text[]) AND d.committed_at <= c.at
) AS owed FROM c
"""


async def _wait(found: list[str], scope_orgs: Sequence[str] | None) -> None:
    """Return once no org of `scope_orgs` (every org: None) owes a delivery of `found`
    committed before the first read; MirrorBehindError past `pg_mirror_wait_s`."""
    if scope_orgs is not None and not scope_orgs:
        return
    until = time.monotonic() + float(settings.pg_mirror_wait_s)
    at = None
    while True:
        if scope_orgs is None:
            row = await pg.fetchrow(_OWED_CELL, found, at)
        else:
            row = await pg.fetchrow(_OWED, list(scope_orgs), found, at)
        if not row["owed"]:
            return
        at = row["at"]
        if time.monotonic() >= until:
            raise MirrorBehindError(
                f"{', '.join(found)} in ClickHouse does not yet hold every change committed "
                "for the orgs this read covers; retry"
            )
        await asyncio.sleep(POLL_S)


# The orgs owing a delivery of given tables, committed at or before the read: one probe of
# `mirror_deliveries_owed` an org holding deliveries (a loose index scan).
_OWING = """
WITH RECURSIVE c AS MATERIALIZED (SELECT clock_timestamp() AS at),
o(org) AS (
    SELECT (SELECT d.org FROM loom.mirror_deliveries d, c
            WHERE d.tbl = ANY($1::text[]) AND d.committed_at <= c.at
            ORDER BY d.org LIMIT 1)
    UNION ALL
    SELECT (SELECT d.org FROM loom.mirror_deliveries d, c
            WHERE d.org > o.org AND d.tbl = ANY($1::text[]) AND d.committed_at <= c.at
            ORDER BY d.org LIMIT 1)
    FROM o WHERE o.org IS NOT NULL
)
SELECT org FROM o WHERE org IS NOT NULL
"""


async def behind(names: Sequence[str], params: dict[str, Any]) -> str:
    """In a `skip` or `patch` block: the term, ' AND ...', that leaves out by the scope's
    column the orgs owing a delivery of `names`, binding them in `params` ('' for none).
    A `patch` scope also binds those orgs' head rows as `PATCH_PARAM`. The block's
    statements on `names` then pass the barrier without waiting."""
    current = _reading.get()
    if current is None or current.scope.kind not in ("skip", "patch"):
        raise RuntimeError("pg_mirrors.behind runs in a skip or patch block")
    scope = current.scope
    owing = [str(r["org"]) for r in await pg.fetch(_OWING, list(names))]
    if scope.read is not None:  # a `patch` scope
        params[PATCH_PARAM] = await scope.read(owing) if owing else []
    current.covered.update(names)
    _note_left_out(_site(), len(owing))
    return org_registry.ch_refused_sql(scope.column, owing, params, BEHIND_PARAM)


# The modules a mirror read passes through on its way from its site.
_NOT_SITES = (
    "server.core.ch",
    "server.core.pg_mirrors",
    "server.core.pg_registry",
    "contextlib",
    "asyncio",
)


def _site() -> str:
    """`<module>.<function>` of the nearest caller outside the client, this module and the
    registry's helpers."""
    frame = sys._getframe(1)
    while frame.f_back is not None and str(frame.f_globals.get("__name__", "")).startswith(
        _NOT_SITES
    ):
        frame = frame.f_back
    module = str(frame.f_globals.get("__name__", "?")).removeprefix("server.")
    return f"{module}.{frame.f_code.co_name}"


# -- writes -----------------------------------------------------------------------------


async def owe(conn: Any, org: str, table: str, key: Sequence[str]) -> int:
    """Owe ClickHouse the head row of `table` keyed `(org, *key)`, in the head's
    transaction on `conn`; the delivery's `seq`, due at the commit. `key` holds the
    registered mirror's key columns after `org`, spelled as its head read returns them:
    the sender matches the two as text."""
    mirror = _mirrors.get(table)
    if mirror is None:
        raise ValueError(f"{table} is not a registered mirror")
    if len(key) != len(mirror.key):
        raise ValueError(f"{table} is keyed by org and {mirror.key}, not {len(key)} values")
    seq: int = await conn.fetchval(
        "INSERT INTO loom.mirror_deliveries (org, tbl, row_key) VALUES ($1, $2, $3) RETURNING seq",
        org,
        table,
        [str(k) for k in key],
    )
    return seq


# The deliveries the writes of an op under `waits_once` owe, by org.
_owed: ContextVar[dict[str, list[int]] | None] = ContextVar("mirror_owed", default=None)


async def landed(org: str, seqs: Sequence[int]) -> None:
    """Return once the sender landed these deliveries of `org`; past `pg_mirror_wait_s`,
    503 PUBLICATION_PENDING (`committed: true`): the head is committed and its row follows.
    Inside an op under `waits_once`, record them for its one wait and return at once."""
    if not seqs:
        return
    owed = _owed.get()
    if owed is not None:
        owed.setdefault(org, []).extend(seqs)
        return
    until = time.monotonic() + float(settings.pg_mirror_wait_s)
    while await pg.fetchval(
        "SELECT count(*) FROM loom.mirror_deliveries WHERE org = $1 AND seq = ANY($2::bigint[])",
        org,
        list(seqs),
    ):
        if time.monotonic() >= until:
            raise pg_lease.PublicationPending()
        await asyncio.sleep(POLL_S)


def leave_op(ctx: contextvars.Context) -> contextvars.Context:
    """`ctx` for a task that outlives its op (an erasure saga a removal starts): no op waits
    for its writes, so each waits where it is."""
    ctx.run(_owed.set, None)
    return ctx


def waits_once[**P, R](
    undone: Callable[[Any], bool] | None = None,
) -> Callable[[Callable[P, Awaitable[R]]], Callable[P, Awaitable[R]]]:
    """An op whose writes owe mirror rows on its way, inside its claims and before steps
    that must still run (a code op writes the namespace registry and the repository
    registry): under Postgres each write's wait (`landed`) records its deliveries, and the
    op waits for them all once, after its last step and outside every claim. An op that
    raises answers its own error and waits on nothing; the senders land what it owes.

    An answer that `undone` says reports work the op left undone (a branch partly set up,
    one retired and not erased) is the only record of it, so it is returned even when the
    wait runs out, rather than replaced by PUBLICATION_PENDING."""

    def wrap(op: Callable[P, Awaitable[R]]) -> Callable[P, Awaitable[R]]:
        @functools.wraps(op)
        async def run(*args: P.args, **kwargs: P.kwargs) -> R:
            if not pg.enabled():
                return await op(*args, **kwargs)
            owed: dict[str, list[int]] = {}
            token = _owed.set(owed)
            try:
                answer = await op(*args, **kwargs)
            finally:
                _owed.reset(token)
            try:
                for org, seqs in owed.items():
                    await landed(org, seqs)
            except pg_lease.PublicationPending:
                if undone is None or not undone(answer):
                    raise
                log.warning(
                    "%s answers before its mirror rows landed: its answer reports work left undone",
                    op.__name__,
                )
            return answer

        return run

    return wrap


# not a setting: head rows a page of a rebuild reads and sends
_REBUILD_PAGE = 1000


async def rebuild(
    ch: Any,
    mirror: Mirror,
    columns: Sequence[str],
    convert: Callable[[Any], dict[str, Any]],
    *,
    left_out: Sequence[str] = (),
) -> int:
    """Make `mirror` equal its Postgres head of the same name, with every process stopped,
    and return the rows sent: the head rows' `columns` (`*`: every one), each through
    `convert`, into a twin made from the live table less its `left_out` columns, exchanged
    for it, the old table dropped, and then every delivery of the table, which the rebuild
    satisfied, deleted."""
    twin = f"{mirror.table}_rebuild"
    await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
    await ch.execute(f"CREATE TABLE {twin} AS {mirror.table}")
    for column in left_out:
        await ch.execute(f"ALTER TABLE {twin} DROP COLUMN IF EXISTS {column}")
    key = ("org", *mirror.key)
    marks = ", ".join(f"${i}" for i in range(1, len(key) + 1))
    sql = (
        f"SELECT {', '.join(columns)} FROM {mirror.table} WHERE ({', '.join(key)}) > ({marks}) "
        f"ORDER BY {', '.join(key)} LIMIT ${len(key) + 1}"
    )
    sent = 0
    after = [""] * len(key)
    while rows := await pg.fetch(sql, *after, _REBUILD_PAGE):
        await ch.insert(twin, [convert(r) for r in rows], settings={"async_insert": 0})
        sent += len(rows)
        after = [str(rows[-1][c]) for c in key]
    with publishing():
        await ch.execute(f"EXCHANGE TABLES {mirror.table} AND {twin}")
    await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
    await pg.execute("DELETE FROM loom.mirror_deliveries WHERE tbl = $1", mirror.table)
    return sent


# -- the sender -------------------------------------------------------------------------


@dataclass(frozen=True)
class _Claimed:
    seq: int
    key: tuple[str, ...]  # (org, *row_key)
    token: int

    @property
    def org(self) -> str:
        return self.key[0]


@dataclass
class Pass:
    """What one sender pass did: deliveries claimed, landed (`gone` included), released
    with no outcome, counted refused, and deleted because their key had no head row."""

    claimed: int = 0
    landed: int = 0
    unanswered: int = 0
    failed: int = 0
    gone: int = 0


_CLAIM = """
WITH due AS (
    SELECT org, seq FROM loom.mirror_deliveries
    WHERE tbl = $1 AND lease_until <> 'infinity' AND lease_until <= now()
    ORDER BY lease_until LIMIT $2 FOR UPDATE SKIP LOCKED
)
UPDATE loom.mirror_deliveries d
SET lease_token = d.lease_token + 1, lease_until = now() + make_interval(secs => $3)
FROM due WHERE d.org = due.org AND d.seq = due.seq
RETURNING d.org, d.seq, d.row_key, d.lease_token
"""
_HELD = "unnest($1::text[], $2::bigint[], $3::bigint[]) AS h(org, seq, token)"
_MATCH = "d.org = h.org AND d.seq = h.seq AND d.lease_token = h.token"
_LANDED = f"DELETE FROM loom.mirror_deliveries d USING {_HELD} WHERE {_MATCH}"
# Due again at once, uncounted; the send may still land until the claim's lease end.
_RELEASE = (
    "UPDATE loom.mirror_deliveries d SET lease_until = now(), "
    f"fenced_until = GREATEST(d.fenced_until, d.lease_until) FROM {_HELD} WHERE {_MATCH}"
)
# One attempt more: backed off, or parked at the limit ($5), still owed.
_REFUSED = (
    "UPDATE loom.mirror_deliveries d SET attempts = d.attempts + 1, last_error = $4, "
    "fenced_until = CASE WHEN d.attempts + 1 >= $5 "
    "THEN GREATEST(d.fenced_until, d.lease_until) ELSE d.fenced_until END, "
    "lease_until = CASE WHEN d.attempts + 1 >= $5 THEN 'infinity'::timestamptz "
    "ELSE now() + make_interval(secs => least($6::float8, 2 ^ (d.attempts + 1))) END "
    f"FROM {_HELD} WHERE {_MATCH} RETURNING d.lease_until = 'infinity' AS parked"
)


async def send_pass(
    table: str, *, outage: bool = False, held: Callable[[], bool] = lambda: True
) -> Pass:
    """One pass of `table`'s sender: up to `pg_delivery_batch_rows` due deliveries (a
    tenth in outage mode) claimed under `pg_delivery_lease_seconds`, their keys' head rows
    read and sent in partition blocks. Sends nothing more once `held()` is false (the
    sender's lease lost): the claims left are released uncounted."""
    mirror = _mirrors[table]
    limit = settings.pg_delivery_batch_rows
    if outage:
        limit = max(1, limit // 10)
    lease_s = settings.pg_delivery_lease_seconds
    started = time.monotonic()
    rows = await pg.fetch(_CLAIM, table, limit, float(lease_s))
    run = Pass(claimed=len(rows))
    if not rows:
        return run
    deadline = pg_lease.lease_deadline(lease_s, started)
    claims: dict[tuple[str, ...], list[_Claimed]] = {}
    for r in rows:
        key = (str(r["org"]), *(str(k) for k in r["row_key"]))
        claims.setdefault(key, []).append(_Claimed(int(r["seq"]), key, int(r["lease_token"])))
    try:
        quorum = await _quorum(table)
    except Exception as e:  # noqa: BLE001 — nothing was sent: the claims go back uncounted
        log.warning("pg_mirrors: replicas of %s not read (%s)", table, error_summary(e))
        await _settle(_RELEASE, [c for cs in claims.values() for c in cs])
        run.unanswered = len(rows)
        return run
    keys = sorted(claims)
    async with pg.durable_transaction() as conn:
        heads = {mirror.key_of(r): r for r in await mirror.read(conn, keys)}
    gone = [c for k in keys if k not in heads for c in claims[k]]
    if gone:
        # Expected only for a head row removed since; a key spelled unlike the head read's
        # would land here too, and lose its change.
        log.warning(
            "pg_mirrors: %d deliveries of %s name no head row (the first for org %r); deleted",
            len(gone),
            table,
            gone[0].org,
        )
        await _settle(_LANDED, gone)
        run.landed += len(gone)
        run.gone += len(gone)
    sending = [heads[k] for k in keys if k in heads]
    by_partition = operator.itemgetter(mirror.partition) if mirror.partition else None
    send = _Send(deadline, quorum, held)
    for block in partition_blocks(sending, by_partition):
        await _send_block(mirror, block, claims, send, run)
    return run


@dataclass(frozen=True)
class _Send:
    """What every send of one pass shares: the claim's deadline, the insert quorum
    (`_quorum`) and whether the sender still holds its lease."""

    deadline: float
    quorum: int
    held: Callable[[], bool]


async def _send_block(
    mirror: Mirror,
    block: list[dict[str, Any]],
    claims: dict[tuple[str, ...], list[_Claimed]],
    send: _Send,
    run: Pass,
) -> None:
    mine = [c for r in block for c in claims[mirror.key_of(r)]]
    if not send.held():
        await _settle(_RELEASE, mine)  # another holder sends them
        return
    error = await _send(mirror, block, send)
    if error is None:
        await _settle(_LANDED, mine)
        run.landed += len(mine)
        return
    if await _no_outcome(error):
        log.warning(
            "pg_mirrors: no outcome for %d rows of %s (%s); they go again soon",
            len(block),
            mirror.table,
            error_summary(error),
        )
        await _settle(_RELEASE, mine)
        run.unanswered += len(mine)
        return
    if len(block) > 1:
        # One org's bad row must not count against the others in its block.
        for row in block:
            await _send_block(mirror, [row], claims, send, run)
        return
    run.failed += len(mine)
    parked = await pg.fetch(
        _REFUSED,
        [c.org for c in mine],
        [c.seq for c in mine],
        [c.token for c in mine],
        error_summary(error)[:1000],
        int(settings.pg_delivery_max_attempts),
        min(_BACKOFF_MAX_S, float(settings.pg_delivery_lease_seconds)),
    )
    if any(r["parked"] for r in parked):
        log.error(
            "pg_mirrors: a row of %s for org %r is parked after %d refusals (%s): reads of "
            "the org answer MIRROR_BEHIND until `loom deliveries release`",
            mirror.table,
            mine[0].org,
            settings.pg_delivery_max_attempts,
            error_summary(error),
        )


_REPLICAS = (
    "SELECT max(total_replicas) AS n FROM system.replicas "
    "WHERE database = {db:String} AND table = {table:String}"
)


async def _quorum(table: str) -> int:
    """The insert quorum of a send into `table`: a majority of its replicas, or 1 (no
    quorum) for a table that is not Replicated or has one replica. A quorum of one is
    never asked for: on one replica, `insert_quorum = 'auto'` can leave its quorum
    status open for good, and every later quorum insert then answers 286."""
    from server.core.ch import get_client

    params = {"db": ch_names.database(), "table": table.split(".", 1)[1]}
    row = await get_client().query_one(_REPLICAS, params)
    replicas = int(row["n"]) if row else 0
    return replicas // 2 + 1 if replicas > 1 else 1


async def _send(mirror: Mirror, rows: list[dict[str, Any]], send: _Send) -> Exception | None:
    """One synchronous insert of `rows`, under the pass's quorum, cut at the claim's lease
    (less the margin) and never longer than the write limit; the error that ended it, if
    any."""
    from server.core.ch import get_client, write_limit_s

    limit = min(send.deadline - time.monotonic(), write_limit_s())
    extra: dict[str, Any] = {"async_insert": 0}
    if send.quorum > 1:
        extra |= {
            "insert_quorum": send.quorum,
            "insert_quorum_parallel": 0,
            # A quorum that cannot form answers inside the lease, not after the 600 s default.
            "insert_quorum_timeout": max(1, int(limit * 1000)),
        }
    try:
        with publishing(), pg_lease.leased(send.deadline):
            async with asyncio.timeout(max(0.0, limit)):
                await get_client().insert(mirror.table, rows, settings=extra)
    except Exception as e:  # noqa: BLE001 — returned: the caller judges the outcome
        return e
    return None


async def _no_outcome(error: Exception) -> bool:
    """A send that says neither that its rows landed nor that they were refused."""
    return (
        isinstance(error, TimeoutError | pg_lease.PublicationPending)
        or ch_errors.error_code(error) in _NO_OUTCOME_CODES
        or await ch_errors.refused_nothing(error, probe=False)
    )


async def _settle(sql: str, held: list[_Claimed]) -> None:
    await pg.execute(sql, [c.org for c in held], [c.seq for c in held], [c.token for c in held])


# -- operator and gauges ----------------------------------------------------------------


async def release_parked(org: str | None = None, *, dry_run: bool = False) -> int:
    """Make the parked mirror deliveries (of `org`; every org: None) due again with their
    attempts at 0; how many. `dry_run`: count them only."""
    where = "lease_until = 'infinity' AND ($1::text IS NULL OR org = $1)"
    if dry_run:
        n = await pg.fetchval(f"SELECT count(*) FROM loom.mirror_deliveries WHERE {where}", org)
        return int(n or 0)
    rows = await pg.fetch(
        "UPDATE loom.mirror_deliveries SET lease_until = now(), attempts = 0, last_error = '' "
        f"WHERE {where} RETURNING 1",
        org,
    )
    return len(rows)


async def parked_count() -> int:
    """Mirror deliveries parked, every table's."""
    n = await pg.fetchval(
        "SELECT count(*) FROM loom.mirror_deliveries WHERE lease_until = 'infinity'"
    )
    return int(n or 0)


@dataclass(frozen=True)
class Backlog:
    """A mirror table's deliveries owed and not parked, parked, and the age of the oldest
    one owed (None for none), each count stopping at `pg_backlog_count_cap` + 1."""

    owed: int
    parked: int
    oldest_age_s: float | None


_BACKLOG = """
SELECT
  (SELECT count(*) FROM (SELECT 1 FROM loom.mirror_deliveries
     WHERE tbl = $1 AND lease_until <> 'infinity' LIMIT $2) o) AS owed,
  (SELECT count(*) FROM (SELECT 1 FROM loom.mirror_deliveries
     WHERE tbl = $1 AND lease_until = 'infinity' LIMIT $2) p) AS parked,
  (SELECT extract(epoch FROM clock_timestamp() - min(committed_at))
     FROM loom.mirror_deliveries WHERE tbl = $1) AS oldest
"""


async def backlog(table: str) -> Backlog:
    row = await pg.fetchrow(_BACKLOG, table, int(settings.pg_backlog_count_cap) + 1)
    oldest = None if row["oldest"] is None else float(row["oldest"])
    return Backlog(int(row["owed"]), int(row["parked"]), oldest)


@dataclass(frozen=True)
class SenderReading:
    """What this process's sender of a table read at its last check: the backlog and the
    duration of its last pass."""

    backlog: Backlog
    pass_s: float


_lock = threading.Lock()
# By table, with the monotonic time each was taken.
_senders: dict[str, tuple[SenderReading, float]] = {}
# The orgs the last `behind` of each site left out.
_left_out: dict[str, int] = {}
_undeclared: Counter[str] = Counter()


def set_sender_reading(table: str, reading: SenderReading) -> None:
    with _lock:
        _senders[table] = (reading, time.monotonic())


def drop_sender_reading(table: str) -> None:
    """This process no longer sends `table`."""
    with _lock:
        _senders.pop(table, None)


def sender_readings() -> dict[str, tuple[SenderReading, float]]:
    with _lock:
        return dict(_senders)


def _note_left_out(site: str, n: int) -> None:
    with _lock:
        _left_out[site] = n


def left_out() -> dict[str, int]:
    with _lock:
        return dict(_left_out)


def _note_undeclared(site: str) -> None:
    with _lock:
        first = site not in _undeclared
        _undeclared[site] += 1
    if first:
        log.warning(
            "pg_mirrors: %s reads a mirror with no declared scope; it waits on every org "
            "(declare one with pg_mirrors.reading)",
            site,
        )


def undeclared() -> dict[str, int]:
    """Undeclared mirror reads by call site since the process started."""
    with _lock:
        return dict(_undeclared)
