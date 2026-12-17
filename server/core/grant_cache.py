"""Each subject's grant rows on an org, cached per process for the request path.

A token's claim on a namespace stands only where its subject holds no grant
row there; where it holds one, the claim is capped at that grant
(`authz.claim_cap`). That needs the subject's rows on every request, so one
read per (org, subject), every spelling of the person included, is kept for
`grant_cache_ttl_seconds`.

A grant write in this process drops the entries whose read covered the
spelling it wrote, at once; a write to the accounts that tie a person's
spellings drops its org's. Every other process, on this server or another,
drops the org's entries within `acl_watermark_poll_seconds`: the write moves
the org's watermark, which each process polls. The watermark counts each kind
of change apart (grants, groups, the collection tree), so a grant change does
not reload an org's tree or groups. An entry read before its
org's watermark moved is not served, and none is while the last poll is older
than `acl_watermark_max_stale_seconds`; the TTL bounds a change whose watermark
row was never written. A failed re-read serves the old entry while it is
younger than `jwt_revocation_max_stale_seconds`, the bound a token check
already lives with, and refuses (503) past it; an entry a watermark move has
since superseded is never served so, whoever that write was for.

Under the Postgres authority the watermark is `loom.cache_generations`
(`server/core/pg_generations.py`), which each web process hears on its listen
session (`server/core/pg_listen.py`). A write whose rows are Postgres heads
records its changes in its own transaction (`writing`); one whose rows are in
ClickHouse calls `changed` after its write. Either way this process drops the
change's entries once the commit has returned, so a read in between cannot keep
the rows from before it.
"""

from __future__ import annotations

import asyncio
import functools
import itertools
import logging
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Hashable, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from server.core import pg_mirrors, readiness
from server.core.errors import BackendUnavailableError
from server.core.grant_sql import GRANT_RANK_SQL, LIVE_GRANT, VERIFIED_EMAIL_SQL
from server.core.logging_config import log_value
from server.core.principals import has_aliases
from server.core.ttl_cache import TtlCache
from server.settings import settings

log = logging.getLogger(__name__)

# The kinds of change the watermark counts apart: what each one drops.
GRANTS, GROUPS, COLLECTIONS = "grants", "groups", "collections"
# The registry's kind (Postgres only): its notices name a namespace, which goes to the
# registry caches' hooks (`on_namespace`) instead of moving the org's mark.
NAMESPACES = "namespaces"
# The kinds whose change also moves the org's policy, as `changed` does on every call.
_POLICY_KINDS = frozenset({GRANTS, GROUPS, COLLECTIONS})


@dataclass(frozen=True, slots=True)
class GrantMap:
    """One subject's grants on one org: every namespace it has a row on, of
    any status, and the highest live grant rank there (0 when none is live);
    the spellings the read covered; and of those, the ones the subject holds:
    itself first, then the handle and email of each active account of it whose
    email is verified."""

    ranks: dict[str, int]
    spellings: frozenset[str] = frozenset()
    held: tuple[str, ...] = ()

    def rank(self, namespace: str) -> int | None:
        return self.ranks.get(namespace)


_Key = tuple[str, str]
# (when stored, monotonic; the mark when its read began; the value)
_Entry = tuple[float, int | None, Any]


def _kept_s() -> float:
    """How long an entry is held: served for grant_cache_ttl_seconds, and until
    jwt_revocation_max_stale_seconds it may stand in for a failed re-read."""
    return max(settings.grant_cache_ttl_seconds, settings.jwt_revocation_max_stale_seconds)


# Each subject's grants, keyed (org, lowered subject).
_entries: TtlCache[_Key, _Entry] = TtlCache(_kept_s, name="auth.grants", maxsize=10_000)
# The org values the watermark tracks (`org_value`): the collection tree
# (COLLECTIONS) and the group members (GROUPS), keyed (org, kind) as the marks are.
# Served for grant_cache_ttl_seconds and never in place of a failed read, so kept as long.
_org_values: TtlCache[_Key, _Entry] = TtlCache(
    lambda: settings.grant_cache_ttl_seconds, name="auth.org_values", maxsize=10_000
)
# Each principal's groups under the Postgres authority (`member_value`), keyed (org,
# principal): one read of the members' index a principal, kept as an org value is and
# dropped with the org's GROUPS value.
_member_values: TtlCache[_Key, _Entry] = TtlCache(
    lambda: settings.grant_cache_ttl_seconds, name="auth.member_values", maxsize=10_000
)
# The read in flight per key of each, and the mark when it began.
_Loading = dict[_Key, tuple[asyncio.Task[Any], int | None]]
_loading: _Loading = {}
_org_loading: _Loading = {}
_member_loading: _Loading = {}
# Every read until it ends: an invalidation drops it from its `_loading`, not from here.
_running: set[asyncio.Task[Any]] = set()
# Bumped by every invalidation of (org, kind), so a read that began before it
# is not stored.
_generation: defaultdict[_Key, int] = defaultdict(int)


async def grant_map(org: str, subject: str) -> GrantMap:
    """The grants `subject`, under any of its spellings, holds on `org`."""
    key: _Key = (org, subject.lower())
    writes = _writes(org, GRANTS)
    hit = _entries.get(key)
    if hit is not None and _served(hit, writes):
        served: GrantMap = hit[2]
        return served
    # Only an entry the TTL aged may stand in for a failed read, not one a
    # watermark move superseded; while the watermark is stale, one read at the
    # last mark seen still may (no move since was seen).
    current = hit if hit is not None and _may_stand_in(hit, (org, GRANTS), writes) else None
    loaded: GrantMap = await shared_load(_loading, key, writes, lambda: _load(key, current, writes))
    return loaded


async def org_value[T](kind: str, org: str, load: Callable[[str], Awaitable[T]]) -> T:
    """`load(org)`, kept as a grant map is: until this process makes a change
    of `kind` in the org, the org's watermark of `kind` moves, or the TTL
    passes."""
    key = (org, kind)
    writes = _writes(org, kind)
    hit = _org_values.get(key)
    if hit is not None and _served(hit, writes):
        served: T = hit[2]
        return served
    loaded: T = await shared_load(
        _org_loading, key, writes, lambda: _load_org_value(key, load, writes)
    )
    return loaded


async def member_value[T](org: str, principal: str, load: Callable[[str, str], Awaitable[T]]) -> T:
    """`load(org, principal)`, kept per principal as `org_value` keeps the org's groups:
    until this process makes a group change in the org, the org's GROUPS watermark moves,
    or the TTL passes."""
    key = (org, principal)
    writes = _writes(org, GROUPS)
    hit = _member_values.get(key)
    if hit is not None and _served(hit, writes):
        served: T = hit[2]
        return served
    loaded: T = await shared_load(
        _member_loading, key, writes, lambda: _load_member_value(key, load, writes)
    )
    return loaded


def _served(hit: _Entry, writes: int | None) -> bool:
    """Whether a cached entry answers: read at the current mark, within the TTL."""
    return hit[1] == writes and time.monotonic() - hit[0] < settings.grant_cache_ttl_seconds


async def shared_load[K: Hashable](
    loading: dict[K, tuple[asyncio.Task[Any], int | None]],
    key: K,
    writes: int | None,
    start: Callable[[], Coroutine[Any, Any, Any]],
) -> Any:
    """One read per key at a time. A request joins the read in flight when it
    began at the mark the request reads at; a stale watermark (a negative mark)
    serves nothing cached but still joins a read begun on one, never one begun
    on a mark a watermark move has since moved. Else it starts its own: a task
    of its own, so a cancelled request does not fail the others."""
    pending = loading.get(key)
    if pending is not None and (pending[1] == writes or (_unread(writes) and _unread(pending[1]))):
        task = pending[0]
    else:
        from server.core.ch import shared_context

        # shared: the read runs outside the starter's best-effort block
        task = asyncio.get_running_loop().create_task(start(), context=shared_context())
        loading[key] = (task, writes)
        _running.add(task)
        task.add_done_callback(functools.partial(_loaded, loading, key))
    return await asyncio.shield(task)


def _loaded[K: Hashable](
    loading: dict[K, tuple[asyncio.Task[Any], int | None]], key: K, task: asyncio.Task[Any]
) -> None:
    _running.discard(task)
    if loading.get(key, (None, None))[0] is task:
        del loading[key]
    if not task.cancelled():
        task.exception()  # read here, so a failure nobody awaited is not logged as lost


def _keep(entries: TtlCache[_Key, _Entry], key: _Key, writes: int | None, value: Any) -> None:
    entries.put(key, (time.monotonic(), writes, value), fresh_s=settings.grant_cache_ttl_seconds)


def _may_stand_in(hit: _Entry, mark: _Key, writes: int | None) -> bool:
    """Whether a cached entry may answer for a failed re-read: it was read at
    the current `mark`, or, while the watermark is stale, at the last one seen
    (no move since was seen)."""
    if hit[1] == writes:
        return True
    return _watching and _unread(writes) and hit[1] == _marks.get(mark, 0)


async def _load_org_value(
    key: _Key, load: Callable[[str], Awaitable[Any]], writes: int | None
) -> Any:
    generation = _generation[key]
    value = await load(key[0])
    if _generation[key] == generation and not _unread(writes):
        _keep(_org_values, key, writes, value)
    return value


async def _load_member_value(
    key: _Key, load: Callable[[str, str], Awaitable[Any]], writes: int | None
) -> Any:
    generation = _generation[(key[0], GROUPS)]
    value = await load(*key)
    if _generation[(key[0], GROUPS)] == generation and not _unread(writes):
        _keep(_member_values, key, writes, value)
    return value


def invalidate(org: str, subjects: Iterable[str] | None = None, *, kind: str = GRANTS) -> None:
    """Drop, in this process, what a change of `kind` in `org` makes stale, and
    any read of it in flight: for GRANTS the cached grants whose read covered
    one of `subjects` (every one with None), else the org's value of `kind`, and
    for GROUPS each principal's groups. `changed` also tells every other process."""
    _generation[(org, kind)] += 1
    if kind == GROUPS:
        _member_values.pop_where(lambda key, _entry: key[0] == org)
        for key in [k for k in _member_loading if k[0] == org]:
            del _member_loading[key]
    if kind != GRANTS:
        _org_values.pop((org, kind))
        _org_loading.pop((org, kind), None)
        return
    lowered = None if subjects is None else {s.lower() for s in subjects}
    _entries.pop_where(
        lambda key, entry: (
            key[0] == org and (lowered is None or bool(lowered & (entry[2].spellings | {key[1]})))
        )
    )
    for key in [k for k in _loading if k[0] == org]:
        del _loading[key]


@asynccontextmanager
async def announced(
    org: str, subjects: Iterable[str] | None = None, *, kind: str = GRANTS
) -> AsyncIterator[None]:
    """Run a change's writes, then `changed`, even when one raises: a write
    whose reply was lost may have landed, and the retry finds nothing to do."""
    try:
        yield
    finally:
        await changed(org, subjects, kind=kind)


@asynccontextmanager
async def clickhouse_announced(org: str, *, kind: str) -> AsyncIterator[None]:
    """`announced` under ClickHouse-only. Under Postgres nothing: each head write of the
    block moves the generation of `kind` in its own transaction (`writing`)."""
    from server.core import pg

    if pg.enabled():
        yield
        return
    async with announced(org, kind=kind):
        yield


async def changed(org: str, subjects: Iterable[str] | None = None, *, kind: str = GRANTS) -> None:
    """A change of `kind` in `org` was written (a grant, a group, the tree): drop it here
    (under Postgres, once its bump transaction ends), and move the org's watermark of `kind`
    so every other process drops it: an `acl_versions` row each process polls, or under
    Postgres a generation bump it hears. A watermark that is never written leaves the change
    to the TTL."""
    from server.core import pg

    if pg.enabled():
        await _changed_in_postgres(org, subjects, kind)
        return
    invalidate(org, subjects, kind=kind)
    from server.core.ch import get_client

    try:
        await get_client().insert(
            "loom.acl_versions",
            [watermark_row(org, kind)],
            # Two changes in one millisecond write equal rows; each must count.
            settings={"async_insert": 0, "wait_for_async_insert": 1, "insert_deduplicate": 0},
        )
    except Exception as e:  # noqa: BLE001 — the grant write landed; the TTL bounds it elsewhere
        log.warning(
            "grant cache: watermark for org %s not written: %s", log_value(org), log_value(e)
        )


async def _changed_in_postgres(org: str, subjects: Iterable[str] | None, kind: str) -> None:
    """Bump the org's generation of `kind` and the org's policy in one transaction, so a
    memory write admitted under the old grants starts over. Drop the change here once the
    transaction ends, even when it fails (the write it follows may have landed), and notify
    after a commit."""
    from server.core import pg, pg_generations

    try:
        async with pg.transaction() as conn:
            notices = await pg_generations.bump(conn, org, [kind])
            await pg.bump_policy_in(conn, org)
    finally:
        invalidate(org, subjects, kind=kind)
    await pg_generations.notify(notices)


@dataclass(frozen=True, slots=True)
class _Change:
    org: str
    subjects: frozenset[str] | None
    kind: str
    namespace: str


@dataclass(slots=True)
class Writing:
    """One `writing` transaction: its connection, and the changes its block records."""

    conn: Any
    changes: list[_Change]

    def changing(
        self,
        org: str,
        subjects: Iterable[str] | None = None,
        *,
        kind: str = GRANTS,
        namespace: str = "",
    ) -> None:
        """Record a change of `kind` in `org`: for GRANTS the spellings it wrote (every one
        with None), for NAMESPACES the namespace it wrote ('' for none)."""
        spellings = None if subjects is None else frozenset(subjects)
        self.changes.append(_Change(org, spellings, kind, namespace))


@asynccontextmanager
async def writing() -> AsyncIterator[Writing]:
    """A Postgres transaction whose block writes head rows these caches read and records
    each change (`Writing.changing`). Its tail bumps the generations, then the policy last,
    since every memory commit of the org waits on that lock. Once the commit returns, or
    fails with an unknown outcome, this process drops the changes; only a commit sends the
    notices."""
    from server.core import pg, pg_generations

    changes: list[_Change] = []
    notices: list[str] = []
    try:
        async with pg.transaction() as conn:
            yield Writing(conn, changes)
            notices = await _bump(conn, changes)
    except BaseException as e:
        if pg.may_have_committed(e):
            _drop(changes)
        raise
    _drop(changes)
    await pg_generations.notify(notices)


async def _bump(conn: Any, changes: list[_Change]) -> list[str]:
    """Bump every org's generations, sorted by org, then the policy of each org with a
    grant, group or tree change: one lock order for every such transaction."""
    from server.core import pg, pg_generations

    notices = []
    policies = []
    for org in sorted({c.org for c in changes}):
        mine = [c for c in changes if c.org == org]
        kinds = {c.kind for c in mine}
        # A notice names one namespace; a change of several names none, which drops the
        # org's registry snapshots whole in every process.
        names = {c.namespace for c in mine if c.kind == NAMESPACES}
        namespace = names.pop() if len(names) == 1 else ""
        notices += await pg_generations.bump(conn, org, kinds, namespace)
        if kinds & _POLICY_KINDS:
            policies.append(org)
    for org in policies:
        await pg.bump_policy_in(conn, org)
    return notices


def _drop(changes: list[_Change]) -> None:
    for c in changes:
        if c.kind == NAMESPACES:
            _namespace_changed(c.org, c.namespace or None)
        else:
            invalidate(c.org, c.subjects, kind=c.kind)


def watermark_row(org: str, kind: str = GRANTS) -> dict[str, Any]:
    """One whole loom.acl_versions row: one more change of `kind` in `org`."""
    return {
        "org": org,
        "kind": kind,
        "changes": 1,
        "updated_at": datetime.now(UTC).replace(tzinfo=None),
    }


def clear() -> None:
    global _watching, _polled_at
    _entries.clear()
    _loading.clear()
    _org_values.clear()
    _org_loading.clear()
    _member_values.clear()
    _member_loading.clear()
    _watching = False
    _polled_at = None
    _seen.clear()
    _marks.clear()


# Every process polls the change counts in `loom.acl_versions` and keeps a mark
# per (org, kind): a count that moves when that change count moved. An entry, or
# a read in flight, is served only while its mark is the one its read began at.
# A process that never polls (the CLI, a unit test) keeps no marks and lives on
# the TTL.
_watching = False
_polled_at: float | None = None  # monotonic, the last poll that succeeded
_seen: dict[tuple[str, str], int] = {}  # (org, kind) -> its change count, last read
_marks: dict[tuple[str, str], int] = {}
_unreadable = itertools.count(-1, -1)
_warned: set[str] = set()


def _unread(writes: int | None) -> bool:
    return writes is not None and writes < 0


def _writes(org: str, kind: str) -> int | None:
    """The mark of (org, kind) in this process; None when it does not poll. A watermark
    older than `acl_watermark_max_stale_seconds` is a fresh negative mark each
    time, so no entry is served on it (a read in flight on one is still shared)."""
    if not _watching:
        return None
    if not fresh():
        return next(_unreadable)
    return _marks.get((org, kind), 0)


def fresh() -> bool:
    """Whether this process's last good poll is within the stale bound."""
    return (
        _polled_at is not None
        and time.monotonic() - _polled_at <= settings.acl_watermark_max_stale_seconds
    )


async def poll() -> None:
    """Read every change count once; move the mark of each (org, kind) whose
    count moved. A failure keeps the marks; `_writes` stops trusting them past the
    stale bound."""
    global _watching, _polled_at
    from server.core.ch import get_client, sequential_reads

    _watching = True
    try:
        # Sequential: a lagging replica would hide a change, and reads that
        # alternate between replicas would see counts move back and forth.
        with sequential_reads():
            rows = await get_client().query_all(
                "SELECT org, kind, sum(changes) AS n FROM loom.acl_versions GROUP BY org, kind"
            )
        for r in rows:
            mark, count = (str(r["org"]), str(r["kind"])), int(r["n"])
            if _seen.get(mark) != count:
                _seen[mark] = count
                _marks[mark] = _marks.get(mark, 0) + 1
    except Exception as e:  # noqa: BLE001 — a failed poll keeps the marks; staleness refuses the cache
        _warn_once("poll", "cannot read the grant watermark; cached grants expire: %s", e)
        return
    _warned.discard("poll")
    _polled_at = time.monotonic()


# Under Postgres the listener (`server/core/pg_listen.py`) keeps the marks, and `_seen`
# holds each (org, kind)'s generation, which the blacklist guard also reads
# (`seen_generation`).
_namespace_hooks: list[Callable[[str, str | None], None]] = []


def on_namespace(hook: Callable[[str, str | None], None]) -> None:
    """Call `hook(org, namespace)` when a change of that registry row is heard, and
    `hook(org, None)` when the org's registry moved in a way that names no row (a whole
    read found its generation moved, or a notice was missed): a cache of the org's rows
    drops that row, or the whole org."""
    _namespace_hooks.append(hook)


def seen_generation(org: str, kind: str) -> int:
    """Under Postgres, the generation of (org, kind) this process last heard of (0 for one
    it never heard of). Trust it only while `fresh()`."""
    return _seen.get((org, kind), 0)


def mark(org: str, kind: str) -> int:
    """The mark of (org, kind) in this process: it moves with each change it heard of."""
    return _marks.get((org, kind), 0)


def _namespace_changed(org: str, namespace: str | None) -> None:
    for hook in _namespace_hooks:
        try:
            hook(org, namespace)
        except Exception as e:  # noqa: BLE001 — one cache's hook must not stop the others
            log.warning("grant cache: a registry hook failed: %s", log_value(e))


def watch() -> None:
    """Keep marks from now on (`_writes`), before the first read has landed."""
    global _watching
    _watching = True


def heard() -> None:
    """The listener heard from Postgres: a notice, a ping's answer or a whole read."""
    global _polled_at
    watch()
    _polled_at = time.monotonic()


def generations_read(rows: Iterable[tuple[str, str, int]]) -> None:
    """Every generation, read at once: move the mark of each (org, kind) whose
    generation is not the one last seen."""
    for org, kind, generation in rows:
        if _seen.get((org, kind)) != generation:
            _move((org, kind), generation)


def generation_heard(org: str, kind: str, generation: int, namespace: str = "") -> None:
    """A notice: a generation above the one last seen moves the mark, and a late one
    moves nothing. A registry notice that names a namespace goes to the hooks instead
    and only raises the generation seen, unless it skips one (a notice missed, or two
    out of order), which moves the mark. Generation 0 names a row and counts nothing."""
    mark = (org, kind)
    seen = _seen.get(mark, 0)
    if kind == NAMESPACES and namespace:
        if generation > seen + 1:
            _move(mark, generation)
        elif generation > seen:
            _seen[mark] = generation
        _namespace_changed(org, namespace)
    elif generation > seen:
        _move(mark, generation)


def _move(mark: tuple[str, str], generation: int) -> None:
    _seen[mark] = generation
    _marks[mark] = _marks.get(mark, 0) + 1
    if mark[1] == NAMESPACES:
        _namespace_changed(mark[0], None)


def readiness_check() -> readiness.CheckResult:
    """Not required: a stale watermark only costs a grant read per request."""
    return readiness.result(
        fresh(), "the grant watermark is stale; grants are read on every request"
    )


def start_poll_loop(interval_s: float, *, name: str = "loom-grant-watermark") -> asyncio.Task[None]:
    """Poll the watermark every `interval_s` seconds until cancelled."""

    async def _run() -> None:
        from server.core.ch import set_query_tag

        set_query_tag("grant_cache.poll")
        while True:
            await asyncio.sleep(interval_s)
            await poll()

    return asyncio.get_running_loop().create_task(_run(), name=name)


def _warn_once(what: str, message: str, *args: object) -> None:
    if what not in _warned:
        _warned.add(what)
        log.warning("grant cache: " + message, *args)


async def _load(key: _Key, hit: _Entry | None, writes: int | None) -> GrantMap:
    org = key[0]
    generation = _generation[(org, GRANTS)]
    try:
        fresh = await _read(org, key[1])
    except Exception as e:
        if (
            hit is not None
            and time.monotonic() - hit[0] < settings.jwt_revocation_max_stale_seconds
        ):
            stale: GrantMap = hit[2]
            return stale
        raise BackendUnavailableError(
            "grants could not be read; retry shortly", operation="grant_map"
        ) from e
    # A read on a stale watermark is not kept: it would replace the entry read
    # at the last mark seen, the one a failed re-read may still fall back to.
    if _generation[(org, GRANTS)] == generation and not _unread(writes):
        _keep(_entries, key, writes, fresh)
    return fresh


async def _read(org: str, subject: str) -> GrantMap:
    """One read: the subject's rows under every spelling the directory ties to
    it (`server.auth.aliases`), folded per namespace. Only the spelling itself
    and its active account's pair, when the account's email is verified
    (`held`), set the rank there. An unverified pair (a self-signup's email,
    which anyone could have typed), its deactivated account's pair, and the
    spellings a release kept (`released_aliases`, never the row's current
    owner), still tie it at rank 0 (`capping`): their rows may be the
    revocations that cap, never a grant that admits. One row: the
    namespaces' ranks, and every spelling read, for `invalidate`. Under
    Postgres the ties are read in ClickHouse, beside `loom.sso_links`, and the
    ranks from the grants' head; a subject of one spelling (an agent, a service
    account, a group) has no ties to read."""
    from server.core import pg
    from server.core.ch import get_client, own_write_reads

    human = has_aliases(subject)
    if pg.enabled():
        held, capping = await _ties(org, subject) if human else ([subject], [])
        return GrantMap(
            ranks=await _ranks_in_postgres(org, held, capping),
            spellings=frozenset([*held, *capping]),
            held=tuple(held),
        )
    with own_write_reads(), pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await get_client().query_one(
            _TIES_AND_RANKS, params={"org": org, "sub": subject, "human": human}
        )
    row = row or {}
    return GrantMap(
        ranks={str(ns): int(rank) for ns, rank in row.get("grants") or []},
        spellings=frozenset(str(s) for s in row.get("spellings") or [subject]),
        held=tuple(str(s) for s in row.get("held") or [subject]),
    )


async def _ties(org: str, subject: str) -> tuple[list[str], list[str]]:
    """The spellings that tie to a person's `subject`, from ClickHouse: those that set its
    rank, `subject` first, and those that only cap it."""
    from server.core.ch import get_client, own_write_reads

    with own_write_reads(), pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await get_client().query_one(
            _TIES_ONLY, params={"org": org, "sub": subject, "human": True}
        )
    row = row or {}
    held = [str(s) for s in row.get("held") or [subject]]
    return held, [str(s) for s in row.get("capping") or []]


async def _ranks_in_postgres(org: str, held: list[str], capping: list[str]) -> dict[str, int]:
    """The highest live rank per namespace that a `held` spelling's rows give, and 0 where
    only a `capping` spelling's rows, or no live one, name the subject."""
    from server.core import pg, pg_grants

    rows = await pg.fetch_rows(
        "SELECT namespace, max(CASE WHEN "
        f"{LIVE_GRANT} AND lower(subject) = ANY($2::text[]) THEN {pg_grants.RANK} ELSE 0 END)"
        " AS rank FROM loom.namespace_grants WHERE org = $1"
        " AND lower(subject) = ANY($2::text[] || $3::text[]) GROUP BY namespace",
        org,
        held,
        capping,
    )
    return {str(r["namespace"]): int(r["rank"]) for r in rows}


# The grant map's read: the spellings that tie to the subject (`ties`), from the registry
# beside `loom.sso_links`, then its rows folded per namespace.
_TIES = """
            WITH (
                SELECT (
                    arrayFlatten(groupArrayIf(pair, own AND live AND verified)),
                    arrayFlatten(groupArray(arrayConcat(
                        if(own AND NOT (live AND verified), pair, []),
                        if(own, [], released_aliases)
                    )))
                )
                FROM (
                    -- `own`: the row is the subject's account; else it matched on
                    -- `released_aliases` alone, and its current owner is someone else.
                    SELECT [lower(owner_email), lower(contact_email)] AS pair,
                           released_aliases,
                           contact_email != '' AND has(pair, {sub:String}) AS own,
                           active AS live,
                           {verified} AS verified
                    FROM loom.namespaces FINAL
                    WHERE {human:Bool} AND org = {org:String}
                      AND ((contact_email != ''
                            AND has([lower(owner_email), lower(contact_email)], {sub:String}))
                           OR has(released_aliases, {sub:String}))
                )
            ) AS ties,
            arrayPushFront(ties.1, {sub:String}) AS held,
            ties.2 AS capping
"""
_TIES_AND_RANKS = (
    (
        _TIES
        + """            SELECT groupArray((namespace, rank)) AS grants,
                   arrayConcat(held, capping) AS spellings,
                   held
            FROM (
                SELECT namespace,
                       max(if({live} AND has(held, lower(subject)), {rank}, 0)) AS rank
                FROM loom.namespace_grants FINAL
                WHERE org = {org:String}
                  AND (has(held, lower(subject)) OR has(capping, lower(subject)))
                GROUP BY namespace
            )
            """
    )
    .replace("{live}", LIVE_GRANT)
    .replace("{rank}", GRANT_RANK_SQL)
    .replace("{verified}", VERIFIED_EMAIL_SQL)
)
# Under Postgres the ties alone; the ranks come from the head.
_TIES_ONLY = (_TIES + "            SELECT held, capping\n").replace(
    "{verified}", VERIFIED_EMAIL_SQL
)
