"""Blacklist enforcement ("Refuse").

Active rows are cached in-process by the org they are stored under ('*' for the global
ones), so the hot path is memory-only and a check reads its org's entry and the global one.
Every org's rows are read at start and past the TTL, and under ClickHouse-only after any
change.

Under ClickHouse-only, cross-replica invalidation rides a version watermark in CH
(loom.blacklist_version): add/remove inserts a row with a fresh version, replicas read
every org again on their next staleness check when the watermark moved.

Under the Postgres authority add/remove bumps its org's `blacklist` cache generation with
its policy generation and sends a notice, and each entry keeps the generation taken before
its rows were read (its seed). A check reads an entry again when the generation it knows is
above that seed: a write that captured policy generations reads its org's two by key once
its policy moved past what the cache covers; any other check takes them from the listener
(`grant_cache.seen_generation`), or in a process without a fresh one from the pool at most
once per check interval. No check reads the watermark.

find_match returns the FIRST match, and each entry holds the most specific scope first, so
a namespace pattern beats an org pattern beats a global one.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import logging
import threading
import time
from collections.abc import Iterable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from server.core.caller_regex import compile_caller_regex
from server.core.ch import get_client, sequential_reads, shared_context
from server.core.datetimes import naive_utc_now_seconds
from server.core.errors import OverloadedError, ValidationError
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import TtlCache
from server.memory.store import blacklist as _repo
from server.settings import settings

log = logging.getLogger(__name__)

# A regex runs on every write its scope covers, on RE2: linear in the value. Its cost
# per character still grows with the program (a counted class such as `[ab]{400}`
# defeats RE2's DFA cache), so a pattern's program and a scope's total program are capped.
REGEX_MAX_LENGTH = 256
REGEX_MAX_PROGRAM = 300  # not a setting: the bound that keeps a pattern cheap per character
# RE2's memory for one pattern, its DFA cache included (8 MiB by default): a scope's
# regexes hold a few dozen MB at most, and a DFA that runs out falls back to the NFA,
# whose cost the work budget prices.
REGEX_MAX_MEMORY = 256 * 1024  # not a setting: bounds what a writer's patterns hold resident
# RE2 instructions the regexes of one scope may hold together: checked at add, and again
# at cache load, which keeps the oldest when racing adds or an older build stored more.
REGEX_PROGRAM_PER_SCOPE = 3_000  # not a setting: with the budget below, bounds one write
# Bytes x RE2 instructions one request's regexes may scan (a bulk write's entries
# together), about a second of a matcher thread at worst; a value past it is refused,
# as if a pattern matched.
REGEX_WORK_BUDGET = 250_000_000  # not a setting: what keeps one write from holding them
# Regex matching runs on its own few threads per process (RE2 releases the GIL), so a
# long value under many patterns waits for these, never the event loop or the shared pool.
MATCHER_THREADS = 4
_MATCHERS = ThreadPoolExecutor(max_workers=MATCHER_THREADS, thread_name_prefix="loom-blacklist")
# Searches one org may run on them at once in a process: the rest of its requests wait
# their turn, so another org's write finds a free thread. A search holds its turn until
# its thread is done, even when its request is cancelled, since RE2 cannot be stopped.
MATCHERS_PER_ORG = MATCHER_THREADS // 2
# A turn on a thread per org, kept for the process's life: orgs come from verified
# tokens, so they are few.
_org_slots: dict[str, asyncio.Semaphore] = {}
_thread_slots = asyncio.Semaphore(MATCHER_THREADS)
# How long a search waits for its turn before the write is refused as overloaded: a few
# times the longest search (the work budget, about a second), so a write waits out the
# searches ahead of it but never queues without end.
MATCHER_WAIT_S = 5.0  # not a setting: follows from the work budget's second
# Bytes x substring patterns a check scans on the event loop. A substring scan holds the
# GIL for one `in`, so past this it runs on the matcher threads, where the loop gets its
# turn between patterns.
SUBSTRINGS_ON_LOOP_BYTES = 1 << 20
# Bytes x instructions this request's regexes scanned, a bulk write's entries together;
# bound by the transports for each op. A worker binds none: there the budget is per value.
_request_work: ContextVar[list[int] | None] = ContextVar("blacklist_regex_work", default=None)


def begin_request_budget() -> None:
    """Start this request's regex work at zero (the transports, at each op)."""
    _request_work.set([0])


def regex_work_spent() -> int:
    """This request's regex work so far (0 outside a request)."""
    box = _request_work.get()
    return box[0] if box is not None else 0


# An operator's own process (`loom instance import`) checks each value whole: no
# request waits on it, so the work budget, which bounds a request, does not apply.
_whole: ContextVar[bool] = ContextVar("blacklist_whole_checks", default=False)


@contextmanager
def whole_checks() -> Iterator[None]:
    """Every value checked in this block is checked whole, past the regex work budget."""
    token = _whole.set(True)
    try:
        yield
    finally:
        _whole.reset(token)


def rewind_regex_work(spent: int) -> None:
    """Set this request's regex work back to `spent`. A write's pass that starts over
    checks the same values again, so they are charged once."""
    box = _request_work.get()
    if box is not None:
        box[0] = spent


def compile_regex(pattern: str) -> Any:
    """The RE2 pattern a regex row runs as, or ValidationError naming why it is
    refused: over `REGEX_MAX_LENGTH`, not a regex RE2 can run (no backreferences
    or lookaround), or a program over `REGEX_MAX_PROGRAM`."""
    if len(pattern) > REGEX_MAX_LENGTH:
        raise ValidationError(f"regex longer than {REGEX_MAX_LENGTH} characters ({len(pattern)})")
    compiled = compile_caller_regex(pattern, dot_nl=True, match_only=True, max_mem=REGEX_MAX_MEMORY)
    if compiled.programsize > REGEX_MAX_PROGRAM:
        raise ValidationError(
            f"regex compiles to {compiled.programsize} RE2 instructions (at most "
            f"{REGEX_MAX_PROGRAM}): a counted repeat such as {{400}} or a long non-ASCII "
            "literal (use pattern_type=substring for that)"
        )
    return compiled


async def scope_program(scope: str, org: str, namespace: str) -> int:
    """The RE2 instructions of the regexes stored at exactly this scope, read from
    ClickHouse (an add decides on it); a stored one RE2 refuses counts nothing, as at
    cache load. Two adds racing can still both pass: cache load keeps the oldest."""
    with sequential_reads():
        patterns = await _repo.scope_regexes(scope, org, namespace, ch=get_client())
    total = 0
    for pattern in patterns:
        try:
            total += compile_regex(pattern).programsize
        except ValidationError:
            continue
    return total


@dataclass(frozen=True)
class BlacklistPattern:
    pattern_id: str
    org: str
    namespace: str
    pattern: str
    pattern_type: str  # 'substring' | 'regex'
    scope: str  # 'namespace' | 'org' | 'global'
    reason: str
    compiled: Any = None  # the RE2 pattern, set for regex patterns
    # What a token narrowed to one user is told; set for a refusal with no stored pattern.
    narrowed_reason: str = ""


# The first match wins, so each entry holds the most specific scope first; the
# refusal then cites the pattern (id, reason) closest to the write.
_SCOPE_PRECEDENCE = {"namespace": 0, "org": 1, "global": 2}

# The `loom.cache_generations` kind a blacklist change bumps (the Postgres authority).
GENERATION_KIND = "blacklist"


@dataclass(frozen=True)
class _Entry:
    """The patterns stored under one org ('*' for the global ones), most specific scope
    first and oldest first within a scope. `ticket`: the refresh that read them. `seed`,
    under the Postgres authority: the org's `blacklist` generation that refresh took before
    it read them, so they hold the pattern of every change through it."""

    patterns: tuple[BlacklistPattern, ...] = ()
    ticket: int = -1
    seed: int = 0


# By stored org; a missing org is empty, as the last whole load read it (`_entry`).
_cache: dict[str, _Entry] = {}
_dirty = True
_cached_version: tuple[int, int] = (-1, -1)  # ClickHouse-only: the watermark of the last load
# Monotonic; throttles the version-watermark query, or under Postgres the pool read of the
# generations in a process without a fresh listener.
_last_version_check: float = 0.0
_loaded_at: float = 0.0  # monotonic; when every org's rows were last read (the TTL backstop)
_lock = threading.Lock()
# A refresh takes its ticket after it reads the generations (or the watermark), and never
# replaces an entry read under a later ticket: that entry's rows are newer. The watermark
# itself cannot order refreshes, since a merge can lower it.
_tickets = itertools.count()
_installed = -1  # the last whole load's ticket: an org it read no row of is empty, at seed 0
_invalidated = -1  # ClickHouse-only: the ticket of the last change this process made
# Under the Postgres authority: the ticket of this process's last change of each stored org,
# kept until a whole load reads past it. An entry read before it is read again.
_changed: dict[str, int] = {}
# Under the Postgres authority, in a process without a fresh listener: each stored org's
# generation as the pool last read it.
_pool_generations: dict[str, int] = {}
# Reads in flight under the Postgres authority, which concurrent checks share: the whole
# load ("all") and the pool read of every org's generations ("generations").
_shared_reads: SingleFlight[str, None] = SingleFlight()
_org_loads: SingleFlight[tuple[tuple[str, int], ...], None] = SingleFlight()


def _entry(org: str) -> _Entry:
    """The entry of `org` as stored ('*' for the global patterns)."""
    entry = _cache.get(org)
    return entry if entry is not None else _Entry(ticket=_installed)


def _stored_org(org: str) -> str:
    """A generation row's org as the cache stores it: '' (the global patterns) is '*'."""
    return org or "*"


def _generation_org(org: str) -> str:
    """A cache org as its generation row names it: '*' (the global patterns) is ''."""
    return "" if org == "*" else org


async def _current_version() -> tuple[int, int]:
    with sequential_reads():  # a bump another replica just wrote
        return await _repo.version_watermark(ch=get_client())


async def _generations(orgs: Iterable[str] | None = None) -> dict[str, int]:
    """Under the Postgres authority, the `blacklist` generation of every stored org that has
    one, or of each of `orgs` (0 when it has none), read on the pool."""
    from server.core import pg_generations

    if orgs is None:
        read = await pg_generations.kind_rows(GENERATION_KIND)
        return {_stored_org(org): generation for org, generation in read.items()}
    wanted = list(orgs)
    read = await pg_generations.kind_rows(GENERATION_KIND, [_generation_org(o) for o in wanted])
    return {org: read.get(_generation_org(org), 0) for org in wanted}


async def _bump_version(updated_by: str = "", *, org: str = "*") -> None:
    """Tell every other process the patterns stored under `org` ('*' for a global one)
    changed. Under ClickHouse-only: one watermark insert, no read, so two concurrent
    add/remove calls cannot write the same version. Under the Postgres authority: one
    transaction bumps the org's `blacklist` generation, then its policy generation (the
    deployment's for a global pattern), so a write admitted against the old patterns starts
    over; after the commit its notice, which fails the change when it cannot be sent."""
    from server.core import pg

    if not pg.enabled():
        await _repo.insert_version(time.time_ns(), updated_by=updated_by, ch=get_client())
        return
    from server.core import pg_generations

    generation_org = _generation_org(org)
    async with pg.transaction() as conn:
        notices = await pg_generations.bump(conn, generation_org, [GENERATION_KIND])
        await pg.bump_policy_in(conn, generation_org)
    await pg_generations.notify(notices, strict=True)


def invalidate_cache(org: str) -> None:
    """This process changed the patterns stored under `org` ('*' for a global one): the next
    check here reads them again, and the caller's `_bump_version` tells every other
    process. Under ClickHouse-only the next check reads every org's. A refresh that started
    before this read the rows from before it: it still installs them, but leaves them to be
    read again."""
    global _dirty, _invalidated
    from server.core import pg

    with _lock:
        ticket = next(_tickets)
        if pg.enabled():
            _changed[org] = ticket
            return
        _invalidated = ticket
        _dirty = True


async def _is_stale() -> bool:
    # Cheap path first: in-process dirty flag, then a hard TTL backstop, then under
    # ClickHouse-only a version watermark read at most once per check interval. The throttle
    # bounds the CH read rate under busy memory.set traffic: an unchanged version restarts
    # the interval, so a write does not pay for the read. Under the Postgres authority the
    # generations say which orgs moved (`_ensure_loaded`), and the TTL still bounds a change
    # none shows: one whose bump failed after its row was written.
    global _last_version_check
    if _dirty:
        return True
    now = time.monotonic()
    if (now - _loaded_at) > settings.blacklist_cache_ttl_seconds:
        return True
    from server.core import pg

    if pg.enabled():
        return False
    if (now - _last_version_check) >= settings.blacklist_version_check_interval_seconds:
        current = await _current_version()
        if current != _cached_version:
            return True
        with _lock:
            _last_version_check = now
    return False


def _compiled(rows: Iterable[Mapping[str, Any]]) -> list[BlacklistPattern]:
    """The patterns of `rows` (oldest first) the cache keeps."""
    patterns: list[BlacklistPattern] = []
    program: dict[tuple[str, str, str], int] = {}
    for r in rows:  # oldest first: past a scope's budget, the newest regexes are dropped
        pattern_type = r["pattern_type"]
        compiled: Any = None
        if pattern_type == "regex":
            # A row written past add-time validation is dropped from the hot
            # path rather than run on every write; the refusal is logged so
            # the operator can remove it.
            try:
                compiled = compile_regex(r["pattern"])
            except ValidationError as e:
                log.warning(
                    "blacklist: dropping regex pattern %s from the cache: %s", r["pattern_id"], e
                )
                continue
            where = (r["scope"], r["org"], r["namespace"])
            total = program.get(where, 0) + compiled.programsize
            if total > REGEX_PROGRAM_PER_SCOPE:
                log.warning(
                    "blacklist: dropping regex pattern %s from the cache: its scope's regexes "
                    "pass %d RE2 instructions",
                    r["pattern_id"],
                    REGEX_PROGRAM_PER_SCOPE,
                )
                continue
            program[where] = total
        patterns.append(
            BlacklistPattern(
                pattern_id=str(r["pattern_id"]),
                org=r["org"],
                namespace=r["namespace"],
                pattern=r["pattern"],
                pattern_type=pattern_type,
                scope=r["scope"],
                reason=r["reason"],
                compiled=compiled,
            )
        )
    return patterns


def _by_org(patterns: Iterable[BlacklistPattern], ticket: int = -1) -> dict[str, _Entry]:
    """`patterns` (oldest first) as entries by the org they are stored under, read by the
    refresh of `ticket`, at seed 0."""
    grouped: dict[str, list[BlacklistPattern]] = {}
    # A stable sort: oldest first within a scope.
    for p in sorted(patterns, key=lambda p: _SCOPE_PRECEDENCE.get(p.scope, len(_SCOPE_PRECEDENCE))):
        grouped.setdefault(p.org, []).append(p)
    return {org: _Entry(tuple(found), ticket) for org, found in grouped.items()}


async def _refresh_cache() -> None:
    """Load every non-tombstoned blacklist row into the in-process cache (a whole load)."""
    global _cache, _dirty, _cached_version, _last_version_check, _loaded_at, _installed
    global _changed, _pool_generations
    from server.core import pg

    # The generations, or the watermark, are read BEFORE the ticket and the rows: add/remove
    # writes its pattern row and then bumps, so a bump this read missed leaves the cache
    # behind (the next check refreshes); one it saw was preceded by a row write the read
    # below sees, and so was one a refresh that took an earlier ticket saw. Both read with
    # sequential consistency: on a lagging replica the rows could otherwise predate the
    # watermark they follow.
    with sequential_reads():
        if pg.enabled():
            seeds, new_version = await _generations(), None
        else:
            seeds, new_version = {}, await _current_version()
        ticket = next(_tickets)
        rows = await _repo.active_patterns(ch=get_client())
    fresh = _by_org(_compiled(rows), ticket)
    for org, seed in seeds.items():
        fresh[org] = _Entry(fresh[org].patterns if org in fresh else (), ticket, seed)
    with _lock:
        if ticket < _installed:
            return  # a whole load that started later, and read later, already installed
        # An org a later refresh read, or this process changed since, keeps its entry.
        _cache = fresh | {org: e for org, e in _cache.items() if e.ticket > ticket}
        _installed = ticket
        _dirty = ticket < _invalidated
        _changed = {org: t for org, t in _changed.items() if t > ticket}
        if new_version is not None:
            _cached_version = new_version
        else:
            _pool_generations = seeds
        _last_version_check = _loaded_at = time.monotonic()


async def _refresh_orgs(seeds: Mapping[str, int]) -> None:
    """Under the Postgres authority, read again the patterns stored under the orgs of
    `seeds` alone, each installed at the generation its caller took before this read."""
    ticket = next(_tickets)
    with sequential_reads():
        rows = await _repo.active_patterns(orgs=sorted(seeds), ch=get_client())
    fresh = _by_org(_compiled(rows), ticket)
    with _lock:
        for org, seed in seeds.items():
            if ticket > _entry(org).ticket:
                _cache[org] = _Entry(fresh[org].patterns if org in fresh else (), ticket, seed)


def _changed_since_read(org: str) -> bool:
    """This process changed the patterns stored under `org` after its entry was read."""
    return _entry(org).ticket < _changed.get(org, -1)


def _due(generations: Mapping[str, int]) -> dict[str, int]:
    """The orgs of `generations` whose entry may lack a change through its generation, or
    was read before this process's own last change of the org."""
    due = {}
    for org, generation in generations.items():
        if _entry(org).seed < generation or _changed_since_read(org):
            due[org] = generation
    return due


async def _load_orgs(due: Mapping[str, int]) -> None:
    """Read the orgs of `due` again, sharing a read in flight at the same generations, then
    alone what that read left due: one that started before this process changed an org."""
    key = tuple(sorted(due.items()))
    await _org_loads.run(key, lambda: _refresh_orgs(due), context=shared_context())
    if left := _due(due):
        await _refresh_orgs(left)


async def _read_pool_generations() -> None:
    """Read every org's `blacklist` generation on the pool, for a process without a fresh
    listener."""
    global _last_version_check, _pool_generations
    now = time.monotonic()
    read = await _generations()
    with _lock:
        _pool_generations = read
        _last_version_check = now


async def _known_generations(orgs: Iterable[str]) -> dict[str, int]:
    """The `blacklist` generation of each of `orgs` this process knows: as its listener last
    heard it while that is fresh, with no statement, else as read on the pool at most once
    per check interval, a read the checks that arrive meanwhile share (the workers child and
    the CLI run no listener)."""
    from server.core import grant_cache

    if grant_cache.fresh():
        return {
            org: grant_cache.seen_generation(_generation_org(org), GENERATION_KIND) for org in orgs
        }
    if time.monotonic() - _last_version_check >= settings.blacklist_version_check_interval_seconds:
        await _shared_reads.run("generations", _read_pool_generations, context=shared_context())
    return {org: _pool_generations.get(org, 0) for org in orgs}


# Under the Postgres authority: the policy generations the cache is known to cover, by
# policy scope (an org's `(org, '*')`, the global `('', '*')`). A write's guard runs at the
# generations it captured just before it (`policy`): one newer than the cache covers may be
# a change another replica made.
_covered: dict[tuple[str, str], int] = {}


async def _ensure_loaded(org: str, policy: Mapping[tuple[str, str], int] | None = None) -> None:
    """Make the cache hold every pattern a check in `org` must see. `policy`: the policy
    generations a write captured before this check (the Postgres authority)."""
    from server.core import pg

    if not pg.enabled():
        if await _is_stale():
            await _refresh_cache()
        return
    if await _is_stale():
        await _shared_reads.run("all", _refresh_cache, context=shared_context())
    orgs = (org, "*")
    if policy is None:
        if due := _due(await _known_generations(orgs)):
            await _load_orgs(due)
        return
    # A write reads its org's generations by key once its policy moved past what the cache
    # covers, never the listener's: a notice can arrive after the write captured the policy
    # its bump moved. A seed that holds the generation read means no change of the org
    # committed since the seed was taken; one since the capture moved the policy, and the
    # commit refuses it.
    scopes = [s for s in ((org, "*"), ("", "*")) if s in policy]
    behind = any(policy[s] > _covered.get(s, -1) for s in scopes)
    changed = any(_changed_since_read(o) for o in orgs)
    if (behind or changed) and (due := _due(await _generations(orgs))):
        await _load_orgs(due)
    for s in scopes:
        _covered[s] = max(_covered.get(s, -1), policy[s])


def _applies_to(p: BlacklistPattern, org: str, namespace: str) -> bool:
    if p.scope == "global":
        return True
    if p.scope == "org":
        return p.org == org
    return p.org == org and p.namespace == namespace


async def find_match(
    *,
    org: str,
    namespace: str,
    value: str,
    policy: Mapping[tuple[str, str], int] | None = None,
) -> BlacklistPattern | None:
    """Return the first applicable + matching pattern, or None. `policy`: the policy
    generations the write captured before this check (the Postgres authority)."""
    await _ensure_loaded(org, policy)
    # The org's own patterns, then the global ones: the most specific scope first.
    stored = (*_entry(org).patterns, *_entry("*").patterns)
    applicable = [p for p in stored if _applies_to(p, org, namespace)]
    regexes = [p for p in applicable if p.compiled is not None]
    if not regexes:
        return await _substring_match(org, applicable, value)
    # RE2 reads UTF-8 (a lone surrogate, an unpaired JSON escape, reads as `?`) and its
    # cost is per byte.
    data = value.encode("utf-8", "replace")
    program = sum(p.compiled.programsize for p in regexes)
    spent_box = _request_work.get()  # bound per request by the transports
    spent = (spent_box[0] if spent_box is not None else 0) + len(data) * program
    alone = len(data) * program > REGEX_WORK_BUDGET  # no smaller request checks it either
    if spent > REGEX_WORK_BUDGET and not _whole.get():
        # A substring pattern costs no regex work: one that matches still names itself.
        substrings = [p for p in applicable if p.compiled is None]
        hit = await _substring_match(org, substrings, value)
        if hit is not None:
            return hit
        widest = max(regexes, key=lambda p: _SCOPE_PRECEDENCE.get(p.scope, 0)).scope
        return _over_budget(org, namespace, widest, len(data), program, alone=alone)
    if spent_box is not None:
        spent_box[0] = spent
    return await _search(org, applicable, value, data)


async def _substring_match(
    org: str, substrings: list[BlacklistPattern], value: str
) -> BlacklistPattern | None:
    """The first of `substrings` in `value`: on the event loop when the scan is short,
    else on the matcher threads."""
    if len(value) * len(substrings) <= SUBSTRINGS_ON_LOOP_BYTES:
        return _first_match(substrings, value, value)
    return await _search(org, substrings, value, value)


async def _search(
    org: str, applicable: list[BlacklistPattern], value: str, data: str | bytes
) -> BlacklistPattern | None:
    """`_first_match` on a matcher thread, after one of `org`'s MATCHERS_PER_ORG turns
    and a free thread; 503 OVERLOADED (the write refused) past `MATCHER_WAIT_S`."""
    org_slots = _org_slots.get(org)
    if org_slots is None:
        org_slots = _org_slots[org] = asyncio.Semaphore(MATCHERS_PER_ORG)
    held: list[asyncio.Semaphore] = []
    try:
        async with asyncio.timeout(MATCHER_WAIT_S):
            for slots in (org_slots, _thread_slots):
                await slots.acquire()
                held.append(slots)
    except BaseException as e:
        for slots in held:
            slots.release()
        if isinstance(e, TimeoutError):
            raise OverloadedError(
                "every blacklist matcher this org may use is busy; retry shortly",
                retry_after_s=1,
            ) from None
        raise

    def _done(fut: asyncio.Future[BlacklistPattern | None]) -> None:
        for slots in held:
            slots.release()
        if not fut.cancelled():
            fut.exception()  # read, so a cancelled caller's failed search logs nothing

    try:
        fut = asyncio.get_running_loop().run_in_executor(
            _MATCHERS, _first_match, applicable, value, data
        )
    except BaseException:
        for slots in held:
            slots.release()
        raise
    fut.add_done_callback(_done)
    # The turns are released when the thread is done, not when this request is cancelled.
    return await asyncio.shield(fut)


def _first_match(
    patterns: list[BlacklistPattern], value: str, data: str | bytes
) -> BlacklistPattern | None:
    """The first pattern that matches: a substring in `value`, a regex in `data` (the
    value as UTF-8, which RE2 reads without copying it again per pattern)."""
    return next(
        (
            p
            for p in patterns
            if (p.compiled.search(data) if p.compiled is not None else p.pattern in value)
        ),
        None,
    )


def match_value(patterns: list[BlacklistPattern], value: str) -> BlacklistPattern | None:
    """The first of `patterns` that matches `value`, as a write is checked, for a caller
    holding patterns that are not the cache's (an import's source refusals); no request
    budget or matcher turn."""
    return _first_match(patterns, value, value.encode("utf-8", "replace"))


def _over_budget(
    org: str, namespace: str, scope: str, size: int, program: int, *, alone: bool
) -> BlacklistPattern:
    """The refusal of a `size`-byte value too long for the regexes its scopes hold
    (`program` RE2 instructions) to check: no stored pattern, so `pattern_id` is empty, and
    `scope` is the widest that holds one. `alone` says the value by itself is past the
    budget, so no smaller request checks it."""
    advice = (
        "shorten the value, or remove regex patterns"
        if alone
        else "send less in one request, or remove regex patterns"
    )
    head = "this request's values are too long to check against the blacklist regexes that apply"
    return BlacklistPattern(
        pattern_id="",
        org=org,
        namespace=namespace,
        pattern="",
        pattern_type="regex",
        scope=scope,
        reason=f"{head} ({size} bytes here, {program} RE2 instructions); {advice}",
        # the instruction count sums other principals' patterns
        narrowed_reason=f"{head}; {advice}",
    )


# Refusals per pattern since its last hit-count write, and when that was.
# One ALTER UPDATE per refusal would make a retrying client a mutation flood on
# loom.blacklist; hits are coalesced and written at most once per pattern per
# interval (bounded by the number of patterns), the rest at shutdown.
_HIT_FLUSH_INTERVAL_S = 30.0
_pending_hits: dict[str, int] = {}
# The patterns whose hits were written within the interval.
_hits_written: TtlCache[str, bool] = TtlCache(
    _HIT_FLUSH_INTERVAL_S, name="memory.blacklist_hit_flushes", maxsize=10_000
)


async def note_hit(pattern_id: str) -> None:
    """Count one refusal against `pattern_id`. The counter lands in
    loom.blacklist at most once per `_HIT_FLUSH_INTERVAL_S` per pattern;
    recording never blocks or fails the refusal it accompanies."""
    if not pattern_id:  # a value over the regex budget: no stored pattern refused it
        return
    with _lock:
        _pending_hits[pattern_id] = _pending_hits.get(pattern_id, 0) + 1
        if pattern_id in _hits_written:
            return
        _hits_written.put(pattern_id, True)
        n = _pending_hits.pop(pattern_id, 0)
    await _write_hits(pattern_id, n)


async def _write_hits(pattern_id: str, n: int) -> None:
    if n <= 0:
        return
    try:
        ch = get_client()
        await ch.execute(
            "ALTER TABLE loom.blacklist "
            "UPDATE hit_count = hit_count + {n:UInt64}, last_hit_at = {at:DateTime} "
            "WHERE pattern_id = {pid:UUID} SETTINGS mutations_sync=0",
            # bound: a replicated table refuses now() in a mutation
            params={"pid": pattern_id, "n": int(n), "at": naive_utc_now_seconds()},
        )
    except Exception:  # noqa: BLE001 — hit counting must not block the refusal
        pass


async def flush_hits() -> int:
    """Write every coalesced hit count now (shutdown). Returns the patterns written."""
    with _lock:
        pending = dict(_pending_hits)
        _pending_hits.clear()
    for pid, n in pending.items():
        await _write_hits(pid, n)
    return len(pending)


async def capture_policy(org: str) -> dict[tuple[str, str], int]:
    """Capture the policy a value check and its Postgres commit must share."""
    from server.core import pg
    from server.memory.store import pg_memory

    return await pg_memory.policy_generations(org) if pg.enabled() else {}


async def enforce_rows(
    rows: Iterable[Mapping[str, Any]],
    *,
    policy: Mapping[tuple[str, str], int] | None = None,
) -> dict[tuple[str, str], int]:
    """Check every live value before a copy writes anything; return its commit policy.
    A bounded preflight reuses one supplied policy across all its slices."""
    from server.core import pg

    generations = dict(policy or {})
    captured: set[str] = set()
    for row in rows:
        if row.get("tombstoned_at") is not None:
            continue
        org, namespace = str(row["org"]), str(row["namespace"])
        if pg.enabled() and policy is None and org not in captured:
            generations.update(await capture_policy(org))
            captured.add(org)
        value = row["value"]
        await enforce_on_insert(
            org=org,
            namespace=namespace,
            value=value
            if isinstance(value, str)
            else json.dumps(value, ensure_ascii=False, default=str),
            policy=generations if pg.enabled() else None,
        )
    return generations


async def enforce_on_insert(
    *,
    org: str,
    namespace: str,
    value: str,
    policy: Mapping[tuple[str, str], int] | None = None,
) -> None:
    """Raise 422 BLACKLISTED if `value` matches any applicable pattern. `policy`: the
    policy generations the write captured before this check (the Postgres authority):
    a cache that does not cover them is read again first."""
    hit = await find_match(org=org, namespace=namespace, value=value, policy=policy)
    if hit is None:
        return
    await note_hit(hit.pattern_id)
    from server.identity.app.request_scope import request_narrowed

    if not hit.pattern_id:  # no stored pattern matched: the value is too long to check
        detail = {
            "code": "BLACKLISTED",
            "message": hit.narrowed_reason if request_narrowed() else hit.reason,
            "scope": hit.scope,
            "pattern_id": "",
        }
    # Under a narrowed token the pattern may be another user's: its id and reason are theirs.
    elif request_narrowed():
        detail = {
            "code": "BLACKLISTED",
            "message": f"value matches a blacklist pattern (scope={hit.scope})",
            "scope": hit.scope,
        }
    else:
        detail = {
            "code": "BLACKLISTED",
            "message": (
                f"value matches blacklist pattern {hit.pattern_id!r} "
                f"(scope={hit.scope}, reason={hit.reason!r})"
            ),
            "scope": hit.scope,
            "pattern_id": hit.pattern_id,
            "reason": hit.reason,
        }
    raise HTTPException(status_code=422, detail=detail)
