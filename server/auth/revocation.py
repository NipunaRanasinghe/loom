"""Token revocation, backed by `loom.revoked_tokens`.

Retiring a signing key (`loom signing-key retire`) kills every token of that
kid; this is the per-credential path. A row keyed by a `jti` revokes one token, keyed by a
`sub` every token of that principal — or, with an `issued_before` cutoff,
only those whose `iat` precedes it, so a re-mint after the cutoff survives.
The table is ReplacingMergeTree ORDER BY jti: the newest row per key governs.

- `revoke` is the write path (`loom revoke-token`, the admin endpoint) and
  takes effect in this process at once, even when the re-read after the
  insert fails; `list_active` is its read. `cut_off` writes an operator
  action's cutoff (adopt, a bot replaced or disabled, a subject revoked up to
  an instant over the admin API) under its own key beside the subject's, so
  neither ever replaces the other; `scim_revoke`
  writes SCIM's revocation of a subject under another (`SCIM_PREFIX`).
- Every process that verifies tokens holds its own snapshot: `load_at_boot`
  fills it, and `start_refresh_loop` re-reads it each
  `jwt_revocation_cache_ttl_seconds`.
- `is_revoked` is a set/dict lookup — no I/O, safe from sync verify.

Failure semantics: until the first successful read `loaded()` is False and
`verify_token` refuses every token (503, retryable) — an empty set would let
revoked tokens through. After it, a failed refresh keeps the last good
snapshot for up to `jwt_revocation_max_stale_seconds`, so a short outage of the
store does not take authentication down with it; past that bound every
token is refused again (503) until a refresh lands.

Under the Postgres authority the revocations are rows of `loom.revoked_tokens` in
Postgres, and owed revocations rows of its `loom.oauth_state` (`server.auth.pg_revocation`),
copied from ClickHouse at the upgrade's boot (`COPY`); a Postgres outage then stales the
snapshot as a ClickHouse one does under ClickHouse-only, which keeps its tables. Each write
there takes the next revocation seq, so a refresh reads only the rows past the last seq it
applied and changes the snapshot in place (`_refresh_postgres`), and reads it whole at boot
and every `jwt_revocation_full_read_seconds`.
"""

from __future__ import annotations

import asyncio
import heapq
import logging
import math
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Set
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

from server.core import pg, pg_copy, readiness

log = logging.getLogger(__name__)

# A token minted without `exp` never expires on its own, so its revocation
# must not either: the row's `expires_at` gates both the active filter
# (`expires_at > now()`) and the table TTL (10 days past it). The TTL casts
# `expires_at` to DateTime, whose range ends in 2106; a later value wraps to a
# past date and ClickHouse drops the row, so the revocation silently never
# lands. Every expiry is therefore clamped below that range.
_LATEST_EXPIRY = datetime(2105, 12, 31)

# How far another replica's clock may run ahead of this one's: a token it
# issues as of a later second than the cutoff would outlive the revocation.
CLOCK_SKEW_S = 5
_LEASE_NAMESPACE = uuid.UUID("0e3a7c52-41f9-4d6b-8a2e-5c9b17d4f603")


def past_every_token_before(at: datetime) -> datetime:
    """The first second no replica could have issued a token before `at` (aware
    UTC): revocation compares whole seconds, and the token's `iat` is another clock's."""
    return at.replace(microsecond=0) + timedelta(seconds=1 + CLOCK_SKEW_S)


def from_now_on() -> datetime:
    """A cutoff past every token issued so far, on any replica."""
    return past_every_token_before(datetime.now(UTC))


async def wait_out(cutoff: datetime) -> None:
    """Return once every replica's clock is past `cutoff`: one running behind
    this one stamps an earlier `iat`."""
    await asyncio.sleep(max(0.0, cutoff.timestamp() + CLOCK_SKEW_S - time.time()))


def revocation_expiry(expires_at: datetime | None) -> datetime:
    """The `expires_at` to store for a revocation: the token's own expiry (naive
    UTC), never past the table TTL's DateTime range, which is also where one
    without an expiry lands."""
    if expires_at is None:
        # A token that never expires stays revoked as long as the table can hold it.
        return _LATEST_EXPIRY
    if expires_at.tzinfo is not None:
        expires_at = expires_at.astimezone(UTC).replace(tzinfo=None)
    return min(expires_at, _LATEST_EXPIRY)


# Last-known-good revocation set, read by `is_revoked` without a lock. Under ClickHouse-only
# `refresh` rebinds it to a new frozenset, which is atomic on CPython; under Postgres these
# four name the containers of `_pg`, which each refresh changes in place on the event loop.
_revoked_jtis: Set[str] = frozenset()
# _revoked_jtis lower-cased, rebound with it (revoked_outright_any_case).
_revoked_folded: Set[str] = frozenset()
# Keys revoked only for tokens issued before the cutoff (unix seconds);
# replaced together with `_revoked_jtis` on every refresh.
_revoked_before: dict[str, int] = {}
# Operator cutoffs (adopt, a bot replaced or disabled) are stored under
# CUTOFF_PREFIX + subject, beside the subject's own row, so neither replaces
# the other. The NUL keeps the key apart from every subject: no command line
# can pass one.
CUTOFF_PREFIX = "\x00cutoff:"
# Their snapshot, read beside `_revoked_before`.
_cut_off: dict[str, int] = {}
# SCIM's revocation of a subject (server/auth/scim.py) is stored under
# SCIM_PREFIX + subject, also beside the subject's own row, so an operator's
# revocations and SCIM's never replace each other. Every reader takes it as it
# takes the subject's own row, and a subject is revoked while either says so.
# The snapshot holds it in `_revoked_jtis` / `_revoked_before` under that key.
SCIM_PREFIX = "\x00scim:"
# The removal of a subject's org admin role in one org (org.update remove_org_admin) is a
# cutoff on ORG_ADMIN_PREFIX + "<org>/<subject>": it ends only the tokens that carry
# org_admin in that org (`jwt._check_org_admin_kept`), never the same subject name's
# tokens in another org. An org name holds no `/`.
ORG_ADMIN_PREFIX = "\x00org_admin:"
# Writes folded into the snapshot here, kept a while: every refresh lays them
# over what it read, so neither a read already in flight nor one from a replica
# behind drops them. One is laid back only while the read holds no newer row
# for its key: a narrowing written elsewhere since wins over an outright
# revoke made here. (kind, key, cutoff, when, version): kind "revoke" or
# "cut_off"; version is the row's.
_recent: list[tuple[str, str, int | None, float, int]] = []
_RECENT_S = 300.0  # far longer than a read takes
# False until one refresh has succeeded in this process.
_loaded = False
# time.monotonic() of the last successful refresh; 0.0 = never.
_loaded_at = 0.0

# `_LATEST_EXPIRY` in unix seconds: a revocation that expires there never lapses.
_NEVER = _LATEST_EXPIRY.replace(tzinfo=UTC).timestamp()


class Revocation(NamedTuple):
    """A stored revocation as the Postgres mode's snapshot applies it
    (`server.auth.pg_revocation`)."""

    table: str  # `revoked_tokens`, or `oauth_state` for an owed revocation
    key: str  # the revocation key, its prefix joined back, or the owed session's family
    cutoff: int | None  # `issued_before` in unix seconds; None revokes outright
    expires: float  # unix seconds
    version: int  # 0 for an owed revocation
    seq: int  # 0 for a row copied at the upgrade's boot


class _Snapshot:
    """The Postgres mode's revocations, changed one row at a time: each key's version, the
    outright keys with a count of the keys each lower-cased spelling stands for, the
    cutoffs, and each lapsing key's expiry with a heap of them, so a key leaves at its
    expiry with no read. `seq` is the last revocation seq read into it and `kept` the last
    row its reads returned of each of the last few keys, oldest first (`_read_delta`)."""

    def __init__(self) -> None:
        self.versions: dict[str, int] = {}
        self.outright: set[str] = set()
        self.folded: dict[str, int] = {}
        self.before: dict[str, int] = {}
        self.cut_off: dict[str, int] = {}
        self.lapsing: dict[str, float] = {}
        self.heap: list[tuple[float, str]] = []
        self.seq = 0
        self.kept: list[Revocation] = []
        self.read_at = time.monotonic()

    def apply(self, row: Revocation) -> None:
        """Make `row` its key's state, unless the key holds a later version: a row a read
        brings never undoes a newer one this process wrote."""
        if row.version < self.versions.get(row.key, 0):
            return
        self._drop(row.key)
        if row.expires <= time.time():
            return
        self.versions[row.key] = row.version
        if row.key.startswith(CUTOFF_PREFIX):
            self.cut_off[row.key.removeprefix(CUTOFF_PREFIX)] = row.cutoff or 0
        elif row.cutoff is None:
            self.outright.add(row.key)
            spelling = row.key.lower()
            self.folded[spelling] = self.folded.get(spelling, 0) + 1
        else:
            self.before[row.key] = row.cutoff
        if row.expires < _NEVER:
            self.lapsing[row.key] = row.expires
            heapq.heappush(self.heap, (row.expires, row.key))

    def _drop(self, key: str) -> None:
        self.versions.pop(key, None)
        self.lapsing.pop(key, None)
        if key.startswith(CUTOFF_PREFIX):
            self.cut_off.pop(key.removeprefix(CUTOFF_PREFIX), None)
        elif key in self.outright:
            self.outright.discard(key)
            spelling = key.lower()
            self.folded[spelling] -= 1
            if not self.folded[spelling]:  # no other outright key folds to it
                del self.folded[spelling]
        else:
            self.before.pop(key, None)

    def lapse(self, now: float) -> None:
        """Drop each key whose expiry has passed. A heap entry an apply replaced since is
        skipped: its key's expiry is another."""
        while self.heap and self.heap[0][0] <= now:
            expires, key = heapq.heappop(self.heap)
            if self.lapsing.get(key) == expires:
                self._drop(key)


# Under Postgres, the snapshot each refresh changes in place and each full read replaces.
_pg = _Snapshot()
# This process's writes while a full read is in flight, laid over its snapshot at the
# install; None while none is.
_queued: list[Revocation] | None = None
# One refresh at a time in a process: a full read and a delta applying rows at once would
# lose what the delta applied to the snapshot the full read replaces.
_refreshing: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)
# not a setting: the rows a delta read returns at a time
_DELTA_PAGE = 10_000
# not a setting: the number of keys whose last row a snapshot keeps, to check the next
# delta against
_KEPT = 16


def loaded() -> bool:
    """True once this process holds a revocation snapshot read from its store."""
    return _loaded


def snapshot_age_seconds() -> float:
    """Seconds since this process last read the revocation list; inf before
    the first successful read. /v1/health reports a stale snapshot, because a
    token revoked since then still authenticates here."""
    return time.monotonic() - _loaded_at if _loaded else math.inf


def token_state_fresh(loaded: bool, age_s: float) -> bool:
    """True when state every token check reads would not refuse a token: loaded,
    and no older than `jwt_revocation_max_stale_seconds`."""
    from server.settings import settings

    return loaded and age_s <= float(settings.jwt_revocation_max_stale_seconds)


def token_state_error(loaded: bool, age_s: float, what: str) -> str:
    """Why state every token check reads would refuse a token: not loaded, or
    older than `jwt_revocation_max_stale_seconds`; '' when `token_state_fresh`."""
    from server.settings import settings

    if token_state_fresh(loaded, age_s):
        return ""
    if not loaded:
        return f"{what} not loaded"
    max_stale = float(settings.jwt_revocation_max_stale_seconds)
    return f"{what} {age_s:.0f} s old (> {max_stale:.0f} s)"


def token_state_ready(loaded: bool, age_s: float, what: str) -> readiness.CheckResult:
    """Readiness of state every token check reads (`token_state_error`). Always
    ready with auth off: the assistant reports it for its own answer tokens
    (`server.assistant.app.service.configuration_error`)."""
    from server.settings import settings

    if not settings.auth_actually_required():
        return readiness.CheckResult(True, "auth off")
    error = token_state_error(loaded, age_s, what)
    return readiness.result(not error, error)


def readiness_check() -> readiness.CheckResult:
    return token_state_ready(loaded(), snapshot_age_seconds(), "revocation snapshot")


def org_admin_key(org: str, subject: str) -> str:
    """The key whose cutoff ends `subject`'s org_admin tokens in `org`."""
    return f"{ORG_ADMIN_PREFIX}{org}/{subject}"


def revoked_outright_any_case(subject: str) -> bool:
    """True if `subject` is revoked outright, on its own key or SCIM's, under any
    case: a subject's grants are read case-folded, so a revocation written as
    `Bob` covers `bob`. Sync, hot-path safe."""
    key = subject.lower()
    return key in _revoked_folded or SCIM_PREFIX + key in _revoked_folded


def is_revoked(jti: str, *, issued_at: int | None = None) -> bool:
    """True if `jti` (a jti or a sub) is revoked outright, or revoked for
    tokens issued before a cutoff and `issued_at` (the token's `iat`, unix
    seconds) is before it. A cutoff row never matches a caller that passes
    no `issued_at`. SCIM's revocation of `jti` counts as its own row does.
    Sync, hot-path safe."""
    if not jti:
        return False
    keys = (jti, SCIM_PREFIX + jti)
    if any(key in _revoked_jtis for key in keys):
        return True
    if issued_at is None:
        return False
    cutoff = max(_cut_off.get(jti, 0), *(_revoked_before.get(key, 0) for key in keys))
    return issued_at < cutoff


async def revoked_outright(jti: str) -> bool:
    """`is_revoked` read from loom.revoked_tokens itself, for a check that
    cannot wait for this process's copy to catch up with another's write."""
    from server.core.ch import get_client, own_write_reads

    if is_revoked(jti):
        return True
    if pg.enabled():
        from server.auth import pg_revocation

        return await pg_revocation.revoked_outright([jti, SCIM_PREFIX + jti], jti)
    with own_write_reads():  # written a moment ago, maybe through another replica
        row = await get_client().query_one(
            """
            SELECT 1 FROM loom.revoked_tokens FINAL
            WHERE jti IN {keys:Array(String)} AND expires_at > now() AND issued_before IS NULL
            UNION ALL
            SELECT 1 FROM loom.oauth_state FINAL
            WHERE record_type = 'revocation_owed' AND id = {j:String}
              AND expires_at > toUInt32(now())
            """,
            params={"j": jti, "keys": [jti, SCIM_PREFIX + jti]},
        )
    return row is not None


async def refresh() -> None:
    """Re-read the revocation set from its store and replace the in-memory copy; under
    Postgres, apply what was written since the last read (`_refresh_postgres`)."""
    global _revoked_jtis, _revoked_folded, _revoked_before, _cut_off, _loaded, _loaded_at
    try:
        if pg.enabled():
            await _refresh_postgres()
            return
        rows = await _read_snapshot()
        full: set[str] = set()
        before: dict[str, int] = {}
        operator: dict[str, int] = {}
        versions: dict[str, int] = {}
        for r in rows:
            key, cutoff = str(r["jti"]), _cutoff_seconds(r.get("issued_before"))
            versions[key] = max(versions.get(key, 0), int(r.get("version") or 0))
            if key.startswith(CUTOFF_PREFIX):
                operator[key.removeprefix(CUTOFF_PREFIX)] = cutoff or 0
            elif cutoff is None:
                full.add(key)
            else:
                before[key] = cutoff
        # Writes made here lately, which the read (in flight, or behind) may lack.
        _forget_old()
        for kind, key, cutoff, _, version in _recent:
            stored = CUTOFF_PREFIX + key if kind == "cut_off" else key
            if versions.get(stored, 0) > version:
                continue  # the read holds a newer row for it, which governs
            if kind == "cut_off":
                operator[key] = max(operator.get(key, 0), cutoff or 0)
            elif cutoff is None:
                full.add(key)
                before.pop(key, None)
            else:  # the newest write of its key: it replaces what was there
                full.discard(key)
                before[key] = cutoff
        _revoked_jtis = frozenset(full)
        _revoked_folded = frozenset(key.lower() for key in full)
        _revoked_before, _cut_off = before, operator
        _loaded = True
        _loaded_at = time.monotonic()
    except Exception as e:  # noqa: BLE001 — keep the last revocation set on a store glitch
        log.warning(
            "revocation list fetch failed: %s — keeping last set of %d entries.",
            e,
            len(_revoked_jtis),
        )


async def _read_snapshot() -> list[dict[str, Any]]:
    """Every unexpired revocation and owed revocation: each key, its cutoff and version.
    A session whose revocation could not be written gets a revocation_owed row instead
    (oauth_store.owe_revocation), which stands in for it for 30 days, the longest a session
    revocation lasts."""
    from server.core.ch import get_client

    return await get_client().query_all(
        """
        SELECT jti, issued_before, version FROM loom.revoked_tokens FINAL
        WHERE expires_at > now()
        UNION ALL
        SELECT id AS jti, NULL AS issued_before, toUInt64(0) AS version
        FROM loom.oauth_state FINAL
        WHERE record_type = 'revocation_owed' AND expires_at > toUInt32(now())
        """,
    )


async def _refresh_postgres() -> None:
    """Apply the rows written since the last read, in place. At boot, every
    `jwt_revocation_full_read_seconds`, and whenever those rows cannot be trusted, read
    every revocation into a new snapshot instead, then the rows written since it."""
    global _loaded_at

    loop = asyncio.get_running_loop()
    async with _refreshing.setdefault(loop, asyncio.Lock()):
        _pg.lapse(time.time())
        if _loaded and not _full_read_due() and await _read_delta():
            _loaded_at = time.monotonic()
            return
        await _read_in_full()
        # When these cannot be trusted either, the next refresh finds the same and reads in
        # full again.
        await _read_delta()


def _full_read_due() -> bool:
    from server.settings import settings

    return time.monotonic() - _pg.read_at >= float(settings.jwt_revocation_full_read_seconds)


async def _read_delta() -> bool:
    """Apply the rows past seq `_pg.seq`, a page at a time, each page read from the oldest
    row the snapshot keeps. False when they cannot be trusted, which may show only after
    some pages were applied; the full read that follows replaces them.

    A failover that lost commits moves the counter back, or new writes take the lost seqs.
    So each row a page reads up to the snapshot's seq must be the one kept at that seq, and
    at least one kept row must still be there: it is below every lost seq, so each seq a new
    write took is read. A kept row leaves its seq when its key is written again, or when the
    sweep deletes it (`pg_revocation.swept`); one that left otherwise was lost. Without a
    failover, only every kept row leaving between two reads makes a full read here."""
    from server.auth import pg_revocation

    snap = _pg
    if not snap.kept:
        # No row holds a seq (none written since the copy, or every one swept): a moved
        # counter cannot be checked.
        counter, _ = await pg_revocation.delta(snap.seq, 0)
        return counter == snap.seq
    gone: set[tuple[str, str]] = set()
    while True:
        counter, rows = await pg_revocation.delta(snap.kept[0].seq, _DELTA_PAGE)
        kept = {row.seq: row for row in snap.kept}
        old = [row for row in rows if row.seq <= snap.seq]
        if counter < snap.seq or not old or any(kept.get(row.seq) != row for row in old):
            return False
        # A kept row no longer there must have been swept, or its key be read again past it.
        now = time.time()
        left = [r for r in snap.kept if r not in old]
        gone |= {(r.table, r.key) for r in left if not pg_revocation.swept(r, now)}
        new = rows[len(old) :]
        gone -= {(row.table, row.key) for row in new}
        for row in new:
            snap.apply(row)
        if new:
            snap.seq, snap.kept = new[-1].seq, _last_keys([*snap.kept, *new])
        if len(rows) < _DELTA_PAGE:
            return not gone


def _last_keys(rows: list[Revocation]) -> list[Revocation]:
    """The rows of the last `_KEPT` keys of `rows` (in seq order), each key's last: its
    earlier rows have left their seqs."""
    last: dict[tuple[str, str], Revocation] = {}
    for row in reversed(rows):
        last.setdefault((row.table, row.key), row)
        if len(last) == _KEPT:
            break
    return sorted(last.values(), key=lambda row: row.seq)


async def _read_in_full() -> None:
    """Read every revocation into a new snapshot at one Postgres snapshot, lay over it the
    writes this process made meanwhile, and install it in one step."""
    global _queued, _loaded, _loaded_at
    from server.auth import pg_revocation

    new = _Snapshot()
    _queued = []  # before the read takes its snapshot: a write it lacks is queued
    try:
        new.seq, new.kept = await pg_revocation.full_read(new.apply, _KEPT)
        for row in _queued:
            new.apply(row)
        _install(new)
        _loaded, _loaded_at = True, time.monotonic()
    finally:
        _queued = None


def _install(new: _Snapshot) -> None:
    global _pg, _revoked_jtis, _revoked_folded, _revoked_before, _cut_off
    _pg = new
    _revoked_jtis, _revoked_folded = new.outright, new.folded.keys()
    _revoked_before, _cut_off = new.before, new.cut_off


def _remember_postgres(row: Revocation) -> None:
    """Apply a row this process wrote now, and to a full read in flight when it installs."""
    _pg.apply(row)
    if _queued is not None:
        _queued.append(row)


def _cutoff_seconds(raw: Any) -> int | None:
    """An `issued_before` cell as unix seconds; None for NULL/''."""
    if raw is None or raw == "":
        return None
    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
        return int(dt.timestamp())
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


async def revoke(
    token_id: str,
    *,
    expires_at: datetime | None = None,
    reason: str = "",
    revoked_by: str = "",
    issued_before: datetime | None = None,
) -> dict[str, Any]:
    """Revoke every token whose `jti` OR `sub` equals `token_id` and update
    this process's snapshot so `is_revoked` answers True at once.

    `verify_token` checks both claims against the one `jti` column: pass a
    `jti` to retire exactly one token (every `loom mint-token` / endpoint
    token carries one), or the `sub` for every token minted for a
    principal. `issued_before` narrows a `sub` revocation to the tokens whose
    `iat` is before it — the shape for "the old
    token leaked, the re-mint from an hour ago stays". `expires_at` is when
    the revocation may lapse — the token's own `exp`; None (a token without
    `exp`) keeps the row as long as the table can. Returns the row as
    written. Raises on a store failure (the caller decides how to report it; a
    revocation that did not land must not look landed).
    """
    token_id = str(token_id or "").strip()
    if not token_id:
        raise ValueError("revoke: token_id (a jti or a sub) is required")
    if "\x00" in token_id:  # no subject has one; the prefixed keys are cut_off's and SCIM's
        raise ValueError("revoke: a jti or sub may not contain a NUL character")
    return await _write(
        token_id,
        expires_at=expires_at,
        reason=reason,
        revoked_by=revoked_by,
        issued_before=issued_before,
        reread=False,
    )


async def scim_revoke(
    subject: str,
    *,
    reason: str,
    revoked_by: str,
    issued_before: datetime | None = None,
    reread: bool = True,
) -> dict[str, Any]:
    """Write SCIM's revocation of `subject` under its own key: outright, or with
    `issued_before` only the tokens issued before it. It never lapses, and it
    leaves the subject's own row (an operator's) as it is."""
    return await _write(
        SCIM_PREFIX + subject,
        expires_at=None,
        reason=reason,
        revoked_by=revoked_by,
        issued_before=issued_before,
        reread=reread,
    )


async def _write(
    key: str,
    *,
    expires_at: datetime | None,
    reason: str,
    revoked_by: str,
    issued_before: datetime | None,
    reread: bool,
) -> dict[str, Any]:
    from server.core.ch import get_client

    now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    expires_at = revocation_expiry(expires_at)
    if issued_before is not None and issued_before.tzinfo is not None:
        issued_before = issued_before.astimezone(UTC).replace(tzinfo=None)
    if pg.enabled():
        from server.auth import pg_revocation

        written = await pg_revocation.write(
            key,
            expires_at=expires_at,
            reason=reason or "",
            revoked_by=revoked_by or "",
            issued_before=issued_before,
        )
        remember_row(written)
        if reread:
            await refresh()
        return written
    row: dict[str, Any] = {
        "jti": key,
        "revoked_at": now,
        "expires_at": expires_at,
        "reason": reason or "",
        "revoked_by": revoked_by or "",
        "issued_before": issued_before,
        "version": await _next_version(key),
    }
    await get_client().insert("loom.revoked_tokens", [row])
    remember_row(row)
    if reread:  # a caller writing several re-reads once, after them
        await refresh()
    return row


@asynccontextmanager
async def subject_change(subject: str) -> AsyncIterator[None]:
    """Serialize subject revocations across every writer and replica."""
    from server.core import leases
    from server.core.errors import GrantBusyError

    name = f"subject-revocation:{uuid.uuid5(_LEASE_NAMESPACE, subject)}"
    async with leases.holding(name, ttl_s=60.0, wait_s=10.0) as held:
        if not held:
            raise GrantBusyError("another revocation of this subject is running; retry shortly")
        yield


async def cut_off(
    subject: str, *, issued_before: datetime, reason: str, revoked_by: str
) -> dict[str, Any]:
    """Advance the subject's cutoff, leaving its outright revocation intact."""
    row, _ = await record_cutoff(
        subject, issued_before=issued_before, reason=reason, revoked_by=revoked_by
    )
    return row


async def record_cutoff(
    subject: str, *, issued_before: datetime, reason: str, revoked_by: str
) -> tuple[dict[str, Any], bool]:
    """Advance the cutoff atomically; return its row and whether it already covered the request."""
    from server.core.ch import get_client
    from server.core.datetimes import as_aware_utc

    async with subject_change(subject):
        current = await stored(CUTOFF_PREFIX + subject)
        if current is not None and as_aware_utc(current["issued_before"]) >= issued_before:
            remember_row(current)
            return current, True
        cutoff = issued_before.astimezone(UTC).replace(tzinfo=None)
        if pg.enabled():
            from server.auth import pg_revocation

            written = await pg_revocation.write(
                CUTOFF_PREFIX + subject,
                expires_at=revocation_expiry(None),
                reason=reason,
                revoked_by=revoked_by,
                issued_before=cutoff,
            )
            remember_row(written)
            return written, False
        now = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
        version = await _next_version(CUTOFF_PREFIX + subject)
        row: dict[str, Any] = {
            "jti": CUTOFF_PREFIX + subject,
            "revoked_at": now,
            "expires_at": revocation_expiry(None),
            "reason": reason,
            "revoked_by": revoked_by,
            "issued_before": cutoff,
            "version": version,
        }
        await get_client().insert("loom.revoked_tokens", [row])
        remember_row(row)
        return row, False


async def _next_version(jti: str) -> int:
    from server.core.ch import get_client
    from server.core.versions import next_version

    return await next_version(get_client(), "loom.revoked_tokens", {"jti": jti})


def never_lapses(row: dict[str, Any]) -> bool:
    """Whether a revocation row is kept as long as the table can hold it (one
    written with no expiry), so it outlasts every token it refuses."""
    from server.core.datetimes import as_aware_utc

    expires = as_aware_utc(row["expires_at"])
    return expires is not None and expires >= as_aware_utc(_LATEST_EXPIRY)


async def stored(key: str) -> dict[str, Any] | None:
    """The unexpired revocation row of `key` (a subject's own, or one prefixed
    `CUTOFF_PREFIX` or `SCIM_PREFIX`), read as of every write that landed."""
    from server.core.ch import get_client, own_write_reads

    if pg.enabled():
        from server.auth import pg_revocation

        return await pg_revocation.stored(key)
    with own_write_reads():
        row = await get_client().query_one(
            """
            SELECT jti, revoked_at, expires_at, reason, revoked_by, issued_before, version
            FROM loom.revoked_tokens FINAL
            WHERE jti = {j:String} AND expires_at > now()
            """,
            params={"j": key},
        )
    return None if row is None else dict(row)


def revoked_here(jti: str) -> None:
    """Refuse `jti` in this process now, for a revocation written elsewhere
    (an owed one) that the next snapshot will carry."""
    if pg.enabled():
        # The owed row, which the next delta reads at the same version, brings its expiry.
        _remember_postgres(Revocation("oauth_state", jti, None, _NEVER, 0, 0))
        return
    _apply_locally(jti, None)


def remember_row(row: dict[str, Any]) -> None:
    """Apply a committed or retained row without advancing the full snapshot's age."""
    global _cut_off

    if pg.enabled():
        expires = row["expires_at"]  # naive UTC, as the stored rows read
        _remember_postgres(
            Revocation(
                "revoked_tokens",
                str(row["jti"]),
                _cutoff_seconds(row["issued_before"]),
                expires.replace(tzinfo=UTC).timestamp(),
                int(row["version"]),
                0,
            )
        )
        return
    key = str(row["jti"])
    cutoff = _cutoff_seconds(row["issued_before"])
    version = int(row["version"])
    if key.startswith(CUTOFF_PREFIX):
        subject = key.removeprefix(CUTOFF_PREFIX)
        _cut_off = {**_cut_off, subject: max(_cut_off.get(subject, 0), cutoff or 0)}
        _remember("cut_off", subject, cutoff, version)
    else:
        _apply_locally(key, cutoff, version)


def _apply_locally(key: str, cutoff: int | None, version: int | None = None) -> None:
    """Fold a revocation this process just wrote into its snapshot. The
    periodic re-read can fail, or land on a replica the insert has not
    reached; either way the old snapshot would keep admitting the token
    here until the next refresh. The written row is the newest for its key,
    so here it replaces any earlier state of that key (a refresh lays it back
    for `_RECENT_S`, unless it reads a newer row). `version` is the row's; one
    written elsewhere (an owed one) counts as written now. `loaded()` is left
    as it is: one known row is not a snapshot."""
    global _revoked_jtis, _revoked_folded, _revoked_before
    before = {k: v for k, v in _revoked_before.items() if k != key}
    if cutoff is None:
        _revoked_jtis = _revoked_jtis | {key}
        _revoked_folded = _revoked_folded | {key.lower()}
    else:
        if key in _revoked_jtis:
            _revoked_jtis = _revoked_jtis - {key}
            # another key may fold to the same spelling
            _revoked_folded = frozenset(k.lower() for k in _revoked_jtis)
        before[key] = cutoff
    _revoked_before = before
    _remember("revoke", key, cutoff, version or time.time_ns())


def _remember(kind: str, key: str, cutoff: int | None, version: int) -> None:
    _forget_old()
    _recent.append((kind, key, cutoff, time.monotonic(), version))


def _forget_old() -> None:
    now = time.monotonic()
    _recent[:] = [w for w in _recent if now - w[3] < _RECENT_S]


def kills(cutoff: int | None, issued_at: int) -> bool:
    """Whether a revocation (None: outright, else the cutoff in unix seconds)
    ends a token issued at `issued_at`: the rule the gate, a mint and the token
    list all apply."""
    return cutoff is None or issued_at < cutoff


async def subjects_revoked(subjects: list[str], *, issued_at: int) -> bool:
    """`is_revoked` for any of `subjects`, read from the store in one query:
    a token minting path cannot wait for this process's snapshot to see a
    `revoke-token`."""
    return any(kills(c, issued_at) for c in (await cutoffs(subjects)).values())


async def cutoffs(subjects: list[str], *, permanent: bool = False) -> dict[str, int | None]:
    """Each of `subjects` that is revoked, read from the store as `refresh`
    reads it: None when outright, else the cutoff (unix seconds) a token must
    be issued at or after to live. `permanent` excludes temporary suspensions."""
    found: dict[str, int | None] = {}
    if not subjects:
        return found
    for r in await _read_revocations(_keys_of(subjects)):
        if permanent and not never_lapses(r):
            continue
        key, cutoff = str(r["jti"]), _cutoff_seconds(r.get("issued_before"))
        subject = key.removeprefix(CUTOFF_PREFIX).removeprefix(SCIM_PREFIX)
        if cutoff is None and not key.startswith(CUTOFF_PREFIX):
            found[subject] = None  # its own row or SCIM's, outright
        elif found.get(subject, 0) is not None:
            found[subject] = max(found.get(subject) or 0, cutoff or 0)
    return found


async def scim_revocations(subjects: list[str]) -> dict[str, dict[str, Any]]:
    """SCIM's revocation of each of `subjects` that has one, read from the
    store: its `issued_before` (None when outright), `revoked_by` and
    `revoked_at`."""
    if not subjects:
        return {}
    rows = await _read_revocations(sorted({SCIM_PREFIX + s for s in subjects}))
    return {str(r["jti"]).removeprefix(SCIM_PREFIX): r for r in rows}


def _keys_of(subjects: list[str]) -> list[str]:
    """Every key a revocation of `subjects` is stored under."""
    return sorted({k for s in subjects for k in (s, CUTOFF_PREFIX + s, SCIM_PREFIX + s)})


async def _read_revocations(keys: list[str]) -> list[dict[str, Any]]:
    """The unexpired revocation rows for `keys`, read as of every write that
    landed, on whichever replica the read reaches (Postgres's primary under the
    Postgres authority)."""
    from server.core.ch import get_client, own_write_reads

    if pg.enabled():
        from server.auth import pg_revocation

        return await pg_revocation.rows_of(keys)
    with own_write_reads():
        return await get_client().query_all(
            """
            SELECT jti, issued_before, revoked_by, revoked_at, expires_at
            FROM loom.revoked_tokens FINAL
            WHERE jti IN {keys:Array(String)} AND expires_at > now()
            """,
            params={"keys": keys},
        )


async def list_active(
    subject: str | None = None, *, since: datetime | None = None, limit: int | None = None
) -> list[dict[str, Any]]:
    """The unexpired revocations, newest first; under ClickHouse-only the same rows the
    refresh worker reads every `jwt_revocation_cache_ttl_seconds`, so this read is already
    paid for at that cadence. It grows with the revoked tokens not yet expired and with
    every subject an operator or SCIM cut off, whose row never expires. An operator cutoff's
    row says `kind: cutoff`, SCIM's `kind: scim`, an org admin removal's `kind: org_admin`
    with its `org`, and each names its subject. With `subject`, only the rows of that
    subject (its own, an operator cutoff's, SCIM's and its org admin removals in every org);
    with `since`, only those written since; at most `limit`."""
    rows = await _active_rows(subject, since, limit)
    out = []
    for r in rows:
        key = str(r["jti"])
        if key.startswith(CUTOFF_PREFIX + ORG_ADMIN_PREFIX):
            org, _, subject = key.removeprefix(CUTOFF_PREFIX + ORG_ADMIN_PREFIX).partition("/")
            out.append({**r, "jti": subject, "kind": "org_admin", "org": org})
            continue
        kind = "revocation"
        if key.startswith(CUTOFF_PREFIX):
            kind = "cutoff"
        elif key.startswith(SCIM_PREFIX):
            kind = "scim"
        subject = key.removeprefix(CUTOFF_PREFIX).removeprefix(SCIM_PREFIX)
        out.append({**r, "jti": subject, "kind": kind})
    return out


async def _active_rows(
    subject: str | None, since: datetime | None, limit: int | None
) -> list[dict[str, Any]]:
    """`list_active`'s rows as stored, each `jti` its revocation key."""
    from server.core.ch import get_client

    if pg.enabled():
        from server.auth import pg_revocation

        keys = None if subject is None else _keys_of([subject])
        return await pg_revocation.active(keys, subject, since, limit)
    where = "expires_at > now()"
    params: dict[str, Any] = {}
    if subject is not None:
        # An org admin key is the org, a `/` and the subject, and an org name holds no `/`.
        where += (
            " AND (jti IN {keys:Array(String)} OR (startsWith(jti, {org_admin:String})"
            " AND substring(jti, position(jti, '/') + 1) = {subject:String}))"
        )
        params["keys"] = _keys_of([subject])
        params["org_admin"] = CUTOFF_PREFIX + ORG_ADMIN_PREFIX
        params["subject"] = subject
    if since is not None:
        # clickhouse-connect binds naive datetimes as client-local; pin UTC.
        where += " AND revoked_at >= {since:DateTime64(3)}"
        params["since"] = since if since.tzinfo is not None else since.replace(tzinfo=UTC)
    bound = ""
    if limit is not None:
        bound, params["lim"] = "LIMIT {lim:UInt32}", int(limit)
    return await get_client().query_all(
        f"""
        SELECT jti, revoked_at, expires_at, reason, revoked_by, issued_before
        FROM loom.revoked_tokens FINAL
        WHERE {where}
        ORDER BY revoked_at DESC
        {bound}
        """,
        params=params,
    )


async def load_at_boot() -> None:
    """One refresh at process start so `is_revoked` has a real set from the
    first request. If it fails, tokens are refused as not verifiable until a
    later refresh succeeds."""
    await refresh()


def start_refresh_loop(
    interval_s: float, *, name: str = "loom-revocation-refresh"
) -> asyncio.Task[None]:
    """Refresh this process's snapshot every `interval_s` seconds until the
    task is cancelled. `refresh` swallows the store's errors, so the loop only ends on
    cancellation."""
    period = max(1.0, float(interval_s))

    async def _run() -> None:
        from server.core.ch import set_query_tag

        set_query_tag("revocation.refresh")  # every process runs it, not a worker
        while True:
            await asyncio.sleep(period)
            try:
                await refresh()
            except Exception:  # pragma: no cover — refresh keeps its own guard
                log.exception("revocation refresh loop: unexpected error; continuing")

    return asyncio.get_running_loop().create_task(_run(), name=name)


# -- the copy at the upgrade's boot (`server.core.pg_copy`) --------------------------------


async def _copy_page(ch: Any, after: str | None, limit: int) -> list[dict[str, Any]]:
    """The next `limit` unexpired revocations after the key whose hex is `after`, in key
    order. The cursor is the key's bytes: a key starting with a NUL binds as no string."""
    from server.core.ch import sequential_reads

    with sequential_reads():
        rows: list[dict[str, Any]] = await ch.query_all(
            "SELECT jti, revoked_at, expires_at, reason, revoked_by, issued_before, version, "
            "hex(jti) AS cursor FROM loom.revoked_tokens FINAL "
            "WHERE jti > unhex({after:String}) AND expires_at > now() "
            "ORDER BY jti LIMIT {limit:UInt32}",
            params={"after": after or "", "limit": limit},
        )
    return rows


def _copy_rows(conn: Any, page: Any) -> Any:
    from server.auth import pg_revocation

    return pg_revocation.copy_rows(conn, page)


COPY = pg_copy.Copy(
    name="revoked_tokens",
    source="revoked_tokens",
    page=_copy_page,
    insert=_copy_rows,
    key=lambda r: r["cursor"],
)


async def require_copied() -> None:
    """Under the Postgres authority, raise pg_copy.CopyPending while the upgrade's copy of
    the revocations, or of `loom.oauth_state` (owed revocations, sessions), is pending: a
    command would miss, or write under, a revocation not yet copied. Nothing under
    ClickHouse-only."""
    from server.auth import oauth_store

    if pg.enabled():
        for name in (COPY.name, oauth_store.COPY.name):
            await pg_copy.require_copied(name)
