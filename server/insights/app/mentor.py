"""The store mentors the agent that uses it.

Most ops are callable by name but not listed in the default MCP toolset, and the
guidance an agent has is read before its first call (the primer, the skills) or
after its namespace is already an object store (`namespace.audit`). Nothing else
tells an agent, from what it is actually doing, which plane it is not using.

`mentor_profile(org, namespace, agent, auth=...)` reads (through
`insights.store.mentor`) the agent's operation counts for the window from
`loom.agent_events`, the namespace facts a rule needs (a tracker source, documents,
records, writers, open conflicts, the row shapes the audit already grades), and
for the calling token the repositories `code.repos` lists to it as readable with
the `code.*` calls made in their code namespaces, and evaluates a fixed rule
table: each rule is a hint code, a condition on those counts, a sentence of at
most `HINT_CHARS` naming the situation and the op (as stored; MCP renders each op
for the listing afterwards), and the ops it recommends. The agent's read is
cached per (org, namespace, agent) and the profile as each token is told it under
that token's claims and the host org of its request, both for
`settings.mentor_ttl_seconds` at most; a failed read is None, held briefly, never
raised.

Three channels read it: `context.pack` renders up to three hints as its
`mentor` section; both transports attach one `hint` to a successful
response when a cheap per-call rule fires or a profile hint has not been
shown this session (`call_hint`); `mentor.brief` returns the whole profile
with the evidence per hint. Every hint that reaches a response also reaches
the ledger as `out_hint_code` through `hint_context`, so whether hints are
followed is a query.

A profile hint shown in `MUTE_AFTER_SESSIONS` sessions of the window and followed in none
(`adoption_counts`, the pairs `mentor.brief` reports) is muted: the pack section, the call
hint and the handshake line skip it, `mentor.brief` still lists it, and it returns once the
window holds fewer such sessions.

A profile counts the calls every user made under the agent, and its hints quote
counts from them. So it reaches only a call that reads the
whole namespace. A call narrowed to one user or session gets no `mentor` section
and only the hints fired by its own arguments and result, and its session's
earlier calls for the same user, and none of those that points at an op the read
scope list refuses to a token narrowed to one user or session. Such a token gets
no mentor line at the MCP handshake and is refused `mentor.brief`.

Nothing here writes, refuses or rewrites a call. The rules are the checks a
reviewer would run; when a rule is wrong it is edited, not re-prompted.
"""

from __future__ import annotations

import asyncio
import contextvars
import logging
import time
from collections.abc import Callable
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any

from server.auth import fail_closed, org_host
from server.auth.context import current_auth, org_quota_key
from server.auth.jwt import AuthInfo
from server.core.background import create_deferred_task
from server.core.diagnostics import public_diagnostics
from server.core.errors import BackendUnavailableError
from server.core.single_flight import SingleFlight
from server.core.ttl_cache import RECENT_USE_S, TtlCache
from server.identity.app.request_scope import request_narrowed
from server.identity.domain.read_scope import honours_read_scope
from server.insights.app.mentor_rules import (
    CALL_HINT_OPS,
    CALL_RULES,
    GETS,
    HUGE_VALUE_CHARS,
    LARGE_VALUE_CHARS,
    PACKS,
    RECORDS_MIN_SAME_PREFIX,
    SEARCHES,
    SETS,
    Hint,
    MentorProfile,
    clip_keeping_note,
    coordination_key,
    coordination_sized,
    evaluate_rules,
    fired_on_writes,
    without_listing_note,
)
from server.insights.store import mentor as mentor_store
from server.insights.store.mentor import ProfileReads
from server.memory.domain.excerpt import EXCERPT_LIMIT
from server.memory.domain.namespace_shapes import EPISODIC_BLOB_CHARS
from server.observability import degradations
from server.observability.consumer import INSPECTOR_CONSUMERS, startup_recall
from server.settings import settings

log = logging.getLogger(__name__)

WINDOW_SECONDS_DEFAULT = 7 * 86400
# The pack section: three hints, hard-capped in characters.
PACK_MAX_HINTS = 3
PACK_CHARS = 480
# A profile hint shown in this many sessions of the window and followed in none is muted:
# the call hint, the pack section and the handshake line skip it. `mentor.brief` still lists it.
MUTE_AFTER_SESSIONS = 5
# A failed profile read is remembered this long (bounded by the TTL).
FAILURE_TTL_SECONDS = 300
# The `skipped` label of the repository fact: a profile missing it is kept briefly.
REPOS_FACT = "repos"
# The hint that quotes the `code.*` calls beside the repository count.
CODE_UNUSED = "code_index_unused"

# ---------------------------------------------------------------------------
# Caches
# ---------------------------------------------------------------------------


@dataclass
class _Kept:
    """A cached profile (None: the read failed) and the profile hint codes already shown
    to its agent while it is cached. A profile hint says something about the agent's
    week, so it is said once per agent per profile TTL, not once per session: a bot that
    opens forty short sessions an hour would otherwise read the same sentence forty
    times. Per-call rules stay per session; the pack section stays per session."""

    profile: MentorProfile | None
    shown: set[str]
    # The agent's read the entry was built from.
    read: _AgentRead


@dataclass
class _AgentRead:
    """One agent's read: its calls and its namespace's facts with no code fact and no
    hint (None: the read failed), and the profile hint codes already shown to the agent,
    one set for every token's entry."""

    profile: MentorProfile | None
    shown: set[str]


# (org, namespace, agent, window seconds) -> the agent's read: counts, flags and names
# from the server's configuration, never a memory key or a part of one.
_reads: TtlCache[tuple[str, str, str, int], _AgentRead] = TtlCache(
    lambda: settings.mentor_ttl_seconds, name="insights.mentor_reads", maxsize=4096
)
# The agent's read while it runs: callers that overlap wait for the one read.
_reading: SingleFlight[tuple[str, str, str, int], _AgentRead] = SingleFlight()
# (org, namespace, agent, window seconds, the calling token's claims, None with no
# principal bound, and the host org of its request, '' off an org host) -> the profile as
# that token is told it there: the agent's read, the repositories `code.repos` lists to the
# token as readable, the `code.*` calls made in their namespaces and the hints those fire.
# The listing's gate reads the host org, so a token is counted on each host apart. An
# entry ends with the read it was built from.
_cache: TtlCache[tuple[str, str, str, int, AuthInfo | None, str], _Kept] = TtlCache(
    lambda: settings.mentor_ttl_seconds, name="insights.mentor_profiles", maxsize=8192
)
# (org, namespace, user, session key) -> the per-call channel's state: the codes shown,
# the hints sent and, for at most `SET_KEYS_MAX` keys, how often each was set, counted
# under a digest of the key (`mentor_rules._set_key_digest`). It holds no memory key. The
# first three are the tenant part of the identity the call is filed under, so one session
# id sent by two of them is two states.
_sessions: TtlCache[tuple[str, str, str, str], dict[str, Any]] = TtlCache(
    6 * 3600.0, name="insights.mentor_sessions", maxsize=8192, fresh_s=RECENT_USE_S
)
_inflight: dict[tuple[str, str, str], asyncio.Task[Any]] = {}
# Warm-ups `warm_profile` did not start because `warm_up_limit()` were in flight.
_not_started = 0

# Callers the mentor never speaks to: the dashboard and the assistant toolset, which
# inspect a namespace for a person rather than use it (and whose connection carries none
# of the tools a hint points at).
_SILENT_CALLERS = frozenset(INSPECTOR_CONSUMERS)
# A profile hint rides only the calls its advice is about:
# the graph hint on a knowledge.get or a code.* result is advice about
# something else. Codes absent here ride every `_CARRIES_PROFILE_HINTS` op.
_HINT_CARRIERS: dict[str, tuple[str, ...]] = {
    "facts_graph_unused": ("memory.", "context.", "facts."),
}
# A profile hint rides only a call an agent makes about its work; telemetry,
# billing, grants and listing calls are not the moment for advice.
_CARRIES_PROFILE_HINTS = (
    "memory.",
    "knowledge.",
    "context.",
    "code.",
    "tracker.",
    "run.",
    "working_memory.",
    "facts.",
    "decision.",
    "procedure.",
    "conversation.",
)


def reset_cache() -> None:
    global _not_started
    _cache.clear()
    _reads.clear()
    _sessions.clear()
    _inflight.clear()
    _not_started = 0


def _shown_codes(profile: MentorProfile | None) -> set[str]:
    # A fresh read starts a fresh "already said" set, seeded with the codes the ledger
    # saw this agent shown within the TTL: each uvicorn worker keeps its own set, so a
    # session spread over four workers would read one profile hint four times.
    shown = (profile.facts.get("shown_codes") if profile is not None else None) or ()
    return {str(c) for c in shown}


def _cache_put(
    identity: tuple[str, str, str],
    ttl_s: float,
    value: MentorProfile | None,
    *,
    auth: AuthInfo | None,
    read: _AgentRead,
    window_seconds: int = WINDOW_SECONDS_DEFAULT,
    started: float | None = None,
) -> None:
    """Keep `value` as the profile `auth` is told on the host of the request in hand.
    `read` is the agent's read it was built from, whose `shown` set every token's entry
    of the agent shares."""
    key = (*identity, window_seconds, auth, org_host.current())
    _cache.put(key, _Kept(value, read.shown, read), ttl_s=ttl_s, started=started)


def _kept(
    org: str,
    namespace: str,
    agent: str,
    auth: AuthInfo | None,
    window_seconds: int = WINDOW_SECONDS_DEFAULT,
) -> _Kept | None:
    """The token's entry for the host of the request in hand, while the agent's read it
    was built from is the kept one. The two caches drop entries at their own caps, so an
    entry whose read ended, was dropped or was replaced by a later read ends here: every
    live entry of an agent shares one `shown` set. Asking marks the agent's read as in
    use."""
    key = (str(org), str(namespace), str(agent), window_seconds)
    kept = _cache.get((*key, auth, org_host.current()))
    if kept is None or _reads.get(key) is not kept.read:
        return None
    return kept


def cached_profile(
    org: str, namespace: str, agent: str, *, auth: AuthInfo | None
) -> MentorProfile | None:
    """The live default-window profile as `auth` is told it, if cached; no read
    otherwise."""
    kept = _kept(org, namespace, agent, auth)
    return kept.profile if kept is not None else None


def _ttl() -> int:
    return int(settings.mentor_ttl_seconds)


def profile_read_applies(org: str, namespace: str) -> bool:
    """Whether a profile is read for this scope: the mentor is on (TTL above 0) and the
    org and namespace are set. Nothing reads a profile otherwise."""
    return _ttl() > 0 and bool(org) and bool(namespace)


def _session(org: str, namespace: str, user_id: str, session_key: str) -> dict[str, Any]:
    key = (org, namespace, user_id, session_key)
    st = _sessions.get(key)
    if st is None:
        st = {"shown": set(), "count": 0, "set_counts": {}}
        _sessions.put(key, st)
    return st


# ---------------------------------------------------------------------------
# The profile read
# ---------------------------------------------------------------------------


def _profile_reads(org: str, namespace: str, agent: str, window_seconds: int) -> ProfileReads:
    """The store's statements for one agent's calls over a window, with the operation
    classes and the size limits the rules count by."""
    return ProfileReads(
        org,
        namespace,
        agent,
        window_seconds,
        ops={"sets": SETS, "gets": GETS, "searches": SEARCHES, "packs": PACKS},
        limits={
            "ttl": max(1, _ttl()),
            "large": LARGE_VALUE_CHARS,
            "huge": HUGE_VALUE_CHARS,
            "advisory": int(settings.memory_value_advisory_chars),
            "clip": EXCERPT_LIMIT,
            "episodic_chars": EPISODIC_BLOB_CHARS,
        },
    )


class _Read:
    """One profile read in progress: the store's reads, the facts being
    filled and the steps that failed."""

    def __init__(self, org: str, namespace: str, agent: str, window_seconds: int) -> None:
        self.org, self.namespace = org, namespace
        self.store = _profile_reads(org, namespace, agent, window_seconds)
        self.usage: dict[str, int] = {}
        self.sessions = 0
        self.facts: dict[str, Any] = {}
        self.skipped: list[str] = []

    async def guarded(self, name: str, step: Callable[[], Any]) -> None:
        try:
            await step()
        except Exception as exc:  # noqa: BLE001 — advisory; one failed fact must not sink the rest
            log.warning("mentor %s skipped: %s", name, exc)
            self.skipped.append(f"{name}: {type(exc).__name__}")

    # -- the agent's own calls ------------------------------------------------

    async def usage_by_op(self) -> None:
        self.usage = await self.store.op_counts()
        self.sessions = await self.store.named_sessions()

    async def shown_hints(self) -> None:
        self.facts["shown_codes"] = await self.store.shown_codes()

    async def session_shape(self) -> None:
        r = await self.store.session_openings()
        self.facts["sessions_with_id"] = r["sessions"]
        self.facts["pack_first_sessions"] = r["pack_first"]

    async def outcomes(self) -> None:
        self.facts.update(await self.store.outcomes())

    async def reliance(self) -> None:
        """What the agent said it relied on, and whether its reads answered: a
        chunk id credited is credit landing on a passage instead of the fact,
        and a key no live row answers is credit landing nowhere."""
        self.facts.update(await self.store.credited_keys())
        self.facts.update(await self.store.key_reads())

    async def hot_keys(self) -> None:
        """The counts of the hottest written and read key; neither key is kept."""
        hot = await self.store.hot_keys()
        self.facts["max_sets_one_key"] = hot["max_sets_one_key"]
        self.facts["max_gets_one_key"] = hot["max_gets_one_key"]
        self.facts["hot_keys_same"] = bool(hot["hot_set_key"]) and (
            hot["hot_set_key"] == hot["hot_get_key"]
        )
        # The hot read key's live value. A lease or a pointer is short; a long
        # row read in a loop is a memory recalled by key (a 1.8 KB finding
        # read 75× during a curation pass is not coordination state).
        if hot["hot_get_key"]:
            self.facts["hot_get_key_chars"] = await self.store.live_value_chars(hot["hot_get_key"])

    async def id_prefixes(self) -> None:
        """How many numbered writes share the most common prefix; the prefix is not kept."""
        self.facts["top_prefix_sets"] = (await self.store.top_id_prefix())["top_prefix_sets"]

    # -- the namespace --------------------------------------------------------

    async def namespace_ledger(self) -> None:
        r = await self.store.namespace_ledger()
        self.facts["ns_conflict_ops"] = r["conflict_ops"]
        self.facts["writers"] = r["writers"]

    async def namespace_rows(self) -> None:
        self.facts.update(await self.store.namespace_rows())

    async def documents(self) -> None:
        self.facts["documents"] = await self.store.live_documents()

    async def records(self) -> None:
        self.facts["records"] = await self.store.active_records()

    async def row_shapes(self) -> None:
        # Documents and checkpoints stored as memory rows: THIS agent's rows
        # (the hint goes to the writer, not to whoever asks).
        r = await self.store.row_shapes()
        self.facts["shape_oversized_values"] = r["oversized"]
        self.facts["shape_json_prefix_excerpts"] = r["json_prefix"]
        self.facts["shape_episodic_blobs"] = r["episodic_blobs"]

    def in_process_facts(self) -> None:
        # The tracker org's sources.
        try:
            from server.tracker.domain import sources

            # The sources belong to `tracker_org`; an empty setting matches no org.
            eps = sources.endpoints() if self.org == str(settings.tracker_org) else {}
            names = [n for n in sorted(eps) if sources.credential_configured(n)]
            self.facts["tracker_sources"] = names
        except Exception as exc:  # noqa: BLE001 — optional fact source: named in skipped
            self.skipped.append(f"tracker_sources: {type(exc).__name__}")


def adoption_counts(
    shown: list[dict[str, Any]], later: list[dict[str, Any]], ops_for: dict[str, tuple[str, ...]]
) -> dict[str, list[int]]:
    """Per hint code, [sessions it was shown in, sessions where one of its ops was called
    after it]. `shown` is `hints_shown`, `later` is `last_calls`, `ops_for` maps a code to the
    ops that follow it."""
    last_call = {(str(r["session_id"]), str(r["operation"])): r["last_ts"] for r in later}
    per_code: dict[str, list[int]] = {}
    for r in shown:
        code = str(r["code"])
        sid = str(r["session_id"])
        followed = any(
            (sid, op) in last_call and last_call[(sid, op)] > r["first_ts"]
            for op in ops_for.get(code, ())
        )
        cell = per_code.setdefault(code, [0, 0])
        cell[0] += 1
        cell[1] += 1 if followed else 0
    return per_code


async def _compute(org: str, namespace: str, agent: str, window_seconds: int) -> MentorProfile:
    """The agent's read: its calls and its namespace's facts, the same for every caller.
    It holds no code fact and no hint; `_for_caller` adds both for one token."""
    rd = _Read(org, namespace, agent, window_seconds)
    rd.in_process_facts()
    for name in (
        "usage_by_op",
        "session_shape",
        "outcomes",
        "reliance",
        "hot_keys",
        "id_prefixes",
        "namespace_ledger",
        "namespace_rows",
        "documents",
        "records",
        "row_shapes",
        "shown_hints",
    ):
        await rd.guarded(name, getattr(rd, name))
    return MentorProfile(
        org=org,
        namespace=namespace,
        agent=agent,
        window_seconds=int(window_seconds),
        usage=rd.usage,
        sessions=rd.sessions,
        facts=rd.facts,
        hints=(),
        skipped=tuple(rd.skipped),
    )


async def _read_and_keep(identity: tuple[str, str, str], window_seconds: int) -> _AgentRead:
    """Read the agent and keep the read; a failed one is remembered for
    `FAILURE_TTL_SECONDS` at most. Its statements carry their own tag and the org's
    quota key. Never raises."""
    from server.core.ch import set_query_tag, set_quota_key

    set_query_tag("insights.mentor_read")
    set_quota_key(org_quota_key(identity[0]))
    started = time.monotonic()
    try:
        profile: MentorProfile | None = await _compute(*identity, window_seconds)
    except Exception as exc:  # noqa: BLE001 — advisory; the caller must not fail on it
        log.warning("mentor profile %s/%s/%s failed: %s", *identity, exc)
        profile = None
    life = _ttl() if profile is not None else min(_ttl(), FAILURE_TTL_SECONDS)
    read = _AgentRead(profile, _shown_codes(profile))
    _reads.put((*identity, window_seconds), read, ttl_s=life, started=started)
    return read


async def _agent_read(identity: tuple[str, str, str], window_seconds: int) -> _AgentRead:
    """The agent's read for this window, made once per TTL. Callers that ask while it
    runs wait for the one read, so the entries of an agent's tokens are built from the
    same one. Never raises."""
    key = (*identity, window_seconds)
    read = _reads.get(key)
    if read is not None:
        return read
    # Every token of the agent is told from this read: no caller's context, so no
    # caller's deadline or cut is kept as everyone's answer.
    return await _reading.run(
        key, lambda: _read_and_keep(identity, window_seconds), context=contextvars.Context()
    )


async def _readable_code(auth: AuthInfo | None, org: str) -> tuple[list[str], int] | None:
    """The code namespaces of `org` that `code.repos` lists to this token as readable
    (every entry with no principal bound) and the distinct repositories they hold: nine
    release tiers of one repository are one. None when the listing's answer rests on a
    read that failed, which its gate noted or marked (`fail_closed`): the count is then
    unknown. The note and the mark stay off the caller's request."""
    from server.auth.aliases import aliases_of
    from server.auth.service_accounts import read_sa_creator
    from server.code.app.repos import readable_namespaces
    from server.code.domain.index.repos import configured_repos

    marked = fail_closed.unreadable()
    fail_closed.reset()
    try:
        with degradations.scoped() as noted:
            if auth is not None:
                # The listing reads the token's spellings (its creator's and its own) and,
                # with no creator claim, its account's row in tasks of their own, whose
                # mark does not reach this one. Read here first: a failure raises, and an
                # answer found is kept for the listing.
                for subject in dict.fromkeys((auth.creator or auth.subject, auth.subject)):
                    await aliases_of(org, subject)
                if not auth.creator:
                    await read_sa_creator(org, auth.subject)
            readable = await readable_namespaces(auth, org)
            held = set(readable)
            names = {c.repo for c in configured_repos() if c.org == org and c.namespace in held}
        unread = bool(noted) or fail_closed.unreadable()
    finally:
        fail_closed.reset()
        if marked:
            fail_closed.note_unreadable()
    return None if unread else (readable, len(names))


async def _muted_hints(read: MentorProfile, hints: list[Hint], facts: dict[str, Any]) -> None:
    """The hints of one token's profile shown in at least `MUTE_AFTER_SESSIONS` sessions
    and followed in none (`adoption_counts`), named in `facts`. Such a hint comes back
    once the window has gone quiet."""
    if not hints:
        return
    # The brief declares the bound of the adoption read, and it imports this module.
    from server.insights.app.mentor_brief import ADOPTION_ROW_CAP

    who = (read.org, read.namespace, read.agent, read.window_seconds)
    shown = await mentor_store.hints_shown(*who, cap=ADOPTION_ROW_CAP)
    codes = {h.code for h in hints}
    shown = [r for r in shown if str(r["code"]) in codes]
    if not shown:
        return
    sessions = sorted({str(r["session_id"]) for r in shown})
    later = await mentor_store.last_calls(*who, sessions=sessions)
    counts = adoption_counts(shown, later, {h.code: h.ops for h in hints})
    facts["muted_codes"] = sorted(
        code for code, (n, followed) in counts.items() if n >= MUTE_AFTER_SESSIONS and not followed
    )


async def _for_caller(read: MentorProfile, auth: AuthInfo | None) -> tuple[MentorProfile, bool]:
    """The agent's read as this token is told it, and whether its code facts were
    decided: `repos` and `repo_entries` count what `code.repos` lists to the token as
    readable, `usage` adds the `code.*` calls made over MCP in those code namespaces by
    the subjects the agent called under (such a call fills in no agent, so the agent's
    rows do not hold it; a plugin hook's calls are not the model's and stay out), and the
    rules run on both. A token that reads no code namespace issues no calls statement,
    and a calls statement that failed tells no `CODE_UNUSED`, which quotes its count.
    Of the hints the token is told, `muted_codes` names the muted ones; a failed read of
    them mutes none and is named in `skipped`. The agent's read is shared by every
    token's copy and is never written into."""
    usage, facts, skipped = {**read.usage}, {**read.facts}, list(read.skipped)
    readable: list[str] = []
    calls_read = True
    try:
        counted = await _readable_code(auth, read.org)
        unread = BackendUnavailableError.__name__  # the gate noted a read that failed
    except Exception as exc:  # noqa: BLE001 — advisory; an unread registry leaves the count unknown
        log.warning("mentor %s skipped: %s", REPOS_FACT, exc)
        counted, unread = None, type(exc).__name__
    if counted is None:
        skipped.append(f"{REPOS_FACT}: {unread}")
    else:
        readable, facts["repos"] = counted
        facts["repo_entries"] = len(readable)
    if readable:
        store = _profile_reads(read.org, read.namespace, read.agent, read.window_seconds)
        try:
            # With no principal bound, the calls that carry no subject are the caller's.
            calls = await store.code_calls(readable, no_subject=auth is None)
            for op, n in calls.items():
                usage[op] = usage.get(op, 0) + n
        except Exception as exc:  # noqa: BLE001 — advisory; one failed fact must not sink the rest
            log.warning("mentor code_calls skipped: %s", exc)
            skipped.append(f"code_calls: {type(exc).__name__}")
            calls_read = False
    hints = evaluate_rules(usage, read.sessions, facts, agent=read.agent)
    if not calls_read:
        hints = [h for h in hints if h.code != CODE_UNUSED]
    try:
        await _muted_hints(read, hints, facts)
    except Exception as exc:  # noqa: BLE001 — advisory; one failed fact must not sink the rest
        log.warning("mentor muted_hints skipped: %s", exc)
        skipped.append(f"muted_hints: {type(exc).__name__}")
    told = replace(read, usage=usage, facts=facts, hints=tuple(hints), skipped=tuple(skipped))
    return told, counted is not None and calls_read


async def mentor_profile(
    org: str,
    namespace: str,
    agent: str,
    *,
    auth: AuthInfo | None,
    window_seconds: int = WINDOW_SECONDS_DEFAULT,
) -> MentorProfile | None:
    """The cached profile for this agent and window as `auth` is told it (None: no
    principal is bound, and every repository of the org is counted); None when no
    profile is read (`profile_read_applies`), when the read failed, or while a failure is
    still remembered. `auth` has no default: the handshake binds no request and a
    warm-up outlives its own, so a caller that forgot it would count for everyone. Never
    raises."""
    if not profile_read_applies(org, namespace):
        return None
    agent = str(agent or "-")
    identity = (str(org), str(namespace), agent)
    hit = _kept(*identity, auth, window_seconds)
    if hit is not None:
        return hit.profile
    read = await _agent_read(identity, window_seconds)
    started = time.monotonic()
    profile, decided = None, read.profile is None
    if read.profile is not None:
        try:
            profile, decided = await _for_caller(read.profile, auth)
        except Exception as exc:  # noqa: BLE001 — advisory; the caller must not fail on it
            log.warning("mentor profile %s/%s/%s failed: %s", *identity, exc)
    # The entry is served while the agent's read is the kept one (`_kept`), so it ends
    # with that read; one whose code facts were not decided (the code registry unread, a
    # calls statement that failed) or whose rules failed is short-lived.
    _cache_put(
        identity,
        _ttl() if decided else min(_ttl(), FAILURE_TTL_SECONDS),
        profile,
        window_seconds=window_seconds,
        started=started,
        auth=auth,
        read=read,
    )
    return profile


def warm_up_limit() -> int:
    """Warm-ups in flight at once in this process: an eighth of the pool (8 of the
    default 64), the share the code plane's lead lane takes; 8 when the pool is unbounded.
    A warm-up's reads wait for a pool slot as a request's do. The agent's reads run one
    after another; the listing's directory read for the token sends its policies and
    maintainers statements together, with an alias read on a cache miss, so warm-ups hold
    or wait for at most three slots each."""
    size = int(settings.ch_pool_maxsize)
    return max(1, size // 8) if size > 0 else 8


def warm_profile(org: str, namespace: str, agent: str, *, auth: AuthInfo | None) -> None:
    """Start the read for `auth` in the background when the token has no entry, no read
    of the agent is in flight and fewer than `warm_up_limit()` are; the next call or pack
    of the token reads the result. A read that was not started caches nothing, so a later
    call of the identity starts it. Never blocks the caller."""
    global _not_started
    key = (str(org), str(namespace), str(agent or "-"))
    if (
        not profile_read_applies(org, namespace)
        or _kept(*key, auth) is not None
        or key in _inflight
    ):
        return
    if len(_inflight) >= warm_up_limit():
        _not_started += 1
        log.debug(
            "mentor warm-up not started (%d by this process): %d in flight",
            _not_started,
            len(_inflight),
        )
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return

    async def _run() -> None:
        try:
            await mentor_profile(org, namespace, agent, auth=auth)
        finally:
            _inflight.pop(key, None)

    _inflight[key] = create_deferred_task(_run())


async def _loop_key(evidence: dict[str, Any], reads: ProfileReads) -> str:
    """The key a brief names for a `coordination_loop` hint, under what the rule fires
    on: a read key only while its live value is short, a length read for that key."""
    key = coordination_key(evidence, await reads.hot_keys())
    if not key or fired_on_writes(evidence):
        return key
    return key if coordination_sized(await reads.live_value_chars(key)) else ""


async def named_keys(profile: MentorProfile) -> dict[str, dict[str, str]]:
    """What `mentor.brief` adds to the evidence of the two hints that are about one key
    or one key prefix, by hint code: read from the ledger for this brief, never kept."""
    reads = _profile_reads(profile.org, profile.namespace, profile.agent, profile.window_seconds)
    named: dict[str, dict[str, str]] = {}
    loop = profile.hint("coordination_loop")
    if loop is not None and (key := await _loop_key(loop.evidence, reads)):
        named["coordination_loop"] = {"key": key}
    if profile.hint("records_for_identities") is not None:
        top = await reads.top_id_prefix()
        if top["top_prefix"] and top["top_prefix_sets"] >= RECORDS_MIN_SAME_PREFIX:
            named["records_for_identities"] = {"top_prefix": top["top_prefix"]}
    return named


# ---------------------------------------------------------------------------
# The rules
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Rendering
# ---------------------------------------------------------------------------


# Names each op in a hint as the caller's MCP listing does; the MCP transport sets
# it around a tool call, and over HTTP a hint reads as stored.
hint_namer: ContextVar[Callable[[str], str] | None] = ContextVar("loom_hint_namer", default=None)


def named_for_caller(text: str) -> str:
    namer = hint_namer.get()
    return namer(text) if namer else text


def unmuted_hints(profile: MentorProfile) -> list[Hint]:
    """The profile's hints that delivery may still send: not muted (`MUTE_AFTER_SESSIONS`)."""
    muted = profile.facts.get("muted_codes") or ()
    return [h for h in profile.hints if h.code not in muted]


def pack_section(
    profile: MentorProfile | None, *, cap: int = PACK_CHARS, max_hints: int = PACK_MAX_HINTS
) -> tuple[str, list[str]]:
    """The `mentor` block of context.pack and the codes of the hints it holds: up to
    `max_hints` hints that are not muted, hard capped; "" and no code when nothing fires.
    The tail names mentor.brief."""
    hints = (unmuted_hints(profile) if profile is not None else [])[:max_hints]
    if not hints:
        return "", []
    # Over MCP the section is rendered whole, so each op is marked once; a hint's
    # core-listing note is dropped, since the namer marks the op.
    namer = hint_namer.get()
    items = [f"{h.code}: {without_listing_note(h.text) if namer else h.text}" for h in hints]
    # Each hint already names its op; the tail points at the evidence behind them.
    tail = "mentor.brief has the evidence"
    while True:
        body = "Loom mentor — " + " · ".join([*items, tail])
        if namer:
            body = namer(body)
        if len(body) <= cap or len(items) <= 1:
            break
        items.pop()
    return body[:cap], [h.code for h in hints[: len(items)]]


def top_hint_line(org: str, namespace: str, agent: str, *, auth: AuthInfo | None) -> str:
    """One line for the MCP handshake when the profile `auth` is told is already cached
    (never a read on `initialize`); "" otherwise."""
    p = cached_profile(org, namespace, agent, auth=auth)
    hints = unmuted_hints(p) if p is not None else []
    if not hints:
        return ""
    h = hints[0]
    # the hint text comes last, so its note still ends the line
    return f"**Loom mentor:** `mentor.brief` has the evidence for `{h.code}`: {h.text}"


# ---------------------------------------------------------------------------
# Value and query shapes (the call's own text, never stored)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# The per-call channel
# ---------------------------------------------------------------------------


def _max_per_session() -> int:
    return int(settings.mentor_max_hints_per_session)


def _narrowed_may_follow(code: str) -> bool:
    """Whether no op the per-call hint `code` points at is refused to a token narrowed
    to one user or session. A code the table does not name counts as refused."""
    ops = CALL_HINT_OPS.get(code)
    return ops is not None and all(honours_read_scope(op) for op in ops)


def call_hint(
    op_name: str,
    arguments: dict[str, Any],
    result: Any,
    *,
    session_key: str,
    org: str,
    namespace: str,
    agent: str,
    user_id: str = "-",
) -> tuple[str, str] | None:
    """(code, text) for this successful call, or None. One hint per call,
    each code at most once per session, at most `mentor_max_hints_per_session`
    per session, a session's state held in the org and namespace of the call
    and for the user it is filed under (`user_id`, "-" for a call that names
    none); a profile hint at most once per agent per profile TTL, and only on
    a call about the agent's work. A call narrowed to one user or session
    (`request_narrowed`) is handed no profile: no profile hint, no profile fact
    for a per-call rule, and no profile read is started for it. Such a call is
    told no per-call hint that points at an op refused to a token narrowed to
    one user or session (`_narrowed_may_follow`); the next rule that fires
    takes its turn. Cheap: the call's own arguments and result, plus the
    calling token's cached profile — never a read. Never raises."""
    try:
        if not public_diagnostics():
            return None
        if not profile_read_applies(org, namespace):
            return None
        if agent in _SILENT_CALLERS or str(arguments.get("consumer") or "") in _SILENT_CALLERS:
            return None
        # The startup recall keeps only its rendered pack: a hint on it would be marked
        # shown and never reach the agent.
        if startup_recall():
            return None
        st = _session(org, namespace, user_id, session_key or f"{org}/{namespace}/{agent}")
        res = (
            result.model_dump()
            if hasattr(result, "model_dump")
            else (result if isinstance(result, dict) else {})
        )
        # A profile counts every user's calls under the agent: a narrowed call reads none.
        narrowed = request_narrowed()
        auth = current_auth()
        kept = None if narrowed else _kept(org, namespace, agent, auth)
        profile = kept.profile if kept is not None else None
        said = kept.shown if kept is not None else set()
        if profile is None and not narrowed:
            warm_profile(org, namespace, agent, auth=auth)
        facts = profile.facts if profile is not None else {}
        candidate: tuple[str, str] | None = None
        for rule in CALL_RULES:
            candidate = rule(op_name, arguments, res, facts, st)
            if candidate is not None and narrowed and not _narrowed_may_follow(candidate[0]):
                candidate = None
            if candidate is not None:
                break
        if candidate is None and profile is not None and op_name.startswith(_CARRIES_PROFILE_HINTS):
            for h in unmuted_hints(profile):
                if h.code in st["shown"] or h.code in said:
                    continue
                if not op_name.startswith(_HINT_CARRIERS.get(h.code, _CARRIES_PROFILE_HINTS)):
                    continue
                candidate = (h.code, h.text)
                break
        if candidate is None:
            return None
        code, text = candidate
        if code in st["shown"] or st["count"] >= _max_per_session():
            return None
        st["shown"].add(code)
        st["count"] += 1
        if profile is not None and profile.hint(code) is not None:
            said.add(code)
        return code, clip_keeping_note(text)
    except Exception as exc:  # noqa: BLE001 — advice never fails a call
        log.debug("mentor call_hint failed for %s: %s", op_name, exc)
        return None


def session_key_for(mcp_session_id: str, arguments: dict[str, Any]) -> str:
    sid = str(mcp_session_id or arguments.get("session_id") or "")
    if sid and sid != "-":
        return sid
    return (
        f"{arguments.get('org', '')}/{arguments.get('namespace', '')}/{arguments.get('agent', '')}"
    )


__all__ = [
    "call_hint",
    "adoption_counts",
    "cached_profile",
    "mentor_profile",
    "hint_namer",
    "named_for_caller",
    "named_keys",
    "pack_section",
    "reset_cache",
    "session_key_for",
    "top_hint_line",
    "unmuted_hints",
    "warm_profile",
]
