"""A call narrowed to one user or session is told only the mentor hints its own arguments
and result fire, and none of those that points at an operation refused to a token
narrowed to one user or session. A profile counts the calls every user made under the
agent, and its hints quote counts from them, so a profile reaches only a call that reads
the whole namespace: as a response's hint, as the `mentor` section of `context.pack` and
as the mentor line of the MCP handshake.

Narrowed is the request's read scope: a token pinned with `read_user_id`, a token whose
`read_scope` claim is `own_user` or `own_session`, a request that narrows itself with
`read_scope`, and a scope that does not resolve. The handshake serves no request, so
there the token alone decides.

The first cases run the real router, MCP dispatch and role gate up to stub handlers
(`tests.unit.test_op_transport_contract`); the others call the transports' mentor
helpers, the pack's producer and the handshake's line. No ClickHouse."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from typing import Any

import pytest
from fastapi import Response

import tests.unit.test_op_transport_contract as contract
from server.auth.jwt import AuthInfo
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    ReadFilters,
    honours_read_scope,
    read_filters_bound,
)
from server.insights.app import mentor as m
from server.insights.app import mentor_rules
from server.memory.api.models_context import ContextPackInput
from server.memory.app import context_pack
from server.observability import ledger
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import http, mcp_op, mcp_outcome, mcp_primer, mcp_tools
from tests.unit.mentor_seed import seed_profile
from tests.unit.principals import acting_as, principal

_HERE = {"org": "o", "namespace": "ns", "agent": "a"}
_AGENT = ("o", "ns", "a")
_OWN_USER = ReadFilters(scope="own_user", user_id="user-a", session_id=None)
_OWN_SESSION = ReadFilters(scope="own_session", user_id="user-a", session_id="s1")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    m.reset_cache()
    monkeypatch.setattr(settings, "mentor_ttl_seconds", 3600, raising=False)
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 6, raising=False)
    yield
    m.reset_cache()
    ledger.set_hint_context("")


# --- profiles ------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class _Told:
    """One kind of value a profile hint quotes: the counts and facts that fire the rule
    `code`, and the text of the value in the rule's sentence."""

    code: str
    quoted: str
    usage: dict[str, int]
    sessions: int
    facts: dict[str, Any]


_KEY = _Told(
    "coordination_loop",
    "one key was written 12",
    {"memory.set": 12},
    1,
    {"max_sets_one_key": 12},
)
_VALUES = {
    "one_key": _KEY,
    "one_prefix": _Told(
        "records_for_identities",
        "30 of them under one prefix",
        {"memory.set": 30},
        1,
        {"id_keyed_sets": 30, "top_prefix_sets": 30},
    ),
    "count": _Told("writes_never_read", "43 writes", {"memory.set": 43}, 3, {}),
    "repository_count": _Told(
        "code_index_unused",
        "1 indexed repo and 0 code.* calls",
        {"memory.set": 43},
        1,
        {"repos": 1},
    ),
}


def _profile(
    told: _Told | None = None,
    *,
    facts: dict[str, Any] | None = None,
    org: str = "o",
    namespace: str = "ns",
    agent: str = "a",
) -> mentor_rules.MentorProfile:
    """A profile of `agent`: the one hint the rule table itself writes for `told`, or
    no hint and these `facts`."""
    hints: list[mentor_rules.Hint] = []
    if told is not None:
        fired = mentor_rules.evaluate_rules(told.usage, told.sessions, told.facts, agent=agent)
        hints = [h for h in fired if h.code == told.code]
        assert len(hints) == 1 and told.quoted in hints[0].text, fired
    return mentor_rules.MentorProfile(
        org=org,
        namespace=namespace,
        agent=agent,
        window_seconds=m.WINDOW_SECONDS_DEFAULT,
        usage=told.usage if told is not None else {"memory.set": 10},
        sessions=told.sessions if told is not None else 3,
        facts=dict(told.facts if told is not None else facts or {}),
        hints=tuple(hints),
    )


def _cache(
    profile: mentor_rules.MentorProfile, *, unbound: mentor_rules.MentorProfile | None = None
) -> None:
    """Cache `profile` under the claims of each token this module acts as, narrowed ones
    included, so the call's read scope alone decides what it is told: one entry a token,
    each built from one read of the agent, which holds the one set of said codes. The
    caller with no principal is told `unbound` where the case gives one."""
    agent = (profile.org, profile.namespace, profile.agent)
    tokens = (
        _token(),
        _token(read_user_id="user-a"),
        _token(read_scope="own_user"),
        _token(read_scope="own_session"),
        *_GATE_TOKENS.values(),
    )
    read = seed_profile(agent, 10**12, profile, callers=tokens)
    m._cache_put(agent, 10**12, unbound or profile, auth=None, read=read)


def _said(org: str = "o", namespace: str = "ns", agent: str = "a") -> set[str]:
    """The profile hint codes marked said for the agent whose profile is cached."""
    kept = m._kept(org, namespace, agent, None)
    assert kept is not None
    return kept.shown


# --- callers -------------------------------------------------------------------------

_NARROWED = (
    "pinned_token",
    "own_user_token_with_its_scope_bound",
    "own_user_scope_bound_with_no_token",
    "own_user_token_naming_no_user",
    "own_session_token_with_its_scope_bound",
    "own_session_token_naming_no_session",
)
_WHOLE_NAMESPACE = ("namespace_wide_token", "no_auth")


def _token(**claims: Any) -> AuthInfo:
    return principal(org="o", namespaces=("ns",), **claims)


@contextmanager
def _caller(kind: str) -> Iterator[None]:
    """The request context of one caller: its token, and the read scope a transport
    bound for it where the case has one."""
    if kind == "pinned_token":
        with acting_as(_token(read_user_id="user-a")):
            yield
    elif kind == "own_user_token_with_its_scope_bound":
        auth = _token(read_scope="own_user")
        with acting_as(auth), read_filters_bound(auth, _OWN_USER):
            yield
    elif kind == "own_user_scope_bound_with_no_token":
        with read_filters_bound(None, _OWN_USER):
            yield
    elif kind == "own_user_token_naming_no_user":
        # The scope does not resolve: such a token reads nothing until a user is named.
        with acting_as(_token(read_scope="own_user")):
            yield
    elif kind == "own_session_token_with_its_scope_bound":
        auth = _token(read_scope="own_session")
        with acting_as(auth), read_filters_bound(auth, _OWN_SESSION):
            yield
    elif kind == "own_session_token_naming_no_session":
        # The scope does not resolve: such a token reads nothing until a session is named.
        with acting_as(_token(read_scope="own_session")):
            yield
    elif kind == "namespace_wide_token":
        with acting_as(_token()):
            yield
    else:
        assert kind == "no_auth", kind
        yield


def _told(
    transport: str, op_name: str, body: dict[str, Any], result: dict[str, Any], session: str = "s1"
) -> tuple[str, str] | None:
    """The hint a call of `op_name` is told over `transport` under the session id
    `session`: the MCP session's id, or the HTTP body's `session_id`."""
    if transport == "mcp":
        return mcp_outcome._mentor_hint(
            op_name, body, result, session, mcp_tools.mentor_namer(None)
        )
    resp = Response()
    http._mentor_headers(OPERATIONS_BY_NAME[op_name], {**body, "session_id": session}, result, resp)
    code = resp.headers.get("X-Loom-Hint-Code")
    return (code, resp.headers["X-Loom-Hint"]) if code else None


_transports = pytest.mark.parametrize("transport", ["http", "mcp"])
_narrowed = pytest.mark.parametrize("caller", _NARROWED)
_whole_namespace = pytest.mark.parametrize("caller", _WHOLE_NAMESPACE)


# --- through the router, the MCP dispatch and the role gate -------------------------

_PINNED = dataclasses.replace(
    contract._principal(Role.WRITER), subject="pinned-to-user-a", read_user_id="user-a"
)
_OWN_USER_CLAIM = dataclasses.replace(
    contract._principal(Role.WRITER), subject="reads-its-own-user", read_scope="own_user"
)
_OWN_SESSION_CLAIM = dataclasses.replace(
    contract._principal(Role.WRITER), subject="reads-its-own-session", read_scope="own_session"
)
_GATE_TOKENS = {
    "tok-pinned-to-user-a": _PINNED,
    "tok-reads-its-own-user": _OWN_USER_CLAIM,
    "tok-reads-its-own-session": _OWN_SESSION_CLAIM,
    "tok-whole-namespace": contract._principal(Role.WRITER),
}
# token, op, what the body adds to the op's required fields
_NARROWED_AT_THE_GATE = {
    "pinned_token": ("tok-pinned-to-user-a", "memory.list", {}),
    "own_user_token_naming_its_user": (
        "tok-reads-its-own-user",
        "memory.list",
        {"user_id": "user-a"},
    ),
    "request_that_narrows_itself": (
        "tok-whole-namespace",
        "context.pack",
        {"read_scope": "own_user", "user_id": "user-a"},
    ),
    "request_that_narrows_itself_to_one_session": (
        "tok-whole-namespace",
        "context.pack",
        {"read_scope": "own_session", "user_id": "user-a", "session_id": "s1"},
    ),
}
_WHOLE_AT_THE_GATE = {
    "naming_no_user": ("tok-whole-namespace", "memory.list", {}),
    "naming_a_user": ("tok-whole-namespace", "memory.list", {"user_id": "user-a"}),
}


@pytest.fixture(scope="module")
def _served() -> Iterator[contract._Env]:
    """One router and MCP dispatch for the module. Its `memory.set` stub answers every
    write as a duplicate of another row."""
    with pytest.MonkeyPatch.context() as mp:
        served = contract._patched_app(mp, answers={"memory.set": _FIRES["set_duplicate"][2]})
        app_env = next(served)
        for token, auth in _GATE_TOKENS.items():
            mp.setitem(contract._TOKENS, token, auth)
        yield app_env
        served.close()


def _sent(
    app_env: contract._Env, transport: str, token: str, op_name: str, more: dict[str, Any]
) -> str:
    """Everything a served call sends its caller: the HTTP headers and body, or the MCP
    result."""
    op = OPERATIONS_BY_NAME[op_name]
    body = {**contract._body(op), **more}
    if transport == "http":
        answer = contract._post(app_env, op, body, f"Bearer {token}")
        assert answer.status_code == 200, answer.text
        return json.dumps(dict(answer.headers)) + answer.text
    out = contract._mcp(op, body, _GATE_TOKENS[token])
    assert out["result"]["isError"] is False, out
    return json.dumps(out)


# What the caller with no principal is told of the served agent: another hint than the
# tokens', so a served call shows whose entry it read.
_UNBOUND = _VALUES["count"]


def _cache_the_served_agents_profile() -> tuple[str, str, str]:
    served = (contract.ORG, contract.NAMESPACE, "probe")
    where = {"org": served[0], "namespace": served[1], "agent": served[2]}
    _cache(_profile(_KEY, **where), unbound=_profile(_UNBOUND, **where))
    return served


@_transports
@pytest.mark.parametrize("case", sorted(_NARROWED_AT_THE_GATE))
def test_a_served_call_narrowed_to_one_user_or_session_is_sent_no_hint_of_the_agents_profile(
    _served: contract._Env, transport: str, case: str
) -> None:
    served = _cache_the_served_agents_profile()
    sent = _sent(_served, transport, *_NARROWED_AT_THE_GATE[case])
    for told in (_KEY, _UNBOUND):
        assert told.quoted not in sent and told.code not in sent, sent
    assert _said(*served) == set()


@_transports
@pytest.mark.parametrize("case", sorted(_WHOLE_AT_THE_GATE))
def test_a_served_call_that_reads_the_whole_namespace_is_sent_the_profiles_hint(
    _served: contract._Env, transport: str, case: str
) -> None:
    """A `user_id` in the body of a namespace-wide token names the user a row is filed
    under; it does not narrow the read."""
    served = _cache_the_served_agents_profile()
    sent = _sent(_served, transport, *_WHOLE_AT_THE_GATE[case])
    assert _KEY.quoted in sent and _KEY.code in sent, sent
    # The entry read is the token's, not the one kept for a caller with no principal.
    assert _UNBOUND.quoted not in sent and _UNBOUND.code not in sent, sent
    assert _said(*served) == {_KEY.code}


# --- the per-call channel: what a profile hint quotes -------------------------------


@_transports
@_narrowed
@pytest.mark.parametrize("value", sorted(_VALUES))
def test_a_narrowed_call_is_told_no_profile_hint_and_marks_none_said(
    transport: str, caller: str, value: str
) -> None:
    """Whatever the hint quotes (the writes of one key, the writes under one prefix,
    another count, the count of indexed repositories), the call is told nothing, its
    ledger row names no hint code and the hint stays unsaid for the agent."""
    _cache(_profile(_VALUES[value]))
    with _caller(caller):
        told = _told(transport, "memory.list", _HERE, {"items": []})
        published = ledger.current_hint_code()
    assert (told, published, _said()) == (None, "", set())


@_transports
@_whole_namespace
@pytest.mark.parametrize("value", sorted(_VALUES))
def test_a_call_that_reads_the_whole_namespace_is_told_the_profile_hint(
    transport: str, caller: str, value: str
) -> None:
    quoting = _VALUES[value]
    _cache(_profile(quoting))
    with _caller(caller):
        told = _told(transport, "memory.list", _HERE, {"items": []})
        published = ledger.current_hint_code()
    assert told is not None and told[0] == quoting.code and quoting.quoted in told[1], told
    assert (published, _said()) == (quoting.code, {quoting.code})


# --- the per-call rules read no profile fact for a narrowed call -------------------

# Three frame lines under an exception head.
_TRACE = (
    "Traceback (most recent call last):\n"
    '  File "app/jobs.py", line 41, in run\n'
    '  File "app/store.py", line 12, in load\n'
    '  File "app/rows.py", line 7, in window\n'
    "KeyError: 'window'\n"
)
_PLANES = {"repos": 2, "documents": 7, "tracker_sources": ["qa"]}


def _call(op: str, args: dict[str, Any], result: dict[str, Any]) -> tuple[str, str] | None:
    return m.call_hint(op, args, result, session_key="s1", **_HERE)


@pytest.mark.parametrize("facts", [_PLANES, {"documents": 7}], ids=["every_plane", "documents"])
@pytest.mark.parametrize("query", ["why did we pick postgres", "StorageSharedMergeTree::merge"])
def test_a_narrowed_search_that_abstains_is_told_nothing(facts: dict[str, Any], query: str) -> None:
    """`search_abstain_code`, `search_abstain_knowledge` and `search_identifier_query`
    name a plane the profile says the namespace has, and one quotes its document count."""
    _cache(_profile(facts=facts))
    with _caller("pinned_token"):
        assert _call("memory.search", {"query": query}, {"abstain": True, "hits": []}) is None


@pytest.mark.parametrize(
    ("facts", "query", "code", "quoted"),
    [
        (_PLANES, "why did we pick postgres", "search_abstain_code", "code.search"),
        ({"documents": 7}, "why did we pick postgres", "search_abstain_knowledge", "7 documents"),
        (_PLANES, "StorageSharedMergeTree::merge", "search_identifier_query", "code.symbol"),
    ],
)
def test_a_whole_namespace_search_that_abstains_is_pointed_at_the_plane_the_namespace_has(
    facts: dict[str, Any], query: str, code: str, quoted: str
) -> None:
    _cache(_profile(facts=facts))
    with _caller("namespace_wide_token"):
        hint = _call("memory.search", {"query": query}, {"abstain": True, "hits": []})
    assert hint is not None and hint[0] == code and quoted in hint[1], hint


@pytest.mark.parametrize(
    ("caller", "named"), [("pinned_token", None), ("namespace_wide_token", "code.trace")]
)
def test_a_stack_trace_written_as_a_memory_is_pointed_at_a_plane_of_the_whole_namespace_or_at_none(
    caller: str, named: str | None
) -> None:
    """A narrowed write is handed no plane of the namespace, and the rule's sentence
    without one names `context.offload`, which a token narrowed to one user or session is
    refused: it is told nothing."""
    _cache(_profile(facts=_PLANES))
    with _caller(caller):
        hint = _call("memory.set", {"memory_key": "crash/1", "value": _TRACE}, {"memory_id": "1"})
    if named is None:
        assert hint is None
        return
    assert hint is not None and hint[0] == "set_stack_trace", hint
    assert named in hint[1] and "context.offload" not in hint[1], hint


@pytest.mark.parametrize(
    ("caller", "named"), [("pinned_token", None), ("namespace_wide_token", "tracker.item")]
)
def test_an_issue_number_in_a_write_is_pointed_at_the_tracker_of_the_whole_namespace_or_at_none(
    caller: str, named: str | None
) -> None:
    """A narrowed write is handed no tracker source, and the rule's sentence without one
    names `memory_schema.register` and `memory.record.write`, which a token narrowed to
    one user or session is refused: it is told nothing."""
    _cache(_profile(facts=_PLANES))
    args = {"memory_key": "note", "value": "CI is red on #12345"}
    with _caller(caller):
        hint = _call("memory.set", args, {"memory_id": "1"})
    if named is None:
        assert hint is None
        return
    assert hint is not None and hint[0] == "set_issue_reference", hint
    assert named in hint[1] and "memory_schema.register" not in hint[1], hint


# --- the per-call rules that read the call alone keep speaking ---------------------


@_transports
@pytest.mark.parametrize("cached", [True, False], ids=["profile_cached", "nothing_cached"])
def test_a_narrowed_get_that_misses_is_told_get_miss(transport: str, cached: bool) -> None:
    if cached:
        _cache(_profile(_KEY))
    with _caller("pinned_token"):
        hint = _told(transport, "memory.get", {**_HERE, "memory_key": "mine"}, {"found": False})
        published = ledger.current_hint_code()
    assert hint is not None and hint[0] == "get_miss" and published == "get_miss", hint
    assert _KEY.quoted not in hint[1]


@_transports
def test_a_narrowed_callers_fifth_set_of_its_own_key_is_told_set_churn(transport: str) -> None:
    """The count is the caller's own: its session state is held under the user its token
    is pinned to."""
    _cache(_profile(_KEY))
    mine = {**_HERE, "memory_key": "mine", "value": "v"}
    with _caller("pinned_token"):
        sets = [_told(transport, "memory.set", mine, {"memory_id": "1"}) for _ in range(5)]
    assert sets[:4] == [None] * 4
    assert sets[4] is not None and sets[4][0] == "set_churn", sets
    assert "'mine' was set 5 times" in sets[4][1]
    state = m._sessions.get(("o", "ns", "user-a", "s1"))
    assert state is not None and len(m._sessions) == 1
    assert state["set_counts"] == {mentor_rules._set_key_digest("mine"): 5}


# --- a narrowed call is told no hint that points at an operation refused to it -------
#
# The ops that count as following a per-call hint are `mentor_rules.CALL_HINT_OPS`; the
# ops served to a token narrowed to one user or session are `honours_read_scope`.

# code -> a call that fires its rule with no profile fact: the op, its arguments, its
# result, and how many such calls it takes
_FIRES: dict[str, tuple[str, dict[str, Any], dict[str, Any], int]] = {
    "get_miss": ("memory.get", {"memory_key": "mine"}, {"found": False}, 1),
    "set_churn": ("memory.set", {"memory_key": "mine", "value": "v"}, {"memory_id": "1"}, 5),
    "set_large_value": (
        "memory.set",
        {"memory_key": "doc", "value": "x" * 5000},
        {"memory_id": "1"},
        1,
    ),
    "set_stack_trace": (
        "memory.set",
        {"memory_key": "crash/1", "value": _TRACE},
        {"memory_id": "1"},
        1,
    ),
    "set_issue_reference": (
        "memory.set",
        {"memory_key": "note", "value": "CI is red on #12345"},
        {"memory_id": "1"},
        1,
    ),
    "set_duplicate": (
        "memory.set",
        {"memory_key": "note", "value": "v"},
        {"memory_id": "1", "duplicate_of": "2"},
        1,
    ),
}
# The per-call codes no narrowed call fires. A code is fired in `_FIRES`, whose case
# checks the operations its sentence names, or is named here with its reason.
_NOT_FIRED_BY_A_NARROWED_CALL = {
    # their rules fire on a profile fact (the indexed repositories, the documents), and a
    # narrowed call is handed none
    "search_abstain_code",
    "search_abstain_knowledge",
    "search_identifier_query",
    # its rule fires on `run.get`, which the read scope list refuses to a token narrowed
    # to one user or session
    "run_over_budget",
}
# The hints that point at an operation refused to a narrowed token, and one such
# operation each sentence names with no profile fact.
_POINTS_AT_A_REFUSED_OP = {
    "set_duplicate": "memory.link",
    "set_issue_reference": "memory_schema.register",
    "set_stack_trace": "context.offload",
}
_refused = pytest.mark.parametrize("code", sorted(_POINTS_AT_A_REFUSED_OP))
# token, what the body adds to the required fields of `memory.set`
_NARROWED_WRITERS: dict[str, tuple[str, dict[str, str]]] = {
    "pinned_token": ("tok-pinned-to-user-a", {}),
    "own_user_token_naming_its_user": ("tok-reads-its-own-user", {"user_id": "user-a"}),
    "own_session_token_naming_its_user_and_session": (
        "tok-reads-its-own-session",
        {"user_id": "user-a", "session_id": "s1"},
    ),
}


def _ops_named(text: str) -> set[str]:
    """The registered operations `text` names."""
    return set(re.findall(rf"\b{mcp_op.OP_MENTION}\b", text)) & set(OPERATIONS_BY_NAME)


def _fired(code: str) -> tuple[str, str] | None:
    """What the call that fires `code`'s rule is told."""
    op, args, result, times = _FIRES[code]
    return [_call(op, args, result) for _ in range(times)][-1]


@_transports
@_refused
@pytest.mark.parametrize("case", sorted(_NARROWED_WRITERS))
def test_a_served_write_narrowed_to_one_user_or_session_is_sent_no_hint_at_a_refused_operation(
    _served: contract._Env, transport: str, case: str, code: str
) -> None:
    token, more = _NARROWED_WRITERS[case]
    sent = _sent(_served, transport, token, "memory.set", {**more, **_FIRES[code][1]})
    assert code not in sent and _POINTS_AT_A_REFUSED_OP[code] not in sent, sent


@_transports
@_refused
def test_a_served_write_that_reads_the_whole_namespace_is_sent_the_hint(
    _served: contract._Env, transport: str, code: str
) -> None:
    _cache(_profile(org=contract.ORG, namespace=contract.NAMESPACE, agent="probe"))
    sent = _sent(_served, transport, "tok-whole-namespace", "memory.set", _FIRES[code][1])
    assert code in sent and _POINTS_AT_A_REFUSED_OP[code] in sent, sent


@_transports
@_narrowed
@_refused
def test_a_narrowed_write_is_told_no_hint_that_points_at_a_refused_operation(
    transport: str, caller: str, code: str
) -> None:
    """A stack trace, an issue number and a duplicate of the caller's own row: the write
    is told nothing and its ledger row names no hint code."""
    op, args, result, _ = _FIRES[code]
    with _caller(caller):
        told = _told(transport, op, {**_HERE, **args}, result)
        published = ledger.current_hint_code()
    assert (told, published) == (None, "")


@_transports
@_whole_namespace
@_refused
def test_a_write_that_reads_the_whole_namespace_is_told_the_hint(
    transport: str, caller: str, code: str
) -> None:
    op, args, result, _ = _FIRES[code]
    _cache(_profile())
    with _caller(caller):
        told = _told(transport, op, {**_HERE, **args}, result)
        published = ledger.current_hint_code()
    assert told is not None and told[0] == code, told
    assert _POINTS_AT_A_REFUSED_OP[code] in told[1] and published == code, told


@pytest.mark.parametrize(
    ("caller", "code"),
    [("pinned_token", "set_large_value"), ("namespace_wide_token", "set_stack_trace")],
)
def test_a_rule_passed_over_leaves_the_next_rule_its_turn(caller: str, code: str) -> None:
    """A long stack trace: a narrowed write is told the hint of the next rule that
    applies, which names no operation it is refused."""
    args = {"memory_key": "crash/1", "value": _TRACE + "x" * 5000}
    with _caller(caller):
        hint = _call("memory.set", args, {"memory_id": "1"})
    assert hint is not None and hint[0] == code, hint
    assert ("context.offload" in hint[1]) is (code == "set_stack_trace"), hint


def test_a_hint_not_told_is_not_marked_shown_and_spends_none_of_the_sessions_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 1, raising=False)
    op, args, result, _ = _FIRES["set_stack_trace"]
    with _caller("pinned_token"):
        assert _told("http", op, {**_HERE, **args}, result) is None
        state = m._sessions.get(("o", "ns", "user-a", "s1"))
        assert state is not None and (state["count"], state["shown"]) == (0, set())
        miss = _told("http", "memory.get", {**_HERE, "memory_key": "mine"}, {"found": False})
    assert miss is not None and miss[0] == "get_miss", miss


@pytest.mark.parametrize("code", sorted(_FIRES))
def test_a_narrowed_call_is_told_a_per_call_hint_exactly_when_no_operation_of_it_is_refused(
    code: str,
) -> None:
    """For each rule a call fires with no profile fact: the hint is told to a narrowed
    call exactly when every operation that counts as following it is served to a token
    narrowed to one user or session, and a told sentence names only such operations."""
    with _caller("namespace_wide_token"):
        whole = _fired(code)
    assert whole is not None and whole[0] == code, whole
    m.reset_cache()
    with _caller("pinned_token"):
        told = _fired(code)
    served = all(honours_read_scope(op) for op in mentor_rules.CALL_HINT_OPS[code])
    assert (told[0] if told else None) == (code if served else None), told
    if told is not None:
        named = _ops_named(told[1])
        assert named and all(honours_read_scope(op) for op in named), named


def test_the_per_call_hints_that_point_at_an_operation_refused_to_a_narrowed_token() -> None:
    """Read from the two tables. The mentor's page names these codes."""
    refused = {
        code
        for code, ops in mentor_rules.CALL_HINT_OPS.items()
        if not all(honours_read_scope(op) for op in ops)
    }
    assert refused == set(_POINTS_AT_A_REFUSED_OP)


def test_every_per_call_code_is_fired_here_or_named_as_one_no_narrowed_call_fires() -> None:
    """A code added to the table of followed operations joins `_FIRES`, where the
    operations its sentence names are checked against the read scope list, or the codes
    no narrowed call fires, with its reason."""
    checked = sorted([*_FIRES, *_NOT_FIRED_BY_A_NARROWED_CALL])
    assert checked == sorted(mentor_rules.CALL_HINT_OPS)
    assert not honours_read_scope("run.get")


@_transports
@pytest.mark.parametrize(
    ("caller", "code"), [("pinned_token", ""), ("namespace_wide_token", "get_miss")]
)
def test_a_code_the_table_of_followed_operations_does_not_name_is_not_told_to_a_narrowed_call(
    monkeypatch: pytest.MonkeyPatch, transport: str, caller: str, code: str
) -> None:
    monkeypatch.delitem(mentor_rules.CALL_HINT_OPS, "get_miss")
    with _caller(caller):
        hint = _told(transport, "memory.get", {**_HERE, "memory_key": "mine"}, {"found": False})
        published = ledger.current_hint_code()
    assert (hint[0] if hint else "", published) == (code, code)


# --- no profile read is started for a narrowed call ---------------------------------


@pytest.fixture
def warmed(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    """The identities a profile read was started for."""
    started: list[tuple[str, ...]] = []
    monkeypatch.setattr(m, "warm_profile", lambda *identity, **_k: started.append(identity))
    return started


@_transports
@_narrowed
def test_a_narrowed_call_starts_no_profile_read(
    transport: str, caller: str, warmed: list[tuple[str, ...]]
) -> None:
    with _caller(caller):
        assert _told(transport, "memory.list", _HERE, {"items": []}) is None
    assert warmed == []


@_transports
@_whole_namespace
def test_a_call_that_reads_the_whole_namespace_starts_the_profile_read(
    transport: str, caller: str, warmed: list[tuple[str, ...]]
) -> None:
    with _caller(caller):
        assert _told(transport, "memory.list", _HERE, {"items": []}) is None
    assert warmed == [_AGENT]


# --- context.pack ---------------------------------------------------------------------


def _advisory_section(
    monkeypatch: pytest.MonkeyPatch, caller: str
) -> tuple[dict[str, tuple[str, dict[str, Any]]], list[tuple[str, ...]]]:
    """What the pack's mentor producer puts for `caller` (section name to body and
    meta), and the identities it read a profile for."""
    read: list[tuple[str, ...]] = []
    put: dict[str, tuple[str, dict[str, Any]]] = {}

    async def _read(*identity: str, **_k: Any) -> mentor_rules.MentorProfile:
        read.append(identity)
        return _profile(_KEY)

    def _put(name: str, body: str, **meta: Any) -> None:
        put[name] = (body, meta)

    monkeypatch.setattr(m, "mentor_profile", _read)
    with _caller(caller):
        asyncio.run(
            context_pack._advisory_mentor(ContextPackInput(**_HERE), lambda _name: True, _put)
        )
    return put, read


@_narrowed
def test_a_narrowed_pack_has_no_mentor_section_and_reads_no_profile(
    monkeypatch: pytest.MonkeyPatch, caller: str
) -> None:
    assert _advisory_section(monkeypatch, caller) == ({}, [])


@_whole_namespace
def test_a_pack_that_reads_the_whole_namespace_has_the_mentor_section(
    monkeypatch: pytest.MonkeyPatch, caller: str
) -> None:
    put, read = _advisory_section(monkeypatch, caller)
    body, meta = put["mentor"]
    assert _KEY.quoted in body and meta["extra_meta"]["codes"] == [_KEY.code]
    assert read == [_AGENT]


# --- the MCP handshake ----------------------------------------------------------------

# The handshake knows the token alone, whatever scope the context holds for it.
_NARROWED_TOKENS = {
    "pinned_token": _token(read_user_id="user-a"),
    "own_user_token": _token(read_scope="own_user"),
    "own_session_token": _token(read_scope="own_session"),
}
_WHOLE_NAMESPACE_TOKENS = {"namespace_wide_token": _token(), "no_auth": None}
_SCOPE_BOUND = {
    "no_scope_bound": None,
    "own_user_scope_bound": _OWN_USER,
    "own_session_scope_bound": _OWN_SESSION,
    "whole_namespace_scope_bound": WHOLE_NAMESPACE,
}
_scope_bound = pytest.mark.parametrize("bound", sorted(_SCOPE_BOUND))


def _mentor_line(auth: AuthInfo | None, bound: str) -> str:
    """The handshake's mentor line for `auth`, served while the context holds the read
    scope `bound` names for that token."""
    scope = _SCOPE_BOUND[bound]
    with read_filters_bound(auth, scope) if scope is not None else nullcontext():
        return asyncio.run(mcp_primer._mentor_line(auth, dict(_HERE), None))


@_scope_bound
@pytest.mark.parametrize("token", sorted(_NARROWED_TOKENS))
@pytest.mark.parametrize("cached", [True, False], ids=["profile_cached", "nothing_cached"])
def test_the_handshake_of_a_narrowed_token_has_no_mentor_line_and_starts_no_profile_read(
    token: str, cached: bool, bound: str, warmed: list[tuple[str, ...]]
) -> None:
    if cached:
        _cache(_profile(_KEY))
    assert _mentor_line(_NARROWED_TOKENS[token], bound) == ""
    assert warmed == []


@_scope_bound
@pytest.mark.parametrize("token", sorted(_WHOLE_NAMESPACE_TOKENS))
def test_the_handshake_of_a_token_that_reads_the_whole_namespace_has_the_mentor_line(
    token: str, bound: str, warmed: list[tuple[str, ...]]
) -> None:
    """The token decides, not a scope one of its calls named."""
    auth = _WHOLE_NAMESPACE_TOKENS[token]
    assert _mentor_line(auth, bound) == ""
    assert warmed == [_AGENT]
    _cache(_profile(_KEY))
    line = _mentor_line(auth, bound)
    assert _KEY.code in line and _KEY.quoted in line, line
    assert warmed == [_AGENT]
