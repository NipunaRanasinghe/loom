"""The mentor's code facts are the calling token's.

A profile's `repos` and `repo_entries` count the repositories `code.repos` lists as
readable to the token that asks, and its `usage` holds the `code.*` calls the subjects
the agent called under made over MCP in those code namespaces and in no other. A process
keeps the agent's read once per agent and, under each token's claims, the profile as
that token is told it, so no outlet serves a token an entry kept under other claims: a
response's hint, the `mentor` section of `context.pack`, the MCP handshake line and
`mentor.brief`. A token's entry is kept for the host its request came in on. A count
the listing's gate could not decide, or one that rests on a read that failed, is unknown.

Three configured entries: `code-api` (standard, readable by the whole org), `code-vault`
(restricted, join rule closed) and `code-closed` (standard, closed). subject-b holds a
viewer grant on the last two and subject-a holds none. The gate is the real
`check_authorized` and the listing the real `handle_code_repos`, on a directory read and
a grant read that hold those grants; the store is the fake of `tests.unit.test_mentor`.
One case runs the calls statement on clickhouse-local and skips without the binary."""

from __future__ import annotations

import ast
import asyncio
import inspect
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import Response

import server.auth.authz as authz
import server.identity.app.namespace_classification as nc
import tests.unit.test_mentor as tm
from server.auth import aliases, fail_closed, org_host, service_accounts
from server.auth.jwt import AuthInfo
from server.code.api.models_repos import CodeReposInput
from server.code.app import index_status
from server.code.app import repos as listing
from server.code.domain.index import repos as code_repos
from server.core import ttl_cache
from server.insights.api.models_mentor import MentorBriefInput, MentorBriefOutput
from server.insights.app import mentor as m
from server.insights.app import mentor_brief as handler
from server.insights.app import mentor_rules
from server.memory.api.models_context import ContextPackInput
from server.memory.app import context_pack
from server.observability import degradations, ledger
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import http, mcp_outcome, mcp_primer, mcp_tools
from tests.unit.clickhouse_local import CLICKHOUSE
from tests.unit.code_fixtures import repo_config
from tests.unit.principals import acting_as

ORG, NS, AGENT = "acme", "team", "bot"
_HERE = {"org": ORG, "namespace": NS, "agent": AGENT}
SUBJECT_A, SUBJECT_B = "subject-a@acme.test", "subject-b@acme.test"
API, VAULT, CLOSED = "code-api", "code-vault", "code-closed"
CODE_HINT = "code_index_unused"
# The statement that holds the shown hint codes, the last of the agent's read.
M_SHOWN = "groupUniqArray(20)(args['out_hint_code'])"
# The sessions a token's hints were shown in, which decide the ones muted for it.
M_MUTED = "min(ts) AS first_ts"
# The latest call of each operation in those sessions: a hint followed there is not muted.
M_FOLLOWED = "max(ts) AS last_ts"
# One agent's read, in order, then the statements of the token that asked.
_AGENT_READ = [
    tm.M_USAGE,
    tm.M_SESS,
    tm.M_FIRST,
    tm.M_OUT,
    tm.M_RELY,
    tm.M_MISS,
    tm.M_HOT,
    tm.M_PREFIX,
    tm.M_NSLEDGER,
    tm.M_NSROWS,
    tm.M_DOCS,
    tm.M_RECS,
    tm.M_SHAPES,
    M_SHOWN,
]
# What the entry of a token that reads a code namespace adds, in order: its calls
# statement, then the sessions the hints it is told were shown in.
_TOKEN_ENTRY = [tm.M_CODE_CALLS, M_MUTED]
# The `code.*` calls the agent's subjects made over MCP, by code namespace.
_CALLS = {API: {"code.symbol": 4}, VAULT: {"code.search": 2}}


def _token(subject: str, *namespaces: str) -> AuthInfo:
    return AuthInfo(
        subject=subject,
        org=ORG,
        namespaces=tuple(namespaces),
        roles=(Role.WRITER,),
        is_service_account=False,
    )


TOKEN_A = _token(SUBJECT_A, NS)
# subject-b's token that names the restricted namespace, and one that does not.
TOKEN_B_NAMING = _token(SUBJECT_B, NS, VAULT)
TOKEN_B = _token(SUBJECT_B, NS)
# token -> the repositories `code.repos` lists to it as readable
_TOKENS = {
    "subject_a": (TOKEN_A, 1),
    "subject_b_naming_the_restricted_namespace": (TOKEN_B_NAMING, 3),
    "subject_b": (TOKEN_B, 2),
}


class _Ledger(tm._CH):
    """The fake store of `tests.unit.test_mentor`, whose calls statement answers with the
    `code.*` calls held by the code namespaces it is asked for, or fails as `calls` says.
    A ledger written with authentication off records no subject (`subjects` False): its
    calls are counted only by a statement that takes the calls that carry none."""

    def __init__(self, by_marker: dict[str, Any], calls: dict[str, dict[str, int]]) -> None:
        super().__init__(by_marker)
        self.calls: dict[str, dict[str, int]] | Exception = calls
        self.subjects = True

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        if tm.M_CODE_CALLS not in sql:
            return await super().query_all(sql, params)
        self.sqls.append(sql)
        self.params.append(params or {})
        if isinstance(self.calls, Exception):
            raise self.calls
        if not self.subjects and not (params or {}).get("no_subject"):
            return []
        totals: dict[str, int] = {}
        for namespace in (params or {}).get("code_ns", []):
            for op, n in self.calls.get(namespace, {}).items():
                totals[op] = totals.get(op, 0) + n
        return [{"operation": op, "n": n} for op, n in totals.items()]

    def sent(self, marker: str) -> list[dict[str, Any]]:
        """The parameters of each statement sent that holds `marker`, in order."""
        return [p for sql, p in zip(self.sqls, self.params, strict=True) if marker in sql]

    def statements(self) -> list[str]:
        """The marker of each statement sent, in order; the calls statement first, since
        it ends as the usage read does."""
        markers = [tm.M_CODE_CALLS, M_MUTED, *_AGENT_READ]
        return [next((mk for mk in markers if mk in sql), sql) for sql in self.sqls]


class _World:
    """The org's entries, the grants its subjects hold and the store behind the mentor."""

    def __init__(self, entries: list[Any], grants: dict[tuple[str, str, str], Role]) -> None:
        self.entries = entries
        self.grants = grants
        self.ch = _Ledger({}, {})

    def store(self, calls: dict[str, dict[str, int]] | None = None, **usage: int) -> _Ledger:
        """A fresh store: the agent's own calls (46 sets and 30 searches in 5 sessions
        unless given), and the `code.*` calls each code namespace holds."""
        own = tm._usage(**(usage or {"memory__set": 46, "memory__search": 30}))
        answers = {
            **tm._EVIDENCE_ROWS,
            tm.M_RETENTION: [{"retention_days": 0}],
            **tm._store(own, 5),
        }
        self.ch.by_marker, self.ch.calls, self.ch.subjects = answers, dict(calls or {}), True
        self.ch.sqls.clear()
        self.ch.params.clear()
        return self.ch


def _entry(namespace: str, repo: str, **fields: Any) -> Any:
    return repo_config(org=ORG, namespace=namespace, repo=repo, git_branch="main", **fields)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch, no_directory_ties: None) -> Iterator[_World]:
    """The three entries and subject-b's two grants. The directory ties no other spelling
    to a subject (`no_directory_ties`), so the read of a token's spellings issues no
    statement."""
    held = _World(
        [
            _entry(API, "acme/api", org_readable=True),
            _entry(VAULT, "acme/vault-ledger", classification="restricted"),
            _entry(CLOSED, "acme/closed"),
        ],
        {(ORG, VAULT, SUBJECT_B): Role.VIEWER, (ORG, CLOSED, SUBJECT_B): Role.VIEWER},
    )
    monkeypatch.setattr(settings, "mentor_ttl_seconds", 3600, raising=False)
    monkeypatch.setattr(settings, "mentor_max_hints_per_session", 6, raising=False)
    monkeypatch.setattr(settings, "restricted_serve", True)
    monkeypatch.setattr(settings, "tracker_org", "", raising=False)
    monkeypatch.setattr("server.core.ch.get_client", lambda: held.ch)
    monkeypatch.setattr(handler, "get_client", lambda: held.ch)

    async def _no_backlog(*_a: Any, **_k: Any) -> dict[str, dict[str, int]]:
        return {}

    monkeypatch.setattr(handler, "_conflict_backlog", _no_backlog)

    # The registry and what the gate reads of an entry: its class, the org's restricted
    # set and a subject's own grant.
    monkeypatch.setattr(code_repos, "configured_repos", lambda: list(held.entries))
    monkeypatch.setattr(
        code_repos,
        "config_entry",
        lambda org, ns: next((c for c in held.entries if (c.org, c.namespace) == (org, ns)), None),
    )

    async def _refreshed(**_k: Any) -> list[Any]:
        return []

    monkeypatch.setattr("server.code.app.index.repo_registry.refresh_db_repos", _refreshed)

    async def _restricted_set(org: str) -> frozenset[str]:
        return frozenset(c.namespace for c in held.entries if c.classification == "restricted")

    monkeypatch.setattr(nc, "restricted_set", _restricted_set)

    async def _grant(org: str, namespace: str, subject: str) -> Role | None:
        return held.grants.get((org, namespace, subject))

    monkeypatch.setattr(authz, "grant_role_for", _grant)

    # The listing's directory read: the join rules, and the caller's own grants.
    async def _directory(auth: Any, entries: Any = None) -> Any:
        policies = {
            (ORG, c.namespace): "open" if c.namespace == API else "closed" for c in held.entries
        }
        roles: dict[tuple[str, str], str] = {}
        standing: dict[tuple[str, str], str] = {}
        rows = [
            {"org": org, "namespace": namespace, "status": "active", "role": role.name.lower()}
            for (org, namespace, subject), role in held.grants.items()
            if subject == getattr(auth, "subject", "")
        ]
        listing._fold_grants(rows, roles, standing)
        restricted = frozenset(
            (ORG, c.namespace) for c in held.entries if c.classification == "restricted"
        )
        return listing._DirectoryState(
            policies, dict.fromkeys(policies, "code"), standing, roles, set(), restricted
        )

    monkeypatch.setattr(listing, "_repo_directory_state", _directory)
    monkeypatch.setattr(index_status, "require_code_intel", lambda: None)

    async def _status(cfg: Any) -> Any:
        return SimpleNamespace(
            org=cfg.org,
            namespace=cfg.namespace,
            repo=cfg.repo,
            branch=cfg.git_branch,
            git_head="h",
            clone_head="h",
            fast_tier_lag=0,
            scip_lag=0,
            scip_py_lag=0,
            tier_health=[],
            state={},
            last_refresh_at="",
            counts={},
            chunks_total=0,
            chunks_embedded=0,
            embedding_coverage=0.0,
        )

    monkeypatch.setattr(index_status, "_repo_status", _status)
    index_status.reset_repo_status_cache()
    nc.reset()
    m.reset_cache()
    held.store()
    yield held
    m.reset_cache()
    nc.reset()
    index_status.reset_repo_status_cache()
    ledger.set_hint_context("")


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """A clock that moves only when the case moves it."""
    at = [1000.0]
    frozen = SimpleNamespace(monotonic=lambda: at[0])
    monkeypatch.setattr(ttl_cache, "time", frozen)
    monkeypatch.setattr(m, "time", frozen)
    return at


def _profile(auth: AuthInfo | None) -> mentor_rules.MentorProfile:
    profile = asyncio.run(m.mentor_profile(ORG, NS, AGENT, auth=auth))
    assert profile is not None
    return profile


def _listed_readable(auth: AuthInfo | None) -> list[Any]:
    """The rows `code.repos` lists to this token as readable."""
    with acting_as(auth):
        out = asyncio.run(listing.handle_code_repos(CodeReposInput(org=ORG)))
    return [row for row in out.repos if row.readable]


def _call(
    auth: AuthInfo | None, session: str, op: str = "memory.list", result: Any = None
) -> tuple[str, str] | None:
    """The hint a call under this token is told."""
    answered = {"items": []} if result is None else result
    with acting_as(auth):
        return m.call_hint(op, dict(_HERE), answered, session_key=session, **_HERE)


def _brief(auth: AuthInfo | None) -> MentorBriefOutput:
    with acting_as(auth):
        return asyncio.run(handler.handle_mentor_brief(MentorBriefInput(**_HERE)))


def _plane(out: MentorBriefOutput) -> Any:
    (plane,) = [p for p in out.planes if p.plane == "code index"]
    return plane


def _quotes(count: int) -> str:
    """How the code hint opens for this many repositories."""
    return f"{count} indexed {'repo' if count == 1 else 'repos'} and 0 code.* calls"


# --- the count ---------------------------------------------------------------------------


@pytest.mark.parametrize("token", sorted(_TOKENS))
def test_a_tokens_repository_count_is_what_code_repos_lists_readable_to_it(
    world: _World, token: str
) -> None:
    auth, readable = _TOKENS[token]
    listed = _listed_readable(auth)
    assert len({row.repo for row in listed}) == readable
    facts = _profile(auth).facts
    assert facts["repos"] == readable and facts["repo_entries"] == len(listed)


def test_the_repository_count_reads_the_callers_org_alone(world: _World) -> None:
    """Another org's entry in a code namespace of the same name holds another repository:
    it is not among the caller's."""
    world.entries.append(
        repo_config(
            org="other", namespace=API, repo="other/api", git_branch="main", org_readable=True
        )
    )
    facts = _profile(TOKEN_A).facts
    assert (facts["repos"], facts["repo_entries"]) == (1, 1)


def _over_http(auth: AuthInfo) -> str:
    resp = Response()
    with acting_as(auth):
        http._mentor_headers(
            OPERATIONS_BY_NAME["memory.list"], {**_HERE, "session_id": "s1"}, {"items": []}, resp
        )
    return str(resp.headers.get("X-Loom-Hint") or "")


def _over_mcp(auth: AuthInfo) -> str:
    with acting_as(auth):
        hint = mcp_outcome._mentor_hint(
            "memory.list", dict(_HERE), {"items": []}, "s1", mcp_tools.mentor_namer(None)
        )
    return hint[1] if hint else ""


def _pack_section(auth: AuthInfo) -> str:
    put: dict[str, str] = {}

    def _put(name: str, body: str, **_meta: Any) -> None:
        put[name] = body

    with acting_as(auth):
        asyncio.run(
            context_pack._advisory_mentor(ContextPackInput(**_HERE), lambda _name: True, _put)
        )
    return put.get("mentor", "")


def _handshake(auth: AuthInfo) -> str:
    # The handshake binds no request: the token is the one it is handed.
    return asyncio.run(mcp_primer._mentor_line(auth, dict(_HERE), None))


_OUTLETS = {
    "http_call": _over_http,
    "mcp_call": _over_mcp,
    "pack": _pack_section,
    "handshake": _handshake,
}


@pytest.mark.parametrize("token", ["subject_a", "subject_b_naming_the_restricted_namespace"])
def test_every_outlet_tells_a_token_its_own_count(world: _World, token: str) -> None:
    """The store holds no `code.*` call, so each token is told the code hint with the
    number of repositories it reads."""
    auth, readable = _TOKENS[token]
    for outlet, told in _OUTLETS.items():
        # A profile hint is said once to an agent: each outlet starts from a fresh process.
        m.reset_cache()
        assert _profile(auth).hints[0].code == CODE_HINT
        assert _quotes(readable) in told(auth), outlet
    brief = _brief(auth)
    (hint,) = [h for h in brief.hints if h.code == CODE_HINT]
    assert hint.evidence == {"repos": readable} and _quotes(readable) in hint.text
    assert (_plane(brief).available, _plane(brief).calls) == (True, 0)


def test_a_token_that_reads_no_repository_is_told_no_code_hint(world: _World) -> None:
    world.entries[0] = _entry(API, "acme/api")  # read through a grant only, which nobody holds
    ch = world.store()
    profile = _profile(TOKEN_A)
    assert (profile.facts["repos"], profile.facts["repo_entries"]) == (0, 0)
    assert CODE_HINT not in tm._codes(profile)
    plane = _plane(_brief(TOKEN_A))
    assert (plane.available, plane.calls) == (False, 0)
    # A search that abstains is pointed at the code index only where the caller reads one.
    abstained = {"abstain": True, "hits": []}
    told = _call(TOKEN_A, "s-a", "memory.search", abstained)
    assert told is None or told[0] != "search_abstain_code"
    # The agent's other subject reads two, through its grants, and is told so.
    theirs = _profile(TOKEN_B_NAMING)
    assert theirs.facts["repos"] == 2 and _quotes(2) in theirs.hints[0].text
    told = _call(TOKEN_B_NAMING, "s-b", "memory.search", abstained)
    assert told is not None and told[0] == "search_abstain_code"

    # The calls made in those two namespaces are not in the first token's usage, and no
    # calls statement is issued for a token that reads no code namespace.
    m.reset_cache()
    ch = world.store(_CALLS)
    profile = _profile(TOKEN_A)
    assert profile.usage == {"memory.set": 46, "memory.search": 30}
    assert ch.sent(tm.M_CODE_CALLS) == [] and ch.statements() == [*_AGENT_READ, M_MUTED]


# --- the hint codes a brief lists as shown -----------------------------------------------

# Counts and calls that fire each rule that reads the repository count, by the rule's name.
_WEEK = {"memory.set": 46, "memory.search": 30}
_ABSTAINED = {"abstain": True, "hits": []}
_TRACE = (
    "Traceback (most recent call last):\n"
    '  File "app/jobs.py", line 41, in run\n'
    '  File "app/store.py", line 12, in load\n'
    '  File "app/rows.py", line 7, in window\n'
    "KeyError: 'window'\n"
)
_READS_THE_COUNT: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {
    "_rule_set_stack_trace": ("memory.set", {"memory_key": "crash/1", "value": _TRACE}, {}),
    "_rule_search_identifier": ("memory.search", {"query": "Storage::merge"}, _ABSTAINED),
    "_rule_search_abstain": ("memory.search", {"query": "why postgres"}, _ABSTAINED),
}


def _told_at(rule: str, repos: int | None) -> set[str]:
    """The hint codes the rule `rule` tells at this repository count (None: unknown)."""
    facts: dict[str, Any] = {"documents": 7} if repos is None else {"documents": 7, "repos": repos}
    if rule == "_rules_planes":
        counts = mentor_rules._Ctx(usage=dict(_WEEK), sessions=5, facts=facts)
        mentor_rules._rules_planes(counts)
        return {h.code for h in counts.hints}
    op, args, result = _READS_THE_COUNT[rule]
    state: dict[str, Any] = {"shown": set(), "count": 0, "set_counts": {}}
    told = getattr(mentor_rules, rule)(op, args, result, facts, state)
    return {told[0]} if told else set()


def test_the_codes_told_only_on_a_repository_count_above_none_are_named_beside_the_rules() -> None:
    """`REPO_COUNT_CODES` holds each hint code a rule tells at a repository count above
    none and not at none or at an unknown one. A rule that reads the count is run here."""
    rules = {*_READS_THE_COUNT, "_rules_planes"}
    source = ast.parse(inspect.getsource(mentor_rules))
    reading = {
        fn.name
        for fn in source.body
        if isinstance(fn, ast.FunctionDef)
        and any(isinstance(n, ast.Constant) and n.value == "repos" for n in ast.walk(fn))
    }
    assert reading == rules
    only_above_none: set[str] = set()
    for rule in sorted(rules):
        told = _told_at(rule, 2)
        assert told, rule
        only_above_none |= told - _told_at(rule, 0)
        only_above_none |= told - _told_at(rule, None)
    assert only_above_none == mentor_rules.REPO_COUNT_CODES


def test_a_brief_lists_a_code_told_on_a_repository_count_only_to_a_caller_that_reads_one(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`adoption` holds every hint code shown to the agent, and a code told only on a
    repository count above none (`REPO_COUNT_CODES`) for a caller whose own count is
    above none. An unknown count is none."""
    world.entries[0] = _entry(API, "acme/api")  # read through a grant only, which nobody holds
    ch = world.store()
    shown = sorted([*mentor_rules.REPO_COUNT_CODES, "get_miss", "set_stack_trace"])
    ch.by_marker = {
        "min(ts) AS first_ts": [
            {"session_id": f"s{i}", "code": code, "first_ts": 10} for i, code in enumerate(shown)
        ],
        "max(ts) AS last_ts": [],
        **ch.by_marker,
    }
    theirs = _brief(TOKEN_B_NAMING)
    assert _plane(theirs).available is True
    assert sorted(a.code for a in theirs.adoption) == shown
    mine = _brief(TOKEN_A)
    assert _plane(mine).available is False
    assert sorted(a.code for a in mine.adoption) == ["get_miss", "set_stack_trace"]
    m.reset_cache()
    _gate_notes_an_unchecked_entry(monkeypatch)
    unknown = _brief(TOKEN_B_NAMING)
    assert _plane(unknown).available is None
    assert sorted(a.code for a in unknown.adoption) == ["get_miss", "set_stack_trace"]


# --- the calls ---------------------------------------------------------------------------


def test_a_briefs_usage_counts_code_calls_only_in_the_tokens_code_namespaces(
    world: _World,
) -> None:
    world.store(_CALLS)
    mine = _brief(TOKEN_A)
    (asked,) = world.ch.sent(tm.M_CODE_CALLS)
    assert asked["code_ns"] == [API] and "subjects" not in asked
    assert (asked["org"], asked["ns"], asked["agent"]) == (ORG, NS, AGENT)
    assert {op: n for op, n in mine.usage.items() if op.startswith("code.")} == {"code.symbol": 4}
    assert _plane(mine).calls == 4

    theirs = _brief(TOKEN_B_NAMING)
    asked = world.ch.sent(tm.M_CODE_CALLS)[-1]
    assert asked["code_ns"] == [API, CLOSED, VAULT] and "subjects" not in asked
    assert {op: n for op, n in theirs.usage.items() if op.startswith("code.")} == {
        "code.symbol": 4,
        "code.search": 2,
    }
    assert _plane(theirs).calls == 6


def _ledger_row(namespace: str, agent: str, subject: str, operation: str, transport: str) -> str:
    return (
        "INSERT INTO loom.agent_events (org, namespace, agent, operation, kind, success, "
        "request_id, ts, subject, transport) VALUES "
        f"('o', '{namespace}', '{agent}', '{operation}', 'request', 1, generateUUIDv4(), now(), "
        f"'{subject}', '{transport}')"
    )


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_calls_statement_counts_the_agents_subjects_in_the_namespaces_asked() -> None:
    """A model's own `code.*` call over MCP names no agent, so it is known by the token
    subject: counted for a subject the agent called under, in a namespace asked for."""
    row = _ledger_row
    rows = [
        # The agent called under two subjects.
        *[row("ns", "claude-code", SUBJECT_A, "memory.set", "http")] * 3,
        *[row("ns", "claude-code", SUBJECT_B, "memory.set", "mcp")] * 2,
        # Their own `code.*` calls over MCP, in two code namespaces.
        *[row(VAULT, "-", SUBJECT_B, "code.search", "mcp")] * 14,
        *[row(API, "-", SUBJECT_A, "code.symbol", "mcp")] * 3,
        # Not counted: a subject the agent never called under, a plugin hook's calls
        # over HTTP, and a call under the agent's own namespace and name.
        *[row(API, "-", "subject-c@acme.test", "code.search", "mcp")] * 5,
        *[row(API, "-", SUBJECT_A, "code.grep", "http")] * 7,
        row("ns", "claude-code", SUBJECT_A, "code.callers", "mcp"),
    ]
    reads = tm._ledger_reads(rows)

    def counted(*namespaces: str) -> dict[str, int]:
        return asyncio.run(reads.code_calls(list(namespaces), no_subject=False))

    assert counted(API, VAULT) == {"code.search": 14, "code.symbol": 3}
    assert counted(API) == {"code.symbol": 3}
    assert counted(VAULT) == {"code.search": 14}
    assert counted("ns", API) == {"code.symbol": 3}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_with_no_principal_bound_the_calls_statement_counts_the_calls_that_carry_no_subject() -> (
    None
):
    """With authentication off the ledger records no subject, so the `code.*` calls made
    over MCP in the namespaces asked count as the caller's own. A token's statement counts
    no call that carries no subject, and the server command line's counts them only for an
    agent that called under none."""
    row = _ledger_row
    unsigned = [
        *[row("ns", "claude-code", "", "memory.set", "http")] * 3,
        *[row(VAULT, "-", "", "code.search", "mcp")] * 14,
        *[row(API, "-", "", "code.symbol", "mcp")] * 3,
        # Not counted: a plugin hook's calls over HTTP.
        *[row(API, "-", "", "code.grep", "http")] * 7,
    ]
    reads = tm._ledger_reads(unsigned)
    assert asyncio.run(reads.code_calls([API, VAULT], no_subject=True)) == {
        "code.search": 14,
        "code.symbol": 3,
    }
    assert asyncio.run(reads.code_calls([API, VAULT], no_subject=False)) == {}
    # A ledger that records subjects: the agent called under one, never under none.
    signed = [
        *[row("ns", "claude-code", SUBJECT_A, "memory.set", "http")] * 3,
        *[row(API, "-", SUBJECT_A, "code.symbol", "mcp")] * 3,
        *[row(API, "-", "", "code.search", "mcp")] * 5,
    ]
    reads = tm._ledger_reads(signed)
    assert asyncio.run(reads.code_calls([API], no_subject=True)) == {"code.symbol": 3}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_calls_statement_counts_the_first_eight_subjects_in_order() -> None:
    """An agent that called under nine subjects: the eight counted are the first by
    name, the same at every run. Subject `i` made `2 ** (i - 1)` calls, so the sum says
    which were counted."""
    rows = []
    for i in range(1, 10):
        subject = f"s{i}@acme.test"
        rows += [_ledger_row("ns", "claude-code", subject, "memory.set", "http")] * (10 - i)
        rows += [_ledger_row(API, "-", subject, "code.symbol", "mcp")] * 2 ** (i - 1)
    reads = tm._ledger_reads(rows)
    first_eight = {"code.symbol": 2**8 - 1}
    assert asyncio.run(reads.code_calls([API], no_subject=False)) == first_eight
    assert asyncio.run(reads.code_calls([API], no_subject=False)) == first_eight


# --- one entry a token -------------------------------------------------------------------


def test_one_tokens_entry_is_not_served_to_another(world: _World) -> None:
    ch = world.store(_CALLS)
    theirs = _profile(TOKEN_B_NAMING)
    assert theirs.facts["repos"] == 3
    assert theirs.usage == {
        "memory.set": 46,
        "memory.search": 30,
        "code.symbol": 4,
        "code.search": 2,
    }
    mine = _profile(TOKEN_A)
    assert mine is not theirs and mine.facts["repos"] == 1
    assert mine.usage == {"memory.set": 46, "memory.search": 30, "code.symbol": 4}
    # The agent's statements ran once; each token added its own two statements.
    assert ch.statements() == [*_AGENT_READ, *_TOKEN_ENTRY, *_TOKEN_ENTRY]
    # Each token finds its own entry, and neither read wrote into the other's.
    assert _profile(TOKEN_B_NAMING) is theirs and _profile(TOKEN_A) is mine
    assert theirs.facts["repos"] == 3 and theirs.usage["code.search"] == 2
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_B) is None
    assert len(ch.sqls) == len(_AGENT_READ) + 2 * len(_TOKEN_ENTRY)


def test_a_tokens_entry_is_kept_for_the_host_its_request_came_in_on(world: _World) -> None:
    """The listing's gate reads the request's host org, so an entry built with no host
    bound is not served under a bound host org: each host's entry is built there."""
    ch = world.store(_CALLS)
    mine = _profile(TOKEN_A)
    bound = org_host.bind(ORG)
    try:
        assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is None
        there = _profile(TOKEN_A)
        assert there is not mine and there.facts["repos"] == 1
        assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is there
    finally:
        org_host.unbind(bound)
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is mine
    # One read of the agent; each host's entry added its own two statements.
    assert ch.statements() == [*_AGENT_READ, *_TOKEN_ENTRY, *_TOKEN_ENTRY]


def test_a_call_whose_token_has_no_entry_is_told_no_profile_hint_and_starts_its_read(
    world: _World,
) -> None:
    agent = (ORG, NS, AGENT)

    async def calls() -> None:
        await m.mentor_profile(*agent, auth=TOKEN_B_NAMING)
        assert _call(TOKEN_A, "s1") is None
        (read,) = m._inflight.values()
        # One background read an agent: a third token's call starts none.
        assert _call(TOKEN_B, "s2") is None
        assert list(m._inflight.values()) == [read]
        await read
        assert not m._inflight
        assert m.cached_profile(*agent, auth=TOKEN_A) is not None
        assert m.cached_profile(*agent, auth=TOKEN_B) is None
        told = _call(TOKEN_A, "s3")
        assert told is not None and told[0] == CODE_HINT and told[1].startswith(_quotes(1))

    asyncio.run(calls())


def test_a_profile_hint_is_said_once_to_an_agent_across_its_tokens(world: _World) -> None:
    """Both tokens' profiles hold the same two hints, neither about the code index."""
    world.store(_CALLS)
    codes = [h.code for h in _profile(TOKEN_A).hints]
    assert codes == [h.code for h in _profile(TOKEN_B_NAMING).hints] and len(codes) == 2
    first = _call(TOKEN_A, "s1")
    second = _call(TOKEN_B_NAMING, "s2")
    assert first is not None and second is not None
    assert [first[0], second[0]] == codes
    assert _call(TOKEN_A, "s3") is None and _call(TOKEN_B_NAMING, "s4") is None


def test_a_hint_is_muted_in_the_profile_of_a_token_that_is_told_it(world: _World) -> None:
    """The code hint reached the agent in `MUTE_AFTER_SESSIONS` sessions and was followed
    in none. A token that is told it holds it as muted: no outlet tells it, and the brief
    lists it with those sessions. A token that reads no repository is told no code hint,
    holds no muted code, and its brief lists neither the hint nor its sessions."""
    world.entries[0] = _entry(API, "acme/api")  # read through a grant only, which nobody holds
    ch = world.store()
    ch.by_marker = {
        M_MUTED: [
            {"session_id": f"s{i}", "code": CODE_HINT, "first_ts": 10 + i}
            for i in range(m.MUTE_AFTER_SESSIONS)
        ],
        M_FOLLOWED: [],
        **ch.by_marker,
    }
    for outlet, told in _OUTLETS.items():
        # Each outlet starts from a fresh process, where the hint is the token's first.
        m.reset_cache()
        theirs = _profile(TOKEN_B_NAMING)
        assert theirs.hints[0].code == CODE_HINT and theirs.facts["muted_codes"] == [CODE_HINT]
        assert _quotes(2) not in told(TOKEN_B_NAMING), outlet
    brief = _brief(TOKEN_B_NAMING)
    assert CODE_HINT in {h.code for h in brief.hints}
    sessions = {a.code: (a.shown_sessions, a.followed_sessions) for a in brief.adoption}
    assert sessions[CODE_HINT] == (m.MUTE_AFTER_SESSIONS, 0)

    mine = _profile(TOKEN_A)
    assert CODE_HINT not in tm._codes(mine) and "muted_codes" not in mine.facts
    brief = _brief(TOKEN_A)
    assert CODE_HINT not in {h.code for h in brief.hints}
    assert CODE_HINT not in {a.code for a in brief.adoption}


def test_a_tokens_entry_ends_when_the_agents_read_is_dropped_so_a_hint_is_said_once(
    world: _World,
) -> None:
    """The two caches drop entries at their own caps. A token's entry whose read is gone
    is not served, so the agent's tokens never hold two sets of said codes."""
    ch = world.store(_CALLS)
    mine = _profile(TOKEN_A)
    codes = [h.code for h in mine.hints]
    assert len(codes) == 2
    # The cap drops the agent's read while the token's entry is kept.
    assert m._reads.pop((ORG, NS, AGENT, m.WINDOW_SECONDS_DEFAULT)) is not None
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is None
    assert _call(TOKEN_A, "s0") is None
    # Another token's read is a new read of the agent; the first token's entry is then
    # built from that one, with its own statements and no statement of the agent's.
    _profile(TOKEN_B_NAMING)
    assert _profile(TOKEN_A) is not mine
    assert ch.statements() == [
        *_AGENT_READ,
        *_TOKEN_ENTRY,
        *_AGENT_READ,
        *_TOKEN_ENTRY,
        *_TOKEN_ENTRY,
    ]
    told = [
        _call(token, session)
        for token, session in (
            (TOKEN_A, "s1"),
            (TOKEN_B_NAMING, "s2"),
            (TOKEN_A, "s3"),
            (TOKEN_B_NAMING, "s4"),
        )
    ]
    assert [hint[0] for hint in told if hint is not None] == codes


def test_reads_that_overlap_wait_for_one_read_of_the_agent(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A warm-up and a pack that overlap issue the agent's statements once, and each
    token's entry is built from that read, so both are served."""
    ch = world.store(_CALLS)
    # Each statement waits, as a store's does, so the second read starts inside the first.
    for name in ("query_all", "query_one"):
        sent = getattr(ch, name)

        async def waits(sql: str, params: Any = None, _sent: Any = sent) -> Any:
            await asyncio.sleep(0)
            return await _sent(sql, params)

        monkeypatch.setattr(ch, name, waits)

    async def both() -> list[Any]:
        return await asyncio.gather(
            m.mentor_profile(ORG, NS, AGENT, auth=TOKEN_A),
            m.mentor_profile(ORG, NS, AGENT, auth=TOKEN_B_NAMING),
        )

    mine, theirs = asyncio.run(both())
    assert mine.facts["repos"] == 1 and theirs.facts["repos"] == 3
    # The agent's statements once, then each token's own two, taking turns.
    turns = [tm.M_CODE_CALLS, tm.M_CODE_CALLS, M_MUTED, M_MUTED]
    assert ch.statements() == [*_AGENT_READ, *turns]
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is mine
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_B_NAMING) is theirs
    # One read, so one set of said codes: each of the two hints is said once.
    told = [_call(TOKEN_A, "s1"), _call(TOKEN_B_NAMING, "s2"), _call(TOKEN_A, "s3")]
    assert [hint[0] for hint in told if hint is not None] == [h.code for h in mine.hints]


def test_the_agents_read_runs_outside_the_callers_context(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every token of the agent is told from the agent's read: its statements carry
    their own tag, the org's quota key and no caller's deadline. The token's own
    statements stay the caller's."""
    from server.core import ch as ch_mod

    ch = world.store(_CALLS)
    seen: list[tuple[str, str, float]] = []
    for name in ("query_all", "query_one"):
        sent = getattr(ch, name)

        async def noted(sql: str, params: Any = None, _sent: Any = sent) -> Any:
            seen.append(
                (
                    ch_mod.current_query_tag(),
                    ch_mod.quota_key_var.get(),
                    ch_mod.statement_timeout_var.get(),
                )
            )
            return await _sent(sql, params)

        monkeypatch.setattr(ch, name, noted)

    async def pack() -> str:
        ch_mod.set_quota_key(f"{ORG}:{SUBJECT_A}")
        ch_mod.set_query_tag("context.pack req-1")
        with ch_mod.statement_timeout(0.5):
            await m.mentor_profile(ORG, NS, AGENT, auth=TOKEN_A)
        return ch_mod.current_query_tag()

    assert asyncio.run(pack()) == "context.pack req-1"
    assert ch.statements() == [*_AGENT_READ, *_TOKEN_ENTRY]
    assert set(seen[:-2]) == {("insights.mentor_read", f"{ORG}:", 0.0)}
    assert set(seen[-2:]) == {("context.pack req-1", f"{ORG}:{SUBJECT_A}", 0.5)}


def test_the_handshake_line_and_a_background_read_are_for_the_token_handed_in(
    world: _World,
) -> None:
    """No principal is bound at the handshake: the line and the read it starts are the
    handed token's, and the caller with no principal gets no entry from it."""
    agent = (ORG, NS, AGENT)

    async def handshakes() -> None:
        await m.mentor_profile(*agent, auth=TOKEN_B_NAMING)
        assert _quotes(3) in await mcp_primer._mentor_line(TOKEN_B_NAMING, dict(_HERE), None)
        assert not m._inflight
        assert await mcp_primer._mentor_line(TOKEN_A, dict(_HERE), None) == ""
        (read,) = m._inflight.values()
        await read
        mine = m.cached_profile(*agent, auth=TOKEN_A)
        assert mine is not None and mine.facts["repos"] == 1
        assert m.cached_profile(*agent, auth=None) is None
        assert _quotes(1) in await mcp_primer._mentor_line(TOKEN_A, dict(_HERE), None)

    asyncio.run(handshakes())


# --- a gate that could not decide --------------------------------------------------------


def _gate_notes_an_unchecked_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _gates(auth: Any, org: str, namespaces: Any = None) -> dict[str, bool | None]:
        degradations.partial("identity", "listing_gate_unchecked", RuntimeError("grants unread"))
        return {API: True, VAULT: False, CLOSED: False}

    monkeypatch.setattr(listing, "listing_gates", _gates)


def _registry_is_unread(monkeypatch: pytest.MonkeyPatch) -> None:
    def _unread() -> list[Any]:
        raise code_repos.RegistryUnread("the registry is not read yet")

    monkeypatch.setattr(code_repos, "configured_repos", _unread)


@pytest.mark.parametrize(
    "undecided",
    [_gate_notes_an_unchecked_entry, _registry_is_unread],
    ids=["the_gate_notes_an_unchecked_entry", "the_registry_is_unread"],
)
def test_an_undecided_gate_leaves_the_count_unknown_and_the_entry_short_lived(
    world: _World, monkeypatch: pytest.MonkeyPatch, clock: list[float], undecided: Any
) -> None:
    ch = world.store(_CALLS)
    undecided(monkeypatch)
    degradations.begin()
    profile = _profile(TOKEN_A)
    assert "repos" not in profile.facts and "repo_entries" not in profile.facts
    assert [s for s in profile.skipped if s.startswith(f"{m.REPOS_FACT}:")]
    assert CODE_HINT not in tm._codes(profile)
    assert ch.sent(tm.M_CODE_CALLS) == []
    # The gate's note stays inside the read: the caller's request holds none of it.
    assert degradations.current() == []
    # The entry is kept `FAILURE_TTL_SECONDS` at most; the agent's read keeps its time.
    clock[0] += m.FAILURE_TTL_SECONDS - 1
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is profile
    clock[0] += 2
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is None
    again = _profile(TOKEN_A)
    assert again is not profile and "repos" not in again.facts
    # One read of the agent; each of the token's two entries read the sessions of its hints.
    assert ch.statements() == [*_AGENT_READ, M_MUTED, M_MUTED]
    assert _plane(_brief(TOKEN_A)).available is None


def _the_account_row_read_fails_once(monkeypatch: pytest.MonkeyPatch) -> AuthInfo:
    """A general token, whose gate reads its account's row; the row names no creator."""
    failed: list[str] = []

    async def _row(org: str, sa_subject: str, **_k: Any) -> dict[str, Any] | None:
        if not failed:
            failed.append(sa_subject)
            raise RuntimeError("the store is down")
        return None

    monkeypatch.setattr(service_accounts, "_creator_row", _row)
    return AuthInfo(
        subject="sa:general",
        org=ORG,
        namespaces=(NS,),
        roles=(Role.WRITER,),
        is_service_account=True,
    )


def _a_grant_read_fails_once(monkeypatch: pytest.MonkeyPatch) -> AuthInfo:
    """The gate's own grant read for the restricted entry: where it fails it finds no
    grant and marks the refusal as resting on a read that failed."""
    held = authz.grant_role_for
    failed: list[str] = []

    async def _grant(org: str, namespace: str, subject: str) -> Role | None:
        if not failed:
            failed.append(namespace)
            fail_closed.note_unreadable()
            return None
        return await held(org, namespace, subject)

    monkeypatch.setattr(authz, "grant_role_for", _grant)
    return TOKEN_B_NAMING


def _the_spellings_read_fails_once(monkeypatch: pytest.MonkeyPatch) -> AuthInfo:
    """A person's token, whose listing reads the spellings the directory ties to its
    subject; it ties none."""
    failed: list[str] = []

    async def _spellings(org: str, subject: str, ch: Any) -> list[str]:
        if not failed:
            failed.append(subject)
            raise RuntimeError("the store is down")
        return [subject]

    monkeypatch.setattr(aliases, "read_aliases", _spellings)
    return TOKEN_A


@pytest.mark.parametrize(
    ("fails_once", "readable"),
    [
        (_the_account_row_read_fails_once, 1),
        (_a_grant_read_fails_once, 3),
        (_the_spellings_read_fails_once, 1),
    ],
    ids=["the_account_row_read", "a_grant_read", "the_spellings_read"],
)
def test_a_count_that_rests_on_a_read_that_failed_is_unknown_until_the_entry_ends(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
    clock: list[float],
    fails_once: Any,
    readable: int,
) -> None:
    ch = world.store(_CALLS)
    auth = fails_once(monkeypatch)

    async def read() -> tuple[mentor_rules.MentorProfile | None, bool]:
        return await m.mentor_profile(ORG, NS, AGENT, auth=auth), fail_closed.unreadable()

    profile, marked = asyncio.run(read())
    assert profile is not None
    assert "repos" not in profile.facts and "repo_entries" not in profile.facts
    assert [s for s in profile.skipped if s.startswith(f"{m.REPOS_FACT}:")]
    assert CODE_HINT not in tm._codes(profile) and ch.sent(tm.M_CODE_CALLS) == []
    # The mentor's read leaves the caller's request as verified as it was.
    assert marked is False
    # The entry is kept `FAILURE_TTL_SECONDS` at most; the next read decides the count.
    clock[0] += m.FAILURE_TTL_SECONDS - 1
    assert m.cached_profile(ORG, NS, AGENT, auth=auth) is profile
    clock[0] += 2
    assert m.cached_profile(ORG, NS, AGENT, auth=auth) is None
    again = _profile(auth)
    assert again.facts["repos"] == readable and again.skipped == ()


def test_a_calls_statement_that_failed_leaves_the_entry_short_lived_and_tells_no_unused_hint(
    world: _World, clock: list[float]
) -> None:
    """The repository count is decided and the `code.*` calls are not read: the hint
    that quotes both is not told, and the entry lives `FAILURE_TTL_SECONDS` at most."""
    ch = world.store()
    ch.calls = RuntimeError("the store is down")
    profile = _profile(TOKEN_A)
    assert profile.facts["repos"] == 1 and "code_calls: RuntimeError" in profile.skipped
    assert CODE_HINT not in tm._codes(profile)
    assert _plane(_brief(TOKEN_A)).available is True
    clock[0] += m.FAILURE_TTL_SECONDS - 1
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is profile
    clock[0] += 2
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is None
    # The next read counts the calls: none were made, and the hint says so.
    ch.calls = {}
    again = _profile(TOKEN_A)
    assert again.skipped == () and again.hints[0].code == CODE_HINT
    assert _quotes(1) in again.hints[0].text


def test_a_tokens_entry_ends_with_the_agents_read_it_was_built_from(
    world: _World, clock: list[float]
) -> None:
    ch = world.store(_CALLS)
    _profile(TOKEN_B_NAMING)
    clock[0] += 50 * 60
    mine = _profile(TOKEN_A)
    assert ch.statements() == [*_AGENT_READ, *_TOKEN_ENTRY, *_TOKEN_ENTRY]
    clock[0] += 10 * 60 - 1
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is mine
    clock[0] += 2
    assert m.cached_profile(ORG, NS, AGENT, auth=TOKEN_A) is None
    assert _profile(TOKEN_A) is not mine
    # The next read is a new read of the agent, then the token's own statements.
    assert ch.statements()[len(_AGENT_READ) + 2 * len(_TOKEN_ENTRY) :] == [
        *_AGENT_READ,
        *_TOKEN_ENTRY,
    ]


# --- a caller that reads every code namespace --------------------------------------------


# caller -> its principal, and whether the ledger it reads records a subject
_READS_EVERY_ENTRY: dict[str, tuple[AuthInfo | None, bool]] = {
    "a_token_admitted_on_every_entry": (TOKEN_B_NAMING, True),
    "authentication_off": (None, False),
    "the_server_command_line": (None, True),
}


@pytest.mark.parametrize("caller", sorted(_READS_EVERY_ENTRY))
def test_a_token_that_reads_every_code_namespace_counts_every_entry_and_call(
    world: _World, caller: str
) -> None:
    """With no principal bound every entry is counted. Authentication is off, where the
    ledger records no subject and the `code.*` calls made over MCP count as the caller's
    own; or the server command line's `loom mentor` asks, on a ledger that records them."""
    auth, subjects = _READS_EVERY_ENTRY[caller]
    ch = world.store(_CALLS)
    ch.subjects = subjects
    profile = _profile(auth)
    assert (profile.facts["repos"], profile.facts["repo_entries"]) == (3, 3)
    assert profile.usage == {
        "memory.set": 46,
        "memory.search": 30,
        "code.symbol": 4,
        "code.search": 2,
    }
    assert [h.code for h in profile.hints] == ["no_session_pack", "runs_unused"]
    assert ch.statements() == [*_AGENT_READ, *_TOKEN_ENTRY]
    (asked,) = ch.sent(tm.M_CODE_CALLS)
    assert asked["code_ns"] == [API, CLOSED, VAULT] and asked["no_subject"] is (auth is None)
    assert profile.skipped == ()
