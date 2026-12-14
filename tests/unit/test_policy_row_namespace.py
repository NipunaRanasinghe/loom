"""A namespace's history rules judge a call addressed by a row's id, a copy into the
namespace and a code read of a repository whose trunk it is, as they judge a call that
names it: once the handler has the row and has admitted the caller on the row's
namespace, before it reads, writes, audits or serves.

The real ops run behind the real router and MCP dispatch (`tests.unit.nesting_transports`)
with their own handlers over stand-in stores. The policy side is real: the mode, the rule
cache, the evaluator, the decision row and the refusal, over a stand-in rule store and
trace. The token reads namespace `n` of org `o`; `(o, n)` is restricted, is the trunk of
the repository `acme/app` and holds one rule that denies every call it applies to, unless
a case says otherwise.

The agent, user and session a rule's leaves over the event trace are bound to, and the
ones its decision row carries, are those of the call's ledger row, for a call judged
before its handler and for one judged in it; a `breadth_within` leaf is bound to those of
the call's validated input, which the exposure rows it counts carry. A sweep with a
namespace's pattern is judged by that namespace's rules, and so is a status read of a
namespace's or a session's erasure sent with no token."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from datetime import datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import server.auth.bearer as bearer_mod
import server.memory.store as memory_repo
import server.transport.mcp_call as mcp_call
from server.auth import authz
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.code.app import catch_up, draft_targets, repo_scope, why
from server.core import request_work
from server.core.errors import ValidationError, register_exception_handler
from server.erasure.app import handlers as erasure_handlers
from server.identity.app import history_policy, policy_gate
from server.identity.domain.read_scope import honours_read_scope
from server.identity.store import policy as policy_repo
from server.insights.app import audit as audit_app
from server.insights.app import mentor
from server.knowledge.app import removal_requests
from server.memory.api.models_crud import MemoryRedactOutput, MemoryUpdateByIdOutput
from server.memory.api.models_decision import DecisionReviewOutput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import apply_everywhere, curation, decision_review, held_writes
from server.memory.app import blacklist as blacklist_app
from server.memory.app import handlers as memory_handlers
from server.memory.app import update as memory_update
from server.memory.app import verify as memory_verify
from server.memory.app.blacklist_sweep import SweepResult
from server.memory.app.decision_trust import RowTrust
from server.memory.app.search import telemetry
from server.memory.app.upstream import RowUpstream
from server.memory.domain.review_state import Confirmation
from server.memory.store import past_time as past_time_store
from server.memory.store.rows import MemoryRow
from server.observability import event_args
from server.observability.event_args import TEXT_KEYS
from server.operations.base import Role
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import gates
from server.transport._common import ledger_identity
from server.transport.mcp_op import is_hidden
from tests.unit.nesting_transports import Transports, tool, wire
from tests.unit.test_ledger_row_handler_namespace import (
    _MID,
    _THEN,
    _UNHELD,
    _a_key_first_written_after_the_time_asked,
    _a_row_past_its_retention,
    _another_users_row,
    _Directory,
    _held_row,
)

_TEXT = "text-canary"
_PATTERN = "p1"
_ERASURE = "e1"
_HELD = "h1"
_REPO = "acme/app"
_RULE = "no-calls-here"
# A count is never below zero, so a `forbid` rule on this leaf denies every call it
# applies to, and a `require` rule on it denies none.
_ALWAYS = {
    "op": "count_within",
    "within": "1h",
    "operation": ["memory.set"],
    "cmp": "gte",
    "value": 0,
}
_NEVER = {**_ALWAYS, "cmp": "lt"}


def _rule(condition: dict[str, Any] = _ALWAYS, *, effect: str = "forbid") -> dict[str, Any]:
    """A stored rule on every op, in the deployment's mode."""
    return {
        "policy_id": _RULE,
        "effect": effect,
        "actions": ["*"],
        "condition": json.dumps(condition),
        "description": "",
        "enabled": True,
        "mode": "inherit",
    }


@dataclasses.dataclass
class _Rules:
    """The stand-in rule store and trace, and what the gate asked of them."""

    stored: dict[tuple[str, str], list[dict[str, Any]]]
    read: list[tuple[str, str]] = dataclasses.field(default_factory=list)
    decisions: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    leaves: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    unreadable: bool | tuple[str, str] = False  # every namespace's rules, or one's
    protected: int = 0
    # The ledger rows the transports filed, where a case counts them as the trace.
    trace: list[Any] | None = None

    async def query_all(self, _sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        bound = dict(params or {})
        self.leaves.append(bound)
        if self.trace is None:
            return [{"protected_history": self.protected, "n": 0}]
        if "p_agent" not in bound:  # no leaf over the event trace
            return []
        return [{"protected_history": self.protected, "n": self._count(bound)}]

    def _count(self, bound: dict[str, Any]) -> int:
        """The rows of `trace` inside the slice a leaf's bound parameters pin."""
        assert self.trace is not None
        return sum(
            (row.org, row.namespace, row.agent) == (bound["p_org"], bound["p_ns"], bound["p_agent"])
            and row.operation in bound["p_ops"]
            and bound.get("p_user", row.user_id) == row.user_id
            and bound.get("p_session", row.session_id) == row.session_id
            for row in self.trace
        )

    def pins(self) -> list[dict[str, Any]]:
        """The bound parameters of each leaf the gate read."""
        return [bound for bound in self.leaves if "p_secs" in bound]

    def decided(self) -> list[tuple[str, str, str, bool]]:
        """Each decision row as (operation, namespace, decision, enforced)."""
        return [
            (row["operation"], row["namespace"], row["decision"], row["enforced"])
            for row in self.decisions
        ]


@pytest.fixture
def rules(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Rules]:
    """The deployment enforces, and `(o, n)` holds one rule that denies every call."""
    held = _Rules(stored={("o", "n"): [_rule()]})

    async def _list(org: str, namespace: str, **_: Any) -> list[dict[str, Any]]:
        held.read.append((org, namespace))
        if held.unreadable in (True, (org, namespace)):
            raise RuntimeError("the rule store does not answer")
        return held.stored.get((org, namespace), [])

    async def _insert(row: dict[str, Any], **_: Any) -> None:
        held.decisions.append(row)

    async def _flushed() -> None:
        return None

    monkeypatch.setattr(settings, "policy_mode", "enforce")
    monkeypatch.setattr(policy_repo, "list_rules", _list)
    monkeypatch.setattr(policy_repo, "insert_decision", _insert)
    monkeypatch.setattr("server.core.ch.get_client", lambda: held)
    monkeypatch.setattr(
        "server.observability.events.get_emitter", lambda: SimpleNamespace(flush_now=_flushed)
    )
    history_policy.invalidate()
    yield held
    history_policy.invalidate()


@dataclasses.dataclass
class _Answer:
    refused: bool  # HTTP: another status than 200; MCP: `isError`
    body: dict[str, Any]  # the HTTP body's `detail` or answer; MCP: the structured content
    status: int | None  # the HTTP status; over MCP the body's `status`, None without one
    text: str = ""  # the text line of the MCP result
    headers: dict[str, str] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class _Served:
    """The ops behind both transports with their own handlers, over stand-in stores:
    namespace `holder` holds `held` under `_MID`, a pattern, an erasure, a held write and a
    version, and is the trunk of the repository `_REPO`."""

    wired: Transports
    rows: list[Any]  # the ledger rows the transports filed
    held: MemoryRow | None
    holder: str = "n"
    pattern_scope: str = "namespace"  # the reach of the pattern `_PATTERN`
    erased: tuple[str, str] | None = None  # the erasure's scope; None: namespace `holder`
    # Each read, write, audit or served answer a handler reached after its check, and
    # whether the request held a kept call there.
    reached: list[str] = dataclasses.field(default_factory=list)
    kept: list[bool] = dataclasses.field(default_factory=list)

    def send(self, transport: str, op: str, body: dict[str, Any], key: str = "") -> _Answer:
        operation = OPERATIONS_BY_NAME[op]
        if transport == "http":
            response = self.wired.post(operation, body, key)
            said = response.json()
            refused = response.status_code != 200
            headers = {k: v for k, v in response.headers.items() if k != "content-length"}
            return _Answer(
                refused, said["detail"] if refused else said, response.status_code, "", headers
            )
        result = self.wired.call(operation, body, key)
        content = result.get("structuredContent") or {}
        return _Answer(
            result["isError"], content, content.get("status"), result["content"][0]["text"]
        )

    def row(self) -> Any:
        """The one ledger row the last call left."""
        (row,) = self.rows
        self.rows.clear()
        return row


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> _Served:
    rows: list[Any] = []

    async def _holders(_org: str, memory_id: str, **_: Any) -> list[str]:
        return [out.holder] if memory_id == _MID else []

    async def _reach(_org: str, namespace: str, _role: Role = Role.VIEWER) -> bool:
        return namespace in ("n", "source", "mine")  # the namespaces the caller acts in

    async def _head(memory_id: str, *, namespace: str, scope: Any, **_: Any) -> MemoryRow | None:
        from server.identity.domain.read_scope import row_in_read_scope

        if namespace == "source":  # the source read of a copy by id
            out.reached.append("source read")
            return None
        row = out.held
        inside = row is not None and row_in_read_scope(scope, row.user_id, row.session_id)
        return row if memory_id == _MID and inside else None

    async def _source(*_a: Any, **_k: Any) -> None:
        out.reached.append("source read")

    async def _no_history(_org: str, _memory_id: str) -> list[str]:
        return []

    async def _version(_org: str, memory_id: str, _version: int) -> Any:
        return SimpleNamespace(namespace=out.holder) if memory_id == _MID else None

    async def _pattern(pattern_id: str, **_: Any) -> dict[str, Any] | None:
        namespace = out.holder if out.pattern_scope == "namespace" else "*"
        held = {"org": "o", "namespace": namespace, "scope": out.pattern_scope}
        held.update(pattern=_TEXT, pattern_type="substring")
        return held if pattern_id == _PATTERN else None

    async def _swept(*, namespace: str, scope: str, pattern_id: str, **_: Any) -> SweepResult:
        out.reached.append(f"swept namespace {namespace} scope {scope}")
        return SweepResult(pattern_id, 3, 3, False)

    async def _held_write(_org: str, held_id: str) -> dict[str, Any] | None:
        held = {"namespace": out.holder, "user_id": "-", "session_id": "-"}
        return held if held_id == _HELD else None

    async def _erasure(erasure_id: str) -> dict[str, Any] | None:
        scope_type, scope_value = out.erased or ("namespace", out.holder)
        held = {"id": erasure_id, "org": "o", "scope_type": scope_type, "scope_value": scope_value}
        held.update(requester="r", status="completed", current_step=9, failure_reason="")
        held.update(requested_at=_NOW, completed_at=None)
        return held if erasure_id == _ERASURE else None

    async def _no_holds(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {}

    async def _nothing(*_a: Any, **_k: Any) -> None:
        return None

    def reaches(name: str, answer: Any = None) -> Callable[..., Any]:
        async def _reached(*_a: Any, **_k: Any) -> Any:
            out.reached.append(name)
            out.kept.append(request_work.policy_call() is not None)
            return answer

        return _reached

    def _served_row(*_a: Any, **_k: Any) -> None:
        out.reached.append("served")

    def _scope_shown(*_a: Any, **_k: Any) -> str:
        out.reached.append("served")
        return "n"

    async def _ready() -> bool:
        return True

    @contextlib.asynccontextmanager
    async def _lease(*_a: Any, **_k: Any) -> AsyncIterator[None]:
        out.reached.append("lease")
        yield

    async def _nothing_upstream(*_a: Any, **_k: Any) -> RowUpstream:
        return RowUpstream([], 0)

    def _repository() -> repo_scope.Repository:
        return repo_scope.Repository("r1", _REPO, out.holder)

    def _answers(answer: Any, *_a: Any, **_k: Any) -> Any:
        out.reached.append("served")
        return answer

    async def _audited(*_a: Any, transport: str, **_k: Any) -> None:
        # The transports write the row of the namespace the handler's check noted once
        # the handler has answered or failed (`gates.handled`), for a refused call too.
        # Only a row a handler writes itself is something the handler reached.
        if transport not in _TRANSPORTS:
            await reaches("audit")()

    updated = MemoryUpdateByIdOutput(updated=True, new_version=8, content_sha256="abc")
    reviewed = DecisionReviewOutput(
        changed=False,
        memory_id=_MID,
        namespace="n",
        version=7,
        content_sha256="abc",
        status="active",
        confirmation=Confirmation(),
    )
    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    monkeypatch.setattr(memory_repo, "get_by_id", _head)
    monkeypatch.setattr(memory_repo, "get_by_key", _source)
    monkeypatch.setattr(memory_repo, "find_history_target", _version)
    monkeypatch.setattr(past_time_store, "namespaces_of_id", _no_history)
    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr(event_args, "directory", lambda: _Directory(("o", "n")))
    monkeypatch.setattr(memory_update, "get_client", lambda: object())
    monkeypatch.setattr(memory_update, "_update_live_row", reaches("write", updated))
    monkeypatch.setattr(apply_everywhere, "revise_fetched_row", reaches("write", updated))
    monkeypatch.setattr(memory_verify, "write_attestation", reaches("write", 8))
    monkeypatch.setattr(
        curation, "redact_version", reaches("write", MemoryRedactOutput(redacted=True))
    )
    monkeypatch.setattr(decision_review, "review_fleet_ready", _ready)
    monkeypatch.setattr(decision_review, "review_lease", _lease)
    monkeypatch.setattr(decision_review, "_review", reaches("write", reviewed))
    monkeypatch.setattr(blacklist_app.blacklist_repo, "find_active_pattern", _pattern)
    monkeypatch.setattr(blacklist_app.blacklist_repo, "tombstone_pattern", reaches("write"))
    monkeypatch.setattr(blacklist_app, "_bump_version", reaches("version marker"))
    monkeypatch.setattr(blacklist_app.blacklist_repo, "insert_row", reaches("write"))
    monkeypatch.setattr(blacklist_app, "invalidate_cache", lambda: None)
    monkeypatch.setattr("server.memory.app.blacklist_sweep.sweep_pattern", _swept)
    # A served `blacklist.add` or `blacklist.sweep` writes its op audit row.
    monkeypatch.setattr("server.observability.audit.emit_unawaited", _nothing)
    monkeypatch.setattr(erasure_handlers.erasure_ledger, "fetch_request_status", _erasure)
    monkeypatch.setattr(erasure_handlers, "_scope_for_reader", _scope_shown)
    monkeypatch.setattr(erasure_handlers, "_hold_fields", _no_holds)
    monkeypatch.setattr(erasure_handlers, "_sources_left", reaches("sources", ([], False)))
    # Held writes are Postgres's: the handler reads one only under its authority.
    monkeypatch.setattr(held_writes, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(held_writes.pg_held, "status", _held_write)
    monkeypatch.setattr("server.memory.app.read_receipts.note_row", _served_row)
    monkeypatch.setattr("server.memory.app.instructions.instruction_refs_of", reaches("refs", []))
    monkeypatch.setattr(memory_handlers, "upstream_changes", _nothing_upstream)
    monkeypatch.setattr(memory_handlers, "row_trust", reaches("trust", RowTrust()))
    monkeypatch.setattr(mentor, "call_hint", lambda *_a, **_k: None)
    monkeypatch.setattr(
        repo_scope, "resolve_repository", lambda _o, ref: _repository() if ref == _REPO else None
    )
    monkeypatch.setattr(repo_scope, "repositories_by_id", lambda _o: {"r1": _repository()})
    monkeypatch.setattr(
        repo_scope, "namespace_repo_tag", lambda _o, ns: "repo:r1" if ns == out.holder else ""
    )
    monkeypatch.setattr(repo_scope, "repo_for_namespace", lambda _o, _ns: SimpleNamespace())
    monkeypatch.setattr(why, "_traced", _answers)
    monkeypatch.setattr(catch_up, "_traced", _answers)
    monkeypatch.setattr(catch_up, "_now", lambda: _NOW)
    monkeypatch.setattr(
        draft_targets, "CodeRepo", lambda: SimpleNamespace(draft_target_counts=reaches("read"))
    )
    monkeypatch.setattr("server.identity.app.restricted_access.note_restricted_access", _audited)
    monkeypatch.setattr(audit_app.audit_repo, "list_page", reaches("read", []))
    wired = wire(monkeypatch, [op for op in ALL_OPERATIONS if op.name in _OPS], rows)
    register_exception_handler(wired.app)
    out = _Served(wired=wired, rows=rows, held=_held_row())
    return out


_BY_ID = {"org": "o", "memory_id": _MID}
_BY_KEY = {"org": "o", "namespace": "n", "memory_key": "k", "agent": "a"}
_COPY = {"from_org": "o", "from_namespace": "source", "to_namespace": "n"}
_DECISION = {"memory_type": "decision"}
_SCOPED = {"tags": ["scope:session", "lineage:s1"]}
_FILE = {"org": "o", "repo": _REPO, "path": "src/a.py"}
_NOW = datetime(2030, 1, 1)  # the time `code.catch_up` reads, which its answer states

# Each call a namespace's rules judge in its handler: the op, the call addressed by the
# row's id (a copy: into `n`; a code read: of the repository whose trunk is `n`), and the
# columns of the head it acts on.
_CALLS: dict[str, tuple[str, dict[str, Any], dict[str, Any]]] = {
    "memory.update_by_id": ("memory.update_by_id", {**_BY_ID, "value": _TEXT}, {}),
    "memory.apply_everywhere": ("memory.apply_everywhere", _BY_ID, _SCOPED),
    "memory.verify": ("memory.verify", _BY_ID, {}),
    "memory.redact": ("memory.redact", {**_BY_ID, "version": 3, "reason": _TEXT}, {}),
    "decision.review": (
        "decision.review",
        {**_BY_ID, "namespace": "mine", "action": "withdraw"},
        _DECISION,
    ),
    "blacklist.remove": ("blacklist.remove", {"org": "o", "pattern_id": _PATTERN}, {}),
    "memory.copy_to": ("memory.copy_to", {**_COPY, "memory_key": "k"}, {}),
    "memory.cross_promote": ("memory.cross_promote", {**_COPY, "from_memory_id": _MID}, {}),
    "memory.get_by_id": ("memory.get_by_id", _BY_ID, {}),
    "memory.get_by_id at another time": ("memory.get_by_id", {**_BY_ID, "known_as_of": _THEN}, {}),
    "erasure.status": ("erasure.status", {"erasure_id": _ERASURE}, {}),
    "memory.held_status": ("memory.held_status", {"org": "o", "held_id": _HELD}, {}),
    "code.why": ("code.why", {**_FILE, "start_line": 1, "end_line": 2}, {}),
    "code.catch_up": ("code.catch_up", _FILE, {}),
    "code.draft_targets": ("code.draft_targets", _FILE, {}),
}
# The same row named by its namespace and key, for the ops that take both forms.
_NAMED: dict[str, tuple[str, dict[str, Any]]] = {
    "memory.update_by_id": ("memory.update", {**_BY_KEY, "value": _TEXT}),
    "memory.apply_everywhere": ("memory.apply_everywhere", _BY_KEY),
    "memory.verify": ("memory.verify", _BY_KEY),
}
# The calls that name the namespace their handler's check notes.
_NAMES_IT: dict[str, tuple[str, dict[str, Any], str]] = {
    "audit.list": ("audit.list", {"org": "o", "namespace": "n"}, "read"),
    "code.why": (
        "code.why",
        {"org": "o", "namespace": "n", "path": "src/a.py", "start_line": 1, "end_line": 2},
        "served",
    ),
    "code.catch_up": (
        "code.catch_up",
        {"org": "o", "namespace": "n", "path": "src/a.py"},
        "served",
    ),
}
_LABELS = ("agent", "user_id", "session_id")
_SENT = {"agent": "bot", "user_id": "u7", "session_id": "s9"}
_ADD = {"org": "o", "namespace": "n", "pattern": _TEXT}
_SWEEP = {"org": "o", "namespace": "mine", "pattern_id": _PATTERN}
_SEARCH = {"org": "o", "namespace": "n", "query": "q"}
_OPS = (
    {op for op, _body, _columns in _CALLS.values()}
    | {op for op, _body in _NAMED.values()}
    | {op for op, _body, _reached in _NAMES_IT.values()}
    | {"blacklist.add", "blacklist.sweep", "memory.search", "knowledge.reports.request_removal"}
)
_COPIES = ("memory.copy_to", "memory.cross_promote")  # they name the namespace they write to
_TRANSPORTS = ["http", "mcp"]


def _over(calls: Iterable[str], of: dict[str, tuple[Any, ...]] = _CALLS) -> list[tuple[str, str]]:
    """Each of `calls` on each transport that serves its op: MCP serves no hidden op."""
    return [
        (call, transport)
        for call in calls
        for transport in _TRANSPORTS
        if transport == "http" or not is_hidden(of[call][0])
    ]


def _ids(cases: list[tuple[Any, ...]]) -> list[str]:
    return ["-".join(getattr(part, "__name__", str(part)) for part in case) for case in cases]


def _by_id(
    served: _Served, monkeypatch: pytest.MonkeyPatch, call: str
) -> tuple[str, dict[str, Any]]:
    """The op and body of `call`, with the head it acts on in place."""
    op, body, columns = _CALLS[call]
    served.held = _held_row(**columns)
    if call.endswith("at another time"):
        _a_key_first_written_after_the_time_asked(served, monkeypatch)  # type: ignore[arg-type]
    return op, body


def _is_refusal(answer: _Answer, op: str, transport: str) -> None:
    """The answer is the rule's refusal of `op`, as `transport` renders it."""
    assert answer.refused
    assert answer.body["code"] == "POLICY_FORBIDDEN"
    assert op in answer.body["message"] and _RULE in answer.body["message"]
    assert answer.body["decision"] == "deny"
    assert answer.body["determining_rules"] == answer.body["enforcing_rules"] == [_RULE]
    assert answer.body["errors"] == []
    assert answer.status == 403 if transport == "http" else answer.status in (None, 403)


def _refused_row(served: _Served, op: str, transport: str) -> None:
    """The refused call left one row, filed in the row's namespace, with no text."""
    row = served.row()
    assert (row.operation, row.transport) == (op, transport)
    assert (row.org, row.namespace) == ("o", "n")
    assert (row.success, row.error_code) == (False, "POLICY_FORBIDDEN")
    assert TEXT_KEYS & set(row.args) == set()


_EVERY_CALL = _over(sorted(_CALLS))


@pytest.mark.parametrize(("call", "transport"), _EVERY_CALL, ids=_ids(_EVERY_CALL))
def test_a_call_by_id_is_refused_by_the_rule_of_the_rows_namespace(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, call: str, transport: str
) -> None:
    """Fails when a call addressed by a row's id, a copy into the namespace, or a code
    read of a repository (`code.why`, `code.catch_up`, `code.draft_targets`), whose
    handler admitted the caller on a namespace with a rule that denies it (the row's, the
    one the copy writes to, the repository's trunk), reads, writes or serves; leaves no
    decision row in that namespace; or files its ledger row outside it or with a
    text-class entry. The ops that also take a namespace and a key are answered the same
    by key."""
    op, body = _by_id(served, monkeypatch, call)
    _is_refusal(served.send(transport, op, body), op, transport)
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]
    _refused_row(served, op, transport)
    if call in _NAMED:
        named, named_body = _NAMED[call]
        _is_refusal(served.send(transport, named, named_body), named, transport)
        assert served.reached == []
        assert rules.decided()[1:] == [(named, "n", "deny", True)]


@pytest.mark.parametrize("transport", _TRANSPORTS)
@pytest.mark.parametrize("call", ["memory.update_by_id", "memory.get_by_id", "code.why"])
@pytest.mark.parametrize(
    ("mode", "condition", "decided"),
    [("enforce", _NEVER, "allow"), ("shadow", _ALWAYS, "deny")],
)
def test_a_call_by_id_no_rule_blocks_is_served_and_its_decision_recorded(
    served: _Served,
    rules: _Rules,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    transport: str,
    mode: str,
    condition: dict[str, Any],
    decided: str,
) -> None:
    """Fails when a call by id, or a code read of a repository, whose namespace holds a
    rule that applies and does not deny, or that denies while the deployment only measures
    (`shadow`), is not served, or leaves no decision row in the row's namespace (the
    repository's trunk): `allow`, or `deny` and not enforced."""
    monkeypatch.setattr(settings, "policy_mode", mode)
    rules.stored[("o", "n")] = [_rule(condition)]
    op, body = _by_id(served, monkeypatch, call)
    answer = served.send(transport, op, body)
    assert not answer.refused
    assert served.reached[0] == ("write" if call == "memory.update_by_id" else "served")
    assert rules.decided() == [(op, "n", decided, False)]
    row = served.row()
    assert (row.org, row.namespace, row.success) == ("o", "n", True)


_DECIDED = ("code", "decision", "determining_rules", "enforcing_rules", "errors", "rules")


@pytest.mark.parametrize("transport", _TRANSPORTS)
@pytest.mark.parametrize("call", sorted(_NAMED))
def test_the_refusal_by_id_carries_what_the_refusal_by_key_carries(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, call: str, transport: str
) -> None:
    """Fails when the refusal of a call by id differs from the refusal of the same row by
    key in its code, its decision, its rules or its errors; over HTTP in its status, the
    keys of its body or its headers; or when over MCP the refusal by id lacks `status`
    403 or a text line that starts with the code. Over MCP the refusal by key carries
    `status` where the handler asks the rules (`memory.verify`, whose namespace the role
    gate does not check) and none where the transports' gate does."""
    op, body = _by_id(served, monkeypatch, call)
    by_id = served.send(transport, op, body)
    named, named_body = _NAMED[call]
    by_key = served.send(transport, named, named_body)
    assert by_id.refused and by_key.refused
    assert {k: by_id.body[k] for k in _DECIDED} == {k: by_key.body[k] for k in _DECIDED}
    if transport == "http":
        assert (by_id.status, by_key.status) == (403, 403)
        assert sorted(by_id.body) == sorted(by_key.body)
        assert sorted(by_id.headers) == sorted(by_key.headers)
        assert by_id.headers["link"] == by_key.headers["link"]
    else:
        assert by_id.status == 403
        assert by_key.status == (403 if named == "memory.verify" else None)
        assert sorted(by_id.body) == sorted({*by_key.body, "status"})
        assert by_id.text == f"POLICY_FORBIDDEN: {by_id.body['message']}"


_HEAD_READERS = (
    "memory.update_by_id",
    "memory.apply_everywhere",
    "memory.verify",
    "decision.review",
    "memory.get_by_id",
)


def _on_a_namespace_out_of_reach(served: _Served, _monkeypatch: pytest.MonkeyPatch) -> None:
    """The id is held by a namespace the token has no role on."""
    served.holder = "other"


def _head_gone(served: _Served, _monkeypatch: pytest.MonkeyPatch) -> None:
    """The namespace holds the id and no live head of it."""
    served.held = None


_NOT_THERE: list[tuple[str, str, Callable[..., Any]]] = [
    *((*case, _on_a_namespace_out_of_reach) for case in _over(sorted(set(_CALLS) - set(_COPIES)))),
    *((*case, _head_gone) for case in _over(_HEAD_READERS)),
    *((*case, _another_users_row) for case in _over(["memory.get_by_id"])),
    *((*case, _a_row_past_its_retention) for case in _over(["memory.get_by_id"])),
]


@pytest.mark.parametrize(("call", "transport", "not_there"), _NOT_THERE, ids=_ids(_NOT_THERE))
def test_a_call_answered_as_for_a_missing_row_reads_no_rule(
    served: _Served,
    rules: _Rules,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    transport: str,
    not_there: Callable[..., Any],
) -> None:
    """Fails when a call by id that its handler answers as for an id no namespace holds
    (the id is held by a namespace the token has no role on, the head is gone when it is
    read, the row is another user's under a narrowed read scope or `high` and past its
    retention) reads a rule of the namespace that holds the id, leaves a decision row, or
    is answered otherwise than the same call of an id no namespace holds. A code read of
    a repository whose trunk the token has no role on is answered as the read of a
    repository that is not configured, and reads no rule of the trunk."""
    rules.stored[("o", "other")] = [_rule()]
    op, body = _by_id(served, monkeypatch, call)
    not_there(served, monkeypatch)
    answer = served.send(transport, op, body)
    unheld = served.send(transport, op, {k: _UNHELD_IDS.get(k, v) for k, v in body.items()})
    assert _without_ids(answer) == _without_ids(unheld)
    assert rules.read == []
    assert rules.decisions == []


_UNHELD_IDS = {
    "memory_id": _UNHELD,
    "pattern_id": "p0",
    "erasure_id": "e0",
    "held_id": "h0",
    "repo": "acme/none",
}


def _without_ids(answer: _Answer) -> tuple[bool, int | None, str]:
    """The answer, but for the id the call named."""
    said = json.dumps(answer.body, sort_keys=True, default=str)
    for named in (_MID, _PATTERN, _ERASURE, _HELD, _REPO, *_UNHELD_IDS.values()):
        said = said.replace(f'"{named}"', '"<id>"').replace(f"'{named}'", "'<id>'")
        said = said.replace(f" {named} ", " <id> ")  # a repository, named in a sentence
    return answer.refused, answer.status, said


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_rules_that_cannot_be_read_refuse_a_write_by_id_and_serve_a_read(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when, under `enforce`, `memory.update_by_id` into a namespace whose rules
    cannot be read is served or writes, or its refusal names no error or is not classed
    as a dependency's; or when `memory.get_by_id` there is refused, or its decision row
    records no error."""
    rules.unreadable = True
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")
    answer = served.send(transport, op, body)
    assert answer.refused and answer.body["code"] == "POLICY_FORBIDDEN"
    assert answer.body["errors"] == ["policy gate: RuntimeError"]
    assert answer.body["enforcing_rules"] == []
    assert (answer.body["category"], answer.body["retryable"]) == ("dependency", True)
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]
    _refused_row(served, op, transport)
    op, body = _by_id(served, monkeypatch, "memory.get_by_id")
    history_policy.invalidate()
    assert not served.send(transport, op, body).refused
    assert served.reached[0] == "served"
    (_, read) = rules.decisions
    assert (read["operation"], read["namespace"], read["decision"]) == (op, "n", "allow")
    assert (read["enforced"], read["errors"]) == (False, ["policy gate: RuntimeError"])


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_protected_history_refuses_a_read_by_id(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when `memory.get_by_id` of a row whose namespace holds an enforcing rule over
    history the leaf may not read is served, or its refusal names a rule."""
    rules.protected = 1
    op, body = _by_id(served, monkeypatch, "memory.get_by_id")
    answer = served.send(transport, op, body)
    assert answer.refused and answer.body["code"] == "POLICY_FORBIDDEN"
    assert answer.body["message"] == f"{op} denied: protected history unavailable"
    assert answer.body["enforcing_rules"] == []
    assert _RULE not in answer.body["message"]
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]


def test_a_review_of_a_row_that_is_no_decision_is_judged_before_it_names_the_rows_type(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `decision.review` of a row that is not a decision, in a namespace with
    a rule that denies the call, is answered with anything the row holds, leaves no
    decision row in the row's namespace or reaches the lease; or when, with no rule
    there, the rules of the row's namespace are not asked or the answer is another than
    the 422 that names the row's memory type."""
    op, body = _by_id(served, monkeypatch, "decision.review")
    served.held = _held_row(memory_type="semantic")
    refused = served.send("http", op, body)
    _is_refusal(refused, op, "http")
    assert "semantic" not in json.dumps(refused.body)
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]
    _refused_row(served, op, "http")
    rules.stored.clear()
    rules.read.clear()
    history_policy.invalidate()
    answer = served.send("http", op, body)
    assert (answer.status, answer.body["code"]) == (422, "VALIDATION_FAILED")
    assert answer.body["message"] == "decision.review takes a decision; this memory is a semantic."
    assert answer.body["reason"] == "not_a_decision"
    assert ("o", "n") in rules.read
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]


def test_a_review_is_judged_by_the_decisions_namespace_and_not_by_the_one_its_body_names(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `decision.review` leaves another decision row than one, in the namespace
    that holds the decision, whether its body names that namespace or the one its caller
    works in; when that row carries another agent than the call sent; or when the rules of
    the namespace its body names are read for it."""
    applies = _rule(_NEVER)
    rules.stored = {("o", "n"): [applies], ("o", "mine"): [applies]}
    op, body = _by_id(served, monkeypatch, "decision.review")
    for named in ("n", "mine"):
        assert not served.send("http", op, {**body, "namespace": named, "agent": "bot"}).refused
        assert rules.decided() == [(op, "n", "allow", False)]
        assert [row["agent"] for row in rules.decisions] == ["bot"], named
        rules.decisions.clear()
    assert set(rules.read) == {("o", "n")}
    assert served.reached == ["lease", "write"] * 2


_NAMING = _over(sorted(_NAMES_IT), _NAMES_IT)


@pytest.mark.parametrize(("call", "transport"), _NAMING, ids=_ids(_NAMING))
def test_a_call_that_names_the_namespace_its_handlers_check_notes_is_judged_once(
    served: _Served, rules: _Rules, call: str, transport: str
) -> None:
    """Fails when `audit.list` of a namespace, or `code.why` or `code.catch_up` of a code
    namespace the call names, whose handler's check notes that namespace, is not served,
    leaves two decision rows in that namespace or none, or files its ledger row outside
    it."""
    rules.stored[("o", "n")] = [_rule(_NEVER)]
    op, body, reached = _NAMES_IT[call]
    assert not served.send(transport, op, body).refused
    assert served.reached[-1] == reached
    assert rules.read == [("o", "n")]
    assert rules.decided() == [(op, "n", "allow", False)]
    row = served.row()
    assert (row.org, row.namespace, row.success) == ("o", "n", True)


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_a_code_read_of_a_repository_is_judged_by_its_trunk_alone(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when a code read that names a repository and no namespace, on a deployment
    whose code namespace is another than the repository's trunk, is not judged once by
    the rules of the trunk, in the handler; or when the rules of the deployment's code
    namespace, which the call does not read, are read for it."""
    monkeypatch.setattr(settings, "code_org", "o")
    monkeypatch.setattr(settings, "code_namespace", "codens")
    monkeypatch.setattr(settings, "code_self_service_enabled", False)
    applies = _rule(_NEVER)
    rules.stored = {("o", "n"): [applies], ("o", "codens"): [applies]}
    op, body = _by_id(served, monkeypatch, "code.why")
    assert not served.send(transport, op, body).refused
    assert served.reached == ["served"]
    assert rules.decided() == [(op, "n", "allow", False)]
    assert ("o", "codens") not in rules.read


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_the_leaves_read_the_agent_and_user_the_calls_row_is_filed_under(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when the leaf of a rule keyed by user, asked for a call by id that sends an
    agent with a token pinned to a user, is bound to another agent or user than the
    call's ledger row and its decision row are filed under."""
    pinned = dataclasses.replace(served.wired.auth, read_scope="own_user", read_user_id="u1")
    served.wired.auth = pinned
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(return_value=pinned))
    rules.stored[("o", "n")] = [_rule({**_ALWAYS, "key": "user"})]
    op, body = _by_id(served, monkeypatch, "memory.get_by_id")
    served.held = _held_row(user_id="u1")  # the pinned user's own row
    _is_refusal(served.send(transport, op, {**body, "agent": "bot"}), op, transport)
    (leaf,) = rules.leaves
    assert (leaf["p_org"], leaf["p_ns"], leaf["p_agent"], leaf["p_user"]) == ("o", "n", "bot", "u1")
    (decision,) = rules.decisions
    assert (decision["agent"], decision["user_id"], decision["session_id"]) == ("bot", "u1", "-")
    row = served.row()
    assert (row.namespace, row.agent, row.user_id) == ("n", "bot", "u1")


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_a_leaf_resolves_the_arguments_the_call_by_id_sent(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when `$args.memory_id` does not resolve to the id a call by id sent; when a
    `require` rule over `$args.memory_key`, which such a call does not carry, serves it;
    or when a `forbid` rule over it refuses the call."""
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")

    def over(field: str, effect: str) -> None:
        leaf = {**_ALWAYS, "args_equal": {field: f"$args.{field}"}}
        rules.stored[("o", "n")] = [_rule(leaf, effect=effect)]
        history_policy.invalidate()
        rules.leaves.clear()

    over("memory_id", "forbid")
    _is_refusal(served.send(transport, op, body), op, transport)
    (leaf,) = rules.leaves
    assert (leaf["p_ak0"], leaf["p_av0"]) == ("memory_id", _MID)
    over("memory_key", "require")
    answer = served.send(transport, op, body)
    _is_refusal(answer, op, transport)
    assert answer.body["rules"][0]["leaves"][0]["skipped"] == "args reference unresolved"
    assert served.reached == []
    over("memory_key", "forbid")
    assert not served.send(transport, op, body).refused
    assert served.reached[0] == "write"


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_a_replayed_call_by_id_runs_no_handler_and_asks_no_rule(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when a keyed call by id answered from its stored result runs its handler or
    leaves a second decision row in the row's namespace."""
    rules.stored[("o", "n")] = [_rule(_NEVER)]
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")
    first = served.send(transport, op, body, key=f"key-{transport}")
    again = served.send(transport, op, body, key=f"key-{transport}")
    assert not first.refused and not again.refused
    assert served.reached == ["write"]
    assert rules.decided() == [(op, "n", "allow", False)]


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_with_the_mode_off_a_call_by_id_reads_no_rule_and_keeps_no_call(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when, with `LOOM_POLICY_MODE=off`, a served call by id reads a rule, leaves a
    decision row, or has its call kept for the handler."""
    monkeypatch.setattr(settings, "policy_mode", "off")
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")
    assert not served.send(transport, op, body).refused
    assert (served.reached, served.kept) == (["write"], [False])
    assert (rules.read, rules.decisions) == ([], [])


@dataclasses.dataclass
class _Kept:
    """Each call the transport's gate kept: the request's bag, and what the bag and the
    kept call each print while the call runs."""

    bags: list[request_work.RequestWork] = dataclasses.field(default_factory=list)
    printed: list[tuple[str, str]] = dataclasses.field(default_factory=list)


def _kept_calls(monkeypatch: pytest.MonkeyPatch) -> _Kept:
    kept = _Kept()
    keep = policy_gate.keep_call

    def _keep(*args: Any, **kwargs: Any) -> None:
        keep(*args, **kwargs)
        bag = request_work.current()
        assert bag is not None and isinstance(bag.policy_call, policy_gate._HeldCall)
        kept.bags.append(bag)
        kept.printed.append((repr(bag), repr(bag.policy_call)))

    monkeypatch.setattr(policy_gate, "keep_call", _keep)
    return kept


def _fails(*_a: Any, **_k: Any) -> None:
    raise RuntimeError("the write does not answer")


_ENDINGS = ["served", "refused in the handler", "refused at the gate", "replayed", "failed"]


@pytest.mark.parametrize("transport", _TRANSPORTS)
@pytest.mark.parametrize("ending", _ENDINGS)
def test_the_kept_call_ends_with_the_call(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, transport: str, ending: str
) -> None:
    """Fails when the request's bag still holds the call the gate kept once the call is
    answered: served by its handler, refused by a rule in its handler or at the
    transport's gate, answered from a stored result, or failed in its handler. Fails
    also when the bag or the kept call prints an argument the call sent."""
    kept = _kept_calls(monkeypatch)
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")
    if ending == "refused at the gate":
        op, body = _NAMED["memory.update_by_id"]
    if ending in ("served", "replayed"):
        rules.stored[("o", "n")] = [_rule(_NEVER)]
    if ending == "failed":
        rules.stored.clear()
        monkeypatch.setattr(memory_update, "_update_live_row", _fails)
    key = f"key-{transport}" if ending == "replayed" else ""

    def refused() -> bool:
        if (ending, transport) == ("failed", "mcp"):  # a JSON-RPC error carries no result
            params = {"name": tool(OPERATIONS_BY_NAME[op]), "arguments": body}
            return "error" in asyncio.run(mcp_call._call_tool(1, params, auth=served.wired.auth))
        return served.send(transport, op, body, key).refused

    sent = 2 if key else 1
    assert [refused() for _ in range(sent)] == [ending not in ("served", "replayed")] * sent
    assert served.reached == ([] if ending.startswith(("refused", "failed")) else ["write"])
    assert [bag.policy_call for bag in kept.bags] == [None] * sent
    for bag_printed, call_printed in kept.printed:
        assert "policy_call" not in bag_printed and _TEXT not in bag_printed
        assert _TEXT not in call_printed and _MID not in call_printed


def test_each_entry_of_an_mcp_batch_ends_its_own_kept_call(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when an entry of an MCP batch leaves the call the gate kept for it on its
    bag once the entry is answered, or when two entries share one bag."""
    kept = _kept_calls(monkeypatch)
    rules.stored[("o", "n")] = [_rule(_NEVER)]
    op, body = _by_id(served, monkeypatch, "memory.update_by_id")
    params = {"name": tool(OPERATIONS_BY_NAME[op]), "arguments": body}
    batch = [{"jsonrpc": "2.0", "id": n, "method": "tools/call", "params": params} for n in (1, 2)]

    async def _post() -> httpx.Response:
        transport = httpx.ASGITransport(app=served.wired.app)
        async with httpx.AsyncClient(transport=transport) as client:
            return await client.post(
                "http://test/mcp",
                content=json.dumps(batch),
                headers={"Content-Type": "application/json"},
            )

    answered = asyncio.run(_post()).json()
    assert [entry["result"]["isError"] for entry in answered] == [False, False]
    assert served.reached == ["write", "write"]
    first, second = kept.bags
    assert first is not second
    assert (first.policy_call, second.policy_call) == (None, None)


def _asked(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """Stand in the gate: each (op, identity) it is asked with."""
    asked: list[tuple[str, dict[str, Any]]] = []

    async def _gate(op: Any, identity: dict[str, Any], _raw: Any, *, request_id: str) -> None:
        asked.append((op.name, dict(identity)))

    monkeypatch.setattr(policy_gate, "gate", _gate)
    return asked


def test_the_handlers_ask_needs_a_kept_call_of_its_op_and_a_noted_namespace(
    rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `gate_row` asks the gate with no kept call (a worker, a pipeline), for a
    kept call of another op (a handler reached from another op's handler), with no noted
    namespace or one the handler dropped, or twice for one pair; or when it does not ask
    for a namespace noted in another org than the gate asked, with the kept labels."""
    asked = _asked(monkeypatch)
    update = OPERATIONS_BY_NAME["memory.update_by_id"]
    labels = {"agent": "bot", "user_id": "u1", "session_id": "-"}

    async def calls() -> None:
        set_current_auth(None)
        request_work.begin()
        request_work.note_row_namespace("o", "n")
        await policy_gate.gate_row("memory.update_by_id")  # no kept call
        policy_gate.keep_call(update, labels, {"memory_id": _MID}, request_id="r", asked=("o", "-"))
        await policy_gate.gate_row("memory.verify")  # another op's kept call
        request_work.drop_row_namespace()
        await policy_gate.gate_row("memory.update_by_id")  # the note was dropped
        assert asked == []
        request_work.note_row_namespace("elsewhere", "n")
        await policy_gate.gate_row("memory.update_by_id")
        await policy_gate.gate_row("memory.update_by_id")  # once a pair
        request_work.note_row_namespace("o", "-")
        await policy_gate.gate_row("memory.update_by_id")  # the pair the gate asked

    asyncio.run(calls())
    assert asked == [("memory.update_by_id", {**labels, "org": "elsewhere", "namespace": "n"})]


_PINNED = AuthInfo(
    subject="alice",
    org="o",
    namespaces=("n",),
    roles=(Role.VIEWER,),
    is_service_account=True,
    read_scope="own_user",
    read_user_id="u1",
)
# Who sends a call and the labels it sends: the three, none, each of the three empty,
# and none under a token pinned to a user.
_SENDERS: list[tuple[AuthInfo | None, dict[str, str]]] = [
    (None, _SENT),
    (None, {}),
    (None, dict.fromkeys(_LABELS, "")),
    (_PINNED, {}),
]


@pytest.mark.parametrize("mode", ["shadow", "enforce", "off"])
@pytest.mark.parametrize("checked", ["n", None])
def test_the_gate_asks_with_the_labels_the_calls_row_is_filed_under(
    monkeypatch: pytest.MonkeyPatch, checked: str | None, mode: str
) -> None:
    """Fails when, under `shadow` or `enforce`, `gates.policy` asks the gate for a call of
    an op with another agent, user or session than the call's ledger row is filed under
    (`ledger_identity`): the ones the call sent, an empty one included, whether or not the
    op's input declares the field, `-` for one it did not send, and the user a token is
    pinned to; or when the context the gate builds from them (`context_for`), which the
    leaves and the decision row read, holds others. Fails also when it keeps no call for
    the handler, keeps other labels than it asked with or another pair than it asked, or
    hands the gate other labels for a `breadth_within` leaf (`exposed_as`) than the
    validated input's three; or when it asks another namespace than the one the role gate
    checked the caller's role on, and none where that gate checked none. With `off` it
    asks nothing and keeps no call."""
    monkeypatch.setattr(settings, "policy_mode", mode)
    asked = _asked(monkeypatch)
    target = gates.Target(org="o", namespace=checked, named_namespace="n", register_namespace="n")

    async def judged(op: Any, auth: AuthInfo | None, sent: dict[str, str]) -> None:
        set_current_auth(auth)
        request_work.begin()
        gates._note_admitted(target)  # as `gates.authorize` does before `gates.policy`
        declared = {k: v for k, v in sent.items() if k in op.input_model.model_fields}
        payload = gates.read_scope(op, auth, op.input_model.model_construct(**declared))
        await gates.policy(op, target, payload, dict(sent), request_id="r")
        kept = request_work.policy_call()
        if mode == "off":
            assert kept is None and asked == [], op.name
            return
        assert isinstance(kept, policy_gate._HeldCall), op.name
        name, identity = asked.pop()
        assert asked == [] and (kept.op, name, kept.request_id) == (op, op.name, "r"), op.name
        assert kept.asked == {(identity["org"], identity["namespace"])} == {("o", checked or "-")}
        row = ledger_identity(op.name, sent)
        filed = {k: row[k] for k in _LABELS}
        if auth is None:
            assert filed == {**dict.fromkeys(_LABELS, "-"), **sent}, (op.name, sent)
        else:
            assert filed["user_id"] == "u1", op.name
        assert {k: identity[k] for k in _LABELS} == kept.labels == filed, (op.name, sent)
        judged_as = policy_gate.context_for(op, identity, dict(sent))
        assert {k: getattr(judged_as, k) for k in _LABELS} == filed, (op.name, sent)
        validated = tuple(str(getattr(payload, k, None) or "-") for k in _LABELS)
        assert identity["exposed_as"] == validated, (op.name, sent)

    async def every_op() -> int:
        pinned = 0
        for op in ALL_OPERATIONS:
            for auth, sent in _SENDERS:
                if auth is not None and not honours_read_scope(op.name):
                    continue  # refused before the gate: the op serves no narrowed token
                pinned += auth is not None
                await judged(op, auth, sent)
        return pinned

    try:
        assert asyncio.run(every_op()) > 100  # the ops a token pinned to a user reaches
    finally:
        set_current_auth(None)


def _exposure_row(monkeypatch: pytest.MonkeyPatch, body: dict[str, Any]) -> dict[str, Any]:
    """The exposure row a search of `body` files, built as `telemetry._schedule_exposure`
    builds it from the validated input."""
    from server.memory.app import exposure_ledger

    built: list[dict[str, Any]] = []
    monkeypatch.setattr(
        exposure_ledger,
        "record_exposure",
        lambda **row: built.append(exposure_ledger.build_row(**row)),
    )
    telemetry._schedule_exposure(MemorySearchInput(**body), [])
    (row,) = built
    return row


_PIN_OF = {
    "agent": ("p_agent", "agent"),
    "user": ("p_user", "user_id"),
    "session": ("p_session", "session_id"),
}


@pytest.mark.parametrize("sent", [{}, _SENT], ids=["none sent", "three sent"])
@pytest.mark.parametrize("key", sorted(_PIN_OF))
def test_a_breadth_leaf_keeps_the_labels_of_the_calls_input(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch, key: str, sent: dict[str, str]
) -> None:
    """Fails when a `breadth_within` leaf keyed by agent, user or session, read for
    `memory.search` before its handler, is bound to another label than the exposure row
    of that search carries: the one of its validated input, `*` for a search that names
    no agent, where the call's ledger row is filed under `-`. A leaf bound to the ledger
    row's label would count no exposure row of such a caller. Fails also when the
    decision row carries another agent, user or session than the call's ledger row."""
    breadth = {"op": "breadth_within", "within": "1h", "cmp": "gte", "value": 0, "key": key}
    rules.stored[("o", "n")] = [_rule(breadth)]
    body = {**_SEARCH, **sent}
    _is_refusal(served.send("http", "memory.search", body), "memory.search", "http")
    assert served.reached == []
    parameter, column = _PIN_OF[key]
    (pin,) = rules.pins()
    exposed = _exposure_row(monkeypatch, body)
    assert pin[parameter] == exposed[column] == sent.get(column, "*" if key == "agent" else "-")
    assert {"p_agent", "p_user", "p_session"} & set(pin) == {parameter}
    (decision,) = rules.decisions
    row = served.row()
    filed = (row.agent, row.user_id, row.session_id)
    assert tuple(decision[k] for k in _LABELS) == filed == tuple(sent.get(k, "-") for k in _LABELS)


@pytest.mark.parametrize("transport", _TRANSPORTS)
@pytest.mark.parametrize("key", ["user", "session"])
def test_the_leaves_of_a_call_judged_before_its_handler_read_the_labels_its_row_is_filed_under(
    served: _Served, rules: _Rules, transport: str, key: str
) -> None:
    """Fails when the leaf of a rule keyed by user or by session, read before the handler
    for `blacklist.add`, whose input declares no agent, user or session, is bound to
    another agent, user or session than the call sent, which its ledger row is filed
    under; or when the decision row carries others than the ledger row."""
    rules.stored[("o", "n")] = [_rule({**_ALWAYS, "key": key})]
    op = "blacklist.add"
    _is_refusal(served.send(transport, op, {**_ADD, **_SENT}), op, transport)
    assert served.reached == []
    parameter, column = _PIN_OF[key]
    (pin,) = rules.pins()
    assert (pin["p_org"], pin["p_ns"], pin["p_agent"], pin[parameter]) == (
        "o",
        "n",
        "bot",
        _SENT[column],
    )
    (decision,) = rules.decisions
    assert tuple(decision[k] for k in _LABELS) == ("bot", "u7", "s9")
    row = served.row()
    assert (row.namespace, row.agent, row.user_id, row.session_id) == ("n", "bot", "u7", "s9")


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_a_cap_by_agent_counts_the_calls_recorded_under_that_agent(
    served: _Served, rules: _Rules, transport: str
) -> None:
    """Fails when a `forbid count_within` cap keyed by agent, on an op whose input
    declares no agent, does not count the calls recorded under the agent the caller
    sends: with a cap of two, the third and fourth call of one agent are refused. Fails
    also when the cap counts them against a caller that sends another agent. The trace
    here is the ledger rows the transports filed, counted by the leaf's bound parameters."""
    rules.trace = served.rows
    cap = {"op": "count_within", "within": "1h", "operation": ["blacklist.add"], "cmp": "gte"}
    rules.stored[("o", "n")] = [_rule({**cap, "value": 2})]

    def refused(agent: str) -> bool:
        return served.send(transport, "blacklist.add", {**_ADD, "agent": agent}).refused

    assert [refused("bot") for _ in range(4)] == [False, False, True, True]
    assert [pin["p_agent"] for pin in rules.pins()] == ["bot"] * 4
    assert not refused("another")
    assert [(row.agent, row.success) for row in served.rows] == [
        ("bot", True),
        ("bot", True),
        ("bot", False),
        ("bot", False),
        ("another", True),
    ]


def test_an_update_over_mcp_that_names_no_agent_is_judged_with_the_empty_agent_of_its_row(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the leaf of a rule read for `memory.update`, sent over MCP naming no
    agent on a connection that has defaults, is bound to another agent than the one its
    ledger row is filed under, which is the empty one; or when the decision row carries
    another agent, user or session than that row."""

    async def _defaults(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {"org": "o", "namespace": "n", "agent": "client"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    op = "memory.update"
    _is_refusal(served.send("mcp", op, {"memory_key": "k", "value": _TEXT}), op, "mcp")
    assert served.reached == []
    (pin,) = rules.pins()
    (decision,) = rules.decisions
    row = served.row()
    assert (row.org, row.namespace, row.agent) == ("o", "n", "")
    assert (pin["p_org"], pin["p_ns"], pin["p_agent"]) == (row.org, row.namespace, row.agent)
    filed = (row.agent, row.user_id, row.session_id)
    assert tuple(decision[k] for k in _LABELS) == filed


@pytest.mark.parametrize("actions", [["blacklist.sweep"], ["blacklist.*"], ["*"]], ids=str)
def test_a_sweep_is_refused_by_a_rule_of_the_patterns_namespace(
    served: _Served, rules: _Rules, actions: list[str]
) -> None:
    """Fails when `blacklist.sweep` with a namespace's pattern, sent naming another
    namespace the caller writes, tombstones a row although a rule of the pattern's
    namespace denies the op, by its name or by a glob; leaves no decision row in the
    pattern's namespace; or files its ledger row outside the namespace the call names,
    which the role gate checked, or with a text-class entry; or when that row holds the
    refusal's message, which names the pattern's namespace and its rule, or loses the
    refusal's class."""
    rules.stored[("o", "n")] = [{**_rule(), "actions": actions}]
    op = "blacklist.sweep"
    _is_refusal(served.send("http", op, _SWEEP), op, "http")
    assert served.reached == []
    assert rules.read == [("o", "mine"), ("o", "n")]
    assert rules.decided() == [(op, "n", "deny", True)]
    row = served.row()
    assert (row.operation, row.org, row.namespace) == (op, "o", "mine")
    assert (row.success, row.error_code) == (False, "POLICY_FORBIDDEN")
    assert TEXT_KEYS & set(row.args) == set()
    assert row.args["error_class"] == "PolicyForbiddenError" and "error" not in row.args


def test_a_sweep_that_names_the_patterns_namespace_is_judged_once(
    served: _Served, rules: _Rules
) -> None:
    """Fails when a sweep that names the namespace of its pattern, which the transports'
    gate judged, is judged again in its handler: it leaves one decision row and runs."""
    rules.stored[("o", "n")] = [_rule(_NEVER)]
    answer = served.send("http", "blacklist.sweep", {**_SWEEP, "namespace": "n"})
    assert not answer.refused and answer.body["tombstoned"] == 3
    assert served.reached == ["swept namespace n scope namespace"]
    assert rules.decided() == [("blacklist.sweep", "n", "allow", False)]


def test_a_sweep_that_fails_in_the_namespace_it_names_keeps_the_message_of_its_error(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the ledger row of a sweep that names the namespace of its pattern, and
    fails once its handler has admitted the caller there, loses the message of its error:
    the row is filed in the namespace the handler's check noted."""
    told = "the sweep of o/n did not finish"

    async def _fails(**_: Any) -> SweepResult:
        raise ValidationError(told)

    rules.stored[("o", "n")] = []
    monkeypatch.setattr("server.memory.app.blacklist_sweep.sweep_pattern", _fails)
    answer = served.send("http", "blacklist.sweep", {**_SWEEP, "namespace": "n"})
    assert answer.refused and answer.body["message"] == told
    row = served.row()
    assert (row.org, row.namespace, row.success) == ("o", "n", False)
    assert (row.args["error_class"], row.args["error"]) == ("ValidationError", told)


@pytest.mark.parametrize("transport", _TRANSPORTS)
def test_a_removal_request_for_a_decision_of_another_namespace_keeps_no_message_on_its_row(
    served: _Served, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when the ledger row of `knowledge.reports.request_removal` that names a
    namespace and a decision held by another namespace the caller reads, answered as for
    an unknown id once the handler's read by id has noted the decision's namespace, is
    filed outside the namespace the call names, loses the error's code or class, or
    holds its message: the handler's check noted another namespace than the row's."""

    async def _person(_org: str) -> str:
        return "alice"

    async def _fleet_ready(_migration: int) -> None:
        return None

    monkeypatch.setattr(removal_requests.reports, "require_fleet", _fleet_ready)
    monkeypatch.setattr(removal_requests.record_writes, "person", _person)
    served.held = _held_row(**_DECISION)
    op = "knowledge.reports.request_removal"
    body = {"org": "o", "namespace": "mine", "target": {"memory_id": _MID}, "remove_what": "item"}
    answer = served.send(transport, op, body)
    assert answer.refused and answer.body["code"] == "RESOURCE_NOT_FOUND"
    row = served.row()
    assert (row.operation, row.org, row.namespace) == (op, "o", "mine")
    assert (row.success, row.error_code) == (False, "RESOURCE_NOT_FOUND")
    assert row.args["error_class"] == "NotFoundError" and "error" not in row.args


def test_a_sweep_a_rule_denies_under_shadow_runs_and_its_decision_is_recorded(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when, under `shadow`, a sweep a rule of the pattern's namespace denies does
    not run, or leaves no unenforced `deny` row in that namespace."""
    monkeypatch.setattr(settings, "policy_mode", "shadow")
    answer = served.send("http", "blacklist.sweep", _SWEEP)
    assert not answer.refused and answer.body["tombstoned"] == 3
    assert served.reached == ["swept namespace n scope namespace"]
    assert rules.decided() == [("blacklist.sweep", "n", "deny", False)]
    row = served.row()
    assert (row.org, row.namespace, row.success) == ("o", "mine", True)


def test_a_sweep_with_a_pattern_out_of_reach_reads_no_rule_of_its_namespace(
    served: _Served, rules: _Rules
) -> None:
    """Fails when a sweep with a pattern of a namespace the caller does not write is
    answered otherwise than a sweep with an id no pattern has, reads a rule of the
    pattern's namespace, or leaves a decision row: only the rules of the namespace the
    call names, which the role gate checked, are read."""
    rules.stored[("o", "other")] = [_rule()]
    served.holder = "other"
    answer = served.send("http", "blacklist.sweep", _SWEEP)
    unheld = served.send("http", "blacklist.sweep", {**_SWEEP, "pattern_id": "p0"})
    assert answer.status == 404 and answer.body["code"] == "NOT_FOUND"
    assert _without_ids(answer) == _without_ids(unheld)
    assert served.reached == []
    assert set(rules.read) == {("o", "mine")}
    assert rules.decisions == []


def test_a_sweep_with_an_org_pattern_is_judged_by_the_namespace_it_names_alone(
    served: _Served, rules: _Rules, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a sweep with an org pattern, which the handler admits its caller for on
    the org and on no namespace, reads the rules of another namespace than the one the
    call names, or leaves another decision row than that namespace's."""
    admin = dataclasses.replace(served.wired.auth, roles=(Role.ORG_ADMIN,))
    served.wired.auth = admin
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(return_value=admin))
    served.pattern_scope = "org"
    applies = _rule(_NEVER)
    rules.stored = {("o", "n"): [applies], ("o", "mine"): [applies]}
    assert not served.send("http", "blacklist.sweep", _SWEEP).refused
    assert served.reached == ["swept namespace * scope org"]
    assert set(rules.read) == {("o", "mine")}
    assert rules.decided() == [("blacklist.sweep", "mine", "allow", False)]


def test_rules_of_the_patterns_namespace_that_cannot_be_read_refuse_the_sweep(
    served: _Served, rules: _Rules
) -> None:
    """Fails when, under `enforce`, a sweep with a pattern of a namespace whose rules
    cannot be read tombstones a row, or its refusal names no error: the op writes."""
    rules.unreadable = ("o", "n")
    answer = served.send("http", "blacklist.sweep", _SWEEP)
    assert answer.refused and answer.body["code"] == "POLICY_FORBIDDEN"
    assert answer.body["errors"] == ["policy gate: RuntimeError"]
    assert answer.body["enforcing_rules"] == []
    assert served.reached == []
    assert rules.decided() == [("blacklist.sweep", "n", "deny", True)]


_ROW_REACH = authz.row_reach  # the check itself, which `served` stands in
_SESSION_OF_N = ("session", json.dumps({"namespace": "n", "session_id": "s1"}))
_MIRROR = "acl-0123456789abcdef01234567"


def _no_token(monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    """A server that verifies no token, under `provider` ("" is the single-user one such
    a server takes), whose own org is `o`; the row check is the real one."""
    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    monkeypatch.setattr(settings, "identity_provider", provider)
    monkeypatch.setattr(settings, "self_signup_org", "o")
    monkeypatch.setattr(authz, "row_reach", _ROW_REACH)


def _status_with_no_token(served: _Served) -> _Answer:
    """`erasure.status` of the erasure over HTTP, with no `Authorization` header."""
    response = served.wired.http.post("/v1/erasure.status", json={"erasure_id": _ERASURE})
    said = response.json()
    refused = response.status_code != 200
    return _Answer(refused, said["detail"] if refused else said, response.status_code)


@pytest.mark.parametrize("provider", ["", "gateway"], ids=["single-user", "gateway"])
@pytest.mark.parametrize(
    "erased", [("namespace", "n"), _SESSION_OF_N], ids=["namespace", "session"]
)
def test_a_status_read_with_no_token_is_judged_by_the_rules_of_the_erasures_namespace(
    served: _Served,
    rules: _Rules,
    monkeypatch: pytest.MonkeyPatch,
    erased: tuple[str, str],
    provider: str,
) -> None:
    """Fails when `erasure.status` of the erasure of a namespace or of a session, sent
    with no token to a server that verifies none, serves anything of the erasure although
    a rule of its namespace denies the read, or leaves no decision row there. Its ledger
    row is filed in that namespace on a single-user server, whose own org is the
    erasure's, and under no org and no namespace on any other server, where it keeps the
    refusal's code and class without its message, which names the namespace and its
    rule. Fails also when, under a rule that does not deny, the read is not served or its
    decision not recorded."""
    _no_token(monkeypatch, provider)
    served.erased = erased
    op = "erasure.status"
    _is_refusal(_status_with_no_token(served), op, "http")
    assert served.reached == []
    assert rules.decided() == [(op, "n", "deny", True)]
    row = served.row()
    assert (row.org, row.namespace) == (("o", "n") if provider == "" else ("-", "-"))
    assert (row.success, row.error_code) == (False, "POLICY_FORBIDDEN")
    assert row.args["error_class"] == "PolicyForbiddenError"
    assert ("error" in row.args) == (provider == "")  # kept on a row in the erasure's namespace
    rules.stored[("o", "n")] = [_rule(_NEVER)]
    rules.decisions.clear()
    history_policy.invalidate()
    answer = _status_with_no_token(served)
    assert not answer.refused and answer.body["found"] is True
    assert served.reached == ["served"]
    assert rules.decided() == [(op, "n", "allow", False)]


@pytest.mark.parametrize(
    ("erased", "found"),
    [
        (("user_id", "u1"), True),
        (("namespace_list", json.dumps(["n", "mine"])), True),
        (("namespace", _MIRROR), False),
    ],
    ids=["a user", "a namespace list", "a mirror"],
)
def test_a_status_read_with_no_token_that_no_namespace_check_admits_reads_no_rule(
    served: _Served,
    rules: _Rules,
    monkeypatch: pytest.MonkeyPatch,
    erased: tuple[str, str],
    found: bool,
) -> None:
    """Fails when `erasure.status` sent with no token reads a rule or leaves a decision
    row for the erasure of a user or of a list of namespaces, which names no single
    namespace and is served, or for an erasure whose scope names a mirror alone, which
    only a platform admin's token reads and is answered as an unknown id."""
    _no_token(monkeypatch, "")
    served.erased = erased
    answer = _status_with_no_token(served)
    assert not answer.refused and answer.body["found"] is found
    assert (rules.read, rules.decisions) == ([], [])
