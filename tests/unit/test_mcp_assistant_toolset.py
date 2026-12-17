"""`?toolset=assistant` is a fixed set of reads, and nothing else is callable on it.

The listing carries exactly the roster's read-only ops (no `loom_op`, no `loom_search`); a
`tools/call` for any other tool is refused before its handler, whatever the token allows;
`loom_op` is not routed; and every call is ledgered as consumer `loom-assistant` with the
reads that record usage told not to, whatever the model sent.
"""

from __future__ import annotations

import asyncio
import contextvars
import re
from typing import Any, get_args

import pytest

import server.transport.mcp as mcp
from server.operations.registry import OPERATIONS_BY_NAME
from server.operations.toolsets import (
    ASSISTANT_FORCED_ARGS,
    ASSISTANT_NAMED_AGENT_OPS,
    MCP_ASSISTANT_OPS,
    MCP_TOOLSETS,
    assistant_ops,
    is_assistant,
    is_toolset,
    op_toolsets,
)
from server.settings import settings
from server.transport import mcp_call, mcp_op, mcp_primer
from server.transport.mcp_schemas import PLUGIN_SCHEMA_PROFILE
from tests.unit._mcp_request import handle_request
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run


@pytest.fixture(autouse=True)
def _no_ch_default_context(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _empty(auth: Any, defaults: Any = None) -> str:
        return ""

    monkeypatch.setattr(mcp_primer, "_caller_default_context", _empty)


def _listed(toolset: str) -> set[str]:
    return {d["name"] for d in asyncio.run(mcp._tools_descriptor(toolset=toolset))}


def test_the_roster_is_reads_only_and_every_op_exists() -> None:
    assert "assistant" in MCP_TOOLSETS
    for name in MCP_ASSISTANT_OPS:
        assert OPERATIONS_BY_NAME[name].read_only, name
    # Every forced argument is a field of the op it is forced on.
    for name, forced in ASSISTANT_FORCED_ARGS.items():
        assert name in MCP_ASSISTANT_OPS
        assert set(forced) <= set(OPERATIONS_BY_NAME[name].input_model.model_fields)


def test_the_listing_is_exactly_the_roster(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "mcp_code_tools", False)
    expected = {OPERATIONS_BY_NAME[n].mcp_tool_name for n in MCP_ASSISTANT_OPS}
    assert _listed("assistant") == expected
    assert "loom_op" not in expected and "loom_search" not in expected


def test_assistant_never_joins_a_union() -> None:
    assert is_assistant("assistant") and is_assistant("Assistant")
    assert not is_assistant("assistant+core")
    # A union naming it is no toolset at all: the deployment default lists instead.
    assert not is_toolset("assistant+core")


def _call(name: str, arguments: dict[str, Any], toolset: str = "assistant") -> dict[str, Any]:
    return asyncio.run(
        mcp_call._call_tool(1, {"name": name, "arguments": arguments}, None, None, "", toolset)
    )


class _Stop(Exception):
    pass


@pytest.fixture
def bound(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The arguments each call reached identity binding with; the call stops there."""
    seen: list[dict[str, Any]] = []

    async def _bind(op: Any, arguments: dict[str, Any], auth: Any, client_name: Any) -> Any:
        seen.append(dict(arguments))
        raise _Stop

    monkeypatch.setattr(mcp_call, "_bind_caller_identity", _bind)
    return seen


@pytest.mark.parametrize("tool", ["loom_memory_set", "loom_memory_delete", "loom_op", "nope"])
def test_a_tool_outside_the_roster_is_refused_before_its_handler(
    bound: list[dict[str, Any]], tool: str
) -> None:
    out = _call(tool, {"key": "k", "value": "v"})
    assert out["result"]["isError"] is True
    assert "not available on the assistant toolset" in out["result"]["content"][0]["text"]
    assert out["result"]["structuredContent"]["code"] == mcp_op.UNKNOWN_OP
    assert bound == []


def test_a_read_outside_the_roster_is_refused_too(bound: list[dict[str, Any]]) -> None:
    op = OPERATIONS_BY_NAME["memory.search_trace_log"]
    assert op.read_only and op.name not in MCP_ASSISTANT_OPS
    assert _call(op.mcp_tool_name, {})["result"]["isError"] is True
    assert bound == []


def test_forced_arguments_and_the_consumer_override_the_model(
    bound: list[dict[str, Any]],
) -> None:
    search = OPERATIONS_BY_NAME["memory.search"].mcp_tool_name
    with pytest.raises(_Stop):
        _call(
            search,
            {"query": "q", "auto_touch": True, "consumer": "someone-else", "run_id": "task-1"},
        )
    ask = OPERATIONS_BY_NAME["memory.ask"].mcp_tool_name
    with pytest.raises(_Stop):
        _call(ask, {"query": "q", "reinforce": True, "run_id": "task-2"})
    assert bound[0]["auto_touch"] is False and bound[0]["explain"] is False
    assert bound[0]["consumer"] == "loom-assistant"
    # A call's own run would take its rows out of the answer's run.
    assert "run_id" not in bound[0]
    assert (
        bound[1]["reinforce"] is False
        and "run_id" not in bound[1]
        and bound[1]["consumer"] == "loom-assistant"
    )


def test_the_worklist_limit_is_forced_and_hidden(bound: list[dict[str, Any]]) -> None:
    listed = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="assistant"))}
    props = listed["loom_namespace_worklist"]["inputSchema"]["properties"]
    # The window stays for a host; the limit is the connection's, so it is not offered.
    assert "limit" not in props and "window_days" in props
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {"limit": 100, "window_days": 7})
    assert bound[0]["limit"] == 5 and bound[0]["window_days"] == 7
    # Another listing serves the op's own limit.
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {"limit": 100}, toolset="readonly")
    assert bound[1]["limit"] == 100


def test_the_worklist_tool_offers_kinds_with_at_most_one_value(
    bound: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda name, auth, **k: rows.append((name, k["error_code"], k.get("consumer", ""))),
    )
    listed = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="assistant"))}
    kinds = listed["loom_namespace_worklist"]["inputSchema"]["properties"]["kinds"]
    # An array of names and nothing else: no null alternative, since an absent list is
    # sent as an empty one.
    assert kinds == {"type": "array", "items": {"type": "string", "maxLength": 64}, "maxItems": 1}
    # A call that names no kind lists none; one name is kept.
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {})
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {"kinds": ["conflict"]})
    assert [b["kinds"] for b in bound] == [[], ["conflict"]]
    assert rows == []
    # A null would list every kind in the op: here it names none, as an absent list does.
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {"kinds": None})
    assert bound.pop()["kinds"] == []
    # Two names are refused before the handler, and the refusal is the assistant's.
    out = _call("loom_namespace_worklist", {"kinds": ["conflict", "proposal"]})["result"]
    assert out["isError"] is True
    assert out["structuredContent"]["code"] == "VALIDATION_FAILED"
    assert out["content"][0]["text"] == (
        "`kinds` takes at most one value on this connection; name one kind a call."
    )
    assert len(bound) == 2
    assert rows == [("namespace.worklist", "VALIDATION_FAILED", "loom-assistant")]
    # Another toolset keeps the caller's list and offers the op's own bound.
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {"kinds": ["conflict", "proposal"]}, toolset="readonly")
    assert bound[2]["kinds"] == ["conflict", "proposal"]
    with pytest.raises(_Stop):
        _call("loom_namespace_worklist", {}, toolset="readonly")
    assert "kinds" not in bound[3]


def test_other_toolsets_keep_the_model_arguments(bound: list[dict[str, Any]]) -> None:
    ask = OPERATIONS_BY_NAME["memory.ask"].mcp_tool_name
    with pytest.raises(_Stop):
        _call(ask, {"query": "q", "reinforce": True, "consumer": "c"}, toolset="readonly")
    assert bound[0] == {"query": "q", "reinforce": True, "consumer": "c"}


def test_the_hidden_plane_searches_open_on_the_assistant_toolset_only(
    bound: list[dict[str, Any]],
) -> None:
    search = OPERATIONS_BY_NAME["memory.search"].mcp_tool_name
    refused = _call(search, {"query": "q"}, toolset="readonly")["result"]
    assert refused["isError"] and refused["structuredContent"]["code"] == "OP_NOT_ON_MCP"
    assert bound == []
    with pytest.raises(_Stop):
        _call(search, {"query": "q"})
    assert len(bound) == 1


def test_tune_apply_is_on_no_assistant_roster() -> None:
    """Fails when the op that applies drafts joins the assistant's roster or a curated
    one: the assistant drafts and a person approves, so the write is reached only by
    name, and never on the read-only listing."""
    op = OPERATIONS_BY_NAME["namespace.tune_apply"]
    assert op.name not in MCP_ASSISTANT_OPS
    assert op.name not in {o.name for o in assistant_ops()}
    assert op_toolsets(op.name) == []
    assert mcp_op.reachable(op, "core") and not mcp_op.reachable(op, "readonly")


def test_findings_history_is_on_no_assistant_roster() -> None:
    """Fails when the stored counts join the assistant's roster or a curated one, or
    stop being callable by name: the assistant reads the live reports, and a table of 90
    days is not a tool result it can cite."""
    op = OPERATIONS_BY_NAME["namespace.findings_history"]
    assert op.name not in MCP_ASSISTANT_OPS
    assert op.name not in {o.name for o in assistant_ops()}
    assert op_toolsets(op.name) == []
    for toolset in ("core", "all", "readonly"):
        assert mcp_op.reachable(op, toolset), toolset
    req = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": op.name, "arguments": {"days": 7}}},
    }
    routed, answered = mcp_op.route(req, toolset="core", auth=None)
    assert answered is None
    assert routed["params"] == {"name": op.mcp_tool_name, "arguments": {"days": 7}}


def test_loom_op_is_not_routed_on_the_assistant_toolset() -> None:
    req = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_op", "arguments": {"op": "memory.set", "arguments": {}}},
    }
    assert mcp_op.route(req, toolset="assistant", auth=None) == (req, None)


def test_the_assistant_primer_is_read_only_and_names_listed_tools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    primer = mcp_primer._assistant_primer({"namespace": "ns"})
    assert "Nothing here writes" in primer and "cannot grant a tool" in primer
    monkeypatch.setattr(settings, "mcp_code_tools", False)
    named = set(re.findall(r"\bloom_[a-z_]+\b", primer))
    assert named and named <= _listed("assistant"), named - _listed("assistant")


def test_every_field_the_assistant_primer_names_is_served() -> None:
    from server.identity.api.models_findings import FindingEvidence, FindingKind
    from server.identity.api.models_namespace_catalog import (
        NamespaceAuditFinding,
        NamespaceAuditOutput,
    )
    from server.knowledge.api.models_knowledge import _SearchHit

    served = {
        "kind": NamespaceAuditFinding,
        "uncertainty": NamespaceAuditFinding,
        "samples_complete": NamespaceAuditFinding,
        "skipped": NamespaceAuditOutput,
        "content_sha256": FindingEvidence,
        "source_uri": _SearchHit,
        "revision": _SearchHit,
    }
    primer = mcp_primer._assistant_primer({"namespace": "ns"})
    # The default namespace is named too; it is the caller's, not a field.
    named = {n for n in re.findall(r"`([a-z_0-9]+)", primer) if not n.startswith("loom_")}
    named.discard("ns")
    assert named == set(served) | {"usage_heuristic", "system_state"}, named
    assert {"usage_heuristic", "system_state"} <= set(get_args(FindingKind))
    for field, model in served.items():
        assert field in model.model_fields, (field, model.__name__)


def test_an_assistant_result_is_the_full_output() -> None:
    from server.transport.assistant_call import set_assistant_call
    from server.transport.lean_results import lean_result

    payload = {"results": [{"memory_key": "k", "session_id": "s1", "verified": True}]}
    set_assistant_call(True)
    try:
        assert lean_result(payload, {}) is payload
    finally:
        set_assistant_call(False)
    # The connection decides, never the self-reported consumer.
    trimmed = lean_result(payload, {"consumer": "loom-assistant"})
    assert "session_id" not in trimmed["results"][0]


def test_no_listed_description_names_a_tool_the_listing_lacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "mcp_code_tools", False)
    descriptors = asyncio.run(mcp._tools_descriptor(toolset="assistant"))
    listed = {d["name"] for d in descriptors}
    for d in descriptors:
        named = set(re.findall(r"\bloom_[a-z_]+\b", d["description"]))
        assert named <= listed, (d["name"], named - listed)


@pytest.mark.parametrize(
    "defaults",
    [{"namespace": "", "readable": ["a", "b"]}, {"namespace": "", "readable": []}],
)
def test_the_assistant_primer_for_a_token_with_no_default_namespace(
    defaults: dict[str, Any],
) -> None:
    primer = mcp_primer._assistant_primer(defaults)
    assert "loom_search" not in primer
    assert "no default namespace" in primer
    assert all(f"`{ns}`" in primer for ns in defaults["readable"])


def test_the_catalogue_reports_the_assistant_roster() -> None:
    from server.operations.toolsets import op_toolsets

    for name in MCP_ASSISTANT_OPS:
        assert "assistant" in op_toolsets(name), name
    # A hidden op on the roster is listed there only.
    assert op_toolsets("memory.search") == ["assistant"]
    assert "assistant" not in op_toolsets("memory.set")


def test_the_listing_offers_no_argument_the_connection_overwrites(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "mcp_code_tools", False)
    by_name = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="assistant"))}
    for op_name, forced in ASSISTANT_FORCED_ARGS.items():
        props = by_name[OPERATIONS_BY_NAME[op_name].mcp_tool_name]["inputSchema"]["properties"]
        assert not set(forced) & set(props), op_name
    # No assistant tool offers a run of its own.
    assert not any("run_id" in d["inputSchema"].get("properties", {}) for d in by_name.values())
    # Other listings keep them.
    atomic = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="atomic"))}
    assert "reinforce" in atomic["loom_memory_ask"]["inputSchema"]["properties"]


def test_an_unknown_tool_name_writes_no_ledger_row(
    bound: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: list[tuple[str, str]] = []
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda name, *a, **k: rows.append((name, k.get("consumer", ""))),
    )
    _call("x" * 500, {})
    _call("loom_memory_set", {})
    # A refused call is the assistant's too, so an operator finds it by its consumer.
    assert rows == [("memory.set", "loom-assistant")]


def test_an_assistant_call_opens_no_session_run() -> None:
    from server.transport.assistant_call import set_assistant_call

    op = OPERATIONS_BY_NAME["memory.search"]
    defaults = {"org": "o", "namespace": "ns", "agent": "a"}
    set_assistant_call(True)
    try:
        assert mcp_call._stamp_session_run(op, {"query": "q"}, defaults, "sess-1") == (None, False)
    finally:
        set_assistant_call(False)
    # A self-reported inspector consumer on another connection keeps its run.
    caller, _ = mcp_call._stamp_session_run(op, {"consumer": "loom-ui"}, defaults, "sess-1")
    assert caller is not None


def test_an_assistant_call_through_the_call_path_opens_no_session_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The connection is known before the run phase, so the run phase opens none."""
    seen: list[tuple[Any, bool]] = []
    real = mcp_call._stamp_session_run

    async def _defaults(*a: Any, **k: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "a"}

    def _stamp(op: Any, arguments: dict[str, Any], defaults: Any, sid: str) -> Any:
        seen.append(real(op, arguments, defaults, sid))
        raise _Stop

    monkeypatch.setattr("server.transport.mcp_call._caller_defaults", _defaults)
    monkeypatch.setattr(mcp_call, "_stamp_session_run", _stamp)
    search = OPERATIONS_BY_NAME["memory.search"].mcp_tool_name
    with pytest.raises(_Stop):
        asyncio.run(
            mcp_call._call_tool(
                1, {"name": search, "arguments": {"query": "q"}}, None, None, "sess-1", "assistant"
            )
        )
    assert seen == [(None, False)]


@pytest.mark.parametrize("method", ["initialize", "prompts/get"])
def test_initialize_and_the_prompt_write_no_profile_read_row(
    monkeypatch: pytest.MonkeyPatch, method: str
) -> None:
    emitted: list[Any] = []
    monkeypatch.setattr(mcp_primer, "_emit_mcp_event", lambda **k: emitted.append(k))

    async def _emit_init(*a: Any, **k: Any) -> None:
        emitted.append("initialize")

    monkeypatch.setattr(mcp, "_emit_initialize_event", _emit_init)

    async def _defaults(*a: Any, **k: Any) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "a"}

    monkeypatch.setattr(mcp_primer, "_caller_defaults", _defaults)
    params = {"name": "loom"} if method == "prompts/get" else {}
    req = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    out = asyncio.run(handle_request(req, auth=object(), toolset="assistant"))
    assert out is not None and "result" in out
    assert emitted == []
    # Elsewhere the prompt is a profile read and leaves its row.
    asyncio.run(handle_request(req, auth=object(), toolset="core"))
    assert emitted


def test_the_prompt_and_resource_describe_the_assistant_primer() -> None:
    assert (
        "read-only investigation" in mcp_primer._prompts_descriptor("assistant")[0]["description"]
    )
    assert "persona" in mcp_primer._prompts_descriptor("core")[0]["description"]
    assert "read-only" in mcp_primer._resources_descriptor("assistant")[0]["description"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.asyncio
async def test_namespace_summary_counts_a_dashboard_write_but_no_inspector_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.api.models_namespace_catalog import NamespaceSummaryInput
    from server.identity.app import namespace_summary

    def call(operation: str, agent: str, consumer: str) -> str:
        return (
            "INSERT INTO loom.agent_events (org, namespace, agent, operation, consumer, ts) "
            f"VALUES ('o', 'ns', '{agent}', '{operation}', '{consumer}', now())"
        )

    rows = [
        call("memory.search", "bot", ""),
        # A person editing or deleting a memory from the dashboard uses the namespace.
        call("memory.set", "alice", "loom-ui"),
        call("memory.delete", "carol", "loom-ui"),
        # The dashboard's and the assistant's reads only look at it.
        call("memory.search", "alice", "loom-ui"),
        call("memory.search", "helper", "loom-assistant"),
    ]

    class _Local:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            if "FROM loom.agent_events" not in sql:
                return []
            return run([ddl("agent_events"), ddl("agent_events_private"), *rows], sql, params)

        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            found = await self.query_all(sql, params)
            return found[0] if found else None

    monkeypatch.setattr(namespace_summary, "get_client", lambda: _Local())
    out = await namespace_summary.handle_namespace_summary(
        NamespaceSummaryInput(org="o", namespace="ns")
    )
    assert (out.recent_writes, out.recent_recalls, out.distinct_agents) == (1, 1, 3)


def test_a_screened_refusal_on_the_assistant_connection_carries_its_consumer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth.jwt import AuthInfo
    from server.observability import events
    from server.operations.base import Role
    from server.transport import mcp_auth

    emitted: list[Any] = []

    class _Emitter:
        def emit(self, event: Any) -> None:
            emitted.append(event)

    monkeypatch.setattr(events, "get_emitter", lambda: _Emitter())
    monkeypatch.setattr("server.observability.ledger.get_emitter", lambda: _Emitter())

    async def _no(*_a: Any) -> tuple[bool, bool]:
        return False, False

    monkeypatch.setattr(mcp_auth, "_may_read", _no)
    eve = AuthInfo(
        subject="eve", org="eve-org", namespaces=(), roles=(Role.VIEWER,), is_service_account=False
    )
    for arguments in ({"org": "acme", "memory_key": "k"}, {"namespace": "n", "memory_key": "k"}):
        req = {"id": 1, "method": "tools/call", "params": {"name": "loom_memory_get"}}
        req["params"]["arguments"] = arguments  # type: ignore[index]
        assert asyncio.run(mcp_auth._screen_tool_call(req, eve, consumer="loom-assistant"))
    assert [(e.error_code, e.consumer) for e in emitted] == [
        ("ORG_MISMATCH", "loom-assistant"),
        ("NAMESPACE_NOT_ACCESSIBLE", "loom-assistant"),
    ]


@pytest.mark.parametrize(("query", "assistant"), [("?toolset=assistant", True), ("", False)])
def test_the_endpoint_ledgers_a_screened_refusal_as_the_connections(
    monkeypatch: pytest.MonkeyPatch, query: str, assistant: bool
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.auth.jwt import mint_token
    from server.observability import events

    emitted: list[Any] = []

    class _Emitter:
        def emit(self, event: Any) -> None:
            emitted.append(event)

    monkeypatch.setattr(events, "get_emitter", lambda: _Emitter())
    monkeypatch.setattr("server.observability.ledger.get_emitter", lambda: _Emitter())
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    app = FastAPI()
    mcp.attach(app)
    tok = mint_token(
        subject="viewer@dev", org="dev", namespaces=["alpha"], roles=["viewer"], ttl_seconds=300
    )
    call = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "loom_memory_get", "arguments": {"org": "other", "memory_key": "k"}},
    }
    r = TestClient(app).post(f"/mcp{query}", json=call, headers={"Authorization": f"Bearer {tok}"})
    assert r.json()["result"]["structuredContent"]["code"] == "ORG_MISMATCH"
    (row,) = [e for e in emitted if e.error_code == "ORG_MISMATCH"]
    # On the assistant connection the refusal is its own; elsewhere the token's class.
    assert (row.consumer == "loom-assistant") is assistant


def _model_fields(model: Any, out: set[str], seen: set[Any]) -> set[str]:
    """Every field name of `model` and of the models nested in its fields, and
    every literal value a field takes (a text may name an enum value)."""
    from pydantic import BaseModel

    for arg in get_args(model):
        if isinstance(arg, str):
            out.add(arg)
        _model_fields(arg, out, seen)
    if isinstance(model, type) and issubclass(model, BaseModel) and model not in seen:
        seen.add(model)
        for name, field in model.model_fields.items():
            out.add(name)
            _model_fields(field.annotation, out, seen)
    return out


def test_every_field_an_assistant_description_names_is_served() -> None:
    from server.transport.mcp_descriptions import ASSISTANT_TOOL_DESCRIPTIONS
    from server.transport.mcp_op import OP_MENTION, TOOLS_BY_NAME

    for name, text in ASSISTANT_TOOL_DESCRIPTIONS.items():
        # The op's own fields, and those of an op the text sends the model to,
        # named by op name or tool name.
        ops = [OPERATIONS_BY_NAME[name]]
        ops += [TOOLS_BY_NAME[t] for t in re.findall(r"loom_[a-z_]+", text) if t in TOOLS_BY_NAME]
        ops += [
            OPERATIONS_BY_NAME[o]
            for o in re.findall(rf"\b{OP_MENTION}\b", text)
            if o in OPERATIONS_BY_NAME
        ]
        served: set[str] = set()
        for op in ops:
            _model_fields(op.input_model, served, set())
            _model_fields(op.output_model, served, set())
        named = set(re.findall(r"`([a-z_0-9]+)", text)) - {"true", "false"}
        assert named <= served, (name, named - served)


@pytest.mark.parametrize(
    ("op_name", "on_assistant", "agent"),
    [
        # The assistant's own client holds no rows: an ask reads across agents and a
        # brief is about the namespace's top writer.
        ("memory.ask", True, "*"),
        ("mentor.brief", True, ""),
        # Elsewhere the client's agent fills in, as before.
        ("memory.ask", False, "claude-code"),
        ("mentor.brief", False, "claude-code"),
    ],
)
def test_an_assistant_read_naming_no_agent_keeps_the_ops_default(
    monkeypatch: pytest.MonkeyPatch, op_name: str, on_assistant: bool, agent: str
) -> None:
    from server.transport.assistant_call import set_assistant_call

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "claude-code", "user_id": "-"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr("server.transport.mcp_identity.caller_org", lambda auth: "o")
    arguments: dict[str, Any] = {"query": "when is the deploy window?"}
    set_assistant_call(on_assistant)
    try:
        asyncio.run(
            mcp_call._bind_caller_identity(OPERATIONS_BY_NAME[op_name], arguments, None, None)
        )
    finally:
        set_assistant_call(False)
    assert arguments["agent"] == agent
    # An agent the model names is kept on any connection.
    named: dict[str, Any] = {"query": "q", "agent": "writer"}
    set_assistant_call(True)
    try:
        asyncio.run(mcp_call._bind_caller_identity(OPERATIONS_BY_NAME[op_name], named, None, None))
    finally:
        set_assistant_call(False)
    assert named["agent"] == "writer"


@pytest.mark.parametrize("op_name", ["memory.aggregate", "memory.provenance"])
def test_an_assistant_read_of_one_writers_rows_needs_the_writer_named(
    monkeypatch: pytest.MonkeyPatch, op_name: str
) -> None:
    from pydantic import ValidationError

    from server.transport.assistant_call import set_assistant_call

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "o", "namespace": "ns", "agent": "claude-code", "user_id": "-"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr("server.transport.mcp_identity.caller_org", lambda auth: "o")
    op = OPERATIONS_BY_NAME[op_name]
    arguments: dict[str, Any] = {"memory_key": "k", "agg_func": "count"}
    set_assistant_call(True)
    try:
        asyncio.run(mcp_call._bind_caller_identity(op, arguments, None, None))
    finally:
        set_assistant_call(False)
    # Refused for the missing writer, not answered empty under the client's own agent.
    with pytest.raises(ValidationError, match="agent"):
        op.input_model(**arguments)


def test_the_summary_keeps_a_dashboard_change_to_a_memory_and_no_read() -> None:
    from server.identity.app.namespace_summary import _memory_changes

    changes = set(_memory_changes())
    assert {"memory.set", "memory.delete", "memory.pin", "memory.update"} <= changes
    # An admin's read, and anything outside memory (the dashboard's page-view vitals).
    assert not {"memory.dedup_list", "memory.exposure_summary", "ui.vitals"} & changes


def test_every_argument_an_assistant_description_asks_for_is_listed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport.mcp_descriptions import ASSISTANT_TOOL_DESCRIPTIONS

    monkeypatch.setattr(settings, "mcp_code_tools", True)
    listed = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="assistant"))}
    for name, text in ASSISTANT_TOOL_DESCRIPTIONS.items():
        op = OPERATIONS_BY_NAME[name]
        if op.mcp_tool_name not in listed:
            continue
        props = listed[op.mcp_tool_name]["inputSchema"]["properties"]
        inputs = set(re.findall(r"`([a-z_0-9]+)", text)) & set(op.input_model.model_fields)
        # A strict client sends only listed properties: an argument the text asks for
        # (the writer's `agent` on an aggregate) must be one it can send.
        assert inputs <= set(props), (name, inputs - set(props))
    provenance = listed["loom_memory_provenance"]["inputSchema"]["properties"]
    # The writer's whole identity, so a row written in a session or for a user is found.
    assert {"agent", "user_id", "session_id"} <= set(provenance)
    # A read that is refused without the writer lists it as required.
    for name in ASSISTANT_NAMED_AGENT_OPS:
        schema = listed[OPERATIONS_BY_NAME[name].mcp_tool_name]["inputSchema"]
        assert "agent" in schema["required"], name
    for tool in ("loom_code_search", "loom_namespace_inventory"):
        props = set(listed[tool]["inputSchema"]["properties"])
        assert not {"agent", "user_id", "session_id"} & props, tool


def test_every_roster_read_of_one_writer_is_named() -> None:
    """A roster read whose `agent` is required and that neither reads across agents nor
    falls back by itself must be one the assistant refuses without a writer."""
    for name in MCP_ASSISTANT_OPS:
        field = OPERATIONS_BY_NAME[name].input_model.model_fields.get("agent")
        exact = field is not None and field.is_required()
        exempt = name in mcp_call._MCP_CROSS_AGENT_READS
        assert (exact and not exempt) == (name in ASSISTANT_NAMED_AGENT_OPS), name


def _home_pick(monkeypatch: pytest.MonkeyPatch, admits: Any) -> None:
    """The default an unaddressed call lands in is `personal-alice`, a namespace the token
    may write; the gate admits a claim where `admits(namespace)` says."""
    from server.auth import authz
    from server.identity.app import caller_home

    async def _pick(*_: Any) -> str:
        return "personal-alice"

    async def _admits(self: Any, namespace: str, role: Any) -> bool:
        return bool(admits(namespace))

    monkeypatch.setattr(settings, "identity_provider", "trust-network")
    monkeypatch.setattr(caller_home, "_pick_default", _pick)
    monkeypatch.setattr(authz.CachedGate, "admits", _admits)


@pytest.mark.parametrize(
    ("assistant", "claimed", "namespace"),
    [
        (True, ["acme-handbook"], "acme-handbook"),  # the answer token's one namespace
        (True, [], "personal-alice"),  # a token naming none keeps the home pick
        (False, ["acme-handbook"], "personal-alice"),  # every other toolset: unchanged
    ],
)
def test_an_assistant_call_reads_the_namespace_its_token_names(
    monkeypatch: pytest.MonkeyPatch, assistant: bool, claimed: list[str], namespace: str
) -> None:
    # The home pick prefers a namespace the token may write: its subject's personal one,
    # never where a viewer token minted for one namespace reads.
    from server.transport import mcp_identity

    monkeypatch.setattr(mcp_identity, "caller_org", lambda _: "acme")
    _home_pick(monkeypatch, lambda ns: True)
    from server.operations.base import Role
    from tests.unit.principals import principal

    token = principal(Role.VIEWER, org="acme", namespaces=tuple(claimed))
    defaults = asyncio.run(mcp_identity._caller_defaults(token, assistant=assistant))
    assert defaults is not None and defaults["namespace"] == namespace


def test_an_assistant_call_reads_its_first_claim_the_gate_admits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Through the call's own connection (no `assistant=`), with the real claim filter: a
    # claim the gate refuses is skipped, and a token never reads past what it names.
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport import mcp_identity
    from server.transport.assistant_call import set_assistant_call

    _home_pick(monkeypatch, lambda ns: ns != "revoked-ns")
    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("revoked-ns", "acme-handbook"),
        roles=(Role.VIEWER,),
        is_service_account=True,
    )

    async def _run() -> dict[str, Any] | None:
        set_assistant_call(True)
        return await mcp_identity._caller_defaults(auth)

    defaults = asyncio.run(_run())
    assert defaults is not None and defaults["namespace"] == "acme-handbook"


def test_an_assistant_tool_call_naming_no_namespace_is_filled_with_the_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The whole fill of a tools/call's arguments, as the assistant's agent sends them.
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport.assistant_call import set_assistant_call

    _home_pick(monkeypatch, lambda ns: True)
    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("acme-handbook",),
        roles=(Role.VIEWER,),
        is_service_account=True,
    )
    arguments: dict[str, Any] = {"query": "when is the deploy window?"}

    async def _run() -> None:
        set_assistant_call(True)
        await mcp_call._bind_caller_identity(
            OPERATIONS_BY_NAME["memory.search"], arguments, auth, None
        )

    asyncio.run(_run())
    assert arguments["org"] == "acme" and arguments["namespace"] == "acme-handbook"


# Per op: a call acting in an org this cell holds, one in the token's own org, the output.
_HELD_ORG_CALLS: dict[str, tuple[dict[str, Any], dict[str, Any], dict[str, Any]]] = {
    "memory.search": (
        {"org": "acme", "namespace": "team", "query": "q"},
        {"namespace": "team", "query": "q"},
        {"results": [], "embedding_model": "fake"},
    ),
    # Naming no org, a code read acts in the code plane's org.
    "code.search": (
        {"namespace": "code-repo", "query": "q"},
        {"org": "o", "namespace": "code-repo", "query": "q"},
        {"results": [], "route": "hybrid"},
    ),
}


def _admin_of_unheld_org(monkeypatch: pytest.MonkeyPatch) -> Any:
    """A platform admin of org `o` on cell `eu-1`, which does not hold `o` and holds `acme`
    (the code plane's org too)."""
    from server.auth import tenancy
    from server.operations.base import Role
    from tests.unit.ch_fake import RecordingCH
    from tests.unit.principals import principal

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "code_org", "acme")
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(tenancy, "_held", {"acme"})
    tenancy._not_held.clear()
    tenancy._elsewhere.clear()
    RecordingCH(strict=False).install(monkeypatch)
    return principal(Role.PLATFORM_ADMIN, org="o", namespaces=("alice",), service_account=False)


@pytest.fixture
def admin_of_org_elsewhere(monkeypatch: pytest.MonkeyPatch) -> Any:
    """`_admin_of_unheld_org`, with `o` placed in cell `us-1`."""
    from server.auth import tenancy

    admin = _admin_of_unheld_org(monkeypatch)
    tenancy._elsewhere.put("o", "us-1")
    return admin


def _fake_handler(monkeypatch: pytest.MonkeyPatch, op_name: str) -> list[tuple[str, str]]:
    """Install a handler for `op_name` that answers `_HELD_ORG_CALLS`' output; the
    (org, namespace) of each call it ran."""
    import dataclasses

    ran: list[tuple[str, str]] = []
    base = OPERATIONS_BY_NAME[op_name]

    async def _handler(inp: Any) -> Any:
        ran.append((inp.org, inp.namespace))
        return base.output_model(**_HELD_ORG_CALLS[op_name][2])

    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, base.mcp_tool_name, dataclasses.replace(base, handler=_handler)
    )
    return ran


def _call_as(auth: Any, op_name: str, args: dict[str, Any], toolset: str) -> dict[str, Any]:
    params = {"name": OPERATIONS_BY_NAME[op_name].mcp_tool_name, "arguments": dict(args)}
    return asyncio.run(mcp_call._call_tool(1, params, auth, None, "", toolset))["result"]


@pytest.mark.parametrize("op_name", sorted(_HELD_ORG_CALLS))
def test_an_assistant_call_in_a_held_org_runs_when_the_tokens_own_org_is_elsewhere(
    monkeypatch: pytest.MonkeyPatch, admin_of_org_elsewhere: Any, op_name: str
) -> None:
    # The defaults read finds no claim the token may read here, as every other toolset's
    # does, and the gate authorizes the call where it acts. A call in the token's own org
    # still answers WRONG_CELL.
    held_call, own_call, _output = _HELD_ORG_CALLS[op_name]
    ran = _fake_handler(monkeypatch, op_name)
    result = _call_as(admin_of_org_elsewhere, op_name, held_call, "assistant")
    assert result["isError"] is False, result
    assert ran == [("acme", held_call["namespace"])]
    refused = _call_as(admin_of_org_elsewhere, op_name, own_call, "assistant")
    assert refused["isError"] is True and len(ran) == 1
    assert refused["structuredContent"]["code"] == "WRONG_CELL"
    assert "'o'" in refused["content"][0]["text"]


@pytest.mark.parametrize("toolset", ["assistant", "coding"])
def test_a_call_in_a_held_org_runs_while_a_first_cells_directory_answers_attaching(
    monkeypatch: pytest.MonkeyPatch, toolset: str
) -> None:
    # There the cell check answers 503 for an org it does not hold and a principal that
    # places none. The token's own org is not held, so its defaults are not read, and the
    # gate authorizes the org the call acts in.
    from unittest.mock import AsyncMock

    from server.auth import tenancy
    from server.core import cell, cell_router, pg

    admin = _admin_of_unheld_org(monkeypatch)
    monkeypatch.setattr(settings, "cell_router_url", "https://router.test")
    monkeypatch.setattr(settings, "cell_router_token", "lcr_" + "0" * 128)
    monkeypatch.setattr(cell, "is_first", lambda: True)
    monkeypatch.setattr(cell, "mode", lambda: "enforced")
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value="attaching"))

    async def _holds(sql: str, org: str) -> None:
        assert (sql, org) == (tenancy._HOLDS, "o")

    monkeypatch.setattr(pg, "fetchval", _holds)
    ran = _fake_handler(monkeypatch, "code.search")
    result = _call_as(admin, "code.search", {"namespace": "code-repo", "query": "q"}, toolset)
    assert result["isError"] is False, result
    assert ran == [("acme", "code-repo")]


def test_the_assistant_primer_renders_when_the_tokens_own_org_is_elsewhere(
    admin_of_org_elsewhere: Any,
) -> None:
    # The `initialize` instructions and the `loom` prompt read the same defaults.
    primer = asyncio.run(mcp_primer._loom_primer_text(admin_of_org_elsewhere, toolset="assistant"))
    assert "can read no namespace of its own org `o` here" in primer
    assert "name the org and the namespace on each call" in primer


def test_an_org_scoped_token_whose_org_is_elsewhere_gets_a_primer_and_the_gates_refusal(
    monkeypatch: pytest.MonkeyPatch, admin_of_org_elsewhere: Any
) -> None:
    # Its claims are its own org's, which reads none here: the assistant primer renders,
    # and a code read in the code plane's org is the gate's to refuse.
    from server.operations.base import Role
    from tests.unit.principals import principal

    member = principal(Role.VIEWER, org="o", namespaces=("team",), service_account=False)
    primer = asyncio.run(mcp_primer._loom_primer_text(member, toolset="assistant"))
    assert "This token has no default namespace and can read no namespace." in primer
    ran = _fake_handler(monkeypatch, "code.search")
    result = _call_as(member, "code.search", {"namespace": "code-repo", "query": "q"}, "assistant")
    assert result["isError"] is True and ran == []
    assert result["structuredContent"]["code"] == "AUTH_INSUFFICIENT"
    assert "acme/code-repo" in result["content"][0]["text"] and "us-1" not in str(result)


def _recording_cell(monkeypatch: pytest.MonkeyPatch) -> set[str]:
    """`_admin_of_unheld_org`'s cell, recording new orgs: the orgs its Postgres holds."""
    from unittest.mock import AsyncMock

    from server.auth import tenancy
    from server.core import cell, cell_router, pg

    recorded = {"acme"}

    async def _fetchval(sql: str, org: str) -> bool:
        if sql == tenancy._RECORD:
            recorded.add(org)
            return True
        assert sql == tenancy._HOLDS
        return org in recorded

    monkeypatch.setattr(cell, "mode", lambda: "recording")
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value="attaching"))
    monkeypatch.setattr(pg, "fetchval", _fetchval)
    return recorded


@pytest.mark.parametrize("org_wide", [False, True])
def test_on_a_recording_cell_a_cross_org_callers_own_org_is_recorded_with_its_default(
    monkeypatch: pytest.MonkeyPatch, org_wide: bool
) -> None:
    # A platform admin, or an org-wide token whose sign-up org is `o`: its defaults read
    # records `o`, as its first call there would, so `initialize` names its default and a
    # call naming no org runs in it.
    import dataclasses

    from server.operations.base import Role

    admin = _admin_of_unheld_org(monkeypatch)
    if org_wide:
        monkeypatch.setattr(settings, "self_signup_org", "o")
        admin = dataclasses.replace(admin, org="*", roles=(Role.WRITER,))
    recorded = _recording_cell(monkeypatch)
    text = asyncio.run(mcp_primer._initialize_instructions(admin, toolset="assistant"))
    assert "reads `alice`, the person's default" in text, text
    assert "o" in recorded
    ran = _fake_handler(monkeypatch, "memory.search")
    result = _call_as(admin, "memory.search", {"query": "q"}, "assistant")
    assert result["isError"] is False, result
    assert ran == [("o", "alice")]


@pytest.mark.parametrize("answer", ["unknown", "serving"])
def test_on_a_recording_cell_not_attaching_a_call_in_a_held_org_runs(
    monkeypatch: pytest.MonkeyPatch, answer: str
) -> None:
    # The cell records no new org while its directory does not answer `attaching`, so a
    # platform admin's own org gets no default here and the call goes on to the gate.
    from unittest.mock import AsyncMock

    from server.core import cell_router

    admin = _admin_of_unheld_org(monkeypatch)
    recorded = _recording_cell(monkeypatch)
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value=answer))
    primer = asyncio.run(mcp_primer._loom_primer_text(admin, toolset="assistant"))
    assert "can read no namespace of its own org `o` here" in primer
    ran = _fake_handler(monkeypatch, "code.search")
    result = _call_as(admin, "code.search", {"namespace": "code-repo", "query": "q"}, "assistant")
    assert result["isError"] is False, result
    assert ran == [("acme", "code-repo")] and recorded == {"acme"}


def test_a_tokens_own_org_placed_elsewhere_is_not_read_again(
    monkeypatch: pytest.MonkeyPatch, admin_of_org_elsewhere: Any
) -> None:
    # A placement never changes: with Postgres unreadable, the defaults read still knows
    # the org is elsewhere, so the primer renders and a call in `acme` runs.
    from server.core import pg

    async def _down(sql: str, org: str) -> None:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(pg, "fetchval", _down)
    primer = asyncio.run(mcp_primer._loom_primer_text(admin_of_org_elsewhere, toolset="assistant"))
    assert "can read no namespace of its own org `o` here" in primer
    ran = _fake_handler(monkeypatch, "code.search")
    held_call = {"namespace": "code-repo", "query": "q"}
    result = _call_as(admin_of_org_elsewhere, "code.search", held_call, "assistant")
    assert result["isError"] is False, result
    assert ran == [("acme", "code-repo")]


def test_an_unread_tenancy_row_of_the_tokens_own_org_is_a_503(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The cell cannot tell whether it holds `o`, so the defaults read answers a 503, as
    # the gate would: never that the token has no default there.
    from server.core import errors, pg

    admin = _admin_of_unheld_org(monkeypatch)

    async def _down(sql: str, org: str) -> None:
        raise ConnectionError("postgres is down")

    monkeypatch.setattr(pg, "fetchval", _down)
    with pytest.raises(errors.BackendUnavailableError):
        asyncio.run(mcp_primer._loom_primer_text(admin, toolset="assistant"))
    ran = _fake_handler(monkeypatch, "code.search")
    with pytest.raises(errors.BackendUnavailableError):
        _call_as(admin, "code.search", {"namespace": "code-repo", "query": "q"}, "assistant")
    assert ran == []


@pytest.mark.parametrize(
    ("toolset", "schema_profile"),
    [*((t, None) for t in MCP_TOOLSETS), ("coding", PLUGIN_SCHEMA_PROFILE)],
)
def test_every_toolset_tells_a_token_whose_own_org_is_elsewhere_to_name_the_org(
    monkeypatch: pytest.MonkeyPatch,
    admin_of_org_elsewhere: Any,
    toolset: str,
    schema_profile: str | None,
) -> None:
    # It reads no namespace of its own org here, and may read one in an org this cell
    # holds: never that it can read no namespace at all.
    from server.transport import mcp_identity

    monkeypatch.setattr(mcp_primer, "_caller_default_context", mcp_identity._caller_default_context)
    text = asyncio.run(
        mcp_primer._initialize_instructions(
            admin_of_org_elsewhere, toolset=toolset, schema_profile=schema_profile
        )
    )
    assert "can read no namespace of its own org `o` here" in text, text
    assert "can read no namespace." not in text


@pytest.mark.parametrize(("on_assistant", "run"), [(True, "chatcmpl-1"), (False, "")])
def test_an_assistant_tool_call_is_ledgered_under_its_answer(on_assistant: bool, run: str) -> None:
    # The agent's MCP server sends the answer's id as X-Loom-Run-Id; only an assistant
    # call takes it as its row's run_id (it opens no session run).
    from server.observability.run_context import current_ledger_run
    from server.transport.assistant_call import set_answer_run, set_assistant_call

    async def _run() -> str:
        set_assistant_call(on_assistant)
        set_answer_run("chatcmpl-1")
        await mcp_call._bind_session_run(OPERATIONS_BY_NAME["memory.search"], None, "", None)
        return current_ledger_run()

    assert asyncio.run(_run()) == run


@pytest.mark.parametrize(
    ("toolset", "consumer", "run"),
    [
        ("assistant", "loom-assistant", "chatcmpl-1"),
        ("core", "loom-assistant", ""),
        # Any other caller on the assistant toolset files nothing under an answer's id.
        ("assistant", "", ""),
        ("assistant", "my-script", ""),
    ],
)
def test_only_an_answer_token_on_an_assistant_connection_reads_the_answer_header(
    toolset: str, consumer: str, run: str
) -> None:
    import server.transport.mcp as mcp_module
    from server.auth.jwt import AuthInfo

    class _Request:
        headers = {"X-Loom-Run-Id": "chatcmpl-1"}

    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("acme-handbook",),
        roles=(),
        is_service_account=False,
        consumer=consumer,
    )
    assert mcp_module.answer_run_of(_Request(), toolset, auth) == run


@pytest.mark.parametrize(("answer", "run"), [("chatcmpl-9", "chatcmpl-9"), ("", "")])
def test_a_refused_assistant_tool_call_is_ledgered_under_its_answer(
    answer: str, run: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A call the screen refuses (another tenant's namespace) is the row an audit of the
    # answer most needs: it keeps the answer's id, as an admitted call does.
    from server.auth.jwt import AuthInfo
    from server.observability import ledger
    from server.observability.run_context import current_ledger_run
    from server.transport import mcp_ledger
    from server.transport.assistant_call import set_answer_run

    seen: list[str] = []
    monkeypatch.setattr(ledger, "emit_agent_event", lambda **_kw: seen.append(current_ledger_run()))
    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("acme-handbook",),
        roles=(),
        is_service_account=False,
        consumer="loom-assistant",
    )

    def _refuse() -> None:
        set_answer_run(answer)
        mcp_ledger.emit_token_refusal("memory.search", auth, error_code="NAMESPACE_NOT_ACCESSIBLE")

    # In a copy of the context, so the answer id is set for this test alone.
    contextvars.copy_context().run(_refuse)
    assert seen == [run]


def test_an_assistant_memory_read_is_recorded_under_its_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The citation check reads the keys an answer's tool calls were returned by the
    # answer's run and the caller's subject: an assistant call's exposure row names both.
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.memory.app import after_write, exposure_ledger
    from server.transport.assistant_call import set_answer_run, set_assistant_call

    monkeypatch.setattr(exposure_ledger, "enabled", lambda: True)
    monkeypatch.setattr(after_write, "schedule", lambda coro, **_kw: coro.close())
    auth = AuthInfo(
        subject="alice",
        org="acme",
        namespaces=("acme-handbook",),
        roles=(),
        is_service_account=False,
        consumer="loom-assistant",
    )

    async def _run() -> dict[str, Any] | None:
        set_current_auth(auth)
        set_assistant_call(True)
        set_answer_run("chatcmpl-1")
        await mcp_call._bind_session_run(OPERATIONS_BY_NAME["memory.search"], None, "", None)
        return exposure_ledger.record_exposure(
            operation="memory.search",
            org="acme",
            namespace="acme-handbook",
            keys=["policy/deploy/freeze"],
        )

    row = asyncio.run(_run())
    assert row is not None and (row["run_id"], row["actor"]) == ("chatcmpl-1", "alice")


def test_the_agent_is_told_to_cite_only_what_the_citation_check_can_verify(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Native receipts, rather than a second runtime's exposure polling, decide
    # which returned sources a completed answer may cite.
    from server.assistant.app import service

    instructions = service.current_definition().instructions
    for form in (
        "[memory:<key>@v<version>]",
        "[doc:<source_uri>]",
        "[doc:<source_uri> § <section>]",
        "[code:<path>:<line>]",
        "[help:<path> § <section>]",
    ):
        assert form in instructions
    assert "Copy identifiers" in instructions and "during this answer" in instructions
    assert "not evidence for this answer" in instructions
    monkeypatch.setattr(settings, "mcp_code_tools", False)
    by_name = {d["name"]: d for d in asyncio.run(mcp._tools_descriptor(toolset="assistant"))}
    query = by_name[OPERATIONS_BY_NAME["insights.query"].mcp_tool_name]["description"]
    assert "sql_digest" not in query and "fenced sql block" in query
