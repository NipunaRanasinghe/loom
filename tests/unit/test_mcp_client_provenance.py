"""Unit-level checks for MCP client-provenance attribution.

The MCP `initialize` handshake carries `params.clientInfo.name` (Cursor /
Claude Code / custom clients). The transport slugifies it into a Loom agent
id and uses it as the agent default so writes are attributed to the actual
client rather than a blanket "claude-desktop".

These exercise the pure normalizer/resolver/cache helpers (no I/O) plus the
integrated `_caller_defaults` agent derivation. `_caller_defaults`'s
ClickHouse lookup fails open (`except Exception: pass`), so org/namespace/
agent are still returned without a live cluster — letting the agent
derivation be asserted CH-free.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from server.settings import settings
from server.transport.mcp_config import _DEFAULT_MCP_AGENT
from server.transport.mcp_identity import (
    _MCP_AGENT_BY_SESSION,
    _caller_defaults,
    _client_name_to_agent,
    _remember_client_for_session,
    _resolve_client_name,
    client_name_of,
)
from server.transport.mcp_runs import CallerSession, caller_session


def _session(session_id: str | None) -> CallerSession:
    """The session `session_id` names for the caller with no token."""
    return caller_session(None, session_id)


# ---- _client_name_to_agent (pure slugifier) ----


def test_client_name_none_falls_back_to_default() -> None:
    assert _client_name_to_agent(None) == _DEFAULT_MCP_AGENT
    assert _client_name_to_agent(None) == "claude-desktop"


def test_client_name_empty_or_blank_falls_back() -> None:
    assert _client_name_to_agent("") == "claude-desktop"
    assert _client_name_to_agent("   ") == "claude-desktop"
    # A name with no alphanumerics slugs to empty → default.
    assert _client_name_to_agent("***") == "claude-desktop"


def test_client_name_slugifies() -> None:
    assert _client_name_to_agent("Cursor") == "cursor"
    assert _client_name_to_agent("Custom Chat") == "custom-chat"
    # Already-hyphenated names survive intact.
    assert _client_name_to_agent("claude-ai") == "claude-ai"
    # Runs of non-alphanumerics collapse to a single hyphen, trimmed.
    assert _client_name_to_agent("Custom Chat (loom bridge)") == "custom-chat-loom-bridge"
    assert _client_name_to_agent("  Claude Code  ") == "claude-code"


def test_client_name_truncated_to_64() -> None:
    out = _client_name_to_agent("x" * 200)
    assert out == "x" * 64


# ---- _resolve_client_name + session cache ----


def test_resolve_prefers_inline_client_info() -> None:
    req = {"method": "initialize", "params": {"clientInfo": {"name": "Cursor"}}}
    # Inline clientInfo wins even when a session has a different cached value.
    _remember_client_for_session(_session("sess-inline"), "Custom Chat")
    try:
        assert _resolve_client_name(req, _session("sess-inline")) == "Cursor"
    finally:
        _MCP_AGENT_BY_SESSION.pop(_session("sess-inline"), None)


def _named(name: Any) -> dict[str, Any]:
    return {"method": "initialize", "params": {"clientInfo": {"name": name}}}


# A listed name is at most 2,046 bytes in the longer of its escaped JSON form, quotes
# included, and its percent-encoded form: 2,044 ASCII letters, or 227 three-byte characters.
@pytest.mark.parametrize(
    "name",
    ["Cursor", "  Claude Code  ", "x" * 2044, "文" * 227],
    ids=["word", "padded", "longest", "longest-three-byte"],
)
def test_a_client_name_that_can_be_listed_is_read_whole(name: str) -> None:
    assert client_name_of(_named(name)) == name


@pytest.mark.parametrize(
    "name",
    ["", "   ", "x" * 2045, "文" * 228, "canary\ud800", 7, None, ["Cursor"]],
    ids=["empty", "blank", "past-the-bound", "past-the-bound-three-byte", "lone-surrogate"]
    + ["number", "null", "array"],
)
def test_a_client_name_that_is_blank_or_cannot_be_listed_is_no_name(name: Any) -> None:
    """A string that is not blank, valid UTF-8 and within a listed name's bytes names a
    client; with any other value the request is its session's."""
    assert client_name_of(_named(name)) is None
    assert _resolve_client_name(_named(name), _session("a" * 32 + ".cursor")) == "cursor"
    assert _resolve_client_name(_named(name), _session(None)) is None


def test_resolve_falls_back_to_session_cache() -> None:
    _remember_client_for_session(_session("sess-cache"), "Cursor")
    try:
        call = {"method": "tools/call", "params": {"name": "loom_memory_set"}}
        assert _resolve_client_name(call, _session("sess-cache")) == "cursor"
    finally:
        _MCP_AGENT_BY_SESSION.pop(_session("sess-cache"), None)


def test_resolve_returns_none_without_signal() -> None:
    call = {"method": "tools/call", "params": {"name": "loom_memory_set"}}
    assert _resolve_client_name(call, _session(None)) is None
    assert _resolve_client_name(call, _session("unknown-session")) is None


def test_remember_ignores_blank_and_default() -> None:
    # No session id, or no name → no cache entry.
    _remember_client_for_session(_session(None), "Cursor")
    _remember_client_for_session(_session("sess-x"), None)
    assert _session(None) not in _MCP_AGENT_BY_SESSION
    assert _session("sess-x") not in _MCP_AGENT_BY_SESSION
    # A client that slugs to the default agent isn't worth caching.
    _remember_client_for_session(_session("sess-default"), "Claude Desktop")
    assert _session("sess-default") not in _MCP_AGENT_BY_SESSION


def test_past_its_callers_share_a_recent_session_without_a_slug_keeps_its_client(
    monkeypatch,
) -> None:
    """A session id the client chose carries no slug: only the cache names its agent, so
    past its caller's share of the cap, two sessions of 128, the least recent session is
    dropped, never every one."""
    monkeypatch.setattr(_MCP_AGENT_BY_SESSION, "_maxsize", 128)
    call = {"method": "tools/call", "params": {"name": "loom_memory_set"}}
    _remember_client_for_session(_session("own-a"), "Cursor")
    _remember_client_for_session(_session("own-b"), "Cursor")
    assert _resolve_client_name(call, _session("own-a")) == "cursor"
    _remember_client_for_session(_session("own-c"), "Cursor")
    assert _resolve_client_name(call, _session("own-a")) == "cursor"
    assert _resolve_client_name(call, _session("own-c")) == "cursor"
    assert _resolve_client_name(call, _session("own-b")) is None


# ---- _caller_defaults integrated agent derivation (CH-free) ----


def _token() -> Any:
    from server.operations.base import Role
    from tests.unit.principals import principal

    return principal(Role.WRITER, org="clickhouse", subject="agent-detector")


def test_caller_defaults_uses_client_name_for_agent() -> None:
    async def _run() -> None:
        cursor = await _caller_defaults(_token(), "Cursor")
        default = await _caller_defaults(_token(), None)
        assert cursor is not None and default is not None
        # Provenance: the resolved client becomes the agent default.
        assert cursor["agent"] == "cursor"
        assert default["agent"] == "claude-desktop"
        # org / namespace resolution is untouched by client_name.
        assert cursor["org"] == default["org"]
        assert cursor["namespace"] == default["namespace"]

    asyncio.run(_run())


@pytest.mark.asyncio
async def test_loom_search_uses_grant_namespace_and_fans_profile_across_memberships(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Grant-only namespaces must remain valid loom_search seeds.

    The synthetic loom_search path bypasses the normal registry dispatcher,
    so it has to use the same all_mine membership resolver as the concrete
    search handlers. A JWT-only fallback would incorrectly replace the
    grant-derived default namespace with the first namespace in the token.
    """

    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport import mcp_call, mcp_outcome

    async def _no_provisioning(**_kw: Any) -> None:
        return None

    captured: dict[str, Any] = {}

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "test", "namespace": "team-grant", "agent": "cursor"}

    async def _resolve_my_namespaces(org: str, subject: str | None = None) -> list[str]:
        captured["resolved_org"] = org
        return ["team-grant", "personal-token"]

    async def _check_authorized(
        auth: Any,
        required_role: Role,
        org: str | None = None,
        namespace: str | None = None,
        **_flags: Any,
    ) -> None:
        captured["authz"] = (required_role, org, namespace)

    class _Dump:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.payload = payload

        def model_dump(self) -> dict[str, Any]:
            return self.payload

    async def _memory_search(input_obj: Any) -> Any:
        from server.memory.api.models_search import MemorySearchOutput

        captured["memory_input"] = input_obj
        return MemorySearchOutput(results=[], embedding_model="fake")

    async def _knowledge_search(input_obj: Any) -> _Dump:
        captured["knowledge_input"] = input_obj
        return _Dump({"results": []})

    async def _conversation_search(input_obj: Any, **_: Any) -> _Dump:
        captured["conversation_input"] = input_obj
        return _Dump({"results": []})

    sections = [
        {
            "namespace": "team-grant",
            "agent": "cursor",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "location",
            "value": '"User works from Pune."',
        },
        {
            "namespace": "personal-token",
            "agent": "cursor",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "timezone",
            "value": '"User prefers IST."',
        },
    ]

    class _CH:
        # The profile leg locates keys, then fetches them.
        async def query_all(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
        ) -> list[dict[str, Any]]:
            if "SELECT DISTINCT" in sql:
                captured["profile_params"] = params or {}
                return [{k: r[k] for k in r if k != "value"} for r in sections]
            return sections

    monkeypatch.setattr("server.transport.mcp_call._caller_defaults", _defaults)
    monkeypatch.setattr(
        "server.auth.personal_namespace.ensure_personal_namespace_cached", _no_provisioning
    )
    monkeypatch.setattr("server.auth.context.resolve_my_namespaces", _resolve_my_namespaces)
    monkeypatch.setattr("server.auth.authz.check_authorized", _check_authorized)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _CH())
    from unittest.mock import AsyncMock

    from server.knowledge.app import source_access as access_app
    from server.knowledge.store import source_access

    mirror_auth = AsyncMock(return_value=None)
    monkeypatch.setattr(access_app, "check_authorized", mirror_auth)
    monkeypatch.setattr(source_access, "active_sources", AsyncMock(return_value=[]))
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _memory_search)
    monkeypatch.setattr(
        "server.knowledge.app.knowledge_search.handle_knowledge_search", _knowledge_search
    )
    monkeypatch.setattr(
        "server.knowledge.app.conversations.handle_conversation_search",
        _conversation_search,
    )
    for mod in (mcp_call, mcp_outcome):
        monkeypatch.setattr(mod, "_emit_mcp_event", lambda *_, **__: None)
    # The fake CH answers the vector read with the section rows (no current
    # vector) and the fake embedder's vectors carry no meaning: keep this test
    # on the word rule it asserts the fan-out with (on-the-fly scoring would
    # otherwise score the sections from their text).
    monkeypatch.setattr(settings, "memory_profile_search_embed_cap", 0)

    auth = AuthInfo(
        subject="mcp-user",
        org="test",
        namespaces=("personal-token",),
        roles=(Role.VIEWER,),
        is_service_account=False,
    )
    params = {"name": "loom_search", "arguments": {"query": "user location and timezone"}}
    resp = await mcp_call._call_tool(99, params, auth=auth, client_name="Cursor")

    assert resp["result"]["isError"] is False
    assert captured["authz"] == (Role.VIEWER, "test", "team-grant")
    assert {call.args[3] for call in mirror_auth.await_args_list} == {
        "team-grant",
        "personal-token",
    }
    assert captured["memory_input"].namespace == "team-grant"
    assert captured["memory_input"].namespace_scope == "all_mine"
    assert captured["profile_params"]["ns"] == ["team-grant", "personal-token"]
    profile_hits = resp["result"]["structuredContent"]["profile"]["results"]
    assert {h["namespace"] for h in profile_hits} == {"team-grant", "personal-token"}


@pytest.mark.asyncio
async def test_loom_search_does_not_rewrite_explicit_unauthorized_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport import mcp_call

    async def _no_provisioning(**_kw: Any) -> None:
        return None

    captured: dict[str, Any] = {}

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "test", "namespace": "team-grant", "agent": "cursor"}

    async def _resolve_my_namespaces(org: str, subject: str | None = None) -> list[str]:
        return ["team-grant"]

    async def _check_authorized(
        auth: Any,
        required_role: Role,
        org: str | None = None,
        namespace: str | None = None,
        **_flags: Any,
    ) -> None:
        captured["authz_namespace"] = namespace
        raise PermissionError(f"cannot access {namespace}")

    async def _should_not_search(*_: Any, **__: Any) -> None:
        raise AssertionError("search handlers should not run after auth failure")

    monkeypatch.setattr("server.transport.mcp_call._caller_defaults", _defaults)
    monkeypatch.setattr(
        "server.auth.personal_namespace.ensure_personal_namespace_cached", _no_provisioning
    )
    monkeypatch.setattr("server.auth.context.resolve_my_namespaces", _resolve_my_namespaces)
    monkeypatch.setattr("server.auth.authz.check_authorized", _check_authorized)
    monkeypatch.setattr("server.memory.app.search.handle_memory_search", _should_not_search)
    monkeypatch.setattr(
        "server.knowledge.app.knowledge_search.handle_knowledge_search", _should_not_search
    )
    monkeypatch.setattr(
        "server.knowledge.app.conversations.handle_conversation_search",
        _should_not_search,
    )

    auth = AuthInfo(
        subject="mcp-user",
        org="test",
        namespaces=("team-grant",),
        roles=(Role.VIEWER,),
        is_service_account=False,
    )
    params = {
        "name": "loom_search",
        "arguments": {"query": "deployment", "namespace": "other-team"},
    }
    resp = await mcp_call._call_tool(100, params, auth=auth, client_name="Cursor")

    assert captured["authz_namespace"] == "other-team"
    assert resp["result"]["isError"] is True
    assert resp["result"]["structuredContent"]["code"] == "AUTH_INSUFFICIENT"


async def test_caller_defaults_seeds_default_from_token_namespace_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A token's explicit namespace claim seeds the default namespace, so a
    Setup-tab service-account token (subject sa:<client>-<hash>) lands in its
    real namespace instead of a junk personal-sa-<client> one. With no saved
    default and no grants (query_one -> None), the claim's first real entry
    stands; a claim of only "*" falls back to the personal slug.
    """
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role
    from server.transport import mcp_identity

    class _CH:
        async def query_one(self, *a: Any, **k: Any) -> None:
            return None  # no saved user_state default, no DB grants

        async def query_all(self, *a: Any, **k: Any) -> list[Any]:
            return []  # no restricted namespace

    monkeypatch.setattr("server.core.ch.get_client", lambda: _CH())

    claimed = AuthInfo(
        subject="sa:claude-desktop-abc123",
        org="clickhouse",
        namespaces=("alice", "core-tracker"),
        roles=(Role.WRITER,),
        is_service_account=True,
    )
    out = await mcp_identity._caller_defaults(claimed)
    assert out is not None and out["namespace"] == "alice"

    wildcard_only = AuthInfo(
        subject="sa:cursor-xyz789",
        org="clickhouse",
        namespaces=("*",),
        roles=(Role.WRITER,),
        is_service_account=True,
    )
    out2 = await mcp_identity._caller_defaults(wildcard_only)
    assert out2 is not None and out2["namespace"] == "personal-sa-cursor-xyz789"


# ---- the agent rides the server-assigned session id ----


def test_new_session_id_carries_the_slug() -> None:
    from server.transport.mcp_identity import new_session_id

    sid = new_session_id("Claude Code")
    head, _, slug = sid.partition(".")
    assert len(head) == 32 and slug == "claude-code"
    # The default agent needs no suffix; an absent name mints a bare id.
    assert "." not in new_session_id(None)
    assert "." not in new_session_id("Claude Desktop")
    assert all(0x21 <= ord(c) <= 0x7E for c in sid)  # MCP: visible ASCII


def test_a_worker_that_missed_initialize_reads_the_slug_from_the_id() -> None:
    """Four uvicorn workers, one per-process cache: the tools/call that lands
    on a worker which never saw `initialize` must still resolve the client, so
    one Claude Code session never writes as claude-desktop and reads history
    as claude-code."""
    from server.transport.mcp_identity import new_session_id

    sid = new_session_id("Claude Code")
    assert _session(sid) not in _MCP_AGENT_BY_SESSION
    call = {"method": "tools/call", "params": {"name": "loom_memory_history"}}
    assert _client_name_to_agent(_resolve_client_name(call, _session(sid))) == "claude-code"


def test_foreign_session_ids_are_not_parsed() -> None:
    call = {"method": "tools/call", "params": {"name": "loom_memory_set"}}
    # A client-chosen id with a dot, a short head, or a non-slug tail names
    # no agent; the cache miss stays a miss.
    assert _resolve_client_name(call, _session("abc.cursor")) is None
    assert _resolve_client_name(call, _session("z" * 32 + ".cursor")) is None
    assert _resolve_client_name(call, _session("a" * 32 + ".Cursor App")) is None
    assert _resolve_client_name(call, _session("a" * 32 + ".")) is None


@pytest.mark.parametrize("op_name", ["memory.history", "memory.related"])
def test_key_reads_default_to_every_writer_in_the_namespace(
    op_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """History / related name a KEY; under the caller's own
    slug a key another client wrote answered `{}` / source_not_found. An
    explicit, different agent still narrows."""
    import dataclasses

    import server.transport.mcp_call as mcp_call

    seen: list[str] = []

    async def _handler(inp: Any) -> Any:
        seen.append(inp.agent)
        return op.output_model.model_construct()

    op = mcp_call.TOOLS_BY_NAME[f"loom_{op_name.replace('.', '_')}"]
    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME,
        f"loom_{op_name.replace('.', '_')}",
        dataclasses.replace(op, handler=_handler),
    )

    async def _defaults(auth: Any, client_name: str | None = None) -> dict[str, str]:
        return {"org": "o", "namespace": "n", "agent": "claude-code"}

    monkeypatch.setattr(mcp_call, "_caller_defaults", _defaults)
    monkeypatch.setattr("server.transport.mcp_identity.caller_org", lambda auth: "o")
    name = f"loom_{op_name.replace('.', '_')}"
    for extra in ({}, {"agent": "codex"}):
        asyncio.run(
            mcp_call._call_tool(
                1,
                {"name": name, "arguments": {"memory_key": "k", **extra}},
                auth=None,
            )
        )
    assert seen == ["*", "codex"]


def test_codex_mcp_client_writes_as_its_hooks_agent() -> None:
    # Codex's MCP clientInfo.name is `codex-mcp-client`; its plugin hooks write
    # as `codex`. Both must land under one agent.
    assert _client_name_to_agent("codex-mcp-client") == "codex"
    assert _client_name_to_agent("Codex MCP Client") == "codex"
    assert _client_name_to_agent("codex") == "codex"


# ---- beyond the transport's identity code a client is known by its agent slug ----


def test_the_recall_key_names_the_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    """An answered startup recall is kept under the agent the client writes as."""
    from server.auth.jwt import AuthInfo
    from server.transport import mcp

    caller = AuthInfo(
        subject="sa:bot", org="acme", namespaces=("n",), roles=(), is_service_account=True
    )

    async def _defaults(_auth: Any) -> dict[str, str]:
        return {"org": "acme", "namespace": "n", "agent": "bot"}

    async def _pack(_call: Any) -> dict[str, Any]:
        return {"result": {"isError": False, "structuredContent": {"rendered": "RECALLED"}}}

    monkeypatch.setattr(mcp, "_caller_defaults", _defaults)
    answer = {"jsonrpc": "2.0", "id": 1, "result": {"instructions": "RULES"}}
    key = ("acme", "sa:bot", "", "canary-client", "n")
    try:
        asyncio.run(
            mcp._with_startup_recall("initialize", answer, caller, "core", "Canary Client", _pack)
        )
        assert "RECALLED" in answer["result"]["instructions"]
        assert key in mcp._RECALLED
        assert (*key[:3], "Canary Client", "n") not in mcp._RECALLED
    finally:
        mcp._RECALLED.pop(key, None)


def test_the_initialize_row_of_a_caller_with_no_defaults_names_the_agent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import mcp_primer

    async def _no_defaults(_auth: Any, _client_name: str | None = None) -> None:
        return None

    emitted: list[dict[str, Any]] = []
    monkeypatch.setattr(mcp_primer, "_caller_defaults", _no_defaults)
    monkeypatch.setattr(mcp_primer, "_emit_mcp_event", lambda **kw: emitted.append(kw))
    for client_name, agent in (("Canary Client", "canary-client"), (None, _DEFAULT_MCP_AGENT)):
        asyncio.run(mcp_primer._emit_initialize_event(object(), client_name))
        assert emitted.pop()["raw_args"]["agent"] == agent
