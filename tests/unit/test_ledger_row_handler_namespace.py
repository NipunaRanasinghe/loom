"""The ledger row of a call addressed by a row's id is filed in the namespace that holds
the row once the handler's check has admitted the caller on it, in the org the gate
admitted the call in, and the row of a copy between two namespaces in the one it writes
to. The row of an op addressed by a row's id that is filed before a handler's check named
that namespace holds no text-class argument and no id, and a call answered as for an id no
namespace holds is filed as that id's call is.

Probe ops with the real ops' input models run behind the real router and MCP dispatch
(`tests.unit.nesting_transports`), and their handlers call the real `namespace_for_id` and
`authz.row_in_scope` over stand-in stores; `memory.get_by_id` and `memory.apply_everywhere`
run there with their own handlers. The token reads namespace `n` of org `o`, and `(o, n)`
is restricted unless a case says otherwise."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import contextvars
import dataclasses
import importlib
import inspect
import json
import sys
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import HTTPException
from pydantic import BaseModel

import server.auth.bearer as bearer_mod
import server.memory.store as memory_repo
import tests.unit.test_op_transport_contract as contract
from server.auth import authz
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core import request_work
from server.core.errors import AuthInsufficientError, NotFoundError, register_exception_handler
from server.identity.domain import policy_rules
from server.identity.domain.read_scope import row_in_read_scope
from server.insights.app import mentor
from server.insights.store import mentor as mentor_store
from server.memory.api.models_crud import (
    MemoryApplyEverywhereInput,
    MemoryApplyEverywhereOutput,
    MemoryRedactOutput,
    MemoryUpdateByIdOutput,
    MemoryVerifyInput,
    MemoryVerifyOutput,
)
from server.memory.api.models_decision import DecisionReviewInput
from server.memory.api.models_lifecycle import MemoryCopyToInput, MemoryCrossPromoteInput
from server.memory.app import apply_everywhere, copy_ops, curation, decision_review, past_time
from server.memory.app import handlers as memory_handlers
from server.memory.app import update as memory_update
from server.memory.app import verify as memory_verify
from server.memory.app.id_namespace import namespace_for_id
from server.memory.store import key_write_lock
from server.memory.store import past_time as past_time_store
from server.memory.store.rows import MemoryRow, version_time
from server.observability import budget, event_args, ledger
from server.observability.event_args import IDENTIFIER_KEYS, TEXT_KEYS, UNPLACED_ROW_KEYS
from server.operations import registry
from server.operations.base import Operation, Role
from server.operations.registry import ALL_OPERATIONS, OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import http as http_mod
from server.transport._common import (
    ledger_arguments,
    ledger_identity,
    names_unchecked_namespace,
)
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
from tests.unit.nesting_transports import Transports, probe, tool, wire
from tests.unit.test_ledger_row_identity_strings import _endpoint

MemoryUpdateByIdInput = OPERATIONS_BY_NAME["memory.update_by_id"].input_model
MemoryRedactInput = OPERATIONS_BY_NAME["memory.redact"].input_model

_MID = "11111111-1111-1111-1111-111111111111"
_TEXT = "text-canary"
_DIGEST = f"/{len(_TEXT)}"  # a text-class entry is `sha256:<16 hex>/<length>`
_UPDATE = {"org": "o", "memory_id": _MID, "value": _TEXT}
_REDACT = {"org": "o", "memory_id": _MID, "version": 3, "reason": _TEXT}
_SERVER = Path(__file__).resolve().parents[2] / "server"


class _Out(BaseModel):
    found: bool = True


class _Stopped(BaseException):
    """Ends a call with no answer, as a cancelled request does."""


class _Directory:
    """The cached classification: `restricted` are the restricted (org, namespace)."""

    def __init__(self, *restricted: tuple[str, str]) -> None:
        self.restricted = set(restricted)

    def is_restricted_cached(self, org: str, namespace: str) -> bool:
        return (org, namespace) in self.restricted


def _authz_without_a_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """The role checks decide on the token's claims alone: no namespace is restricted or
    a code namespace of the org, and no grant or cap is stored."""

    async def _no(*_a: Any, **_k: Any) -> bool:
        return False

    async def _none(*_a: Any, **_k: Any) -> None:
        return None

    for name in ("may_be_restricted", "is_org_readable_code_namespace"):
        monkeypatch.setattr(authz, name, _no)
    for name in ("_lookup_grant", "claim_cap"):
        monkeypatch.setattr(authz, name, _none)


@dataclasses.dataclass
class _Env:
    wired: Transports
    rows: list[Any]
    by_id: Operation  # `namespace_for_id` finds `n`
    in_scope: Operation  # `row_in_scope` admits the caller on `n`
    unreached: Operation  # `row_in_scope` refuses the caller on `other`
    fails: Operation  # raises after `namespace_for_id`
    stops: Operation  # ends with no answer after `namespace_for_id` and a mirror mark


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> _Env:
    rows: list[Any] = []

    async def _holders(_org: str, _memory_id: str, **_: Any) -> list[str]:
        return ["n", "other"]

    async def _update(inp: Any) -> _Out:
        found = await namespace_for_id(inp.org, inp.memory_id, Role.VIEWER, strong=True)
        return _Out(found=found is not None)

    async def _redact(inp: Any) -> _Out:
        return _Out(found=await authz.row_in_scope(inp.org, "n", Role.VIEWER, files_row=True))

    async def _redact_other(inp: Any) -> _Out:
        return _Out(found=await authz.row_in_scope(inp.org, "other", Role.VIEWER, files_row=True))

    async def _fail(inp: Any) -> _Out:
        await _update(inp)
        raise RuntimeError("the handler failed")

    async def _stop(inp: Any) -> _Out:
        await _update(inp)
        assert request_work.mark_mirrored()
        raise _Stopped

    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    _authz_without_a_store(monkeypatch)
    monkeypatch.setattr(event_args, "directory", lambda: _Directory(("o", "n")))

    def by_row(name: str, model: type[BaseModel], handler: Any) -> Operation:
        return dataclasses.replace(probe(name, model, _Out, handler), row_scoped=True)

    ops = {
        "by_id": by_row("test.update_by_id", MemoryUpdateByIdInput, _update),
        "in_scope": by_row("test.redact", MemoryRedactInput, _redact),
        "unreached": by_row("test.redact_other", MemoryRedactInput, _redact_other),
        "fails": by_row("test.update_by_id_fails", MemoryUpdateByIdInput, _fail),
        "stops": by_row("test.update_by_id_stops", MemoryUpdateByIdInput, _stop),
    }
    wired = wire(monkeypatch, list(ops.values()), rows)
    register_exception_handler(wired.app)
    for op in ops.values():
        monkeypatch.setitem(registry.OPERATIONS_BY_NAME, op.name, op)
    return _Env(wired=wired, rows=rows, **ops)


def _serve(env: _Env, op: Operation, body: dict[str, Any], transport: str, key: str = "") -> Any:
    """`body` sent to `op` over `transport` and served: the one more row it left."""
    before = len(env.rows)
    if transport == "http":
        assert env.wired.post(op, body, key).status_code == 200
    else:
        assert env.wired.call(op, body, key)["isError"] is False
    (row,) = env.rows[before:]
    assert (row.success, row.transport) == (True, transport)
    return row


def _tenant(row: Any) -> tuple[str, str]:
    return row.org, row.namespace


def _text_entries(row: Any) -> list[str]:
    return sorted(TEXT_KEYS & set(row.args))


def _name_entries(row: Any) -> list[str]:
    """The entries of a row's `args` that name something a namespace holds: every
    identifier but the measurements, counts, flags, modes and fixed words."""
    return sorted(IDENTIFIER_KEYS & set(row.args) - UNPLACED_ROW_KEYS)


_BY_ROW = [("by_id", _UPDATE, "value"), ("in_scope", _REDACT, "reason")]


@pytest.mark.parametrize("transport", ["http", "mcp"])
@pytest.mark.parametrize(("probe_op", "body", "_text"), _BY_ROW)
def test_a_call_by_id_is_filed_in_the_namespace_that_holds_the_row(
    env: _Env, probe_op: str, body: dict[str, Any], _text: str, transport: str
) -> None:
    """Fails when the row of a served call addressed by a row's id, whose handler admitted
    the caller on the namespace that holds the row (through `namespace_for_id`, or through
    `row_in_scope` with `files_row`), is filed outside that namespace or outside the org
    the gate admitted the call in."""
    row = _serve(env, getattr(env, probe_op), body, transport)
    assert _tenant(row) == ("o", "n")


@pytest.mark.parametrize("transport", ["http", "mcp"])
@pytest.mark.parametrize(("probe_op", "body", "text"), _BY_ROW)
def test_the_row_of_a_call_by_id_into_a_restricted_namespace_holds_no_text(
    env: _Env,
    monkeypatch: pytest.MonkeyPatch,
    probe_op: str,
    body: dict[str, Any],
    text: str,
    transport: str,
) -> None:
    """Fails when the row of a call by id into a restricted namespace holds a text-class
    entry (`value`, `reason`), or loses the id it names; or when the row of the same call
    into a namespace that is not restricted loses the entry's digest and length."""
    op = getattr(env, probe_op)
    row = _serve(env, op, body, transport)
    assert _tenant(row) == ("o", "n")
    assert _text_entries(row) == []
    assert row.args["memory_id"] == _MID
    monkeypatch.setattr(event_args, "directory", lambda: _Directory())
    row = _serve(env, op, body, transport)
    assert _tenant(row) == ("o", "n")
    assert row.args[text].startswith("sha256:") and row.args[text].endswith(_DIGEST)


def _is_unplaced(row: Any) -> None:
    """The row is filed as the gate admitted the call and holds no text and no id."""
    assert _tenant(row) == ("o", "-")
    assert _text_entries(row) == []
    assert _name_entries(row) == []


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_a_call_by_id_whose_namespace_no_check_named_is_filed_as_admitted_without_text(
    env: _Env, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when the row of a call to an op addressed by a row's id, filed before a
    handler's check named the row's namespace, names another namespace than the gate
    admitted the call in or holds a text-class entry or the id: a call the handler
    admitted on no namespace and a call refused at validation. Whether the row's
    namespace is restricted is not known there. Or when a call answered from a stored
    result, which is served once its caller is admitted on the namespace that result
    records, is filed outside that namespace or without the text entry the first call's
    row holds."""
    # No directory restricts anything: the text is left out because no check placed it.
    monkeypatch.setattr(event_args, "directory", lambda: _Directory())
    wired, rows = env.wired, env.rows
    _is_unplaced(_serve(env, env.unreached, _REDACT, transport))
    # A keyed call is filed where its handler's check placed it, and its replay, which
    # runs no handler, where the check of the namespace the stored answer records did.
    first = _serve(env, env.by_id, _UPDATE, transport, key=f"key-{transport}")
    assert _tenant(first) == ("o", "n") and first.args["value"].endswith(_DIGEST)
    replay = _serve(env, env.by_id, _UPDATE, transport, key=f"key-{transport}")
    assert _tenant(replay) == ("o", "n") and replay.args["value"] == first.args["value"]
    rows.clear()
    refused = {**_UPDATE, "char_limit": "not-a-number"}
    if transport == "http":
        assert wired.post(env.by_id, refused).status_code == 422
    else:
        assert wired.call(env.by_id, refused)["isError"] is True
    (row,) = rows
    assert (row.success, row.error_code) == (False, "VALIDATION_FAILED")
    _is_unplaced(row)


@pytest.fixture
def gated(monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[contract._Env, list[Any]]]:
    """Every op behind the real router and role gate, with the HTTP transport's own row
    builder and each row appended to a list in place of its delivery."""
    rows: list[Any] = []
    emit = http_mod._emit_event
    served = contract._patched_app(monkeypatch)
    app_env = next(served)
    monkeypatch.setattr(http_mod, "_emit_event", emit)
    monkeypatch.setattr(ledger, "_dispatch_event", rows.append)
    yield app_env, rows
    served.close()


def test_a_call_by_id_refused_at_the_role_gate_is_filed_without_text(
    gated: tuple[contract._Env, list[Any]],
) -> None:
    """Fails when the row of `memory.update_by_id`, `memory.redact` or `blacklist.remove`
    refused at the role gate, before its handler ran, holds a text-class entry (`value`,
    `reason`) or the id it names, or names a namespace: no check named the namespace of
    the row it acts on."""
    app_env, rows = gated
    for name, text in (
        ("memory.update_by_id", "value"),
        ("memory.redact", "reason"),
        ("blacklist.remove", "reason"),
    ):
        rows.clear()
        op = OPERATIONS_BY_NAME[name]
        body = {**contract._body(op), text: _TEXT}
        response = contract._post(app_env, op, body, "Bearer tok-viewer")
        assert (response.status_code, contract._code(response)) == (403, "AUTH_INSUFFICIENT")
        (row,) = rows
        assert (row.success, _tenant(row)) == (False, (contract.ORG, "-")), name
        assert _text_entries(row) == [], name
        assert _name_entries(row) == [], name
    assert app_env.ran == []


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_a_call_that_failed_after_its_check_is_filed_in_the_checked_namespace(
    env: _Env, transport: str
) -> None:
    """Fails when the row of a call by id that failed after its handler's check admitted
    the caller on the row's namespace is filed outside that namespace, or holds a
    text-class entry while the namespace is restricted."""
    if transport == "http":
        assert env.wired.post(env.fails, _UPDATE).status_code == 500
    else:
        assert "error" in env.wired.frames(env.fails, _UPDATE, batch=False).json()
    (row,) = env.rows
    assert (row.success, row.error_code) == (False, "INTERNAL_ERROR")
    assert _tenant(row) == ("o", "n")
    assert _text_entries(row) == []


def test_a_batch_entrys_noted_namespace_names_no_other_entrys_row(
    env: _Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when, in one JSON-RPC batch over MCP, the namespace a call's handler noted
    names the row of the call after it, whose handler admitted the caller on none: each
    entry's row is filed by what its own call noted, and the second holds no text-class
    entry."""
    monkeypatch.setattr(event_args, "directory", lambda: _Directory())
    calls = [(env.by_id, _UPDATE), (env.unreached, _REDACT)]
    frames = [
        {
            "jsonrpc": "2.0",
            "id": number,
            "method": "tools/call",
            "params": {"name": tool(op), "arguments": body},
        }
        for number, (op, body) in enumerate(calls, 1)
    ]

    async def _post() -> httpx.Response:
        transport = httpx.ASGITransport(app=env.wired.app)
        async with httpx.AsyncClient(transport=transport) as client:
            return await client.post(
                "http://test/mcp",
                content=json.dumps(frames),
                headers={"Content-Type": "application/json"},
            )

    answers = asyncio.run(_post()).json()
    assert [(a["id"], a["result"]["isError"]) for a in answers] == [(1, False), (2, False)]
    noting, unplaced = env.rows
    assert (noting.operation, _tenant(noting)) == (env.by_id.name, ("o", "n"))
    assert noting.args["value"].endswith(_DIGEST)
    assert unplaced.operation == env.unreached.name
    _is_unplaced(unplaced)


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_the_interrupted_row_of_a_call_by_id_is_filed_as_the_gate_admitted_it(
    env: _Env, transport: str
) -> None:
    """Fails when the `REQUEST_INTERRUPTED` row of a marked call by id that ended with no
    answer after its handler's check names another namespace than the gate admitted the
    call in, or holds an entry of the call's arguments: both transports take that row's
    identity before the handler runs."""
    with pytest.raises(_Stopped):
        if transport == "http":
            asyncio.run(_endpoint(env.stops, _UPDATE))
        else:
            env.wired.call(env.stops, _UPDATE)
    (row,) = env.rows
    assert (row.success, row.error_code) == (False, "REQUEST_INTERRUPTED")
    assert (row.transport, _tenant(row)) == (transport, ("o", "-"))
    assert sorted(key for key in row.args if key == "_sha256" or key in _UPDATE) == []


_EVERY_ORG = AuthInfo(
    subject="caller", org="*", namespaces=("*",), roles=(Role.WRITER,), is_service_account=True
)


def _in_request(
    admitted: tuple[str, str], check: Callable[[], None], auth: AuthInfo | None = _EVERY_ORG
) -> None:
    """Run `check` as a request the gate admitted in `admitted`, by a token of every org
    or with the `auth` given (None: no token)."""

    def request() -> None:
        set_current_auth(auth)
        request_work.begin().admitted = admitted
        check()

    contextvars.copy_context().run(request)


def _namespace(op: str, body: dict[str, Any] | None = None) -> str:
    return ledger_identity(op, body or {})["namespace"]


def test_the_noted_namespace_names_the_row_of_a_call_by_id_in_the_admitted_org() -> None:
    """Fails when the namespace a handler's check noted names the row of a call outside
    the org the gate admitted it in, or of a call to an op whose namespace the gate
    checked and that is not addressed by a row's id; or when it does not name the row of
    a call the gate admitted under no namespace, as it admits `memory.verify`, whose
    `namespace` the handler reads only with a key, and `decision.review`, whose
    `namespace` is the one the caller works in, or of `memory.apply_everywhere`, which the
    gate admits in the namespace it names; or when the row of `namespace.register` names
    the namespace the call sent or holds its `description` or its owner, no check having
    noted one, as for a first registration, or names none or leaves an argument out once
    the admin check of an update has; or when the row of a `decision.review` mark holds
    its `reason` or its id
    before a note names the decision's namespace, or loses its `action` there, or leaves
    one of them out once a note does; or when a note changes the org of a row."""
    body = {"org": "o", "namespace": "default-ns", "memory_id": _MID}
    mark = {**body, "action": "reject", "reason": _TEXT}

    def no_namespace_admitted() -> None:
        # The gate admits an op that names a namespace it does not check under none:
        # until a check notes one, the row names none and keeps, beside its identity
        # fields, only the arguments that name nothing a namespace holds.
        register = {
            "org": "o",
            "namespace": "n",
            "owner_email": "owner",
            "kind": "memory",
            "description": _TEXT,
        }
        assert _namespace("namespace.register", register) == "-"
        assert ledger_arguments("namespace.register", register, failed=False) == {
            "org": "o",
            "namespace": "n",
            "kind": "memory",
        }
        for name in ("memory.verify", "decision.review"):
            assert _namespace(name, body) == "-", name
        # Until its lookup names the decision's namespace, a mark's row holds neither its
        # reason nor the decision's id.
        assert ledger_arguments("decision.review", mark, failed=False) == {
            "org": "o",
            "namespace": "default-ns",
            "action": "reject",
        }
        assert _namespace("memory.update_by_id") == "-"
        request_work.note_row_namespace("elsewhere", "n")
        assert _namespace("memory.update_by_id") == "-"
        assert ledger_arguments("memory.update_by_id", _UPDATE, failed=False) == {"org": "o"}
        request_work.note_row_namespace("o", "n")
        assert request_work.row_namespace() == ("o", "n")
        for name in (
            "memory.update_by_id",
            "memory.copy_to",
            "memory.cross_promote",
            "erasure.status",
        ):
            assert ledger_identity(name, {})["org"] == "o", name
            assert _namespace(name) == "n", name
        for name in ("memory.verify", "decision.review"):
            assert _namespace(name, body) == "n", name
        # An update of a registered namespace, once its admin check has noted it.
        assert _namespace("namespace.register", register) == "n"
        assert ledger_arguments("namespace.register", register, failed=False) == register
        assert ledger_arguments("decision.review", mark, failed=False) == mark
        assert ledger_arguments("memory.update_by_id", _UPDATE, failed=False) == _UPDATE
        # A noted name that is blank or padded names nothing: no gate admits such a name.
        for name in ("", "  ", " n", "n "):
            request_work.note_row_namespace("o", name)
            assert _namespace("memory.copy_to") == "-", repr(name)
            assert ledger_arguments("memory.update_by_id", _UPDATE, failed=False) == {"org": "o"}

    _in_request(("o", "-"), no_namespace_admitted)

    def a_namespace_admitted() -> None:
        request_work.note_row_namespace("o", "n")
        assert _namespace("memory.apply_everywhere", body) == "n"
        assert _namespace("stewardship.review", body) == "default-ns"

    _in_request(("o", "default-ns"), a_namespace_admitted)

    def no_org_admitted() -> None:
        request_work.note_row_namespace("o", "n")
        filed = ledger_identity("erasure.status", {"erasure_id": "e1"})
        assert (filed["org"], filed["namespace"]) == ("-", "-")
        assert ledger_arguments("erasure.status", {"erasure_id": "e1"}, failed=False) == {}

    _in_request(("-", "-"), no_org_admitted)

    # Outside a request there is no bag to keep a note in.
    with request_work.http_owner({"type": "http"}):
        request_work.note_row_namespace("o", "n")
        assert request_work.row_namespace() is None


_COPY = {"from_org": "install", "from_namespace": "a", "to_namespace": "b", "memory_key": "k"}


def _copy_filed(op: str = "memory.copy_to") -> tuple[str, str]:
    row = ledger_identity(op, _COPY)
    return row["org"], row["namespace"]


def _no_token(monkeypatch: pytest.MonkeyPatch, identity_provider: str) -> None:
    """A server that verifies no token, under `identity_provider` ("" is the single-user
    one such a server takes), whose own org is `install`."""
    monkeypatch.setattr(settings, "auth_required", False)
    monkeypatch.setattr(settings, "identity_provider", identity_provider)
    monkeypatch.setattr(settings, "self_signup_org", "install")


def test_a_copy_with_no_token_on_a_single_user_server_is_filed_in_the_namespace_it_writes_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a namespace noted in the org a row is filed under does not name the row
    of a call the gate admitted under no org: a copy with no token on a single-user
    server is filed under the install's own org, in the namespace it writes to, with its
    arguments. Or when a note of another org than the row's names its namespace."""

    def on_a_single_user_server() -> None:
        assert _copy_filed() == ("install", "-")
        request_work.note_row_namespace("install", "b")
        for op in ("memory.copy_to", "memory.cross_promote"):
            assert _copy_filed(op) == ("install", "b"), op
        assert ledger_arguments("memory.copy_to", _COPY, failed=False) == _COPY
        for org in ("-", "elsewhere"):
            request_work.note_row_namespace(org, "b")
            assert _copy_filed() == ("install", "-"), org

    _no_token(monkeypatch, "")
    _in_request(("-", "-"), on_a_single_user_server, auth=None)


def test_a_note_names_no_namespace_on_a_row_under_no_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the row of a call with no token on a server that is not a single-user
    one, which is filed under no org, names a namespace a handler's check noted, under
    whichever org the note was written: a row under org `-` has namespace `-` and is
    built from no argument."""

    def under_no_org() -> None:
        for org in ("-", "install"):
            request_work.note_row_namespace(org, "b")
            assert _copy_filed() == ("-", "-"), org
            assert ledger_arguments("memory.copy_to", _COPY, failed=False) == {}

    _no_token(monkeypatch, "gateway")
    _in_request(("-", "-"), under_no_org, auth=None)


@pytest.mark.parametrize(
    ("reach", "filed"),
    [
        ({"gone": True}, ("o", "gone")),
        ({"gone": True, "other": True}, None),
        ({}, None),
        ({"gone": True, "other": None}, None),
    ],
)
def test_a_read_of_the_past_by_id_notes_the_one_namespace_whose_history_holds_it(
    monkeypatch: pytest.MonkeyPatch, reach: dict[str, bool | None], filed: tuple[str, str] | None
) -> None:
    """Fails when a read of the past by id notes, for the call's ledger row, another
    namespace than the one reachable namespace whose history holds the id, or notes one
    when the caller reaches two of them, none, or one whose grant could not be read."""

    async def _holders(_org: str, _memory_id: str) -> list[str]:
        return ["gone", "other"]

    async def _reach(_org: str, namespace: str) -> bool | None:
        return reach.get(namespace, False)

    monkeypatch.setattr(past_time_store, "namespaces_of_id", _holders)
    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr("server.auth.fail_closed.note_answered_unverified", lambda: None)

    async def read() -> tuple[str | None, tuple[str, str] | None]:
        request_work.begin()
        answer = await memory_handlers._history_namespace_of_id("o", _MID)
        return answer, request_work.row_namespace()

    assert asyncio.run(read()) == (filed[1] if filed else None, filed)


@pytest.mark.parametrize("admitted", [True, False])
def test_a_redaction_notes_the_namespace_that_holds_the_version_it_names(
    monkeypatch: pytest.MonkeyPatch, admitted: bool
) -> None:
    """Fails when `memory.redact`, once its check admitted the caller as an admin of the
    namespace that holds the version it names, notes another namespace for its ledger row
    or none; or notes one when that check refuses the caller."""
    checked: list[tuple[str, str, Role]] = []

    async def _target(_org: str, _memory_id: str, _version: int) -> Any:
        return SimpleNamespace(namespace="n")

    async def _reach(org: str, namespace: str, role: Role) -> bool:
        checked.append((org, namespace, role))
        return admitted

    async def _redacted(*_a: Any, **_k: Any) -> MemoryRedactOutput:
        return MemoryRedactOutput(redacted=True)

    monkeypatch.setattr(memory_repo, "find_history_target", _target)
    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr(curation, "redact_version", _redacted)

    async def redact() -> tuple[bool, tuple[str, str] | None]:
        set_current_auth(_EVERY_ORG)  # in the task's own context
        request_work.begin()
        out = await curation.handle_memory_redact(MemoryRedactInput(**_REDACT))
        return out.redacted, request_work.row_namespace()

    assert asyncio.run(redact()) == ((True, ("o", "n")) if admitted else (False, None))
    assert checked == [("o", "n", Role.ADMIN)]


@pytest.mark.parametrize("op", ["memory.copy_to", "memory.cross_promote"])
@pytest.mark.parametrize("admitted_on_destination", [True, False])
def test_a_copy_between_namespaces_is_filed_in_the_one_it_writes_to(
    monkeypatch: pytest.MonkeyPatch, op: str, admitted_on_destination: bool
) -> None:
    """Fails when a copy between two namespaces notes another namespace for its row than
    the one it writes to, once the caller is admitted on it; or notes one when the caller
    is refused on the destination, the check of the source having passed."""

    async def _reach(_org: str, namespace: str, _role: Role) -> bool:
        return namespace == "source" or admitted_on_destination

    async def _refusal(message: str, *_a: Any) -> AuthInsufficientError:
        return AuthInsufficientError(message)

    async def _absent(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr(authz, "scope_refusal", _refusal)
    monkeypatch.setattr(memory_repo, "get_by_id", _absent)
    monkeypatch.setattr(memory_repo, "get_by_key", _absent)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    ends = {"from_org": "o", "from_namespace": "source", "to_namespace": "destination"}
    noted: list[tuple[str, str] | None] = []

    async def copy() -> None:
        set_current_auth(_EVERY_ORG)  # in the task's own context
        request_work.begin()
        try:
            if op == "memory.copy_to":
                await copy_ops.handle_memory_copy_to(MemoryCopyToInput(**ends, memory_key="k"))
            else:
                await copy_ops.handle_memory_cross_promote(
                    MemoryCrossPromoteInput(**ends, from_memory_id=_MID)
                )
        finally:
            noted.append(request_work.row_namespace())

    # The source row is absent, so an admitted copy ends once both checks have run.
    with pytest.raises(NotFoundError if admitted_on_destination else AuthInsufficientError):
        asyncio.run(copy())
    assert noted == [("o", "destination") if admitted_on_destination else None]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_namespaces_readers_see_a_call_by_id(env: _Env) -> None:
    """On real SQL, over the row the transport filed: a history rule's leaf for the
    namespace that holds the row counts the call by id, the namespace's cost cap reads
    its spend, and the mentor's profile of the agent in that namespace counts it. Fails
    when the row is filed in a namespace none of the three reads."""
    row = _serve(env, env.by_id, {**_UPDATE, "agent": "a"}, "http")
    filed = (row.org, row.namespace, row.agent, row.user_id, row.session_id, row.operation)
    ch = LocalCH(
        *(ddl(t) for t in ("namespaces", "agent_events", "agent_events_private")),
        ddl("agent_spend_hourly"),
        "INSERT INTO loom.agent_spend_hourly (org, namespace, scope, user_id, operation, hour, "
        "cost_usd, ingested_hwm) VALUES ('', '', 'w', '', '', toStartOfHour(now()), 0, "
        "now64(3) - INTERVAL 2 MINUTE)",
        "INSERT INTO loom.agent_events (ts, ingested_at, org, namespace, agent, user_id, "
        f"session_id, operation, success, upstream_cost_usd) VALUES (now(), now64(3), "
        f"{', '.join(repr(v) for v in filed)}, 1, 0.5)",
    )

    async def read() -> tuple[Any, Any, Any]:
        leaf = policy_rules.Formerly(op="formerly", within="1h", operation=[row.operation])
        ctx = policy_rules.CallContext(
            org="o", namespace="n", agent="a", user_id="-", session_id="-", operation="memory.set"
        )
        compiled = policy_rules.compile_leaf(leaf, ctx)
        counted = await ch.query_one(compiled.sql, compiled.params)
        spend = await budget._read([("o", "n")], users="capped", ch=ch)
        profile = mentor_store.ProfileReads(
            "o",
            "n",
            "a",
            3600,
            ops={"sets": (), "gets": (), "searches": (), "packs": ()},
            limits=dict.fromkeys(("ttl", "large", "huge", "advisory", "clip", "episodic_chars"), 1),
            ch=ch,
        )
        return counted, spend[("o", "n")].ops, await profile.op_counts()

    counted, spent, calls = asyncio.run(read())
    assert int(counted["n"]) == 1
    assert spent == {row.operation: 0.5}
    assert calls == {row.operation: 1}


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_the_mentor_hint_of_a_call_by_id_is_for_the_namespace_its_row_is_filed_in(
    env: _Env, monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when the mentor hint of a served call by id is asked for another org and
    namespace than the call's row is filed in: the namespace that holds the row once the
    handler admitted the caller on it, and none when it admitted the caller on none."""
    asked: list[dict[str, Any]] = []

    def _hint(_op: str, _arguments: Any, _result: Any, **kw: Any) -> None:
        asked.append(kw)

    monkeypatch.setattr(mentor, "call_hint", _hint)
    _serve(env, env.by_id, _UPDATE, transport)
    _serve(env, env.unreached, _REDACT, transport)
    placed, unplaced = asked
    assert (placed["org"], placed["namespace"], placed["session_key"]) == ("o", "n", "o/n/-")
    assert (unplaced["org"], unplaced["namespace"]) == ("o", "")


_GET_BY_ID = OPERATIONS_BY_NAME["memory.get_by_id"]
_UNHELD = "22222222-2222-2222-2222-222222222222"  # an id no namespace holds
_ANOTHER = "33333333-3333-3333-3333-333333333333"  # an earlier id of the key `_MID` names
_THEN = "2024-03-01T00:00:00Z"
_BEFORE_THEN = 1_700_000_000 * 10**9  # a version stamped (epoch ns) in the year before
_AFTER_THEN = 1_720_000_000 * 10**9  # and one stamped later in the year of `_THEN`


def _held_row(**cols: Any) -> MemoryRow:
    """The row namespace `n` holds under `_MID`, written by `their-user`."""
    base: dict[str, Any] = {
        "memory_id": _MID,
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "their-user",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": "v",
        "content_sha256": "abc",
        "version": 7,
        "confidence": 1.0,
        "pinned": False,
        "expires_at": None,
        "created_at": datetime(2000, 1, 1),
    }
    return MemoryRow(**{**base, **cols})


@dataclasses.dataclass
class _ReadById:
    """`memory.get_by_id` with its own handler behind both transports."""

    wired: Transports
    rows: list[Any]
    hints: list[dict[str, Any]]
    held: MemoryRow

    def ask(self, transport: str, memory_id: str, **fields: Any) -> tuple[Any, Any, dict[str, Any]]:
        """The call's answer, the row it left and the keywords the mentor was asked with."""
        body = {"org": "o", "memory_id": memory_id, "agent": "a", **fields}
        rows, hints = len(self.rows), len(self.hints)
        if transport == "http":
            response = self.wired.post(_GET_BY_ID, body)
            assert response.status_code == 200
            answer = response.json()
        else:
            answer = self.wired.call(_GET_BY_ID, body)
            assert answer["isError"] is False
        (row,) = self.rows[rows:]
        (hint,) = self.hints[hints:]
        assert (row.success, row.transport) == (True, transport)
        return answer, row, hint


@pytest.fixture
def read_by_id(monkeypatch: pytest.MonkeyPatch) -> _ReadById:
    """Namespace `n` holds `_MID` and no namespace holds `_UNHELD`. The head is read
    inside the caller's read scope, and no history holds an id that has no live head."""
    rows: list[Any] = []
    hints: list[dict[str, Any]] = []

    async def _holders(_org: str, memory_id: str, **_: Any) -> list[str]:
        return ["n"] if memory_id == _MID else []

    async def _no_history(_org: str, _memory_id: str) -> list[str]:
        return []

    async def _head(memory_id: str, *, scope: Any, **_: Any) -> MemoryRow | None:
        row = read.held
        inside = memory_id == _MID and row_in_read_scope(scope, row.user_id, row.session_id)
        return row if inside else None

    def _hint(_op: str, _arguments: Any, _result: Any, **kw: Any) -> None:
        hints.append(kw)

    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    monkeypatch.setattr(memory_repo, "get_by_id", _head)
    monkeypatch.setattr(past_time_store, "namespaces_of_id", _no_history)
    monkeypatch.setattr(mentor, "call_hint", _hint)
    _authz_without_a_store(monkeypatch)
    wired = wire(monkeypatch, [_GET_BY_ID], rows)
    read = _ReadById(wired=wired, rows=rows, hints=hints, held=_held_row())
    return read


def _another_users_row(read: _ReadById, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The token reads the rows of its own user only, and the row is another user's."""
    own = dataclasses.replace(read.wired.auth, read_scope="own_user", read_user_id="own-user")
    read.wired.auth = own
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(return_value=own))
    return {}


def _a_row_past_its_retention(read: _ReadById, _monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A `high` row whose expiry has passed."""
    read.held = _held_row(sensitivity="high", expires_at=datetime(2000, 1, 2))
    return {}


def _a_read_at_a_past_time(
    monkeypatch: pytest.MonkeyPatch,
    versions: list[MemoryRow],
    newest: int | None,
    fence: past_time.Fence,
    *,
    dropped: bool,
) -> dict[str, Any]:
    """A read at `_THEN` of the key `_MID` names. The key's history holds `versions` and
    its head is the live version `newest`, or with None the key has no head and no
    history; `fence` is what the erasures reach. The read judges the key as the server
    does and answers with the coverage of the namespace it read; `dropped` is whether it
    drops the key."""
    bounds = head = None
    if newest is not None:
        written = version_time(newest)
        bounds = past_time_store.KeyBounds(
            newest=newest,
            last_delete=None,
            next_above=None,
            anonymized_through=None,
            high=False,
            first_write=written,
            newest_sha256="abc",
            newest_status="active",
        )
        head = past_time_store.Head(
            version=newest, tombstoned_at=None, expires_at=None, created_at=written
        )

    async def _key(*_a: Any, **_k: Any) -> tuple[str, str, str, str]:
        return ("a", "their-user", "-", "k")

    async def _judged(
        _org: str, namespace: str, _identity: Any, keys: list[str], instants: Any, **_: Any
    ) -> past_time.PastRead:
        answer = past_time.judge(
            ("a", "their-user", "-", keys[0]),
            versions,
            bounds,
            head,
            instants,
            window=None,
            fence=fence,
            stated_dates_only=False,
            now=datetime(2030, 1, 1, tzinfo=UTC),
        )
        assert answer.dropped is dropped
        coverage = past_time._coverage(
            instants, namespace, [answer], history=past_time.HistoryStart(), window=None
        )
        return past_time.PastRead({keys[0]: answer}, coverage)

    monkeypatch.setattr(past_time, "key_of_id", _key)
    monkeypatch.setattr(past_time, "read_keys", _judged)
    return {"known_as_of": _THEN}


def _a_key_dropped_at_a_past_time(
    _read: _ReadById, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """A read at another time whose key the head check or an erasure's fence drops."""
    return _a_read_at_a_past_time(monkeypatch, [], None, past_time.Fence(whole=True), dropped=True)


def _a_key_first_written_after_the_time_asked(
    _read: _ReadById, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """A read at another time of a live key whose one version is stamped after it, under
    no fence."""
    version = _held_row(version=_AFTER_THEN, created_at=version_time(_AFTER_THEN))
    return _a_read_at_a_past_time(
        monkeypatch, [version], _AFTER_THEN, past_time.Fence(), dropped=False
    )


def _a_key_another_id_held_at_the_time_asked(
    _read: _ReadById, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """A read at another time whose key held, then, a version of another id, under no
    fence."""
    version = _held_row(
        memory_id=_ANOTHER, version=_BEFORE_THEN, created_at=version_time(_BEFORE_THEN)
    )
    return _a_read_at_a_past_time(
        monkeypatch, [version], _BEFORE_THEN, past_time.Fence(), dropped=False
    )


def _a_key_outside_the_read_scope_at_a_past_time(
    _read: _ReadById, monkeypatch: pytest.MonkeyPatch
) -> dict[str, Any]:
    """A read at another time of an id whose key the caller's read scope does not hold."""

    async def _no_key(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(past_time, "key_of_id", _no_key)
    return {"known_as_of": _THEN}


@pytest.mark.parametrize("transport", ["http", "mcp"])
@pytest.mark.parametrize(
    "not_there",
    [
        _another_users_row,
        _a_row_past_its_retention,
        _a_key_dropped_at_a_past_time,
        _a_key_outside_the_read_scope_at_a_past_time,
    ],
)
def test_a_read_by_id_answered_as_for_a_missing_row_is_filed_as_an_id_no_namespace_holds(
    read_by_id: _ReadById,
    monkeypatch: pytest.MonkeyPatch,
    not_there: Callable[[_ReadById, pytest.MonkeyPatch], dict[str, Any]],
    transport: str,
) -> None:
    """Fails when `memory.get_by_id` of an id a namespace the caller reads holds, answered
    as for a missing row (the row is outside the token's read scope or past its retention,
    or at another time its key is dropped or outside that scope), leaves another answer,
    ledger row or mentor question than the same call of an id no namespace holds: the row
    is filed as the gate admitted the call and the mentor is asked for no namespace."""
    fields = not_there(read_by_id, monkeypatch)
    answer, row, hint = read_by_id.ask(transport, _MID, **fields)
    unheld_answer, unheld, unheld_hint = read_by_id.ask(transport, _UNHELD, **fields)
    assert answer == unheld_answer
    assert (_tenant(row), hint["org"], hint["namespace"]) == (("o", "-"), "o", "")
    assert _filed_as(row) == _filed_as(unheld)
    assert hint == unheld_hint


@pytest.mark.parametrize("transport", ["http", "mcp"])
@pytest.mark.parametrize(
    "nothing_then",
    [_a_key_first_written_after_the_time_asked, _a_key_another_id_held_at_the_time_asked],
)
def test_a_past_time_read_by_id_whose_answer_names_the_namespace_is_filed_in_it(
    read_by_id: _ReadById,
    monkeypatch: pytest.MonkeyPatch,
    nothing_then: Callable[[_ReadById, pytest.MonkeyPatch], dict[str, Any]],
    transport: str,
) -> None:
    """Fails when `memory.get_by_id` at another time, of an id whose key the read judged
    and did not drop (the key held no version then, or a version of another id), answers
    `found: false` without the coverage of the namespace it read, or leaves a row outside
    that namespace: the answer names the namespace, so it is not the answer for an id no
    namespace holds, and the call's row is filed where the read was."""
    fields = nothing_then(read_by_id, monkeypatch)
    answer, row, hint = read_by_id.ask(transport, _MID, **fields)
    unheld_answer, unheld, _ = read_by_id.ask(transport, _UNHELD, **fields)
    said, unheld_said = (_body(a, transport) for a in (answer, unheld_answer))
    assert (said["found"], said["coverage"]["namespace"]) == (False, "n")
    assert (unheld_said["found"], unheld_said["coverage"]["namespace"]) == (False, "")
    assert said != unheld_said
    assert (_tenant(row), hint["namespace"]) == (("o", "n"), "n")
    assert _tenant(unheld) == ("o", "-")


def _body(answer: Any, transport: str) -> dict[str, Any]:
    """The op's answer in what `transport` returned: the HTTP body, or the structured
    content of the MCP result."""
    body = answer if transport == "http" else answer["structuredContent"]
    return body  # type: ignore[no-any-return]


_DECISION = {"memory_type": "decision"}
_SCOPED = {"tags": ["scope:session", "lineage:s1"]}

# Each op addressed by a row's id that finds the row's namespace and then reads its head:
# the call, the columns of the head it acts on, what it sends to act under the lock or
# lease its write takes, and its answer for an id no namespace holds.
_READS_ITS_HEAD: dict[str, tuple[Callable[..., Any], dict[str, Any], dict[str, Any], Any]] = {
    "memory.update_by_id": (
        lambda **more: memory_update.handle_memory_update_by_id(
            MemoryUpdateByIdInput(org="o", memory_id=_MID, value="v", **more)
        ),
        {},
        {"if_match_sha256": "0" * 64},
        MemoryUpdateByIdOutput(updated=False),
    ),
    "memory.verify": (
        lambda **more: memory_verify.handle_memory_verify(
            MemoryVerifyInput(org="o", memory_id=_MID, **more)
        ),
        _DECISION,
        {},
        MemoryVerifyOutput(found=False),
    ),
    "memory.apply_everywhere": (
        lambda **more: apply_everywhere.handle_memory_apply_everywhere(
            MemoryApplyEverywhereInput(org="o", memory_id=_MID, **more)
        ),
        _SCOPED,
        {},
        MemoryApplyEverywhereOutput(applied=False, reason="not_found"),
    ),
    "decision.review": (
        lambda **more: decision_review.handle_decision_review(
            DecisionReviewInput(
                org="o", namespace="mine", memory_id=_MID, action="withdraw", **more
            )
        ),
        _DECISION,
        {},
        None,  # 404 NOT_FOUND
    ),
}


@pytest.mark.parametrize("gone", ["before its head is read", "under the lock of its write"])
@pytest.mark.parametrize("op", sorted(_READS_ITS_HEAD))
def test_a_call_by_id_that_finds_no_live_row_leaves_no_namespace_noted(
    monkeypatch: pytest.MonkeyPatch, op: str, gone: str
) -> None:
    """Fails when a call by id whose handler admitted the caller on the namespace that
    holds the id, and then found no live row of it there (before its write, or under the
    lock or lease its write takes), leaves that namespace noted for its ledger row: the
    call answers as for an id no namespace holds, and its row is filed as that one's."""
    call, columns, under_lock, not_there = _READS_ITS_HEAD[op]
    first = gone == "before its head is read"
    heads = [] if first else [_held_row(**columns)]
    noted: list[tuple[str, str] | None] = []
    left: list[tuple[str, str] | None] = []

    async def _holders(_org: str, _memory_id: str, **_: Any) -> list[str]:
        return ["n"]

    async def _reach(*_a: Any, **_k: Any) -> bool:
        return True

    async def _head(*_a: Any, **_k: Any) -> MemoryRow | None:
        noted.append(request_work.row_namespace())
        return heads.pop(0) if heads else None

    async def _ready() -> bool:
        return True

    async def _no_head(_row: Any) -> Any:
        return SimpleNamespace(head=await _head())

    @contextlib.asynccontextmanager
    async def _held(*_a: Any, **_k: Any) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr(memory_repo, "get_by_id", _head)
    monkeypatch.setattr(memory_update, "get_client", lambda: object())
    monkeypatch.setattr(decision_review, "review_fleet_ready", _ready)
    monkeypatch.setattr(decision_review, "review_lease", _held)
    monkeypatch.setattr(decision_review, "_review_reads", _no_head)
    monkeypatch.setattr(key_write_lock.key_write_locks, "hold", _held)

    async def answered() -> Any:
        set_current_auth(_EVERY_ORG)  # in the task's own context
        request_work.begin()
        try:
            return await call(**({} if first else under_lock))
        except NotFoundError:
            return None
        finally:
            left.append(request_work.row_namespace())

    assert asyncio.run(answered()) == not_there
    # The check had noted the namespace when the head was read, and the answer dropped it.
    assert noted == [("o", "n")] * (1 if first else 2)
    assert left == [None]


@pytest.mark.parametrize("admitted", [True, False])
def test_a_verify_by_key_that_finds_no_row_is_filed_in_the_namespace_its_check_admitted(
    monkeypatch: pytest.MonkeyPatch, admitted: bool
) -> None:
    """Fails when `memory.verify` by key, whose check admitted the caller as a writer of
    the namespace the call names and which then found no row under the key, leaves no
    namespace noted for its ledger row or another one: by key the answer is the same
    whether or not the key exists there, so the row stays in that namespace. Or when a
    call the check refuses leaves a namespace noted."""
    left: list[tuple[str, str] | None] = []

    async def _reach(*_a: Any, **_k: Any) -> bool:
        return admitted

    async def _absent(*_a: Any, **_k: Any) -> None:
        return None

    async def _unnoted(*_a: Any, **_k: Any) -> bool:
        return False

    monkeypatch.setattr(authz, "row_reach", _reach)
    monkeypatch.setattr(memory_verify, "wielding_admits_read", _unnoted)
    monkeypatch.setattr(memory_repo, "get_by_key", _absent)

    async def answered() -> MemoryVerifyOutput | int:
        set_current_auth(_EVERY_ORG)  # in the task's own context
        request_work.begin()
        by_key = MemoryVerifyInput(org="o", namespace="n", memory_key="k")
        try:
            return await memory_verify.handle_memory_verify(by_key)
        except HTTPException as refused:
            return refused.status_code
        finally:
            left.append(request_work.row_namespace())

    assert asyncio.run(answered()) == (MemoryVerifyOutput(found=False) if admitted else 403)
    assert left == [("o", "n") if admitted else None]


_APPLY = OPERATIONS_BY_NAME["memory.apply_everywhere"]


@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_an_apply_everywhere_by_key_is_filed_in_the_namespace_it_names_with_its_key(
    monkeypatch: pytest.MonkeyPatch, transport: str
) -> None:
    """Fails when the row of `memory.apply_everywhere` by key, whose namespace the gate
    checks and whose handler's check admitted the caller on it, is filed outside the
    namespace the call names or loses its `memory_key` column or argument, whether the
    call wrote a version or found no row under the key, or loses the message of the
    refusal of a key live under two writers; or when the row of a call by id that finds
    no live row names the namespace that holds the id, or holds the id."""
    rows: list[Any] = []
    live = {"k": [_MID], "twice": [_MID, _ANOTHER]}

    async def _holders(_org: str, _memory_id: str, **_: Any) -> list[str]:
        return ["n"]

    async def _live(inp: Any, _ch: Any) -> list[dict[str, Any]]:
        return [{"memory_id": memory_id} for memory_id in live.get(inp.memory_key, [])]

    async def _head(_memory_id: str, **_: Any) -> MemoryRow | None:
        return heads.pop(0) if heads else None

    async def _revised(*_a: Any, **_k: Any) -> MemoryUpdateByIdOutput:
        return MemoryUpdateByIdOutput(updated=True, new_version=8, content_sha256="abc")

    monkeypatch.setattr(memory_repo, "namespaces_of_id", _holders)
    monkeypatch.setattr(memory_repo, "get_by_id", _head)
    monkeypatch.setattr(apply_everywhere, "live_rows_for_key", _live)
    monkeypatch.setattr(apply_everywhere, "get_client", lambda: object())
    monkeypatch.setattr(apply_everywhere, "revise_fetched_row", _revised)
    monkeypatch.setattr(mentor, "call_hint", lambda *_a, **_k: None)
    monkeypatch.setattr(event_args, "directory", lambda: _Directory())
    _authz_without_a_store(monkeypatch)
    wired = wire(monkeypatch, [_APPLY], rows)
    register_exception_handler(wired.app)
    writer = dataclasses.replace(wired.auth, roles=(Role.WRITER,))
    wired.auth = writer
    monkeypatch.setattr(bearer_mod, "authenticate_token", AsyncMock(return_value=writer))

    def sent(body: dict[str, Any], *, refused: bool = False) -> tuple[dict[str, Any], Any]:
        """The answer to `body` and the one more row the call left."""
        before = len(rows)
        if transport == "http":
            response = wired.post(_APPLY, body)
            assert response.status_code == (409 if refused else 200)
            answer = response.json()
        else:
            answer = wired.call(_APPLY, body)
            assert answer["isError"] is refused
        (row,) = rows[before:]
        return answer, row

    def by_key(key: str) -> dict[str, Any]:
        return {"org": "o", "namespace": "n", "memory_key": key}

    def is_in_the_namespace_with_its_key(row: Any, key: str) -> None:
        assert _tenant(row) == ("o", "n")
        assert row.args["memory_key"] == key
        assert row.memory_key == (key if transport == "http" else "")  # MCP writes no column

    heads = [_held_row(**_SCOPED)]
    answer, written = sent(by_key("k"))
    assert _body(answer, transport)["applied"] is True
    is_in_the_namespace_with_its_key(written, "k")
    answer, absent = sent(by_key("absent"))
    assert _body(answer, transport)["reason"] == "not_found"
    is_in_the_namespace_with_its_key(absent, "absent")
    _, ambiguous = sent(by_key("twice"), refused=True)
    assert (ambiguous.success, ambiguous.args["error_class"]) == (False, "HTTPException")
    is_in_the_namespace_with_its_key(ambiguous, "twice")
    assert ambiguous.args["error"].startswith("409: ")
    # By id the namespace that holds the id is found and its head is gone: the answer is
    # the one for an id no namespace holds, and so is the row.
    answer, missed = sent({"org": "o", "memory_id": _MID})
    assert _body(answer, transport)["reason"] == "not_found"
    assert (_tenant(missed), missed.memory_key) == (("o", "-"), "")
    assert _name_entries(missed) == []


@pytest.mark.parametrize("write", ["a correction", "a mark"])
def test_a_review_whose_decision_is_gone_after_its_write_leaves_no_namespace_noted(
    monkeypatch: pytest.MonkeyPatch, write: str
) -> None:
    """Fails when `decision.review`, whose lookup noted the namespace that holds the
    decision, reads the head again after the write of a correction or of a mark, finds it
    gone, and leaves that namespace noted for its ledger row: the call answers with the
    not-found error of an id no namespace holds, and its row is filed as that one's."""
    head = _held_row(**_DECISION)
    sha = "0" * 64

    async def _gone(*_a: Any, **_k: Any) -> None:
        return None

    async def _writer(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(
            agent=head.agent,
            user_id=head.user_id,
            session_id=head.session_id,
            record_json=json.dumps({"outcome": "as recorded"}),
            created_at=head.created_at,
        )

    async def _unwritten(*_a: Any, **_k: Any) -> bool:
        return False

    monkeypatch.setattr(decision_review, "_head", _gone)
    monkeypatch.setattr(decision_review, "live_writer_record", _writer)
    monkeypatch.setattr(decision_review, "rewrite_decision", _gone)
    monkeypatch.setattr(decision_review, "reject_by_identity", _unwritten)

    async def reviewed() -> tuple[str, str] | None:
        request_work.begin()
        request_work.note_row_namespace("o", "n")  # as the lookup of the decision does
        if write == "a correction":
            review = DecisionReviewInput(
                org="o",
                namespace="mine",
                memory_id=_MID,
                action="correct",
                if_match_sha256=sha,
                fields={"outcome": "as corrected"},
            )
            written = decision_review._correct(review, head, [], "human:reviewer", sha, False)
        else:
            mark = SimpleNamespace(review_id="r1")
            written = decision_review._write_reject(head, [], mark, sha, undo=False)
        with pytest.raises(NotFoundError, match=decision_review._NOT_FOUND):
            await written
        return request_work.row_namespace()

    assert asyncio.run(reviewed()) is None


def _filed_as(row: Any) -> tuple[Any, ...]:
    """A row's identity and its arguments, which hold no id."""
    assert "memory_id" not in row.args
    return row.org, row.namespace, row.agent, row.user_id, row.session_id, row.args


_NOTE_CALLS = ("note_row_namespace", "drop_row_namespace")
# The calls that find the namespace of the row a call acts on, beside a check that
# passes `files_row` and a function that notes the namespace itself.
_FINDS_THE_NAMESPACE = ("namespace_for_id", "_history_namespace_of_id")


class _Sites(ast.NodeVisitor):
    """The call sites of one file that decide the namespace of a ledger row: each call of
    a `_NOTE_CALLS` function and each call that passes `files_row`, under the function
    that encloses it, with how many such calls that function makes. And each call of
    `gate_row`, which asks the history rules of that namespace, under the op its literal
    argument names; `finders` are the functions that find the namespace, and `calls` each
    call of the file: the function called, the one that calls it, and whether the call
    passes `files_row`. A function that calls `note_row_namespace` itself is a finder
    too, outside `server/auth` (the check every `files_row` goes through) and the
    `_FINDS_THE_NAMESPACE` lookups, whose callers are the finders."""

    finders: set[tuple[str, str]]
    calls: set[tuple[str, tuple[str, str], bool]]

    def __init__(self, file: str, found: Counter[tuple[str, str, str]]) -> None:
        self.file, self.found = file, found
        self.enclosing: list[str] = []
        self.finders = set()
        self.calls = set()

    def _function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        self.enclosing.append(node.name)
        self.generic_visit(node)
        self.enclosing.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = _function

    def visit_Call(self, node: ast.Call) -> None:
        func = node.func
        called = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
        where = (self.file, ".".join(self.enclosing))
        files_row = any(keyword.arg == "files_row" for keyword in node.keywords)
        if called in _NOTE_CALLS:
            self.found[(called, *where)] += 1
        if files_row:
            self.found[("files_row", *where)] += 1
        if called == "gate_row":
            (op,) = node.args
            assert isinstance(op, ast.Constant), where  # the op's name, written out
            self.found[(f"gate_row {op.value}", *where)] += 1
        notes = (
            called == "note_row_namespace"
            and not self.file.startswith("server/auth/")
            and "".join(self.enclosing[-1:]) not in _FINDS_THE_NAMESPACE
        )
        if files_row or called in _FINDS_THE_NAMESPACE or notes:
            self.finders.add(where)
        self.calls.add((called, where, files_row))
        self.generic_visit(node)


def _sites() -> tuple[Counter[tuple[str, str, str]], set[tuple[str, str]]]:
    """Every site of `server/` that `_Sites` counts, and the functions that find the
    namespace of the row a call acts on."""
    found: Counter[tuple[str, str, str]] = Counter()
    finders: set[tuple[str, str]] = set()
    for path in sorted(_SERVER.rglob("*.py")):
        text = path.read_text()
        if any(
            name in text for name in ("files_row", "gate_row", *_NOTE_CALLS, *_FINDS_THE_NAMESPACE)
        ):
            sites = _Sites(path.relative_to(_SERVER.parent).as_posix(), found)
            sites.visit(ast.parse(text))
            finders |= sites.finders
    return found, finders


def _callers_of(finder: tuple[str, str]) -> set[tuple[str, str]]:
    """The functions of `server/` that call the function `finder` names: of its own file
    for a private function, of every file for a public one. A function that takes
    `files_row` notes the namespace only for the caller that passes it, so of its calls
    only those that pass `files_row` count."""
    file, name = finder
    chosen_by_caller = "files_row" in inspect.signature(_function_of(finder)).parameters
    paths = [_SERVER.parent / file] if name.startswith("_") else sorted(_SERVER.rglob("*.py"))
    callers: set[tuple[str, str]] = set()
    for path in paths:
        text = path.read_text()
        if f"{name}(" not in text:
            continue
        sites = _Sites(path.relative_to(_SERVER.parent).as_posix(), Counter())
        sites.visit(ast.parse(text))
        callers |= {
            where
            for called, where, files_row in sites.calls
            if called == name and (files_row or not chosen_by_caller)
        }
    return callers


def test_the_rows_namespace_is_noted_only_by_a_check_that_passed() -> None:
    """Fails when a call site in `server/` that decides the namespace of a ledger row is
    added, moved or removed without this list. `request_work.note_row_namespace` is called
    by the five checks that note the namespace they admitted the caller on, once each.
    `files_row` is passed by the checks of the fourteen functions listed, which decide the
    namespace of the row their call acts on (`readable_repository` passes on what its
    caller chose), and by no other check of those files. The transport passes it once,
    for the namespace a stored answer of a call by a row's id records. And
    `request_work.drop_row_namespace` is called where a call by id answers that the row
    is not there. A site outside the list would file a ledger row in a namespace no check
    admitted its caller on, or in the namespace that holds an id the call answered as
    missing. `policy_gate.gate_row` is called once by each handler of `_ASKS_THE_RULES`,
    with its op's name; `handle_memory_verify` calls it twice, for a call by key before
    the lookup and for a call by id once it has the row."""
    found, _ = _sites()
    assert dict(found) == {
        ("note_row_namespace", "server/auth/authz.py", "row_in_scope"): 1,
        ("note_row_namespace", "server/code/app/draft_doc.py", "_require_target"): 1,
        ("note_row_namespace", "server/identity/app/namespace.py", "handle_namespace_register"): 1,
        ("note_row_namespace", "server/memory/app/handlers.py", "_history_namespace_of_id"): 1,
        ("note_row_namespace", "server/memory/app/id_namespace.py", "namespace_for_id"): 1,
        ("files_row", "server/code/app/draft_targets.py", "handle_code_draft_targets"): 1,
        ("files_row", "server/code/app/repo_scope.py", "readable_repository"): 1,
        ("files_row", "server/code/app/repo_scope.py", "requested_repository"): 1,
        ("files_row", "server/erasure/app/handlers.py", "_authorize_status_read"): 3,
        ("files_row", "server/insights/app/audit.py", "handle_audit_list"): 1,
        ("files_row", "server/memory/app/apply_everywhere.py", "_resolve"): 1,
        ("files_row", "server/memory/app/blacklist.py", "handle_blacklist_remove"): 1,
        ("files_row", "server/memory/app/blacklist.py", "handle_blacklist_sweep"): 1,
        ("files_row", "server/memory/app/copy_ops.py", "handle_memory_copy_to"): 1,
        ("files_row", "server/memory/app/copy_ops.py", "handle_memory_cross_promote"): 1,
        ("files_row", "server/memory/app/curation.py", "handle_memory_redact"): 1,
        (
            "files_row",
            "server/memory/app/extraction_policy.py",
            "handle_extraction_policy_get",
        ): 1,
        ("files_row", "server/memory/app/held_writes.py", "handle_memory_held_status"): 1,
        ("files_row", "server/memory/app/verify.py", "handle_memory_verify"): 1,
        ("files_row", "server/transport/gates.py", "_stored_answer_admitted"): 1,
        ("drop_row_namespace", "server/memory/app/apply_everywhere.py", "_not_found"): 1,
        ("drop_row_namespace", "server/memory/app/decision_review.py", "_not_found"): 1,
        ("drop_row_namespace", "server/memory/app/handlers.py", "_memory_get_by_id_at.missing"): 1,
        ("drop_row_namespace", "server/memory/app/handlers.py", "_not_served"): 1,
        ("drop_row_namespace", "server/memory/app/update.py", "_no_live_row"): 1,
        ("drop_row_namespace", "server/memory/app/verify.py", "_not_found"): 1,
        **{(f"gate_row {op}", *where): 1 for where, op in _ASKS_THE_RULES.items()},
        ("gate_row memory.verify", "server/memory/app/verify.py", "handle_memory_verify"): 2,
    }


# The function in which each op asks the history rules of the namespace its check noted
# (`policy_gate.gate_row`), once it has the row: (file, function) and the op.
_ASKS_THE_RULES = {
    ("server/memory/app/update.py", "handle_memory_update_by_id"): "memory.update_by_id",
    ("server/memory/app/handlers.py", "handle_memory_get_by_id"): "memory.get_by_id",
    ("server/memory/app/handlers.py", "_memory_get_by_id_at"): "memory.get_by_id",
    (
        "server/memory/app/apply_everywhere.py",
        "handle_memory_apply_everywhere",
    ): "memory.apply_everywhere",
    ("server/memory/app/verify.py", "handle_memory_verify"): "memory.verify",
    ("server/memory/app/decision_review.py", "handle_decision_review"): "decision.review",
    ("server/memory/app/curation.py", "handle_memory_redact"): "memory.redact",
    ("server/memory/app/blacklist.py", "handle_blacklist_remove"): "blacklist.remove",
    ("server/memory/app/blacklist.py", "handle_blacklist_sweep"): "blacklist.sweep",
    ("server/erasure/app/handlers.py", "handle_erasure_status"): "erasure.status",
    ("server/memory/app/copy_ops.py", "handle_memory_copy_to"): "memory.copy_to",
    ("server/memory/app/copy_ops.py", "handle_memory_cross_promote"): "memory.cross_promote",
    ("server/insights/app/audit.py", "handle_audit_list"): "audit.list",
    ("server/code/app/why.py", "handle_code_why"): "code.why",
    ("server/code/app/catch_up.py", "handle_code_catch_up"): "code.catch_up",
    ("server/code/app/draft_targets.py", "handle_code_draft_targets"): "code.draft_targets",
    ("server/code/app/draft_doc.py", "handle_code_draft_doc"): "code.draft_doc",
    (
        "server/memory/app/extraction_policy.py",
        "handle_extraction_policy_get",
    ): "extraction_policy.get",
    ("server/identity/app/namespace.py", "handle_namespace_register"): "namespace.register",
    ("server/memory/app/held_writes.py", "handle_memory_held_status"): "memory.held_status",
}
_REPO_SCOPE = "server/code/app/repo_scope.py"
# A function that finds the row's namespace for other functions, of its file or of
# another: (file, function) and every function that calls it. Each of those is one of
# `_ASKS_THE_RULES`, which calls it before it asks, or is listed here itself.
_FINDS_IT_FOR = {
    ("server/memory/app/apply_everywhere.py", "_resolve"): {
        ("server/memory/app/apply_everywhere.py", "handle_memory_apply_everywhere")
    },
    ("server/memory/app/verify.py", "_resolve_row"): {
        ("server/memory/app/verify.py", "handle_memory_verify")
    },
    ("server/memory/app/decision_review.py", "_reviewed_row"): {
        ("server/memory/app/decision_review.py", "handle_decision_review")
    },
    ("server/erasure/app/handlers.py", "_authorize_status_read"): {
        ("server/erasure/app/handlers.py", "handle_erasure_status")
    },
    # Notes the namespace only for the callers that pass `files_row`.
    (_REPO_SCOPE, "readable_repository"): {
        (_REPO_SCOPE, "requested_repository"),
        ("server/code/app/draft_targets.py", "handle_code_draft_targets"),
    },
    (_REPO_SCOPE, "requested_repository"): {
        ("server/code/app/why.py", "handle_code_why"),
        ("server/code/app/catch_up.py", "handle_code_catch_up"),
    },
    # Notes the namespace itself, once its writer check passed.
    ("server/code/app/draft_doc.py", "_require_target"): {
        ("server/code/app/draft_doc.py", "handle_code_draft_doc")
    },
}
# The other ops marked `row_scoped`: the handler authorizes the namespaces the call names
# or lists, and notes the namespace of no row.
_NOTES_NO_ROW = {
    "erasure.list",
    "knowledge.source.worker.claim",
    "memory.instructions_plan",
    "memory.instructions_sync",
}
# The one function that checks the namespace a stored answer of a call by a row's id
# records. It finds no row and asks no rule: the history rules of that namespace judged
# the answer it serves when its call ran.
_CHECKS_A_STORED_ANSWER = {("server/transport/gates.py", "_stored_answer_admitted")}


def test_every_op_that_finds_a_rows_namespace_asks_that_namespaces_history_rules() -> None:
    """Fails when a function of `server/` finds the namespace of the row a call acts on
    (`namespace_for_id`, the past-time lookup, a check that passes `files_row`, or its
    own `note_row_namespace` call outside `server/auth`) and is
    neither one of the functions of `_ASKS_THE_RULES` nor a finder of `_FINDS_IT_FOR`,
    nor the transport's check of the namespace a stored answer records; or
    when a function that calls such a finder, in the finder's file or in another, is not
    one the finder names, or is one that neither asks after the call nor is a finder
    itself: the history rules of that namespace would not judge its call. Or when the ops
    those functions ask for are not the nineteen whose handler notes a row's namespace, or
    an op marked `row_scoped` is neither one of them nor listed in `_NOTES_NO_ROW`:
    whoever adds an op addressed by a row's id, or a handler that calls a finder, places
    it."""
    _, finders = _sites()
    assert finders - set(_ASKS_THE_RULES) - _CHECKS_A_STORED_ANSWER == set(_FINDS_IT_FOR)
    for finder, found_for in _FINDS_IT_FOR.items():
        assert _callers_of(finder) == found_for, finder
        for caller in sorted(found_for - set(_FINDS_IT_FOR)):
            assert caller in _ASKS_THE_RULES, (finder, caller)
            source = inspect.getsource(_function_of(caller))
            # The last ask: `handle_memory_verify` also asks before its lookup, by key.
            assert -1 < source.find(f"{finder[1]}(") < source.rfind("await gate_row("), caller
    judged = set(_ASKS_THE_RULES.values())
    assert judged <= set(OPERATIONS_BY_NAME)
    assert len(judged) == 19
    row_scoped = {op.name for op in ALL_OPERATIONS if op.row_scoped}
    # A copy names the namespace it writes to, and an update of a registered namespace
    # the one it updates, which the handler's check notes. A sweep names a namespace the
    # role gate checks and acts in the one that holds its pattern.
    assert judged - row_scoped == {
        "blacklist.sweep",
        "memory.copy_to",
        "memory.cross_promote",
        "namespace.register",
    }
    assert row_scoped - judged == _NOTES_NO_ROW


@pytest.mark.parametrize("finder", _FINDS_THE_NAMESPACE)
def test_a_file_whose_one_such_call_finds_a_rows_namespace_is_read_for_its_sites(
    finder: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `_sites` skips a file of `server/` whose one call that decides the
    namespace of a ledger row is a `_FINDS_THE_NAMESPACE` call: the case above would pass
    a function that finds a row's namespace and asks no history rule."""
    server = tmp_path / "server"
    server.mkdir()
    (server / "lone.py").write_text(
        f"async def handle(org, memory_id):\n    return await {finder}(org, memory_id)\n"
    )
    monkeypatch.setattr(sys.modules[__name__], "_SERVER", server)
    assert _sites() == (Counter(), {("server/lone.py", "handle")})


def test_a_function_that_notes_a_rows_namespace_itself_is_a_finder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `_sites` does not take a function that calls `note_row_namespace`
    itself for a finder: the case above would pass a handler that files its call in a
    namespace and asks no history rule of it. The check of `server/auth` that notes for
    every `files_row` is none, nor is a `_FINDS_THE_NAMESPACE` lookup: the functions that
    call them are."""
    server = tmp_path / "server"
    (server / "auth").mkdir(parents=True)
    notes = "    request_work.note_row_namespace(org, namespace)\n"
    (server / "lone.py").write_text(
        f"async def handle(org, namespace):\n{notes}\n\n"
        f"async def namespace_for_id(org, namespace):\n{notes}"
    )
    (server / "auth" / "authz.py").write_text(f"async def row_in_scope(org, namespace):\n{notes}")
    monkeypatch.setattr(sys.modules[__name__], "_SERVER", server)
    found, finders = _sites()
    assert finders == {("server/lone.py", "handle")}
    assert sorted(where for _called, *where in found) == [
        ["server/auth/authz.py", "row_in_scope"],
        ["server/lone.py", "handle"],
        ["server/lone.py", "namespace_for_id"],
    ]


def test_a_function_of_another_file_that_calls_a_finder_is_one_of_its_callers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when `_callers_of` skips a function of another file that calls a finder of
    `_FINDS_IT_FOR`, or counts a call of `readable_repository` that passes no `files_row`
    and so notes no namespace: the case above would pass a handler that takes the
    namespace a finder noted and asks no history rule."""
    server = tmp_path / "server"
    server.mkdir()
    (server / "lone.py").write_text(
        "async def handle(input):\n"
        "    return await requested_repository(input)\n\n\n"
        "async def reads(org):\n"
        "    return await readable_repository(org, repo='r', namespace='')\n\n\n"
        "async def files(org):\n"
        "    return await readable_repository(org, repo='r', namespace='', files_row=True)\n"
    )
    monkeypatch.setattr(sys.modules[__name__], "_SERVER", server)
    assert _callers_of((_REPO_SCOPE, "requested_repository")) == {("server/lone.py", "handle")}
    assert _callers_of((_REPO_SCOPE, "readable_repository")) == {("server/lone.py", "files")}


def _function_of(where: tuple[str, str]) -> Any:
    """The function `where` names: a file of `server/` and a function of its module."""
    file, function = where
    module = importlib.import_module(file.removesuffix(".py").replace("/", "."))
    return inspect.unwrap(getattr(module, function))


# The function of its handler's module in which an op finds the namespace of the row it
# acts on, where that is not the handler itself.
_FINDS_THE_ROW_IN = {
    "code.catch_up": "requested_repository",
    "code.draft_doc": "_require_target",
    "code.why": "requested_repository",
    "decision.review": "_reviewed_row",
    # The op's handler runs this one inside its commit watch (`held_writes`).
    "memory.update_by_id": "handle_memory_update_by_id",
}


def _source_that_finds_the_row(op: Operation) -> str:
    """The source of the function in which `op` finds the namespace of the row it acts
    on: its handler, or the lookup `_FINDS_THE_ROW_IN` names, which the handler awaits."""
    handler = inspect.unwrap(op.handler)
    source = inspect.getsource(handler)
    if lookup := _FINDS_THE_ROW_IN.get(op.name):
        assert f"await {lookup}(" in source, op.name
        source = inspect.getsource(getattr(inspect.getmodule(handler), lookup))
    return source


def test_every_op_by_id_that_takes_text_files_its_row_through_its_handlers_check() -> None:
    """Fails when an op addressed by a row's id that takes a text-class argument has a
    handler that neither finds the row's namespace through `namespace_for_id` (itself, or
    in the lookup `_FINDS_THE_ROW_IN` names) nor passes `files_row=True` to its check, so
    its served row would hold no text; or when such an op's input has a `namespace` field
    the gate checks, or one beside a `memory_id` it does not require, so a call by key is
    filed where the gate placed it and would lose its text: whoever adds one decides where
    its row is filed. `decision.review` has a `namespace` the gate does not check, the one
    the caller works in, and requires `memory_id`: each served call is filed where the
    decision is."""
    takes_text = [
        op
        for op in ALL_OPERATIONS
        if op.row_scoped and TEXT_KEYS & set(op.input_model.model_fields)
    ]
    assert sorted(op.name for op in takes_text) == [
        "blacklist.remove",
        "decision.review",
        "memory.redact",
        "memory.update_by_id",
    ]
    for op in takes_text:
        source = _source_that_finds_the_row(op)
        assert "namespace_for_id(" in source or "files_row=True" in source, op.name
        fields = op.input_model.model_fields
        by_id_alone = "memory_id" in fields and fields["memory_id"].is_required()
        assert "namespace" not in fields or (op.skip_namespace_authz and by_id_alone), op.name


# The ops that name a namespace the gate does not check whose handler's check files the
# row in that namespace once it has admitted the caller on it: for the two copies and
# `code.draft_doc`, the namespace they write to. `extraction_policy.get` is filed there
# for an admin of the namespace, and under no namespace for the org's admin, whom the
# handler admits on the org; `namespace.register` for an update of a registered
# namespace, and under no namespace for a first registration, which needs no role.
_FILED_BY_THE_HANDLERS_CHECK = (
    "audit.list",
    "code.catch_up",
    "code.draft_doc",
    "code.draft_targets",
    "code.why",
    "decision.review",
    "extraction_policy.get",
    "memory.copy_to",
    "memory.cross_promote",
    "memory.verify",
    "namespace.register",
)

# How the source of such an op's handler, or of its lookup, says that its check names the
# namespace of the row. `memory.cross_promote` checks both namespaces in one loop, and
# the writer check of `code.draft_doc` and the handler of `namespace.register`, once its
# admin check passed, note the namespace themselves.
_NAMES_THE_ROWS_NAMESPACE = (
    "namespace_for_id(",
    "files_row=True",
    "files_row=ns == input.to_namespace",
    "note_row_namespace(",
)

_ORG_ADMIN_ONLY = "the gate requires the org's admin, and no handler checks a role on the namespace"
_SEVERAL_CODE_NAMESPACES = "the handler resolves the code namespaces the caller reads, not one"
_NO_ROLE_NEEDED = "the call acts on a namespace the caller need hold no role on"
_GROUP_MEMBERS = "a group names several namespaces and the handler checks each member"

# Those whose row is filed under no namespace, each with the reason.
_FILED_UNDER_NO_NAMESPACE = {
    "admin.users": _ORG_ADMIN_ONLY,
    "extraction_policy.clear": _ORG_ADMIN_ONLY,
    "extraction_policy.set": _ORG_ADMIN_ONLY,
    "ops.health": _ORG_ADMIN_ONLY,
    "ops.projection_failures.list": _ORG_ADMIN_ONLY,
    "ops.projection_failures.retry": _ORG_ADMIN_ONLY,
    "code.agent_sessions": _SEVERAL_CODE_NAMESPACES,
    "code.agent_use": _SEVERAL_CODE_NAMESPACES,
    "code.repos": _SEVERAL_CODE_NAMESPACES,
    "code.session_timeline": _SEVERAL_CODE_NAMESPACES,
    "collection.create": _NO_ROLE_NEEDED,
    "grants.accept_invite": _NO_ROLE_NEEDED,
    "namespace.cancel_request": _NO_ROLE_NEEDED,
    "namespace.join": _NO_ROLE_NEEDED,
    "namespace.leave": _NO_ROLE_NEEDED,
    "namespace.mark_seen": _NO_ROLE_NEEDED,
    "namespace.restore": _NO_ROLE_NEEDED,
    "code.repo.add": "the call is the org's: it makes a namespace",
    "code.repo.remote_branches": "a read of a remote, before a repository is added",
    "code.repo_group.delete": _GROUP_MEMBERS,
    "code.repo_group.list": _GROUP_MEMBERS,
    "code.repo_group.set": _GROUP_MEMBERS,
}


def test_every_op_that_names_a_namespace_the_gate_does_not_check_decides_where_its_row_is_filed() -> (
    None
):
    """Fails when an op for which the gate resolves a namespace it does not check
    (`names_unchecked_namespace`) is in neither list above, or in both: an op that skips
    the gate's namespace check and names a namespace in one of its input fields, or a
    code op that skips it, which takes the deployment's code namespace when it names
    none. Such a call is admitted under no namespace, so its row is filed in one only
    where the handler's check notes it (through `namespace_for_id`, `files_row` on its
    check, or a note once its role check passed, in the handler or in the lookup
    `_FINDS_THE_ROW_IN` names), and holds no text and no name until then. Whoever adds
    such an op decides which, and gives the reason for a row under no namespace. Fails
    also when an op whose handler's check files the row in a namespace is not one whose
    handler asks that namespace's history rules (`_ASKS_THE_RULES`): the transports' gate
    asks none for it."""
    unchecked = {op.name: op for op in ALL_OPERATIONS if names_unchecked_namespace(op)}
    assert set(_FILED_BY_THE_HANDLERS_CHECK).isdisjoint(_FILED_UNDER_NO_NAMESPACE)
    assert set(_FILED_BY_THE_HANDLERS_CHECK) <= set(_ASKS_THE_RULES.values())
    assert sorted(unchecked) == sorted([*_FILED_BY_THE_HANDLERS_CHECK, *_FILED_UNDER_NO_NAMESPACE])
    for name in _FILED_BY_THE_HANDLERS_CHECK:
        source = _source_that_finds_the_row(unchecked[name])
        assert any(mark in source for mark in _NAMES_THE_ROWS_NAMESPACE), name
