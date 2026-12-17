"""The audit rows a memory handler writes itself name ids, keys and hashes, never the
caller's free text or a stored fact's text: `loom.audit_log` holds no memory content
and erasure never reaches it. Text is stored in the shape `audit.input_subject` gives
the transport's row, and the actor comes from the token."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

import server.observability.budgets as budgets
import server.transport._common as common
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core.hashing import sha256_value
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory import store as memory_repo
from server.memory.api.models_lifecycle import MemoryCopyToInput, MemoryCrossPromoteInput
from server.memory.app import copy_ops, triple_projections
from server.memory.app.provenance import writer_actor
from server.memory.domain import triples_follow_rows as tfr
from server.memory.store import MemoryRow
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import post_rows

_MID = "11111111-1111-1111-1111-111111111111"
_TARGET_MID = UUID("22222222-2222-4222-8222-222222222222")
_RATIONALE = "Promoted because Dana Reyes said the vault code is 4417"
_PROMOTE = {"from_org": "o", "from_namespace": "A", "from_memory_id": _MID, "to_namespace": "B"}


def _row(namespace: str) -> MemoryRow:
    return MemoryRow(
        memory_id=_MID,
        org="o",
        namespace=namespace,
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="k",
        memory_type="semantic",
        value="the vault code is 4417",
        confidence=1.0,
        version=1,
        pinned=False,
        created_at=datetime(2026, 9, 12, tzinfo=UTC),
        expires_at=None,
    )


def _hashed(text: str) -> dict[str, Any]:
    return {"sha256": sha256_value(text), "chars": len(text)}


@pytest.fixture
def emitted(monkeypatch: pytest.MonkeyPatch) -> Any:
    rows: list[dict[str, Any]] = []
    # A generated id must not contain the private-text marker by chance.
    monkeypatch.setattr("uuid.uuid4", lambda: _TARGET_MID)

    async def _emit(event_type: str, **kw: Any) -> str:
        rows.append({"event_type": event_type, **kw})
        return ""

    async def _noop(*a: Any, **kw: Any) -> None:
        return None

    async def _published(*a: Any, **kw: Any) -> bool:
        return True

    async def _plain(org: str, namespace: str) -> bool:
        return False

    async def _by_id(memory_id: str, **kw: Any) -> MemoryRow:
        return _row("A")

    async def _by_key(identity: Any, key: str, **kw: Any) -> MemoryRow:
        return _row("A")

    monkeypatch.setattr("server.observability.audit.emit", _emit)
    monkeypatch.setattr(memory_repo, "insert_memory_versions", _noop)
    monkeypatch.setattr(memory_repo, "insert_documented_versions", _published)
    monkeypatch.setattr(memory_repo, "get_by_id", _by_id)
    monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", _noop)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr("server.auth.authz.may_be_restricted", _plain)
    set_current_auth(
        AuthInfo(
            subject="alice",
            org="o",
            namespaces=("A", "B"),
            roles=(Role.ADMIN,),
            is_service_account=False,
        )
    )
    yield rows
    set_current_auth(None)


def _no_text(subject: Any, *texts: str) -> None:
    blob = json.dumps(subject)
    for text in texts:
        assert text not in blob


@pytest.mark.asyncio
async def test_cross_promote_audits_the_rationale_as_a_hash(
    emitted: list[dict[str, Any]],
) -> None:
    await copy_ops.handle_memory_cross_promote(
        MemoryCrossPromoteInput(**_PROMOTE, rationale=_RATIONALE)
    )
    (row,) = [r for r in emitted if r["event_type"] == "memory.cross_promote"]
    _no_text(row["subject"], _RATIONALE, "4417")
    assert row["subject"]["rationale"] == _hashed(_RATIONALE)


@pytest.mark.asyncio
async def test_an_empty_rationale_is_audited_as_empty(emitted: list[dict[str, Any]]) -> None:
    await copy_ops.handle_memory_cross_promote(MemoryCrossPromoteInput(**_PROMOTE))
    (row,) = [r for r in emitted if r["event_type"] == "memory.cross_promote"]
    assert row["subject"]["rationale"] == ""


@pytest.mark.asyncio
async def test_copy_to_audits_the_rationale_as_a_hash(emitted: list[dict[str, Any]]) -> None:
    body = {"from_org": "o", "from_namespace": "A", "memory_key": "k", "to_namespace": "B"}
    await copy_ops.handle_memory_copy_to(MemoryCopyToInput(**body, rationale=_RATIONALE))
    (row,) = [r for r in emitted if r["event_type"] == "memory.copy_to"]
    _no_text(row["subject"], _RATIONALE, "4417")
    assert row["subject"]["rationale"] == _hashed(_RATIONALE)


@pytest.mark.asyncio
async def test_a_copy_a_rule_proposed_audits_the_rule_and_no_text(
    monkeypatch: pytest.MonkeyPatch, emitted: list[dict[str, Any]]
) -> None:
    async def _no_head(keys: Any, **kw: Any) -> dict[Any, Any]:
        return {}

    async def _inserted(rows: Any, read: Any, **kw: Any) -> int:
        return 0

    monkeypatch.setattr(memory_repo, "memory_rows_by_identity_keys", _no_head)
    monkeypatch.setattr(memory_repo, "insert_versions_over_heads", _inserted)
    out = await copy_ops.copy_one(
        _row("A"),
        namespace="B",
        origin="copy_rule:shared@2",
        selects=lambda src: True,
        scope=WHOLE_NAMESPACE,
        actor="human:alice",
        audit_actor="sa:scheduler",
        trigger="request",
        now=datetime(2026, 9, 13),
        ch=object(),
    )
    (row,) = [r for r in emitted if r["event_type"] == "memory.copy_to"]
    _no_text(row["subject"], "vault", "4417")
    # The row is the asker's, and its subject names the rule and the owner it ran for.
    assert row["actor"] == "sa:scheduler" and out.target_memory_id == str(_TARGET_MID)
    assert (row["subject"]["proposed"], row["subject"]["copy_rule"]) == (True, "shared@2")
    ran_for = {name: row["subject"][name] for name in ("trigger", "executed_as", "authorized_by")}
    assert ran_for == {
        "trigger": "request",
        "executed_as": "copy_rule:shared@2",
        "authorized_by": "alice",
    }


@pytest.mark.asyncio
async def test_a_cross_promote_over_the_transport_holds_the_rationale_in_neither_row(
    monkeypatch: pytest.MonkeyPatch, emitted: list[dict[str, Any]]
) -> None:
    async def _op_audit(**kw: Any) -> None:
        emitted.append({"event_type": "transport", **kw})

    monkeypatch.setattr(budgets, "effective_budget_ms", lambda op, b: b)
    monkeypatch.setattr(common, "emit_op_audit", _op_audit)
    body = MemoryCrossPromoteInput(**_PROMOTE, rationale=_RATIONALE)
    out = await copy_ops.handle_memory_cross_promote(body)
    await post_rows.post_handler_rows(
        OPERATIONS_BY_NAME["memory.cross_promote"],
        transport="http",
        request_id="r",
        org="o",
        namespace="B",
        agent="a",
        actor="human:alice",
        input_obj=body,
        elapsed_ms=1,
        response_body=out.model_dump(mode="json"),
        idem=(None, None),
        replay_headers={},
    )
    kinds = sorted(r["event_type"] for r in emitted)
    assert kinds == ["memory.cross_promote", "transport"]
    for row in emitted:
        _no_text(row["subject"], _RATIONALE, "4417")
        assert row["subject"]["rationale"] == _hashed(_RATIONALE)


class _Input:
    org, namespace = "o", "A"
    agent = "agent-the-request-named"


async def _close_one(monkeypatch: pytest.MonkeyPatch) -> int:
    async def _close(*a: Any, **kw: Any) -> None:
        return None

    async def _held(**kw: Any) -> frozenset[Any]:
        return frozenset()

    monkeypatch.setattr(triple_projections, "close_triples", _close)
    monkeypatch.setattr(triple_projections, "reopen_held", _held)
    plan = tfr.FollowPlan(closes=[("dana reyes", "lives_in", "berlin")], inserts=[])
    return await triple_projections._close_planned(
        _Input(), plan, datetime(2026, 9, 12), ch=object()
    )


@pytest.mark.asyncio
async def test_a_closed_triple_is_audited_by_hash_with_the_token_actor(
    monkeypatch: pytest.MonkeyPatch, emitted: list[dict[str, Any]]
) -> None:
    assert await _close_one(monkeypatch) == 1
    (row,) = [r for r in emitted if r["event_type"] == "triple.follows_row_supersession"]
    _no_text(row["subject"], "dana reyes", "berlin")
    assert row["subject"] == {"closed": _hashed("dana reyes lives_in berlin")}
    assert row["actor"] == writer_actor() == "human:alice"


@pytest.mark.asyncio
async def test_a_triple_closed_with_no_auth_context_is_audited_as_loom(
    monkeypatch: pytest.MonkeyPatch, emitted: list[dict[str, Any]]
) -> None:
    set_current_auth(None)
    assert await _close_one(monkeypatch) == 1
    (row,) = [r for r in emitted if r["event_type"] == "triple.follows_row_supersession"]
    assert row["actor"] == "process:loom"
