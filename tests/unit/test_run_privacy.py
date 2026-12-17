"""A coding session's store-write counts (`metadata.store_writes`): the close keeps them
in their shape with the caller as owner, a begin cannot set them, and run.get and
run.list show them to their owner and the namespace's admins only."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any
from unittest.mock import patch

import pytest

from server.auth.jwt import AuthInfo
from server.memory.domain.fact_scope import person_tag
from server.settings import settings
from server.tasks.api.models_run import (
    RunBeginInput,
    RunCompleteInput,
    RunGetInput,
    RunListInput,
    RunRow,
)
from server.tasks.app import run as h
from server.tasks.app import run_privacy
from tests.unit.principals import acting_as

ORG = "o"
ANA = "ana@example.com"
BEN = "ben@example.com"
COUNTS = {"client": "claude-code", "loom": 3, "native": 1, "harness": 0}


@pytest.fixture(autouse=True)
def _auth_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)


def _person(email: str) -> AuthInfo:
    """A personal token of `email`'s, as a coding plugin holds one."""
    return AuthInfo(
        subject=f"sa:{email.split('@')[0]}-laptop",
        org=ORG,
        namespaces=("n",),
        roles=(),
        is_service_account=True,
        creator=email,
        reads_as_creator=True,
    )


def _owner(email: str) -> str:
    return person_tag(ORG, "human:" + email)


class _FakeCH:
    """Answers `query_one` from `one` in order (the run row first), `query_all` with
    `all`; keeps the rows inserted."""

    def __init__(self, one: list[dict[str, Any] | None], all_rows: list[dict[str, Any]]) -> None:
        self.one = one
        self.all_rows = all_rows
        self.inserted: list[dict[str, Any]] = []

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        return self.one.pop(0) if self.one else {"n": len(self.all_rows)}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return self.all_rows

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        if table == "loom.agent_runs":
            self.inserted.extend(rows)

    async def execute(self, sql: str, params: Any = None) -> None:
        return None


def _row(metadata: dict[str, Any], run_id: str = "cc-s1") -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": "n",
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "s1",
        "run_id": run_id,
        "goal": "fix CI",
        "user_request": "CI is red",
        "expected_outcome": "",
        "environment": "",
        "model": "",
        "consumer": "",
        "status": "completed",
        "started_at": datetime(2026, 9, 11, 12, 0, 0),
        "completed_at": datetime(2026, 9, 11, 12, 30, 0),
        "duration_ms": 0,
        "final_response": "",
        "confidence": 0.0,
        "memories_used": [],
        "memories_written": [],
        "metadata": json.dumps(metadata),
    }


def _closed(sent: dict[str, Any], stored: dict[str, Any] | None = None) -> dict[str, Any]:
    """The metadata a close sending `sent` stores over an open run whose metadata is
    `stored`."""
    ch = _FakeCH([{**_row(stored or {}), "status": "active", "completed_at": None}], [])
    with patch.object(h, "get_client", return_value=ch), acting_as(_person(ANA)):
        asyncio.run(
            h.handle_run_complete(
                RunCompleteInput(
                    org=ORG, namespace="n", run_id="cc-s1", status="completed", metadata=sent
                )
            )
        )
    return json.loads(ch.inserted[-1]["metadata"])


def test_store_writes_validated_and_stamped() -> None:
    """Fails when a client's own `owner` stands, when an out-of-shape count is kept,
    when another client's counts are kept, when a client that is not a string fails the
    close, or when a close that sends none drops the stored ones."""
    forged = {**COUNTS, "owner": _owner(BEN), "loom": 10_001, "harness": True, "extra": 1}
    assert _closed({"store_writes": forged})["store_writes"] == {
        "client": "claude-code",
        "loom": None,
        "native": 1,
        "harness": None,
        "owner": _owner(ANA),
    }
    codex = {"client": "codex", "loom": None, "native": 2, "harness": 1}
    assert _closed({"store_writes": codex})["store_writes"] == {**codex, "owner": _owner(ANA)}
    assert "store_writes" not in _closed({"store_writes": {**COUNTS, "client": "cursor"}})
    assert "store_writes" not in _closed({"store_writes": [1, 2]})
    # A client no set can hash is dropped too, not a failed close.
    for client in (["codex"], {"x": 1}):
        assert "store_writes" not in _closed({"store_writes": {**COUNTS, "client": client}})
    kept = {**COUNTS, "owner": _owner(ANA)}
    assert _closed({"note": "x"}, {"store_writes": kept})["store_writes"] == kept


def test_begin_drops_store_writes() -> None:
    """Counts are a close's: a begin that sends them stores none."""
    ch = _FakeCH([], [])
    with patch.object(h, "get_client", return_value=ch), acting_as(_person(ANA)):
        asyncio.run(
            h.handle_run_begin(
                RunBeginInput(
                    org=ORG,
                    namespace="n",
                    agent="claude-code",
                    goal="fix CI",
                    run_id="cc-s1",
                    metadata={"store_writes": COUNTS, "pr": 7},
                )
            )
        )
    assert json.loads(ch.inserted[-1]["metadata"]) == {"pr": 7}


def _admin(monkeypatch: pytest.MonkeyPatch, answer: BaseException | None) -> list[tuple[str, str]]:
    """The admin check answers by raising `answer`, or passes when None; the
    `(org, namespace)` of each check is kept."""
    asked: list[tuple[str, str]] = []

    async def check(auth: Any, role: Any, *, org: str, namespace: str) -> None:
        asked.append((org, namespace))
        if answer is not None:
            raise answer

    monkeypatch.setattr(run_privacy, "check_authorized", check)
    return asked


def _runs() -> list[RunRow]:
    """Ana's run, Ben's run, a run whose counts no build stamped, and one with none."""
    return [
        RunRow(run_id="a", metadata={"store_writes": {**COUNTS, "owner": _owner(ANA)}}),
        RunRow(run_id="b", metadata={"store_writes": {**COUNTS, "owner": _owner(BEN)}}),
        RunRow(run_id="c", metadata={"store_writes": dict(COUNTS)}),
        RunRow(run_id="d", metadata={"k": 1}),
    ]


def _shown(runs: list[RunRow], viewer: AuthInfo) -> list[str]:
    with acting_as(viewer):
        asyncio.run(run_privacy.hide_store_writes(runs, ORG, "n"))
    return [r.run_id for r in runs if "store_writes" in r.metadata]


def test_hidden_from_other_viewers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when a member who is no admin reads another person's counts, or counts
    with no owner."""
    asked = _admin(monkeypatch, PermissionError("not an admin"))
    assert _shown(_runs(), _person(ANA)) == ["a"]
    assert asked == [(ORG, "n")]
    # Through the handlers: run.list and run.get drop them before they answer.
    rows = [_row({"store_writes": {**COUNTS, "owner": _owner(BEN)}, "k": 1})]
    with patch.object(h, "get_client", return_value=_FakeCH([], rows)), acting_as(_person(ANA)):
        listed = asyncio.run(h.handle_run_list(RunListInput(org=ORG, namespace="n")))
    assert listed.runs[0].metadata == {"k": 1}
    ch = _FakeCH([rows[0], {"n": 0}, {"turns": 0, "cost": 0.0}], [])
    with patch.object(h, "get_client", return_value=ch), acting_as(_person(ANA)):
        got = asyncio.run(h.handle_run_get(RunGetInput(org=ORG, namespace="n", run_id="cc-s1")))
    assert got.run is not None and got.run.metadata == {"k": 1}


def test_owner_and_admin_see_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the owner's own counts need an admin check, or when an admin of the
    namespace does not see every run's."""
    asked = _admin(monkeypatch, PermissionError("not an admin"))
    mine = _runs()[:1]
    assert _shown(mine, _person(ANA)) == ["a"]
    assert asked == []
    _admin(monkeypatch, None)
    assert _shown(_runs(), _person(BEN)) == ["a", "b", "c"]


def test_admin_check_failure_hides(monkeypatch: pytest.MonkeyPatch) -> None:
    """A check that fails for any reason hides what only an admin may see."""
    _admin(monkeypatch, RuntimeError("grant read failed"))
    assert _shown(_runs(), _person(BEN)) == ["b"]
