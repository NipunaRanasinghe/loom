"""A held row's link and kind suggestions follow its review: `memory.proposal_decide`
drops them with a rejected row and lists them to every member once the row is kept, for
the rows the decision wrote only. Either step fails open: the decision stands, and the
answer names the step that did not run."""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.core.datetimes import naive_utc_now
from server.identity.app.reviewers import Reviewer
from server.memory.app import proposals as p
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from server.observability import degradations

ORG, NS = "acme", "team"
NOW = naive_utc_now()


def suggestion(memory_id: str, n: int, *, held: int = 1) -> dict[str, Any]:
    """A pending link suggestion whose new-row end is `memory_id`, as the store reads it."""
    fp = domain.fingerprint_link(ORG, NS, f"key/{memory_id}", "depends_on", f"other/{n}")
    return {c: "" for c in store.COLS} | {
        "org": ORG,
        "namespace": NS,
        "fingerprint": fp.encode(),
        "id": domain.wire_id(fp),
        "type": "link",
        "state": "pending",
        "memory_id": memory_id,
        "relation": "depends_on",
        "reason": "one rests on the other",
        "quote": "rests on",
        "owners": [],
        "held": held,
        "first_seen_at": NOW - timedelta(hours=1),
        "suggested_at": NOW - timedelta(hours=1),
        "expires_at": NOW + domain.EXPIRY,
        "decided_at": None,
        "retain_until": NOW + domain.EXPIRY + domain.PENDING_TAIL,
        "version": 1,
    }


class _World:
    """The held rows under review, which of them the decision's insert refuses, and the
    suggestions the hook reads and writes."""

    def __init__(self) -> None:
        self.rows = {
            key: SimpleNamespace(memory_id=f"m-{n}", memory_key=key, namespace=NS)
            for n, key in enumerate(("cap/one", "cap/two"), start=1)
        }
        self.refused: set[str] = set()  # keys the insert leaves pending
        self.suggestions: list[dict[str, Any]] = []
        self.asked: list[list[str]] = []
        self.versions: list[dict[str, Any]] = []
        self.unreadable = False
        self.sequential: list[bool] = []  # whether each state read was sequential


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    import server.memory.store as memory_repo

    w = _World()

    async def picked(org: str, ns: str, keys: list[str], *_a: Any, **_k: Any) -> dict[str, Any]:
        return {k: w.rows[k] for k in keys}

    async def none(*_a: Any, **_k: Any) -> dict[str, Any]:
        return {}

    async def nothing(*_a: Any, **_k: Any) -> None:
        return None

    def version(row: Any, decision: str, *_a: Any, **_k: Any) -> dict[str, Any]:
        status = "rejected" if decision == "reject" else "active"
        return {"memory_id": row.memory_id, "memory_key": row.memory_key, "status": status}

    async def write_unrefused(
        to_write: list[dict[str, Any]], decided: list[Any], *_a: Any, **_k: Any
    ) -> tuple[list[dict[str, Any]], list[Any]]:
        kept = [n for n, r in enumerate(to_write) if r["memory_key"] not in w.refused]
        return [to_write[n] for n in kept], [decided[n] for n in kept]

    async def pending_for_rows(org: str, ns: str, memory_ids: list[str]) -> list[dict[str, Any]]:
        if w.unreadable:
            raise ConnectionError("ClickHouse is unreachable")
        w.asked.append(sorted(memory_ids))
        w.sequential.append(sequential_reads_active())
        return [s for s in w.suggestions if s["memory_id"] in memory_ids]

    async def put_suggestions(rows: list[dict[str, Any]]) -> None:
        w.versions += rows

    monkeypatch.setattr(p, "_picked", picked)
    monkeypatch.setattr(p, "_required_checks", none)
    monkeypatch.setattr(p, "_accept_peers", none)
    monkeypatch.setattr(p, "_refusal", lambda *_a, **_k: ("", False))
    monkeypatch.setattr(p, "_keep_effects", lambda *_a, **_k: ([], []))
    monkeypatch.setattr(p, "_references", lambda *_a, **_k: [])
    monkeypatch.setattr(p, "_decided_version", version)
    monkeypatch.setattr(p, "_write_unrefused", write_unrefused)
    monkeypatch.setattr(p, "_audit_decisions", nothing)
    monkeypatch.setattr(p, "_surface_conflicts", nothing)
    monkeypatch.setattr(p, "_retire_replaced", nothing)
    monkeypatch.setattr(p.webhooks, "announce", nothing)
    monkeypatch.setattr(memory_repo, "mirror_status_to_embeddings", nothing)
    monkeypatch.setattr(store, "pending_for_rows", pending_for_rows)
    monkeypatch.setattr(store, "put_suggestions", put_suggestions)
    return w


async def decide(decision: str) -> list[p.DecideResult]:
    # A reviewer keeps; a server pass, as capture expiry runs it, rejects.
    decider = (
        p.Decider(reviewer=Reviewer(frozenset({"bo"}))) if decision == "accept" else p.INTERNAL
    )
    return await p.decide(
        ORG,
        NS,
        ["cap/one", "cap/two"],
        decision,  # type: ignore[arg-type]
        actor="human:ana@example.test",
        decider=decider,
        ch=object(),
    )


def _changed(v: dict[str, Any], s: dict[str, Any]) -> dict[str, Any]:
    """What a version changed of its suggestion, its bookkeeping columns aside."""
    kept = ("version", "retain_until", "fingerprint")
    return {c: v[c] for c in store.COLS if c not in kept and v[c] != s[c]}


async def test_reject_drops_suggestions(world: _World) -> None:
    one, two = suggestion("m-1", 1), suggestion("m-2", 2)
    world.suggestions = [one, two]
    world.refused = {"cap/two"}  # an earlier deletion refuses its value: it stays pending
    with degradations.scoped():
        await decide("reject")
        assert degradations.current() == []
    # Only the row the decision wrote, read sequentially, so a decision another replica
    # just wrote is not undone.
    assert world.asked == [["m-1"]] and world.sequential == [True]
    (dropped,) = world.versions
    assert _changed(dropped, one) == {
        "state": "dropped",
        "decision_code": "row_rejected",
        "reason": "",
        "quote": "",
    }
    assert dropped["fingerprint"] == one["fingerprint"].decode()


async def test_accept_releases_held(world: _World) -> None:
    held, listed = suggestion("m-1", 1), suggestion("m-2", 2, held=0)
    world.suggestions = [held, listed]
    with degradations.scoped():
        await decide("accept")
        assert degradations.current() == []
    assert world.asked == [["m-1", "m-2"]] and world.sequential == [True]
    # A pending version with `held` cleared, the reason and quote kept for its reviewer.
    (released,) = world.versions
    assert _changed(released, held) == {"held": 0}
    assert released["reason"] == held["reason"] and released["state"] == "pending"


async def test_drop_failure_is_partial_not_raised(world: _World) -> None:
    world.suggestions = [suggestion("m-1", 1)]
    world.unreadable = True
    with degradations.scoped():
        out = await decide("reject")
        notes = degradations.current()
    assert [r.decided for r in out] == [True, True]
    assert notes == ["memory.proposal_decide: suggestions_not_dropped (ConnectionError)"]
    assert world.versions == []
    with degradations.scoped():
        out = await decide("accept")
        notes = degradations.current()
    assert [r.decided for r in out] == [True, True]
    assert notes == ["memory.proposal_decide: suggestions_not_released (ConnectionError)"]
