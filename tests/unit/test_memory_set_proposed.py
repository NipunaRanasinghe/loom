"""`memory.set(proposed=true)` waits for review whatever the row's type or sensitivity.

A type that is not embedded (`episodic`, `profile`) and a value the sensitivity gate
reads as `high` take the write's plain path, which checks no peer. The row it stores is
pending review like any other proposal: `memory.proposals` lists it, and the search's
profile leg and a context pack's profile and startup recall leave it out.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from server.core.background import drain_task_sets
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_crud import MemorySetInput
from server.memory.app import write as write_mod
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.memory_store import MemoryStore, wire_memory_store

IDENTITY = {"org": "o", "namespace": "n", "agent": "a", "user_id": "u1", "session_id": "s1"}
# The gate reads a PIN as `high` with no level declared.
HIGH_VALUE = "The door PIN is 4821"


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> MemoryStore:
    store = MemoryStore()
    wire_memory_store(monkeypatch, store)
    return store


@pytest.fixture
def announced(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The webhook events the writes announce, in order."""
    events: list[str] = []

    async def announce(changes: Any, **_: Any) -> bool:
        events.extend(event for event, _row in changes)
        return False

    monkeypatch.setattr("server.memory.app.webhooks.announce", announce)
    return events


async def _set(key: str, value: str, **fields: Any) -> Any:
    return await write_mod.handle_memory_set(
        MemorySetInput(**IDENTITY, memory_key=key, value=value, classify=False, **fields)
    )


def _live_vectors(store: MemoryStore) -> list[dict[str, Any]]:
    """The vector rows a search could read: a `high` write stores a tombstoned one."""
    return [e for e in store.embeddings if e["tombstoned_at"] is None]


@pytest.mark.parametrize("memory_type", ["episodic", "profile"])
async def test_a_proposed_write_of_a_non_embedded_type_lands_proposed(
    store: MemoryStore, announced: list[str], memory_type: str
) -> None:
    """Fails when an `episodic` or `profile` proposal is stored `active`, or announced
    to webhooks as a written fact."""
    out = await _set("drinks", "likes oolong tea", memory_type=memory_type, proposed=True)
    head = store.head(memory_key="drinks", agent="a")
    assert head is not None and head["memory_type"] == memory_type
    assert (head["status"], head["requires_review"]) == ("proposed", 1)
    assert out.status == "proposed"
    assert _live_vectors(store) == [] and announced == []


@pytest.mark.parametrize(
    ("value", "declared"),
    [("an unremarkable fact", "high"), (HIGH_VALUE, "")],
    ids=["declared", "detected"],
)
async def test_a_proposed_write_of_a_high_value_lands_proposed(
    store: MemoryStore, announced: list[str], value: str, declared: str
) -> None:
    """Fails when a `high` proposal is stored `active` or without `requires_review`, or
    announced to webhooks as a written fact."""
    out = await _set("door", value, sensitivity=declared, proposed=True)
    head = store.head(memory_key="door", agent="a")
    assert head is not None and head["sensitivity"] == "high"
    assert (head["status"], head["requires_review"]) == ("proposed", 1)
    assert out.status == "proposed"
    assert _live_vectors(store) == [] and announced == []


@pytest.mark.parametrize(
    "fields", [{"memory_type": "episodic"}, {"memory_type": "profile"}, {"sensitivity": "high"}]
)
async def test_a_plain_write_that_is_not_a_proposal_lands_active(
    store: MemoryStore, announced: list[str], fields: dict[str, str]
) -> None:
    """Fails when a plain write that sent no `proposed` is stored pending, answers a
    status or is not announced."""
    out = await _set("drinks", "likes oolong tea", **fields)
    head = store.head(memory_key="drinks", agent="a")
    assert head is not None
    assert (head["status"], head["requires_review"]) == ("active", 0)
    assert out.status == "" and announced == ["memory.written"]


@pytest.mark.parametrize("memory_type", ["semantic", "episodic"])
async def test_a_proposed_write_says_who_accepts_it(
    store: MemoryStore, announced: list[str], memory_type: str
) -> None:
    """Fails when a proposal's answer leaves `next` empty: the writer must learn that an
    admin of the namespace decides the row and which reads return it until then."""
    out = await _set("drinks", "likes oolong tea", memory_type=memory_type, proposed=True)
    assert out.status == "proposed"
    assert out.next == (
        "status=proposed: an admin of namespace 'n' accepts or rejects this row "
        "(memory.proposal_decide); until then memory.search returns it only with "
        "include_proposed, and memory.get by key returns it."
    )
    plain = await _set("food", "likes oolong dumplings", memory_type=memory_type)
    assert plain.next == ""


async def test_a_write_the_review_rule_holds_says_who_accepts_it(
    store: MemoryStore, announced: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a write that the namespace's review rule stores as a proposal leaves
    `next` empty, as a write that sent `proposed` does not."""
    from server.memory.domain import review_policy
    from server.memory.store import review_gate

    async def _rule(_ch: Any, org: str, namespaces: Any) -> dict[str, str]:
        return dict.fromkeys(namespaces, review_policy.INDEPENDENT)

    monkeypatch.setattr(review_gate, "_writer", lambda: "process:bot")
    monkeypatch.setattr(review_gate, "read", _rule)
    # The rule covers a shared write: no user, no session.
    shared = {**IDENTITY, "user_id": "-", "session_id": "-"}
    out = await write_mod.handle_memory_set(
        MemorySetInput(**shared, memory_key="drinks", value="likes oolong tea", classify=False)
    )
    assert out.status == "proposed"
    assert out.next.startswith("status=proposed: an admin of namespace 'n' accepts")


async def _written_rows(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The rows `memory.set` stores for three proposals that take the plain path and,
    beside each kind a read below serves, one write that is no proposal."""
    with monkeypatch.context() as patched:
        store = MemoryStore()
        wire_memory_store(patched, store)
        await _set("drinks", "likes oolong tea", memory_type="profile", proposed=True)
        await _set("standup", "standup moves to ten", memory_type="episodic", proposed=True)
        await _set("door", HIGH_VALUE, proposed=True)
        await _set("food", "likes oolong dumplings", memory_type="profile")
        await _set("retro", "retro stays on friday", memory_type="episodic")
        # What a first write leaves running beside its answer finishes on this store.
        assert await drain_task_sets(timeout_s=5)
    return [dict(r) for r in store.versions]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_such_a_proposal_is_listed_and_not_served(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Fails when `memory.proposals` omits such a proposal, or the search's profile leg
    or a context pack's profile or startup recall serves it. The statements run on the
    stored rows, and each serving read returns the write that is no proposal, so a read
    that returned nothing at all fails too."""
    from server.memory.api.models_context import ContextPackInput
    from server.memory.api.models_proposals import MemoryProposalsInput
    from server.memory.app.context_pack import handle_context_pack
    from server.memory.app.loom_search.fanout import profile_hit_matches
    from server.memory.app.profile_search import search_profile
    from server.memory.app.proposals_ops import handle_memory_proposals
    from server.settings import settings

    ch = KeptCH(
        tmp_path,
        ddl("memory"),
        ddl("memory_versions"),
        ddl("namespaces"),
        ddl("agent_runs"),
        ddl("memory_usage_totals"),
        # The namespace holds no regression suite: no proposal lists checks.
        ddl("knowledge_suites"),
    )
    await ch.insert("loom.memory", await _written_rows(monkeypatch))
    monkeypatch.setattr("server.core.ch._ch", ch)
    # The word rule alone: no vector is stored for a profile section here.
    monkeypatch.setattr(settings, "mcp_loom_search_profile_min_similarity", 0.0)

    listed = await handle_memory_proposals(MemoryProposalsInput(org="o", namespace="n"))
    by_key = {p.memory_key: p for p in listed.proposals}
    assert sorted(by_key) == ["door", "drinks", "standup"]
    assert by_key["drinks"].value_preview == '"likes oolong tea"'
    assert (by_key["door"].sensitivity, by_key["door"].value_preview) == ("high", "")

    hits = await search_profile(
        "o", ["n"], "oolong", top_k=10, lexical=profile_hit_matches, scope=WHOLE_NAMESPACE, ch=ch
    )
    assert [h["label"] for h in hits] == ["food"]

    pack = await handle_context_pack(
        ContextPackInput(
            **IDENTITY,
            mode="startup",
            read_scope="own_session",
            only_sections=["profile", "memories"],
        )
    )
    assert "oolong dumplings" in pack.sections["profile"]
    assert "retro stays on friday" in pack.sections["memories"]
    for withheld in ("oolong tea", "standup moves to ten", "4821"):
        assert withheld not in pack.rendered
