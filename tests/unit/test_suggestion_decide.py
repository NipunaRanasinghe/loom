"""`memory.suggestion_decide` reads each id's rows by id in the caller's read scope before
any other check, so an id naming a row the caller cannot read answers `not_found` whatever
its state. A reject records the refusal whatever the rows hold now; an accept takes the
reviewer's hash and both rows at the revisions the suggestion was made from, then writes
as the caller in a fixed number of writes: every kind, the structural links, the evidence
links, then the status of each hypothesis they touch. A live edge is accepted as it
stands, a planned experiment neither supports nor refutes, and a failed group leaves its
own ids pending and the others decided. Every decided version blanks the reason and the
quote."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core.ch import sequential_reads_active
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, row_in_read_scope
from server.memory.api.models_graph import MemoryLinkInput
from server.memory.api.models_suggestions import MemorySuggestionDecideInput, SuggestionDecided
from server.memory.app import capture_review, kind_records, kind_status, link_suggestions, ops
from server.memory.app.kind_records import Adopted
from server.memory.domain import link_suggestions as domain
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.domain.record_kinds import STATUS, KindHead
from server.memory.store import link_suggestions as store
from server.memory.store import operator_edges, reads
from server.memory.store.rows import MemoryRow

ORG, NS = "acme", "team"
NOW = datetime.now(UTC).replace(tzinfo=None)
ANA, BO = "human:ana@example.test", "human:bo@example.test"
WRITER, AUTHOR = "human:ana@example.test", "ana@example.test"


def head(mid: str, key: str, **over: Any) -> MemoryRow:
    """A live team row of the namespace, read by id."""
    fields: dict[str, Any] = {
        "memory_id": mid,
        "org": ORG,
        "namespace": NS,
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "s-1",
        "memory_key": key,
        "memory_type": "semantic",
        "value": f"the text of {key}",
        "confidence": 1.0,
        "version": 1,
        "pinned": False,
        "created_at": NOW,
        "expires_at": None,
        "content_sha256": f"sha-{mid}",
        "actor": ANA,
    }
    return MemoryRow(**(fields | over))


def stored(
    memory: MemoryRow, target: MemoryRow | None = None, *, relation: str = "", **over: Any
) -> dict[str, Any]:
    """A pending suggestion as the store reads it, bound to its rows' revisions: a link from
    `memory` to `target` (`relation`, depends_on by default), else the kind `suggested_kind`
    for `memory`."""
    if target is not None:
        relation = relation or "depends_on"
        fp = domain.fingerprint_link(ORG, NS, memory.memory_key, relation, target.memory_key)
    else:
        fp = domain.fingerprint_kind(ORG, NS, memory.memory_key, over.get("suggested_kind", ""))
    row: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "fingerprint": fp.encode(),  # as read, a FixedString is bytes
        "id": domain.wire_id(fp),
        "type": "link" if target is not None else "kind",
        "state": "pending",
        "memory_key": memory.memory_key,
        "memory_id": memory.memory_id,
        "memory_sha256": memory.content_sha256,
        "agent": "claude-code",
        "user_id": memory.user_id,
        "session_id": "s-1",
        "suggested_kind": "",
        "suggested_status": "",
        "relation": relation,
        "from_key": memory.memory_key,
        "to_key": target.memory_key if target else "",
        "target_key": target.memory_key if target else "",
        "target_memory_id": target.memory_id if target else "",
        "target_sha256": target.content_sha256 if target else "",
        "target_user_id": target.user_id if target else "-",
        "reason": "one rests on the other",
        "quote": "rests on the other" if target else "",
        "said_by": "user",
        "owners": [ANA],
        "capture_id": "c-1",
        "workstream": "",
        "held": 0,
        "model": "m",
        "prompt_version": domain.PROMPT_VERSION,
        "first_seen_at": NOW - timedelta(hours=1),
        "suggested_at": NOW - timedelta(hours=1),
        "expires_at": NOW + domain.EXPIRY,
        "decided_by": "",
        "decided_at": None,
        "decision_code": "",
        "decision_note": "",
        "retain_until": NOW + domain.EXPIRY + domain.PENDING_TAIL,
        "version": 1,
    }
    return row | over


def kind(memory: MemoryRow, suggested: str, status: str = "", **over: Any) -> dict[str, Any]:
    return stored(memory, suggested_kind=suggested, suggested_status=status, **over)


@dataclass
class World:
    """What a decision reads and writes: the stored suggestions, the rows by id, the live
    and stored edges, the kinds gate, and every read and write made, in order."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    heads: dict[str, MemoryRow] = field(default_factory=dict)
    live: set[tuple[str, str, str]] = field(default_factory=set)
    edges_out: list[dict[str, Any]] = field(default_factory=list)
    gate: bool = True
    held_seen: str | None = None
    calls: list[tuple[str, Any]] = field(default_factory=list)
    linked: list[list[dict[str, Any]]] = field(default_factory=list)
    versions: list[dict[str, Any]] = field(default_factory=list)
    refusals: list[dict[str, Any]] = field(default_factory=list)
    fail: set[str] = field(default_factory=set)  # the steps that raise
    sequential: dict[str, bool] = field(default_factory=dict)

    def add(self, *rows: MemoryRow) -> None:
        self.heads |= {r.memory_id: r for r in rows}

    async def by_ids(self, org: str, namespace: str, ids: Sequence[str]) -> list[dict[str, Any]]:
        self.calls.append(("by_ids", sorted(ids)))
        return [r for r in self.rows if r["id"] in ids]

    async def heads_by_ids(
        self, org: str, namespace: str, ids: Sequence[str], *, strong: bool = False
    ) -> dict[str, MemoryRow]:
        self.calls.append(("heads", sorted(ids)))
        return {i: self.heads[i] for i in ids if i in self.heads}

    async def visible_to(self, org: str, namespace: str) -> str | None:
        return self.held_seen

    async def kinds_open(self) -> bool:
        self.calls.append(("kinds_open", None))
        return self.gate

    async def live_between(
        self, org: str, namespace: str, triples: Sequence[tuple[str, str, str]]
    ) -> list[dict[str, Any]]:
        self.calls.append(("live_between", sorted(triples)))
        self.sequential["live_between"] = sequential_reads_active()
        return [
            {"from_key": f, "to_key": t, "relation": r}
            for f, t, r in triples
            if (f, t, r) in self.live
        ]

    async def edge_rows_out(
        self, org: str, namespace: str, keys: Sequence[str], *, relations: Any
    ) -> list[dict[str, Any]]:
        self.calls.append(("edge_rows_out", sorted(keys)))
        return [e for e in self.edges_out if e["from_key"] in keys and e["relation"] in relations]

    async def kind_heads(
        self, org: str, namespace: str, keys: Sequence[str], *, scope: ReadFilters
    ) -> list[KindHead]:
        self.calls.append(("kind_heads", sorted(keys)))
        self.sequential["kind_heads"] = sequential_reads_active()
        return [
            KindHead(
                namespace=NS,
                agent=h.agent,
                user_id=h.user_id,
                session_id=h.session_id,
                memory_key=h.memory_key,
                memory_id=h.memory_id,
                memory_type=h.memory_type,
                tags=tuple(h.tags),
                actor=h.actor,
                created_at=NOW.replace(tzinfo=UTC),
                version=h.version,
                sensitivity="normal",
                text="",
            )
            for h in self.heads.values()
            if h.memory_key in keys and row_in_read_scope(scope, h.user_id, h.session_id)
        ]

    async def adopt_kinds(
        self, org: str, namespace: str, items: Sequence[tuple[MemoryRow, str, str]], *, actor: str
    ) -> dict[str, Adopted | None]:
        """As `kind_records.adopt_kinds` answers, retyping the rows it writes."""
        self.calls.append(("adopt_kinds", [(r.memory_key, k, s) for r, k, s in items]))
        if "adopt_kinds" in self.fail or not self.gate:
            raise RuntimeError("adopt failed")  # as the closed kinds gate raises
        assert actor == WRITER
        out: dict[str, Adopted | None] = {}
        for row, k, status in items:
            if row.memory_id in out:
                continue
            now = self.heads[row.memory_id]
            if now.memory_type == k:
                out[row.memory_id] = Adopted(k, status, changed=False)
            elif now.memory_type in KIND_TYPES:
                out[row.memory_id] = None
            else:
                tags = [*now.tags, f"{STATUS}{status}"] if k == "experiment" else now.tags
                self.heads[row.memory_id] = now.model_copy(update={"memory_type": k, "tags": tags})
                out[row.memory_id] = Adopted(k, status, changed=True)
        return out

    async def link_edge(self, *rows: dict[str, Any]) -> None:
        self.calls.append(("link_edge", sorted({r["relation"] for r in rows})))
        if any(r["relation"] in self.fail for r in rows):
            raise RuntimeError("insert failed")
        self.linked.append(list(rows))
        self.live |= {(r["from_key"], r["to_key"], r["relation"]) for r in rows}

    async def recompute(
        self, org: str, namespace: str, keys: Sequence[str], *, actor: str
    ) -> list[Any]:
        self.calls.append(("recompute", sorted(keys)))
        assert actor == WRITER
        if "recompute" in self.fail or any(k in self.fail for k in keys):
            raise RuntimeError("recompute failed")
        return []

    async def put_suggestions(self, rows: Sequence[dict[str, Any]]) -> None:
        self.versions += rows
        # The next read sees the newest version of each suggestion.
        newest = {r["id"]: r for r in rows}
        self.rows = [newest.get(r["id"], r) for r in self.rows]

    async def put_rejections(self, rows: Sequence[dict[str, Any]]) -> None:
        self.refusals += rows

    def writes(self) -> list[tuple[str, Any]]:
        return [c for c in self.calls if c[0] in ("adopt_kinds", "link_edge", "recompute")]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    w = World()
    monkeypatch.setattr(store, "by_ids", w.by_ids)
    monkeypatch.setattr(store, "put_suggestions", w.put_suggestions)
    monkeypatch.setattr(store, "put_rejections", w.put_rejections)
    monkeypatch.setattr(reads, "heads_by_ids", w.heads_by_ids)
    monkeypatch.setattr(reads, "kind_heads", w.kind_heads)
    monkeypatch.setattr(capture_review, "visible_to", w.visible_to)
    monkeypatch.setattr(kind_records, "kinds_open", w.kinds_open)
    monkeypatch.setattr(kind_records, "adopt_kinds", w.adopt_kinds)
    monkeypatch.setattr(kind_status, "recompute", w.recompute)
    monkeypatch.setattr(operator_edges, "live_between", w.live_between)
    monkeypatch.setattr(operator_edges, "edge_rows_out", w.edge_rows_out)
    monkeypatch.setattr(ops, "link_edge", w.link_edge)
    monkeypatch.setattr(ops, "edge_author", lambda: AUTHOR)
    monkeypatch.setattr(link_suggestions, "deciding_actor", lambda: ANA)
    monkeypatch.setattr(link_suggestions, "writer_actor", lambda: WRITER)
    scoped(monkeypatch, WHOLE_NAMESPACE)
    return w


def scoped(monkeypatch: pytest.MonkeyPatch, scope: ReadFilters) -> None:
    monkeypatch.setattr(link_suggestions, "request_scope", lambda: scope)


def own_user(user_id: str) -> ReadFilters:
    return ReadFilters(scope="own_user", user_id=user_id, session_id=None)


async def decide(
    rows: Sequence[dict[str, Any]],
    decision: str = "accept",
    *,
    hashes: dict[str, str] | None = None,
    **kw: Any,
) -> list[SuggestionDecided]:
    """Decide `rows` with the hash of each as listed, unless `hashes` names others."""
    sent = {r["id"]: domain.content_sha256(r) for r in rows} if hashes is None else hashes
    return await link_suggestions.decide(
        ORG,
        NS,
        MemorySuggestionDecideInput(
            org=ORG,
            namespace=NS,
            ids=[r["id"] for r in rows],
            decision=decision,  # type: ignore[arg-type]
            approved_sha256=sent,
            **kw,
        ),
    )


def codes(results: Sequence[SuggestionDecided]) -> list[tuple[bool, str, str]]:
    return [(r.decided, r.state, r.code) for r in results]


def by_id(world: World) -> dict[str, dict[str, Any]]:
    """Each suggestion's newest stored version."""
    return {r["id"]: r for r in world.rows}


async def test_accept_writes_edge_with_acceptor_and_evidence(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    (out,) = await decide([s], note="kept")
    assert codes([out]) == [(True, "accepted", "")]
    assert out.edge is not None
    assert out.edge.model_dump() == {
        "from_key": "auth/login",
        "to_key": "auth/tokens",
        "relation": "depends_on",
    }
    ((row,),) = world.linked
    # The row memory.link writes for an edge with no live row, declared now, by the
    # acceptor, with keys alone: never the model's reason.
    want = ops.edge_row(
        MemoryLinkInput(
            org=ORG,
            namespace=NS,
            from_key="auth/login",
            to_key="auth/tokens",
            relation="depends_on",
            label="suggested",
            evidence=[f"suggestion:{s['id']}", "capture:c-1"],
        ),
        "auth/login",
        "auth/tokens",
        "depends_on",
        AUTHOR,
    )
    timed = ("created_at", "declared_at")
    assert {k: v for k, v in row.items() if k not in timed} == {
        k: v for k, v in want.items() if k not in timed
    }
    assert row["declared_at"] == row["created_at"] and row["tombstoned_at"] is None
    assert row["explanation"] == "" and row["author"] == AUTHOR
    (version,) = world.versions
    assert (version["state"], version["decided_by"], version["decision_note"]) == (
        "accepted",
        ANA,
        "kept",
    )
    assert (version["reason"], version["quote"]) == ("", "")
    assert version["decided_at"] is not None and version["first_seen_at"] == s["first_seen_at"]
    # A structural link touches no hypothesis.
    assert [c for c in world.writes() if c[0] == "recompute"] == []


async def test_reject_blanks_text_keeps_note_and_writes_a_refusal(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    assert codes(await decide([s], "reject", note="not related")) == [(True, "rejected", "")]
    (version,) = world.versions
    assert (version["state"], version["reason"], version["quote"]) == ("rejected", "", "")
    assert (version["decided_by"], version["decision_note"]) == (ANA, "not related")
    (refusal,) = world.refusals
    assert refusal["fingerprint"] == s["fingerprint"].decode()
    assert (refusal["user_id"], refusal["target_user_id"]) == ("-", "-")
    assert world.writes() == [] and world.linked == []


async def test_accept_requires_the_hash(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    assert codes(await decide([s], hashes={})) == [(False, "pending", "changed")]
    assert codes(await decide([s], hashes={s["id"]: "0" * 64})) == [(False, "pending", "changed")]
    assert world.versions == [] and world.linked == []


async def test_reject_without_hash_is_taken(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    assert codes(await decide([s], "reject", hashes={s["id"]: "0" * 64})) == [
        (False, "pending", "changed")
    ]
    assert codes(await decide([s], "reject", hashes={})) == [(True, "rejected", "")]
    assert len(world.refusals) == 1


async def test_not_pending_on_second_call(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    await decide([s], "reject")
    assert codes(await decide([s], "reject")) == [(False, "rejected", "not_pending")]
    assert codes(await decide([s], hashes={})) == [(False, "rejected", "not_pending")]
    assert len(world.refusals) == 1 and len(world.versions) == 1


async def test_second_accept_with_the_old_hash_is_not_pending(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b)
    world.rows = [s]
    listed = {s["id"]: domain.content_sha256(s)}
    await decide([s], hashes=listed)
    # The decided version blanks the text the hash covers; the answer still says why.
    assert codes(await decide([s], hashes=listed)) == [(False, "accepted", "not_pending")]
    assert len(world.linked) == 1


async def test_reject_of_a_changed_end_is_recorded(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    s = stored(a, b)
    world.add(a, b.model_copy(update={"content_sha256": "sha-edited"}))
    world.rows = [s]
    assert codes(await decide([s], "reject")) == [(True, "rejected", "")]
    assert [v["state"] for v in world.versions] == ["rejected"]
    assert len(world.refusals) == 1


async def test_expired(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    s = stored(a, b, expires_at=NOW - timedelta(minutes=1))
    world.rows = [s]
    for decision in ("accept", "reject"):
        assert codes(await decide([s], decision)) == [(False, "pending", "expired")]
    assert world.versions == world.refusals == []


async def test_unreadable_end_is_not_found(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    mine = head("m-1", "auth/login", user_id="ana")
    theirs = head("m-2", "auth/tokens", user_id="bo")
    world.add(mine, theirs)
    s = stored(mine, theirs)
    world.rows = [s]
    scoped(monkeypatch, own_user("ana"))
    for decision in ("accept", "reject"):
        assert codes(await decide([s], decision)) == [(False, "", "not_found")]
    # A deleted row reads as absent the same way.
    scoped(monkeypatch, WHOLE_NAMESPACE)
    del world.heads["m-2"]
    assert codes(await decide([s])) == [(False, "", "not_found")]
    assert world.versions == world.refusals == []


async def test_held_end_out_of_sight_is_not_found(world: World) -> None:
    held = head("m-1", "auth/login", status="proposed", actor=BO)
    b = head("m-2", "auth/tokens")
    world.add(held, b)
    s = stored(held, b, held=1)
    world.rows = [s]
    world.held_seen = ANA
    for decision in ("accept", "reject"):
        assert codes(await decide([s], decision)) == [(False, "", "not_found")]
    # Its writer sees it: an accept waits for the keep, a reject takes it.
    world.held_seen = BO
    assert codes(await decide([s])) == [(False, "pending", "row_held")]


async def test_row_held_on_accept(world: World) -> None:
    held = head("m-1", "auth/login", status="proposed", actor=ANA)
    b = head("m-2", "auth/tokens")
    world.add(held, b)
    s = stored(held, b, held=1)
    world.rows = [s]
    world.held_seen = None  # the namespace is the caller's own: every held row is seen
    assert codes(await decide([s])) == [(False, "pending", "row_held")]
    assert world.versions == [] and world.writes() == []
    assert codes(await decide([s], "reject")) == [(True, "rejected", "")]


async def test_changed_end_writes_stale(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    s, t = stored(a, b), stored(b, a)
    world.add(a.model_copy(update={"content_sha256": "sha-edited"}), b)
    world.rows = [s, t]
    assert codes(await decide([s, t])) == [
        (False, "stale", "row_changed"),
        (False, "stale", "row_changed"),
    ]
    assert {
        (v["state"], v["decision_code"], v["decided_by"], v["decision_note"])
        for v in world.versions
    } == {("stale", "row_changed", "", "")}
    assert all(v["reason"] == v["quote"] == "" for v in world.versions)
    # An end that left the served rows changed too.
    world.add(head("m-1", "auth/login", status="rejected"))
    u = stored(head("m-1", "auth/login"), head("m-3", "auth/other"))
    world.add(head("m-3", "auth/other"))
    world.rows.append(u)
    assert codes(await decide([u])) == [(False, "stale", "row_changed")]
    assert world.writes() == []


async def test_kind_on_others_scoped_row_not_permitted(world: World) -> None:
    theirs = head("m-1", "cache/warm", user_id="bo")
    world.add(theirs)
    s = kind(theirs, "hypothesis", "open")
    world.rows = [s]
    # A whole-namespace token reads Bo's row, and sets no kind on it as user ana.
    assert codes(await decide([s], user_id="ana")) == [(False, "pending", "not_permitted")]
    assert codes(await decide([s])) == [(False, "pending", "not_permitted")]
    assert world.writes() == []


async def test_link_under_a_narrowed_token_not_permitted(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An edge has no user axis: a token narrowed to ana accepts no link, even between two
    # of her own rows, while it still sets a kind on her row and rejects.
    mine = head("m-1", "auth/login", user_id="ana")
    world.add(mine, head("m-2", "auth/tokens", user_id="ana"))
    link, on_mine = stored(mine, world.heads["m-2"]), kind(mine, "requirement")
    world.rows = [link, on_mine]
    scoped(monkeypatch, own_user("ana"))
    assert codes(await decide([link, on_mine])) == [
        (False, "pending", "not_permitted"),
        (True, "accepted", ""),
    ]
    assert world.linked == [] and world.live == set()
    assert codes(await decide([link], "reject")) == [(True, "rejected", "")]


async def test_needs_kind_unless_accepted_together(world: World) -> None:
    e, h = head("m-1", "bench/run"), head("m-2", "cache/warm")
    world.add(e, h)
    link = stored(e, h, relation="refutes")
    hyp = kind(h, "hypothesis", "open")
    world.rows = [link, hyp]
    assert codes(await decide([link])) == [(False, "pending", "needs_kind")]
    assert world.linked == []
    out = await decide([link, hyp])
    assert codes(out) == [(True, "accepted", ""), (True, "accepted", "")]
    assert out[1].recorded_kind == "hypothesis"
    assert world.live == {("bench/run", "cache/warm", "refutes")}


async def test_kinds_then_structural_then_evidence(world: World) -> None:
    e, h, d = head("m-1", "bench/run"), head("m-2", "cache/warm"), head("m-3", "docs/cache")
    world.add(e, h, d)
    evidence = stored(e, h, relation="supports")
    structural = stored(d, h)
    hyp = kind(h, "hypothesis", "open")
    world.rows = [evidence, structural, hyp]
    out = await decide([evidence, structural, hyp])
    assert codes(out) == [(True, "accepted", "")] * 3
    assert world.writes() == [
        ("adopt_kinds", [("cache/warm", "hypothesis", "open")]),
        ("link_edge", ["depends_on"]),
        ("link_edge", ["supports"]),
        ("recompute", ["cache/warm"]),
    ]


async def test_accept_of_50_ids_makes_a_fixed_number_of_writes(world: World) -> None:
    hyps = [head(f"h-{n}", f"hyp/{n}") for n in range(10)]
    exps = [head(f"e-{n}", f"exp/{n}", memory_type="experiment") for n in range(10)]
    plain = [head(f"p-{n}", f"row/{n}") for n in range(20)]
    world.add(*hyps, *exps, *plain)
    rows = [
        *(kind(h, "hypothesis", "open") for h in hyps),
        *(stored(e, h, relation="supports") for e, h in zip(exps, hyps, strict=True)),
        *(stored(p, h) for p, h in zip(plain, hyps * 2, strict=True)),
        *(kind(p, "requirement") for p in plain[:10]),
    ]
    world.rows = rows
    world.calls.clear()
    out = await decide(rows)
    assert len(out) == 50 and all(r.decided for r in out)
    names = [name for name, _ in world.calls]
    assert names.count("adopt_kinds") == 1
    assert names.count("link_edge") == 2
    assert names.count("recompute") == 1
    assert names.count("kinds_open") == 1
    assert names.count("edge_rows_out") <= 1 and names.count("kind_heads") <= 1
    assert names.count("by_ids") == names.count("heads") == names.count("live_between") == 1
    assert len(world.versions) == 50


async def test_one_failed_group_leaves_the_others(world: World) -> None:
    e, h, d = (
        head("m-1", "bench/run", memory_type="experiment"),
        head("m-2", "cache/warm"),
        head("m-3", "docs/cache"),
    )
    world.add(e, h.model_copy(update={"memory_type": "hypothesis"}), d)
    evidence = stored(e, h, relation="supports")
    structural = stored(d, h)
    world.rows = [evidence, structural]
    world.fail = {"depends_on"}
    out = await decide([evidence, structural])
    assert codes(out) == [(True, "accepted", ""), (False, "pending", "write_failed")]
    assert world.live == {("bench/run", "cache/warm", "supports")}
    assert [v["id"] for v in world.versions] == [evidence["id"]]
    # A failed kind write leaves the links of the call written.
    world.fail = {"adopt_kinds"}
    x = head("m-4", "notes/x")
    world.add(x)
    k, link = kind(x, "requirement"), stored(x, d)
    world.rows += [k, link]
    assert codes(await decide([k, link])) == [
        (False, "pending", "write_failed"),
        (True, "accepted", ""),
    ]


async def test_failed_recompute_leaves_its_ids_pending(world: World) -> None:
    e = head("m-1", "bench/run", memory_type="experiment")
    h = head("m-2", "cache/warm", memory_type="hypothesis")
    world.add(e, h)
    s = stored(e, h, relation="refutes")
    world.rows = [s]
    world.fail = {"recompute"}
    assert codes(await decide([s])) == [(False, "pending", "write_failed")]
    # The edge stands; the retry finds it live, writes nothing and sets the status.
    assert world.live == {("bench/run", "cache/warm", "refutes")}
    assert world.versions == []
    world.fail = set()
    assert codes(await decide([s])) == [(True, "accepted", "")]
    assert len(world.linked) == 1
    assert world.writes()[-1] == ("recompute", ["cache/warm"])


async def test_two_kinds_for_one_row_accept_the_first(world: World) -> None:
    r = head("m-1", "cache/warm")
    world.add(r)
    first, second = kind(r, "hypothesis", "open"), kind(r, "requirement")
    world.rows = [first, second]
    out = await decide([first, second])
    assert codes(out) == [(True, "accepted", ""), (False, "stale", "row_changed")]
    assert out[0].recorded_kind == "hypothesis"


async def test_accepting_a_hypothesis_kind_keeps_an_earlier_refutation(world: World) -> None:
    h = head("m-1", "cache/warm")
    world.add(h)
    world.live = {("bench/run", "cache/warm", "refutes")}
    s = kind(h, "hypothesis", "open")
    world.rows = [s]
    assert codes(await decide([s])) == [(True, "accepted", "")]
    # The kind is written with no status; the recompute reads the refutation into it.
    assert world.writes() == [
        ("adopt_kinds", [("cache/warm", "hypothesis", "open")]),
        ("recompute", ["cache/warm"]),
    ]


async def test_id_collision_picks_by_hash(world: World) -> None:
    a, b, c = head("m-1", "auth/login"), head("m-2", "auth/tokens"), head("m-3", "auth/other")
    world.add(a, b, c)
    s, t = stored(a, b), stored(a, c)
    t["id"] = s["id"]  # two fingerprints that share their first 16 hex
    world.rows = [s, t]
    (out,) = await decide([t], hashes={t["id"]: domain.content_sha256(t)})
    assert out.edge is not None and out.edge.to_key == "auth/other"


async def test_codes_never_precede_the_scope_check(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    mine = head("m-1", "auth/login", user_id="ana")
    theirs = head("m-2", "auth/tokens", user_id="bo")
    world.add(mine, theirs)
    scoped(monkeypatch, own_user("ana"))
    for state in (
        {},
        {"state": "rejected"},
        {"expires_at": NOW - timedelta(days=1)},
    ):
        s = stored(mine, theirs, **state)
        world.rows = [s]
        for hashes in ({}, {s["id"]: "0" * 64}, None):
            assert codes(await decide([s], hashes=hashes)) == [(False, "", "not_found")]
    assert world.versions == world.refusals == []


async def test_same_key_in_two_identities_reads_the_bound_row(world: World) -> None:
    a = head("m-1", "auth/login")
    bound = head("m-2", "auth/tokens", user_id="ana")
    other = head("m-3", "auth/tokens", user_id="bo", content_sha256="sha-other")
    world.add(a, bound, other)
    s = stored(a, bound)
    world.rows = [s]
    assert codes(await decide([s])) == [(True, "accepted", "")]
    assert ("heads", ["m-1", "m-2"]) in world.calls


async def test_accept_of_an_existing_edge_does_not_relink(world: World) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    world.add(a, b)
    world.live = {("auth/login", "auth/tokens", "depends_on")}
    s = stored(a, b)
    world.rows = [s]
    (out,) = await decide([s])
    assert codes([out]) == [(True, "accepted", "")]
    assert out.edge is not None and out.edge.relation == "depends_on"
    assert world.linked == [] and ("link_edge", ["depends_on"]) not in world.calls
    # Read in sequence: a retry must see the edge its crashed call wrote.
    assert world.sequential["live_between"] is True


async def test_retry_after_refutation_keeps_the_note(world: World) -> None:
    e = head("m-1", "bench/run", memory_type="experiment")
    h = head("m-2", "cache/warm", memory_type="hypothesis")
    world.add(e, h)
    world.live = {("bench/run", "cache/warm", "refutes")}  # a crashed accept wrote it
    s = stored(e, h, relation="refutes")
    world.rows = [s]
    assert codes(await decide([s])) == [(True, "accepted", "")]
    assert world.linked == []
    assert world.writes() == [("recompute", ["cache/warm"])]


async def test_kind_permission_follows_may_write(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    team = head("m-1", "cache/team")
    anas = head("m-2", "cache/ana", user_id="ana")
    world.add(team, anas)
    on_team, on_anas = kind(team, "requirement"), kind(anas, "requirement")
    world.rows = [on_team, on_anas]
    # A whole-namespace token acting as no user sets a kind on the team row alone.
    assert codes(await decide([on_team, on_anas])) == [
        (True, "accepted", ""),
        (False, "pending", "not_permitted"),
    ]
    # Declaring ana, it sets one on her row too.
    assert codes(await decide([on_anas], user_id="ana")) == [(True, "accepted", "")]
    # A token narrowed to ana acts as ana whatever the call declares.
    world.add(head("m-3", "cache/more", user_id="ana"))
    more = kind(world.heads["m-3"], "requirement")
    world.rows.append(more)
    scoped(monkeypatch, own_user("ana"))
    assert codes(await decide([more], user_id="bo")) == [(True, "accepted", "")]


async def test_outcome_link_from_a_planned_experiment_is_refused(world: World) -> None:
    e = head("m-1", "bench/run", memory_type="experiment", tags=[f"{STATUS}planned"])
    h = head("m-2", "cache/warm", memory_type="hypothesis")
    world.add(e, h)
    supports, refutes = stored(e, h, relation="supports"), stored(e, h, relation="refutes")
    tests = stored(e, h, relation="tests")
    world.rows = [supports, refutes, tests]
    out = await decide([supports, refutes, tests])
    assert codes(out) == [
        (False, "pending", "planned_has_outcome"),
        (False, "pending", "planned_has_outcome"),
        (True, "accepted", ""),
    ]
    assert world.live == {("bench/run", "cache/warm", "tests")}


async def test_planned_kind_accepted_in_the_call_refuses_its_outcome_link(world: World) -> None:
    e, h = head("m-1", "bench/run"), head("m-2", "cache/warm", memory_type="hypothesis")
    world.add(e, h)
    planned = kind(e, "experiment", "planned")
    refutes = stored(e, h, relation="refutes")
    world.rows = [planned, refutes]
    out = await decide([planned, refutes])
    assert codes(out) == [(True, "accepted", ""), (False, "pending", "planned_has_outcome")]
    assert world.linked == []
    names = [name for name, _ in world.calls]
    assert names.index("adopt_kinds") < names.index("kind_heads")
    assert world.sequential["kind_heads"] is True


async def test_planned_check_counts_every_row_at_the_key(world: World) -> None:
    h = head("m-9", "cache/warm", memory_type="hypothesis", user_id="ana")
    planned = head(
        "m-1", "bench/run", memory_type="experiment", tags=[f"{STATUS}planned"], user_id="ana"
    )
    done = head("m-2", "bench/run", memory_type="experiment", tags=[f"{STATUS}done"], user_id="bo")
    world.add(h, planned, done)
    s = stored(planned, h, relation="supports")
    world.rows = [s]
    # A done row beside the planned one lets the link through: another user's too, since
    # only a token that reads the whole namespace accepts a link.
    assert codes(await decide([s])) == [(True, "accepted", "")]
    assert ("kind_heads", ["bench/run"]) in world.calls
    # A key with no experiment row passes.
    plain = head("m-3", "notes/run", user_id="ana")
    world.add(plain)
    s3 = stored(plain, h, relation="supports")
    world.rows.append(s3)
    assert codes(await decide([s3])) == [(True, "accepted", "")]


async def test_planned_kind_over_a_live_outcome_edge_is_refused(world: World) -> None:
    e = head("m-1", "bench/run")
    world.add(e)
    world.edges_out = [
        {
            "from_key": "bench/run",
            "to_key": "cache/warm",
            "relation": "refutes",
            "tombstoned_at": None,
        }
    ]
    s = kind(e, "experiment", "planned")
    world.rows = [s]
    assert codes(await decide([s])) == [(False, "pending", "planned_has_outcome")]
    assert "adopt_kinds" not in [name for name, _ in world.calls]
    # An edge whose newest row is a tombstone refuses nothing.
    world.edges_out[0]["tombstoned_at"] = NOW
    assert codes(await decide([s])) == [(True, "accepted", "")]


async def test_planned_checks_skip_with_the_gate_closed(world: World) -> None:
    e = head("m-1", "bench/run", memory_type="experiment", tags=[f"{STATUS}planned"])
    h = head("m-2", "cache/warm", memory_type="hypothesis")
    x = head("m-3", "bench/other")
    world.add(e, h, x)
    world.gate = False
    link, planned = stored(e, h, relation="supports"), kind(x, "experiment", "planned")
    world.rows = [link, planned]
    out = await decide([link, planned])
    names = [name for name, _ in world.calls]
    assert "edge_rows_out" not in names and "kind_heads" not in names
    # The edge is written and its status waits for the gate; the kind waits with it.
    assert codes(out) == [(True, "accepted", ""), (False, "pending", "write_failed")]
    assert "recompute" not in names


async def test_recompute_is_cut_at_edge_keys(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(operator_edges, "EDGE_KEYS", 2)
    e = head("m-0", "bench/run", memory_type="experiment")
    hyps = [head(f"h-{n}", f"hyp/{n}", memory_type="hypothesis") for n in range(5)]
    world.add(e, *hyps)
    rows = [stored(e, h, relation="supports") for h in hyps]
    world.rows = rows
    world.fail = {"hyp/2"}  # the second part holds hyp/2 and hyp/3
    out = await decide(rows)
    assert [c for c in world.calls if c[0] == "recompute"] == [
        ("recompute", ["hyp/0", "hyp/1"]),
        ("recompute", ["hyp/2", "hyp/3"]),
        ("recompute", ["hyp/4"]),
    ]
    assert codes(out) == [
        (True, "accepted", ""),
        (True, "accepted", ""),
        (False, "pending", "write_failed"),
        (False, "pending", "write_failed"),
        (True, "accepted", ""),
    ]


async def test_redaction_scrub_reads_states_sequentially(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    a, b = head("m-1", "auth/login"), head("m-2", "auth/tokens")
    s = stored(a, b)
    sequential: list[bool] = []

    async def pending_naming(org: str, namespace: str, key: str, sha: str) -> list[dict[str, Any]]:
        sequential.append(sequential_reads_active())
        return [s]

    async def purged(*_a: Any, **_k: Any) -> int:
        return 1

    monkeypatch.setattr(store, "pending_naming", pending_naming)
    monkeypatch.setattr(store, "purge_redacted_text", purged)
    assert await link_suggestions.scrub_redacted(ORG, NS, "auth/login", a.content_sha256) == 1
    # A stale read would write `dropped` over a decision another replica just wrote.
    assert sequential == [True]
    assert [(v["state"], v["decision_code"]) for v in world.versions] == [("dropped", "redacted")]
