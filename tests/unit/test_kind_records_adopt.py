"""`kind_records.adopt_kinds` over a stubbed write: a row that holds the kind is no change,
a row of another kind or other text is None, and the rest take their kind in one write
that carries every other column and tag, retried only when a head moved. It states no
status and writes no record: an experiment's status is its tag, and a hypothesis reads
what its evidence decides. `may_write` is the rule of which rows a caller may change."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core.errors import OverloadedError, ValidationError
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.app import kind_records, kind_status
from server.memory.app.kind_records import Adopted, adopt_kinds, may_write
from server.memory.domain.record_kinds import KINDS
from server.memory.store.lifecycle import CONTENDED_TRIES
from server.memory.store.pg_memory import AdmissionContendedError
from server.memory.store.rows import MemoryRow

ORG, NS, ACTOR = "acme", "team", "human:ana@example.test"


def row(mid: str, memory_type: str = "semantic", **over: Any) -> MemoryRow:
    fields: dict[str, Any] = {
        "memory_id": mid,
        "org": ORG,
        "namespace": NS,
        "agent": "claude-code",
        "user_id": "-",
        "session_id": "s-1",
        "memory_key": f"key/{mid}",
        "memory_type": memory_type,
        "value": "the text",
        "confidence": 1.0,
        "version": 1,
        "pinned": False,
        "created_at": datetime(2026, 12, 15, tzinfo=UTC).replace(tzinfo=None),
        "expires_at": None,
        "content_sha256": f"sha-{mid}",
        "actor": "human:bo@example.test",
        "tags": ["topic:cache"],
        "source_class": "conversation",
    }
    return MemoryRow(**(fields | over))


class _World:
    """The heads by id, and every write, schema and recompute call made."""

    def __init__(self) -> None:
        self.heads: dict[str, MemoryRow] = {}
        self.gate = True
        self.contended = 0  # writes that raise ADMISSION_CONTENDED before one lands
        self.writes: list[dict[str, Any]] = []
        self.written: list[dict[str, Any]] = []
        self.schemas: list[str] = []
        self.rereads: list[list[str]] = []

    def add(self, *rows: MemoryRow) -> None:
        self.heads |= {r.memory_id: r for r in rows}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()

    async def kinds_open() -> bool:
        return w.gate

    async def ensure_kind_schema(org: str, namespace: str, spec: Any) -> None:
        w.schemas.append(spec.kind)

    async def write(
        org: str,
        ids: list[str],
        update: Callable[[MemoryRow], dict[str, Any]],
        *,
        namespace: str,
        skip: Callable[[MemoryRow], bool],
        exact: bool,
        strong: bool,
        carry: tuple[str, ...],
        on_written: Callable[[list[dict[str, Any]]], None],
    ) -> int:
        w.writes.append(
            {"ids": ids, "namespace": namespace, "exact": exact, "strong": strong, "carry": carry}
        )
        rows = [
            h.model_dump() | update(h)
            for i in ids
            if (h := w.heads.get(i)) is not None and not skip(h)
        ]
        if w.contended:
            w.contended -= 1
            raise AdmissionContendedError("the memory changed while it was read")
        for r in rows:
            w.heads[r["memory_id"]] = MemoryRow(**r)
        w.written += rows
        on_written(rows)
        return len(rows)

    async def heads_by_ids(
        org: str, namespace: str, ids: list[str], *, strong: bool = False
    ) -> dict[str, MemoryRow]:
        assert strong
        w.rereads.append(list(ids))
        return {i: w.heads[i] for i in ids if i in w.heads}

    async def never(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("adopt_kinds sets no status")

    monkeypatch.setattr(kind_records, "kinds_open", kinds_open)
    monkeypatch.setattr(kind_records, "ensure_kind_schema", ensure_kind_schema)
    monkeypatch.setattr(kind_records, "write_versions_by_ids", write)
    monkeypatch.setattr(kind_records, "heads_by_ids", heads_by_ids)
    monkeypatch.setattr(kind_status, "recompute", never)
    return w


async def test_same_kind_is_no_change(world: _World) -> None:
    r = row("m-1", "hypothesis")
    world.add(r)
    got = await adopt_kinds(ORG, NS, [(r, "hypothesis", "open")], actor=ACTOR)
    assert got == {"m-1": Adopted("hypothesis", "open", changed=False)}
    assert world.writes == [] and world.schemas == []


async def test_other_kind_is_none(world: _World) -> None:
    r = row("m-1", "requirement")
    world.add(r)
    assert await adopt_kinds(ORG, NS, [(r, "hypothesis", "open")], actor=ACTOR) == {"m-1": None}
    assert world.writes == []


async def test_closed_gate_raises(world: _World) -> None:
    r = row("m-1")
    world.add(r)
    world.gate = False
    with pytest.raises(OverloadedError):
        await adopt_kinds(ORG, NS, [(r, "requirement", "")], actor=ACTOR)
    assert world.writes == []
    # A kind no row may take is a programming error, refused before any read.
    with pytest.raises(ValidationError):
        await adopt_kinds(ORG, NS, [(r, "semantic", "")], actor=ACTOR)
    with pytest.raises(ValidationError):
        await adopt_kinds(ORG, NS, [(r, "experiment", "")], actor=ACTOR)


async def test_one_write_for_every_row(world: _World) -> None:
    rows = [row("m-1"), row("m-2"), row("m-3", user_id="ana")]
    world.add(*rows)
    items = [
        (rows[0], "requirement", ""),
        (rows[1], "hypothesis", "open"),
        (rows[2], "decision", ""),
    ]
    got = await adopt_kinds(ORG, NS, items, actor=ACTOR)
    assert got == {
        "m-1": Adopted("requirement", "", changed=True),
        "m-2": Adopted("hypothesis", "open", changed=True),
        "m-3": Adopted("decision", "", changed=True),
    }
    assert world.writes == [
        {
            "ids": ["m-1", "m-2", "m-3"],
            "namespace": NS,
            "exact": True,
            "strong": True,
            "carry": ("tags", "memory_type"),
        }
    ]
    assert sorted(world.schemas) == ["decision", "hypothesis", "requirement"]
    for written, before in zip(world.written, rows, strict=True):
        assert written["actor"] == ACTOR
        assert written["source_class"] == before.source_class == "conversation"
        assert written["tags"] == ["topic:cache"]
        assert written["user_id"] == before.user_id
    assert world.rereads == []
    # A row named twice takes its first kind.
    r = row("m-4")
    world.add(r)
    got = await adopt_kinds(
        ORG, NS, [(r, "requirement", ""), (r, "hypothesis", "open")], actor=ACTOR
    )
    assert got == {"m-4": Adopted("requirement", "", changed=True)}


async def test_changed_text_is_none(world: _World) -> None:
    read = row("m-1")
    world.add(read.model_copy(update={"content_sha256": "sha-edited"}))
    assert await adopt_kinds(ORG, NS, [(read, "requirement", "")], actor=ACTOR) == {"m-1": None}
    assert world.written == [] and world.rereads == [["m-1"]]


async def test_a_row_another_acceptor_adopted_is_no_change(world: _World) -> None:
    read = row("m-1")
    world.add(read.model_copy(update={"memory_type": "requirement", "version": 2}))
    got = await adopt_kinds(ORG, NS, [(read, "requirement", "")], actor=ACTOR)
    assert got == {"m-1": Adopted("requirement", "", changed=False)}
    assert world.written == [] and world.rereads == [["m-1"]]


async def test_hypothesis_gets_no_status_no_record_no_recompute(world: _World) -> None:
    r = row("m-1", tags=["topic:cache", "kind-status:refuted"])
    world.add(r)
    await adopt_kinds(ORG, NS, [(r, "hypothesis", "open")], actor=ACTOR)
    (written,) = world.written
    # Every tag is carried, a stale status one too: the recompute that follows owns it.
    assert written["memory_type"] == "hypothesis"
    assert written["tags"] == ["topic:cache", "kind-status:refuted"]
    assert world.schemas == ["hypothesis"]


async def test_experiment_writes_its_status_and_calls_no_recompute(world: _World) -> None:
    r = row("m-1", tags=["topic:cache", "kind-status:planned", "kind-status-by:writer"])
    world.add(r)
    got = await adopt_kinds(ORG, NS, [(r, "experiment", "done")], actor=ACTOR)
    assert got == {"m-1": Adopted("experiment", "done", changed=True)}
    (written,) = world.written
    assert written["memory_type"] == "experiment"
    assert written["tags"] == ["topic:cache", "kind-status:done"]
    assert "done" in KINDS["experiment"].statuses


async def test_contended_write_tries_three_times_then_raises(world: _World) -> None:
    r = row("m-1")
    world.add(r)
    world.contended = CONTENDED_TRIES - 1
    got = await adopt_kinds(ORG, NS, [(r, "requirement", "")], actor=ACTOR)
    assert got == {"m-1": Adopted("requirement", "", changed=True)}
    assert len(world.writes) == CONTENDED_TRIES
    s = row("m-2")
    world.add(s)
    world.writes.clear()
    world.contended = CONTENDED_TRIES
    with pytest.raises(AdmissionContendedError):
        await adopt_kinds(ORG, NS, [(s, "requirement", "")], actor=ACTOR)
    assert len(world.writes) == CONTENDED_TRIES


def test_may_write() -> None:
    ana = ReadFilters(scope="own_user", user_id="ana", session_id=None)
    # A team row, by anyone.
    assert may_write("-", scope=WHOLE_NAMESPACE, declared_user="-")
    assert may_write("-", scope=ana, declared_user="bo")
    # A whole-namespace token acts as the user the call declares.
    assert may_write("ana", scope=WHOLE_NAMESPACE, declared_user="ana")
    assert not may_write("ana", scope=WHOLE_NAMESPACE, declared_user="-")
    assert not may_write("ana", scope=WHOLE_NAMESPACE, declared_user="bo")
    # A narrowed token acts as its own user whatever the call declares.
    assert may_write("ana", scope=ana, declared_user="bo")
    assert not may_write("bo", scope=ana, declared_user="bo")
