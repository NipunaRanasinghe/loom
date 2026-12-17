"""knowledge.list with `deleted_only` (`server.knowledge.app.deleted_documents`): the
page of deleted documents, why and by whom each was deleted, the decisions a restore
brings back, a privacy removal left out, and its cursor, over fakes of every read."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.core.errors import CursorOrderChangedError, ValidationError
from server.knowledge.api.models_knowledge import KnowledgeListInput
from server.knowledge.app import (
    copy_freshness,
    deleted_documents,
    document_reads,
    document_removals,
    document_state,
)
from server.knowledge.app.document_state import RemovalEvent
from server.knowledge.domain.removals import Removal
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.knowledge.store import deletions, documents, source_exclusions
from server.knowledge.store import sources as source_store
from server.memory.app import decision_lineage
from server.memory.app.decision_lineage import RestorableCounts
from server.observability import degradations

NOW = datetime.now(UTC).replace(microsecond=0)
AT = (NOW - timedelta(days=2)).replace(tzinfo=None)


def doc(
    uri: str, *, at: datetime = AT, tags: tuple[str, ...] = (), doc_id: str = ""
) -> dict[str, Any]:
    return {
        "namespace": "eng",
        "source_uri": uri,
        "title": uri.removesuffix(".md"),
        "description": "",
        "tags": list(tags),
        "ingested_at": at - timedelta(days=1),
        "deleted_at": at,
        "doc_id": doc_id or f"id-{uri}",
        "has_blob": False,
        "blob_size": 0,
        "blob_content_type": "",
        "original_filename": "",
        "source_link": "",
        "source_modified_at": "",
    }


class _World:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.rows: list[dict[str, Any]] = []
        self.records: dict[str, list[Removal]] = {}
        self.events: dict[str, RemovalEvent] = {}
        self.sources: list[Any] = []
        self.lists: dict[str, Any] = {}
        self.retirements: list[dict[str, Any]] = []
        self.counts: dict[str, RestorableCounts] = {}
        self.writer = True
        self.page_calls: list[dict[str, Any]] = []
        self.retirement_reads = 0

        async def readable(org: str, ns: str, more: Any) -> list[str]:
            return [ns]

        async def withheld(org: str, nss: Any) -> Any:
            return SimpleNamespace(sql=None)

        async def list_deleted(org: str, ns: str, **kw: Any) -> list[dict[str, Any]]:
            self.page_calls.append(kw)
            rows = sorted(self.rows, key=lambda r: (r["deleted_at"], r["source_uri"]), reverse=True)
            if kw["before"] is not None:
                rows = [r for r in rows if (r["deleted_at"], r["source_uri"]) < kw["before"]]
            return [dict(r) for r in rows[: kw["limit"]]]

        async def records_of(org: str, ns: str, uris: Any) -> Any:
            return {u: self.records[u] for u in uris if u in self.records}

        async def counts(org: str, ns: str, deleted: Any) -> Any:
            return {u: self.counts[u] for u in deleted if u in self.counts}

        async def events(org: str, ns: str, uris: Any, since: Any) -> Any:
            return {u: self.events[u] for u in uris if u in self.events}

        async def list_sources(org: str, ns: str, **kw: Any) -> list[Any]:
            return list(self.sources)

        async def read_lists(org: str, ns: str, names: Any) -> Any:
            return {n: self.lists[n] for n in names if n in self.lists}

        async def retirements(org: str, ns: str, names: Any, **kw: Any) -> Any:
            self.retirement_reads += 1
            return [r for r in self.retirements if r["source_name"] in names]

        async def in_scope(org: str, ns: str, role: Any, **kw: Any) -> bool:
            return self.writer

        monkeypatch.setattr(deleted_documents, "readable_namespaces", readable)
        monkeypatch.setattr(copy_freshness, "withheld", withheld)
        monkeypatch.setattr(documents, "list_deleted", list_deleted)
        monkeypatch.setattr(document_removals, "removed_records_of", records_of)
        monkeypatch.setattr(decision_lineage, "restorable_counts", counts)
        monkeypatch.setattr(document_state, "removal_events", events)
        monkeypatch.setattr(source_store, "list_sources", list_sources)
        monkeypatch.setattr(source_exclusions, "read", read_lists)
        monkeypatch.setattr(deletions, "retirements", retirements)
        monkeypatch.setattr(deleted_documents, "row_in_scope", in_scope)

    async def page(self, **over: Any) -> Any:
        out = await document_reads.handle_knowledge_list(
            KnowledgeListInput(org="acme", namespace="eng", deleted_only=True, **over)
        )
        rows = [{k: getattr(r, k) for k in type(r).model_fields} for r in out.rows]
        return SimpleNamespace(rows=rows, next_cursor=out.next_cursor)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


def _privacy(uri: str, doc_id: str) -> Removal:
    return Removal(
        removal_id="r",
        kind="privacy",
        cause="retention",
        state="removed",
        source_name="drive",
        item_type="",
        item_time=None,
        hold_ids=(),
        pass_id="",
        source_uri=uri,
        doc_id=doc_id,
    )


async def test_a_persons_delete_names_them_to_a_writer_only(world: _World) -> None:
    world.rows = [doc("q4.md")]
    world.events = {"q4.md": RemovalEvent("knowledge.delete", "human:ana", AT.replace(tzinfo=UTC))}
    world.counts = {
        "q4.md": RestorableCounts(
            retired=4, restorable=3, until=NOW + timedelta(days=12), ids=("m1",)
        )
    }
    (row,) = (await world.page()).rows
    assert (row["deleted_reason"], row["deleted_by"]) == ("person", "human:ana")
    assert (row["decisions_retired"], row["decisions_restorable"]) == (4, 3)
    assert row["decisions_restorable_ids"] == ["m1"]
    assert row["superseded"] is True and row["chunk_count"] == 0
    world.writer = False
    (row,) = (await world.page()).rows
    assert row["deleted_by"] == ""


async def test_a_moved_document_offers_no_decisions_to_restore(world: _World) -> None:
    """Fails when a moved document's retired decisions are offered to a restore, which the
    server refuses for a moved document: its decisions come back with a move back."""
    world.rows = [doc("q4.md")]
    world.events = {
        "q4.md": RemovalEvent("knowledge.move", "human:ana", AT.replace(tzinfo=UTC), "col-q3")
    }
    world.counts = {
        "q4.md": RestorableCounts(
            retired=4, restorable=3, until=NOW + timedelta(days=12), ids=("m1",)
        )
    }
    (row,) = (await world.page()).rows
    assert row["deleted_reason"] == "moved"
    assert (row["decisions_retired"], row["decisions_restorable"]) == (4, 0)
    assert (row["decisions_restorable_until"], row["decisions_restorable_ids"]) == (None, [])


async def test_a_document_removed_for_privacy_is_not_listed(world: _World) -> None:
    world.rows = [doc("gone.md", doc_id="d1"), doc("kept.md")]
    world.records = {"gone.md": [_privacy("gone.md", "d1")]}
    rows = (await world.page()).rows
    assert [r["source_uri"] for r in rows] == ["kept.md"]


async def test_a_copy_its_active_source_excludes_reads_excluded(world: _World) -> None:
    world.rows = [doc("calls.md", tags=("source:board-calls", "source-kind:design_doc"))]
    world.sources = [SimpleNamespace(name="board-calls", source_id="s1")]
    world.lists = {"board-calls": SimpleNamespace(source_id="s1", detail="")}

    def of_source(source_id: str, held_id: str, detail: str) -> list[Any]:
        return [SimpleNamespace(source_uri="calls.md")]

    import server.knowledge.app.deleted_documents as mod

    mod_of_source = mod.of_source
    try:
        mod.of_source = of_source  # type: ignore[assignment]
        (row,) = (await world.page()).rows
    finally:
        mod.of_source = mod_of_source  # type: ignore[assignment]
    assert (row["deleted_reason"], row["deleted_source"]) == ("excluded", "board-calls")


async def test_the_syncs_own_delete_names_nobody(world: _World) -> None:
    world.rows = [doc("old.md", tags=("source:drive",))]
    world.sources = [SimpleNamespace(name="drive", source_id="s1")]
    world.events = {
        "old.md": RemovalEvent("knowledge.delete", SYNC_WORKER_ACTOR, AT.replace(tzinfo=UTC))
    }
    (row,) = (await world.page()).rows
    assert (row["deleted_reason"], row["deleted_source"], row["deleted_by"]) == (
        "store_retired",
        "drive",
        "",
    )
    assert world.retirement_reads == 0  # every copy had its own event


async def test_a_copy_with_no_event_matches_its_sources_retirement(world: _World) -> None:
    world.rows = [doc("old.md", tags=("source:drive",))]
    world.sources = [SimpleNamespace(name="drive", source_id="s1")]
    world.retirements = [
        {
            "source_name": "drive",
            "reason": "expired",
            "actor": SYNC_WORKER_ACTOR,
            "ts": AT + timedelta(seconds=3),
        }
    ]
    (row,) = (await world.page()).rows
    assert (row["deleted_reason"], row["deleted_source"]) == ("copy_expired", "drive")


async def test_an_event_older_than_the_tombstone_is_an_earlier_deletion(world: _World) -> None:
    world.rows = [doc("q4.md")]
    world.events = {
        "q4.md": RemovalEvent(
            "knowledge.move", "human:ana", (AT - timedelta(hours=1)).replace(tzinfo=UTC)
        )
    }
    (row,) = (await world.page()).rows
    assert row["deleted_reason"] == ""


async def test_the_cursor_continues_after_the_last_row(world: _World) -> None:
    world.rows = [doc(f"{i}.md", at=AT - timedelta(minutes=i)) for i in range(3)]
    first = await world.page(limit=2)
    assert [r["source_uri"] for r in first.rows] == ["0.md", "1.md"] and first.next_cursor
    second = await world.page(limit=2, cursor=first.next_cursor)
    assert [r["source_uri"] for r in second.rows] == ["2.md"] and second.next_cursor is None
    with pytest.raises(ValidationError):  # a cursor of other prefixes
        await world.page(limit=2, cursor=first.next_cursor, uri_prefix=["docs/"])


async def test_an_ordinary_lists_cursor_says_the_order_changed(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(document_reads, "list_cursor_reads", lambda cursor, org, nss: True)
    with pytest.raises(CursorOrderChangedError):
        await world.page(cursor="an-ordinary-cursor")


async def test_the_page_reads_inside_the_restore_window(world: _World) -> None:
    before = datetime.now(UTC)
    await world.page(uri_prefix=["docs/"], limit=5)
    (call,) = world.page_calls
    assert call["uri_prefixes"] == ["docs/"] and call["limit"] == 6
    assert (
        before - timedelta(days=89)
        <= call["window_start"]
        <= datetime.now(UTC) - timedelta(days=89)
    )


async def test_a_copy_past_its_sources_retention_says_so(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.domain.sources import KnowledgeSource
    from server.knowledge.store import source_controls as controls_store

    sid = "11111111-2222-4333-8444-555555555555"
    world.sources = [
        KnowledgeSource(org="acme", namespace="eng", name="calls", kind="recording", source_id=sid)
    ]
    old = (NOW - timedelta(days=40)).isoformat()
    young = (NOW - timedelta(days=3)).isoformat()
    world.rows = [
        doc("old.md", tags=("source:calls",)) | {"source_modified_at": old},
        doc("young.md", tags=("source:calls",)) | {"source_modified_at": young},
    ]
    row = {
        "source_id": sid,
        "retention_days": 30,
        "retention_scope": "",
        "follow_store": 0,
        "recording_links": 0,
        "optout_reaction": "",
        "version": 1,
    }

    async def read_controls(org: str, ns: str, names: Any) -> dict[str, Any]:
        return {"calls": row}

    monkeypatch.setattr(controls_store, "read_controls", read_controls)
    rows = {r["source_uri"]: r for r in (await world.page()).rows}
    assert (rows["old.md"]["past_retention"], rows["old.md"]["retention_days"]) == (True, 30)
    assert not rows["young.md"]["past_retention"]


async def test_an_unread_retention_answers_without_the_warning_and_says_so(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.knowledge.domain.sources import KnowledgeSource
    from server.knowledge.store import source_controls as controls_store

    sid = "11111111-2222-4333-8444-555555555555"
    world.sources = [
        KnowledgeSource(org="acme", namespace="eng", name="calls", kind="recording", source_id=sid)
    ]
    old = (NOW - timedelta(days=40)).isoformat()
    world.rows = [doc("old.md", tags=("source:calls",)) | {"source_modified_at": old}]

    async def down(org: str, ns: str, names: Any) -> dict[str, Any]:
        raise RuntimeError("down")

    monkeypatch.setattr(controls_store, "read_controls", down)
    with degradations.scoped() as notes:
        [row] = (await world.page()).rows
    assert (row["past_retention"], row["retention_days"]) == (False, 0)
    assert notes == ["knowledge.list: retention_unread (RuntimeError)"]
