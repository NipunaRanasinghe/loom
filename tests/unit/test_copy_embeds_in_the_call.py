"""memory.copy_to and memory.cross_promote store the copy with its search document, embedded
in the call as memory.set embeds a write, so a search finds the copy as soon as the call
answers, with no embedding worker running.

Every search leg reads `loom.memory_embeddings` rows with `embedding_dim > 0`
(`search_sql._build_where`): a copy left with the embedding worker's dim-0 stub is found by
no search, even for its exact text, until the worker fills it.

These tests fail when a copy is written without its search document, when the document's
identity, version, hash or texts are not the copy's and the embedder's, when a 'high' copy
is given one, when a copy is written although its embedding failed, when a copy whose
publication is pending under the Postgres authority answers as written, and when a copy on
ClickHouse does not fold its document into the BM25 statistics as a late write."""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core import pg_lease
from server.core.hashing import sha256_value_json
from server.embedding import get_embedder
from server.memory import store as memory_repo
from server.memory.api.models_lifecycle import MemoryCopyToInput, MemoryCrossPromoteInput
from server.memory.app import copy_ops
from server.memory.domain.embed_text import embedding_texts
from server.memory.store import MemoryRow
from server.operations.base import Role

_MID = "11111111-1111-1111-1111-111111111111"
_VALUE = "Deploys freeze on Fridays after 3pm."


def _row(namespace: str, **over: Any) -> MemoryRow:
    fields: dict[str, Any] = {
        "memory_id": _MID,
        "org": "o",
        "namespace": namespace,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "deploy/freeze",
        "memory_type": "semantic",
        "value": _VALUE,
        "content_sha256": sha256_value_json(json.dumps(_VALUE)),
        "confidence": 1.0,
        "version": 1,
        "pinned": False,
        "created_at": datetime(2026, 9, 12, tzinfo=UTC),
        "expires_at": None,
    }
    return MemoryRow(**{**fields, **over})


@dataclass
class _Writes:
    """What the copy wrote: version rows alone, and version rows with their documents."""

    plain: list[dict[str, Any]] = field(default_factory=list)
    documented: list[tuple[dict[str, Any], dict[str, Any]]] = field(default_factory=list)
    queued: list[dict[str, Any]] = field(default_factory=list)
    audited: list[str] = field(default_factory=list)
    indexed: list[dict[str, Any]] = field(default_factory=list)
    source: MemoryRow = field(default_factory=lambda: _row("A"))
    # What `insert_documented_versions` answers: False while the publication is pending.
    published: bool = True

    def rows(self) -> list[dict[str, Any]]:
        return self.plain + [row for row, _ in self.documented]


@pytest.fixture
def writes(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Writes]:
    seen = _Writes()

    async def _plain(rows: list[dict[str, Any]], **_: Any) -> int:
        seen.plain.extend(rows)
        return len(rows)

    async def _documented(
        rows: list[dict[str, Any]], documents: list[dict[str, Any]], **_: Any
    ) -> bool:
        seen.documented.extend(zip(rows, documents, strict=True))
        return seen.published

    async def _queued(rows: list[dict[str, Any]], **_: Any) -> None:
        seen.queued.extend(rows)

    async def _by_key(identity: Any, key: str, **_: Any) -> MemoryRow:
        return seen.source

    async def _by_id(memory_id: str, **_: Any) -> MemoryRow:
        return seen.source

    async def _none(*_: Any, **__: Any) -> None:
        return None

    async def _plain_ns(org: str, namespace: str) -> bool:
        return False

    async def _audit(*, event_type: str, **_: Any) -> None:
        seen.audited.append(event_type)

    def _late(rows: list[dict[str, Any]], **_: Any) -> None:
        seen.indexed.extend(rows)

    monkeypatch.setattr(memory_repo, "insert_memory_versions", _plain)
    monkeypatch.setattr(memory_repo, "insert_documented_versions", _documented)
    monkeypatch.setattr("server.memory.app.embed_queue.queue_written", _queued)
    monkeypatch.setattr(memory_repo, "get_by_key", _by_key)
    monkeypatch.setattr(memory_repo, "get_by_id", _by_id)
    monkeypatch.setattr("server.memory.app.blacklist_guard.enforce_on_insert", _none)
    monkeypatch.setattr("server.memory.app.copy_ops.hear_new_rows", _none)
    monkeypatch.setattr("server.observability.audit.emit", _audit)
    monkeypatch.setattr("server.memory.app.after_write.index_late_rows", _late)
    monkeypatch.setattr("server.core.ch.get_client", lambda: object())
    monkeypatch.setattr("server.auth.authz.may_be_restricted", _plain_ns)
    set_current_auth(
        AuthInfo(
            subject="alice",
            org="o",
            namespaces=("A", "B"),
            roles=(Role.ADMIN,),
            is_service_account=False,
        )
    )
    yield seen
    set_current_auth(None)


async def _copy_to() -> None:
    await copy_ops.handle_memory_copy_to(
        MemoryCopyToInput(
            from_org="o", from_namespace="A", memory_key="deploy/freeze", to_namespace="B"
        )
    )


async def _cross_promote() -> None:
    await copy_ops.handle_memory_cross_promote(
        MemoryCrossPromoteInput(
            from_org="o", from_namespace="A", from_memory_id=_MID, to_namespace="B"
        )
    )


COPIES = [_copy_to, _cross_promote]


@pytest.mark.parametrize("copy", COPIES, ids=["copy_to", "cross_promote"])
@pytest.mark.asyncio
async def test_a_copy_is_written_with_its_search_document(writes: _Writes, copy: Any) -> None:
    await copy()
    assert writes.plain == [] and writes.queued == []
    ((row, document),) = writes.documented
    embedder = get_embedder()
    excerpt, embed_text, key_text = embedding_texts(
        row["memory_type"], writes.source.value, row["value"], row["memory_key"]
    )
    identity = ("org", "namespace", "agent", "user_id", "session_id", "memory_key")
    assert [document[c] for c in identity] == [row[c] for c in identity]
    assert document["namespace"] == "B"
    assert document["version"] == row["version"]
    assert document["content_sha256"] == row["content_sha256"] == writes.source.content_sha256
    assert document["memory_type"] == row["memory_type"]
    assert document["status"] == row["status"] == "active"
    assert document["source_class"] == row["source_class"]
    assert document["tombstoned_at"] is None
    assert document["content_excerpt"] == excerpt
    assert (document["embedding_model"], document["embedding_dim"]) == (
        embedder.model_name,
        embedder.dim,
    )
    assert list(document["embedding"]) == (await embedder.embed_many([embed_text]))[0]
    assert key_text and document["memory_key_embedding_dim"] == embedder.dim
    assert list(document["memory_key_embedding"]) == (await embedder.embed_many([key_text]))[0]


@pytest.mark.parametrize("copy", COPIES, ids=["copy_to", "cross_promote"])
@pytest.mark.asyncio
async def test_a_high_sensitivity_copy_has_no_search_document(writes: _Writes, copy: Any) -> None:
    """A 'high' row is kept out of every search leg by having no embedding row, as
    memory.set stores one."""
    writes.source = _row("A", sensitivity="high")
    await copy()
    assert writes.documented == [] and writes.queued == []
    (row,) = writes.plain
    assert (row["namespace"], row["sensitivity"]) == ("B", "high")


class _Down:
    model_name = "down"
    dim = 8

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        raise RuntimeError("the embedding provider is down")


@pytest.mark.parametrize("copy", COPIES, ids=["copy_to", "cross_promote"])
@pytest.mark.asyncio
async def test_a_copy_whose_embedding_fails_writes_nothing(
    writes: _Writes, copy: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The embedder is called before anything is written, as memory.set calls it: its
    failure refuses the copy whole."""
    monkeypatch.setattr("server.memory.app.copy_ops.get_embedder", lambda: _Down())
    with pytest.raises(RuntimeError, match="provider is down"):
        await copy()
    assert writes.rows() == [] and writes.queued == []


@pytest.mark.parametrize("copy", COPIES, ids=["copy_to", "cross_promote"])
@pytest.mark.asyncio
async def test_a_copy_whose_publication_is_pending_answers_503_after_its_audit(
    writes: _Writes, copy: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority a committed copy whose ClickHouse rows the lanes still
    owe answers PUBLICATION_PENDING, as memory.set does, once its audit row is filed; the
    lane that publishes it folds it into the BM25 statistics."""
    monkeypatch.setattr("server.core.pg.enabled", lambda: True)
    writes.published = False
    with pytest.raises(pg_lease.PublicationPending):
        await copy()
    assert len(writes.documented) == 1 and len(writes.audited) == 1
    assert writes.indexed == []


@pytest.mark.parametrize("copy", COPIES, ids=["copy_to", "cross_promote"])
@pytest.mark.asyncio
async def test_a_copy_on_clickhouse_folds_its_document_into_the_bm25_statistics(
    writes: _Writes, copy: Any
) -> None:
    """Its version is drawn before the embedding call, so a slow embed makes it a late row
    the statistics' own pass misses, as memory.set's (`after_write.index_late_rows`)."""
    await copy()
    ((_, document),) = writes.documented
    assert writes.indexed == [document]
