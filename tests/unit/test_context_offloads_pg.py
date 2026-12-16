"""Context offloads under the Postgres authority, over fakes: when a repeat writes no bytes,
the order of a write (bytes, head, then the replaced object's delete), the fetch's one
re-read and its found=false for a key Postgres cannot store, the object keys, the erasure
steps' place in the sagas and the bucket walk's choice of keys. ClickHouse-only keeps its
one row and reaches no Postgres code. The stores themselves are tested in
tests/integration/test_context_offloads_pg.py."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import object_store, pg
from server.core.errors import BackendUnavailableError, ValidationError
from server.erasure.app import saga_steps
from server.erasure.domain.scopes import unfinished
from server.memory.api.models_context_offload import ContextFetchInput, ContextOffloadInput
from server.memory.app import context_offload as handlers
from server.memory.app import offload_heads
from server.memory.store import pg_context_offloads as heads
from server.memory.workers import offload_gc
from server.settings import settings

IDENT = {"org": "o", "namespace": "ns", "agent": "a"}
NOW = datetime(2030, 1, 1, tzinfo=UTC)
WRITE = uuid.UUID(int=7)


def _head(**changes: Any) -> heads.Head:
    head = heads.Head(
        org="o",
        namespace="ns",
        blob_key="k",
        agent="a",
        user_id="u1",
        session_id="-",
        run_id="-",
        summary="s",
        content_type="text/plain",
        sha256="a" * 64,
        content_bytes=5,
        created_at=NOW,
        expires_at=NOW + timedelta(days=7),
        write_id=WRITE,
        location=f"s3://b/p-offloads/o/ns/u1/{WRITE.hex}",
        bytes_expires_at=None,
    )
    return dataclasses.replace(head, **changes)


class _Stores:
    """The head store and the byte stores the app layer calls, recording each call."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, held: heads.Head | None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.held = held
        self.refreshed = True
        self.replaced: str | None = None
        monkeypatch.setattr(settings, "document_object_store", "s3")
        monkeypatch.setattr(settings, "document_s3_bucket", "b")
        monkeypatch.setattr(settings, "document_s3_prefix", "p")
        monkeypatch.setattr(heads, "read", self.read)
        monkeypatch.setattr(heads, "refresh", self.refresh)
        monkeypatch.setattr(heads, "write", self.write)
        monkeypatch.setattr(object_store, "put", self.put)
        monkeypatch.setattr(object_store, "delete_locations", self.delete_locations)

    async def read(self, *key: str) -> heads.Head | None:
        self.calls.append(("read", key))
        return self.held

    async def refresh(self, held: heads.Head, new: heads.Offload) -> bool:
        self.calls.append(("refresh", new))
        return self.refreshed

    async def write(self, head: heads.Head) -> str | None:
        self.calls.append(("write", head.location))
        return self.replaced

    async def put(self, loc: Any, data: bytes, sha: str, lease: Any) -> None:
        self.calls.append(("put", loc.key))

    async def delete_locations(self, locations: list[str]) -> None:
        self.calls.append(("delete", list(locations)))

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


async def _offload(content: str, **kw: Any) -> None:
    sha, _ = handlers.content_key(content)
    raw = content.encode()
    await offload_heads.offload(
        {**IDENT, "user_id": kw.pop("user_id", "u1"), "session_id": "-", "run_id": "-"},
        blob_key="k",
        text=content,
        raw=raw,
        sha256=sha,
        content_type=kw.pop("content_type", "text/plain"),
        summary="s",
        created_at=NOW.replace(tzinfo=None, microsecond=123),
        expires_at=kw.pop("expires_at", (NOW + timedelta(days=7)).replace(tzinfo=None)),
    )


def test_a_repeat_by_the_same_user_moves_the_expiry_and_writes_no_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sha, _ = handlers.content_key("hello")
    stores = _Stores(monkeypatch, _head(sha256=sha))
    later = (NOW + timedelta(days=30)).replace(tzinfo=None)
    # Another type is a repeat too: neither byte store keeps it, the refresh sets it.
    asyncio.run(_offload("hello", expires_at=later, content_type="text/markdown"))
    assert stores.names() == ["read", "refresh"]
    new = stores.calls[1][1]
    assert new.expires_at == later.replace(tzinfo=UTC) and new.content_type == "text/markdown"


@pytest.mark.parametrize("change", [{"user_id": "u2"}, {"content": "other"}])
def test_other_bytes_are_put_before_the_head_and_the_replaced_object_deleted_after(
    monkeypatch: pytest.MonkeyPatch, change: dict[str, str]
) -> None:
    sha, _ = handlers.content_key("hello")
    stores = _Stores(monkeypatch, _head(sha256=sha))
    stores.replaced = _head().location
    asyncio.run(_offload(change.pop("content", "hello"), **change))
    assert stores.names() == ["read", "put", "write", "delete"]
    key = stores.calls[1][1]
    user = change.get("user_id", "u1")
    assert key.startswith(f"p-offloads/o/ns/{user}/") and stores.calls[2][1] == f"s3://b/{key}"
    assert stores.calls[3][1] == [stores.replaced]


def test_a_head_that_moved_since_the_read_is_replaced(monkeypatch: pytest.MonkeyPatch) -> None:
    sha, _ = handlers.content_key("hello")
    stores = _Stores(monkeypatch, _head(sha256=sha))
    stores.refreshed = False  # another write replaced it, or it expired
    asyncio.run(_offload("hello"))
    assert stores.names() == ["read", "refresh", "put", "write"]


def test_a_row_that_expires_first_is_written_again(monkeypatch: pytest.MonkeyPatch) -> None:
    sha, _ = handlers.content_key("hello")
    row = _head(
        sha256=sha, location="ch:#offload/" + "a" * 32, bytes_expires_at=NOW + timedelta(days=1)
    )
    assert offload_heads._repeats(row, _head(sha256=sha, expires_at=NOW + timedelta(hours=1)))
    assert not offload_heads._repeats(row, _head(sha256=sha, expires_at=NOW + timedelta(days=2)))
    assert offload_heads._repeats(_head(), _head(expires_at=NOW + timedelta(days=90)))


def test_a_failed_delete_of_the_replaced_object_does_not_fail_the_offload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stores = _Stores(monkeypatch, None)
    stores.replaced = _head().location

    async def refuse(locations: list[str]) -> None:
        raise object_store.ObjectStoreError("object store delete failed (503)", operation="delete")

    monkeypatch.setattr(object_store, "delete_locations", refuse)
    asyncio.run(_offload("hello"))
    assert stores.names() == ["read", "put", "write"]


def test_text_postgres_cannot_store_is_refused_naming_its_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stores = _Stores(monkeypatch, None)
    with pytest.raises(ValidationError) as refused:
        asyncio.run(_offload("hello", user_id="u\x00"))
    assert refused.value.extra["field"] == "user_id" and stores.calls == []


def test_a_fetch_whose_bytes_went_reads_the_head_once_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = _head(), _head(location="s3://b/p-offloads/o/ns/u1/" + "b" * 32)
    reads = [first, second]
    objects = {second.location: b"new"}

    async def read(*_: str) -> heads.Head | None:
        return reads.pop(0) if reads else None

    async def get(loc: object_store.Location) -> bytes | None:
        return objects.get(loc.uri())

    monkeypatch.setattr(heads, "read", read)
    monkeypatch.setattr(object_store, "read", get)
    assert asyncio.run(offload_heads.fetch("o", "ns", "k")) == (second, "new")
    # The same location again: the bytes are gone, found=false.
    reads[:] = [first, first]
    assert asyncio.run(offload_heads.fetch("o", "ns", "k")) is None


@pytest.mark.parametrize("key", ["a\x00b", "a\ud800b"])
def test_a_key_postgres_cannot_store_is_not_found_without_a_read(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    async def read(*_: str) -> heads.Head:
        raise AssertionError("a key Postgres cannot store reached the head read")

    monkeypatch.setattr(heads, "read", read)
    assert asyncio.run(offload_heads.fetch("o", "ns", key)) is None


def test_a_bucket_that_fails_a_fetch_answers_503(monkeypatch: pytest.MonkeyPatch) -> None:
    async def read(*_: str) -> heads.Head:
        return _head()

    async def failing(loc: object_store.Location) -> bytes:
        raise object_store.ObjectStoreError("object store read failed (500)", operation="read")

    monkeypatch.setattr(heads, "read", read)
    monkeypatch.setattr(object_store, "read", failing)
    with pytest.raises(BackendUnavailableError):
        asyncio.run(offload_heads.fetch("o", "ns", "k"))


class _FakeCH:
    def __init__(self) -> None:
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []
        self.reads: list[str] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.inserted.append((table, rows))

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        self.reads.append(sql)
        return None


def test_clickhouse_only_writes_one_row_and_reaches_no_postgres_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def never(*_: Any, **__: Any) -> Any:
        raise AssertionError("ClickHouse-only reached the Postgres offload path")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(offload_heads, "offload", never)
    monkeypatch.setattr(offload_heads, "fetch", never)
    monkeypatch.setattr(pg, "fetchrow", never)
    fake = _FakeCH()
    monkeypatch.setattr(handlers, "get_client", lambda: fake)
    out = asyncio.run(handlers.handle_context_offload(ContextOffloadInput(**IDENT, content="x")))
    ((table, (row,)),) = fake.inserted
    assert table == "loom.context_blobs" and row["blob_key"] == out.blob_key
    got = asyncio.run(handlers.handle_context_fetch(ContextFetchInput(**IDENT, blob_key="k")))
    assert got.found is False and len(fake.reads) == 1
    assert "FROM loom.context_blobs FINAL" in fake.reads[0]


def test_the_postgres_path_drops_nul_from_a_default_summary_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    async def offload(identity: dict[str, Any], **kw: Any) -> None:
        seen.append(kw["summary"])

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(offload_heads, "offload", offload)
    out = asyncio.run(
        handlers.handle_context_offload(ContextOffloadInput(**IDENT, content="a\x00b"))
    )
    assert seen == ["ab"] and out.summary == "ab"
    asyncio.run(
        handlers.handle_context_offload(ContextOffloadInput(**IDENT, content="x", summary="c\x00d"))
    )
    assert seen[-1] == "c\x00d"  # the caller's: offload_heads refuses it (422)


def test_an_offload_key_names_its_scope_and_is_no_original(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "document_s3_bucket", "b")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    loc = object_store.offload_location("o/1", "ns", "u 1", WRITE.hex)
    assert loc.key == f"loom/originals-offloads/o%2F1/ns/u%201/{WRITE.hex}"
    assert object_store.offload_scope_of(loc.key) == ("o/1", "ns", "u 1", WRITE.hex)
    assert object_store.scope_of(loc.key) is None
    assert object_store.offload_prefix("o/1", "ns") == "loom/originals-offloads/o%2F1/ns/"
    original = f"{object_store.root_prefix()}o/ns/{'c' * 64}/x"
    assert object_store.offload_scope_of(original) is None
    with pytest.raises(ValidationError):
        object_store.offload_location("o", "n" * 500, "u", WRITE.hex)


def test_the_offload_step_runs_under_postgres_for_users_and_namespaces_only() -> None:
    step = "pg_context_offloads.delete"
    assert step in saga_steps.PG_ONLY_STEPS
    for steps in (saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS):
        names = [name for name, _ in steps]
        # After the message heads and before the rows' tombstone: no head outlives its row.
        assert names.index("pg_conversation_states.delete") < names.index(step)
        assert names.index(step) < names.index("context_blobs.tombstone")
    assert step not in [name for name, _ in saga_steps.SESSION_STEPS]


def test_clickhouse_only_sagas_leave_the_offload_step_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    names = [name for name, _ in saga_steps.authority_steps(saga_steps.USER_STEPS)]
    assert "pg_context_offloads.delete" not in names and "context_blobs.tombstone" in names
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    names = [name for name, _ in saga_steps.authority_steps(saga_steps.NAMESPACE_STEPS)]
    assert "pg_context_offloads.delete" in names


def test_the_bucket_walk_takes_offload_keys_a_day_old(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "document_s3_prefix", "p")
    old, young = NOW - timedelta(days=2), NOW - timedelta(hours=1)
    keys = {
        f"p-offloads/o/ns/u/{WRITE.hex}": old,
        f"p-offloads/o/ns/u/{'b' * 32}": young,
        f"p-offloads/o/ns/u/{'z' * 32}": old,  # not a write id
        "p-offloads/o/ns/stray": old,
        f"p-offloads/o%00/ns/u/{'c' * 32}": old,  # a name no write stores
    }
    page = object_store.Page(
        objects=[object_store.Listed(key, at) for key, at in keys.items()], more=False, at=NOW
    )
    assert offload_gc._writes(page) == {("o", "ns", WRITE): f"p-offloads/o/ns/u/{WRITE.hex}"}


def test_the_boot_copy_leaves_out_the_scopes_of_erasures_not_completed() -> None:
    left = unfinished(
        [
            {"org": "o", "scope_type": "user_id", "scope_value": "u1"},
            {"org": "o", "scope_type": "namespace", "scope_value": "gone"},
            {"org": "p", "scope_type": "org", "scope_value": "p"},
        ]
    )
    assert left.covers("o", "ns", "u1") and left.covers("o", "gone", "u2")
    assert left.covers("p", "any", "any") and not left.covers("o", "ns", "u2")
