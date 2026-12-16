"""An owner-only worker source's private copy: the sync turn that copies and checks each
selected resource, the mirror read gate that serves the copies to their owner alone, and
the retirement every removal path queues."""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import json
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from server.auth.jwt import AuthInfo
from server.code.app.index.pass_budget import PassBudget
from server.core.errors import ValidationError
from server.knowledge.app import (
    connected_accounts,
    mcp_worker_runtime,
    source_access,
    source_sync,
    source_sync_worker,
)
from server.knowledge.app.mcp_worker_authority import (
    CurrentConnection,
    CurrentRead,
    ReaderStanding,
    RequestedResource,
)
from server.knowledge.app.mcp_worker_protected import LiveSourceDirectory
from server.knowledge.app.mcp_worker_read import (
    WorkerAccess,
    WorkerDocument,
    WorkerReading,
    WorkerReadRefused,
    WorkerWatch,
)
from server.knowledge.domain.access_list import AccessList
from server.knowledge.domain.mcp_identity import (
    ResourceIdentity,
    resource_address,
    resource_digest,
    resource_uri,
)
from server.knowledge.domain.mcp_worker_source import (
    HINTED_AT,
    WORKER_COPIES,
    ReaderConnection,
    WorkerSourceConfig,
    encode_worker_source,
    worker_copied,
)
from server.operations.base import Role
from server.settings import settings
from server.workers import pass_context

_WORKER = UUID(int=3)
_CONNECTION = UUID(int=4)
_SOURCE = UUID(int=5)
_DIGEST = "b" * 64
_MIRROR = "acl-" + "1" * 24
_IDS = ("doc:one", "doc:two")


def _config(**fields: Any) -> WorkerSourceConfig:
    values: dict[str, Any] = {
        "version": 1,
        "worker_id": _WORKER,
        "profile_digest": _DIGEST,
        "approval_generation": 7,
        "owner_connection_id": _CONNECTION,
        "owner_connection_generation": 9,
        "selection_generation": 1,
        "mode": "snapshot",
        "reader_policy": "owner_only",
    }
    return WorkerSourceConfig(**(values | fields))


def _source(ids: tuple[str, ...] = _IDS, **fields: Any) -> Any:
    row = encode_worker_source(
        org="org",
        namespace="team",
        name="handbook",
        source_id=_SOURCE,
        owner="alice",
        config=_config(**fields),
        selection=tuple(ResourceIdentity(type="resource", id=i) for i in ids),
    )
    return dataclasses.replace(row, mirror=_MIRROR)


def _uri(resource: str) -> str:
    return resource_uri(str(_SOURCE), resource)


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


@pytest.fixture(autouse=True)
def _copies_on(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", True)
    monkeypatch.setattr(settings, "knowledge_source_acl_stale_seconds", 3600)
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 900)
    # One request at a time, so a test can name the requests a refusal stops; the tests
    # under "Requests in flight at once" set more.
    monkeypatch.setattr(settings, "knowledge_source_worker_copy_concurrency", 1)


def test_only_an_active_owner_only_stored_registration_is_copied(monkeypatch) -> None:
    assert worker_copied(_source())
    assert worker_copied(_source(mode="selected_refresh", interval_seconds=600))
    assert not worker_copied(_source(mode="live"))
    assert not worker_copied(_source(paused=True))
    assert not worker_copied(_source(reader_policy="current_team_access"))
    assert not worker_copied(dataclasses.replace(_source(), active=False))
    assert not worker_copied(dataclasses.replace(_source(), pending_delete=True))
    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", False)
    assert not worker_copied(_source())


def test_the_sync_routes_a_copied_worker_source_to_its_mirror_turn(monkeypatch) -> None:
    src = _source()
    assert source_sync._mirrored(src)
    assert source_sync._turn_of(src) is source_sync_worker.turn
    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", False)
    assert not source_sync._mirrored(src)


class _Worker:
    """A worker channel: each resource's text, or the refusal it answers."""

    def __init__(self) -> None:
        self.texts = {i: f"text of {i}" for i in _IDS}
        # Each resource's refusal and the worker's HTTP status for it (None: Loom's own).
        self.refusals: dict[str, str] = {}
        # Whether a `denied` carries the worker's upstream-denial reason (by default it does).
        self.upstream: dict[str, bool] = {}
        # The link each resource's document names at the host (by default none).
        self.links: dict[str, str] = {}
        self.calls: list[tuple[str, str]] = []
        # The registrations the worker serves, and what it answers each one's watch call:
        # the ids the server named (dropped once answered, as the source worker drops
        # them), whether it watches, whether the server said its list changed, and the
        # refusal it raises instead, which the worker answered unless `watch_unanswered`
        # (Loom's deadline passed, or the connection failed). `watches` takes what each
        # call asked.
        self.sources = {_SOURCE}
        self.changed: dict[UUID, tuple[str, ...]] = {}
        self.watching = True
        self.list_changed = False
        self.watch_refusal = ""
        self.watch_unanswered = False
        self.watches: list[dict[str, Any]] = []

    async def watch(self, account: Any, *, require_current: Any, **asked: Any) -> WorkerWatch:
        assert await require_current() == account
        assert (account.requester, account.worker_id) == ("alice", _WORKER)
        assert (account.connection_id, account.connection_generation) == (_CONNECTION, 9)
        self.watches.append(asked)
        named = self.changed.pop(asked["source_id"], ()) if self.watching else ()
        if self.watch_refusal:
            raise WorkerReadRefused(self.watch_refusal, unanswered=self.watch_unanswered)
        return WorkerWatch(
            status="ok",
            request_id=uuid4(),
            watching=self.watching,
            resumed=self.watching,
            changed=list(named),
            list_changed=self.watching and self.list_changed,
        )

    async def _answer(self, op: str, scope: Any, require_current: Any) -> str:
        assert await require_current() == scope
        assert scope.requester == "alice" and scope.source_id in self.sources
        self.calls.append((op, scope.resource_id))
        if scope.resource_id in self.refusals:
            reason = self.refusals[scope.resource_id]
            named = self.upstream.get(scope.resource_id, True)
            raise WorkerReadRefused(reason, upstream_access=named)
        return self.texts[scope.resource_id]

    async def copy(self, scope: Any, *, require_current: Any) -> WorkerReading:
        text = await self._answer("copy", scope, require_current)
        document = WorkerDocument(
            resource_id=scope.resource_id,
            title=f"title {scope.resource_id}",
            text=text,
            revision="r1",
            source_link=self.links.get(scope.resource_id),
            mime_type="text/plain",
        )
        return WorkerReading(
            status="ok",
            request_id=uuid4(),
            fetched_at=int(time.time()),
            content_sha256=_sha(text),
            document=document,
        )

    async def check_access(self, scope: Any, *, require_current: Any) -> WorkerAccess:
        text = await self._answer("check", scope, require_current)
        return WorkerAccess(
            status="ok",
            request_id=uuid4(),
            fetched_at=int(time.time()),
            content_sha256=_sha(text),
            document=None,
        )


class _World:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.src = _source()
        self.worker = _Worker()
        self.stored: set[str] = set()
        # Stored copies whose row's metadata names no host document (written without it).
        self.unnamed: set[str] = set()
        self.written: list[dict[str, Any]] = []
        self.retired: list[str] = []
        self.listings: list[datetime] = []
        self.role: Role | None = Role.WRITER
        self.approval: int | None = 7
        self.account_active = True
        self.account_generation = 9
        self.permitted = True
        self.ended: list[Any] = []
        self.source_reads = 0
        # Other registrations of the namespace, by name, beside `src`.
        self.also: dict[str, Any] = {}
        self.directory: LiveSourceDirectory | None = LiveSourceDirectory(
            source=self._directory_source,
            connection=self._connection,
            enrollment=AsyncMock(return_value=None),
            worker=lambda worker: self.worker if worker == _WORKER else None,
            worker_approval=self._approval,
            fence_delivery=AsyncMock(),
            owner_standing=connected_accounts.worker_owner_standing,
        )
        w = source_sync_worker
        monkeypatch.setattr(w, "current_directory", lambda: self.directory)
        monkeypatch.setattr(w, "current_routes", lambda: SimpleNamespace(permits=self._permits))
        monkeypatch.setattr(w.source_store, "get_source", self._get_source)
        monkeypatch.setattr(w.source_store, "copies_at", self._copies_at)
        monkeypatch.setattr(w.connected_accounts, "_standing", AsyncMock())
        monkeypatch.setattr(
            w.connected_accounts.aliases, "verified_spellings", AsyncMock(return_value=["alice"])
        )
        monkeypatch.setattr(w.connected_accounts.aliases, "invalidate", lambda *_: None)
        monkeypatch.setattr(w.connected_accounts.authz, "grant_role_for", self._grant)
        monkeypatch.setattr(w.sync, "write_document", self._write)
        monkeypatch.setattr(w.sync, "retire", self._retire)
        monkeypatch.setattr(w.documents, "publications_owed", AsyncMock(return_value=""))
        monkeypatch.setattr(w.mirror_store, "record_listing", self._listing)

    async def _get_source(self, org: str, namespace: str, name: str) -> Any:
        if (org, namespace) != ("org", "team"):
            return None
        return self.src if name == "handbook" else self.also.get(name)

    def _ids(self) -> dict[str, str]:
        """Each registration's name by its source id."""
        return {str(_SOURCE): "handbook"} | {s.source_id: n for n, s in self.also.items()}

    async def _directory_source(self, org: str, namespace: str, name: str) -> Any:
        self.source_reads += 1
        return await self._get_source(org, namespace, name)

    def _permits(self, worker, org, digest, mode, team) -> bool:
        assert (worker, org, digest, team) == (_WORKER, "org", _DIGEST, False)
        return self.permitted

    async def _copies_at(self, org, namespace, tag, uris) -> dict[str, bool]:
        assert (org, namespace) == ("org", _MIRROR)
        assert tag in {f"source-id:{source_id}" for source_id in self._ids()}
        return {uri: uri not in self.unnamed for uri in self.stored & set(uris)}

    async def _grant(self, org: str, namespace: str, subject: str) -> Role | None:
        return self.role

    async def _approval(self, org, namespace, worker, digest, mode, team) -> int | None:
        assert (worker, digest, team) == (_WORKER, _DIGEST, False)
        return self.approval

    async def _connection(self, org, namespace, owner, worker, connection) -> Any:
        binding = ReaderConnection(owner, worker, connection, self.account_generation, _DIGEST)
        return CurrentConnection(binding, self.account_active)

    async def _write(self, src, item, uri, text, **kw: Any) -> bool:
        self.written.append({"item": item, "uri": uri, "text": text, **kw})
        self.stored.add(uri)
        self.unnamed.discard(uri)
        return True

    async def _retire(self, src, uri: str) -> bool:
        self.retired.append(uri)
        self.stored.discard(uri)
        return True

    async def _listing(self, org, mirror, source_id, name, started) -> None:
        assert (org, mirror) == ("org", _MIRROR) and self._ids()[source_id] == name
        if name == "handbook":
            self.listings.append(started)

    async def turn(
        self,
        detail: dict[str, Any] | None = None,
        *,
        left: int = 40,
        requested: str = "",
        run: source_sync.Pass | None = None,
        src: Any = None,
    ) -> tuple[source_sync.TurnResult, source_sync.Pass]:
        """One turn of `src` (the world's own registration unless given), in the pass
        `run` when a test runs several turns in one pass."""
        if run is None:
            started = time.monotonic()
            run = source_sync.Pass(PassBudget(started, started + 60), left)
        result = source_sync.TurnResult(mirror=_MIRROR)
        await source_sync_worker._sync_copies(
            src or self.src, detail or {}, run, result, requested=requested
        )
        return result, run


def _detail(verified: datetime, *, copied: datetime | None = None, listed: str = "") -> dict:
    entries = {
        resource_digest(i): {
            "sha": _sha(f"text of {i}"),
            "copied_at": (copied or verified).isoformat(),
            "verified_at": verified.isoformat(),
        }
        for i in _IDS
    }
    return {WORKER_COPIES: entries, source_sync_worker._LISTED: listed}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


@pytest.mark.asyncio
async def test_a_first_turn_copies_every_resource_for_the_owner_alone(world) -> None:
    before = datetime.now(UTC)
    result, run = await world.turn()
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert [w["uri"] for w in world.written] == [_uri("doc:one"), _uri("doc:two")]
    first = world.written[0]
    assert first["permissions"] == AccessList(owner="alice")
    assert first["extra_metadata"]["content_sha256"] == _sha("text of doc:one")
    assert first["item"] == {
        "id": resource_digest("doc:one"),
        "name": "title doc:one",
        "modifiedTime": "r1",
    }
    assert (result.status, result.changed, run.left) == ("ok", 2, 38)
    # The listing vouches for the oldest confirmation, which came after the turn began.
    [listed] = world.listings
    assert listed >= before
    assert result.kind_state[source_sync_worker._LISTED] == listed.isoformat()
    copies = result.kind_state[WORKER_COPIES]
    assert set(copies) == {resource_digest(i) for i in _IDS}


@pytest.mark.asyncio
async def test_a_copy_records_the_resource_id_and_a_link_a_reader_may_be_shown(world) -> None:
    """Fails when a copy's metadata lacks the keys a search hit's `synced_from` reads, when
    a link `display_link` refuses is stored, or when the copy names an uploader: no
    worker subject uploads it."""
    world.worker.links = {
        "doc:one": "https://pages.example.com/one",
        "doc:two": "javascript:alert(1)",
    }
    result, _ = await world.turn()
    metadata = {w["uri"]: w["extra_metadata"] for w in world.written}
    assert metadata[_uri("doc:one")] == {
        "content_sha256": _sha("text of doc:one"),
        "mime_type": "text/plain",
        "source_document_id": "doc:one",
        "source_link": "https://pages.example.com/one",
    }
    assert metadata[_uri("doc:two")]["source_document_id"] == "doc:two"
    assert metadata[_uri("doc:two")]["source_link"] == ""
    assert all("source_worker_subject" not in m for m in metadata.values())
    assert result.changed == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["snapshot", "selected_refresh"])
async def test_a_copy_stored_without_its_source_keys_is_written_once_more(world, mode) -> None:
    """Fails when an unchanged copy whose row lacks the `source_*` keys never gains them
    (a snapshot's copy is never due again, and an unchanged digest writes nothing), or
    when it is read again once its row has them. The stored row decides, so a copy an
    older build rewrote without them is healed the same way."""
    if mode == "selected_refresh":
        world.src = _source(mode=mode, interval_seconds=600)
    world.stored = {_uri(i) for i in _IDS}
    world.unnamed = {_uri(i) for i in _IDS}
    recent = datetime.now(UTC) - timedelta(seconds=60)
    detail = _detail(recent, listed=recent.isoformat())
    result, run = await world.turn(detail)
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert [w["uri"] for w in world.written] == [_uri("doc:one"), _uri("doc:two")]
    assert world.written[0]["extra_metadata"]["source_document_id"] == "doc:one"
    assert (result.status, result.changed, run.left) == ("ok", 2, 38)

    world.worker.calls.clear()
    world.written.clear()
    again = {
        WORKER_COPIES: result.kind_state[WORKER_COPIES],
        source_sync_worker._LISTED: result.kind_state[source_sync_worker._LISTED],
    }
    await world.turn(again)
    assert not world.worker.calls and not world.written


@pytest.mark.asyncio
async def test_a_snapshot_copy_read_for_its_keys_takes_the_current_text(world) -> None:
    """Fails when the one further read of a snapshot copy whose row lacks the keys keeps
    the old text although the resource changed upstream, or leaves `copied_at` where it
    was: the copy now holds the current text, so its copy time moves."""
    world.stored = {_uri("doc:one")}
    world.unnamed = {_uri("doc:one")}
    world.src = _source(ids=("doc:one",))
    world.worker.texts["doc:one"] = "changed upstream"
    copied = datetime.now(UTC) - timedelta(days=30)
    recent = datetime.now(UTC) - timedelta(seconds=60)
    entry = {
        "sha": _sha("text of doc:one"),
        "copied_at": copied.isoformat(),
        "verified_at": recent.isoformat(),
    }
    before = datetime.now(UTC)
    result, _ = await world.turn({WORKER_COPIES: {resource_digest("doc:one"): entry}})
    assert world.worker.calls == [("copy", "doc:one")]
    [written] = world.written
    assert written["text"] == "changed upstream"
    assert written["extra_metadata"]["content_sha256"] == _sha("changed upstream")
    kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert kept["sha"] == _sha("changed upstream")
    assert datetime.fromisoformat(kept["copied_at"]) >= before


@pytest.mark.parametrize("refused_after_copy", [True, False])
def test_a_refusal_holds_back_a_copy_without_its_keys_only_until_a_later_write(
    refused_after_copy,
) -> None:
    """Fails when a `refused_at` older than `copied_at` (an older build read the copy
    since, which moves `copied_at` and keeps the entry) still holds the copy back for a full
    interval, or when a refusal newer than the copy no longer does."""
    now = datetime.now(UTC)
    copied, refused = now - timedelta(seconds=120), now - timedelta(seconds=60)
    if not refused_after_copy:
        copied, refused = refused, copied
    entry = {
        "sha": _sha("text of doc:one"),
        "copied_at": copied.isoformat(),
        "verified_at": copied.isoformat(),
        source_sync_worker._REFUSED_AT: refused.isoformat(),
    }
    copy = source_sync_worker._Copy(
        ResourceIdentity(type="resource", id="doc:one"), _uri("doc:one"), True, entry
    )
    for interval in (None, 600):
        assert copy.copy_due(interval, now) is not refused_after_copy


def test_a_timed_out_read_for_the_keys_waits_whatever_an_older_build_did_meanwhile() -> None:
    """Fails when a `retry_at` in the future stops holding back a copy without the keys
    because an older build moved `copied_at` past the time it was set, or when it holds
    the copy back after it has passed."""
    now = datetime.now(UTC)
    for retry, due in ((now + timedelta(seconds=300), False), (now - timedelta(seconds=1), True)):
        entry = {
            "sha": _sha("text of doc:one"),
            "copied_at": (now - timedelta(seconds=10)).isoformat(),
            "verified_at": (now - timedelta(seconds=10)).isoformat(),
            "retry_at": retry.isoformat(),
        }
        copy = source_sync_worker._Copy(
            ResourceIdentity(type="resource", id="doc:one"), _uri("doc:one"), True, entry, False
        )
        for interval in (None, 600):
            assert copy.copy_due(interval, now) is due


@pytest.mark.asyncio
async def test_a_refused_rewrite_for_the_keys_alone_is_not_read_again(world, monkeypatch) -> None:
    """Fails when a stored copy whose rewrite the store refuses is read again on every
    turn only to gain its metadata, or when the refusal moves `copied_at`: the older copy
    stays as it was, and its text is no newer than before."""
    world.stored, world.unnamed = {_uri("doc:one")}, {_uri("doc:one")}
    world.src = _source(ids=("doc:one",))
    recent = datetime.now(UTC) - timedelta(seconds=60)
    copied = datetime.now(UTC) - timedelta(days=30)
    entry = {
        "sha": _sha("text of doc:one"),
        "copied_at": copied.isoformat(),
        "verified_at": recent.isoformat(),
    }

    async def refuse(*_a: Any, **_k: Any) -> bool:
        raise ValidationError("too large", code="TOO_LARGE")

    monkeypatch.setattr(source_sync_worker.sync, "write_document", refuse)
    detail = {WORKER_COPIES: {resource_digest("doc:one"): entry}}
    result, _ = await world.turn(detail)
    assert world.worker.calls == [("copy", "doc:one")]
    kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert kept["copied_at"] == copied.isoformat()
    assert source_sync_worker._REFUSED_AT in kept

    world.worker.calls.clear()
    await world.turn({WORKER_COPIES: result.kind_state[WORKER_COPIES]})
    assert world.worker.calls == []


@pytest.mark.asyncio
async def test_a_refused_copy_whose_text_returns_to_the_stored_one_drops_its_refusal(
    world,
) -> None:
    """Fails when a copy whose rewrite was refused keeps its `refused_at` after the worker
    returns the stored text again: the copy time moves then, and a refusal is cleared
    whenever it does."""
    world.src = _source(ids=("doc:one",), mode="selected_refresh", interval_seconds=600)
    world.stored = {_uri("doc:one")}
    long_ago = datetime.now(UTC) - timedelta(seconds=3000)
    entry = {
        "sha": _sha("text of doc:one"),
        "copied_at": (long_ago - timedelta(seconds=60)).isoformat(),
        "verified_at": long_ago.isoformat(),
        source_sync_worker._REFUSED_AT: long_ago.isoformat(),
    }
    result, _ = await world.turn({WORKER_COPIES: {resource_digest("doc:one"): entry}})
    assert world.worker.calls == [("copy", "doc:one")] and not world.written
    kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert kept["copied_at"] > long_ago.isoformat()
    assert source_sync_worker._REFUSED_AT not in kept


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["timeout", "unsupported"])
async def test_a_copy_whose_read_for_its_keys_goes_unanswered_returns_to_access_checks(
    world, reason
) -> None:
    """Fails when a stored snapshot copy without the keys, whose full read the worker
    answers with a timeout or unsupported, is read in full again on the next turn instead
    of having its access checked, when it is retired for it, or when a timeout keeps it
    from being read for the keys again once half the stale window has passed."""
    world.stored, world.unnamed = {_uri("doc:one")}, {_uri("doc:one")}
    world.src = _source(ids=("doc:one",))
    old = datetime.now(UTC) - timedelta(seconds=2000)
    entry = {
        "sha": _sha("text of doc:one"),
        "copied_at": old.isoformat(),
        "verified_at": old.isoformat(),
    }
    world.worker.refusals["doc:one"] = reason
    result, _ = await world.turn({WORKER_COPIES: {resource_digest("doc:one"): entry}})
    assert world.worker.calls == [("copy", "doc:one")] and not world.retired
    kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    held = source_sync_worker._REFUSED_AT if reason == "unsupported" else "retry_at"
    assert held in kept

    del world.worker.refusals["doc:one"]
    world.worker.calls.clear()
    result, _ = await world.turn({WORKER_COPIES: result.kind_state[WORKER_COPIES]})
    assert world.worker.calls == [("check", "doc:one")] and not world.retired

    # Once the wait has passed, a timed-out read for the keys is tried again; a resource
    # that answered unsupported is not read again for them alone.
    entries = result.kind_state[WORKER_COPIES]
    if reason == "timeout":
        entries[resource_digest("doc:one")]["retry_at"] = old.isoformat()
    world.worker.calls.clear()
    result, _ = await world.turn({WORKER_COPIES: entries})
    expected = [("copy", "doc:one")] if reason == "timeout" else []
    assert world.worker.calls == expected
    if reason == "timeout":
        kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
        assert "retry_at" not in kept and source_sync_worker._REFUSED_AT not in kept


@pytest.mark.asyncio
async def test_an_access_check_does_not_move_the_copy_time(world) -> None:
    """Fails when a check, which reads no text, moves `copied_at`: a search hit serves it
    as how old the copy's text is at most."""
    world.stored = {_uri(i) for i in _IDS}
    copied = datetime.now(UTC) - timedelta(days=90)
    checked = datetime.now(UTC) - timedelta(seconds=2000)
    result, _ = await world.turn(_detail(checked, copied=copied))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    entries = result.kind_state[WORKER_COPIES]
    assert {e["copied_at"] for e in entries.values()} == {copied.isoformat()}
    assert all(e["verified_at"] > checked.isoformat() for e in entries.values())


def test_a_copy_address_is_recognised_only_in_the_form_resource_uri_writes() -> None:
    """Fails when an address `resource_uri` writes is not recognised with its source and
    resource, or when another address passes: a native mirror copy, an assigned
    source's copy, a truncated digest, or a source id that is not a canonical UUID."""
    uri = _uri("doc:one")
    digest = resource_digest("doc:one")
    assert resource_address(uri) == (str(_SOURCE), digest)
    for other in (
        f"https://drive.example.com/file#{_SOURCE}",
        f"source-doc:{_SOURCE}:{digest}",
        f"mcp-resource:{digest}",
        f"mcp-resource:{digest[:-1]}#{_SOURCE}",
        f"mcp-resource:{digest.upper()}#{_SOURCE}",
        f"mcp-resource:{digest}#00000000-0000-0000-0000-00000000000A",
        f"mcp-resource:{digest}#not-a-uuid",
        f"x-mcp-resource:{digest}#{_SOURCE}",
        "",
    ):
        assert resource_address(other) is None, other


@pytest.mark.asyncio
async def test_a_refresh_with_an_unchanged_digest_writes_nothing(world) -> None:
    world.src = _source(mode="selected_refresh", interval_seconds=600)
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=900)
    world.worker.texts["doc:two"] = "new text"
    result, _ = await world.turn(_detail(old))
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert [w["uri"] for w in world.written] == [_uri("doc:two")]
    assert result.changed == 1 and len(world.listings) == 1


@pytest.mark.asyncio
async def test_a_snapshot_copy_has_its_access_checked_without_its_content(world) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    result, run = await world.turn(_detail(old))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.written and run.left == 40
    [listed] = world.listings
    assert listed > old


@pytest.mark.asyncio
async def test_an_access_check_confirms_access_whatever_the_digest(world) -> None:
    # A check confirms the owner's access only; a changed resource keeps its copy until
    # the copy is due again.
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.texts["doc:one"] = "changed upstream"
    result, _ = await world.turn(_detail(old))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.written and not world.retired
    assert result.status == "ok" and len(world.listings) == 1


@pytest.mark.asyncio
async def test_recently_confirmed_copies_skip_the_turn(world) -> None:
    world.stored = {_uri(i) for i in _IDS}
    recent = datetime.now(UTC) - timedelta(seconds=60)
    world.role = None  # nothing is read, the standing included
    result, _ = await world.turn(_detail(recent, listed=recent.isoformat()))
    assert result.status == "ok" and not world.worker.calls and not world.listings


@pytest.mark.asyncio
async def test_a_denied_resource_loses_its_copy_and_the_rest_are_vouched(world) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.refusals["doc:one"] = "denied"
    result, _ = await world.turn(_detail(old))
    assert world.retired == [_uri("doc:one")] and result.removed == 1
    entries = result.kind_state[WORKER_COPIES]
    assert set(entries[resource_digest("doc:one")]) == {"retry_at"}
    assert "verified_at" in entries[resource_digest("doc:two")]
    [listed] = world.listings
    assert listed > old


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["reconnect", "unavailable", "overloaded"])
async def test_a_turn_wide_refusal_keeps_the_copies_and_vouches_for_none(world, reason) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.refusals = dict.fromkeys(_IDS, reason)
    result, _ = await world.turn(_detail(old))
    assert world.worker.calls == [("check", "doc:one")]
    assert not world.retired and not world.listings and not result.complete
    entries = result.kind_state[WORKER_COPIES]
    assert {e["verified_at"] for e in entries.values()} == {old.isoformat()}


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["timeout", "unsupported"])
async def test_one_resources_failure_keeps_its_copy_unconfirmed(world, reason) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.refusals["doc:one"] = reason
    result, _ = await world.turn(_detail(old, listed=old.isoformat()))
    # The other resource is still checked, but the unconfirmed copy holds the listing back.
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.retired and not world.listings and not result.complete


@pytest.mark.asyncio
async def test_the_document_bound_stops_copies_but_not_checks(world) -> None:
    world.stored = {_uri("doc:two")}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    result, run = await world.turn(_detail(old), left=0)
    assert world.worker.calls == [("check", "doc:two")]
    assert not world.written and run.left == 0
    assert source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
async def test_a_turn_out_of_time_before_its_listing_says_so(world, monkeypatch) -> None:
    # The phase's time runs out during the last check: no listing, and the mark says why.
    world.stored = {_uri(i) for i in _IDS}
    spent = {"now": False}
    original = world.worker.check_access

    async def check(scope, *, require_current):
        answer = await original(scope, require_current=require_current)
        spent["now"] = scope.resource_id == "doc:two"
        return answer

    world.worker.check_access = check
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: spent["now"])
    result, _ = await world.turn(_detail(datetime.now(UTC) - timedelta(seconds=2000)))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.listings and source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
async def test_a_lapsing_copy_is_kept_when_time_runs_out_first(world, monkeypatch) -> None:
    # doc:one lapses and doc:two is confirmed, but the time is gone before the retirement.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = "unsupported"
    spent = {"now": False}
    original = world.worker.check_access

    async def check(scope, *, require_current):
        try:
            return await original(scope, require_current=require_current)
        finally:
            spent["now"] = scope.resource_id == "doc:two"

    world.worker.check_access = check
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: spent["now"])
    result, _ = await world.turn(_lapsed_detail(4000))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.retired and source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
async def test_a_refresh_the_document_bound_holds_back_says_so(world) -> None:
    # A stored selected_refresh copy due for its refresh is only checked, and the turn says why.
    world.src = _source(mode="selected_refresh", interval_seconds=600)
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    result, _ = await world.turn(_detail(old), left=0)
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.written and source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
async def test_a_held_back_refresh_with_fresh_access_sends_nothing(world) -> None:
    # Due for its refresh but confirmed lately: the turn waits for room without a check.
    world.src = _source(mode="selected_refresh", interval_seconds=600)
    world.stored = {_uri(i) for i in _IDS}
    now = datetime.now(UTC)
    detail = _detail(now - timedelta(seconds=60), copied=now - timedelta(seconds=2000))
    result, _ = await world.turn(detail, left=0)
    assert world.worker.calls == [] and source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", ["directory", "writer", "routes"])
async def test_without_the_owners_authority_nothing_is_read_or_retired(world, lost) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    if lost == "directory":
        world.directory = None
    elif lost == "writer":
        world.role = Role.VIEWER
    else:
        world.permitted = False  # this process's routes file does not provision the profile
    result, _ = await world.turn(_detail(old))
    # A missing directory or an unprovisioned profile is the operator's; a lost grant the owner's.
    expected = "owner_unavailable" if lost == "writer" else "unavailable"
    assert result.status == expected and not result.complete and not result.owner_revoked
    assert not world.worker.calls and not world.retired and not world.listings


@pytest.mark.asyncio
async def test_a_plain_denial_of_an_uncopied_resource_waits_half_the_window(world) -> None:
    # A refused grant or a skewed clock is not the resource's word: a short wait, even for a
    # day-long refresh interval.
    world.src = _source(mode="selected_refresh", interval_seconds=86400)
    world.worker.refusals["doc:one"] = "denied"
    world.worker.upstream["doc:one"] = False
    result, _ = await world.turn()
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    retry = datetime.fromisoformat(entry["retry_at"]) - datetime.now(UTC)
    assert timedelta(seconds=1700) < retry <= timedelta(seconds=1800)


@pytest.fixture
def ending(world: _World, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The registration's end: its lease, queue, push retirement, row and state writes."""
    from contextlib import asynccontextmanager

    w = source_sync_worker
    events: list[Any] = []

    @asynccontextmanager
    async def lease(org: str, namespace: str):
        events.append(("lease", namespace))
        yield

    async def queue(src) -> bool:
        events.append(("queue", src.source_id))
        return True

    async def insert(src) -> None:
        events.append(("row", src.active, src.pending_delete, src.worker_history))

    async def state(org, namespace, name, *, source_id, state_value, detail) -> None:
        events.append(("state", name, detail))

    monkeypatch.setattr(w.source_ops, "sources_lease", lease)
    monkeypatch.setattr(w.source_ops, "_queue_retirement", queue)
    from server.knowledge.app import source_push

    monkeypatch.setattr(source_push, "retire", AsyncMock())
    monkeypatch.setattr(w.source_store, "insert_source", insert)
    monkeypatch.setattr(w.source_store, "write_state", state)
    return events


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", ["approval", "account", "generation"])
async def test_a_gone_approval_or_account_ends_the_registration(world, ending, lost) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    if lost == "approval":
        world.approval = 8
    elif lost == "account":
        world.account_generation = 10  # enrolled again: nothing restores the registered one
    else:
        world.approval = None
    with pytest.raises(source_sync.SourceGone):
        await world.turn(_detail(old))
    history = world.src.worker_history
    assert ending == [
        ("lease", "team"),
        ("queue", str(_SOURCE)),
        ("row", False, True, history),
        ("state", "handbook", {"status": "owner_inactive"}),
    ]
    assert not world.worker.calls and not world.retired


@pytest.mark.asyncio
async def test_a_revoked_owner_account_keeps_the_registration_and_every_copy(world, ending) -> None:
    # A disconnect asks for the token's deletion, not the copies': the turn reads and
    # confirms nothing, and writes nothing.
    world.stored = {_uri(i) for i in _IDS}
    world.account_active = False
    result, _ = await world.turn(_detail(datetime.now(UTC) - timedelta(seconds=2000)))
    assert result.status == "owner_unavailable" and not result.complete
    assert result.owner_revoked  # the pass leaves the turn out of its tally
    assert ending == [] and not world.retired
    assert not world.worker.calls and not world.listings
    assert await source_sync_worker.authority(world.src, world.directory) == "revoked"
    # A revoked account at another generation, or under another approval, is gone.
    world.account_generation = 10
    assert await source_sync_worker.authority(world.src, world.directory) == "gone"
    world.account_generation, world.approval = 9, 8
    assert await source_sync_worker.authority(world.src, world.directory) == "gone"


@pytest.mark.asyncio
async def test_an_unreadable_approval_ends_nothing(world, ending) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)

    async def failing(*_args: Any) -> Any:
        raise RuntimeError("approval read failed")

    world.directory = dataclasses.replace(world.directory, worker_approval=failing)
    with pytest.raises(RuntimeError):
        await world.turn(_detail(old))
    assert ending == [] and not world.retired


@pytest.mark.asyncio
async def test_authority_back_under_the_lease_ends_nothing(world, ending, monkeypatch) -> None:
    async def authority(src, directory) -> str:
        return "current"  # the read under the lease finds the approval back

    monkeypatch.setattr(source_sync_worker, "authority", authority)
    with pytest.raises(source_sync.SourceGone):
        await source_sync_worker._end_registration(world.src, world.directory)
    assert ending == [("lease", "team")]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["replaced", "rewritten", "paused", "removed"])
async def test_a_changed_registration_stops_the_turn(world, change) -> None:
    read = world.src
    if change == "replaced":
        world.src = dataclasses.replace(read, source_id=str(UUID(int=6)))
    elif change == "rewritten":
        world.src = _source(approval_generation=8)
    elif change == "paused":
        world.src = _source(paused=True)
    else:
        world.src = None
    with pytest.raises(source_sync.SourceGone):
        await source_sync_worker.require_current(read)


# The read gate.


def _auth() -> AuthInfo:
    return AuthInfo(
        subject="alice",
        org="org",
        namespaces=("team",),
        roles=(Role.VIEWER,),
        is_service_account=False,
        session_id="session",
    )


@pytest.fixture
def gate(monkeypatch: pytest.MonkeyPatch, world: _World) -> Any:
    auth = _auth()
    state = SimpleNamespace(auth=auth, subject="alice", latest=world.src, world=world)
    monkeypatch.setattr(source_access, "current_auth", lambda: state.auth)
    monkeypatch.setattr(source_access, "check_authorized", AsyncMock())
    monkeypatch.setattr(mcp_worker_runtime, "current_directory", lambda: world.directory)
    state.subject_reads = 0
    state.latest_reads = 0

    async def own_subject(_auth: Any) -> tuple[str, str]:
        state.subject_reads += 1
        return await _subject(state.subject)

    monkeypatch.setattr(connected_accounts, "own_subject", own_subject)
    from server.knowledge.store import sources as source_store

    async def latest(org: str, namespace: str, name: str) -> Any:
        state.latest_reads += 1
        return state.latest

    monkeypatch.setattr(source_store, "latest_source", latest)
    return state


async def _subject(subject: str) -> tuple[str, str]:
    return "org", subject


def _plan(state: Any) -> source_access.ReadPlan:
    plan = source_access.ReadPlan("org")
    plan._auth = state.auth
    return plan


_ROW = {
    "namespace": "team",
    "name": "handbook",
    "source_id": str(_SOURCE),
    "owner_subject": "alice",
}


@pytest.mark.asyncio
async def test_the_owner_is_admitted_to_the_copies_and_pinned(gate) -> None:
    plan = _plan(gate)
    rows = [dict(_ROW, credential_mode="worker")]
    eligible, _ = await source_access._eligible_sources(plan, rows)
    assert eligible == rows
    assert plan._worker_pins[("team", str(_SOURCE))] == gate.latest


@pytest.mark.asyncio
async def test_another_reader_is_refused_the_copies(gate) -> None:
    gate.subject = "bob"
    assert not await source_access._worker_copy_eligible(_plan(gate), _ROW)


@pytest.mark.asyncio
async def test_a_readers_plan_reads_no_registry_row_of_a_source_it_does_not_own(gate) -> None:
    gate.subject = "bob"
    plan = _plan(gate)
    rows = [
        dict(_ROW, credential_mode="worker"),
        dict(_ROW, name="other", source_id=str(UUID(int=6)), credential_mode="worker"),
    ]
    eligible, _ = await source_access._eligible_sources(plan, rows)
    assert eligible == [] and gate.latest_reads == 0
    # The reader's own subject is read once for the plan, not once per row.
    assert gate.subject_reads == 1


@pytest.mark.asyncio
async def test_a_row_naming_another_owner_than_its_registration_is_refused(gate) -> None:
    # The row's owner admits the reader to the registry read; the registration decides.
    gate.latest = dataclasses.replace(gate.latest, owner_subject="bob")
    assert not await source_access._worker_copy_eligible(_plan(gate), _ROW)


@pytest.mark.asyncio
async def test_with_copies_off_no_worker_row_is_admitted(gate, monkeypatch) -> None:
    monkeypatch.setattr(settings, "knowledge_source_worker_copies_enabled", False)
    assert not await source_access._worker_copy_eligible(_plan(gate), _ROW)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["live", "approval", "account", "replaced", "directory"])
async def test_a_changed_registration_or_authority_is_refused(gate, change) -> None:
    world = gate.world
    if change == "live":
        gate.latest = _source(mode="live")
    elif change == "approval":
        world.approval = 8
    elif change == "account":
        world.account_active = False
    elif change == "replaced":
        gate.latest = dataclasses.replace(gate.latest, source_id=str(UUID(int=6)))
    else:
        world.directory = None
    assert not await source_access._worker_copy_eligible(_plan(gate), _ROW)


@pytest.mark.asyncio
async def test_a_frozen_plan_refuses_a_registration_changed_since_it_was_pinned(gate) -> None:
    plan = _plan(gate)
    assert await source_access._worker_copy_eligible(plan, _ROW)
    frozen = _plan(gate)
    frozen._scope_frozen = True
    frozen._worker_pins = plan._worker_pins
    assert await source_access._worker_copy_eligible(frozen, _ROW)
    gate.latest = _source(approval_generation=8)
    gate.world.approval = 8
    assert not await source_access._worker_copy_eligible(frozen, _ROW)
    # A row the request never pinned is not added to a frozen plan.
    assert not await source_access._worker_copy_eligible(
        frozen, dict(_ROW, source_id=str(UUID(int=6)))
    )


# A pause and a resume, as the read paths see them.


async def _serves(gate: Any, monkeypatch: pytest.MonkeyPatch) -> bool:
    """Whether a read plan made now serves the owner the registration's copies: the
    plan's own rule over the namespace's one mirror and the listing the last turn
    recorded there."""
    world = gate.world

    async def mirrors_of(org: str, names: list[str], *, live_only: bool) -> dict[str, str]:
        return {_MIRROR: "team"}

    async def listings(org: str, pairs: list[tuple[str, str]]) -> list[dict[str, Any]]:
        return [
            {"namespace": _MIRROR, "source_id": str(_SOURCE), "started_at": at}
            for at in world.listings[-1:]
            if (_MIRROR, str(_SOURCE)) in pairs
        ]

    monkeypatch.setattr(source_access.mirrors_repo, "mirrors_of", mirrors_of)
    monkeypatch.setattr(source_access.store, "listings", listings)
    monkeypatch.setattr(source_access, "resolve_reader", AsyncMock(return_value=None))
    plan = _plan(gate)
    await source_access._prepare(plan, [dict(_ROW, credential_mode="worker")], "alice")
    return plan.serves("team", str(_SOURCE))


@pytest.mark.asyncio
@pytest.mark.parametrize("confirmed", ["inside", "outside"])
async def test_a_paused_source_serves_no_copy_and_serves_them_again_after_resume(
    gate, monkeypatch, confirmed
) -> None:
    """Fails when a paused registration's copies are served or it takes a turn, when a
    resume whose last confirmation is inside `knowledge_source_acl_stale_seconds` does
    not serve them at once, or when one outside it serves them before a turn confirmed
    access again."""
    world = gate.world
    stale = settings.knowledge_source_acl_stale_seconds
    age = stale // 4 if confirmed == "inside" else stale + 60
    at = datetime.now(UTC) - timedelta(seconds=age)
    world.stored = {_uri(i) for i in _IDS}
    world.listings.append(at)
    assert await _serves(gate, monkeypatch) is (confirmed == "inside")

    running = world.src
    gate.latest = world.src = _source(paused=True)
    assert not await _serves(gate, monkeypatch)
    assert not source_sync._mirrored(world.src)  # the pass gives it no turn
    assert world.worker.calls == [] and world.stored == {_uri(i) for i in _IDS}

    gate.latest = world.src = running
    if confirmed == "inside":
        assert await _serves(gate, monkeypatch)
        return
    assert not await _serves(gate, monkeypatch)
    result, _ = await world.turn(_detail(at, listed=at.isoformat()))
    # The turn confirmed access to each copy and recorded the listing at that time.
    assert result.status == "ok" and sorted(world.worker.calls) == [("check", i) for i in _IDS]
    assert world.listings[-1] > at
    assert await _serves(gate, monkeypatch)


@pytest.mark.asyncio
async def test_a_live_read_of_a_paused_source_is_denied(world) -> None:
    """Fails when a paused registration's live read resolves to a worker request; the
    same read of the registration resumed does."""

    async def standing(_request: RequestedResource) -> ReaderStanding:
        return ReaderStanding("alice")

    def read() -> CurrentRead:
        directory = world.directory
        assert directory is not None
        return CurrentRead(
            RequestedResource("org", "team", "handbook", "doc:one"),
            standing,
            directory.source,
            directory.connection,
            directory.enrollment,
            directory.worker_approval,
            directory.owner_standing,
        )

    world.src = _source(mode="live", paused=True)
    with pytest.raises(WorkerReadRefused) as refused:
        await read().resolve()
    assert refused.value.reason == "denied"
    world.src = _source(mode="live")
    scope = await read().resolve()
    assert (scope.requester, scope.resource_id, scope.source_id) == ("alice", "doc:one", _SOURCE)


# Owner erasure.


@pytest.mark.asyncio
async def test_owner_erasure_queues_the_copies_before_the_rows_go(monkeypatch) -> None:
    from contextlib import asynccontextmanager

    from server.knowledge.app import sources as source_ops

    events: list[tuple[str, ...]] = []
    store = connected_accounts.source_store

    @asynccontextmanager
    async def lease(org: str, namespace: str):
        events.append(("lease", namespace))
        yield

    async def namespaces(org, owner, *, before):
        return ["team"]

    async def owned(org, namespace, owner, *, before):
        assert (org, namespace, owner, before) == ("org", "team", "alice", 100)
        return [dataclasses.replace(_source(), active=False)]

    async def queue(src) -> bool:
        events.append(("queue", src.source_id))
        return True

    async def erase(org, namespace, owner, *, before):
        events.append(("erase", namespace))

    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "_queue_retirement", queue)
    monkeypatch.setattr(store, "worker_owner_namespaces", namespaces)
    monkeypatch.setattr(store, "worker_owner_sources", owned)
    monkeypatch.setattr(store, "erase_worker_owner", erase)
    from server.erasure.app import connected_accounts as erasure_accounts

    monkeypatch.setattr(erasure_accounts, "require_worker_sources_erased", AsyncMock())
    await connected_accounts.erase_worker_sources("org", "alice", 100)
    assert events == [("lease", "team"), ("queue", str(_SOURCE)), ("erase", "team")]


# A denial retires a copy only when the worker answered it under authority that holds.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cause", ["grant", "approval", "malformed", "registration"], ids=lambda c: c
)
async def test_a_denial_loom_answers_keeps_every_copy(world, ending, cause) -> None:
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.refusals["doc:one"] = "denied"
    original = world.worker.check_access

    async def check(scope, *, require_current):
        if cause == "malformed":
            world.worker.upstream["doc:one"] = False  # a reply that failed validation
        try:
            return await original(scope, require_current=require_current)
        except WorkerReadRefused:
            # What changes after the worker's 403, before the copy would be retired.
            if cause == "grant":
                world.role = None
            elif cause == "approval":
                world.approval = 8
            elif cause == "registration":
                world.src = _source(approval_generation=9)
            raise

    world.worker.check_access = check
    result, _ = await world.turn(_detail(old))
    assert not world.retired and not world.listings
    assert result.status == "denied" and world.worker.calls == [("check", "doc:one")]
    entries = result.kind_state[WORKER_COPIES]
    assert set(entries) == {resource_digest(i) for i in _IDS}


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["denied", "unsupported"])
async def test_a_resource_left_without_a_copy_waits_before_it_is_tried_again(world, reason) -> None:
    world.worker.refusals["doc:one"] = reason
    result, _ = await world.turn()
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert set(entry) == {"retry_at"}
    # The next turn reads only what is due: the stored copy was just confirmed.
    world.worker.calls.clear()
    detail = {
        WORKER_COPIES: result.kind_state[WORKER_COPIES],
        source_sync_worker._LISTED: result.kind_state[source_sync_worker._LISTED],
    }
    await world.turn(detail)
    assert world.worker.calls == []
    # Past the wait it is read again.
    entry["retry_at"] = (datetime.now(UTC) - timedelta(seconds=1)).isoformat()
    await world.turn(detail)
    assert world.worker.calls == [("copy", "doc:one")]


@pytest.mark.asyncio
async def test_a_copy_resolves_its_authority_once_before_and_once_after(world) -> None:
    await world.turn()
    # Two resources, each resolved by the turn and once more by the channel after the reply.
    assert world.source_reads == 4


_MANY = tuple(f"doc:{n:03d}" for n in range(241))


@pytest.mark.asyncio
async def test_every_selected_copy_counts_past_a_page_of_documents(world) -> None:
    world.src = dataclasses.replace(
        encode_worker_source(
            org="org",
            namespace="team",
            name="handbook",
            source_id=_SOURCE,
            owner="alice",
            config=_config(),
            selection=tuple(ResourceIdentity(type="resource", id=i) for i in _MANY),
        ),
        mirror=_MIRROR,
    )
    world.worker.texts = {i: f"text of {i}" for i in _MANY}
    world.stored = {_uri(i) for i in _MANY}
    recent = datetime.now(UTC) - timedelta(seconds=60)
    old = datetime.now(UTC) - timedelta(seconds=2000)
    entries = {
        resource_digest(i): {
            "sha": _sha(f"text of {i}"),
            "verified_at": recent.isoformat(),
        }
        for i in _MANY
    }
    # The oldest confirmation is the last resource's, past any page of 200.
    entries[resource_digest(_MANY[-1])]["verified_at"] = old.isoformat()
    world.worker.refusals[_MANY[-1]] = "denied"
    result, _ = await world.turn({WORKER_COPIES: entries})
    assert world.worker.calls == [("check", _MANY[-1])]
    assert world.retired == [_uri(_MANY[-1])]
    [listed] = world.listings
    assert listed == recent


def test_the_sync_command_opens_the_source_worker_directory(monkeypatch, capsys) -> None:
    import argparse
    from contextlib import asynccontextmanager

    from server.cli import knowledge as cli
    from server.knowledge.app import mcp_worker_runtime

    seen: list[Any] = []
    result = source_sync.PassResult()

    @asynccontextmanager
    async def runtime(path: str):
        seen.append(("open", path))
        yield
        seen.append("closed")

    async def run_sync(**_kw: Any) -> Any:
        seen.append("sync")
        return result

    monkeypatch.setattr(settings, "knowledge_source_worker_routes_file", "/routes.json")
    monkeypatch.setattr(mcp_worker_runtime, "source_worker_runtime", runtime)
    monkeypatch.setattr(source_sync, "run_sync", run_sync)
    monkeypatch.setattr(cli, "_record", AsyncMock())
    monkeypatch.setattr(cli, "run_connected", lambda run, **_kw: asyncio.run(run(None)))
    args = argparse.Namespace(org="org", namespace="team", source="", full=False)
    assert cli._cmd_sync(args) == 0
    assert seen == [("open", "/routes.json"), "sync", "closed"]
    assert "stopped at" not in capsys.readouterr().out
    # A pass its bound stopped names the bound: the document limit, else the time limit.
    result.cut_on("documents")
    assert cli._cmd_sync(args) == 0
    assert (
        capsys.readouterr()
        .out.rstrip()
        .endswith("; stopped at the per-pass document limit, run again to go on")
    )
    result = source_sync.PassResult()
    result.cut_on("time")
    assert cli._cmd_sync(args) == 0
    assert (
        capsys.readouterr()
        .out.rstrip()
        .endswith("; stopped at the per-pass time limit, run again to go on")
    )


def test_sync_prints_the_held_count(monkeypatch, capsys) -> None:
    """Fails when the summary of a pass that left files held by a required suite does
    not count them, when the line naming the command that lists them does not follow,
    or when a pass that held none prints anything but its one summary line."""
    import argparse
    from contextlib import asynccontextmanager

    from server.cli import knowledge as cli
    from server.knowledge.app import mcp_worker_runtime

    result = source_sync.PassResult(sources=2, synced=2, changed=3, skipped=1)

    @asynccontextmanager
    async def runtime(path: str):
        yield

    async def run_sync(**_kw: Any) -> Any:
        return result

    monkeypatch.setattr(mcp_worker_runtime, "source_worker_runtime", runtime)
    monkeypatch.setattr(source_sync, "run_sync", run_sync)
    monkeypatch.setattr(cli, "_record", AsyncMock())
    monkeypatch.setattr(cli, "run_connected", lambda run, **_kw: asyncio.run(run(None)))
    args = argparse.Namespace(org="org", namespace="team docs", source="", full=False)
    assert cli._cmd_sync(args) == 0
    assert capsys.readouterr().out.splitlines() == [
        "team docs: 2 of 2 source(s) synced, 3 written, 0 retired, 0 unconverted, "
        "1 skipped, 0 mined for decisions"
    ]
    result.checks_held = 4
    assert cli._cmd_sync(args) == 0
    assert capsys.readouterr().out.splitlines() == [
        "team docs: 2 of 2 source(s) synced, 3 written, 0 retired, 0 unconverted, "
        "1 skipped, 4 held by a required suite, 0 mined for decisions",
        "held files: loom knowledge source list --namespace 'team docs' --org org",
    ]


@pytest.mark.asyncio
async def test_a_worker_denial_without_the_upstream_reason_retires_nothing(world) -> None:
    # A grant the worker could not verify (a rotated key, a skewed clock) answers a plain
    # 403 for every request; authority on Loom's side is intact.
    world.stored = {_uri(i) for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=2000)
    world.worker.refusals = dict.fromkeys(_IDS, "denied")
    world.worker.upstream = dict.fromkeys(_IDS, False)
    result, _ = await world.turn(_detail(old))
    assert result.status == "denied" and not result.complete
    assert world.worker.calls == [("check", "doc:one")]
    assert not world.retired and not world.listings


@pytest.mark.asyncio
async def test_a_registration_ends_through_the_shared_retirement(world, monkeypatch) -> None:
    from contextlib import asynccontextmanager

    from server.knowledge.app import sources as source_ops

    ended: list[Any] = []

    @asynccontextmanager
    async def lease(org: str, namespace: str):
        yield

    async def retire(src) -> None:
        ended.append(src.source_id)

    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "retire_owner_inactive", retire)
    world.approval = 8
    with pytest.raises(source_sync.SourceGone):
        await source_sync_worker._end_registration(world.src, world.directory)
    assert ended == [str(_SOURCE)]


@pytest.mark.asyncio
async def test_a_plain_denial_of_a_resource_without_a_copy_waits_its_turn(world) -> None:
    # An older worker names no reason: the turn ends, nothing is retired, and the refused
    # resource waits so the next turn reaches the others.
    world.worker.refusals["doc:one"] = "denied"
    world.worker.upstream["doc:one"] = False
    result, _ = await world.turn()
    assert result.status == "denied" and world.worker.calls == [("copy", "doc:one")]
    entries = result.kind_state[WORKER_COPIES]
    assert set(entries[resource_digest("doc:one")]) == {"retry_at"}
    world.worker.calls.clear()
    await world.turn({WORKER_COPIES: entries})
    assert world.worker.calls == [("copy", "doc:two")] and not world.retired


@pytest.mark.asyncio
async def test_a_copy_unconfirmed_for_the_whole_stale_window_is_retired(world) -> None:
    world.stored = {_uri(i) for i in _IDS}
    detail = _detail(datetime.now(UTC) - timedelta(seconds=2000))
    lapsed = datetime.now(UTC) - timedelta(seconds=4000)
    detail[WORKER_COPIES][resource_digest("doc:one")]["verified_at"] = lapsed.isoformat()
    world.worker.refusals["doc:one"] = "unsupported"
    result, _ = await world.turn(detail)
    # Served no more, it would hold back every other copy's listing: it goes and waits.
    assert world.retired == [_uri("doc:one")] and result.note == "copy_unconfirmable"
    entries = result.kind_state[WORKER_COPIES]
    assert set(entries[resource_digest("doc:one")]) == {"retry_at"}
    [listed] = world.listings
    assert listed > lapsed + timedelta(seconds=3000)


def _lapsed_detail(age_s: int) -> dict:
    detail = _detail(datetime.now(UTC) - timedelta(seconds=2000))
    lapsed = datetime.now(UTC) - timedelta(seconds=age_s)
    detail[WORKER_COPIES][resource_digest("doc:one")]["verified_at"] = lapsed.isoformat()
    return detail


@pytest.mark.asyncio
async def test_a_copy_goes_before_its_confirmation_lapses(world) -> None:
    # 2800 s of a 3600 s window with a 900 s pass: the next pass would come too late.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = "unsupported"
    result, _ = await world.turn(_lapsed_detail(2800))
    assert world.retired == [_uri("doc:one")] and result.note == "copy_unconfirmable"
    assert len(world.listings) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["reconnect", "overloaded", "unavailable", "denied"])
async def test_a_lapsed_copy_is_kept_by_a_refusal_that_ends_the_turn(world, reason) -> None:
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = reason
    world.worker.upstream["doc:one"] = False
    result, _ = await world.turn(_lapsed_detail(4000))
    assert not world.retired and not world.listings and result.status == reason


@pytest.mark.asyncio
async def test_a_lapsing_copy_is_kept_when_a_later_refusal_ends_the_turn(world) -> None:
    # doc:two was confirmed after doc:one's check fell due, but its own check now ends the turn.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals = {"doc:one": "unsupported", "doc:two": "reconnect"}
    result, _ = await world.turn(_lapsed_detail(4000))
    assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert not world.retired and result.status == "reconnect"


@pytest.mark.asyncio
async def test_a_deactivation_mid_turn_stops_the_next_read(world, monkeypatch) -> None:
    # The owner's whole standing is read for every request, not only at the turn's start.
    world.stored = set()
    calls = {"n": 0}

    async def standing(org, subject, since):
        calls["n"] += 1
        if calls["n"] > 1:
            raise ValidationError("owner deactivated", code="CONNECTION_UNAVAILABLE")

    monkeypatch.setattr(source_sync_worker.connected_accounts, "_standing", standing)
    result, _ = await world.turn()
    assert world.worker.calls == [] and not world.written
    assert result.status == "denied"


@pytest.mark.asyncio
async def test_a_resource_without_a_copy_that_ends_the_turn_waits(world) -> None:
    world.worker.refusals["doc:one"] = "overloaded"
    result, _ = await world.turn()
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert result.status == "overloaded" and "retry_at" in entry


@pytest.mark.asyncio
async def test_worker_copies_take_their_turn_past_the_document_bound(monkeypatch) -> None:
    native = _source()
    copied = dataclasses.replace(native, source_id=str(uuid4()))
    turned: list[str] = []

    async def one(src, run, result):
        turned.append(src.source_id)

    monkeypatch.setattr(source_sync, "_sync_one", one)
    monkeypatch.setattr(source_sync, "worker_copied", lambda src: src is copied)
    monkeypatch.setattr(settings, "knowledge_source_mirror_documents_per_pass", 0)
    started = time.monotonic()
    whole = PassBudget(started, started + 60)
    await source_sync._sync_mirrored([native, copied], {}, whole, source_sync.PassResult())
    assert turned == [copied.source_id]


@pytest.mark.asyncio
async def test_a_lapsed_copy_is_kept_when_the_owners_authority_is_gone(world) -> None:
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = "unsupported"
    original = world.worker.check_access

    async def check(scope, *, require_current):
        try:
            return await original(scope, require_current=require_current)
        except WorkerReadRefused:
            world.role = None  # the owner's writer grant goes during the request
            raise

    world.worker.check_access = check
    await world.turn(_lapsed_detail(4000))
    assert not world.retired and not world.listings


@pytest.mark.asyncio
async def test_a_pass_longer_than_half_the_window_retires_at_the_first_due_check(
    world, monkeypatch
) -> None:
    # The copy is checked, and so retired, only once its check is due.
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", 3000)
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = "unsupported"
    await world.turn(_lapsed_detail(1700))
    assert not world.retired
    await world.turn(_lapsed_detail(1900))
    assert world.retired == [_uri("doc:one")]


@pytest.mark.asyncio
async def test_a_timeout_never_retires_a_copy(world) -> None:
    # A stalled upstream answers every request with a timeout: nothing is the resource's.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals = {i: "timeout" for i in _IDS}
    old = datetime.now(UTC) - timedelta(seconds=4000)
    result, _ = await world.turn(_detail(old))
    # Any listing still names the old confirmation, which the read gate refuses as stale.
    assert not world.retired and all(listed <= old for listed in world.listings)
    entries = result.kind_state[WORKER_COPIES]
    assert all("retry_at" not in entries[resource_digest(i)] for i in _IDS)


@pytest.mark.asyncio
async def test_a_lapsing_copy_stays_while_no_other_copy_was_confirmed_since(world) -> None:
    # Every resource unsupported, as after a protocol change upstream: none is retired.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals = {i: "unsupported" for i in _IDS}
    await world.turn(_detail(datetime.now(UTC) - timedelta(seconds=3000)))
    assert not world.retired


@pytest.mark.asyncio
async def test_a_lapsing_copy_goes_when_another_was_confirmed_since_its_check_fell_due(
    world,
) -> None:
    # The other copy is not due this turn, but was confirmed after doc:one's check fell due.
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals["doc:one"] = "unsupported"
    detail = _lapsed_detail(3000)
    recent = datetime.now(UTC) - timedelta(seconds=60)
    detail[WORKER_COPIES][resource_digest("doc:two")]["verified_at"] = recent.isoformat()
    await world.turn(detail)
    assert world.worker.calls == [("check", "doc:one")]
    assert world.retired == [_uri("doc:one")]


@pytest.mark.asyncio
async def test_a_resource_without_a_copy_that_times_out_waits(world) -> None:
    world.worker.refusals["doc:one"] = "timeout"
    result, _ = await world.turn()
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    retry = datetime.fromisoformat(entry["retry_at"]) - datetime.now(UTC)
    assert timedelta(seconds=1700) < retry <= timedelta(seconds=1800)
    result, _ = await world.turn({WORKER_COPIES: {resource_digest("doc:one"): entry}})
    assert ("copy", "doc:one") not in world.worker.calls[2:]


@pytest.mark.asyncio
async def test_resources_without_a_copy_go_before_the_oldest_confirmation(world) -> None:
    world.stored = {_uri("doc:two")}
    old = datetime.now(UTC) - timedelta(seconds=3000)
    await world.turn(_detail(old))
    assert world.worker.calls == [("copy", "doc:one"), ("check", "doc:two")]


@pytest.mark.asyncio
async def test_the_turn_reads_the_owners_writer_grant_through_the_shared_check(
    world, monkeypatch
) -> None:
    asked: list[tuple[str, str, str]] = []

    async def owner_writes(org: str, namespace: str, subject: str) -> bool:
        asked.append((org, namespace, subject))
        return False

    monkeypatch.setattr(connected_accounts, "owner_writes", owner_writes)
    result, _ = await world.turn()
    assert result.status == "owner_unavailable" and not world.worker.calls
    assert asked == [("org", "team", "alice")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("role", "writes"), [(Role.WRITER, True), (Role.VIEWER, False), (None, False)]
)
async def test_owner_writes_reads_the_grant_after_the_aliases_refresh(
    monkeypatch, role, writes
) -> None:
    events: list[str] = []

    async def spellings(org: str, subject: str) -> list[str]:
        events.append("spellings")
        return [subject]

    async def grant(org: str, namespace: str, subject: str) -> Role | None:
        events.append("grant")
        return role

    monkeypatch.setattr(connected_accounts.aliases, "verified_spellings", spellings)
    monkeypatch.setattr(connected_accounts.aliases, "invalidate", lambda *_: events.append("drop"))
    monkeypatch.setattr(connected_accounts.authz, "grant_role_for", grant)
    assert await connected_accounts.owner_writes("org", "team", "alice") is writes
    assert events == ["spellings", "drop", "grant"]


# Requests in flight at once.

_MANY = tuple(f"doc:{n}" for n in range(7))


class _PacedWorker(_Worker):
    """A worker that answers each resource after its own number of loop turns (3 unless
    `turns` names one), counting the requests in flight."""

    def __init__(self, ids: tuple[str, ...], turns: dict[str, int] | None = None) -> None:
        super().__init__()
        self.texts = {i: f"text of {i}" for i in ids}
        self.turns = turns or {}
        self.errors: dict[str, BaseException] = {}
        self.started: list[str] = []
        self.finished: list[str] = []
        self.cancelled = 0
        self.inflight = self.most = 0

    async def _answer(self, op: str, scope: Any, require_current: Any) -> str:
        resource = scope.resource_id
        self.started.append(resource)
        self.inflight += 1
        self.most = max(self.most, self.inflight)
        try:
            for _ in range(self.turns.get(resource, 3)):
                await asyncio.sleep(0)
            if resource in self.errors:
                raise self.errors[resource]
            answer = await super()._answer(op, scope, require_current)
            self.finished.append(resource)
            return answer
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.inflight -= 1


def _paced(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
    concurrency: int,
    ids: tuple[str, ...] = _MANY,
    turns: dict[str, int] | None = None,
) -> _PacedWorker:
    monkeypatch.setattr(settings, "knowledge_source_worker_copy_concurrency", concurrency)
    world.src = _source(ids)
    world.worker = _PacedWorker(ids, turns)
    return world.worker


def _stored(world: _World, ages: dict[str, int]) -> dict:
    """Each named resource stored, its access last confirmed `ages[id]` seconds ago."""
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in ages}
    entries = {
        resource_digest(i): {
            "sha": _sha(f"text of {i}"),
            "copied_at": (now - timedelta(seconds=age)).isoformat(),
            "verified_at": (now - timedelta(seconds=age)).isoformat(),
        }
        for i, age in ages.items()
    }
    return {WORKER_COPIES: entries, source_sync_worker._LISTED: ""}


@pytest.mark.asyncio
async def test_a_turn_sends_up_to_its_concurrency_at_once_in_visit_order(
    world, monkeypatch
) -> None:
    worker = _paced(world, monkeypatch, 3)
    detail = _stored(world, {"doc:4": 3000, "doc:5": 2000, "doc:6": 2500})
    in_flight_at_listing: list[int] = []

    async def listing(*args: Any) -> None:
        in_flight_at_listing.append(worker.inflight)
        await world._listing(*args)

    monkeypatch.setattr(source_sync_worker.mirror_store, "record_listing", listing)
    result, run = await world.turn(detail)
    assert worker.most == 3
    # Resources without a copy first, then the stored copies by oldest confirmation.
    assert worker.started == ["doc:0", "doc:1", "doc:2", "doc:3", "doc:4", "doc:6", "doc:5"]
    assert sorted(w["uri"] for w in world.written) == sorted(_uri(i) for i in _MANY[:4])
    assert (result.status, result.changed, run.left) == ("ok", 4, 36)
    # The listing is recorded once, after every request finished.
    assert in_flight_at_listing == [0]


@pytest.mark.asyncio
async def test_copies_in_flight_at_once_never_spend_more_than_the_bound(world, monkeypatch) -> None:
    worker = _paced(world, monkeypatch, 3, ids=_MANY[:5])
    result, run = await world.turn(left=2)
    # Two copies hold the bound's two places while in flight: the others wait a pass.
    assert worker.started == ["doc:0", "doc:1"] and run.left == 0
    assert source_sync.TurnMark.PASS_BOUND in result.marks


@pytest.mark.asyncio
async def test_turns_running_at_once_never_spend_more_than_the_bound(world, monkeypatch) -> None:
    # Two sources' turns share the mirrored phase's bound: each copy reserves its place as
    # it asks, so the turns side by side send three copies between them, never more.
    worker = _paced(world, monkeypatch, 3, ids=_MANY[:5])
    started = time.monotonic()
    run = source_sync.Pass(PassBudget(started, started + 60), 3)
    results = [source_sync.TurnResult(mirror=_MIRROR) for _ in range(2)]
    await asyncio.gather(*(source_sync_worker._sync_copies(world.src, {}, run, r) for r in results))
    assert len(worker.started) == 3 and worker.most == 3 and run.left == 0
    assert all(source_sync.TurnMark.PASS_BOUND in r.marks for r in results)


@pytest.mark.asyncio
async def test_a_copy_that_brings_no_document_gives_its_place_back(world) -> None:
    world.worker.refusals["doc:one"] = "unsupported"
    _, run = await world.turn(left=1)
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert [w["uri"] for w in world.written] == [_uri("doc:two")] and run.left == 0


@pytest.mark.asyncio
async def test_a_refusal_that_ends_the_turn_starts_no_new_request(world, monkeypatch) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:4], turns={"doc:0": 1, "doc:1": 8})
    detail = _stored(world, dict.fromkeys(_MANY[:4], 2000))
    old = detail[WORKER_COPIES][resource_digest("doc:1")]["verified_at"]
    worker.refusals["doc:0"] = "unavailable"
    result, _ = await world.turn(detail)
    # doc:1 was in flight when doc:0 ended the turn: it finishes and its answer applies.
    assert worker.started == ["doc:0", "doc:1"] and worker.finished == ["doc:1"]
    entries = result.kind_state[WORKER_COPIES]
    assert entries[resource_digest("doc:1")]["verified_at"] > old
    assert entries[resource_digest("doc:2")]["verified_at"] == old
    assert result.status == "unavailable" and not world.retired and not world.listings


@pytest.mark.asyncio
async def test_the_refusal_that_ended_the_turn_stands_against_a_later_one(
    world, monkeypatch
) -> None:
    # doc:0 ends the turn; doc:1, in flight beside it, answers another refusal later.
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    detail = _stored(world, dict.fromkeys(_MANY[:2], 2000))
    worker.refusals = {"doc:0": "reconnect", "doc:1": "overloaded"}
    result, _ = await world.turn(detail)
    assert worker.started == ["doc:0", "doc:1"]
    assert result.status == "reconnect" and not world.retired


def _count_starts(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The resources a turn has started a request for, recorded as each task is made."""
    begun: list[str] = []
    visit = source_sync_worker._Turn.visit

    def counted(self, copy, now):
        begun.append(copy.item.id)
        return visit(self, copy, now)

    monkeypatch.setattr(source_sync_worker._Turn, "visit", counted)
    return begun


@pytest.mark.asyncio
async def test_a_turn_out_of_time_starts_nothing_more_while_one_is_in_flight(
    world, monkeypatch
) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:3])
    begun = _count_starts(monkeypatch)
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: bool(begun))
    result, _ = await world.turn()
    assert worker.started == ["doc:0"] and [w["uri"] for w in world.written] == [_uri("doc:0")]
    assert source_sync.TurnMark.PASS_BOUND in result.marks and not world.listings


@pytest.mark.asyncio
async def test_a_stopped_pass_starts_nothing_more_and_raises_once_in_flight_ends(
    world, monkeypatch
) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:3])
    begun = _count_starts(monkeypatch)

    def check_stop() -> None:
        if begun:
            raise pass_context.PassStopped

    monkeypatch.setattr(source_sync_worker.pass_context, "check_stop", check_stop)
    with pytest.raises(pass_context.PassStopped):
        await world.turn()
    # doc:0 was in flight: it finished before the stop was raised, and nothing else began.
    assert worker.started == ["doc:0"] and worker.inflight == 0 and not world.listings


@pytest.mark.asyncio
async def test_a_denial_whose_authority_read_outlasts_a_turn_ending_refusal_keeps_it(
    world, monkeypatch
) -> None:
    # doc:0's upstream denial reads authority again; doc:1 ends the turn meanwhile.
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 3})
    detail = _stored(world, dict.fromkeys(_MANY[:2], 2000))
    worker.refusals = {"doc:0": "denied", "doc:1": "reconnect"}

    async def gone_after_a_while(self) -> bool:
        for _ in range(10):
            await asyncio.sleep(0)
        return False

    monkeypatch.setattr(source_sync_worker._Turn, "_authority_holds", gone_after_a_while)
    result, _ = await world.turn(detail)
    assert result.status == "reconnect" and not world.retired


@pytest.mark.asyncio
async def test_a_denial_whose_authority_holds_after_a_turn_ending_refusal_keeps_its_copy(
    world, monkeypatch
) -> None:
    # doc:0's upstream denial reads authority again, which still holds; doc:1 ends the turn
    # meanwhile, so the copy is kept.
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 3})
    detail = _stored(world, dict.fromkeys(_MANY[:2], 2000))
    worker.refusals = {"doc:0": "denied", "doc:1": "reconnect"}

    async def holds_after_a_while(self) -> bool:
        for _ in range(10):
            await asyncio.sleep(0)
        return True

    monkeypatch.setattr(source_sync_worker._Turn, "_authority_holds", holds_after_a_while)
    result, _ = await world.turn(detail)
    assert result.status == "reconnect" and not world.retired and not result.removed
    assert "sha" in result.kind_state[WORKER_COPIES][resource_digest("doc:0")]


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["unsupported", "denied"])
async def test_a_resources_own_answer_after_the_turn_ended_waits_its_interval(
    world, monkeypatch, answer
) -> None:
    # doc:1 has no copy and answers for itself after doc:0 ended the turn.
    _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    world.src = _source(_MANY[:2], mode="selected_refresh", interval_seconds=300)
    detail = _stored(world, {"doc:0": 2000})
    world.worker.refusals = {"doc:0": "reconnect", "doc:1": answer}
    result, _ = await world.turn(detail)
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:1")]
    retry = datetime.fromisoformat(entry["retry_at"]) - datetime.now(UTC)
    assert result.status == "reconnect" and timedelta(seconds=250) < retry <= timedelta(seconds=300)


@pytest.mark.asyncio
@pytest.mark.parametrize(("answer", "upstream"), [("timeout", True), ("denied", False)])
async def test_any_other_answer_after_the_turn_ended_waits_half_the_window(
    world, monkeypatch, answer, upstream
) -> None:
    # Not the resource's word, even where the worker names the upstream on it.
    _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    world.src = _source(_MANY[:2], mode="selected_refresh", interval_seconds=300)
    detail = _stored(world, {"doc:0": 2000})
    world.worker.refusals = {"doc:0": "reconnect", "doc:1": answer}
    world.worker.upstream["doc:1"] = upstream
    result, _ = await world.turn(detail)
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:1")]
    retry = datetime.fromisoformat(entry["retry_at"]) - datetime.now(UTC)
    assert result.status == "reconnect" and timedelta(seconds=1700) < retry <= timedelta(
        seconds=1800
    )


@pytest.mark.asyncio
async def test_an_upstream_denial_beside_a_turn_ending_refusal_retires_nothing(
    world, monkeypatch
) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    detail = _stored(world, dict.fromkeys(_MANY[:2], 2000))
    worker.refusals = {"doc:0": "reconnect", "doc:1": "denied"}
    result, _ = await world.turn(detail)
    assert worker.started == ["doc:0", "doc:1"]
    assert result.status == "reconnect" and not world.retired and not result.removed
    assert "sha" in result.kind_state[WORKER_COPIES][resource_digest("doc:1")]


@pytest.mark.asyncio
async def test_an_upstream_denial_answered_before_a_turn_ending_refusal_retires(
    world, monkeypatch
) -> None:
    # The denial comes first, as it would one request at a time: its copy goes.
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    detail = _stored(world, dict.fromkeys(_MANY[:2], 2000))
    worker.refusals = {"doc:0": "denied", "doc:1": "reconnect"}
    result, _ = await world.turn(detail)
    assert worker.started == ["doc:0", "doc:1"]
    assert world.retired == [_uri("doc:0")] and result.removed == 1
    assert result.status == "reconnect" and not world.listings


@pytest.mark.asyncio
async def test_a_lapsing_copy_goes_when_a_check_in_flight_beside_it_confirms(
    world, monkeypatch
) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_IDS)
    world.stored = {_uri(i) for i in _IDS}
    worker.refusals["doc:one"] = "unsupported"
    result, _ = await world.turn(_lapsed_detail(4000))
    assert worker.most == 2
    assert world.retired == [_uri("doc:one")] and result.note == "copy_unconfirmable"
    assert len(world.listings) == 1


@pytest.mark.asyncio
async def test_a_lapsing_copy_is_kept_when_a_check_beside_it_ends_the_turn(
    world, monkeypatch
) -> None:
    # doc:one answers unsupported after doc:two's check already ended the turn.
    worker = _paced(world, monkeypatch, 2, ids=_IDS, turns={"doc:one": 8, "doc:two": 1})
    world.stored = {_uri(i) for i in _IDS}
    worker.refusals = {"doc:one": "unsupported", "doc:two": "reconnect"}
    result, _ = await world.turn(_lapsed_detail(4000))
    assert worker.most == 2
    assert not world.retired and not world.listings and result.status == "reconnect"


@pytest.mark.asyncio
async def test_an_error_in_one_request_is_raised_once_the_others_finish(world, monkeypatch) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:3], turns={"doc:0": 1, "doc:1": 8})
    detail = _stored(world, dict.fromkeys(_MANY[:3], 2000))
    worker.errors["doc:0"] = RuntimeError("store read failed")
    with pytest.raises(RuntimeError, match="store read failed"):
        await world.turn(detail)
    assert worker.started == ["doc:0", "doc:1"] and worker.finished == ["doc:1"]
    assert worker.inflight == 0 and not world.listings


@pytest.mark.asyncio
async def test_a_stop_after_another_requests_error_is_what_the_turn_raises(
    world, monkeypatch
) -> None:
    # doc:0 fails first; doc:1, still in flight, then sees the pass stopped.
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns={"doc:0": 1, "doc:1": 8})
    worker.errors = {
        "doc:0": RuntimeError("store read failed"),
        "doc:1": pass_context.PassStopped(),
    }
    with pytest.raises(pass_context.PassStopped):
        await world.turn()
    assert worker.inflight == 0 and not world.listings


@pytest.mark.asyncio
async def test_a_cancelled_turn_cancels_its_requests_in_flight(world, monkeypatch) -> None:
    worker = _paced(world, monkeypatch, 2, ids=_MANY[:2], turns=dict.fromkeys(_MANY[:2], 1000))
    turn = asyncio.create_task(world.turn())
    for _ in range(100):  # loop turns enough for both requests to reach the worker
        await asyncio.sleep(0)
    assert worker.inflight == 2
    turn.cancel()
    with pytest.raises(asyncio.CancelledError):
        await turn
    assert worker.cancelled == 2 and worker.inflight == 0 and not world.written


# A refresh on request.

_ASKED = "2000-01-02T03:04:05.000006+00:00"


def _next(result: source_sync.TurnResult) -> dict[str, Any]:
    """The mirror state the next turn reads: what `result` recorded."""
    return dict(result.kind_state)


@pytest.mark.asyncio
async def test_a_waiting_request_makes_every_selected_resource_due_once(world) -> None:
    """Fails when a request leaves a snapshot copy unread (no interval refreshes one),
    when a later turn of the same request reads a resource again, or when another
    request does not read it once more."""
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in _IDS}
    listed = now.isoformat()
    result, _ = await world.turn(_detail(now, listed=listed))
    assert world.worker.calls == []  # a snapshot's copies, confirmed lately: nothing is due
    result, _ = await world.turn(_detail(now, listed=listed), requested=_ASKED)
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert result.complete and result.status == "ok"
    copies = result.kind_state[WORKER_COPIES]
    assert {entry["refreshed_for"] for entry in copies.values()} == {_ASKED}
    world.worker.calls.clear()
    again, _ = await world.turn(_next(result), requested=_ASKED)
    assert world.worker.calls == [] and again.complete
    await world.turn(_next(again), requested="2000-01-02T03:04:06.000000+00:00")
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]


@pytest.mark.asyncio
async def test_a_cut_refresh_goes_on_with_the_resources_it_did_not_reach(world) -> None:
    """Fails when a turn the document bound cuts reads as complete (its end would clear
    the request), or when the next turn reads the resource the first one already read."""
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in _IDS}
    first, _ = await world.turn(_detail(now, listed=now.isoformat()), left=1, requested=_ASKED)
    assert world.worker.calls == [("copy", "doc:one")]
    assert not first.complete and first.cut
    world.worker.calls.clear()
    second, _ = await world.turn(_next(first), left=1, requested=_ASKED)
    assert world.worker.calls == [("copy", "doc:two")]
    assert second.complete
    stamps = {entry["refreshed_for"] for entry in second.kind_state[WORKER_COPIES].values()}
    assert stamps == {_ASKED}


@pytest.mark.asyncio
async def test_a_resource_without_a_copy_keeps_the_request_it_was_read_for(world) -> None:
    """Fails when a resource that waits to be tried again is held back from the
    request's one read, or when the stamp of a resource left without a copy is dropped
    from the state, so the next turn of the same request reads it again."""
    now = datetime.now(UTC)
    world.worker.refusals = {"doc:one": "unsupported"}
    world.stored = {_uri("doc:two")}
    waiting = {
        resource_digest("doc:one"): {"retry_at": (now + timedelta(hours=1)).isoformat()},
        resource_digest("doc:two"): _detail(now)[WORKER_COPIES][resource_digest("doc:two")],
    }
    detail = {WORKER_COPIES: waiting, source_sync_worker._LISTED: now.isoformat()}
    result, _ = await world.turn(detail, requested=_ASKED)
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert set(entry) == {"retry_at", "refreshed_for"} and entry["refreshed_for"] == _ASKED
    world.worker.calls.clear()
    await world.turn(_next(result), requested=_ASKED)
    assert world.worker.calls == []


@pytest.mark.asyncio
async def test_a_resource_denied_during_a_refresh_is_not_read_again_for_it(world) -> None:
    """Fails when the denial that retires a copy also drops the request's stamp: the
    next turn of the same request would ask the upstream for the resource again."""
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals = {"doc:one": "denied"}
    result, _ = await world.turn(_detail(now, listed=now.isoformat()), requested=_ASKED)
    assert world.retired == [_uri("doc:one")]
    entry = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert entry["refreshed_for"] == _ASKED and "sha" not in entry
    world.worker.calls.clear()
    await world.turn(_next(result), requested=_ASKED)
    assert world.worker.calls == []


@pytest.mark.asyncio
async def test_a_refusal_that_ends_the_turn_leaves_the_request_owing_the_resource(world) -> None:
    """Fails when a refusal that ends the turn (no worker answered for the resource)
    stamps it as read for the request: the next turn would skip it, and the first
    complete turn would clear the request with a snapshot copy never read."""
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in _IDS}
    world.worker.refusals = {"doc:one": "unavailable"}
    result, _ = await world.turn(_detail(now, listed=now.isoformat()), requested=_ASKED)
    assert result.status == "unavailable"
    assert "refreshed_for" not in result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    world.worker.refusals.clear()
    world.worker.calls.clear()
    again, _ = await world.turn(_next(result), requested=_ASKED)
    assert ("copy", "doc:one") in world.worker.calls
    assert again.complete and again.status == "ok"
    stamps = {entry["refreshed_for"] for entry in again.kind_state[WORKER_COPIES].values()}
    assert stamps == {_ASKED}


# The sweep after a replaced selection.


def _swept(world: _World, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The mirror lists the stored copies under the source's tag; each listing is counted."""
    listings: list[str] = []

    async def revisions(org, namespace, tag, *, searchable_only=True) -> list[dict[str, str]]:
        assert (org, namespace, tag) == ("org", _MIRROR, f"source-id:{_SOURCE}")
        assert searchable_only is False
        listings.append(tag)
        return [{"source_uri": uri} for uri in sorted(world.stored)]

    monkeypatch.setattr(source_sync_worker.source_store, "source_revisions", revisions)
    return listings


@pytest.mark.asyncio
async def test_a_sweep_retires_only_copies_outside_the_selection(world, monkeypatch) -> None:
    """Fails when the turn after a replacement leaves the copy of a resource the selection
    dropped, retires or reads again the copy of one it kept, leaves an added resource
    unread, keeps the dropped resource's entry, or lists the copies again once the
    generation is recorded."""
    listings = _swept(world, monkeypatch)
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in _IDS}
    world.src = _source(ids=("doc:two", "doc:three"), selection_generation=2)
    world.worker.texts["doc:three"] = "text of doc:three"
    result, _ = await world.turn(_detail(now, listed=now.isoformat()))
    assert world.retired == [_uri("doc:one")] and result.removed == 1
    assert world.worker.calls == [("copy", "doc:three")]
    assert result.kind_state[source_sync_worker._SWEPT] == 2
    kept = result.kind_state[WORKER_COPIES]
    assert set(kept) == {resource_digest("doc:two"), resource_digest("doc:three")}
    assert kept[resource_digest("doc:two")]["copied_at"] == now.isoformat()
    # Recorded, the generation is swept once: the next turn lists nothing.
    await world.turn(_next(result))
    assert len(listings) == 1 and world.retired == [_uri("doc:one")]


@pytest.mark.asyncio
async def test_a_sweep_needs_neither_the_worker_nor_the_directory(world, monkeypatch) -> None:
    """Fails when the sweep waits for a process that serves the worker: the copies of
    removed resources would stay stored while the worker is away."""
    _swept(world, monkeypatch)
    world.stored = {_uri(i) for i in _IDS}
    world.src = _source(ids=("doc:two",), selection_generation=2)
    world.directory = None
    result, _ = await world.turn(_detail(datetime.now(UTC) - timedelta(seconds=2000)))
    assert world.retired == [_uri("doc:one")] and not world.worker.calls
    assert result.status == "unavailable"
    assert result.kind_state[source_sync_worker._SWEPT] == 2


@pytest.mark.asyncio
async def test_a_cut_sweep_records_nothing_and_goes_on(world, monkeypatch) -> None:
    """Fails when a sweep the pass bound cuts records its generation, so the copies it did
    not reach stay stored for good, or when it spends the document bound."""
    listings = _swept(world, monkeypatch)
    now = datetime.now(UTC)
    world.stored = {_uri(i) for i in ("doc:one", "doc:two", "doc:four", "doc:five")}
    world.src = _source(ids=("doc:two",), selection_generation=3)
    # Out of time once the first copy is retired.
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: bool(world.retired))
    detail = _detail(now, listed=now.isoformat()) | {source_sync_worker._SWEPT: 2}
    result, run = await world.turn(detail)
    assert len(world.retired) == 1 and result.removed == 1
    assert source_sync.TurnMark.PASS_BOUND in result.marks and not result.complete
    assert source_sync_worker._SWEPT not in result.kind_state
    assert run.left == 40
    # The state keeps the generation swept before; the next turn lists again and ends it.
    monkeypatch.setattr(PassBudget, "exhausted", lambda self: False)
    again, _ = await world.turn(detail | _next(result))
    assert sorted(world.retired) == sorted(_uri(i) for i in ("doc:one", "doc:four", "doc:five"))
    assert again.kind_state[source_sync_worker._SWEPT] == 3 and len(listings) == 2
    assert world.stored == {_uri("doc:two")}


@pytest.mark.asyncio
async def test_a_sweep_stops_when_the_registration_changed(world, monkeypatch) -> None:
    """Fails when a turn that read a selection another replacement has since replaced
    retires a copy: the newer selection may hold that resource."""
    _swept(world, monkeypatch)
    world.stored = {_uri(i) for i in _IDS}
    read = _source(ids=("doc:two",), selection_generation=2)
    world.src = _source(ids=_IDS, selection_generation=3)
    started = time.monotonic()
    run = source_sync.Pass(PassBudget(started, started + 60), 40)
    result = source_sync.TurnResult(mirror=_MIRROR)
    with pytest.raises(source_sync.SourceGone):
        await source_sync_worker._sync_copies(read, {}, run, result)
    assert not world.retired and source_sync_worker._SWEPT not in result.kind_state


@pytest.mark.asyncio
async def test_a_first_generation_is_never_swept(world, monkeypatch) -> None:
    """Fails when a registration whose selection was never replaced lists its copies: every
    turn of every source would pay a read it has no use for."""
    listings = _swept(world, monkeypatch)
    world.stored = {_uri(i) for i in _IDS}
    result, _ = await world.turn()
    assert not listings and not world.retired
    assert source_sync_worker._SWEPT not in result.kind_state


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["snapshot", "selected_refresh"])
async def test_a_quiet_turn_sends_the_stated_number_of_requests(world, mode) -> None:
    """Fails when the turn at which every stored copy of a registered worker source (two
    resources) is due and unchanged sends more or fewer requests than
    tests/unit/source_quiet_turns.py and the page state: an access check a copy for
    `snapshot`, a watch call and a refresh a copy for `selected_refresh`."""
    from tests.unit.source_quiet_turns import by_name

    if mode == "selected_refresh":
        world.src = _source(mode=mode, interval_seconds=600)
    world.stored = {_uri(i) for i in _IDS}
    due = datetime.now(UTC) - timedelta(seconds=2000)
    result, run = await world.turn(_detail(due))
    asked = "check" if mode == "snapshot" else "copy"
    assert [op for op, _ in world.worker.calls] == [asked, asked]
    assert (result.status, result.changed, result.removed) == ("ok", 0, 0)
    assert not world.written and not world.retired
    # A `selected_refresh` turn also asks once which resources the server named as changed.
    assert len(world.worker.watches) == (mode == "selected_refresh")
    assert len(world.worker.calls) + len(world.worker.watches) == by_name(mode).requests


# Change notices: a hint to read a resource early, and evidence of nothing.

_OTHER = UUID(int=6)


def _refreshed(ids: tuple[str, ...] = _IDS, **fields: Any) -> Any:
    """A `selected_refresh` registration that reads each resource once a day."""
    return _source(ids, **({"mode": "selected_refresh", "interval_seconds": 86400} | fields))


def _fresh(world: _World, ids: tuple[str, ...] = _IDS, age_s: int = 60) -> dict[str, Any]:
    """Every resource stored, copied and confirmed `age_s` seconds ago, and listed so: on
    its intervals alone the turn has nothing to do."""
    at = datetime.now(UTC) - timedelta(seconds=age_s)
    world.stored |= {_uri(i) for i in ids}
    entries = {
        resource_digest(i): {
            "sha": _sha(f"text of {i}"),
            "copied_at": at.isoformat(),
            "verified_at": at.isoformat(),
        }
        for i in ids
    }
    return {WORKER_COPIES: entries, source_sync_worker._LISTED: at.isoformat()}


@pytest.mark.asyncio
async def test_a_noticed_resource_is_refreshed_before_its_interval(world) -> None:
    """Fails when the copy the server named is not read for its content in that turn, or
    when a copy it did not name is read or checked."""
    world.src = _refreshed()
    detail = _fresh(world)
    world.worker.changed[_SOURCE] = ("doc:two",)
    world.worker.texts["doc:two"] = "new text"
    result, run = await world.turn(detail)
    [asked] = world.worker.watches
    assert (asked["source_id"], asked["selection_generation"], asked["ids"]) == (_SOURCE, 1, _IDS)
    assert world.worker.calls == [("copy", "doc:two")]
    assert [w["text"] for w in world.written] == ["new text"]
    assert (result.status, result.changed, run.left) == ("ok", 1, 39)
    # Without a notice the same state is a turn that sends no read at all.
    world.worker.calls.clear()
    await world.turn(_fresh(world))
    assert world.worker.calls == [] and len(world.worker.watches) == 2


@pytest.mark.asyncio
async def test_two_sources_on_one_connection_each_refresh_their_own_resource(world) -> None:
    """Fails when a notice heard for one registration makes a resource of another due:
    both select the same two resources through the same account, and each is asked
    under its own source id."""
    world.src = _refreshed()
    other = dataclasses.replace(world.src, name="runbook", source_id=str(_OTHER))
    world.also["runbook"] = other
    world.worker.sources.add(_OTHER)
    world.stored = {resource_uri(str(_OTHER), i) for i in _IDS}
    world.worker.changed = {_SOURCE: ("doc:one",), _OTHER: ("doc:two",)}
    await world.turn(_fresh(world))
    assert world.worker.calls == [("copy", "doc:one")]
    await world.turn(_fresh(world), src=other)
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert [w["source_id"] for w in world.worker.watches] == [_SOURCE, _OTHER]


@pytest.mark.asyncio
async def test_a_notice_for_an_unchanged_resource_writes_nothing(world) -> None:
    """Fails when a hinted read whose digest is the stored one writes the document again
    (which would embed it again): the read happens, and nothing is written."""
    world.src = _refreshed()
    detail = _fresh(world)
    world.worker.changed[_SOURCE] = ("doc:one",)
    result, _ = await world.turn(detail)
    assert world.worker.calls == [("copy", "doc:one")]
    assert not world.written and (result.changed, result.skipped) == (0, 0)
    kept = result.kind_state[WORKER_COPIES][resource_digest("doc:one")]
    assert kept["sha"] == _sha("text of doc:one")


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", ["bound", "timeout"])
async def test_a_notice_never_retires_a_copy_or_renews_a_confirmation(world, cut) -> None:
    """Fails when a notice whose read the document bound holds back, or whose read times
    out, retires the copy, moves its `verified_at` or `copied_at`, or records a listing:
    only a read's own answer does what a read's answer does."""
    world.src = _refreshed()
    detail = _fresh(world)
    before = {k: dict(v) for k, v in detail[WORKER_COPIES].items()}
    world.worker.changed[_SOURCE] = _IDS
    if cut == "timeout":
        world.worker.refusals = dict.fromkeys(_IDS, "timeout")
    result, _ = await world.turn(detail, left=0 if cut == "bound" else 40)
    assert len(world.worker.watches) == 1
    assert world.worker.calls == ([] if cut == "bound" else [("copy", i) for i in _IDS])
    assert not world.retired and not world.written and not world.listings
    assert result.kind_state[WORKER_COPIES] == before
    assert result.kind_state[source_sync_worker._LISTED] == detail[source_sync_worker._LISTED]
    assert world.stored == {_uri(i) for i in _IDS} and HINTED_AT not in result.kind_state


@pytest.mark.asyncio
async def test_an_id_outside_the_selection_is_ignored(world) -> None:
    """Fails when an id the registration did not select is read, or stops the selected
    one beside it from being read."""
    world.src = _refreshed()
    detail = _fresh(world)
    world.worker.texts["doc:elsewhere"] = "never selected"
    world.worker.changed[_SOURCE] = ("doc:elsewhere", "doc:one")
    result, _ = await world.turn(detail)
    assert world.worker.calls == [("copy", "doc:one")]
    assert set(result.kind_state[WORKER_COPIES]) == {resource_digest(i) for i in _IDS}


@pytest.mark.asyncio
async def test_a_list_change_notice_changes_nothing(world) -> None:
    """Fails when a server saying its resource list changed makes anything due, adds a
    resource or stores anything: a registration's selection is fixed."""
    world.src = _refreshed()
    detail = _fresh(world)
    world.worker.list_changed = True
    result, run = await world.turn(detail)
    assert len(world.worker.watches) == 1 and world.worker.calls == []
    assert not world.written and not world.retired and not world.listings and run.left == 40
    assert result.kind_state == {
        WORKER_COPIES: detail[WORKER_COPIES],
        source_sync_worker._LISTED: detail[source_sync_worker._LISTED],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "silence",
    ["not_watching", "overloaded", "denied", "reconnect", "unsupported", "timeout", "unavailable"],
)
async def test_without_a_watch_the_interval_refresh_still_runs(world, silence) -> None:
    """Fails when a worker that does not watch, or a refused watch call, fails the turn,
    makes a copy due that its interval does not, or stops the copy whose interval passed
    from being read."""
    world.src = _refreshed(interval_seconds=600)
    detail = _fresh(world)
    late = datetime.now(UTC) - timedelta(seconds=700)
    detail[WORKER_COPIES][resource_digest("doc:one")]["copied_at"] = late.isoformat()
    world.worker.changed[_SOURCE] = ("doc:two",)
    if silence == "not_watching":
        world.worker.watching = False
    else:
        world.worker.watch_refusal = silence
    result, _ = await world.turn(detail)
    assert len(world.worker.watches) == 1
    assert world.worker.calls == [("copy", "doc:one")]
    assert result.status == "ok" and result.complete and HINTED_AT not in result.kind_state


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("interval", "lease"),
    [(7200, None), (3600, None), (3599, 3600), (1800, 3600), (60, 120)],
)
async def test_an_interval_of_an_hour_or_more_sends_no_watch_and_still_refreshes(
    world, monkeypatch, interval, lease
) -> None:
    """Fails when the lease is not twice the pass interval, when it passes the hour the
    source worker takes at most, when a pass interval of that hour or more sends a watch
    call (no lease outlasts it, so the worker has forgotten the source by the next pass
    and the call could answer no notice), or when such an interval stops the interval
    refresh."""
    monkeypatch.setattr(settings, "knowledge_source_sync_interval_seconds", interval)
    world.src = _refreshed(interval_seconds=600)
    detail = _fresh(world, age_s=700)
    await world.turn(detail)
    sent = [asked["lease_seconds"] for asked in world.worker.watches]
    assert sent == ([] if lease is None else [lease])
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]


@pytest.mark.asyncio
async def test_a_watch_call_that_times_out_after_the_worker_answered_loses_those_hints_only(
    world,
) -> None:
    """Fails when hints lost with a call that timed out after the worker answered (it
    forgets what it answered) fail the turn, are read from anywhere else, or cost the
    resource its interval refresh."""
    world.src = _refreshed(interval_seconds=600)
    world.worker.changed[_SOURCE] = ("doc:one",)
    world.worker.watch_refusal = "timeout"
    result, _ = await world.turn(_fresh(world))
    assert result.status == "ok" and world.worker.calls == []
    # The next pass's answer is empty: the worker dropped the notice with its answer.
    world.worker.watch_refusal = ""
    result, _ = await world.turn(_fresh(world))
    assert world.worker.calls == [] and HINTED_AT not in result.kind_state
    await world.turn(_fresh(world, age_s=700))
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {"mode": "selected_refresh", "interval_seconds": 600, "paused": True},
        {"mode": "snapshot"},
        {"mode": "live"},
    ],
)
async def test_a_paused_source_is_not_watched(world, fields) -> None:
    """Fails when a paused registration or one read live is given a turn (neither keeps a
    copy a pass syncs), or when a `snapshot`, which is read once, sends a watch call."""
    world.src = _source(**fields)
    detail = _fresh(world, age_s=2000)
    world.worker.changed[_SOURCE] = _IDS
    takes_a_turn = source_sync._mirrored(world.src)
    assert takes_a_turn is (fields == {"mode": "snapshot"})
    if takes_a_turn:
        await world.turn(detail)
        assert world.worker.calls == [("check", "doc:one"), ("check", "doc:two")]
    assert world.worker.watches == []


@pytest.mark.asyncio
@pytest.mark.parametrize("lost", ["approval", "revoked", "standing", "directory", "routes"])
@pytest.mark.parametrize("due", [True, False])
async def test_a_watch_is_sent_only_under_current_authority(world, ending, lost, due) -> None:
    """Fails when a turn whose approval, account or owner's standing no longer holds
    sends a watch call, or ends otherwise than it does without the watch: a quiet turn
    reads nothing and ends ok, and one with a copy due ends as that loss ends it."""
    world.src = _refreshed(interval_seconds=600)
    detail = _fresh(world, age_s=2000 if due else 60)
    world.worker.changed[_SOURCE] = _IDS
    if lost == "approval":
        world.approval = 8
    elif lost == "revoked":
        world.account_active = False
    elif lost == "standing":
        world.role = Role.VIEWER
    elif lost == "directory":
        world.directory = None
    else:
        world.permitted = False
    if due and lost == "approval":
        with pytest.raises(source_sync.SourceGone):
            await world.turn(detail)
        assert ("state", "handbook", {"status": "owner_inactive"}) in ending
    else:
        result, _ = await world.turn(detail)
        ended = "owner_unavailable" if lost in ("revoked", "standing") else "unavailable"
        assert result.status == ((ended if lost != "approval" else "ok") if due else "ok")
        assert ending == []
    assert world.worker.watches == [] and world.worker.calls == []
    assert not world.retired and not world.listings


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["timeout", "unavailable"])
async def test_a_worker_that_timed_out_is_asked_once_a_pass(world, reason) -> None:
    """Fails when a worker that gave a watch call no answer (Loom's deadline passed, or
    the connection failed) is sent another by a later turn of the same pass (a worker
    that hangs would cost the pass one deadline a source), when the next pass does not
    ask it again, or when a refusal the worker answered at once stops the pass asking."""
    world.src = _refreshed()
    world.worker.watch_refusal = reason
    world.worker.watch_unanswered = True
    _, run = await world.turn(_fresh(world))
    assert run.unwatched == {_WORKER}
    await world.turn(_fresh(world), run=run)
    assert len(world.worker.watches) == 1
    _, later = await world.turn(_fresh(world))
    assert len(world.worker.watches) == 2 and later.unwatched == {_WORKER}
    # `overloaded` is the worker's own answer, at once: every turn of the pass still asks.
    world.worker.watch_refusal = "overloaded"
    world.worker.watch_unanswered = False
    _, busy = await world.turn(_fresh(world))
    await world.turn(_fresh(world), run=busy)
    assert len(world.worker.watches) == 4 and busy.unwatched == set()


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["timeout", "unavailable"])
async def test_one_accounts_unreachable_server_leaves_the_pass_asking_the_worker(
    world, reason
) -> None:
    """Fails when a `timeout` or `unavailable` the worker answered, which most often names
    one account's server and not the worker, stops the pass asking that worker for a
    later source: the other registration's notice would then wait for its interval."""
    world.src = _refreshed()
    other = dataclasses.replace(world.src, name="runbook", source_id=str(_OTHER))
    world.also["runbook"] = other
    world.worker.sources.add(_OTHER)
    world.stored = {resource_uri(str(_OTHER), i) for i in _IDS}
    world.worker.changed[_OTHER] = ("doc:two",)
    world.worker.watch_refusal = reason
    result, run = await world.turn(_fresh(world))
    assert result.status == "ok" and run.unwatched == set()
    # The other registration's server answers: the same pass asks, and reads its notice.
    world.worker.watch_refusal = ""
    await world.turn(_fresh(world), run=run, src=other)
    assert [asked["source_id"] for asked in world.worker.watches] == [_SOURCE, _OTHER]
    assert world.worker.calls == [("copy", "doc:two")]


@pytest.mark.asyncio
async def test_the_hint_time_is_set_only_when_a_noticed_resource_was_read(world) -> None:
    """Fails when the time is recorded for a notice whose read the bound held back or the
    worker did not answer, for a turn that read a copy on its interval alone, or is not
    the time the turn asked for the notices."""
    world.src = _refreshed(interval_seconds=600)
    # Read on its interval, with no notice: no time.
    result, _ = await world.turn(_fresh(world, age_s=700))
    assert world.worker.calls == [("copy", "doc:one"), ("copy", "doc:two")]
    assert HINTED_AT not in result.kind_state
    # Named, and the bound holds the read back: no time.
    world.worker.changed[_SOURCE] = ("doc:one",)
    result, _ = await world.turn(_fresh(world), left=0)
    assert HINTED_AT not in result.kind_state
    # Named and read: the time the turn asked, to the second, as the state's other times.
    world.worker.changed[_SOURCE] = ("doc:one",)
    before = datetime.now(UTC).replace(microsecond=0)
    result, _ = await world.turn(_fresh(world))
    at = datetime.fromisoformat(result.kind_state[HINTED_AT])
    assert before <= at <= datetime.now(UTC) and at.microsecond == 0


@pytest.mark.asyncio
async def test_the_namespace_row_keeps_the_hint_time_until_a_turn_records_a_later_one(
    monkeypatch,
) -> None:
    """Fails when a turn with no hinted read drops the stored time from the namespace's
    row, when a turn with one does not replace it there and record it under the mirror,
    when the namespace's row gains anything else of a turn's bookkeeping, or when a row
    written without the key (as a build without it writes one) is given a time."""
    writes: dict[tuple[str, str], dict[str, Any]] = {}

    async def write_state(org, namespace, key, *, source_id, state_value, detail) -> None:
        writes[(namespace, key)] = detail

    monkeypatch.setattr(source_sync.store, "write_state", write_state)
    src = _refreshed()
    first, later = "2026-01-01T00:05:00+00:00", "2026-01-01T00:20:00+00:00"
    stored = {"detail": json.dumps({"status": "ok", "last_synced_at": first, HINTED_AT: first})}
    quiet = source_sync.TurnResult(mirror=_MIRROR, kind_state={WORKER_COPIES: {}})
    await source_sync._write_mirrored_state(src, {}, quiet, stored, {})
    row = writes[("team", "handbook")]
    assert row[HINTED_AT] == first and set(row) == {"last_synced_at", "status", HINTED_AT}

    hinted = source_sync.TurnResult(mirror=_MIRROR, kind_state={HINTED_AT: later})
    await source_sync._write_mirrored_state(src, {}, hinted, stored, {})
    assert writes[("team", "handbook")][HINTED_AT] == later
    assert writes[(_MIRROR, str(_SOURCE))][HINTED_AT] == later

    without = {"detail": json.dumps({"status": "ok", "last_synced_at": first})}
    await source_sync._write_mirrored_state(src, {}, quiet, without, {})
    assert set(writes[("team", "handbook")]) == {"last_synced_at", "status"}


class _Companion(_PacedWorker):
    """A worker whose server names every selected id of every registration on every
    call; its watch calls count among the requests in flight."""

    async def watch(self, account: Any, *, require_current: Any, **asked: Any) -> WorkerWatch:
        self.inflight += 1
        self.most = max(self.most, self.inflight)
        try:
            await asyncio.sleep(0)
            self.changed[asked["source_id"]] = asked["ids"]
            return await super().watch(account, require_current=require_current, **asked)
        finally:
            self.inflight -= 1


def _a_pass_later(state: dict[str, Any], seconds: int) -> dict[str, Any]:
    """The mirror state a turn `seconds` later reads: every recorded time that much older."""

    def older(raw: str) -> str:
        return (datetime.fromisoformat(raw) - timedelta(seconds=seconds)).isoformat()

    entries = {
        digest: {k: v if k in ("sha", "refreshed_for") else older(v) for k, v in entry.items()}
        for digest, entry in state[WORKER_COPIES].items()
    }
    listed = state[source_sync_worker._LISTED]
    return {WORKER_COPIES: entries, source_sync_worker._LISTED: older(listed) if listed else ""}


@pytest.mark.asyncio
async def test_a_companion_that_says_everything_changed(world, monkeypatch) -> None:
    """A source worker that names every selected id on every pass, for 240 resources
    over ten passes a sync interval apart. Fails when a pass reads more documents than
    its bound, when more requests are in flight at the worker than the copy concurrency,
    when the other source of the pass gets no turn, when a copy is retired or left
    unconfirmed past the stale window, or when the listing stops following the oldest
    confirmation."""
    ids = tuple(f"doc:{n}" for n in range(240))
    bound, concurrency, interval = 40, 4, 900
    monkeypatch.setattr(settings, "knowledge_source_worker_copy_concurrency", concurrency)
    world.src = _refreshed(ids)
    other = dataclasses.replace(_refreshed(), name="runbook", source_id=str(_OTHER))
    world.also["runbook"] = other
    worker = world.worker = _Companion(ids + _IDS)
    worker.sources.add(_OTHER)
    state = _fresh(world, ids)
    world.stored |= {resource_uri(str(_OTHER), i) for i in _IDS}
    other_state = _fresh(world, ())
    other_state[WORKER_COPIES] = _fresh(world)[WORKER_COPIES]
    world.stored -= {_uri(i) for i in _IDS}
    stale = timedelta(seconds=settings.knowledge_source_acl_stale_seconds)
    for _ in range(10):
        worker.calls.clear()
        worker.watches.clear()
        started = time.monotonic()
        run = source_sync.Pass(PassBudget(started, started + 60), bound)
        result, _ = await world.turn(state, run=run)
        mine, _ = await world.turn(other_state, run=run, src=other)
        read = [resource for op, resource in worker.calls if op == "copy"]
        # Every copy is named, so the bound is what cuts the reads, at exactly its size.
        assert len(read) == bound and run.left == 0
        assert worker.most <= concurrency
        # The other source's turn ran in the same pass, and its notices were asked for.
        assert mine.status == "ok"
        assert [asked["source_id"] for asked in worker.watches] == [_SOURCE, _OTHER]
        assert result.status == "ok" and not world.retired
        entries = result.kind_state[WORKER_COPIES]
        now = datetime.now(UTC)
        confirmed = [datetime.fromisoformat(e["verified_at"]) for e in entries.values()]
        assert len(confirmed) == len(ids) and all(now - at < stale for at in confirmed)
        assert result.kind_state[source_sync_worker._LISTED] == min(confirmed).isoformat()
        state = _a_pass_later(result.kind_state, interval)
        other_state = _a_pass_later(mine.kind_state, interval)
    assert world.stored >= {_uri(i) for i in ids}
