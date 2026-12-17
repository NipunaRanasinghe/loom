"""knowledge.restore brings back what a delete retired, and nothing an erasure reached."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import anyio
import anyio.lowlevel
import pytest

from server.core import pg, shielded
from server.core.errors import BackendUnavailableError, PreconditionFailedError, ValidationError
from server.erasure.app.ledger_reads import LEDGER_CLOCK_MARGIN_S
from server.knowledge.api.models_knowledge import KnowledgeRestoreInput
from server.knowledge.app import document_state, restore
from server.knowledge.domain.removals import Removal
from server.knowledge.store import deletions
from server.knowledge.store.documents import DocumentRow
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

# The clock the handler reads (patched in `_World`): written three days before it,
# deleted one day before it, inside the restore window.
_NOW = datetime(2030, 6, 1, 12, 0, 0)
_WRITTEN = _NOW - timedelta(days=3)
_AT = _NOW - timedelta(days=1)


def _doc(**over: Any) -> DocumentRow:
    fields: dict[str, Any] = {
        "org": "acme",
        "namespace": "team",
        "source_uri": "doc://a",
        "doc_id": "d1",
        "content": "text",
        "version": 7,
        "superseded_at": _AT,
        "ingested_at": _WRITTEN,
        "revision": 3,
        "user_id": "u1",
        "blob_path": "sha",
        "blob_size": 4,
        "blob_content_type": "text/plain",
        "original_filename": "a.txt",
    }
    return DocumentRow(**{**fields, **over})


# The audit rows' read, as `_World` replaces it.
_REMOVAL_EVENTS = document_state.removal_events

# A namespace list, as the saga reads it: from its scope.
_LIST = [{"scope_type": "namespace_list", "scope_value": json.dumps({"namespaces": ["team"]})}]


class _World:
    def __init__(self, monkeypatch: pytest.MonkeyPatch, doc: DocumentRow | None) -> None:
        self.reads = [doc]
        self.inserted: list[dict[str, Any]] = []
        self.unretired: list[tuple[list[int], datetime]] = []
        self.retired: list[int] = [41]
        self.live: list[int] = []
        self.ledger_reads = 0
        self.ledger_rows: list[dict[str, Any]] = [
            {"scope_type": "namespace", "scope_value": "team"}
        ]
        self.ledger_args: tuple[str, int, int] | None = None
        self.erasure_after: int | None = None
        self.retired_again: list[tuple[int, datetime]] = []
        self.deleted_rows: list[int] = []
        # Raised by the first insert, the restored row's, once.
        self.insert_error: BaseException | None = None
        self.erased_chunks = False
        self.erasure = False
        self.original: object | None = object()
        self.held = True
        self.over: list[int] = []  # the version each write was made over
        self.dropped_commits: list[int] = []  # Postgres commits an erased undo took back
        self.undo_error: BaseException | None = None  # raised by the second insert
        # The audit rows: a restore's record (strict) and the row of a call that restored
        # nothing (best effort), and the order of the record and the first write.
        self.records: list[dict[str, Any]] = []
        self.notes: list[dict[str, Any]] = []
        self.record_error: BaseException | None = None
        self.order: list[str] = []
        # The address's removed and purged records, per read (the last one repeats).
        self.removal_reads: list[list[Removal]] = [[]]
        self.removal_calls = 0
        # The address's newest delete or move row since its tombstone, and the namespaces
        # the caller reads.
        self.events: dict[str, Any] = {}
        self.readable: set[str] = set()
        w = self

        async def emit_strict(
            event_type: str, *_a: Any, subject: dict[str, Any], **_k: Any
        ) -> None:
            assert event_type == "knowledge.restore"
            if w.record_error is not None:
                raise w.record_error
            w.records.append(subject)
            w.order.append("record")

        async def emit(event_type: str, *_a: Any, subject: dict[str, Any], **_k: Any) -> None:
            assert event_type == "knowledge.restore"
            w.notes.append(subject)

        async def get_one(*_a: Any, **_k: Any) -> DocumentRow | None:
            return w.reads[0] if len(w.reads) == 1 else w.reads.pop(0)

        async def insert_one(row: dict[str, Any], *, over: int, **_: Any) -> None:
            if w.insert_error is not None:
                error, w.insert_error = w.insert_error, None
                raise error
            w.inserted.append(row)
            w.over.append(over)
            if len(w.inserted) == 2 and w.undo_error is not None:
                raise w.undo_error

        async def retired_by_delete(*_a: Any) -> list[int]:
            return w.retired

        async def live_versions(*_a: Any) -> list[int]:
            return w.live

        async def erased_chunks(*_a: Any) -> bool:
            return w.erased_chunks

        async def unfinished_reaching(
            org: str, _ns: str, user_id: str | None, since_s: int, margin_s: int
        ) -> list[dict[str, Any]]:
            await asyncio.sleep(0)  # a real read yields to the loop, where a cancellation lands
            w.ledger_reads += 1
            w.ledger_args = (org, since_s, margin_s)
            late = w.erasure_after is not None and w.ledger_reads > w.erasure_after
            rows = w.ledger_rows if w.erasure or late else []
            # As the statement does: a user scope only of `user_id`, unless it is None.
            return [
                r
                for r in rows
                if r["scope_type"] != "user_id" or user_id is None or r["scope_value"] == user_id
            ]

        async def mark_doc_superseded(*_a: Any, only_version: int, when: datetime) -> None:
            w.retired_again.append((only_version, when))

        async def delete_row(_o: str, _n: str, _u: str, version: int) -> None:
            w.deleted_rows.append(version)

        async def drop_committed(_o: str, _n: str, _u: str, version: int) -> None:
            w.dropped_commits.append(version)

        async def unretire(_o: str, _n: str, _u: str, vs: list[int], at: datetime) -> None:
            w.unretired.append((vs, at))
            w.order.append("unretire")

        async def locate(*_a: Any) -> object | None:
            return w.original

        async def count_active(*_a: Any) -> int:
            # Live when this call unretired them, or as a cut-off restore left them.
            return 5 if w.unretired or (w.live and not w.retired_again) else 0

        @contextlib.asynccontextmanager
        async def claim(*_a: Any) -> AsyncIterator[bool]:
            yield w.held

        async def removed_records_of(_o: str, _n: str, uris: list[str]) -> dict[str, list[Removal]]:
            w.removal_calls += 1
            reads = w.removal_reads
            records = reads[0] if len(reads) == 1 else reads.pop(0)
            return {uris[0]: records} if records else {}

        monkeypatch.setattr(restore.documents_repo, "get_one", get_one)
        monkeypatch.setattr(restore.documents_repo, "insert_one", insert_one)
        monkeypatch.setattr(restore.restore_repo, "retired_by_delete", retired_by_delete)
        monkeypatch.setattr(restore.restore_repo, "erased_chunks", erased_chunks)
        monkeypatch.setattr(restore.restore_repo, "live_versions", live_versions)
        monkeypatch.setattr(restore.ledger_reads, "unfinished_reaching", unfinished_reaching)
        monkeypatch.setattr(restore, "naive_utc_now", lambda: _NOW)
        monkeypatch.setattr(restore.restore_repo, "unretire", unretire)
        monkeypatch.setattr(restore.blobs, "locate", locate)
        monkeypatch.setattr(restore.chunks_repo, "count_active_for_doc", count_active)
        monkeypatch.setattr(restore.chunks_repo, "mark_doc_superseded", mark_doc_superseded)
        monkeypatch.setattr(restore.restore_repo, "delete_row", delete_row)
        monkeypatch.setattr(restore.documents_repo, "drop_committed", drop_committed)
        monkeypatch.setattr("server.knowledge.app.source_claims.claim_source", claim)
        monkeypatch.setattr(restore.audit, "emit_strict", emit_strict)
        monkeypatch.setattr(restore.audit, "emit", emit)
        monkeypatch.setattr(restore.document_removals, "removed_records_of", removed_records_of)

        async def removal_events(*_a: Any) -> dict[str, Any]:
            return w.events

        async def row_in_scope(_org: str, namespace: str, *_a: Any, **_k: Any) -> bool:
            return namespace in w.readable

        monkeypatch.setattr("server.knowledge.app.document_state.removal_events", removal_events)
        monkeypatch.setattr(restore, "row_in_scope", row_in_scope)


def _restore(**over: Any) -> Any:
    body = {"org": "acme", "namespace": "team", "source_uri": "doc://a", **over}
    return asyncio.run(restore.handle_knowledge_restore(KnowledgeRestoreInput(**body)))


def test_a_deleted_document_and_its_chunks_come_back(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc())
    out = _restore()
    assert (out.restored, out.chunks_restored, out.original) == (True, 5, "kept")
    assert (out.doc_id, out.revision) == ("d1", 3)
    assert w.unretired == [([41], _AT)]
    (row,) = w.inserted
    assert row["superseded_at"] is None and row["version"] > 7
    assert (row["doc_id"], row["revision"], row["blob_path"]) == ("d1", 3, "sha")
    assert w.over == [7]  # over the version read under the claim: a commit's precondition
    # The record holds when the document was deleted and the version written, and it is
    # the call's one audit row, written before the retirement rows are removed.
    assert w.records == [
        {
            "org": "acme",
            "namespace": "team",
            "source_uri": "doc://a",
            "revision": 3,
            "deleted_at": _AT.replace(tzinfo=UTC).isoformat(),
            "restored_version": row["version"],
        }
    ]
    assert w.order == ["record", "unretire"] and w.notes == []


def test_a_record_that_cannot_be_written_restores_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a restore whose record was not written removes the delete's retirement
    rows: the interval the document was deleted for would then read as live."""
    w = _World(monkeypatch, _doc())
    w.record_error = RuntimeError("the audit insert failed")
    with pytest.raises(BackendUnavailableError) as refused:
        _restore()
    assert "call knowledge.restore again" in str(refused.value)
    assert (w.unretired, w.inserted, w.records) == ([], [], [])


def test_a_call_that_restores_nothing_leaves_one_row(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, None)
    out = _restore(if_revision=2)
    assert (out.restored, out.reason) == (False, "not_found")
    assert w.records == [] and w.notes == [
        {
            "org": "acme",
            "namespace": "team",
            "source_uri": "doc://a",
            "if_revision": 2,
            "restored": False,
            "reason": "not_found",
        }
    ]


def test_a_document_never_written_is_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, None)
    out = _restore()
    assert (out.restored, out.reason) == (False, "not_found")
    assert not w.inserted and not w.unretired


def test_a_live_document_is_named_and_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc(superseded_at=None, doc_id="d2", revision=4))
    out = _restore()
    assert (out.restored, out.reason, out.doc_id, out.revision) == (False, "live", "d2", 4)
    assert not w.inserted


def test_another_revision_than_the_precondition_is_left_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc())
    out = _restore(if_revision=2)
    assert (out.restored, out.reason, out.revision) == (False, "revision_mismatch", 3)
    assert not w.inserted and not w.unretired
    assert _restore(if_revision=3).restored


@pytest.mark.parametrize("by", ["chunks", "request"])
def test_what_an_erasure_reached_stays_retired(monkeypatch: pytest.MonkeyPatch, by: str) -> None:
    w = _World(monkeypatch, _doc())
    if by == "chunks":
        w.erased_chunks = True
    else:
        w.erasure = True
    out = _restore()
    assert (out.restored, out.reason) == (False, "not_restorable")
    assert not w.inserted and not w.unretired


def test_a_swept_original_is_reported_and_not_named(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc())
    w.original = None
    out = _restore()
    assert (out.restored, out.original) == (True, "gone")
    (row,) = w.inserted
    assert (row["blob_path"], row["blob_size"], row["original_filename"]) == ("", 0, "")


def test_a_document_whose_original_an_erasure_erased_is_not_restorable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc(blob_erased_at=_AT))
    assert _restore().reason == "not_restorable"
    assert not w.inserted and not w.unretired


def test_a_restore_that_failed_after_its_chunks_is_finished(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc())
    w.retired, w.live = [], [41]
    out = _restore()
    assert (out.restored, out.chunks_restored) == (True, 5)
    assert not w.unretired and len(w.inserted) == 1


def test_what_no_delete_retired_is_not_restorable(monkeypatch: pytest.MonkeyPatch) -> None:
    """No chunks of the revision listed at the row's time: an erasure that superseded the
    row in place, a document with no chunks, or a retirement that was not a delete."""
    w = _World(monkeypatch, _doc())
    w.retired = []
    out = _restore()
    assert (out.restored, out.reason) == (False, "not_restorable")
    assert not w.inserted and not w.unretired


def test_a_document_without_an_original_comes_back(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc(blob_path="", blob_size=0))
    out = _restore()
    assert (out.restored, out.original) == (True, "none")
    assert len(w.inserted) == 1


def test_a_document_that_changed_under_the_claim_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc())
    w.reads = [_doc(), _doc(version=8)]
    with pytest.raises(PreconditionFailedError):
        _restore()
    assert not w.inserted and not w.unretired


def test_a_held_source_is_refused_as_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc())
    w.held = False
    with pytest.raises(BackendUnavailableError):
        _restore()
    assert not w.inserted


def test_a_moved_document_is_not_restored_and_says_where_it_went(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a restore brings back a document a move took to another namespace: it
    would then be live in both places."""
    from server.knowledge.app.document_state import RemovalEvent

    w = _World(monkeypatch, _doc())
    moved = RemovalEvent("knowledge.move", "human:ana", _AT.replace(tzinfo=UTC), "col-q3")
    w.events, w.readable = {"doc://a": moved}, {"col-q3"}
    out = _restore()
    assert (out.restored, out.reason, out.moved_to, out.doc_id) == (False, "moved", "col-q3", "d1")
    assert (w.inserted, w.unretired, w.records) == ([], [], [])
    assert w.notes[-1]["reason"] == "moved"
    # A place the caller cannot read is not named.
    w.readable = set()
    assert (_restore().reason, _restore().moved_to) == ("moved", "")
    # A delete's row restores.
    w.events = {"doc://a": moved._replace(event_type="knowledge.delete", moved_to="")}
    assert _restore().restored


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
def test_a_delete_that_found_a_moved_document_gone_leaves_it_moved(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a later delete call that found the document already gone, as a list read
    before the move sends it, hides the move: its audit row is the newest, and the restore
    brings the document back beside the moved copy."""
    w = _World(monkeypatch, _doc())
    w.readable = {"col-q3"}
    move = {"from_namespace": "team", "source_uris": ["doc://a"]}
    rows = [
        ddl("audit_log"),
        "INSERT INTO loom.audit_log (ts, event_type, org, namespace, actor, subject) VALUES "
        f"('{_AT + timedelta(seconds=2)}', 'knowledge.move', 'acme', 'col-q3', 'human:bo', "
        f"'{json.dumps(move)}'), "
        f"('{_AT + timedelta(minutes=5)}', 'knowledge.delete', 'acme', 'team', 'human:cy', "
        """'{"source_uri": "doc://a"}')""",
    ]
    monkeypatch.setattr(document_state, "removal_events", _REMOVAL_EVENTS)
    monkeypatch.setattr(deletions, "_default_client", lambda: LocalCH(*rows))
    out = _restore()
    assert (out.restored, out.reason, out.moved_to) == (False, "moved", "col-q3")
    assert w.inserted == []


def test_a_delete_past_the_window_is_expired(monkeypatch: pytest.MonkeyPatch) -> None:
    old = _NOW - restore.RESTORE_WINDOW - timedelta(days=1)
    w = _World(monkeypatch, _doc(superseded_at=old))
    assert _restore().reason == "expired"
    assert not w.inserted and not w.unretired


def test_the_window_stays_inside_the_erasure_ledger_ttl() -> None:
    schema = (Path(__file__).resolve().parents[2] / "schemas" / "schema.sql").read_text()
    table = schema[schema.index("CREATE TABLE IF NOT EXISTS loom.erasure_requests") :]
    ttl = re.search(r"TTL requested_at \+ toIntervalDay\((\d+)\)", table)
    assert ttl is not None
    assert restore.RESTORE_WINDOW.days < int(ttl.group(1))


@pytest.mark.parametrize(
    "erasure",
    [
        [{"scope_type": "namespace", "scope_value": "team"}],
        _LIST,
        [{"scope_type": "user_id", "scope_value": "u1"}],
    ],
)
def test_an_erasure_registered_during_the_restore_deletes_its_row(
    monkeypatch: pytest.MonkeyPatch, erasure: list[dict[str, Any]]
) -> None:
    """An erasure, of the namespace, of a list naming it or of the writer, must find no
    copy of the content: the restore's own row goes, and its ingestions are listed again
    at the delete's own time."""
    w = _World(monkeypatch, _doc())
    w.ledger_rows = erasure
    w.erasure_after = 1  # the second ledger read, after the row lands, finds it
    assert _restore().reason == "not_restorable"
    (row,) = w.inserted
    assert w.deleted_rows == [row["version"]] and w.retired_again == [(41, _AT)]
    # Under the Postgres authority the restored head and its delivery go too.
    assert w.dropped_commits == [row["version"]]


@pytest.mark.parametrize(("user", "blocked"), [("u1", True), ("someone-else", False)])
def test_a_user_erasure_covers_a_restore_only_of_what_that_user_wrote(
    monkeypatch: pytest.MonkeyPatch, user: str, blocked: bool
) -> None:
    w = _World(monkeypatch, _doc(user_id="u1"))
    w.ledger_rows = [{"scope_type": "user_id", "scope_value": user}]
    w.erasure = True
    assert (_restore().reason == "not_restorable") is blocked


def test_any_user_erasure_covers_a_cut_off_restores_leftovers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the delete's signature nothing says whose the live chunks are."""
    w = _World(monkeypatch, _doc(user_id="u1"))
    w.retired, w.live = [], [41]
    w.ledger_rows = [{"scope_type": "user_id", "scope_value": "someone-else"}]
    w.erasure = True
    assert _restore().reason == "not_restorable"


@pytest.mark.parametrize("error", [RuntimeError("ClickHouse went away"), asyncio.CancelledError()])
def test_a_failed_or_cancelled_write_takes_the_restore_back(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    w = _World(monkeypatch, _doc())
    w.insert_error = error
    with pytest.raises(type(error)):
        _restore()
    # Written back retired, never deleted: a merge may have folded the delete's row in.
    (retired,) = w.inserted
    assert w.unretired and not w.deleted_rows and w.retired_again == [(41, _AT)]
    assert retired["superseded_at"] == _AT


def test_live_leftovers_an_erasure_covers_are_retired(monkeypatch: pytest.MonkeyPatch) -> None:
    w = _World(monkeypatch, _doc())
    w.retired, w.live, w.erasure = [], [41], True
    assert _restore().reason == "not_restorable"
    assert not w.inserted and w.retired_again == [(41, _AT)]  # at the delete's time


def test_the_restored_row_wins_over_a_delete_from_a_clock_ahead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ahead = time.time_ns() + 10**12  # the deleting replica's clock runs 1000 s ahead
    w = _World(monkeypatch, _doc(version=ahead))
    assert _restore().restored
    assert w.inserted[0]["version"] > ahead


def test_a_swept_artifact_is_not_named_by_the_restored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc(artifact_sha256="art"))

    async def locate(_org: str, _ns: str, sha: str) -> object | None:
        return None if sha == "art" else object()

    monkeypatch.setattr(restore.blobs, "locate", locate)
    assert _restore().original == "kept"
    assert w.inserted[0]["artifact_sha256"] == ""


def test_the_ledger_is_read_from_the_documents_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """Not from its delete: an erasure that ran between the write and the delete counts."""
    w = _World(monkeypatch, _doc())
    _restore()
    assert w.ledger_args == (
        "acme",
        int(_WRITTEN.replace(tzinfo=UTC).timestamp()),
        LEDGER_CLOCK_MARGIN_S,
    )


def test_a_bucket_failure_before_the_writes_leaves_the_delete_as_it_was(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    w = _World(monkeypatch, _doc())

    async def locate(*_a: Any) -> object | None:
        raise RuntimeError("bucket down")

    monkeypatch.setattr(restore.blobs, "locate", locate)
    with pytest.raises(RuntimeError):
        _restore()
    assert not w.unretired and not w.inserted and not w.retired_again


def _failing_second_read(monkeypatch: pytest.MonkeyPatch, undo_read: Any) -> None:
    """The second ledger read fails; the undo's read answers `undo_read` (None: it fails)."""
    script: list[Any] = [[], RuntimeError("ledger down"), undo_read]

    async def reads(_org: str, _ns: str, user_id: str | None, *_a: Any) -> list[dict[str, Any]]:
        step = script.pop(0)
        if step is None or isinstance(step, Exception):
            raise step or RuntimeError("ledger down")
        mine = [r for r in step if r["scope_type"] != "user_id" or r["scope_value"] == user_id]
        return step if user_id is None else mine

    monkeypatch.setattr(restore.ledger_reads, "unfinished_reaching", reads)


def test_a_failed_second_read_under_an_erasure_deletes_its_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The undo reads the ledger again and finds an erasure: it must find no copy left."""
    w = _World(monkeypatch, _doc())
    _failing_second_read(monkeypatch, _LIST)
    with pytest.raises(RuntimeError):
        _restore()
    (row,) = w.inserted
    assert w.deleted_rows == [row["version"]] and w.retired_again == [(41, _AT)]


def test_an_unreadable_ledger_writes_the_row_back_retired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never deleted: a merge may have folded the delete's row into it, at any moment."""
    w = _World(monkeypatch, _doc())
    _failing_second_read(monkeypatch, None)
    with pytest.raises(RuntimeError):
        _restore()
    restored, retired = w.inserted
    assert not w.deleted_rows and retired["superseded_at"] == _AT
    assert retired["version"] > restored["version"] and w.retired_again == [(41, _AT)]


def test_the_undo_leaves_a_later_write_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    """A text write landed a later revision while the restore ran (text writes take no
    claim): the undo retires only its own ingestions, never that write's row."""
    later = _doc(version=time.time_ns() + 10**12, revision=4, superseded_at=None)
    w = _World(monkeypatch, _doc())
    w.reads = [_doc(), _doc(), later]  # the first read, the claim's, the undo's
    w.erasure_after = 1
    assert _restore().reason == "not_restorable"
    (restored,) = w.inserted  # no row written back over the later revision
    assert restored["revision"] == 3 and w.retired_again == [(41, _AT)]


def test_the_undo_writes_nothing_back_when_no_row_is_left(monkeypatch: pytest.MonkeyPatch) -> None:
    """An erasure took every row of the source before the undo read it (its ledger read
    failed): writing the deleted row back would restore erased content."""
    w = _World(monkeypatch, _doc())
    w.reads = [_doc(), _doc(), None]  # the first read, the claim's, the undo's
    _failing_second_read(monkeypatch, None)
    with pytest.raises(RuntimeError):
        _restore()
    (restored,) = w.inserted
    assert restored["superseded_at"] is None and w.retired_again == [(41, _AT)]


def test_another_users_erasure_does_not_delete_a_failed_restores_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The undo reads the ledger as the restore did: an erasure of a user who did not
    write the revision does not reach it."""
    w = _World(monkeypatch, _doc(user_id="u1"))
    _failing_second_read(monkeypatch, [{"scope_type": "user_id", "scope_value": "someone-else"}])
    with pytest.raises(RuntimeError):
        _restore()
    assert not w.deleted_rows and len(w.inserted) == 2


def test_the_undo_keeps_an_erasures_stamps_on_the_restored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The undo could not read the ledger, so it writes the row back retired over the
    newest one, which an erasure's original step stamped in place: the stamps stay."""
    stamped = _doc(version=time.time_ns() + 10**12, superseded_at=_NOW, blob_erased_at=_NOW)
    w = _World(monkeypatch, _doc())
    w.reads = [_doc(), _doc(), stamped]  # the first read, the claim's, the undo's
    _failing_second_read(monkeypatch, None)
    with pytest.raises(RuntimeError):
        _restore()
    _restored, retired = w.inserted
    assert retired["blob_erased_at"] == _NOW and retired["superseded_at"] == _NOW
    assert retired["version"] > stamped.version


@pytest.mark.parametrize("erasure", [True, False])
def test_a_cancelled_request_takes_its_restore_back_under_the_claim(
    monkeypatch: pytest.MonkeyPatch, erasure: bool
) -> None:
    """An anyio cancel scope, as an HTTP request's, cancels every later await: the
    restore is taken back, an erasure found or not (nobody hears of it and no audit row
    records it), and the source's claim is given up only after the undo."""
    w = _World(monkeypatch, _doc())
    if erasure:
        w.erasure_after = 1
    record = restore.documents_repo.insert_one
    delete = restore.restore_repo.delete_row
    events: list[str] = []

    async def delete_then_note(*args: Any) -> None:
        await delete(*args)
        events.append("delete")

    monkeypatch.setattr(restore.restore_repo, "delete_row", delete_then_note)

    @contextlib.asynccontextmanager
    async def claim(*_a: Any) -> AsyncIterator[bool]:
        try:
            yield True
        finally:
            events.append("released")

    monkeypatch.setattr("server.knowledge.app.source_claims.claim_source", claim)

    async def main() -> None:
        async with anyio.create_task_group() as tg:

            async def insert_then_cancel(row: dict[str, Any], **kw: Any) -> None:
                await record(row, **kw)
                events.append("insert")
                if len(w.inserted) == 1:
                    tg.cancel_scope.cancel()
                    await anyio.lowlevel.checkpoint()

            monkeypatch.setattr(restore.documents_repo, "insert_one", insert_then_cancel)
            body = KnowledgeRestoreInput(org="acme", namespace="team", source_uri="doc://a")
            tg.start_soon(restore.handle_knowledge_restore, body)
        await shielded.drain()

    asyncio.run(main())
    assert w.retired_again == [(41, _AT)]
    if erasure:  # the restored row goes, as the erasure deletes every row it reaches
        (restored,) = w.inserted
        assert w.deleted_rows == [restored["version"]]
        assert events == ["insert", "delete", "released"]
        return
    restored, retired = w.inserted
    assert retired["superseded_at"] == _AT and retired["version"] > restored["version"]
    assert events == ["insert", "insert", "released"]


def test_a_request_cancelled_before_the_writes_writes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelled at the bucket read, the last read before the writes."""
    w = _World(monkeypatch, _doc())
    events: list[str] = []

    @contextlib.asynccontextmanager
    async def claim(*_a: Any) -> AsyncIterator[bool]:
        try:
            yield True
        finally:
            events.append("released")

    monkeypatch.setattr("server.knowledge.app.source_claims.claim_source", claim)

    async def main() -> None:
        async with anyio.create_task_group() as tg:

            async def locate_then_cancel(*_a: Any) -> object:
                tg.cancel_scope.cancel()
                await anyio.lowlevel.checkpoint()
                return w.original

            monkeypatch.setattr(restore.blobs, "locate", locate_then_cancel)
            body = KnowledgeRestoreInput(org="acme", namespace="team", source_uri="doc://a")
            tg.start_soon(restore.handle_knowledge_restore, body)
        await shielded.drain()

    asyncio.run(main())
    assert not (w.inserted or w.unretired or w.retired_again or w.deleted_rows)
    assert events == ["released"]


def test_a_restore_taken_back_after_its_commit_answers_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the write-back can commit and then not publish
    (PUBLICATION_PENDING); the undo then commits the row retired again, so the restore
    did not happen and the answer must say to call it again, never "committed"."""
    from server.core.errors import BackendUnavailableError
    from server.core.pg_lease import PublicationPending

    w = _World(monkeypatch, _doc())
    w.insert_error = PublicationPending()
    with pytest.raises(BackendUnavailableError, match="call knowledge.restore again"):
        _restore()
    (retired,) = w.inserted  # the undo's row: the document stays deleted
    assert retired["superseded_at"] is not None


def test_an_undo_whose_retirement_is_pending_still_raises_the_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The restore failed, and the undo's retired row committed and was left to the
    delivery worker (PUBLICATION_PENDING): what is committed is the document deleted
    again, and the caller hears of the failure, never "committed"."""
    from server.core.pg_lease import PublicationPending

    w = _World(monkeypatch, _doc())
    w.undo_error = PublicationPending()
    _failing_second_read(monkeypatch, None)
    with pytest.raises(RuntimeError, match="ledger down"):
        _restore()
    assert w.inserted[-1]["superseded_at"] is not None


@pytest.mark.parametrize("refusal", ["moved", "erased"])
def test_an_undo_refused_by_another_write_or_an_erasure_still_retires_the_chunks(
    monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    """The undo, which could not read the ledger, has its retired row refused: a later
    write took the source, or an erasure removed it. The chunks the restore brought back
    are retired again all the same."""
    from server.knowledge.store.pg_documents import DocumentErased, HeadMoved

    w = _World(monkeypatch, _doc())
    w.undo_error = HeadMoved("doc://a") if refusal == "moved" else DocumentErased()
    _failing_second_read(monkeypatch, None)
    with pytest.raises(RuntimeError, match="ledger down"):
        _restore()
    assert len(w.inserted) == 2 and w.retired_again == [(41, _AT)]


def test_a_write_back_an_erasure_refused_answers_not_restorable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure removed the document after the restore read it: the commit is refused
    by its evidence, and the restore answers as for any erasure, not with a 404."""
    from server.knowledge.store.pg_documents import DocumentErased

    w = _World(monkeypatch, _doc())
    w.insert_error = DocumentErased()
    assert _restore().reason == "not_restorable"
    assert w.retired_again == [(41, _AT)]


def test_a_restore_waits_while_the_delete_is_still_being_published(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority the delete's retirement may still land: a restore then
    would have its chunks retired again after it brought them back."""
    from server.core.errors import BackendUnavailableError

    w = _World(monkeypatch, _doc())

    async def owed(*a: Any) -> bool:
        return True

    monkeypatch.setattr(restore.documents_repo, "publication_may_land", owed)
    with pytest.raises(BackendUnavailableError, match="may still land"):
        _restore()
    assert w.inserted == [] and w.unretired == []


@pytest.mark.parametrize("key", ["source_uri", "user_id"])
def test_a_document_postgres_cannot_key_is_refused_before_anything_comes_back(
    monkeypatch: pytest.MonkeyPatch, key: str
) -> None:
    """Under the Postgres authority a source URI or user id holding a NUL cannot be
    committed: the restore answers 422 before it unretires a chunk, since its write-back
    and its undo would both be refused and leave the chunks live under the deleted row."""
    w = _World(monkeypatch, _doc(**{key: "doc://a\x00b"}))
    monkeypatch.setattr(pg, "enabled", lambda: True)
    with pytest.raises(ValidationError):
        _restore(**({"source_uri": "doc://a\x00b"} if key == "source_uri" else {}))
    assert w.inserted == [] and w.unretired == []
