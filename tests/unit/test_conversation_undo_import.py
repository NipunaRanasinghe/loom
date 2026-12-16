"""`conversation.undo_import`: a call tombstones the next page of one import batch (the
caller's live, unsaved turns of it, at most ten threads and one bound parameter of keys)
under every page thread's lease, with the embeddings reconciled before and after its one
waited mutation and the title of each thread it emptied blanked after it; the call that
reads the last page blanks the titles a failed call left; a dry run counts the batch's
distinct turns, and the threads an apply changes."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pytest
from pydantic import ValidationError

from server.core.ch_params import FIELD_BYTES, fits
from server.knowledge.api.models_conversations import (
    ConversationUndoImportInput,
    ConversationUndoImportOutput,
)
from server.knowledge.app import conversation_undo
from server.knowledge.app.conversation_undo import handle_conversation_undo_import
from server.knowledge.domain.conversations import TITLE_REFUSED, title_refused
from tests.unit.claims_fake import HeldLease, held_leases

ME = ("human:a@x.io", "process:a-token")
BATCH = "imp_0123456789abcdef"
OTHER_BATCH = "imp_fedcba9876543210"


@dataclass
class Row:
    agent: str
    thread_id: str
    msg_id: str
    writer: str = ME[0]
    batch: str = BATCH
    is_saved: bool = False
    tombstoned_at: datetime | None = None
    namespace: str = "n"


@dataclass
class BatchCH:
    """loom.conversations and loom.conversation_threads as the undo's statements see
    them: the page and size reads and the page mutation are evaluated over `rows`, the
    emptied-thread reads and the insert over `threads` (thread id to its live version),
    the first `failing_inserts` inserts raise; embedding reconciles are logged."""

    rows: list[Row]
    leases: list[HeldLease] = field(default_factory=list)
    events: list[tuple[str, Any]] = field(default_factory=list)
    alters: list[dict[str, Any]] = field(default_factory=list)
    threads: dict[str, dict[str, Any]] = field(default_factory=dict)
    failing_inserts: int = 0

    def _due(self, tids: Iterable[str]) -> list[str]:
        """Of `tids`, those whose live row shows a title or the refusal mark and that hold
        no live turn of any agent."""
        live = {r.thread_id for r in self.rows if r.namespace == "n" and not r.tombstoned_at}
        return [
            tid
            for tid in tids
            if (row := self.threads.get(tid)) is not None
            and row["tombstoned_at"] is None
            and (row["title"] or title_refused(row["metadata"]))
            and tid not in live
        ]

    def _batch(self, p: dict[str, Any]) -> list[Row]:
        assert p["org"] == "o"
        return [
            r
            for r in self.rows
            if r.namespace == p["ns"]
            and r.writer in p["writers"]
            and r.batch == p["batch"]
            and r.tombstoned_at is None
            and not r.is_saved
        ]

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        p = dict(params or {})
        if "uniqExact(agent, thread_id, msg_id)" in sql:
            rows = self._batch(p)
            self.events.append(("size", None))
            return [
                {
                    "turns": len({(r.agent, r.thread_id, r.msg_id) for r in rows}),
                    "threads": len({(r.agent, r.thread_id) for r in rows}),
                }
            ]
        if "SELECT DISTINCT agent, thread_id, msg_id" in sql:
            keys = sorted({(r.agent, r.thread_id, r.msg_id) for r in self._batch(p)})
            self.events.append(("page", None))
            return [{"agent": a, "thread_id": t, "msg_id": m} for a, t, m in keys[: p["turns"]]]
        if sql.startswith("SELECT 1 FROM ("):  # the reconcile's check: nothing left unheld
            return []
        if "HAVING countIf(tombstoned_at IS NULL) = 0" in sql:
            assert (p["org"], p["ns"], p["refused"]) == ("o", "n", TITLE_REFUSED)
            gone = {
                r.thread_id
                for r in self.rows
                if r.namespace == p["ns"]
                and r.writer in p["writers"]
                and r.batch == p["batch"]
                and r.tombstoned_at
            }
            self.events.append(("left", None))
            return [{"thread_id": tid} for tid in self._due(sorted(gone))[: p["threads"]]]
        if "FROM loom.conversation_threads FINAL" in sql:
            assert (p["org"], p["ns"], p["refused"]) == ("o", "n", TITLE_REFUSED)
            self.events.append(("emptied", None))
            return [dict(self.threads[tid]) for tid in self._due(p["tids"])]
        raise AssertionError(f"unexpected read: {sql[:120]}")

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        assert table == "loom.conversation_threads"
        if self.failing_inserts:
            self.failing_inserts -= 1
            raise RuntimeError("the insert failed")
        self.events.append(("thread_rows", sorted(r["thread_id"] for r in rows)))
        for row in rows:
            if row["updated_at"] >= self.threads[row["thread_id"]]["updated_at"]:
                self.threads[row["thread_id"]] = row

    async def execute(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> None:
        p = dict(params or {})
        if sql.startswith("INSERT INTO loom.conversation_embeddings"):
            self.events.append(("reconcile", (p["agent"], p["tid"], tuple(p["ids"]))))
            return
        assert "ALTER TABLE loom.conversations" in sql and "mutations_sync = 2" in sql
        self.alters.append(p)
        self.events.append(("alter", [lease.released for lease in self.leases]))
        keys = set(p["keys"])
        for r in self._batch(p):
            if r.thread_id in p["tids"] and (r.agent, r.thread_id, r.msg_id) in keys:
                r.tombstoned_at = p["now"]


@pytest.fixture
def leases(monkeypatch: pytest.MonkeyPatch) -> list[HeldLease]:
    return held_leases(monkeypatch)


def _install(monkeypatch: pytest.MonkeyPatch, rows: list[Row], leases: list[HeldLease]) -> BatchCH:
    ch = BatchCH(rows, leases)
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)

    async def writers(org: str, me: str) -> tuple[str, ...]:
        assert (org, me) == ("o", ME[0])
        return ME

    monkeypatch.setattr(conversation_undo, "session_owner", lambda: ME[0])
    monkeypatch.setattr(conversation_undo, "my_writer_list", writers)
    return ch


async def _undo(dry_run: bool = False) -> ConversationUndoImportOutput:
    return await handle_conversation_undo_import(
        ConversationUndoImportInput(org="o", namespace="n", batch_id=BATCH, dry_run=dry_run)
    )


def _live(rows: list[Row]) -> set[str]:
    return {r.msg_id for r in rows if r.tombstoned_at is None}


async def test_undo_tombstones_only_the_callers_batch_rows(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [
        Row("ingest-cli", "t1", "mine-1"),
        Row("ingest-cli", "t1", "mine-token", writer=ME[1]),
        Row("ingest-cli", "t1", "saved", is_saved=True),
        Row("ingest-cli", "t1", "other-batch", batch=OTHER_BATCH),
        Row("ingest-cli", "t1", "other-writer", writer="process:someone-else"),
        Row("ingest-cli", "t1", "other-namespace", namespace="m"),
    ]
    ch = _install(monkeypatch, rows, leases)
    out = await _undo()
    assert out == ConversationUndoImportOutput(
        batch_id=BATCH, turns_removed=2, threads=1, more=False
    )
    assert _live(rows) == {"saved", "other-batch", "other-writer", "other-namespace"}
    [alter] = ch.alters
    assert alter["writers"] == list(ME) and alter["batch"] == BATCH and alter["ns"] == "n"
    assert await _undo() == ConversationUndoImportOutput(batch_id=BATCH)
    assert len(ch.alters) == 1  # nothing left: no second mutation


async def test_undo_pages_threads_and_reports_more(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [Row("ingest-cli", f"t{i:02d}", f"m{i:02d}-{j}") for i in range(25) for j in range(2)]
    ch = _install(monkeypatch, rows, leases)
    outs = [await _undo() for _ in range(3)]
    assert [(o.turns_removed, o.threads, o.more) for o in outs] == [
        (20, 10, True),
        (20, 10, True),
        (10, 5, False),
    ]
    assert len(ch.alters) == 3 and _live(rows) == set()
    assert ch.alters[0]["tids"] == [f"t{i:02d}" for i in range(10)]


async def test_undo_dry_run_counts_without_tombstoning(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [Row("ingest-cli", "t1", "a"), Row("ingest-cli", "t2", "b"), Row("bot", "t2", "c")]
    ch = _install(monkeypatch, rows, leases)
    out = await _undo(dry_run=True)
    assert (out.turns_removed, out.threads, out.more) == (3, 3, False)
    assert ch.alters == [] and leases == [] and _live(rows) == {"a", "b", "c"}
    assert [e for e, _ in ch.events] == ["size", "left"]


async def test_another_writers_batch_finds_nothing(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [Row("ingest-cli", "t1", f"m{i}", writer="human:b@x.io") for i in range(3)]
    ch = _install(monkeypatch, rows, leases)
    assert await _undo(dry_run=True) == ConversationUndoImportOutput(batch_id=BATCH)
    assert await _undo() == ConversationUndoImportOutput(batch_id=BATCH)
    assert ch.alters == [] and leases == [] and len(_live(rows)) == 3


async def test_undo_without_a_writer_reads_nothing(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    ch = _install(monkeypatch, [Row("ingest-cli", "t1", "m")], leases)

    async def nobody(org: str, me: str) -> tuple[str, ...]:
        return ()

    monkeypatch.setattr(conversation_undo, "my_writer_list", nobody)
    assert await _undo() == ConversationUndoImportOutput(batch_id=BATCH)
    assert ch.events == []


def _lease_name(thread_id: str) -> str:
    identity = json.dumps(["o", "n", thread_id], separators=(",", ":"))
    return "conversation-saved:" + hashlib.sha256(identity.encode()).hexdigest()


async def test_undo_holds_every_page_thread_lease_in_order(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [
        Row("bot", "t3", "a"),
        Row("ingest-cli", "t1", "b"),
        Row("ingest-cli", "t2", "c"),
        Row("bot", "t1", "d"),  # t1 again under another agent: one lease
    ]
    ch = _install(monkeypatch, rows, leases)
    out = await _undo()
    assert (out.turns_removed, out.threads) == (4, 4)
    assert [lease.name for lease in leases] == [_lease_name(t) for t in ("t1", "t2", "t3")]
    [held_during_alter] = [state for event, state in ch.events if event == "alter"]
    assert held_during_alter == [False, False, False]  # none released yet
    assert all(lease.released for lease in leases)


async def test_undo_page_is_one_mutation_within_one_parameter(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [Row("ingest-cli", "t1", f"{i:04d}-" + "x" * 95) for i in range(1500)]
    ch = _install(monkeypatch, rows, leases)
    removed = []
    for _ in range(10):
        before = len(ch.alters)
        out = await _undo()
        removed.append(out.turns_removed)
        assert len(ch.alters) == before + 1
        alter = ch.alters[-1]
        assert fits(alter["keys"], limit=FIELD_BYTES) and len(alter["tids"]) <= 10
        assert out.more is (len(_live(rows)) > 0)
        if not out.more:
            break
    assert sum(removed) == 1500 and _live(rows) == set()
    assert removed[0] < 1000  # the page read's 1,000 keys do not fit one parameter


async def test_undo_reconciles_embeddings_before_and_after_the_mutation(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [Row("ingest-cli", "t1", "a"), Row("ingest-cli", "t1", "b"), Row("bot", "t2", "c")]
    ch = _install(monkeypatch, rows, leases)
    await _undo()
    reconcile_t1 = ("reconcile", ("ingest-cli", "t1", ("a", "b")))
    reconcile_t2 = ("reconcile", ("bot", "t2", ("c",)))
    assert [e if e[0] != "alter" else ("alter",) for e in ch.events] == [
        ("page", None),
        reconcile_t2,
        reconcile_t1,
        ("alter",),
        ("emptied", None),
        reconcile_t2,
        reconcile_t1,
        ("left", None),
    ]


def _thread_row(tid: str, title: str, updated_at: datetime) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "n",
        "agent": "ingest-cli",
        "thread_id": tid,
        "title": title,
        "metadata": '{"k": 1}',
        "run_id": "-",
        "user_id": "-",
        "created_at": datetime(2026, 1, 2, 3, 4, 5),
        "updated_at": updated_at,
        "tombstoned_at": None,
    }


async def test_undo_that_empties_a_thread_blanks_its_title(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    """A thread the page leaves with no live turn loses its title and the titler's refusal
    mark, both written from the turns removed; its row stays live, so the titler titles
    turns that reach it later. A thread still holding a turn keeps its title, and an
    untitled row is not rewritten."""
    rows = [
        Row("ingest-cli", "emptied", "a"),
        Row("ingest-cli", "emptied", "b"),
        Row("ingest-cli", "refused", "r"),
        Row("ingest-cli", "shared", "c"),
        Row("plugin", "shared", "typed-live", batch=""),
        Row("ingest-cli", "untitled", "d"),
    ]
    ch = _install(monkeypatch, rows, leases)
    later = datetime(2099, 1, 1)  # a clock ahead of the undo's: the new version still wins
    earlier = datetime(2026, 1, 3)
    ch.threads = {
        "emptied": _thread_row("emptied", "Staging deploy notes", later),
        "refused": {
            **_thread_row("refused", "", earlier),
            "metadata": json.dumps({"k": 1, TITLE_REFUSED: True}),
        },
        "shared": _thread_row("shared", "Shared thread", earlier),
        "untitled": _thread_row("untitled", "", earlier),
    }
    kept = {tid: dict(ch.threads[tid]) for tid in ("shared", "untitled")}
    out = await _undo()
    assert (out.turns_removed, out.threads, out.more) == (5, 4, False)
    [alter] = ch.alters
    assert ch.threads["emptied"] == _thread_row("emptied", "", later)
    assert ch.threads["refused"] == _thread_row("refused", "", alter["now"])
    assert {tid: ch.threads[tid] for tid in kept} == kept
    assert [e for e in ch.events if e[0] == "thread_rows"] == [
        ("thread_rows", ["emptied", "refused"])
    ]


async def test_a_rerun_blanks_the_title_a_failed_call_left(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    """A call that fails after its mutation leaves the title of the thread it emptied. No
    page reaches that thread again; the next call blanks the title."""
    rows = [Row("ingest-cli", "t1", "a"), Row("ingest-cli", "t1", "b")]
    ch = _install(monkeypatch, rows, leases)
    ch.threads = {"t1": _thread_row("t1", "Staging deploy notes", datetime(2026, 1, 3))}
    ch.failing_inserts = 1
    with pytest.raises(RuntimeError):
        await _undo()
    assert _live(rows) == set() and ch.threads["t1"]["title"] == "Staging deploy notes"
    out = await _undo()
    assert (out.turns_removed, out.threads, out.more) == (0, 1, False)
    blanked = ch.threads["t1"]
    assert blanked == _thread_row("t1", "", blanked["updated_at"])
    assert blanked["updated_at"] >= ch.alters[0]["now"]
    assert await _undo() == ConversationUndoImportOutput(batch_id=BATCH)


async def test_a_dry_run_counts_the_titles_a_failed_call_left(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    """Fails when a dry run after a call that failed past its mutation answers that the
    batch holds nothing: the thread it emptied keeps the title written from its turns
    until an apply blanks it."""
    rows = [Row("ingest-cli", "t1", "a"), Row("ingest-cli", "t1", "b")]
    ch = _install(monkeypatch, rows, leases)
    ch.threads = {"t1": _thread_row("t1", "Staging deploy notes", datetime(2026, 1, 3))}
    ch.failing_inserts = 1
    with pytest.raises(RuntimeError):
        await _undo()
    out = await _undo(dry_run=True)
    assert (out.turns_removed, out.threads, out.more) == (0, 1, False)
    assert ch.threads["t1"]["title"] == "Staging deploy notes" and len(ch.alters) == 1
    assert (await _undo()).threads == 1
    assert await _undo(dry_run=True) == ConversationUndoImportOutput(batch_id=BATCH)


async def test_the_last_page_blanks_the_titles_an_earlier_failed_call_left(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    """A rerun after a call that failed past its mutation reads the pages left. The call
    that reads the last one also blanks the titles the failed call left, at most ten per
    call, and asks for more while it finds ten."""
    rows = [Row("ingest-cli", f"t{i:02d}", f"m{i:02d}-{j}") for i in range(25) for j in range(2)]
    ch = _install(monkeypatch, rows, leases)
    ch.threads = {
        f"t{i:02d}": _thread_row(f"t{i:02d}", f"title {i}", datetime(2026, 1, 3)) for i in range(25)
    }
    ch.failing_inserts = 1
    with pytest.raises(RuntimeError):
        await _undo()
    outs = [await _undo() for _ in range(3)]
    assert [(o.turns_removed, o.threads, o.more) for o in outs] == [
        (20, 10, True),
        (10, 15, True),
        (0, 0, False),
    ]
    assert _live(rows) == set()
    assert {row["title"] for row in ch.threads.values()} == {""}


async def test_undo_counts_distinct_turns(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    rows = [
        Row("ingest-cli", "t1", "a"),
        Row("ingest-cli", "t1", "a"),
        Row("ingest-cli", "t1", "b"),
    ]
    ch = _install(monkeypatch, rows, leases)
    assert (await _undo(dry_run=True)).turns_removed == 2
    out = await _undo()
    assert (out.turns_removed, out.more) == (2, False)
    assert _live(rows) == set() and len(ch.alters) == 1


@pytest.mark.parametrize(
    "batch_id", ["imp_0123", "imp_0123456789ABCDEF", "0123456789abcdef", "imp_0123456789abcdefa"]
)
def test_batch_id_pattern_is_enforced(batch_id: str) -> None:
    with pytest.raises(ValidationError):
        ConversationUndoImportInput(org="o", namespace="n", batch_id=batch_id)
    assert ConversationUndoImportInput(org="o", namespace="n", batch_id=BATCH).dry_run is False


def test_undo_is_in_the_destructive_group() -> None:
    """Fails when a policy that denies `Destructive` actions would still allow the op: it
    tombstones stored turns although no word of its name says delete."""
    from server.knowledge.api.ops_conversations import conversation_undo_import
    from server.transport.action_schema import effect_class

    assert effect_class(conversation_undo_import) == "destructive"


async def test_undo_under_postgres_counts_the_keys_the_heads_took(
    monkeypatch: pytest.MonkeyPatch, leases: list[HeldLease]
) -> None:
    """Under the Postgres authority a page's tombstones are heads: no mutation of
    loom.conversations, each head at the newest ts the page read, and the turns and
    threads counted from the keys the heads took, which leave out a turn saved since."""
    from server.core import pg
    from server.knowledge.app import state_publish, state_tombstones

    at = datetime(2026, 9, 1, 12, 0)
    page = [
        {"agent": "cli", "thread_id": "t1", "msg_id": "m1", "last_ts": at},
        {"agent": "cli", "thread_id": "t1", "msg_id": "m2", "last_ts": at},
        {"agent": "cli", "thread_id": "t2", "msg_id": "saved-since", "last_ts": at},
    ]
    events: list[Any] = []

    async def batch_page(org, namespace, writers, batch_id, *, turns):
        return page

    async def embeddings(org, namespace, agent, tid, *, msg_ids, when):
        events.append(("embeddings", tid, tuple(msg_ids)))

    async def tombstone(org, namespace, rows, *, at, summary_msg_id=""):
        events.append(("heads", sorted(rows)))
        return {(t, a, m) for t, a, m, _ in rows if m != "saved-since"}, None

    async def untitle(org, namespace, tids, *, when):
        events.append(("untitle", sorted(tids)))

    async def replayed(org, namespace, keys):
        events.append(("probe", sorted(keys)))

    async def no_left(input, writers, *, apply):
        return [], False

    class _NoStatements:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"no ClickHouse statement here: {name}")

    _install(monkeypatch, [], leases)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _NoStatements())
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(conversation_undo.batches, "batch_page", batch_page)
    monkeypatch.setattr(conversation_undo.conversation_repo, "tombstone_embeddings", embeddings)
    monkeypatch.setattr(conversation_undo.conversation_repo, "untitle_emptied_threads", untitle)
    monkeypatch.setattr(conversation_undo, "_left_titled_heads", no_left)
    monkeypatch.setattr(state_tombstones, "tombstone", tombstone)
    monkeypatch.setattr(state_publish, "replayed", replayed)

    out = await _undo()

    assert (out.turns_removed, out.threads, out.more) == (2, 1, False)
    keys = [("t1", "cli", "m1"), ("t1", "cli", "m2"), ("t2", "cli", "saved-since")]
    assert events == [
        ("embeddings", "t1", ("m1", "m2")),
        ("embeddings", "t2", ("saved-since",)),
        ("heads", [(*key, at) for key in keys]),
        ("untitle", ["t1", "t2"]),
        ("embeddings", "t1", ("m1", "m2")),
        ("embeddings", "t2", ("saved-since",)),
        ("probe", keys),
    ]
