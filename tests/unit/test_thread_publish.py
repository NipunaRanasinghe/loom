"""The conversation thread heads' publisher (server/knowledge/app/thread_publish.py) in the
delivery pass's publish loop: which row each job sends, read durably in one statement per
page, the removal version of an expired head, inserts split by the projection's month, the
kind's backlog source and sweep, and a delivery pass that sends nothing but inserts to the
projection. The statements run against Postgres and ClickHouse in
tests/integration/test_thread_publish_pg.py."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from server.core import ch, jobs, org_registry, pg
from server.knowledge.app import thread_publish
from server.knowledge.store import pg_threads
from server.memory.workers import pg_delivery
from server.workers import pass_context
from server.workers import pg_publish_jobs as loop

FAR = 10**9.0
AT = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)


def _job(thread_id: str = "t", *, user: str = "u", gone: dict[str, Any] | None = None) -> jobs.Job:
    payload: dict[str, Any] = {"thread_id": thread_id, "users": {} if user == "-" else {user: {}}}
    if gone is not None:
        payload["gone"] = gone
    return jobs.Job(
        org="o",
        id=uuid4(),
        kind=thread_publish.KIND,
        namespace="n",
        payload=payload,
        attempts=1,
        token=1,
        created_at=AT,
        deadline=FAR,
    )


def _head(thread_id: str = "t", *, user: str = "u", projected: bool = True) -> pg_threads.Head:
    return pg_threads.Head(
        org="o",
        namespace="n",
        thread_id=thread_id,
        agent="a",
        title=f"title {thread_id}",
        metadata='{"k": 1}',
        run_id="r",
        user_id=user,
        created_at=AT,
        updated_at=AT + timedelta(seconds=9),
        projected=projected,
    )


class _Heads:
    """The heads Postgres holds, read through `fetch_heads` inside durable transactions."""

    def __init__(self, heads: Sequence[pg_threads.Head]) -> None:
        self.heads = {(h.org, h.namespace, h.thread_id): h for h in heads}
        self.reads: list[list[tuple[str, str, str]]] = []
        self.transactions = 0
        self.conn = object()

    @contextlib.asynccontextmanager
    async def durable_transaction(self) -> AsyncIterator[object]:
        self.transactions += 1
        yield self.conn

    async def fetch_heads(self, keys: Sequence[tuple[str, str, str]], *, conn: Any = None):
        assert conn is self.conn  # inside the durable transaction
        self.reads.append(list(keys))
        return {k: self.heads[k] for k in keys if k in self.heads}


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> _Heads:
    heads = _Heads([])
    monkeypatch.setattr(pg, "durable_transaction", heads.durable_transaction)
    monkeypatch.setattr(pg_threads, "fetch_heads", heads.fetch_heads)
    return heads


async def _rows(batch: Sequence[jobs.Job], page: int = 500) -> list[list[dict[str, Any]]]:
    return [rows async for rows in thread_publish.publish_rows(batch, page)]


def _removal_payload() -> dict[str, Any]:
    return {
        "agent": "a",
        "created_at": AT.isoformat(),
        "at": (AT + timedelta(seconds=10)).isoformat(),
    }


def _projected(head: pg_threads.Head) -> dict[str, Any]:
    return {
        "org": head.org,
        "namespace": head.namespace,
        "agent": head.agent,
        "thread_id": head.thread_id,
        "title": head.title,
        "metadata": head.metadata,
        "run_id": head.run_id,
        "user_id": head.user_id,
        "created_at": head.created_at.replace(tzinfo=None),
        "updated_at": head.updated_at.replace(tzinfo=None),
        "tombstoned_at": None,
    }


async def test_a_job_sends_its_head_only_while_the_head_is_projected_and_its_users(
    stored: _Heads,
) -> None:
    stored.heads = {
        ("o", "n", h.thread_id): h
        for h in (
            _head("same"),
            _head("moved", user="v"),  # a create gave the head another user
            _head("dash", user="-"),
            _head("later", projected=False),  # created after the job's head went
        )
    }
    batch = [
        _job("same"),
        _job("moved"),
        _job("dash", user="-"),
        _job("later"),
        _job("gone"),  # deleted since its commit
        _job("expired", gone=_removal_payload()),
    ]
    (rows,) = await _rows(batch)
    assert rows == [
        {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "thread_id": "same",
            "title": "title same",
            "metadata": '{"k": 1}',
            "run_id": "r",
            "user_id": "u",
            "created_at": datetime(2026, 3, 4, 5, 6, 7),
            "updated_at": datetime(2026, 3, 4, 5, 6, 16),
            "tombstoned_at": None,
        },
        _projected(_head("dash", user="-")),
        {
            "org": "o",
            "namespace": "n",
            "agent": "a",
            "thread_id": "expired",
            "title": "",
            "metadata": "{}",
            "run_id": "-",
            "user_id": "u",
            "created_at": datetime(2026, 3, 4, 5, 6, 7),
            "updated_at": datetime(2026, 3, 4, 5, 6, 17),  # a second past the head's last
            "tombstoned_at": None,
        },
    ]
    # Every head of the round in one statement, read durably; a removal reads none.
    assert stored.transactions == 1
    assert stored.reads == [[("o", "n", t) for t in ("same", "moved", "dash", "later", "gone")]]


async def test_a_round_of_removals_reads_no_head(stored: _Heads) -> None:
    (rows,) = await _rows([_job("x", user="-", gone=_removal_payload())])
    assert [r["user_id"] for r in rows] == ["-"]
    assert stored.transactions == 0


async def test_rows_come_a_page_of_jobs_at_a_time(stored: _Heads) -> None:
    stored.heads = {("o", "n", t): _head(t) for t in ("a", "b", "c")}
    pages = await _rows([_job("a"), _job("b"), _job("c"), _job("none")], page=2)
    assert [[r["thread_id"] for r in rows] for rows in pages] == [["a", "b"], ["c"]]
    assert stored.transactions == 2


def _publisher() -> loop.Publisher:
    (publisher,) = [p for p in pg_delivery.PUBLISHERS if p.kind == thread_publish.KIND]
    return publisher


def test_the_thread_publisher_fills_its_projection() -> None:
    publisher = _publisher()
    assert publisher.kind == "conversation_threads.publish"
    assert publisher.table == "loom.conversation_threads"
    assert publisher.rows is thread_publish.publish_rows
    # The names the gauges and the retention worker's outcome show.
    assert publisher.source == "conversation_threads"
    assert loop.sweep(publisher).name == "swept_conversation_threads_jobs"


class _Client:
    """A ClickHouse client that answers the partition key read and records inserts; any
    other statement (a DELETE, an ALTER) has no method and fails."""

    def __init__(self) -> None:
        self.inserts: list[tuple[str, int]] = []

    async def query_one(self, sql: str, *, params: dict[str, Any]) -> dict[str, Any]:
        assert params == {"db": "loom", "t": "conversation_threads"}
        return {"partition_key": "toYYYYMM(created_at)"}

    async def insert(self, table: str, rows: list[Any], *, settings: dict[str, Any]) -> None:
        self.inserts.append((table, len(rows)))


def _in_month(n: int) -> dict[str, Any]:
    return {"created_at": datetime(2000 + n // 12, n % 12 + 1, 1)}


async def test_an_insert_is_split_by_the_projections_month(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _Client()
    monkeypatch.setattr(ch, "get_client", lambda: client)
    monkeypatch.setattr(loop, "_partitions", {})
    table = _publisher().table
    # Three months: one insert. 250 months: blocks of at most 100.
    await loop.insert(table, [_in_month(n % 3) for n in range(500)])
    await loop.insert(table, [_in_month(n) for n in range(250)])
    assert client.inserts == [("loom.conversation_threads", n) for n in (500, 100, 100, 50)]


@pytest.fixture
def quiet_pass(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """A delivery pass with no outbox row; returns the marks it left."""
    from server.memory.app import pg_delivery as publish

    marks: list[str] = []

    async def none(*_: Any, **__: Any) -> Any:
        return []

    async def zero(*_: Any) -> int:
        return 0

    async def open_gate() -> list[str]:
        return []

    monkeypatch.setattr(pg_delivery, "_read_backlog", none)
    monkeypatch.setattr(publish, "publish_audit_outbox", zero)
    monkeypatch.setattr(org_registry, "work_refused", open_gate)
    monkeypatch.setattr(pass_context, "mark_idle", lambda: marks.append("idle"))
    return marks


async def test_a_pass_with_only_thread_jobs_due_sends_them_by_insert_and_is_not_idle(
    monkeypatch: pytest.MonkeyPatch, stored: _Heads, quiet_pass: list[str]
) -> None:
    stored.heads = {("o", "n", t): _head(t) for t in ("a", "b")}
    due = {thread_publish.KIND: [_job("a"), _job("b"), _job("c", gone=_removal_payload())]}

    async def claim_spread(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        taken = due.pop(kind, [])
        return ("o" if taken else None), taken

    completed: list[jobs.Job] = []

    async def complete_many(batch: Sequence[jobs.Job], *, conn: Any = None) -> list[jobs.Job]:
        completed.extend(batch)
        return list(batch)

    client = _Client()
    monkeypatch.setattr(jobs, "claim_spread", claim_spread)
    monkeypatch.setattr(jobs, "complete_many", complete_many)
    monkeypatch.setattr(ch, "get_client", lambda: client)
    monkeypatch.setattr(loop, "_partitions", {})
    result = await pg_delivery.run_pass()
    assert (result.claimed_jobs, result.published_jobs) == (3, 3)
    assert quiet_pass == []
    # One insert of the round's rows, and no other statement on the projection.
    assert client.inserts == [("loom.conversation_threads", 3)]
