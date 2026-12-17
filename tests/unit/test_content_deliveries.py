"""Under Postgres an evidence, chunk or user-correction send commits a content delivery row
(`server.core.content_deliveries`) before its checked transaction instead of taking the
refusal fences, deletes it as that transaction's last statement once its send answered,
and leaves it only while a statement it sent may still be running. Under ClickHouse alone
the send keeps its fence. The Postgres layer is real (`pg.execute`, `pg.transaction`)
over a fake connection that keeps the table."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core import content_deliveries, lease_writes, pg, pg_lease, rmt_carry, write_deadline
from server.core.errors import BackendTimeoutError, BackendUnavailableError, ValidationError
from server.core.hashing import served_row_value, sha256_value
from server.memory.store import (
    embeddings,
    entities,
    inserts,
    pg_memory,
    refusals,
    shared,
    vector_index,
)
from server.memory.store.rows import build_memory_version_row, identity_key, search_document_row
from server.settings import settings
from tests.unit.test_memory_verify import _row as _memory_row

_TABLES = ("loom.memory_evidence", "loom.memory_chunks", "loom.memory_user_corrections")
# `_PG_PROBE`'s $3 to $14: the candidate fingerprints of its three legs.
_CANDIDATES = slice(2, 14)
_ERASURE = {
    "held_kind": "",
    "holder": "",
    "kind": "",
    "units": -1,
    "erasure_type": "namespace",
    "erasure_value": "ns",
}


class _World:
    """Postgres and ClickHouse as a content send meets them. `rows` is
    loom.content_deliveries; `log` holds each statement kind in order."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, uuid.UUID], float] = {}
        self.log: list[str] = []
        self.landed: list[dict[str, Any]] = []
        self.policy: list[dict[str, Any]] = []
        self.locked = False
        self.held = 0
        self.open_fails: BaseException | None = None
        self.open_hold: asyncio.Event | None = None
        self.delete_fails: BaseException | None = None
        self.delete_hold: asyncio.Event | None = None
        self.delete_started = asyncio.Event()
        self.insert_fails: BaseException | None = None
        self.on_lock: Any = None

    def tokens(self) -> set[uuid.UUID]:
        return {token for _, _, token in self.rows}


class _Conn:
    """A pooled connection: a transaction's writes apply at its commit."""

    def __init__(self, world: _World) -> None:
        self.world = world
        self.pending: list[Any] | None = None

    def transaction(self) -> Any:
        conn, world = self, self.world

        class _Tx:
            async def start(self) -> None:
                conn.pending = []
                world.log.append("BEGIN")

            async def commit(self) -> None:
                for apply in conn.pending or []:
                    apply()
                conn.pending = None
                world.log.append("COMMIT")

            async def rollback(self) -> None:
                conn.pending = None
                world.log.append("ROLLBACK")

        return _Tx()

    def is_closed(self) -> bool:
        return False

    def _apply(self, change: Any) -> None:
        if self.pending is None:
            change()
        else:
            self.pending.append(change)

    async def execute(self, sql: str, *args: Any) -> str:
        world = self.world
        if sql == content_deliveries._OPEN:
            orgs, names, token, lease_s = args
            world.log.append("open")
            for key in zip(orgs, names, [token] * len(orgs), strict=True):
                world.rows[key] = time.monotonic() + lease_s
            if world.open_hold is not None:
                await world.open_hold.wait()
            if world.open_fails is not None:
                raise world.open_fails
        elif sql == content_deliveries._DELETE:
            orgs, names, token = args
            world.log.append("close" if self.pending is not None else "discard")
            world.delete_started.set()
            if world.delete_hold is not None:
                await world.delete_hold.wait()
            if world.delete_fails is not None:
                raise world.delete_fails
            keys = list(zip(orgs, names, [token] * len(orgs), strict=True))
            self._apply(lambda: [world.rows.pop(k, None) for k in keys])
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "pg_try_advisory" in sql:
            return not self.world.locked
        return None

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == refusals._PG_PROBE:
            found = self.world.policy and any(args[_CANDIDATES])
            return [{"found": True}] if found else []
        return list(self.world.policy)


class _CH:
    """ClickHouse: each insert logged, landed unless it raises."""

    def __init__(self, world: _World) -> None:
        self.world = world

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        self.world.log.append("insert")
        if self.world.insert_fails is not None:
            raise self.world.insert_fails
        self.world.landed.extend(dict(r) for r in rows)

    async def query_all(self, *_: Any, **__: Any) -> list[Any]:
        return []

    async def query_one(self, *_: Any, **__: Any) -> Any:
        return None

    async def execute(self, *_: Any, **__: Any) -> None:
        return None


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    """The Postgres authority over a pool of connections that fails the test when a send
    holds two at once; `lease_writes.fenced_many` fails it when called at all."""
    w = _World()
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    @asynccontextmanager
    async def connection() -> AsyncIterator[_Conn]:
        assert w.held == 0, "a second pooled connection"
        w.held += 1
        try:
            yield _Conn(w)
        finally:
            w.held -= 1

    def no_fence(*_: Any, **__: Any) -> Any:
        raise AssertionError("a content send takes no fence under Postgres")

    real_lock = refusals.lock_postgres

    async def lock(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        w.log.append("lock")
        await real_lock(conn, rows, **kwargs)
        if w.on_lock is not None:
            await w.on_lock()

    real_check = refusals.check_postgres

    async def check(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        w.log.append("check")
        await real_check(conn, rows, **kwargs)

    monkeypatch.setattr(pg, "connection", connection)
    monkeypatch.setattr(lease_writes, "fenced_many", no_fence)
    monkeypatch.setattr(refusals, "lock_postgres", lock)
    monkeypatch.setattr(refusals, "check_postgres", check)
    return w


def _row(table: str, *, org: str = "o", namespace: str = "ns") -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": org,
        "namespace": namespace,
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
    }
    if table == "loom.memory_user_corrections":
        return {**row, "claim": "the side door code is 4417"}
    return {**row, "content": "the side door code is 4417"}


async def _send(world: _World, table: str = "loom.memory_evidence", **row: Any) -> None:
    await refusals.insert_content_rows(_CH(world), table, [_row(table, **row)])


@pytest.mark.parametrize("table", _TABLES)
async def test_a_content_send_commits_its_row_first_and_closes_it_last(
    world: _World, table: str
) -> None:
    """The row commits in a statement of its own, the insert runs in the transaction that
    took the refusal locks and checked them, and the row goes as its last statement."""
    await _send(world, table)
    assert world.log == ["open", "BEGIN", "lock", "check", "insert", "close", "COMMIT"]
    assert world.landed and world.rows == {}


async def test_a_send_over_two_orgs_opens_and_closes_a_row_per_pair_in_one_statement(
    world: _World,
) -> None:
    opened: list[set[tuple[str, str, uuid.UUID]]] = []
    real_insert = _CH.insert

    async def insert(self: _CH, table: str, rows: Any, **kw: Any) -> None:
        opened.append(set(world.rows))
        await real_insert(self, table, rows, **kw)

    rows = [_row("loom.memory_chunks", org=o, namespace=n) for o, n in [("o", "a"), ("p", "b")]]
    with pytest.MonkeyPatch.context() as m:
        m.setattr(_CH, "insert", insert)
        await refusals.insert_content_rows(_CH(world), "loom.memory_chunks", [*rows, rows[0]])
    ((first, second),) = [sorted(o) for o in opened]
    assert [first[:2], second[:2]] == [("o", "a"), ("p", "b")] and first[2] == second[2]
    assert world.log.count("open") == 1 and world.log.count("close") == 1
    assert world.rows == {}


@pytest.mark.parametrize(
    "refusal",
    [
        pytest.param({"locked": True}, id="refusal-locked"),
        pytest.param({"policy": [_ERASURE]}, id="erasure-unfinished"),
        pytest.param(
            {"policy": [{"held_kind": "namespace", "holder": "", "kind": "value", "units": 0}]},
            id="forgotten",
        ),
    ],
)
async def test_a_refused_send_sends_nothing_and_discards_its_row(
    world: _World, refusal: dict[str, Any]
) -> None:
    for name, value in refusal.items():
        setattr(world, name, value)
    with pytest.raises((refusals.RefusalLocked, BackendUnavailableError, ValidationError)) as e:
        await _send(world)
    if "locked" in refusal:
        assert isinstance(e.value, refusals.RefusalLocked)
    elif refusal["policy"] == [_ERASURE]:
        assert isinstance(e.value, refusals.ErasureUnfinished)
    else:
        assert isinstance(e.value, ValidationError)
    assert "insert" not in world.log and world.landed == []
    assert world.log[-1] == "discard" and world.rows == {}


async def test_a_refusal_past_the_write_deadline_still_discards(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`pg.execute` refuses an insert past the request's write deadline, not a delete."""
    world.locked = True
    logged_lock = refusals.lock_postgres

    async def lock(conn: _Conn, rows: Any, **kwargs: Any) -> None:
        write_deadline._deadline.set(time.monotonic() - 1)  # passed once the row opened
        await logged_lock(conn, rows, **kwargs)

    monkeypatch.setattr(refusals, "lock_postgres", lock)
    try:
        with pytest.raises(refusals.RefusalLocked):
            await _send(world)
    finally:
        write_deadline.clear()
    assert world.log[-1] == "discard" and world.rows == {}


async def test_checks_that_outlast_the_lease_send_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda _s, _started: time.monotonic() + 0.05)

    async def slow() -> None:
        await asyncio.sleep(0.1)

    world.on_lock = slow
    with pytest.raises(BackendUnavailableError, match="no statement starts past it") as e:
        await _send(world)
    assert e.value.extra["outcome_unknown"] is False
    assert "insert" not in world.log and world.rows == {}
    assert world.log[-1] == "discard"


@pytest.mark.parametrize("error", [BackendTimeoutError("write"), asyncio.CancelledError()])
async def test_an_insert_that_may_still_land_leaves_its_row(
    world: _World, error: BaseException
) -> None:
    world.insert_fails = error
    with pytest.raises(type(error)):
        await _send(world)
    assert world.log == ["open", "BEGIN", "lock", "check", "insert", "ROLLBACK"]
    assert len(world.rows) == 1


async def _block(world: _World, marks: list[bool], fail: BaseException) -> None:
    async with content_deliveries.sending([("o", "ns")], 30) as send:
        for value in marks:
            send(value)
        raise fail


async def test_sending_acts_on_the_last_mark(world: _World) -> None:
    with pytest.raises(RuntimeError):
        await _block(world, [True, False], RuntimeError())
    assert world.rows == {}  # everything it sent answered
    with pytest.raises(RuntimeError):
        await _block(world, [True], RuntimeError())
    assert len(world.rows) == 1  # a statement may still be running


async def test_a_mark_past_the_deadline_records_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_lease, "lease_deadline", lambda _s, _started: time.monotonic() + 0.05)
    with pytest.raises(BackendUnavailableError):
        async with content_deliveries.sending([("o", "ns")], 30) as send:
            send(True)
            send(False)
            await asyncio.sleep(0.1)
            send(True)
    assert world.rows == {}


async def test_a_discard_runs_to_its_end_through_a_second_cancel(world: _World) -> None:
    world.delete_hold = asyncio.Event()
    entered = asyncio.Event()

    async def block() -> None:
        async with content_deliveries.sending([("o", "ns")], 30):
            entered.set()
            await asyncio.sleep(30)  # the lock wait, with the last mark False

    task = asyncio.create_task(block())
    await entered.wait()
    task.cancel()
    await world.delete_started.wait()
    task.cancel()
    await asyncio.sleep(0.05)
    assert len(world.rows) == 1
    world.delete_hold.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert world.rows == {}


async def test_an_open_whose_answer_is_lost_discards_its_row(world: _World) -> None:
    world.open_fails = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    with pytest.raises(pg.PostgresUnavailableError):
        await _send(world)
    assert world.log == ["open", "discard"] and world.rows == {}


async def test_an_open_cancelled_after_its_row_committed_discards_it(world: _World) -> None:
    world.open_hold = asyncio.Event()
    task = asyncio.create_task(_send(world))
    await asyncio.sleep(0.05)
    assert len(world.rows) == 1  # committed, its answer not back yet
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert world.log == ["open", "discard"] and world.rows == {}


async def test_a_failed_discard_leaves_the_row_and_the_sends_error(world: _World) -> None:
    world.locked = True
    world.delete_fails = pg.PostgresUnavailableError("Postgres did not answer")
    with pytest.raises(refusals.RefusalLocked):
        await _send(world)
    assert len(world.rows) == 1


async def test_a_send_is_a_delivery_or_content_not_both(world: _World) -> None:
    with pytest.raises(ValueError, match="not both"):
        async with refusals.publication(_CH(world), [], delivered=True, content=True):
            pass


async def test_under_clickhouse_alone_a_content_send_keeps_its_fence(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Statement for statement as before: the fence over its rows' stripes, no Postgres."""
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    fences: list[dict[str, Any]] = []

    @asynccontextmanager
    async def fenced_many(names: list[str], **kwargs: Any) -> AsyncIterator[Any]:
        fences.append({"names": names, **kwargs})
        yield lambda _v: None

    def no_pg() -> Any:
        raise AssertionError("ClickHouse alone opens no Postgres connection")

    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(pg, "connection", no_pg)
    row = _row("loom.memory_evidence")
    await refusals.insert_content_rows(_CH(world), "loom.memory_evidence", [row])
    (fence,) = fences
    policy = refusals.content_policy_row(row, refusals._raw_content_values(row))
    assert fence["slots"] == refusals.fence_slots([policy])
    assert world.log == ["insert"] and world.rows == {}


# The statements, each by the primary key or a prefix of it


def test_open_reads_and_deletes_no_row() -> None:
    sql = content_deliveries._OPEN
    assert sql.startswith("INSERT INTO loom.content_deliveries") and "unnest" in sql
    assert "DELETE" not in sql and "WHERE" not in sql


def test_close_discard_and_the_poll_name_each_row_by_its_key() -> None:
    for sql in (content_deliveries._DELETE, content_deliveries._STILL_THERE):
        assert "WHERE (org, namespace, token) IN" in sql and "unnest" in sql


async def test_in_scope_binds_the_insert_bound_and_adds_it_to_lands_by(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        calls.append((sql, args))
        return [{"namespace": "ns", "token": uuid.UUID(int=1), "left_s": 2.0}]

    monkeypatch.setattr(pg, "fetch", fetch)
    bound = pg.insert_bound_s()
    before = time.monotonic()
    (row,) = await content_deliveries.in_scope("o", ["ns"])
    assert before + 2 + bound <= row.lands_by <= time.monotonic() + 2 + bound
    await content_deliveries.in_scope("o", None)
    assert calls == [
        (content_deliveries._IN_NAMESPACES, ("o", bound, ["ns"])),
        (content_deliveries._IN_ORG, ("o", bound)),
    ]


async def test_wait_gone_ends_when_the_row_goes_and_at_its_bound_or_until(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    there: set[uuid.UUID] = {uuid.UUID(int=1)}

    async def fetch(sql: str, org: str, names: list[str], tokens: list[uuid.UUID]) -> Any:
        assert sql == content_deliveries._STILL_THERE
        return [
            {"namespace": n, "token": t} for n, t in zip(names, tokens, strict=True) if t in there
        ]

    monkeypatch.setattr(pg, "fetch", fetch)
    now = time.monotonic()
    row = content_deliveries.InFlight("ns", uuid.UUID(int=1), now + 30)
    asyncio.get_running_loop().call_later(0.2, there.clear)
    assert await content_deliveries.wait_gone("o", [row]) == []
    assert 0.2 <= time.monotonic() - now < 1
    there.add(row.token)
    short = row._replace(lands_by=time.monotonic() + 0.3)
    assert await content_deliveries.wait_gone("o", [short]) == []
    left = await content_deliveries.wait_gone("o", [row], until=time.monotonic() + 0.2)
    assert left == [row]


async def test_a_correction_insert_is_refused_by_an_open_erasure(world: _World) -> None:
    from server.memory.store import user_corrections

    world.policy = [_ERASURE]
    event = user_corrections.event_row(
        org="o", namespace="ns", user_id="u", kind="correction", claim="retired copper lark"
    )
    with pytest.raises(refusals.ErasureUnfinished):
        await user_corrections.insert([event], ch=_CH(world))
    assert "insert" not in world.log and world.log[-1] == "discard" and world.rows == {}


# The erasure's Postgres step: one read before its pages, one wait beside the leases'


@pytest.mark.parametrize(
    ("namespaces", "user_id", "read"),
    [
        pytest.param(["a", "b"], None, ["a", "b"], id="namespace"),
        pytest.param(None, "u", None, id="user"),
    ],
)
async def test_an_erasure_reads_the_rows_once_and_waits_for_those_it_read(
    monkeypatch: pytest.MonkeyPatch, namespaces: list[str] | None, user_id: str | None, read: Any
) -> None:
    """A namespace erasure reads its namespaces' rows, a user erasure every row of the
    org, once, before its pages. A row opened later is not waited for: its send meets the
    open ledger row. The wait ends when the row it read goes, and a namespace erasure
    deletes its markers after it."""
    from server.erasure.store import steps_pg

    first, later = uuid.UUID(int=1), uuid.UUID(int=2)
    there = {("a", first)}
    log: list[Any] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql == content_deliveries._STILL_THERE:
            asked = set(zip(args[1], args[2], strict=True))
            return [{"namespace": n, "token": t} for n, t in there & asked]
        log.append(("in_scope", args[0], args[2] if len(args) > 2 else None))
        return [{"namespace": n, "token": t, "left_s": 30.0} for n, t in there]

    async def pages(org: str, names: Any, user: Any) -> tuple[int, list[float]]:
        log.append("pages")
        there.add(("b", later))  # a send opens its row after the read
        asyncio.get_running_loop().call_later(0.2, there.discard, ("a", first))
        return 3, []

    class _Conn:
        @asynccontextmanager
        async def transaction(self) -> AsyncIterator[None]:
            yield

        async def execute(self, sql: str, *args: Any) -> None:
            assert sql == steps_pg._DELETE_MARKERS and ("a", first) not in there
            log.append("markers")

    @asynccontextmanager
    async def dedicated(**_k: Any) -> AsyncIterator[_Conn]:
        yield _Conn()

    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_erase_once", pages)
    started = time.monotonic()
    assert await steps_pg._erase("o", namespaces, user_id) == 3
    markers = ["markers"] if user_id is None else []
    assert log == [("in_scope", "o", read), "pages", *markers]
    assert 0.2 <= time.monotonic() - started < 2  # ended by the row it read, not the later one


# A vector send no memory delivery owes: a search document, a fence, a retirement


class _Vectors:
    """What a vector send reads besides `_World`: the authority's heads, the live search
    documents ClickHouse holds, and the inserts and orphan deletes it sent, each with
    whether it ran under a lease."""

    def __init__(self, world: _World) -> None:
        self.world = world
        self.heads: dict[Any, dict[str, Any]] = {}
        self.live: list[dict[str, Any]] = []
        self.sent: list[tuple[str, bool]] = []
        self.delete_fails: BaseException | None = None
        self.shared: list[dict[str, Any]] = []


class _VectorCH:
    """ClickHouse holding `live` search documents: each insert lands, and an orphan delete
    is logged as `retire`."""

    def __init__(self, vectors: _Vectors) -> None:
        self.vectors, self.world = vectors, vectors.world

    async def insert(self, table: str, rows: Any, **_: Any) -> None:
        self.world.log.append("insert")
        self.vectors.sent.append((table, rmt_carry.sent_under_lease()))
        self.world.landed.extend(dict(r) for r in rows)

    async def query_one(self, *_: Any, **__: Any) -> Any:
        return None

    async def query_all(self, sql: str, *_: Any, **__: Any) -> list[Any]:
        if "FROM loom.memory_embeddings" in sql and "JOIN" not in sql:
            return [dict(r) for r in self.vectors.live]
        return []

    async def execute(self, sql: str, *_: Any, **__: Any) -> None:
        if sql.startswith("DELETE FROM loom.memory_embeddings"):
            self.world.log.append("retire")
            self.vectors.sent.append(("retire", rmt_carry.sent_under_lease()))
            if self.vectors.delete_fails is not None:
                raise self.vectors.delete_fails


@pytest.fixture
def vectors(world: _World, monkeypatch: pytest.MonkeyPatch) -> _Vectors:
    v = _Vectors(world)

    async def heads(keys: Any, **_: Any) -> dict[Any, dict[str, Any]]:
        return {k: v.heads[k] for k in keys if k in v.heads}

    async def heads_on_connection(conn: Any, keys: Any, *, lock: bool = False) -> Any:
        world.log.append("heads" if lock else "unlocked heads")
        return await heads(keys)

    async def no_targets(rows: Any) -> dict[str, Any]:
        return {}

    async def index_rows(rows: Any, targets: Any, **_: Any) -> None:
        world.log.append("index")

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    async def repair(rows: Any, **_: Any) -> list[dict[str, Any]]:
        v.shared.extend(rows)
        return list(rows)

    monkeypatch.setattr(pg_memory, "heads_by_keys", heads)
    monkeypatch.setattr(pg_memory, "heads_on_connection", heads_on_connection)
    monkeypatch.setattr(vector_index, "read_targets", no_targets)
    monkeypatch.setattr(vector_index, "write_index_rows", index_rows)
    monkeypatch.setattr(refusals.index_state, "request_purge", nothing)
    monkeypatch.setattr(shared, "repair_shared_embeddings", repair)
    monkeypatch.setattr(inserts, "_default_client", lambda: _VectorCH(v))
    return v


def _head(
    vectors: _Vectors, namespace: str = "ns", key: str = "k", session_id: str = "-"
) -> dict[str, Any]:
    """A live memory row the authority holds as its key's head, at version 200."""
    row = build_memory_version_row(
        _memory_row(namespace=namespace, memory_key=key, session_id=session_id, version=200)
    )
    row["content_sha256"] = sha256_value(served_row_value(row))
    vectors.heads[identity_key(row)] = row
    return row


def _document(head: dict[str, Any], **over: Any) -> dict[str, Any]:
    doc = search_document_row(
        head, embedding_model="m", embedding=[0.5], key_embedding=[], key_text="", excerpt="x"
    )
    return {**doc, **over}


def _gone(vectors: _Vectors, namespace: str) -> dict[str, Any]:
    """A live search document at version 100 whose key has no head any more."""
    head = _head(vectors, namespace, key="gone")
    del vectors.heads[identity_key(head)]
    return _document(head, version=100)


async def test_a_vector_send_commits_its_row_first_and_closes_it_last(vectors: _Vectors) -> None:
    """Under the row's lease: the index rows and the search documents, sent in the
    transaction that took the refusal locks and the head locks and checked them."""
    world = vectors.world
    await inserts.insert_embedding_rows([_document(_head(vectors))], ch=_VectorCH(vectors))
    assert world.log == [
        "open",
        "BEGIN",
        "lock",
        "heads",
        "check",
        "index",
        "insert",
        "close",
        "COMMIT",
    ]
    assert vectors.sent == [("loom.memory_embeddings", True)]
    assert len(world.landed) == 1 and world.rows == {}


async def test_a_vector_send_over_two_orgs_opens_a_row_per_pair(vectors: _Vectors) -> None:
    heads = [_head(vectors), {**_head(vectors, namespace="b"), "org": "p"}]
    vectors.heads = {identity_key(h): h for h in heads}
    opened: list[set[tuple[str, str]]] = []

    async def index_rows(rows: Any, targets: Any, **_: Any) -> None:
        opened.append({(o, n) for o, n, _ in vectors.world.rows})

    with pytest.MonkeyPatch.context() as m:
        m.setattr(vector_index, "write_index_rows", index_rows)
        docs = [_document(h) for h in vectors.heads.values()]
        await inserts.insert_embedding_rows(docs, ch=_VectorCH(vectors))
    assert opened == [{("o", "ns"), ("p", "b")}]
    assert vectors.world.log.count("open") == 1 and vectors.world.rows == {}


def _held(namespace: str = "ns") -> dict[str, Any]:
    return {**_ERASURE, "erasure_value": namespace}


@pytest.mark.parametrize("refused_at", ["the next tombstone", "the check", "a forgotten value"])
async def test_a_refused_retirement_discards_the_rows_once_its_delete_answered(
    vectors: _Vectors, refused_at: str
) -> None:
    """The orphan delete of a tombstone whose head is gone answered, then a later check
    of the same send refuses it: nothing it sent can still land, so both pairs' rows go."""
    world = vectors.world
    tombstone = {**_gone(vectors, "a"), "tombstoned_at": _memory_row().created_at, "version": 300}
    if refused_at == "the next tombstone":
        held = _head(vectors)
        second = {**_document(held), "tombstoned_at": held["created_at"]}
        world.policy = [_held()]
    elif refused_at == "the check":
        second = _document(_head(vectors))
        world.policy = [_held()]
    else:
        second = _document(_head(vectors))
        world.policy = [{"held_kind": "namespace", "holder": "", "kind": "value", "units": 0}]
    with pytest.raises((refusals.ErasureUnfinished, ValidationError)) as e:
        await inserts.insert_embedding_rows([tombstone, second], ch=_VectorCH(vectors))
    if refused_at == "a forgotten value":
        assert isinstance(e.value, ValidationError)
    else:
        assert isinstance(e.value, refusals.ErasureUnfinished)
    assert world.log.count("retire") == 1 and "insert" not in world.log
    assert world.log[-2:] == ["ROLLBACK", "discard"] and world.rows == {}
    assert vectors.sent == [("retire", True)]


async def test_a_retirement_whose_delete_may_still_run_leaves_the_rows(vectors: _Vectors) -> None:
    vectors.delete_fails = BackendTimeoutError("write")
    tombstone = {**_gone(vectors, "a"), "tombstoned_at": _memory_row().created_at, "version": 300}
    second = _document(_head(vectors))
    with pytest.raises(BackendTimeoutError):
        await inserts.insert_embedding_rows([tombstone, second], ch=_VectorCH(vectors))
    assert vectors.world.log[-1] == "ROLLBACK"
    assert {(o, n) for o, n, _ in vectors.world.rows} == {("o", "a"), ("o", "ns")}


async def test_the_embedding_workers_resends_of_a_refused_retirement_leave_no_row(
    vectors: _Vectors,
) -> None:
    from server.memory.workers import embedding

    world = vectors.world
    world.policy = [_held()]
    tombstone = {**_gone(vectors, "a"), "tombstoned_at": _memory_row().created_at, "version": 300}
    held = _head(vectors)
    second = {**_document(held), "tombstoned_at": held["created_at"]}
    assert await embedding._insert([tombstone, second]) == [tombstone]
    assert world.log.count("open") == 3 and world.log.count("discard") == 2
    assert world.rows == {}


async def test_the_embedding_worker_lands_the_namespace_an_erasure_does_not_hold(
    vectors: _Vectors,
) -> None:
    """Refused together, then a namespace at a time: the held namespace's row is
    discarded with nothing sent, and the other's documents land."""
    from server.memory.workers import embedding

    world = vectors.world
    world.policy = [_held()]
    free, held = _document(_head(vectors, "a")), _document(_head(vectors))
    assert await embedding._insert([free, held]) == [free]
    assert [r["namespace"] for r in world.landed] == ["a"]
    assert world.log.count("open") == 3 and world.log.count("discard") == 2
    assert world.rows == {}


async def test_the_embedding_worker_lands_the_sessions_an_erasure_does_not_hold(
    vectors: _Vectors,
) -> None:
    from server.memory.workers import embedding

    world = vectors.world
    world.policy = [
        {**_ERASURE, "erasure_type": "session", "erasure_value": _session_scope("ns", "s1")}
    ]
    docs = [_document(_head(vectors, key=s, session_id=s)) for s in ("s1", "s2")]
    assert await embedding._insert(docs) == [docs[1]]
    assert [r["session_id"] for r in world.landed] == ["s2"]
    # together, the namespace, then each session; the session erasure refuses three
    assert world.log.count("open") == 4 and world.log.count("discard") == 3
    assert world.rows == {}


def _session_scope(namespace: str, session_id: str) -> str:
    return json.dumps({"namespace": namespace, "session_id": session_id})


async def _reject_hash(vectors: _Vectors, ch: Any) -> int:
    head = _head(vectors)
    head["status"] = "rejected"
    vectors.live = [_document(head, version=100, status="active")]
    item = (identity_key(head), 300, head["content_sha256"])
    return await embeddings.reject_embedding_rows([item], ch=ch)


async def _copy_mirrors(vectors: _Vectors, ch: Any) -> int:
    head = _head(vectors)
    vectors.live = [_document(head)]
    key, sha = identity_key(head), head["content_sha256"]
    wanted = {key: entities.Extracted(200, sha, ["Lark"])}
    existing = {key: _memory_row(version=200, content_sha256=sha)}
    return await entities._copy_mirrors(wanted, existing, ch)


async def _heal(vectors: _Vectors, ch: Any) -> int:
    head = _head(vectors)
    vectors.live = [_document(head)]
    pair = {**{c: head[c] for c in ("org", "namespace", "agent", "user_id", "session_id")}}
    pair |= {"memory_key": head["memory_key"], "entities": ["Lark"]}

    class _Pairs(_VectorCH):
        async def query_all(self, sql: str, *a: Any, **kw: Any) -> list[Any]:
            return [pair] if "JOIN" in sql else await super().query_all(sql, *a, **kw)

    return await entities.heal_divergent_entities(ch=_Pairs(vectors))


# The vector senders test_delivery_sends_unfenced.py does not cover.
_SENDERS = {
    "reject_embedding_rows, a hash": _reject_hash,
    "entities._copy_mirrors": _copy_mirrors,
    "heal_divergent_entities": _heal,
}


@pytest.mark.parametrize("sender", list(_SENDERS))
async def test_each_vector_sender_commits_a_content_row_and_takes_no_fence(
    vectors: _Vectors, sender: str
) -> None:
    world = vectors.world
    assert await _SENDERS[sender](vectors, _VectorCH(vectors)) == 1
    assert ("loom.memory_embeddings", True) in vectors.sent
    assert world.log[0] == "open" and world.log.count("open") == world.log.count("close")
    assert world.rows == {}


@pytest.mark.parametrize("sender", list(_SENDERS))
async def test_under_clickhouse_alone_each_vector_sender_keeps_its_fence(
    vectors: _Vectors, monkeypatch: pytest.MonkeyPatch, sender: str
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    fences: list[dict[str, Any]] = []

    @asynccontextmanager
    async def fenced_many(names: list[str], **kwargs: Any) -> AsyncIterator[Any]:
        fences.append({"names": names, **kwargs})
        yield lambda _v: None

    def no_pg() -> Any:
        raise AssertionError("ClickHouse alone opens no Postgres connection")

    monkeypatch.setattr(lease_writes, "fenced_many", fenced_many)
    monkeypatch.setattr(pg, "connection", no_pg)
    await _SENDERS[sender](vectors, _VectorCH(vectors))
    assert len(fences) == 1 and fences[0]["slots"]
    assert vectors.world.rows == {} and "open" not in vectors.world.log


async def test_a_delivered_vector_send_writes_no_content_row(vectors: _Vectors) -> None:
    with pg_lease.leased(time.monotonic() + 30):
        await inserts.insert_embedding_rows(
            [_document(_head(vectors))], ch=_VectorCH(vectors), delivered=True
        )
    assert vectors.world.log == ["BEGIN", "lock", "heads", "check", "index", "insert", "COMMIT"]


async def test_a_shared_row_still_goes_to_its_repair(vectors: _Vectors) -> None:
    mine = _document(_head(vectors))
    promoted = {**_document(_head(vectors, key="s")), "scope": "shared"}
    await inserts.insert_embedding_rows([mine, promoted], ch=_VectorCH(vectors))
    assert vectors.shared == [promoted]
    assert [r["memory_key"] for r in vectors.world.landed] == [mine["memory_key"]]
    assert vectors.world.log.count("open") == 1 and vectors.world.rows == {}
