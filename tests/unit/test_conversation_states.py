"""The conversation message heads under the Postgres authority, with their stores faked:
the publish loop's landed hook (server/workers/pg_publish_jobs.py), the kind's publisher
and read-your-writes probe (server/knowledge/app/state_publish.py), who a head's
publication names, the retention walk (server/knowledge/app/state_retention.py), which
heads a ClickHouse restore writes onto the embeddings again
(server/knowledge/app/state_restore.py), and the ClickHouse-only paths none of them
touches. The statements run against Postgres and
ClickHouse in tests/integration/test_conversation_states_pg.py; the concurrency they rely
on is modelled in tests/unit/test_conversation_states_model.py."""

from __future__ import annotations

import asyncio
import bisect
import contextlib
from collections.abc import AsyncIterator, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from server.core import ch, jobs, pg, pg_lease
from server.erasure.app import saga_steps
from server.erasure.store import census, steps_pg
from server.knowledge.app import state_publish, state_restore, state_retention, thread_retention
from server.knowledge.store import conversations as conversation_store
from server.knowledge.store import pg_conversation_states as states
from server.settings import settings
from server.storage import retention_overrides
from server.workers import pass_context
from server.workers import pg_publish_jobs as loop
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

FAR = 10**9.0
AT = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)


def _job(
    thread_id: str = "t", *, saver: str = "-", keys: Sequence[tuple[str, str]] = ()
) -> jobs.Job:
    return jobs.Job(
        org="o",
        id=uuid4(),
        kind=state_publish.KIND,
        namespace="n",
        payload={
            "thread_id": thread_id,
            "keys": [list(k) for k in keys or [("a", "m1")]],
            "users": {} if saver == "-" else {saver: {}},
        },
        attempts=1,
        token=1,
        deadline=FAR,
    )


def _head(msg_id: str = "m1", **kw: Any) -> states.Head:
    fields: dict[str, Any] = {
        "org": "o",
        "namespace": "n",
        "thread_id": "t",
        "agent": "a",
        "msg_id": msg_id,
        "user_id": "-",
        "is_saved": False,
        "saved_at": None,
        "tombstoned_at": None,
        "summary_msg_id": "",
        "released_by": "",
        "released_ts": None,
        "ts": AT,
        "version": 7,
    }
    return states.Head(**{**fields, **kw})


# -- who a publication names ---------------------------------------------------------------


def test_a_head_names_its_saver_and_a_release_its_releaser_until_a_tombstone_holds_it() -> None:
    assert _head(user_id="u", is_saved=True).saver == "u"
    assert _head(user_id="u").saver == "u"  # a kept claim
    assert _head().saver == "-"
    assert _head(released_by="u").saver == "u"
    # Its releaser's erasure must not fence the tombstone that deletes the head on landing.
    assert _head(released_by="u", tombstoned_at=AT).saver == "-"


async def test_a_job_per_thread_and_saver_names_its_thread_at_the_top(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enqueued: list[tuple[str, dict[str, Any]]] = []

    async def enqueue(org: str, kind: str, payload: dict[str, Any], **kw: Any) -> None:
        enqueued.append((kind, payload))

    monkeypatch.setattr(jobs, "enqueue", enqueue)
    heads = [
        _head("m1", tombstoned_at=AT),
        _head("m2", tombstoned_at=AT, user_id="u"),
        _head("m3", tombstoned_at=AT),
        _head("m4", thread_id="t2", user_id="v", is_saved=True),
    ]
    assert await states.publish(None, "o", "n", heads, held=False) == []
    assert enqueued == [
        (state_publish.KIND, {"thread_id": "t", "keys": [["a", "m1"], ["a", "m3"]], "users": {}}),
        (state_publish.KIND, {"thread_id": "t", "keys": [["a", "m2"]], "users": {"u": {}}}),
        (state_publish.KIND, {"thread_id": "t2", "keys": [["a", "m4"]], "users": {"v": {}}}),
    ]


# -- the publisher ---------------------------------------------------------------------------


@pytest.fixture
def heads(monkeypatch: pytest.MonkeyPatch) -> dict[tuple[str, str, states.Key], states.Head]:
    stored: dict[tuple[str, str, states.Key], states.Head] = {}

    @contextlib.asynccontextmanager
    async def durable_transaction() -> AsyncIterator[None]:
        yield None

    async def read_by_keys(keys: Sequence[Any], *, conn: Any = None) -> dict[Any, states.Head]:
        return {k: stored[k] for k in keys if k in stored}

    monkeypatch.setattr(pg, "durable_transaction", durable_transaction)
    monkeypatch.setattr(states, "read_by_keys", read_by_keys)
    return stored


async def test_a_job_sends_each_head_that_still_names_its_saver(
    heads: dict[tuple[str, str, states.Key], states.Head],
) -> None:
    for head in (_head("m1", tombstoned_at=AT), _head("m2", user_id="u", is_saved=True)):
        heads[("o", "n", head.key)] = head
    job = _job(keys=[("a", "m1"), ("a", "m2"), ("a", "gone")])
    pages = [rows async for rows in state_publish.publish_rows([job], 10)]
    # m2 is now u's: u's job sends it, under u's erasure's fence.
    assert [[r["msg_id"] for r in rows] for rows in pages] == [["m1"]]
    [row] = pages[0]
    assert row == {
        "org": "o",
        "namespace": "n",
        "thread_id": "t",
        "agent": "a",
        "msg_id": "m1",
        "user_id": "-",
        "is_saved": False,
        "saved_at": None,
        "tombstoned_at": AT.replace(tzinfo=None),
        "summary_msg_id": "",
        "ts": AT.replace(tzinfo=None),
        "version": 7,
    }


async def test_a_page_holds_at_most_its_rows_however_many_keys_one_job_names(
    heads: dict[tuple[str, str, states.Key], states.Head], monkeypatch: pytest.MonkeyPatch
) -> None:
    reads: list[int] = []
    read_by_keys = states.read_by_keys

    async def counted(keys: Sequence[Any], *, conn: Any = None) -> dict[Any, states.Head]:
        reads.append(len(keys))
        return await read_by_keys(keys, conn=conn)

    monkeypatch.setattr(states, "read_by_keys", counted)
    for i in range(5):
        head = _head(f"m{i}", tombstoned_at=AT)
        heads[("o", "n", head.key)] = head
    batch = [_job(keys=[("a", f"m{i}") for i in range(4)]), _job(keys=[("a", "m4")])]
    pages = [rows async for rows in state_publish.publish_rows(batch, 2)]
    assert [[r["msg_id"] for r in rows] for rows in pages] == [["m0", "m1"], ["m2", "m3"], ["m4"]]
    assert reads == [2, 2, 1]


async def test_the_completion_deletes_only_the_unclaimed_tombstones_ended_jobs_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deleted: list[list[states.Sent]] = []

    async def delete_landed(conn: Any, sent: Sequence[states.Sent]) -> int:
        deleted.append(list(sent))
        return len(sent)

    monkeypatch.setattr(states, "delete_landed", delete_landed)
    landed = state_publish.PUBLISHER.landed
    assert landed is not None
    rows = [
        state_publish.head_row(_head("m1", tombstoned_at=AT)),
        state_publish.head_row(_head("m2", tombstoned_at=AT, user_id="u")),
        state_publish.head_row(_head("m3", user_id="u", is_saved=True)),
        state_publish.head_row(_head("m4", tombstoned_at=AT)),
    ]
    picked = [p for p in map(landed.pick, rows) if p is not None]
    assert picked == [("o", "n", "t", "a", "m1", 7), ("o", "n", "t", "a", "m4", 7)]
    # The job naming m4 did not end: its token moved, and its later run deletes the head.
    await landed.completed(None, [_job(keys=[("a", "m1")])], picked)
    assert deleted == [[("o", "n", "t", "a", "m1", 7)]]


# -- the shared loop's landed hook -----------------------------------------------------------


class _Calls:
    def __init__(self) -> None:
        self.order: list[str] = []
        self.completed: list[tuple[Any, list[jobs.Job], list[Any]]] = []


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> _Calls:
    seen = _Calls()

    async def insert(table: str, rows: list[dict[str, Any]]) -> None:
        seen.order.append(f"insert {len(rows)}")

    async def complete_many(batch: Sequence[jobs.Job], *, conn: Any = None) -> list[jobs.Job]:
        seen.order.append(f"complete conn={conn is not None}")
        return list(batch[1:])  # the first job's token moved

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[str]:
        seen.order.append("begin")
        yield "conn"
        seen.order.append("commit")

    monkeypatch.setattr(loop, "insert", insert)
    monkeypatch.setattr(jobs, "complete_many", complete_many)
    monkeypatch.setattr(pg, "transaction", transaction)
    return seen


def _rows_publisher(landed: loop.Landed | None) -> loop.Publisher:
    async def rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
        yield [{"id": i} for i in range(len(batch))]

    return loop.Publisher("k", "loom.k", rows, landed=landed)


def _landed(calls: _Calls) -> loop.Landed:
    async def sent(rows: list[dict[str, Any]]) -> None:
        calls.order.append(f"sent {len(rows)}")

    async def completed(conn: Any, ended: list[jobs.Job], picked: list[Any]) -> None:
        calls.order.append("completed")
        calls.completed.append((conn, ended, picked))

    return loop.Landed(lambda row: row["id"], sent, completed)


async def test_the_landed_hook_runs_in_the_completion_with_the_jobs_it_ended(calls: _Calls) -> None:
    batch = [_job(), _job()]
    result = loop.PublishRun()
    assert await loop._publish(_rows_publisher(_landed(calls)), batch, result)
    assert calls.order == [
        "insert 2",
        "sent 2",
        "begin",
        "complete conn=True",
        "completed",
        "commit",
    ]
    assert calls.completed == [("conn", batch[1:], [0, 1])]
    assert result.completed == 1


async def test_a_publisher_with_no_landed_hook_ends_its_jobs_in_one_statement(
    calls: _Calls,
) -> None:
    result = loop.PublishRun()
    assert await loop._publish(_rows_publisher(None), [_job(), _job()], result)
    assert calls.order == ["insert 2", "complete conn=False"]


async def test_a_held_send_past_its_lease_raises_publication_pending(
    calls: _Calls, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refused(table: str, rows: list[dict[str, Any]]) -> None:
        raise ch.LateSendError("late")

    monkeypatch.setattr(loop, "insert", refused)
    with pytest.raises(pg_lease.PublicationPending):
        await loop.publish_held(_rows_publisher(_landed(calls)), [_job()])
    assert "begin" not in calls.order  # the job stays running until its lease ends


async def test_a_held_completion_that_fails_is_left_to_the_delivery_pass(
    calls: _Calls, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(batch: Sequence[jobs.Job], *, conn: Any = None) -> list[jobs.Job]:
        raise ConnectionError("down")

    monkeypatch.setattr(jobs, "complete_many", broken)
    await loop.publish_held(_rows_publisher(_landed(calls)), [_job()])
    assert calls.order[:2] == ["insert 1", "sent 1"]


# -- read-your-writes --------------------------------------------------------------------------


@pytest.fixture
def probes(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    asked: list[Any] = []
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(settings, "ch_read_your_writes_window_s", 20.0)

    async def marked_within(org: str, namespaces: Sequence[str], window_s: float) -> Any:
        asked.append((org, list(namespaces), window_s))
        answer = asked[0]
        if isinstance(answer, BaseException):
            raise answer
        return answer is True

    monkeypatch.setattr(states, "marked_within", marked_within)
    return asked


@pytest.mark.parametrize(("marked", "sequential"), [(True, True), (False, False)])
async def test_a_read_after_a_landed_publication_reads_sequentially(
    probes: list[Any], marked: bool, sequential: bool
) -> None:
    probes.append(marked)
    async with state_publish.conversation_reads("o", ["n"]):
        assert ch.sequential_reads_active() is sequential
    assert probes[1] == ("o", ["n"], 21.0)


async def test_a_failed_probe_reads_sequentially(probes: list[Any]) -> None:
    probes.append(ConnectionError("down"))
    async with state_publish.conversation_reads("o", ["n"]):
        assert ch.sequential_reads_active()


async def test_clickhouse_only_reads_send_no_probe(
    probes: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    async with state_publish.conversation_reads("o", ["n"]):
        assert not ch.sequential_reads_active()
    assert probes == []


# -- the retention walk ------------------------------------------------------------------------


class _Stores:
    """The heads' and the projection's oldest rows per namespace, and the turns'."""

    def __init__(self) -> None:
        self.heads: dict[tuple[str, str], datetime] = {}
        self.projected: dict[tuple[str, str], datetime] = {}
        self.turns: dict[tuple[str, str], datetime] = {}
        self.deletes: list[dict[str, Any]] = []
        self.head_deletes: list[tuple[str, str, datetime, int]] = []

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        if "ORDER BY org, namespace LIMIT 1" in sql:
            after = (params["org"], params["ns"])
            return next(
                ({"org": o, "namespace": n} for o, n in sorted(self.projected) if (o, n) > after),
                None,
            )
        # ClickHouse answers naive UTC times.
        key = (params["org"], params["ns"])
        c0 = params["c0"].replace(tzinfo=UTC)
        state = self.projected.get(key)
        turn = self.turns.get(key)
        return {
            "state": _naive(state) if state is not None and state < c0 else None,
            "turn": _naive(turn) if turn is not None and turn < c0 else None,
        }

    async def execute(self, sql: str, params: dict[str, Any]) -> None:
        assert sql.lstrip().startswith("DELETE FROM loom.conversation_states")
        assert "lightweight_deletes_sync = 2" in sql
        self.deletes.append(params)


@pytest.fixture
def stores(monkeypatch: pytest.MonkeyPatch) -> _Stores:
    s = _Stores()

    async def next_namespace(after: tuple[str, str]) -> tuple[str, str] | None:
        held = sorted(s.heads)
        i = bisect.bisect_right(held, after)
        return held[i] if i < len(held) else None

    async def oldest(org: str, namespace: str) -> datetime | None:
        return s.heads.get((org, namespace))

    async def clock_us() -> int:
        return 99

    async def delete_older(org: str, namespace: str, **kw: Any) -> int:
        s.head_deletes.append((org, namespace, kw["before_ts"], kw["before_version"]))
        return 0

    async def windows(_ch: Any) -> Any:
        return lambda org, ns: 0 if ns == "kept" else 30

    monkeypatch.setattr(states, "next_namespace", next_namespace)
    monkeypatch.setattr(states, "oldest", oldest)
    monkeypatch.setattr(states, "clock_us", clock_us)
    monkeypatch.setattr(states, "delete_older", delete_older)
    monkeypatch.setattr(thread_retention, "windows", windows)
    monkeypatch.setattr(state_retention, "_now", lambda: AT.timestamp())
    monkeypatch.setattr(state_retention, "_round", None)
    pass_context.begin("knowledge_pg_retention_sweep")
    return s


def _naive(at: datetime) -> datetime:
    return at.replace(tzinfo=None)


async def test_a_round_sends_the_projection_one_delete_for_every_namespace_it_swept(
    stores: _Stores,
) -> None:
    old = AT - timedelta(days=40)
    stores.heads[("o", "a")] = old
    stores.heads[("o", "kept")] = old  # a window of 0 keeps everything
    stores.heads[("o", "new")] = AT
    # A landed tombstone outlives its head: the walk finds it in the projection.
    stores.projected[("p", "b")] = old
    # The namespace still holds an older turn: the cutoff stops at it.
    stores.turns[("p", "b")] = old - timedelta(days=1)
    out = await state_retention.walk(stores, batch=10, until=FAR)
    assert out == thread_retention.Expired()
    cutoff = AT - timedelta(days=30)
    [delete] = stores.deletes
    assert delete == {
        "pairs": [("o", "a"), ("p", "b")],
        "newest": _naive(cutoff),
        "cs": [_naive(cutoff), _naive(old - timedelta(days=1))],
        "vs": [99, 99],
    }
    assert stores.head_deletes == [
        ("o", "a", cutoff, 99),
        ("p", "b", old - timedelta(days=1), 99),
    ]
    # The next pass within the day starts no new round.
    stores.heads[("o", "c")] = old
    assert await state_retention.walk(stores, batch=10, until=FAR) == thread_retention.Expired()
    assert len(stores.deletes) == 1


async def test_a_round_starts_again_a_day_after_the_last_began(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    stores.heads[("o", "a")] = AT - timedelta(days=40)
    await state_retention.walk(stores, batch=10, until=FAR)
    later = AT + timedelta(seconds=state_retention._ROUND_S)
    monkeypatch.setattr(state_retention, "_now", lambda: later.timestamp())
    await state_retention.walk(stores, batch=10, until=FAR)
    assert len(stores.deletes) == 2


async def test_a_round_past_its_budget_keeps_its_entries_for_the_next_pass(
    stores: _Stores, monkeypatch: pytest.MonkeyPatch
) -> None:
    for ns in ("a", "b"):
        stores.heads[("o", ns)] = AT - timedelta(days=40)
    ticks = iter([0.0, 2.0, 0.0, 0.0, 0.0])
    monkeypatch.setattr(state_retention, "_clock", lambda: next(ticks))
    out = await state_retention.walk(stores, batch=10, until=1.0)
    assert out.part_way and stores.deletes == []
    await state_retention.walk(stores, batch=10, until=1.0)
    assert [d["pairs"] for d in stores.deletes] == [[("o", "a"), ("o", "b")]]


async def test_a_round_over_more_namespaces_than_one_field_holds_sends_more_deletes(
    stores: _Stores,
) -> None:
    for i in range(4000):
        stores.heads[(f"org-{i:05d}", "default")] = AT - timedelta(days=40)
    await state_retention.walk(stores, batch=10, until=FAR)
    assert len(stores.deletes) > 1
    assert sum(len(d["pairs"]) for d in stores.deletes) == 4000


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_delete_takes_each_namespaces_rows_below_its_own_cutoff_and_clock() -> None:
    """Each namespace keeps its rows at or past its own cutoff or clock, and a namespace
    the round did not sweep keeps every row."""
    rows = [
        # (org, namespace, msg_id, ts, version)
        ("o", "a", "gone", "2026-01-10 00:00:00", 5),
        ("o", "a", "late", "2026-01-10 00:00:00", 50),  # written after the clock
        ("o", "a", "new", "2026-02-10 00:00:00", 5),  # at or past the cutoff
        ("p", "b", "gone", "2025-11-10 00:00:00", 5),
        ("p", "b", "new", "2025-12-10 00:00:00", 5),
        ("q", "c", "kept", "2025-01-10 00:00:00", 5),  # not swept
    ]
    values = ", ".join(f"('{o}', '{n}', 't', 'x', '{m}', '{ts}', {v})" for o, n, m, ts, v in rows)
    insert = (
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, ts, "
        f"version) VALUES {values}"
    )
    params = {
        "pairs": [("o", "a"), ("p", "b")],
        "newest": datetime(2026, 2, 1),
        "cs": [datetime(2026, 2, 1), datetime(2025, 12, 1)],
        "vs": [10, 10],
    }
    left = run(
        [ddl("conversation_states"), insert, state_retention._DELETE],
        "SELECT org, namespace, msg_id FROM loom.conversation_states ORDER BY ALL",
        params,
    )
    assert [(r["org"], r["namespace"], r["msg_id"]) for r in left] == [
        ("o", "a", "late"),
        ("o", "a", "new"),
        ("p", "b", "new"),
        ("q", "c", "kept"),
    ]


# -- ClickHouse-only ---------------------------------------------------------------------------


@pytest.mark.parametrize("scope", ["namespace", "user_id", "session"])
def test_clickhouse_only_counts_and_deletes_no_message_state(
    monkeypatch: pytest.MonkeyPatch, scope: str
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert "loom.conversation_states" not in census.census_tables(scope)
    assert "pg:loom.conversation_states" not in census.census_tables(scope)
    for steps in (saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS, saga_steps.SESSION_STEPS):
        names = [n for n, _ in saga_steps.authority_steps(steps)]
        assert "pg_conversation_states.delete" not in names
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert "loom.conversation_states" in census.census_tables(scope)
    assert "pg:loom.conversation_states" in census.census_tables(scope)


def test_no_retention_stamp_or_target_names_the_projection() -> None:
    assert not [t for t in retention_overrides.TARGETS if "conversation_states" in t.table]


def test_outside_an_erasure_no_erased_message_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    def sent(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("sent to Postgres")

    monkeypatch.setattr(pg, "fetch", sent)
    monkeypatch.setattr(pg, "enabled", lambda: True)

    async def run() -> steps_pg.ErasedMessages:
        return await steps_pg.erased_messages("o")

    erased = asyncio.run(run())
    assert erased == steps_pg.ErasedMessages([], [])
    assert list(steps_pg.erased_message_terms(erased)) == []


@pytest.fixture(autouse=True)
def _no_sequential_leak() -> Iterator[None]:
    yield
    assert not ch.sequential_reads_active()


class _CountingCH:
    """Answers 2 to a count over the erased keys, 0 to every other count."""

    def __init__(self) -> None:
        self.erased: list[str] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> dict[str, int]:
        if "{saved:" in sql or "{saved3:" in sql or "{released:" in sql:
            self.erased.append(sql)
            return {"n": 2}
        return {"n": 0}

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        return []


async def test_a_user_census_counts_the_rows_of_the_keys_its_erasure_took(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)

    async def erased(org: str) -> steps_pg.ErasedMessages:
        key = ("n", "t", "a", "m1")
        return steps_pg.ErasedMessages([key], [(key, AT.replace(tzinfo=None))])

    monkeypatch.setattr(census, "erased_messages", erased)
    fake = _CountingCH()
    counts = await census.table_residue("o", "user_id", "u", ch=fake, spellings=["u"])
    assert counts["loom.conversations"] == 4  # the saved key's rows and the released one's
    assert counts["loom.conversation_states"] == 2
    assert counts["loom.conversation_embeddings"] == 2
    assert all("user_id != {uid:String}" in sql for sql in fake.erased)


# -- the embeddings after a ClickHouse restore ---------------------------------------------


async def test_a_clickhouse_restore_writes_each_later_heads_saved_state_onto_its_embeddings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A head written from the point writes its saver, flag and saved_at onto its turn's
    embedding rows again, one statement a head, and a release runs the removing unsave
    again; a head from before the point and an unclaimed one write nothing."""
    since = 100
    saved_at = AT - timedelta(minutes=1)
    heads = [
        _head("saved", user_id="u", is_saved=True, saved_at=saved_at, version=since),
        _head("kept", user_id="u", version=since + 1),
        _head("released", released_by="u", released_ts=AT, version=since + 2),
        _head("older", user_id="u", is_saved=True, saved_at=saved_at, version=since - 1),
        _head("unclaimed", tombstoned_at=AT, version=since + 3),
    ]
    pages = [heads, []]
    written: list[tuple[str, str, str, Any]] = []

    async def page(after: Any, limit: int) -> list[states.Head]:
        return pages.pop(0)

    async def insert(kind: str, rows: list[Any]) -> None:
        return None

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[str]:
        yield "conn"

    async def delete_landed(conn: Any, sent: Any) -> int:
        return len(sent)

    async def mark(pairs: Any) -> None:
        return None

    class _Deletes:
        async def execute(self, sql: str, params: dict[str, Any]) -> None:
            assert sql.lstrip().startswith("DELETE FROM loom.conversations")
            written.append(("delete", params["mid"], params["uid"], None))

    fake = _Deletes()

    async def write(org: str, ns: str, agent: str, tid: str, mid: str, **kw: Any) -> None:
        assert kw["ch"] is fake
        written.append(("write", mid, kw["user_id"], (kw["is_saved"], kw["saved_at"])))

    async def unsave(
        table: str, org: str, ns: str, agent: str, tid: str, mid: str, **kw: Any
    ) -> None:
        assert table == "loom.conversation_embeddings" and kw["ch"] is fake
        written.append(("remove" if kw["remove"] else "clear", mid, kw["user_id"], None))

    monkeypatch.setattr(states, "page", page)
    monkeypatch.setattr(loop, "insert", insert)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(states, "delete_landed", delete_landed)
    monkeypatch.setattr(states, "mark", mark)
    monkeypatch.setattr(conversation_store, "write_saved_embeddings", write)
    monkeypatch.setattr(conversation_store, "unsave_message", unsave)
    out = state_restore.Reconciled()
    await state_restore._send(fake, out, missing_only=False, since=since)
    assert written == [
        ("write", "saved", "u", (True, saved_at.replace(tzinfo=None))),
        ("write", "kept", "u", (False, None)),
        ("delete", "released", "u", None),
        ("remove", "released", "u", None),
    ]
    assert (out.sent, out.resaved, out.released) == (5, 2, 1)
    assert out.rows == out.sent + out.deleted + out.resaved + out.released
