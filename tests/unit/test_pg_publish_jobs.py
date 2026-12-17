"""The publish loop of the Postgres delivery pass (server/workers/pg_publish_jobs.py): its
spread claim's two statements, its rounds over the publishers within the pass's budget,
committed inserts split by the projection's live partition key, the retry of a
refused round with no attempts cap, and the stop when ClickHouse refused nothing; and the
delivery worker's pass that runs it. The statements run against Postgres in
tests/integration/test_jobs_pg.py and tests/integration/test_pg_publish_jobs.py."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from server.core import ch, ch_errors, jobs, org_registry, pg, pg_lease
from server.memory.workers import pg_delivery
from server.settings import settings
from server.workers import pass_context
from server.workers import pg_publish_jobs as loop
from tests.unit.clock_fake import ManualClock

FAR = 10**9.0  # a budget no test reaches
ENQUEUED = datetime(2026, 1, 1, tzinfo=UTC)


def _job(org: str = "o", *, ids: Sequence[int] = (1,), attempts: int = 1) -> jobs.Job:
    return jobs.Job(
        org=org,
        id=uuid4(),
        kind="k",
        namespace="ns",
        payload={"ids": list(ids)},
        attempts=attempts,
        token=1,
        created_at=ENQUEUED,
        deadline=FAR,
    )


class _Queue:
    """A kind's due jobs: each spread claim takes the next up to its limit, walks one org
    per job, and records its limit."""

    def __init__(self, kinds: dict[str, list[jobs.Job]]) -> None:
        self.kinds = kinds
        self.limits: list[tuple[str, int]] = []

    async def claim_spread(self, kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        self.limits.append((kind, kw["limit"]))
        due = self.kinds.get(kind, [])
        taken, self.kinds[kind] = due[: kw["limit"]], due[kw["limit"] :]
        return (taken[-1].org if taken else None), taken


@pytest.fixture(autouse=True)
def open_gate(monkeypatch: pytest.MonkeyPatch) -> list[list[str] | None]:
    """The cell gate open with no org refused, and no claim cursor yet; set `[0]` to the
    answer `work_refused` gives."""
    answer: list[list[str] | None] = [[]]

    async def work_refused() -> list[str] | None:
        return answer[0]

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(loop, "_after", {})
    return answer


@pytest.fixture
def ended(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    """The batches completed and released, with each release's error and delays."""
    seen: dict[str, list[Any]] = {"completed": [], "retried": []}

    async def complete_many(batch: Sequence[jobs.Job], *, conn: Any = None) -> list[jobs.Job]:
        seen["completed"].append(list(batch))
        return list(batch)

    async def fail_many(batch: Sequence[jobs.Job], error: str, delays: Sequence[float]) -> int:
        seen["retried"].append((list(batch), error, list(delays)))
        return len(batch)

    monkeypatch.setattr(jobs, "complete_many", complete_many)
    monkeypatch.setattr(jobs, "fail_many", fail_many)
    return seen


def _publisher(kind: str, *, fail: BaseException | None = None) -> loop.Publisher:
    async def rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
        if fail is not None:
            raise fail
        ids = [i for job in batch for i in job.payload["ids"]]
        for start in range(0, len(ids), page):
            yield [{"org": "o", "id": i} for i in ids[start : start + page]]

    return loop.Publisher(kind, f"loom.{kind}", rows)


@pytest.fixture
def inserts(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, list[dict[str, Any]]]]:
    sent: list[tuple[str, list[dict[str, Any]]]] = []

    async def insert(table: str, rows: list[dict[str, Any]]) -> None:
        sent.append((table, rows))

    monkeypatch.setattr(loop, "insert", insert)
    return sent


# -- the spread claim's statements ---------------------------------------------------------


def _fetches(monkeypatch: pytest.MonkeyPatch, answers: list[list[dict[str, Any]]]) -> list[Any]:
    calls: list[Any] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        calls.append((sql, args))
        return answers.pop(0)

    monkeypatch.setattr(pg, "fetch", fetch)
    return calls


def _taken(org: str | None, last: str) -> dict[str, Any]:
    return {
        "last_org": last,
        "org": org,
        "id": uuid4() if org else None,
        "namespace": "ns" if org else None,
        "agent": "-" if org else None,
        "user_id": "-" if org else None,
        "session_id": "-" if org else None,
        "payload": {"ids": [1]} if org else None,
        "summary": {} if org else None,
        "attempts": 1,
        "token": 2,
        "created_at": ENQUEUED if org else None,
    }


async def test_a_spread_claim_with_no_cursor_runs_one_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _fetches(monkeypatch, [[_taken("a", "b"), _taken("b", "b")]])
    last, taken = await jobs.claim_spread("k", limit=4, lease_s=60, refused=["x"])
    assert (last, [j.org for j in taken]) == ("b", ["a", "b"])
    assert [sql for sql, _ in calls] == [jobs._SPREAD_FIRST]
    assert calls[0][1] == ("k", ["x"], 4, 60.0)
    assert all(j.kind == "k" and j.token == 2 and j.created_at == ENQUEUED for j in taken)


async def test_a_spread_claim_starts_again_from_the_first_org_when_none_follows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _fetches(monkeypatch, [[], [_taken("a", "a")]])
    last, taken = await jobs.claim_spread("k", limit=4, lease_s=60, after="c")
    assert (last, [j.org for j in taken]) == ("a", ["a"])
    assert [sql for sql, _ in calls] == [jobs._SPREAD_NEXT, jobs._SPREAD_FIRST]
    assert calls[0][1][-1] == "c" and len(calls[1][1]) == 4


async def test_a_spread_claim_that_walked_orgs_and_took_nothing_names_the_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every due job of the walked orgs was locked by another claimer: the caller moves
    on past them."""
    _fetches(monkeypatch, [[_taken(None, "d")]])
    assert await jobs.claim_spread("k", limit=4, lease_s=60, after="c") == ("d", [])
    _fetches(monkeypatch, [[], []])
    assert await jobs.claim_spread("k", limit=4, lease_s=60, after="c") == (None, [])


def test_the_spread_claim_leaves_a_serial_key_and_locks_what_it_takes() -> None:
    for sql in (jobs._SPREAD_FIRST, jobs._SPREAD_NEXT):
        assert "j.serial_key IS NULL" in sql and "SKIP LOCKED" in sql
        assert "$5" not in sql if sql is jobs._SPREAD_FIRST else "j.org > $5" in sql


# -- the rounds ----------------------------------------------------------------------------


async def test_a_round_takes_every_publisher_and_rounds_repeat_until_none_claims(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 2)
    queue = _Queue({"a": [_job(ids=[1]), _job(ids=[2]), _job(ids=[3])], "b": [_job(ids=[4])]})
    monkeypatch.setattr(jobs, "claim_spread", queue.claim_spread)
    publishers = [_publisher("a"), _publisher("b")]
    run = await loop.run(publishers, until=FAR)
    assert (run.claimed, run.completed, run.retried) == (4, 4, 0)
    assert [len(b) for b in ended["completed"]] == [2, 1, 1]
    assert [table for table, _ in inserts] == ["loom.a", "loom.b", "loom.a"]
    # A claim short of its batch claims again; the third round claims nothing and ends.
    assert queue.limits == [
        *(("a", 2), ("b", 2), ("b", 1)),
        *(("a", 2), ("a", 1), ("b", 2)),
        *(("a", 2), ("b", 2)),
    ]


async def test_a_batch_is_inserted_in_pages_of_the_insert_rows_setting(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    """Fails when a batch's rows are not sent `pg_publish_insert_rows` at a time."""
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 10)
    monkeypatch.setattr(settings, "pg_publish_insert_rows", 2)
    queue = _Queue({"a": [_job(ids=[1, 2, 3]), _job(ids=[4, 5])]})
    monkeypatch.setattr(jobs, "claim_spread", queue.claim_spread)
    await loop.run([_publisher("a")], until=FAR)
    assert [[r["id"] for r in rows] for _, rows in inserts] == [[1, 2], [3, 4], [5]]
    assert [len(batch) for batch in ended["completed"]] == [2]


async def test_a_claim_takes_again_while_its_batch_has_room(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    """A spread claim gives each org an equal share; what an org short of its share
    leaves is claimed again, from past the last org walked."""
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 5)
    walked: list[str | None] = []
    answers = [("b", [_job("a"), _job("b")]), ("a", [_job("a")]), ("a", [])]

    async def claim_spread(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        walked.append(kw["after"])
        return answers.pop(0) if answers else (None, [])

    monkeypatch.setattr(jobs, "claim_spread", claim_spread)
    run = await loop.run([_publisher("a")], until=FAR)
    assert run.claimed == 3 and [len(b) for b in ended["completed"]] == [3]
    # The next round's claim starts past the last org this pass walked.
    assert walked == [None, "b", "a", "a"]


async def test_the_next_pass_claims_from_past_the_last_org_walked(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    """The cursor outlives the pass: with more orgs due than a pass reaches, the next
    pass serves the orgs after them, not the first ones again."""
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 2)
    walked: list[str | None] = []
    answers = [("b", [_job("a"), _job("b")]), ("c", [])]

    async def claim_spread(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        walked.append(kw["after"])
        return answers.pop(0) if answers else (None, [])

    monkeypatch.setattr(jobs, "claim_spread", claim_spread)
    clock = ManualClock(t=0.0)
    monkeypatch.setattr(loop, "_clock", clock)

    async def insert(table: str, rows: list[dict[str, Any]]) -> None:
        clock.advance(10)  # the first round spends the pass's budget

    monkeypatch.setattr(loop, "insert", insert)
    await loop.run([_publisher("a")], until=5.0)
    await loop.run([_publisher("a")], until=FAR)
    assert walked[:2] == [None, "b"]


async def test_rounds_stop_at_the_budget_the_publishers_share(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 1)
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 60)
    clock = ManualClock(t=100.0)
    monkeypatch.setattr(loop, "_clock", clock)
    queue = _Queue({"a": [_job() for _ in range(9)], "b": [_job() for _ in range(9)]})

    async def claim_spread(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        clock.advance(10)
        return await queue.claim_spread(kind, **kw)

    monkeypatch.setattr(jobs, "claim_spread", claim_spread)
    until = loop.budget_end()
    assert until == 130.0  # half a delivery lease from the pass's start
    run = await loop.run([_publisher("a"), _publisher("b")], until=until)
    # a at 110, b at 120, a at 130: the budget ended, b is not claimed again.
    assert [k for k, _ in queue.limits] == ["a", "b", "a"] and run.claimed == 3


async def test_a_stopped_pass_claims_nothing_more(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    queue = _Queue({"a": [_job()]})
    monkeypatch.setattr(jobs, "claim_spread", queue.claim_spread)

    def stopped() -> None:
        raise pass_context.PassStopped

    monkeypatch.setattr(pass_context, "check_stop", stopped)
    with pytest.raises(pass_context.PassStopped):
        await loop.run([_publisher("a")], until=FAR)
    assert queue.limits == []


async def test_a_shut_cell_gate_claims_no_publish_job(
    monkeypatch: pytest.MonkeyPatch, open_gate: list[list[str] | None]
) -> None:
    claims: list[Any] = []

    async def claim_spread(kind: str, **kw: Any) -> tuple[str | None, list[jobs.Job]]:
        claims.append(kw["refused"])
        return None, []

    monkeypatch.setattr(jobs, "claim_spread", claim_spread)
    open_gate[0] = ["held"]
    await loop.run([_publisher("a")], until=FAR)
    assert claims == [["held"]]  # the refused orgs go to every claim
    open_gate[0] = None
    assert await loop.run([_publisher("a")], until=FAR) == loop.PublishRun()
    assert claims == [["held"]]


async def test_no_publisher_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    async def work_refused() -> None:
        raise AssertionError("the org registry was read with no publisher")

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    assert await loop.run([], until=FAR) == loop.PublishRun()


# -- a failed round ------------------------------------------------------------------------


async def test_a_refused_round_retries_its_jobs_after_a_doubling_backoff_and_goes_on(
    monkeypatch: pytest.MonkeyPatch, ended: dict[str, list[Any]], inserts: list[Any]
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_interval_seconds", 5)
    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 2)

    async def refused(_e: BaseException, *, probe: bool) -> bool:
        assert probe
        return False

    monkeypatch.setattr(ch_errors, "refused_nothing", refused)
    # Past the delivery attempts cap: a publish job is never parked.
    failing = [_job(attempts=1), _job(attempts=3), _job(attempts=40)]
    queue = _Queue({"a": failing, "b": [_job(ids=[7])]})
    monkeypatch.setattr(jobs, "claim_spread", queue.claim_spread)
    publishers = [_publisher("a", fail=ValueError("bad row")), _publisher("b")]
    run = await loop.run(publishers, until=FAR)
    ((batch, error, delays),) = ended["retried"]
    assert batch == failing and error == "ValueError"  # the class alone, never a row
    assert delays == [5.0, 20.0, 300.0]
    assert (run.retried, run.completed) == (3, 1)
    assert inserts == [("loom.b", [{"org": "o", "id": 7}])]


@pytest.mark.parametrize(
    "error", [ConnectionError("down"), pg_lease.PublicationPending(), ch.LateSendError("late")]
)
async def test_a_round_clickhouse_refused_nothing_stops_the_publishers(
    monkeypatch: pytest.MonkeyPatch,
    ended: dict[str, list[Any]],
    inserts: list[Any],
    error: BaseException,
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_interval_seconds", 5)

    async def down(e: BaseException, *, probe: bool) -> bool:
        return isinstance(e, ConnectionError)

    monkeypatch.setattr(ch_errors, "refused_nothing", down)
    queue = _Queue({"a": [_job(attempts=6)], "b": [_job()]})
    monkeypatch.setattr(jobs, "claim_spread", queue.claim_spread)
    publishers = [_publisher("a", fail=error), _publisher("b")]
    run = await loop.run(publishers, until=FAR)
    assert (run.claimed, run.retried) == (1, 1) and {k for k, _ in queue.limits} == {"a"}
    ((_, _, delays),) = ended["retried"]
    assert delays == [5.0]  # due again after the interval, whatever its attempts


# -- the insert ----------------------------------------------------------------------------


class _Client:
    def __init__(self, partition_key: str) -> None:
        self.partition_key = partition_key
        self.reads = 0
        self.inserts: list[tuple[str, int, dict[str, Any]]] = []

    async def query_one(self, sql: str, *, params: dict[str, Any]) -> dict[str, Any]:
        self.reads += 1
        assert params == {"db": "loom", "t": "projection"}
        return {"partition_key": self.partition_key}

    async def insert(self, table: str, rows: list[Any], *, settings: dict[str, Any]) -> None:
        self.inserts.append((table, len(rows), settings))


async def _no_rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
    yield []


# 250 rows: two orgs, a namespace and a month of their own each.
_ROWS = [
    {
        "org": f"o{n // 125}",
        "namespace": f"ns{n}",
        "created_at": f"{2000 + n // 12}-{n % 12 + 1:02}-01",
    }
    for n in range(250)
]


@pytest.mark.parametrize(
    ("key", "blocks"),
    [
        ("", [250]),
        ("org", [250]),
        # A key of several columns, as ClickHouse prints it.
        ("(org, namespace)", [100, 100, 50]),
        ("toYYYYMM(created_at)", [100, 100, 50]),
        ("(org, toYYYYMM(created_at))", [100, 100, 50]),
        ("cityHash64(org) % 16", [250]),
    ],
)
async def test_an_insert_is_committed_and_split_by_the_live_partition_key(
    monkeypatch: pytest.MonkeyPatch, key: str, blocks: list[int]
) -> None:
    client = _Client(key)
    monkeypatch.setattr(ch, "get_client", lambda: client)
    monkeypatch.setattr(loop, "_partitions", {})
    await loop.insert("loom.projection", _ROWS)
    await loop.insert("loom.projection", _ROWS[:1])
    await loop.insert("loom.projection", [])  # a page whose ids were all deleted sends nothing
    assert [n for _, n, _ in client.inserts] == [*blocks, 1]
    assert {s["async_insert"] for _, _, s in client.inserts} == {0}
    assert client.reads == 1  # the key is read once per process


# -- the delivery worker's pass ------------------------------------------------------------


@pytest.fixture
def quiet_pass(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A delivery pass with no outbox row; returns its outcome and whether it was idle."""
    from server.memory.app import pg_delivery as publish

    seen: dict[str, Any] = {"idle": False}
    rec = SimpleNamespace(outcome=None)

    async def none(*_: Any, **__: Any) -> None:
        return None

    async def zero(*_: Any) -> int:
        return 0

    monkeypatch.setattr(pg_delivery, "_read_backlog", none)
    monkeypatch.setattr(pg_delivery, "record_pass", lambda name: nullcontext(rec))
    monkeypatch.setattr(publish, "publish_audit_outbox", zero)
    monkeypatch.setattr(pass_context, "mark_idle", lambda: seen.update(idle=True))
    seen["rec"] = rec
    return seen


async def test_a_pass_with_only_publish_jobs_is_not_idle_and_records_them(
    monkeypatch: pytest.MonkeyPatch, quiet_pass: dict[str, Any]
) -> None:
    async def run(publishers: Any, *, until: float) -> loop.PublishRun:
        assert publishers == pg_delivery.PUBLISHERS
        return loop.PublishRun(claimed=3, completed=2, retried=1)

    monkeypatch.setattr(loop, "run", run)
    result = await pg_delivery.run_pass()
    assert (result.claimed_jobs, result.published_jobs, result.retried_jobs) == (3, 2, 1)
    assert quiet_pass["rec"].outcome == {
        "published_audits": 0, "claimed_jobs": 3, "published_jobs": 2, "retried_jobs": 1,
    }  # fmt: skip
    assert not quiet_pass["idle"]


async def test_a_pass_that_claimed_nothing_is_idle(
    monkeypatch: pytest.MonkeyPatch, quiet_pass: dict[str, Any]
) -> None:
    async def run(publishers: Any, *, until: float) -> loop.PublishRun:
        return loop.PublishRun()

    monkeypatch.setattr(loop, "run", run)
    assert (await pg_delivery.run_pass()).claimed_jobs == 0
    assert quiet_pass["idle"]


# -- what each kind gets from its publisher ------------------------------------------------


async def test_a_kind_s_backlog_counts_its_due_jobs_and_parks_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def backlog(kind: str, cap: int) -> tuple[int, float | None]:
        assert (kind, cap) == ("things.publish", 5)
        return 6, 9.0

    monkeypatch.setattr(jobs, "backlog", backlog)
    publisher = loop.Publisher("things.publish", "loom.things", _no_rows)
    assert publisher.source == "things"
    reading = await loop.backlog(publisher, 5)
    assert (reading.pending, reading.parked, reading.oldest_age_s) == (5, 0, 9.0)
    assert reading.capped


async def test_a_kind_s_sweep_deletes_its_done_and_cancelled_jobs_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A failed job has not delivered, so its row stays.
    calls: list[tuple[Any, ...]] = []

    async def sweep(kind: str, keep_s: float, **kw: Any) -> tuple[int, None]:
        calls.append(("sweep", kind, keep_s, kw))
        return 3, None

    async def finished_age(kind: str, keep_s: float, **kw: Any) -> float:
        calls.append(("age", kind, keep_s, kw))
        return 2.0

    monkeypatch.setattr(jobs, "sweep", sweep)
    monkeypatch.setattr(jobs, "finished_age", finished_age)
    s = loop.sweep(loop.Publisher("things.publish", "loom.things", _no_rows))
    assert (s.name, s.table) == ("swept_things_jobs", "jobs")
    assert await s.delete(100, None) == (3, None)
    assert await s.due_age(None) == 2.0
    states = ("done", "cancelled")
    assert calls == [
        ("sweep", "things.publish", 0, {"limit": 100, "after": None, "states": states}),
        ("age", "things.publish", 0, {"after": None, "states": states}),
    ]


async def test_the_delivery_and_retention_workers_cover_every_publish_kind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.store import pg_memory
    from server.memory.workers import pg_retention_sweep
    from server.observability import pg_pipeline

    async def reading(cap: int) -> pg_pipeline.Backlog:
        return pg_pipeline.Backlog(0, 0, None, False)

    async def pending(kind: str, cap: int) -> tuple[int, float | None]:
        return 4, 9.0

    set_to: dict[str, Any] = {}
    monkeypatch.setattr(pg_memory, "backlog", reading)
    monkeypatch.setattr(pg_memory, "outbox_backlog", reading)
    monkeypatch.setattr(jobs, "backlog", pending)
    monkeypatch.setattr(pg_pipeline, "set_backlog", lambda name, b: set_to.update({name: b}))
    await pg_delivery._read_backlog()
    sources = [p.source for p in pg_delivery.PUBLISHERS]
    assert sources and list(set_to) == ["memory", "audit_outbox", *sources]
    assert all(set_to[source].pending == 4 for source in sources)
    # The delete_version check sweeps share the table.
    swept = {s.name for s in pg_retention_sweep.sweeps() if s.table == "jobs"}
    assert {f"swept_{source}_jobs" for source in sources} <= swept
    assert "jobs" in pg_retention_sweep.TABLES
