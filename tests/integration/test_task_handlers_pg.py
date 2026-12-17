"""The task handlers and the first boot's task copy under the Postgres authority, against
Postgres, on a database of the test's own (LOOM_PG_DSN), with ClickHouse's inbox rows in
memory (tests/unit/test_task_inbox.py): a pull, a heartbeat and a completion land in
loom.tasks with each event's outbox row at the row's version and no heartbeat outbox
row, concurrent claims give the task once, a stored key answers with its task,
processes booting together copy every live task once with its lease, then move task_seq
past ClickHouse's stamps, the question reads answer from the `q_` columns a create writes,
and an inbox count splits off the open questions for another person
(server/tasks/app/transitions.py, server/tasks/app/tasks_boot.py,
server/tasks/store/questions.py, server/tasks/store/pg_tasks.py)."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from fastapi import HTTPException

from server.core import mode_steps, pg
from server.erasure.domain.scopes import Unfinished
from server.settings import settings
from server.tasks.api import models_task as wire
from server.tasks.app import tasks_boot, transitions
from server.tasks.store import pg_tasks, repo, tasks_copy
from server.tasks.store import questions as question_store
from tests.integration._pg_database import own_database
from tests.unit.test_task_inbox import _caller, _post, _register, patch_handlers
from tests.unit.test_tasks_boot import NOW, _ClickHouse, _task
from tests.unit.test_tasks_pg_mode import PgRepo

pytestmark = pytest.mark.asyncio

ORG = "acme"


class _Tasks(PgRepo):
    """ClickHouse's inbox rows in memory; the tasks read from Postgres as the handlers'
    repository reads them under the Postgres authority."""

    fetch_task = staticmethod(repo.fetch_task)
    fetch_task_by_idempotency_key = staticmethod(repo.fetch_task_by_idempotency_key)
    list_tasks = staticmethod(repo.list_tasks)
    inbox_counts = staticmethod(repo.inbox_counts)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        # Three processes' boot sessions side by side.
        monkeypatch.setattr(settings, "pg_dedicated_long_max_sessions", 3)
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
def fake(dsn: str, monkeypatch: pytest.MonkeyPatch) -> _Tasks:
    from tests.unit.claims_fake import memory_claims

    fr = _Tasks()
    patch_handlers(monkeypatch, "repo", fr)
    monkeypatch.setattr(repo, "fetch_inbox_row", fr.fetch_inbox_row)
    repo._inbox_rows.pop_where(lambda k, v: True)
    memory_claims(monkeypatch)
    return fr


async def _outbox(task_id: str) -> list[dict[str, Any]]:
    """The task's events in the outbox, each with its row's seq."""
    rows = await pg.fetch(
        "SELECT seq, row FROM loom.task_outbox WHERE org = $1 AND task_id = $2 ORDER BY seq",
        ORG,
        uuid.UUID(task_id),
    )
    return [{**json.loads(r["row"]), "outbox_seq": r["seq"]} for r in rows]


async def _row(task_id: str) -> Any:
    return await pg.fetchrow(
        "SELECT * FROM loom.tasks WHERE org = $1 AND task_id = $2", ORG, uuid.UUID(task_id)
    )


async def _todo(fake: _Tasks, **over: Any) -> Any:
    return (await _post(fake, **_caller("private", "private-bot"), from_subject="", **over)).task


async def test_each_move_lands_with_its_event_at_the_rows_version(fake: _Tasks) -> None:
    await _register(fake)
    t = await _todo(fake)
    pulled = await transitions.handle_task_pull(
        wire.TaskPullInput(**_caller("private", "bot-a"), inbox="private-bot")
    )
    assert pulled.backend == "postgres" and [p.task_id for p in pulled.tasks] == [t.task_id]
    claimed = await _row(t.task_id)
    assert (claimed["status"], claimed["owner"], claimed["fence"]) == ("in_progress", "bot-a", 1)
    hb = await transitions.handle_task_heartbeat(
        wire.TaskHeartbeatInput(**_caller("private", "bot-a"), task_id=t.task_id, fence=1)
    )
    beat = await _row(t.task_id)
    assert beat["version"] > claimed["version"] and beat["lease_until"] >= claimed["lease_until"]
    assert hb.task.lease_until is not None
    await transitions.handle_task_complete(
        wire.TaskCompleteInput(
            **_caller("private", "bot-a"), task_id=t.task_id, fence=1, outcome={"pr": 7}
        )
    )
    done = await _row(t.task_id)
    assert done["status"] == "done" and done["ended_at"] is not None
    assert json.loads(done["outcome"])["pr"] == 7
    events = await _outbox(t.task_id)
    assert [e["event"] for e in events] == ["created", "claimed", "done"]
    assert [(e["from_status"], e["to_status"]) for e in events[1:]] == [
        ("todo", "in_progress"),
        ("in_progress", "done"),
    ]
    # Each event's seq is its row version; the heartbeat's goes by itself, after its commit.
    assert all(e["outbox_seq"] == e["seq"] for e in events)
    assert events[-1]["seq"] == done["version"]
    assert events[0]["seq"] < events[1]["seq"] == claimed["version"] < events[2]["seq"]
    assert [e["event"] for e in fake.sent] == ["heartbeat"]
    assert fake.tasks == {} and fake.events == [] and fake.leases.rows == {}


async def test_concurrent_claims_give_the_task_once(
    fake: _Tasks, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every claimant reads the task todo before any UPDATE runs, so the three that lose
    lose at the guarded UPDATE, not at the handler's status check."""
    await _register(fake)
    t = await _todo(fake)
    read_todo = asyncio.Barrier(4)
    claim_pg = transitions._claim_pg

    async def claim_after_every_read(task: Any, **kw: Any) -> Any:
        assert task["status"] == "todo"
        await read_todo.wait()
        return await claim_pg(task, **kw)

    monkeypatch.setattr(transitions, "_claim_pg", claim_after_every_read)

    async def claim(agent: str) -> str:
        try:
            await transitions.handle_task_claim(
                wire.TaskClaimInput(**_caller("private", agent), task_id=t.task_id)
            )
        except HTTPException as e:
            return str(e.detail["code"])
        return agent

    answers = await asyncio.gather(*(claim(f"bot-{n}") for n in range(4)))
    winners = [a for a in answers if a.startswith("bot-")]
    assert len(winners) == 1
    assert sorted(a for a in answers if a not in winners) == ["TASK_ALREADY_CLAIMED"] * 3
    row = await _row(t.task_id)
    assert (row["owner"], row["fence"], row["attempt"]) == (winners[0], 1, 1)
    assert [e["event"] for e in await _outbox(t.task_id)] == ["created", "claimed"]


async def test_a_stored_key_answers_with_its_task(fake: _Tasks) -> None:
    await _register(fake)
    first = await _post(fake, idempotency_key="k")
    again = await _post(fake, idempotency_key="k", title="other")
    assert first.created and not again.created
    assert again.task.task_id == first.task.task_id and again.task.title == "UB in Parser"
    assert await pg.fetchval("SELECT count(*) FROM loom.tasks WHERE org = $1", ORG) == 1


async def test_processes_booting_together_copy_every_live_task_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = _task(
        status="in_progress",
        owner="bot",
        fence=4,
        attempt=2,
        lease_until=NOW + timedelta(seconds=90),
    )
    ended = _task(status="done", updated_at=NOW + timedelta(hours=1))
    first = _task(idempotency_key="k", created_at=NOW - timedelta(hours=1))
    second = _task(idempotency_key="k")
    rows = [
        held,
        ended,
        first,
        second,
        _task(is_deleted=1),
        _task(inbox="small"),
        *[_task() for _ in range(40)],
    ]
    high = 2_000_000_000_000_000
    ch = _ClickHouse(rows, events_high=high)
    for name in ("inbox_sizes", "duplicate_keys", "page", "truncate_task_leases", "highest_stamp"):
        monkeypatch.setattr(tasks_copy, name, getattr(ch, name))
    monkeypatch.setattr(tasks_boot, "SPLIT_ROWS", 20)
    monkeypatch.setattr(tasks_boot, "PAGE", 3)
    monkeypatch.setattr(mode_steps, "POLL_S", 0.05)
    monkeypatch.setattr(settings, "retention_ended_tasks_days", 0)

    async def boot() -> int:
        return await mode_steps.run_split(tasks_boot.STEP, tasks_boot.mode_step(None, Unfinished()))

    copied = await asyncio.gather(boot(), boot(), boot())
    live = [r for r in rows if not r["is_deleted"]]
    assert sum(copied) == len(live)
    stored = {str(r["task_id"]): r for r in await pg.fetch("SELECT * FROM loom.tasks")}
    assert set(stored) == {r["task_id"] for r in live}
    for source in live:
        row = stored[source["task_id"]]
        for column in ("inbox", "namespace", "status", "title", "owner", "fence", "attempt"):
            assert row[column] == source[column], column
        assert row["version"] == source["version"]
        assert row["created_at"] == source["created_at"].replace(tzinfo=UTC)
    lease = stored[held["task_id"]]["lease_until"]
    assert lease == held["lease_until"].replace(tzinfo=UTC)
    assert stored[ended["task_id"]]["ended_at"] == ended["updated_at"].replace(tzinfo=UTC)
    assert stored[held["task_id"]]["ended_at"] is None
    # The key stays on the task a create answers with; the other copies without it.
    assert stored[first["task_id"]]["idempotency_key"] == "k"
    assert stored[second["task_id"]]["idempotency_key"] == ""
    passes = await pg.fetch("SELECT step, cursor, passed_at FROM loom.mode_step_passes")
    assert [(p["step"], p["cursor"]) for p in passes] == [(tasks_boot.STEP, None)]
    assert passes[0]["passed_at"] is not None and ch.truncates == 1
    assert await pg.fetchval("SELECT loom.task_stamp()") > high
    reads = len(ch.reads)
    assert await boot() == 0
    assert len(ch.reads) == reads


MAYA, SAM = "human:maya@loom.test", "human:sam@loom.test"


def _question(at: int, run_id: str = "run-1", addressed_to: str = "", **over: Any) -> Any:
    brief = {"run_id": run_id, "run_namespace": "team", "addressed_to": addressed_to}
    fields = {
        "org": ORG,
        "kind": "question",
        "inbox": "questions-team",
        "status": "blocked",
        "blocked_on": "human",
        "brief": json.dumps(brief),
        "created_at": NOW + timedelta(seconds=at),
    }
    return _task(**{**fields, **over})


async def test_the_question_reads_answer_from_the_columns_a_create_writes(dsn: str) -> None:
    mayas = _question(0, addressed_to=MAYA)
    anyones = _question(1)
    answered = _question(2, status="done", blocked_on="")
    other_run = _question(3, run_id="run-2")
    elsewhere = _question(4, namespace="ops", inbox="questions-ops")
    chore = _task(org=ORG, inbox="work", status="blocked", blocked_on="human", brief=mayas["brief"])
    async with pg_tasks.writing() as w:
        for row in (mayas, anyones, answered, other_run, elsewhere, chore):
            assert await pg_tasks.create(w, row) is not None

    def ids(rows: Any) -> list[str]:
        return [str(r["task_id"]) for r in rows]

    opened = await question_store.open_for_run(ORG, "team", "run-1", limit=6)
    assert ids(opened) == [mayas["task_id"], anyones["task_id"], elsewhere["task_id"]]
    asked = await question_store.for_run(ORG, "team", "run-1")
    assert ids(asked) == [elsewhere["task_id"], answered["task_id"], anyones["task_id"]] + [
        mayas["task_id"]
    ]
    assert asked[-1]["q_addressed_to"] == MAYA and asked[-1]["created_at"] == NOW
    counts = await question_store.open_counts_by_run(ORG, ["run-1", "run-2", "run-3"])
    assert sorted((r["rid"], r["namespace"], r["n"], r["oldest_q"]) for r in counts) == [
        ("run-1", "ops", 1, (elsewhere["task_id"], "questions-ops")),
        ("run-1", "team", 2, (mayas["task_id"], "questions-team")),
        ("run-2", "team", 1, (other_run["task_id"], "questions-team")),
    ]
    worklist = await question_store.open_for_namespace(ORG, "team", [SAM], limit=10)
    assert ids(worklist) == [anyones["task_id"], other_run["task_id"]]
    assert worklist[0]["created_at"] == NOW + timedelta(seconds=1)
    by_ns = await question_store.question_counts(ORG, ["team", "ops"], [SAM])
    assert [(r["namespace"], r["for_me"], r["n"]) for r in by_ns] == [
        ("ops", 1, 1),
        ("team", 0, 1),
        ("team", 1, 2),
    ]
    assert isinstance(by_ns[0]["oldest"], datetime) and by_ns[0]["oldest"].tzinfo is None
    listed = await repo.list_tasks(ORG, inbox="questions-team", for_me=[SAM])
    assert set(ids(listed)) == {anyones["task_id"], answered["task_id"], other_run["task_id"]}
    waits = await repo.task_waits(
        ORG,
        [
            ("questions-team", mayas["task_id"]),
            ("work", chore["task_id"].upper()),
            # A task is read in the inbox its pair names alone.
            ("questions-ops", anyones["task_id"]),
            ("questions-team", answered["task_id"]),
        ],
    )
    assert sorted((w["inbox"], w["tid"]) for w in waits) == [
        ("questions-team", mayas["task_id"]),
        ("work", chore["task_id"]),
    ]


async def test_an_inbox_count_splits_off_the_open_questions_for_another_person(dsn: str) -> None:
    """For `me`, for another person and for anyone, open and answered, by inbox and by
    namespace: an open question for another person gets a row of `for_me` 0, and one that is
    no longer open stays in its status's row (`pg_tasks.inbox_counts`)."""
    done = {"status": "done", "blocked_on": ""}
    rows = [
        _question(0, addressed_to=SAM),
        _question(1, addressed_to=MAYA),
        _question(2),
        _question(3, addressed_to=SAM, **done),
        _question(4, addressed_to=MAYA, **done),
        _question(5, **done),
        # Another inbox of the namespace holds only a question for another person.
        _question(6, addressed_to=MAYA, inbox="questions-other"),
        # Another namespace's question, in neither count.
        _question(7, addressed_to=MAYA, namespace="ops", inbox="questions-ops"),
        _task(org=ORG, inbox="work", created_at=NOW + timedelta(seconds=8)),
    ]
    async with pg_tasks.writing() as w:
        for row in rows:
            assert await pg_tasks.create(w, row) is not None

    def at(k: int) -> datetime:
        return NOW + timedelta(seconds=k)

    team = [
        ("questions-team", "blocked", "human", 1, 2, at(0)),
        ("questions-team", "blocked", "human", 0, 1, at(1)),
        ("questions-team", "done", "", 1, 3, at(3)),
    ]

    def groups(counts: Any) -> list[tuple[Any, ...]]:
        return [
            (c["inbox"], c["status"], c["blocked_on"], c["for_me"], c["n"], c["oldest"])
            for c in counts
        ]

    assert groups(await repo.inbox_counts(ORG, inbox="questions-team", me=[SAM])) == team
    assert groups(await repo.inbox_counts(ORG, namespace="team", me=[SAM])) == [
        ("questions-other", "blocked", "human", 0, 1, at(6)),
        *team,
        ("work", "todo", "", 1, 1, at(8)),
    ]
