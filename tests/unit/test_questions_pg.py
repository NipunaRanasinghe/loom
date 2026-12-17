"""Questions under the Postgres authority (server/tasks/app/questions.py and the question
reads of server/tasks/store/pg_tasks.py): question.ask commits the question with its
created event, with no lease row and no ClickHouse task or event, a settled ask closes it
in the next commit, question.answer closes it with its event, and a cancel that lands
before the answer's write answers that the question was dismissed, the decision kept.
Each question read, the run waits and a `for_me` list send one Postgres statement and no
ClickHouse one, and answer their rows as ClickHouse-only's reads do. A create writes a
question's `q_` columns from its brief. CH-free and Postgres-free."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.errors import QuestionDismissedError, ValidationError
from server.tasks.app import common
from server.tasks.domain.questions import QUESTION_COLUMNS, QUESTION_KIND
from server.tasks.store import pg_tasks, repo
from server.tasks.store import questions as store
from tests.unit.test_questions_answer import answer
from tests.unit.test_questions_ask import (  # noqa: F401 — fixtures
    World,
    _precedent,
    ask,
    fake,
    world,
)
from tests.unit.test_tasks_pg_mode import FakePg

pytestmark = pytest.mark.asyncio

ORG = "acme"
AWARE = datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
NAIVE = AWARE.replace(tzinfo=None)


@pytest.fixture
def db(world: World, monkeypatch: pytest.MonkeyPatch) -> FakePg:  # noqa: F811
    """The Postgres authority, its tasks in `FakePg` over the world's task dict."""
    store = FakePg(world.fake)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(common, "pg_tasks", store)
    monkeypatch.setattr(common, "pg_task_outbox", store)
    return store


def _events(db: FakePg) -> list[str]:
    return [e["event"] for e in db.outbox]


async def test_an_ask_commits_the_question_with_its_created_event_and_no_lease(
    world: World,  # noqa: F811
    db: FakePg,
) -> None:
    asked = await ask()
    task = world.fake.tasks[asked.question_id]
    assert (task["status"], task["blocked_on"]) == ("blocked", "human")
    ((created),) = db.outbox
    assert created["event"] == "created" and created["from_status"] == ""
    assert json.loads(created["patch"]) == {"kind": QUESTION_KIND, "blocked_on": "human"}
    assert created["actor"] == task["last_actor"] and created["seq"] == task["version"]
    assert world.fake.events == [] and world.fake.leases.rows == {}
    # The same question again finds the first under its key.
    again = await ask()
    assert again.question_id == asked.question_id and _events(db) == ["created"]


async def test_a_settled_ask_closes_the_question_in_the_next_commit(
    world: World,  # noqa: F811
    db: FakePg,
) -> None:
    world.precedents = [_precedent()]
    asked = await ask()
    assert asked.status == "settled_by_precedent"
    assert world.fake.tasks[asked.question_id]["status"] == "done"
    assert _events(db) == ["created", "done"]
    assert world.fake.events == [] and world.fake.leases.rows == {}


async def test_an_answer_closes_the_question_with_its_event(
    world: World,  # noqa: F811
    db: FakePg,
) -> None:
    asked = await ask()
    await answer(asked.question_id, "a")
    assert world.fake.tasks[asked.question_id]["status"] == "done"
    assert _events(db) == ["created", "done"] and len(world.recorded) == 1
    assert world.fake.events == []


async def test_a_cancel_landing_before_the_answers_write_answers_dismissed(
    world: World,  # noqa: F811
    db: FakePg,
) -> None:
    asked = await ask()

    def cancelled_first() -> None:
        row = world.fake.tasks[asked.question_id]
        row.update(status="cancelled", version=repo.next_version())

    db.before_write = cancelled_first
    with pytest.raises(QuestionDismissedError):
        await answer(asked.question_id, "a")
    # The decision landed before the write that found the question moved, as when the
    # two race under ClickHouse-only.
    assert len(world.recorded) == 1 and _events(db) == ["created"]
    assert world.fake.tasks[asked.question_id]["status"] == "cancelled"


# ------------------------------------------------------------------ the store


class _NoClickHouse:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a ClickHouse statement under the Postgres authority: {name}")


class _Sent(list[tuple[str, tuple[Any, ...]]]):
    """Each statement pg.fetch is sent; `answer` holds the rows it answers."""

    answer: list[dict[str, Any]] = []


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> _Sent:
    sent = _Sent()
    sent.answer = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return list(sent.answer)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    return sent


async def test_a_runs_questions_read_by_its_run_id(sent: _Sent) -> None:
    ch = _NoClickHouse()
    await store.open_for_run(ORG, "team", "run-1", limit=6, ch=ch)  # type: ignore[arg-type]
    ((sql, args),) = sent
    assert "kind = 'question' AND q_run_id = $3 AND q_run_namespace = $2" in sql
    assert "status = 'blocked'" in sql and "ORDER BY created_at, task_id LIMIT $4" in sql
    assert args == (ORG, "team", "run-1", 6)
    sent.clear()
    task_id = uuid.uuid4()
    sent.answer = [
        dict.fromkeys(pg_tasks.COLUMNS)
        | {"task_id": task_id, "created_at": AWARE, "updated_at": AWARE}
        | {"q_addressed_to": "human:maya@x.test"}
    ]
    (row,) = await store.for_run(ORG, "team", "run-1", ch=ch)  # type: ignore[arg-type]
    assert row["task_id"] == task_id and row["created_at"] == NAIVE
    assert row["q_addressed_to"] == "human:maya@x.test"
    assert "ORDER BY created_at DESC, task_id LIMIT $4" in sent[0][0]


async def test_the_open_counts_of_runs_take_one_statement(sent: _Sent) -> None:
    sent.answer = [
        {
            "q_run_namespace": "team",
            "q_run_id": "run-1",
            "namespace": "ops",
            "n": 2,
            "oldest": AWARE,
            "oldest_id": "0b6c3a52-7f0a-4b5c-8a6e-2f1d9c3e4a5b",
            "oldest_inbox": "questions-ops",
        }
    ]
    rows = await store.open_counts_by_run(ORG, ["run-1", "run-1", "x\x00"], ch=_NoClickHouse())  # type: ignore[arg-type]
    ((sql, args),) = sent
    assert "q_run_id = ANY($2::text[])" in sql and "GROUP BY q_run_namespace, q_run_id" in sql
    assert args == (ORG, ["run-1"])
    assert rows == [
        {
            "run_ns": "team",
            "rid": "run-1",
            "namespace": "ops",
            "n": 2,
            "oldest": NAIVE,
            "oldest_q": ("0b6c3a52-7f0a-4b5c-8a6e-2f1d9c3e4a5b", "questions-ops"),
        }
    ]
    sent.clear()
    assert await store.open_counts_by_run(ORG, ["x\x00"]) == [] and sent == []


async def test_a_namespaces_open_questions_and_their_counts_are_for_me_or_anyone(
    sent: _Sent,
) -> None:
    me = ["human:maya@x.test", "bad\x00"]
    sent.answer = [
        {
            "task_id": uuid.uuid4(),
            "inbox": "questions-team",
            "from_agent": "bot",
            "q_addressed_to": "",
            "created_at": AWARE,
        }
    ]
    (row,) = await store.open_for_namespace(ORG, "team", me, limit=11, ch=_NoClickHouse())  # type: ignore[arg-type]
    assert row["addressed"] == "" and row["created_at"] == NAIVE
    sql, args = sent[0]
    assert "namespace = $2 AND status = 'blocked'" in sql
    assert "(q_addressed_to = '' OR q_addressed_to = ANY($3::text[]))" in sql
    assert args == (ORG, "team", ["human:maya@x.test"], 11)
    sent.clear()
    sent.answer = [
        {"namespace": "team", "inbox": "questions-team", "for_me": False, "n": 3, "oldest": AWARE}
    ]
    counts = await store.question_counts(ORG, ["team"], me, ch=_NoClickHouse())  # type: ignore[arg-type]
    assert counts == [
        {"namespace": "team", "inbox": "questions-team", "for_me": 0, "n": 3, "oldest": NAIVE}
    ]
    assert "GROUP BY namespace, inbox, for_me" in sent[0][0]
    assert sent[0][1] == (ORG, ["team"], ["human:maya@x.test"], store.COUNT_ROWS)


async def test_the_run_waits_read_tasks_by_their_key(sent: _Sent) -> None:
    task_id = "0B6C3A52-7F0A-4B5C-8A6E-2F1D9C3E4A5B"
    sent.answer = [{"inbox": "work", "tid": task_id.lower(), "updated_at": AWARE}]
    rows = await repo.task_waits(
        ORG,
        [("work", task_id), ("", str(uuid.uuid4())), ("work", "no uuid")],
        ch=_NoClickHouse(),  # type: ignore[arg-type]
    )
    assert rows == [{"inbox": "work", "tid": task_id.lower(), "updated_at": NAIVE}]
    ((sql, args),) = sent
    assert "(inbox, task_id) IN (SELECT * FROM unnest($2::text[], $3::uuid[]))" in sql
    assert "status = 'blocked' AND blocked_on = 'human'" in sql
    assert args == (ORG, ["work"], [task_id.lower()])


async def test_a_read_in_an_inbox_finds_no_task_of_another(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A poll's hinted read: a question of another inbox is not found there, so the poll
    counts its miss and reads by the id alone."""
    task_id = uuid.uuid4()
    record = dict.fromkeys(pg_tasks.COLUMNS) | {"task_id": task_id, "inbox": "questions-team"}

    async def fetchrow(sql: str, *args: Any) -> Any:
        return record

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    ch = _NoClickHouse()
    assert await repo.fetch_task(ORG, str(task_id), inbox="questions-ops", ch=ch) is None  # type: ignore[arg-type]
    found = await repo.fetch_task(ORG, str(task_id), inbox="questions-team", ch=ch)  # type: ignore[arg-type]
    assert found is not None and found["task_id"] == task_id
    assert await repo.fetch_task(ORG, str(task_id), ch=ch) == found  # type: ignore[arg-type]


async def test_a_list_for_me_leaves_out_the_questions_for_another_person(sent: _Sent) -> None:
    await repo.list_tasks(ORG, inbox="questions-team", for_me=["human:maya@x.test", "b\x00"])
    ((sql, args),) = sent
    assert "(kind <> 'question' OR q_addressed_to = '' OR q_addressed_to = ANY($2::text[]))" in sql
    assert args[1] == ["human:maya@x.test"]
    sent.clear()
    await repo.list_tasks(ORG, inbox="questions-team")
    assert "q_addressed_to = ANY" not in sent[0][0]


async def test_a_list_answers_a_question_column_only_when_named(sent: _Sent) -> None:
    record = {**dict.fromkeys(pg_tasks.COLUMNS), "title": "t", "q_addressed_to": "human:maya"}
    sent.answer = [{**record, "q_run_id": "run-1", "q_run_namespace": "team"}]
    (row,) = await repo.list_tasks(ORG, inbox="questions-team", fields=["q_addressed_to", "title"])
    assert row["q_addressed_to"] == "human:maya" and row["title"] == "t"
    assert "q_run_id" not in row and "brief" not in row
    (row,) = await repo.list_tasks(ORG, inbox="questions-team")
    assert "q_addressed_to" not in row and row["title"] == "t"


async def test_an_inbox_count_splits_off_the_open_questions_for_another_person(
    sent: _Sent,
) -> None:
    group = {"inbox": "questions-team", "status": "blocked", "blocked_on": "human"}
    sent.answer = [
        {**group, "n": 1, "oldest": AWARE, "others": 2, "others_oldest": AWARE},
        # Filled by the questions for another person: no row of `me`.
        {**group, "blocked_on": "", "n": 0, "oldest": None, "others": 1, "others_oldest": AWARE},
        {**group, "status": "done", "n": 3, "oldest": AWARE, "others": None},
    ]
    counts = await repo.inbox_counts(ORG, inbox="questions-team", me=["human:sam", "b\x00"])
    assert [(c["status"], c["blocked_on"], c["for_me"], c["n"]) for c in counts] == [
        ("blocked", "human", 1, 1),
        ("blocked", "human", 0, 2),
        ("blocked", "", 0, 1),
        ("done", "human", 1, 3),
    ]
    assert {c["oldest"] for c in counts} == {NAIVE}
    ((sql, args),) = sent
    assert (
        "kind = 'question' AND status = 'blocked' "
        "AND q_addressed_to <> '' AND q_addressed_to <> ALL($3::text[])"
    ) in sql
    assert "t.status <> 'blocked' OR t.q_addressed_to = '' OR t.q_addressed_to = ANY($3)" in sql
    assert "g.n > coalesce(o.n, 0)" in sql and args == (ORG, "questions-team", ["human:sam"])


class _Write:
    def __init__(self) -> None:
        self.args: tuple[Any, ...] | None = None

    async def rows(self, sql: str, *args: Any) -> list[Any]:
        self.args = args
        return []


async def test_a_create_writes_a_questions_columns_from_its_brief() -> None:
    brief = {"run_id": "run-1", "run_namespace": "team", "addressed_to": "human:maya@x.test"}
    row = {"org": ORG, "kind": QUESTION_KIND, "brief": json.dumps(brief), "status": "blocked"}
    w = _Write()
    await pg_tasks.create(w, row)  # type: ignore[arg-type]
    assert w.args is not None
    bound = dict(zip(pg_tasks._INSERTED, w.args, strict=True))
    assert [bound[c] for c in QUESTION_COLUMNS] == ["team", "run-1", "human:maya@x.test"]
    w = _Write()
    await pg_tasks.create(w, {**row, "kind": "fix"})  # type: ignore[arg-type]
    assert w.args is not None
    bound = dict(zip(pg_tasks._INSERTED, w.args, strict=True))
    assert [bound[c] for c in QUESTION_COLUMNS] == ["", "", ""]
    # A NUL the brief escapes is text the column cannot store: 422 before the statement.
    w = _Write()
    with pytest.raises(ValidationError) as refused:
        await pg_tasks.create(w, {**row, "brief": '{"run_id": "r\\u0000"}'})  # type: ignore[arg-type]
    assert refused.value.extra["field"] == "q_run_id" and w.args is None
