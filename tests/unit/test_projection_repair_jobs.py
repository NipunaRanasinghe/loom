"""Projection failures under the Postgres authority: a failure is a job of kind
`projection_repair` (server/memory/app/projection_failures.py,
server/memory/store/pg_projection_repairs.py).

- a batch is recorded in one statement, each failure its job at its id, the recorded
  payload under each user it names; an intent falls due once its writer's flush had its
  turn;
- the list, a resolve and the intents' flush send no ClickHouse statement and no mutation;
- a repair runs while its job is held, its writes under the lease as last renewed, ends
  it by its outcome, and stops writing once an erasure or another claim takes it;
- the op's retry claims each failure by id right before it runs it;
- the worker's pass claims past every org that waits, then sweeps;
- the first boot's step copies the active and abandoned failures a page at a time, each
  page bounded in bytes;
- the org scope reads the same in Postgres, and one it cannot render refuses the read.

The ClickHouse-only paths are test_projection_failures.py's. The statements run against
Postgres in tests/integration/test_projection_repairs_pg.py.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth.context import OrgScopeFilter, every_namespace_scope, resolve_org_scope
from server.core import jobs, pg, rmt_carry
from server.core.naming import NOT_RESERVED_PG, not_reserved_sql
from server.erasure.domain.scopes import Unfinished
from server.memory.app import intent_marks, owner_report, projection_repair_boot
from server.memory.app import projection_failures as pf
from server.memory.store import pg_projection_repairs as pg_repairs
from server.memory.workers import projection_repair as worker
from server.settings import settings
from tests.unit.ch_fake import RecordingCH

FAILURE = "00000000-0000-4000-8000-0000000000ab"
NOW = datetime(2026, 9, 12, 10, 0, tzinfo=UTC)
# A member's scope as `resolve_org_scope` builds it.
MEMBER_WHERE = " AND namespace IN {ns_list:Array(String)}"


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    """The Postgres authority, with a ClickHouse that answers no statement: a path that
    sends one fails the test."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    return RecordingCH().install(monkeypatch, "server.memory.app.projection_failures")


def _calls(monkeypatch: pytest.MonkeyPatch, module: Any, *names: str) -> list[Any]:
    """Each named function of `module` records its name and arguments."""
    sent: list[Any] = []
    for name in names:

        async def _call(*args: Any, _name: str = name, **kw: Any) -> Any:
            sent.append((_name, args, kw))
            return [] if _name == "page" else 0

        monkeypatch.setattr(module, name, _call)
    return sent


def _job(**kw: Any) -> jobs.Job:
    fields: dict[str, Any] = {
        "org": "o",
        "id": uuid.UUID(FAILURE),
        "kind": "projection_repair",
        "namespace": "n",
        "payload": {
            "users": {"u1": {"user_id": "u1", "pairs": [["a", "b"]]}},
            "memory_keys": ["k"],
            "source_resource_id": "src",
            "error_message": "boom",
        },
        "attempts": 1,
        "token": 4,
        "created_at": datetime.now(UTC),
        "deadline": time.monotonic() + 600,
        "agent": "a",
        "user_id": "u1",
        "summary": {
            "projection": pf.FOLLOW_ROWS,
            "error_type": "RuntimeError",
            "source_operation": "memory.set",
        },
        **kw,
    }
    return jobs.Job(**fields)


def _row(**kw: Any) -> dict[str, Any]:
    return pf.projection_failure_row(
        org="o",
        namespace="n",
        agent="a",
        projection=pf.EDGES_CLOSE,
        source_operation="memory.set",
        source_resource_id="src",
        memory_keys=["k"],
        error=RuntimeError("boom"),
        payload={"memory_id": "m", "session_id": "s1"},
        user_id="u1",
        **kw,
    )


# --- recording --------------------------------------------------------------------------


async def test_a_batch_is_one_statement_each_failure_its_job(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = _calls(monkeypatch, jobs, "enqueue_many")
    rows = [_row(), _row(), {**_row(), "payload": "{}"}]

    await pf.insert_projection_failures(rows)

    ((name, (batch,), _),) = sent
    assert name == "enqueue_many" and len(batch) == 3
    job = batch[0]
    assert (job.org, job.id, job.kind, job.namespace, job.agent) == (
        "o",
        uuid.UUID(rows[0]["failure_id"]),
        "projection_repair",
        "n",
        "a",
    )
    assert (job.user_id, job.session_id, job.delay_s) == ("u1", "s1", 0)
    assert job.payload == {
        "users": {"u1": {"memory_id": "m", "session_id": "s1", "user_id": "u1"}},
        "memory_keys": ["k"],
        "source_resource_id": "src",
        "error_message": "boom",
    }
    assert job.summary == {
        "projection": pf.EDGES_CLOSE,
        "error_type": "RuntimeError",
        "source_operation": "memory.set",
    }
    # A payload naming no user is the sentinel's.
    assert (batch[2].user_id, batch[2].session_id, batch[2].payload["users"]) == (
        "-",
        "-",
        {"-": {}},
    )
    assert not postgres.calls


@pytest.mark.parametrize(
    ("projection", "intent", "delay"),
    [
        (pf.EDGES_CLOSE, False, 0),
        (pf.EDGES_DROP_UNDECLARED, True, 2 * intent_marks.FLUSH_S),
        (pf.FOLLOW_OWED, False, pf.OWED_GRACE_S),
        (pf.SENSITIVITY_FACTS, False, pf.OWED_GRACE_S),
    ],
)
async def test_an_intent_falls_due_once_its_writer_s_flush_had_its_turn(
    postgres: RecordingCH,
    monkeypatch: pytest.MonkeyPatch,
    projection: str,
    intent: bool,
    delay: float,
) -> None:
    sent = _calls(monkeypatch, jobs, "enqueue_many")

    failure_id = await pf.record_projection_failure(
        org="o", namespace="n", projection=projection, error="owed", intent=intent
    )

    ((_, (batch,), _),) = sent
    assert batch[0].delay_s == delay
    assert str(batch[0].id) == failure_id  # dashed, as ClickHouse's


def _retired(user: str, n: int) -> dict[str, str]:
    """A retired row's entry, as `auto_resolution.retired_entry` writes it."""
    return {"memory_id": f"m{n}", "superseded_by": "w", "memory_key": f"k{n}", "user_id": user}


async def test_a_retirement_s_entries_are_held_under_the_users_of_their_rows(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a retirement that names no writer is held under '-' alone: the erasure
    of a retired row's user would not find it, though the ClickHouse one deletes the row
    (`PAYLOAD_UID`)."""
    sent = _calls(monkeypatch, jobs, "enqueue_many")
    retired = [_retired("alice", 1), _retired("alice", 2), _retired("bob", 3)]
    payload = {"pairs": [["m1", "w"], ["m2", "w"], ["m3", "w"]], "retired": retired}

    await pf.record_projection_failure(
        org="o",
        namespace="n",
        projection=pf.FOLLOW_OWED,
        error="owed",
        payload={**payload, "reason": "r"},
        user_id="",
    )

    ((_, ((job,),), _),) = sent
    assert (job.user_id, job.session_id) == ("-", "-")
    assert job.payload["users"] == {
        "alice": {"pairs": [["m1", "w"], ["m2", "w"]], "retired": retired[:2], "reason": "r"},
        "bob": {"pairs": [["m3", "w"]], "retired": retired[2:], "reason": "r"},
    }
    # A run reads the whole payload back; once bob's erasure took his part, alice's alone.
    assert pf._claimed(_job(payload=job.payload, user_id="-")).payload == {
        **payload,
        "reason": "r",
    }
    alice = {"users": {"alice": job.payload["users"]["alice"]}}
    assert pf._claimed(_job(payload=alice, user_id="-")).payload["pairs"] == [
        ["m1", "w"],
        ["m2", "w"],
    ]


async def test_a_writer_s_name_stays_in_its_own_part(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when another user's part carries the writer's name, which the writer's
    erasure would then leave in the job."""
    sent = _calls(monkeypatch, jobs, "enqueue_many")
    payload = {"pairs": [["m1", "w"]], "retired": [_retired("bob", 1)], "reason": "r"}

    await pf.record_projection_failure(
        org="o",
        namespace="n",
        projection=pf.FOLLOW_OWED,
        error="owed",
        payload=payload,
        user_id="carol",
    )

    ((_, ((job,),), _),) = sent
    assert job.user_id == "carol"
    assert job.payload["users"] == {"carol": {"user_id": "carol"}, "bob": payload}
    assert pf._claimed(_job(payload=job.payload)).payload == {**payload, "user_id": "carol"}


# --- the operator's ops -----------------------------------------------------------------


def _listed(state: str, **kw: Any) -> dict[str, Any]:
    job = _job()
    return {
        "id": job.id,
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "state": state,
        "last_error": kw.pop("last_error", ""),
        "summary": job.summary,
        "payload": job.payload,
        "created_at": NOW,
        "finished_at": kw.pop("finished_at", None),
    }


async def test_the_list_reads_jobs_and_shows_each_as_its_failure(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    done_at = NOW + timedelta(minutes=5)
    rows = [
        _listed("ready"),
        _listed("running"),
        _listed("done", finished_at=done_at),
        _listed("failed", last_error="malformed_payload"),
    ]

    async def page(org: str, **kw: Any) -> list[Any]:
        assert (org, kw["projection"], kw["status"], kw["limit"]) == ("o", "p", "", 7)
        return rows

    monkeypatch.setattr(pg_repairs, "page", page)

    listed = await pf.list_projection_failures(org="o", projection="p", status="", limit=7)

    assert [r.status for r in listed] == ["active", "active", "resolved", "abandoned"]
    first = listed[0]
    assert (first.failure_id, first.projection, first.memory_keys) == (
        FAILURE,
        pf.FOLLOW_ROWS,
        ["k"],
    )
    assert first.payload == {"user_id": "u1", "pairs": [["a", "b"]]}
    assert (first.error_type, first.error_message, first.source_resource_id) == (
        "RuntimeError",
        "boom",
        "src",
    )
    assert first.created_at == NOW.replace(tzinfo=None)
    assert listed[2].resolved_at == done_at.replace(tzinfo=None)
    # As the ClickHouse row's abandon appends it.
    assert listed[3].error_message == "boom; abandoned: malformed_payload"
    assert not postgres.calls


async def test_a_resolve_is_one_update_by_parsed_id_and_no_mutation(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[Any] = []

    async def execute(sql: str, *args: Any) -> str:
        sent.append((sql, args))
        return "UPDATE 1"

    monkeypatch.setattr(pg, "execute", execute)
    scope = OrgScopeFilter(accessible=True, where=MEMBER_WHERE, params={"ns_list": ["n"]})
    ids = [FAILURE, FAILURE.upper(), "f-not-an-id"]

    resolved = await pf.mark_projection_failures_resolved(org="o", failure_ids=ids, scope=scope)

    ((sql, args),) = sent
    assert resolved == 3  # the ids submitted, as the op's answer counts them
    assert sql.split()[:2] == ["UPDATE", "loom.jobs"]
    assert "token = token + 1" in sql and "namespace = ANY($3::text[])" in sql
    assert args == ("o", [uuid.UUID(FAILURE)], ["n"])
    assert not postgres.calls


async def test_the_flush_withdraws_each_org_s_intents(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = _calls(monkeypatch, jobs, "withdraw")
    other = str(uuid.UUID(int=9))
    monkeypatch.setattr(intent_marks, "_pending", {"o2": {other}, "o1": {FAILURE}})

    await intent_marks.flush()

    assert sent == [
        ("withdraw", ("o1", "projection_repair", [uuid.UUID(FAILURE)]), {}),
        ("withdraw", ("o2", "projection_repair", [uuid.UUID(other)]), {}),
    ]
    assert intent_marks._pending == {}


# --- a run ------------------------------------------------------------------------------


def _result(**kw: Any) -> pf.ProjectionFailureRetryResult:
    return pf.ProjectionFailureRetryResult(
        failure_id=FAILURE, projection=pf.FOLLOW_ROWS, **{"retried": True, "resolved": False, **kw}
    )


@pytest.mark.parametrize(
    ("result", "end"),
    [
        (_result(resolved=True), ("complete", {})),
        (_result(abandoned=True, reason="malformed_payload"), ("fail", {})),
        (_result(error="RuntimeError"), ("fail", {"retry_after_s": 300})),
        (_result(retried=False, reason="model_calls_held"), ("fail", {"retry_after_s": 300})),
    ],
)
async def test_a_run_ends_its_job_by_its_outcome(
    postgres: RecordingCH,
    monkeypatch: pytest.MonkeyPatch,
    result: pf.ProjectionFailureRetryResult,
    end: tuple[str, dict[str, Any]],
) -> None:
    monkeypatch.setattr(settings, "projection_repair_interval_seconds", 300)
    sent = _calls(monkeypatch, jobs, "complete", "fail")
    ran: list[pf.ProjectionFailureRow] = []

    async def retry(failure: pf.ProjectionFailureRow, *, ch: Any) -> Any:
        ran.append(failure)
        return result

    monkeypatch.setattr(pf, "_retry_as_writer", retry)

    assert await pf._run_job(_job(), ch=object()) == result

    ((name, (ended, *why), kw),) = sent
    assert (name, kw) == end
    assert ended.token == 4
    if name == "fail" and not kw:
        assert why == ["malformed_payload"]
    (failure,) = ran
    assert failure.job is not None and failure.payload == {"user_id": "u1", "pairs": [["a", "b"]]}


async def test_a_run_whose_job_is_taken_stops_before_its_next_write(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pf, "_LEASE_S", 0.6)  # renewed every 0.1 s
    sent = _calls(monkeypatch, jobs, "complete", "fail")
    writes: list[str] = []

    async def lost(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        raise jobs.JobLost("an erasure raised the token")

    async def retry(failure: pf.ProjectionFailureRow, *, ch: Any) -> Any:
        writes.append("first")
        await asyncio.sleep(5)
        writes.append("second")
        return _result(resolved=True)

    monkeypatch.setattr(jobs, "renew", lost)
    monkeypatch.setattr(pf, "_retry_as_writer", retry)

    result = await asyncio.wait_for(pf._run_job(_job(deadline=time.monotonic() + 0.6), ch=None), 3)

    assert writes == ["first"] and not sent
    assert (result.retried, result.reason) == (False, "pending")


async def test_a_run_s_writes_follow_its_renewed_lease(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the run's sends keep its claim's first deadline: every write of a replay
    that outlasts it would be refused as late while its job is still held."""
    monkeypatch.setattr(pf, "_LEASE_S", 0.6)  # renewed every 0.1 s
    _calls(monkeypatch, jobs, "complete", "fail")
    left: list[float] = []

    async def renew(job: jobs.Job, lease_s: float, **_: Any) -> jobs.Job:
        return dataclasses.replace(job, deadline=time.monotonic() + lease_s)

    async def retry(failure: pf.ProjectionFailureRow, *, ch: Any) -> Any:
        await asyncio.sleep(1)  # past the claim's deadline
        end = rmt_carry._lease_end()
        assert end is not None
        left.append(end - time.monotonic())
        return _result(resolved=True)

    monkeypatch.setattr(jobs, "renew", renew)
    monkeypatch.setattr(pf, "_retry_as_writer", retry)

    result = await pf._run_job(_job(deadline=time.monotonic() + 0.6), ch=None)

    assert result.resolved and left[0] > 0


async def test_a_run_whose_payload_save_finds_its_job_taken_reports_pending(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the retry answers the lost job as its error: the op would report an
    error for a failure an operator just resolved, and the worker count it failed."""
    from server.memory.store import conflict_resolver

    sent = _calls(monkeypatch, jobs, "complete", "fail")

    async def save(job: jobs.Job, payload: dict[str, Any], **kw: Any) -> jobs.Job:
        raise jobs.JobLost("an operator resolved it")

    async def follow(failure: pf.ProjectionFailureRow, *, ch: Any) -> str:
        await pf._update_payload(failure, {"landed": [1]}, ch=ch)
        return ""

    async def not_erasing(org: str, *, ch: Any = None) -> bool:
        return False

    monkeypatch.setattr(jobs, "save", save)
    monkeypatch.setattr(pf, "_retry_follow_rows", follow)
    monkeypatch.setattr(conflict_resolver, "under_erasure", not_erasing)

    result = await pf._run_job(_job(), ch=None)

    assert (result.retried, result.reason, result.error) == (False, "pending", "")
    assert not sent


async def test_a_payload_change_is_saved_under_the_run_s_token(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    saved: list[Any] = []

    async def save(job: jobs.Job, payload: dict[str, Any], **kw: Any) -> jobs.Job:
        saved.append((job.token, payload))
        raise jobs.JobLost("taken")

    monkeypatch.setattr(jobs, "save", save)
    failure = pf._claimed(_job())

    with pytest.raises(jobs.JobLost):
        await pf._update_payload(failure, {"landed": [1]}, drop=("pairs",), ch=None)

    ((token, payload),) = saved
    assert token == 4
    assert payload["users"] == {"u1": {"user_id": "u1", "landed": [1]}}
    assert payload["error_message"] == "boom"


async def test_a_retirement_s_saved_payload_stays_under_its_users(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    saved: list[Any] = []

    async def save(job: jobs.Job, payload: dict[str, Any], **kw: Any) -> jobs.Job:
        saved.append(payload)
        return job

    monkeypatch.setattr(jobs, "save", save)
    users = {
        user: {"pairs": [[f"m{n}", "w"]], "retired": [_retired(user, n)], "reason": "r"}
        for n, user in enumerate(("alice", "bob"))
    }
    failure = pf._claimed(_job(payload={"users": users}, user_id="-"))

    await pf._update_payload(failure, {"landed": [1]}, ch=None)

    (payload,) = saved
    assert payload["users"] == {u: {**part, "landed": [1]} for u, part in users.items()}


async def test_the_op_retry_claims_each_failure_by_id_right_before_it_runs(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = uuid.UUID(int=9)
    listed = [pf._claimed(_job()), pf._claimed(_job(id=other))]
    order: list[Any] = []

    async def listing(**kw: Any) -> list[pf.ProjectionFailureRow]:
        return listed

    async def claim_ids(org: str, kind: str, ids: list[uuid.UUID], **kw: Any) -> Any:
        order.append(("claim", ids))
        return [_job(id=ids[0])] if ids[0] != other else []

    async def run(job: jobs.Job, *, ch: Any) -> Any:
        order.append(("run", job.id))
        return _result(resolved=True)

    async def due_now(org: str, ids: list[uuid.UUID], **kw: Any) -> None:
        assert kw == {"graced": pf._GRACED, "grace_s": pf.OWED_GRACE_S}
        order.append(("due", org, ids))

    monkeypatch.setattr(pf, "list_projection_failures", listing)
    monkeypatch.setattr(jobs, "claim_ids", claim_ids)
    monkeypatch.setattr(pg_repairs, "due_now", due_now)
    monkeypatch.setattr(pf, "_run_job", run)

    results = await pf.retry_projection_failures(org="o", ch=object())

    assert order == [
        ("due", "o", [uuid.UUID(FAILURE), other]),
        ("claim", [uuid.UUID(FAILURE)]),
        ("run", uuid.UUID(FAILURE)),
        ("claim", [other]),
    ]
    # Held by the worker's run: left to it.
    assert [r.reason for r in results] == ["", "pending"]


async def test_the_pass_claims_past_every_waiting_org_then_sweeps(
    postgres: RecordingCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import org_registry
    from server.llm import customer
    from server.memory.store import conflict_resolver

    claims: list[Any] = []

    async def claim(kind: str, **kw: Any) -> Any:
        claims.append((kind, kw))
        return (None, []) if len(claims) > 1 else ("o", [_job()])

    async def run(job: jobs.Job, *, ch: Any) -> Any:
        return _result(resolved=True)

    async def refused() -> list[str]:
        return ["r"]

    async def off() -> set[str]:
        return {"s"}

    async def erasing(**_: Any) -> list[str]:
        return ["e"]

    swept: list[Any] = []

    async def sweep(kind: str, keep_s: float, **kw: Any) -> tuple[int, None]:
        swept.append((kind, keep_s, kw["states"]))
        return len(swept), None

    monkeypatch.setattr(jobs, "sweep", sweep)
    monkeypatch.setattr(jobs, "claim", claim)
    monkeypatch.setattr(pf, "_run_job", run)
    monkeypatch.setattr(pf, "_served_last", None)
    monkeypatch.setattr(org_registry, "work_refused", refused)
    monkeypatch.setattr(customer, "switched_off_orgs", off)
    monkeypatch.setattr(conflict_resolver, "erasing_orgs", erasing)
    monkeypatch.setattr("server.memory.workers.projection_repair.record_pass", _no_record)

    result = await worker.run_pass(worker.ProjectionRepairConfig(max_failures_per_pass=5))

    assert [kw for _, kw in claims] == [
        {"limit": 1, "lease_s": 120, "after": None, "refused": ["e", "r", "s"]},
        {"limit": 1, "lease_s": 120, "after": "o", "refused": ["e", "r", "s"]},
    ]
    assert (result.scanned, result.resolved) == (1, 1)
    assert swept == [
        (pg_repairs.KIND, pf._KEEP_RESOLVED_S, ("done",)),
        (pg_repairs.KIND, 0, ("cancelled",)),
    ]
    assert result.swept == 3
    assert not postgres.calls


class _Pass:
    outcome: dict[str, Any] = {}

    def __enter__(self) -> _Pass:
        return self

    def __exit__(self, *exc: Any) -> None:
        return None


def _no_record(name: str) -> _Pass:
    return _Pass()


# --- the first boot's step --------------------------------------------------------------


def _ch_row(n: int, status: str, projection: str = pf.EDGES_CLOSE, **kw: Any) -> dict[str, Any]:
    return {
        "failure_id": str(uuid.UUID(int=n)),
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "projection": projection,
        "source_operation": "memory.set",
        "source_resource_id": "src",
        "memory_keys": ["k"],
        "error_type": "RuntimeError",
        "error_message": kw.pop("error_message", "boom"),
        "payload": kw.pop("payload", '{"user_id": "u1"}'),
        "status": status,
        "created_at": NOW.replace(tzinfo=None) + timedelta(seconds=n),
        **kw,
    }


def test_an_active_failure_is_carried_ready_and_an_abandoned_one_failed() -> None:
    active = pf.carried_job(_ch_row(1, "active"))
    graced = pf.carried_job(_ch_row(2, "active", projection=pf.FOLLOW_OWED))
    abandoned = pf.carried_job(
        _ch_row(3, "abandoned", error_message="boom; abandoned: malformed_payload")
    )

    assert (active.state, active.due_at, active.created_at) == (
        "ready",
        None,
        NOW + timedelta(seconds=1),
    )
    assert active.job.id == uuid.UUID(int=1) and active.job.user_id == "u1"
    assert graced.due_at == NOW + timedelta(seconds=2 + pf.OWED_GRACE_S)
    assert (abandoned.state, abandoned.last_error) == ("failed", "malformed_payload")
    assert abandoned.job.payload["error_message"] == "boom"


def _boot(
    monkeypatch: pytest.MonkeyPatch,
    rows: list[dict[str, Any]],
    sizes: list[int],
    unfinished: Unfinished | None = None,
) -> tuple[Any, list[Any]]:
    """The step over `rows` of `sizes` bytes, each read recorded, a user's erasure
    unfinished unless `unfinished` names others."""
    if unfinished is None:
        unfinished = Unfinished(users=frozenset({("o", "erased")}))
    reads: list[Any] = []

    def past(after: Any) -> int:
        return 0 if after is None else int(uuid.UUID(after[4]))

    async def carried_sizes(ch: Any, after: Any, limit: int) -> list[int]:
        reads.append(("sizes", limit))
        return sizes[past(after) : past(after) + limit]

    async def carried(ch: Any, after: Any, limit: int) -> list[dict[str, Any]]:
        reads.append(("rows", limit))
        return rows[past(after) : past(after) + limit]

    monkeypatch.setattr(pf, "carried_sizes", carried_sizes)
    monkeypatch.setattr(pf, "carried_failures", carried)
    return projection_repair_boot.mode_step(None, unfinished), reads


async def test_the_step_pages_by_key_and_leaves_out_an_erasure_s_rows(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    rows = [
        _ch_row(1, "active"),
        _ch_row(2, "active", payload='{"user_id": "erased"}'),
        _ch_row(3, "abandoned"),
        _ch_row(4, "active"),
    ]
    step, _ = _boot(monkeypatch, rows, [10] * 4)
    copies: list[Any] = []

    async def copy(conn: Any, carried_rows: list[jobs.Carried]) -> jobs.Copied:
        copies.append([c.job.id.int for c in carried_rows])
        return jobs.Copied(len(carried_rows), 1)

    monkeypatch.setattr(jobs, "copy", copy)
    monkeypatch.setattr(projection_repair_boot, "_ROWS", 3)

    first = await step.page(None)
    assert first.insert is not None
    with caplog.at_level(logging.WARNING, logger="loom.memory.projection_repair_boot"):
        assert await first.insert(None) == 2
    assert "1 Postgres cannot store left out" in caplog.text
    key = ["o", "n", pf.EDGES_CLOSE, "2026-09-12 10:00:03", str(uuid.UUID(int=3))]
    assert first.last == [part.encode().hex() for part in key]
    second = await step.page(first.last)
    assert second.last is None  # a short page is the last
    assert second.insert is not None and await second.insert(None) == 1
    assert copies == [[1, 3], [4]]


async def test_the_step_leaves_out_a_retirement_naming_an_erased_row_s_user(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when the step leaves out a failure by its writer alone: a retirement names the
    user of each row it retired in its entry, by which that user's ClickHouse step deletes
    it (`PAYLOAD_UID`), so the copy would bring back a job the resumed saga cannot find."""
    retired = '{"pairs": [["m1", "w"]], "retired": [{"memory_id": "m1", "user_id": "erased"}]}'
    rows = [_ch_row(1, "active", pf.FOLLOW_OWED, payload=retired), _ch_row(2, "active")]
    step, _ = _boot(monkeypatch, rows, [10, 10])
    copies: list[Any] = []

    async def copy(conn: Any, carried_rows: list[jobs.Carried]) -> jobs.Copied:
        copies.extend(c.job.id.int for c in carried_rows)
        return jobs.Copied(len(carried_rows), 0)

    monkeypatch.setattr(jobs, "copy", copy)
    page = await step.page(None)
    assert page.insert is not None and await page.insert(None) == 1
    assert copies == [2]


async def test_a_session_erasure_leaves_no_failure_out(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when the step leaves out a failure by the session its payload names: no
    session erasure deletes a failure, so the clear would drop it unrepaired."""
    rows = [_ch_row(1, "active", payload='{"user_id": "u1", "session_id": "s1"}')]
    unfinished = Unfinished(sessions=frozenset({("o", "n", "s1")}), session_orgs=frozenset({"o"}))
    step, _ = _boot(monkeypatch, rows, [10], unfinished)
    copies: list[Any] = []

    async def copy(conn: Any, carried_rows: list[jobs.Carried]) -> jobs.Copied:
        copies.extend(c.job.id.int for c in carried_rows)
        return jobs.Copied(len(carried_rows), 0)

    monkeypatch.setattr(jobs, "copy", copy)
    page = await step.page(None)
    assert page.insert is not None and await page.insert(None) == 1
    assert copies == [1]


async def test_the_clear_spares_the_rows_the_step_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cleared: list[Any] = []

    async def clear(ch: Any, namespaces: Any, writers: Any) -> None:
        cleared.append((namespaces, writers))

    monkeypatch.setattr(pf, "clear_failures", clear)
    unfinished = Unfinished(
        namespaces=frozenset({("o", "gone")}),
        users=frozenset({("o", "erased")}),
        sessions=frozenset({("o", "n", "s1")}),
    )
    step = projection_repair_boot.mode_step(None, unfinished)
    assert step.clear is not None
    await step.clear()
    assert cleared == [({("o", "gone")}, {("o", "erased")})]


def test_the_step_refuses_an_erasure_whose_scope_it_cannot_read() -> None:
    """Fails when the step runs past a namespace list it cannot read: it would leave out
    the org's failures, which no repair would then reach."""
    with pytest.raises(RuntimeError, match="cannot be read"):
        projection_repair_boot.mode_step(None, Unfinished(orgs=frozenset({"o"})))


async def test_a_page_stops_at_its_bytes_and_reads_whole_only_what_fits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a page reads the text of more failures than fit its bytes, or copies
    nothing past a failure larger than them."""
    monkeypatch.setattr(projection_repair_boot, "_BYTES", 100)
    rows = [_ch_row(n, "active") for n in range(1, 6)]
    step, reads = _boot(monkeypatch, rows, [60, 30, 20, 500, 5])

    first = await step.page(None)
    assert reads == [("sizes", 1000), ("rows", 2)]
    second = await step.page(first.last)  # 20 fits; 500 would not
    third = await step.page(second.last)  # one too large for the bytes alone
    fourth = await step.page(third.last)

    assert [r[1] for r in reads[2:]] == [1000, 1, 1000, 1, 1000, 1]
    assert fourth.last is None


async def test_the_copy_reads_sizes_then_rows_by_key_range() -> None:
    ch = RecordingCH().on("FROM loom.memory_projection_failures", [])
    after = ["o", "n", "p", "2026-09-12 10:00:03", FAILURE]

    await pf.carried_sizes(ch, after, 1000)
    await pf.carried_failures(ch, after, 3)
    await pf.clear_failures(ch, {("o", "gone")}, {("o", "erased")})

    sizes, read, clear = ch.calls
    for sent in (sizes, read):
        assert "PREWHERE status IN ('active', 'abandoned')" in sent.sql
        # Column by column, which the primary index prunes to the range.
        assert "(org > {a0:String} OR (org = {a0:String} AND" in sent.sql
        assert {f"a{n}": v for n, v in enumerate(after)}.items() <= sent.params.items()
    assert "length(payload)" in sizes.sql and " payload," not in sizes.sql
    assert (sizes.params["lim"], read.params["lim"]) == (1000, 3)
    assert clear.sql.startswith("ALTER TABLE loom.memory_projection_failures DELETE WHERE NOT")
    assert "(org, JSONExtractString(payload, 'user_id')) IN {uid:" in clear.sql
    # A retirement's entries name the users of its rows, as the erasure step reads them.
    assert "(org, JSONExtractString(e, 'user_id'))), JSONExtractArrayRaw(payload, 'retired')" in (
        clear.sql
    )
    assert clear.params == {"ns": [("o", "gone")], "uid": [("o", "erased")]}
    assert "mutations_sync = 0" in clear.sql


# --- the org scope in Postgres ----------------------------------------------------------


async def test_the_org_scope_reads_the_same_in_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    args: list[Any] = []

    def bind(value: Any) -> str:
        args.append(value)
        return f"${len(args)}"

    member = OrgScopeFilter(True, MEMBER_WHERE, {"ns_list": ["a"]})
    assert member.pg_terms(bind) == ["namespace = ANY($1::text[])"]
    admin = OrgScopeFilter(
        True,
        " AND (NOT startsWith(namespace, {col_prefix:String})"
        " OR namespace IN {col_readable:Array(String)})"
        f" AND {not_reserved_sql()} AND namespace NOT IN {{ns_hidden:Array(String)}}",
        {"col_prefix": "col-", "col_readable": ["col-x"], "ns_hidden": ["secret"]},  # type: ignore[dict-item]
        hidden=("secret",),
    )
    assert admin.pg_terms(bind) == [
        "(NOT starts_with(namespace, $2::text) OR namespace = ANY($3::text[]))",
        NOT_RESERVED_PG,
        "NOT (namespace = ANY($4::text[]))",
    ]
    assert args == [["a"], "col-", ["col-x"], ["secret"]]
    # Auth off: only the reserved names stay out.
    assert (await resolve_org_scope("o")).pg_terms(bind) == [NOT_RESERVED_PG]

    async def hidden(org: str) -> list[str]:
        return ["secret"]

    monkeypatch.setattr("server.auth.context.restricted_namespaces_hidden_from", hidden)
    terms = (await every_namespace_scope("o")).pg_terms(bind)
    assert terms == [NOT_RESERVED_PG, "NOT (namespace = ANY($5::text[]))"]


async def test_hidden_names_past_one_parameter_are_one_array_in_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = [f"secret-{n:03}-" + "x" * 1000 for n in range(100)]

    async def hidden(org: str) -> list[str]:
        return names

    monkeypatch.setattr("server.auth.context.restricted_namespaces_hidden_from", hidden)
    scope = await every_namespace_scope("o")
    assert "ns_hidden_1" in scope.params
    args: list[Any] = []

    def bind(value: Any) -> str:
        args.append(value)
        return f"${len(args)}"

    assert scope.pg_terms(bind) == [NOT_RESERVED_PG, "NOT (namespace = ANY($1::text[]))"]
    assert args == [names]


@pytest.mark.parametrize(
    "scope",
    [
        owner_report.namespace_scope(["a"]),
        OrgScopeFilter(True, " AND m.namespace IN {ns_list:Array(String)}", {"ns_list": ["a"]}),
        OrgScopeFilter(True, f" AND {not_reserved_sql()} AND agent = 'a'", {}),
    ],
    ids=["another parameter", "another column", "another term"],
)
def test_a_scope_postgres_cannot_render_refuses_the_read(scope: OrgScopeFilter) -> None:
    """Fails when a term the Postgres read drops would widen it past the ClickHouse one."""
    with pytest.raises(ValueError):
        scope.pg_terms(lambda value: "$1")
