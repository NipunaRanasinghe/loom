"""`memory.promote` and `memory.demote` under the Postgres authority
(server/memory/app/promote.py): the shared head and its held `shared.publish` job commit in
one transaction, and the job's rows go to ClickHouse after the commit
(server/memory/app/shared_publish.py::send_held). The head statements run against Postgres
in tests/integration/test_shared_heads_pg.py; the statement order around the commit is
pinned in tests/unit/test_write_stamps.py."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core import jobs, pg, pg_lease
from server.core.ch import statement_timeout
from server.core.hashing import sha256_value
from server.memory.api.models_lifecycle import MemoryDemoteInput
from server.memory.app import promote, shared_publish
from server.memory.store import pg_shared, refusals
from server.memory.store import shared as shared_repo
from server.memory.store.rows import MemoryRow, next_version
from server.settings import settings

HEAD = UUID("00000000-0000-0000-0000-0000000000aa")
SOURCE = "00000000-0000-0000-0000-0000000000bb"
ENTRY = "o/ns/agent/alice/-/k"
NOW = datetime(2026, 1, 1)
# The bound a writer's wait reads, before any test replaces it.
INSERT_BOUND_S = pg.insert_bound_s


def _shared(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "ns",
        "memory_key": "shared/k",
        "value": "the shared value",
        "memory_type": "fact",
        "confidence": 0.9,
        "promoted_from": [ENTRY],
        "promotion_event": "e",
        "promoted_from_candidate_id": None,
        "promoted_by": "alice",
        "rationale": "kept",
        "promoted_at": NOW,
        "reversible_until": NOW + timedelta(days=1),
        "superseded_by": None,
        "tombstoned_at": None,
        "version": 9,
    }
    row.update(over)
    return row


def _source() -> MemoryRow:
    return MemoryRow(
        memory_id=SOURCE,
        org="o",
        namespace="ns",
        agent="agent",
        user_id="alice",
        session_id="-",
        memory_key="k",
        memory_type="fact",
        value="the shared value",
        confidence=0.9,
        version=1,
        pinned=False,
        created_at=NOW,
        expires_at=None,
        source_class="user",
    )


def _job() -> jobs.Job:
    return jobs.Job("o", uuid4(), pg_shared.KIND, "ns", {}, 1, 1, NOW, 10**12)


class _World:
    """Postgres transactions and the calls a case makes, in order."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.commits: list[dict[str, Any]] = []
        self.sent: list[jobs.Job] = []


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    w = _World()
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    @asynccontextmanager
    async def transaction(*_a: Any, **_k: Any) -> Any:
        w.log.append("BEGIN")
        yield object()
        w.log.append("COMMIT")

    async def commit(_conn: Any, head: Any, row: Any, **kw: Any) -> jobs.Job:
        w.log.append("commit")
        w.commits.append({"head": head, "row": dict(row), **kw})
        return _job()

    async def send_held(job: jobs.Job) -> None:
        w.log.append("send")
        w.sent.append(job)

    async def lock_postgres(*_a: Any, **_k: Any) -> None:
        w.log.append("lock")

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg_shared, "commit", commit)
    monkeypatch.setattr(shared_publish, "send_held", send_held)
    monkeypatch.setattr(refusals, "lock_postgres", lock_postgres)
    monkeypatch.setattr(promote, "writer_actor", lambda: "agent:a")
    return w


def _publication() -> promote._Held:
    return promote._Held(refusals.Publication(lambda _b: None, object()), _source())


# -- promote -------------------------------------------------------------------------------


async def test_a_promotion_commits_over_its_heads_memory_id_and_above_its_version(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    ahead = next_version() + 10**12  # a head whose writer's clock ran ahead

    async def lock_head(_conn: Any, *_a: Any, **kw: Any) -> pg_shared.WriterHead:
        world.log.append("lock_head")
        return pg_shared.WriterHead(HEAD, ahead, _shared(version=ahead))

    monkeypatch.setattr(pg_shared, "lock_head", lock_head)
    vector = {"memory_key": "shared/k", "embedding": [0.5]}
    job = await promote._write_shared(_shared(), vector, _publication())
    assert job is not None and world.log == ["lock_head", "commit"]
    (done,) = world.commits
    assert done["head"].memory_id == HEAD
    assert done["row"]["version"] == ahead + 2 == done["vector"]["version"]
    assert done["content_sha256"] == sha256_value("the shared value")
    assert (done["actor"], done["source_class"]) == ("agent:a", "user")
    assert done["sources"] == {ENTRY: SOURCE}
    assert done["lease_s"] == settings.pg_request_lease_seconds


async def test_a_definition_is_versioned_above_the_vectors_clickhouse_holds(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    floor = next_version() + 10**12

    async def lock_head(*_a: Any, **_k: Any) -> pg_shared.WriterHead:
        return pg_shared.WriterHead(HEAD, 0, {})

    async def heads(*_a: Any, **kw: Any) -> list[dict[str, Any]]:
        world.log.append(f"definitions on {'the' if kw['conn'] else 'no'} transaction")
        return []

    monkeypatch.setattr(pg_shared, "lock_head", lock_head)
    monkeypatch.setattr(pg_shared, "definitions", heads)
    held = promote._Held(_publication().publication, _source(), floor)
    row = _shared(memory_key="definition/term")
    await promote._write_definition("o", "ns", {"term"}, row, None, held)
    assert world.log == ["definitions on the transaction", "commit"]
    assert world.commits[0]["row"]["version"] == floor + 2
    assert world.commits[0]["vector"] is None


async def test_a_definitions_vector_floor_is_read_before_its_transaction(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    @asynccontextmanager
    async def claim(*_a: Any) -> Any:
        world.log.append("claim")
        yield

    async def newest(*_a: Any) -> int:
        world.log.append("floor")
        return 41

    @asynccontextmanager
    async def publication(*_a: Any, **_k: Any) -> Any:
        world.log.append("BEGIN")
        yield refusals.Publication(lambda _b: None, object())

    monkeypatch.setattr(promote, "_definition_claim", claim)
    monkeypatch.setattr(shared_repo, "newest_shared_vector_version", newest)
    monkeypatch.setattr(refusals, "source_publication", publication)
    monkeypatch.setattr(promote, "get_client", lambda: None)
    async with promote._promotion_admission(_source(), "definition/t", definition=True) as held:
        assert held.vector_floor == 41
    assert world.log == ["claim", "floor", "BEGIN"]


async def test_the_definition_check_reads_loom_shared_on_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    read: list[str] = []

    async def from_clickhouse(*_a: Any) -> list[dict[str, Any]]:
        read.append("loom.shared")
        return []

    async def from_heads(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        raise AssertionError("no Postgres read on ClickHouse")

    monkeypatch.setattr(shared_repo, "shared_definitions", from_clickhouse)
    monkeypatch.setattr(pg_shared, "definitions", from_heads)
    await promote._check_shared_definitions("o", "ns", {"term"}, "definition/term")
    assert read == ["loom.shared"]


# -- demote --------------------------------------------------------------------------------


def _demote_input(key: str = "shared/k") -> MemoryDemoteInput:
    return MemoryDemoteInput(org="o", namespace="ns", memory_key=key, rationale="retired")


@pytest.fixture
def head(world: _World, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The key's live head, read locked in the demote's transaction."""
    state: dict[str, Any] = {"row": _shared(), "keeps": True, "scrubbed": [3.0], "slept": []}

    async def read_head(
        *_a: Any, conn: Any = None, lock: Any = None
    ) -> pg_shared.WriterHead | None:
        assert conn is not None and lock == "UPDATE"
        world.log.append("head")
        row = state["row"]
        return (
            None if row is None else pg_shared.WriterHead(HEAD, row["version"], row, "sha", "user")
        )

    async def keeps(*_a: Any) -> bool:
        return state["keeps"]

    async def sources(*_a: Any) -> dict[str, Any]:
        return {ENTRY: UUID(SOURCE)}

    async def scrub(_conn: Any, org: str, namespace: str, memory_id: UUID) -> list[float]:
        world.log.append(f"scrub {memory_id}")
        return state["scrubbed"]

    async def sleep(seconds: float) -> None:
        world.log.append("sleep")
        state["slept"].append(seconds)

    @asynccontextmanager
    async def claim(*_a: Any) -> Any:
        # The claim bounds each statement of its block, as `leases._claim_block` does.
        world.log.append("claim")
        with statement_timeout(4.5):
            yield
        world.log.append("unclaim")

    monkeypatch.setattr(pg_shared, "read_head", read_head)
    monkeypatch.setattr(refusals, "retirement_keeps_value", keeps)
    monkeypatch.setattr(pg_shared, "head_sources", sources)
    monkeypatch.setattr(jobs, "scrub_memory", scrub)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: 2.0)
    monkeypatch.setattr(promote, "_definition_claim", claim)
    monkeypatch.setattr(promote, "naive_utc_now", lambda: NOW)
    return state


async def test_a_demote_whose_sources_are_provable_tombstones_the_value_with_them(
    world: _World, head: dict[str, Any]
) -> None:
    out = await promote.handle_memory_demote(_demote_input())
    assert out.demoted and out.was_reversible
    assert world.log == ["BEGIN", "lock", "head", "commit", "COMMIT", "send"]
    (done,) = world.commits
    tomb = done["row"]
    assert tomb["value"] == "the shared value" and tomb["promoted_from"] == [ENTRY]
    assert tomb["tombstoned_at"] == NOW and tomb["version"] >= 11
    assert tomb["rationale"] == "retired"
    assert done["sources"] == {ENTRY: UUID(SOURCE)}
    assert done["content_sha256"] == "sha"
    assert done["lease_s"] == settings.pg_request_lease_seconds
    assert head["slept"] == []


async def test_a_demote_an_erasure_refuses_leaves_a_version_only_head(
    world: _World, head: dict[str, Any]
) -> None:
    head["keeps"] = False
    await promote.handle_memory_demote(_demote_input())
    assert world.log == [
        "BEGIN",
        "lock",
        "head",
        f"scrub {HEAD}",
        "commit",
        "COMMIT",
        "sleep",
        "send",
    ]
    (done,) = world.commits
    tomb = done["row"]
    assert tomb["value"] == "" and tomb["promoted_from"] == []
    assert pg_shared.version_only(tomb)
    assert (done["sources"], done["content_sha256"]) == ({}, "")
    # The held job's lease outlasts every scrubbed run's send, and the demote waits as long
    # past its commit before its send.
    assert done["lease_s"] == settings.pg_request_lease_seconds + 3.0 + 2.0
    assert head["slept"] == [3.0 + 2.0]


@pytest.mark.parametrize("left", [[-120.0], [-120.0, -2.5]], ids=["one", "two"])
async def test_a_demote_whose_scrubbed_jobs_are_past_their_quiet_time_waits_for_none(
    world: _World, head: dict[str, Any], left: list[float]
) -> None:
    """A finished job's lease ended at its completion: its time left is below zero, and past
    the insert bound no send of it can land."""
    head["keeps"] = False
    head["scrubbed"] = left
    out = await promote.handle_memory_demote(_demote_input())
    assert out.demoted and "sleep" not in world.log and world.log[-1] == "send"
    assert world.commits[0]["lease_s"] == settings.pg_request_lease_seconds
    assert head["slept"] == []


@pytest.mark.parametrize("row", [None, _shared(tombstoned_at=NOW)], ids=["none", "tombstoned"])
async def test_a_demote_of_no_live_head_commits_nothing(
    world: _World, head: dict[str, Any], row: dict[str, Any] | None
) -> None:
    head["row"] = row
    out = await promote.handle_memory_demote(_demote_input())
    assert not out.demoted
    assert world.log == ["BEGIN", "lock", "head", "COMMIT"]


async def test_a_definitions_demote_reads_its_vector_floor_before_the_transaction(
    world: _World, head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    floor = next_version() + 10**12

    async def newest(*_a: Any) -> int:
        world.log.append("floor")
        return floor

    monkeypatch.setattr(shared_repo, "newest_shared_vector_version", newest)
    head["row"] = _shared(memory_key="definition/term")
    await promote.handle_memory_demote(_demote_input("definition/term"))
    assert world.log[:3] == ["claim", "floor", "BEGIN"]
    assert world.commits[0]["row"]["version"] == floor + 2


async def test_a_definitions_demote_waits_and_sends_after_its_claim(
    world: _World, head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The claim cuts its block off well inside its TTL, and bounds each statement in it:
    the wait for the scrubbed runs and the send run after it, and the bound they wait out
    is read outside it, as long as the scrubbed runs' sends can land."""

    async def newest(*_a: Any) -> int:
        return 0

    monkeypatch.setattr(shared_repo, "newest_shared_vector_version", newest)
    monkeypatch.setattr(pg, "insert_bound_s", INSERT_BOUND_S)
    bound = INSERT_BOUND_S()
    with statement_timeout(4.5):
        assert INSERT_BOUND_S() < bound
    head["keeps"] = False
    head["row"] = _shared(memory_key="definition/term")
    out = await promote.handle_memory_demote(_demote_input("definition/term"))
    assert out.demoted
    assert world.log[-4:] == ["COMMIT", "unclaim", "sleep", "send"]
    assert world.commits[0]["lease_s"] == settings.pg_request_lease_seconds + 3.0 + bound
    assert head["slept"] == [3.0 + bound]


async def test_a_shared_tombstone_is_never_sent_through_the_clickhouse_retirement(
    world: _World,
) -> None:
    with pytest.raises(RuntimeError):
        async with refusals.shared_retirement(None, _shared(tombstoned_at=NOW)):  # type: ignore[arg-type]
            pass


# -- the send after the commit -------------------------------------------------------------


@pytest.fixture
def sends(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """What the held job's send and its completion do, in order."""
    done: list[str] = []

    async def complete(job: jobs.Job) -> None:
        done.append("complete")

    async def fail(job: jobs.Job, error: str, *, retry_after_s: float) -> None:
        done.append(f"fail {retry_after_s}")

    monkeypatch.setattr(jobs, "complete", complete)
    monkeypatch.setattr(jobs, "fail", fail)
    return done


async def test_a_held_job_is_sent_under_its_lease_then_completed(
    sends: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import rmt_carry

    async def send(batch: Any) -> None:
        assert rmt_carry._lease_end.get() == batch[0].deadline
        sends.append("send")

    monkeypatch.setattr(shared_publish, "send", send)
    await shared_publish.send_held(_job())
    assert sends == ["send", "complete"]


async def test_a_held_send_that_fails_releases_the_job_and_answers_publication_pending(
    sends: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def send(_batch: Any) -> None:
        raise ConnectionError("ClickHouse is down")

    monkeypatch.setattr(shared_publish, "send", send)
    with pytest.raises(pg_lease.PublicationPending) as raised:
        await shared_publish.send_held(_job())
    assert raised.value.status_code == 503 and raised.value.extra["committed"] is True
    assert sends == [f"fail {settings.pg_delivery_interval_seconds}"]


async def test_a_held_job_a_fence_took_is_left_to_it(
    sends: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def send(_batch: Any) -> None:
        sends.append("send")

    async def lost(_job: jobs.Job) -> None:
        raise jobs.JobLost("scrubbed")

    monkeypatch.setattr(shared_publish, "send", send)
    monkeypatch.setattr(jobs, "complete", lost)
    await shared_publish.send_held(_job())
    # Neither released nor failed: the fence that took it waited the send out.
    assert sends == ["send"]


async def test_a_held_job_past_its_lease_is_not_sent(
    sends: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def send(_batch: Any) -> None:
        raise AssertionError("no send past the lease")

    monkeypatch.setattr(shared_publish, "send", send)
    late = jobs.Job("o", uuid4(), pg_shared.KIND, "ns", {}, 1, 1, NOW, 0.0)
    with pytest.raises(pg_lease.PublicationPending):
        await shared_publish.send_held(late)
    assert sends == [f"fail {settings.pg_delivery_interval_seconds}"]
