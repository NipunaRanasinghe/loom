"""A shared vector's repair under the Postgres authority
(server/memory/store/shared.py::repair_shared_embeddings): a held `shared.publish` job of
the head commits while the head is the one proved, and the vector goes to ClickHouse after
the commit, under the job's lease."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core import jobs, pg_lease, rmt_carry
from server.memory.store import pg_shared, refusals
from server.memory.store import shared as shared_repo
from server.settings import settings

HEAD = UUID("00000000-0000-0000-0000-0000000000aa")
WHEN = datetime(2026, 1, 1)
SHARED = {"memory_key": "shared/k", "value": "v", "tombstoned_at": None, "version": 9}


class _Source:
    value = "v"
    source_class = "user"
    verified_by = ""
    verified_sha256 = ""


def _vector() -> dict[str, Any]:
    return {"org": "o", "namespace": "ns", "memory_key": "shared/k", "scope": "shared"}


@pytest.fixture
def repair(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A repair whose source still qualifies, logging its steps in order."""
    state: dict[str, Any] = {"log": [], "head": SHARED, "fail_send": False}
    log = state["log"]
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    async def proof(row: Any, *, ch: Any) -> Any:
        return dict(SHARED), _Source(), {"alice"}

    @asynccontextmanager
    async def publication(*_a: Any, **_k: Any) -> Any:
        log.append("BEGIN")
        yield refusals.Publication(lambda _b: None, object())
        log.append("COMMIT")

    async def read_head(*key: Any, conn: Any = None, lock: Any = None) -> pg_shared.WriterHead:
        assert conn is not None and lock == "SHARE"
        log.append("head")
        return pg_shared.WriterHead(HEAD, 9, state["head"])

    async def enqueue(
        _conn: Any, org: str, ns: str, key: str, head: Any, *, lease_s: float
    ) -> jobs.Job:
        assert key == "shared/k" and head.memory_id == HEAD
        assert lease_s == settings.pg_request_lease_seconds
        log.append("job")
        return jobs.Job(org, uuid4(), pg_shared.KIND, ns, {}, 1, 1, WHEN, 10**12)

    async def insert(rows: Any, *, ch: Any) -> None:
        assert rmt_carry._lease_end.get() == 10**12
        if state["fail_send"]:
            raise ConnectionError("ClickHouse is down")
        log.append("insert")
        state["sent"] = list(rows)

    async def complete(_job: Any) -> None:
        log.append("complete")

    async def fail(_job: Any, _error: str, *, retry_after_s: float) -> None:
        log.append(f"fail {retry_after_s}")

    monkeypatch.setattr(shared_repo, "shared_embedding_source", proof)
    monkeypatch.setattr(refusals, "source_publication", publication)
    monkeypatch.setattr(pg_shared, "read_head", read_head)
    monkeypatch.setattr(pg_shared, "enqueue_repair", enqueue)
    monkeypatch.setattr(pg_shared, "insert_vectors", insert)
    monkeypatch.setattr(jobs, "complete", complete)
    monkeypatch.setattr(jobs, "fail", fail)
    return state


async def test_a_repair_commits_its_job_then_sends_the_vector_under_its_lease(
    repair: dict[str, Any],
) -> None:
    row = _vector()
    assert await shared_repo.repair_shared_embeddings([row], ch=None) == [row]  # type: ignore[arg-type]
    assert repair["log"] == ["BEGIN", "head", "job", "COMMIT", "insert", "complete"]
    (sent,) = repair["sent"]
    assert sent["source_class"] == "user" and sent["verified"] == 0


async def test_a_repair_of_a_head_that_moved_sends_nothing(repair: dict[str, Any]) -> None:
    repair["head"] = {**SHARED, "version": 11}
    assert await shared_repo.repair_shared_embeddings([_vector()], ch=None) == []  # type: ignore[arg-type]
    assert repair["log"] == ["BEGIN", "head", "COMMIT"]


async def test_a_repair_whose_send_fails_releases_its_job_and_raises(
    repair: dict[str, Any],
) -> None:
    repair["fail_send"] = True
    with pytest.raises(ConnectionError):
        await shared_repo.repair_shared_embeddings([_vector()], ch=None)  # type: ignore[arg-type]
    retry = settings.pg_delivery_interval_seconds
    assert repair["log"] == ["BEGIN", "head", "job", "COMMIT", f"fail {retry}"]


async def test_a_repair_past_its_lease_sends_nothing(
    repair: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def late(
        _conn: Any, org: str, ns: str, key: str, head: Any, *, lease_s: float
    ) -> jobs.Job:
        return jobs.Job(org, uuid4(), pg_shared.KIND, ns, {}, 1, 1, WHEN, 0.0)

    monkeypatch.setattr(pg_shared, "enqueue_repair", late)
    with pytest.raises(pg_lease.PublicationPending):
        await shared_repo.repair_shared_embeddings([_vector()], ch=None)  # type: ignore[arg-type]
    assert "insert" not in repair["log"]


async def test_a_repair_whose_job_is_not_completed_keeps_the_vector_it_sent(
    repair: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The vector landed: the job, which carries no row, is left to its lease's end."""

    async def down(_job: Any) -> None:
        raise ConnectionError("Postgres is down")

    monkeypatch.setattr(jobs, "complete", down)
    row = _vector()
    assert await shared_repo.repair_shared_embeddings([row], ch=None) == [row]  # type: ignore[arg-type]
    assert repair["log"] == ["BEGIN", "head", "job", "COMMIT", "insert"]
