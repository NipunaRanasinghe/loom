"""Under the Postgres authority the apply of a shipped index writes through a code store
whose every ClickHouse insert and statement is sent under the run's lease, renewed for
it (`pg_paths_jobs._index_store`), while its reads take no lease; and the job's store
answers the apply's batch reads from the job (server/code/store/index/pg_paths_jobs.py)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server.code.store.index import pg_paths_jobs

ORG, NS = "acme", "code-x"


class _Client:
    """Records each call and whether it ran inside the lease."""

    def __init__(self) -> None:
        self.inside = False
        self.calls: list[tuple[str, bool]] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
        self.calls.append((f"insert {table}", self.inside))

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.calls.append(("execute", self.inside))

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
        self.calls.append(("query_one", self.inside))
        return {"v": 1} if "max(version)" in sql else None


def test_every_write_goes_under_the_lease_and_no_read_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = _Client()
    leases = 0

    @contextlib.asynccontextmanager
    async def leased() -> AsyncIterator[None]:
        nonlocal leases
        leases += 1
        client.inside = True
        try:
            yield
        finally:
            client.inside = False

    monkeypatch.setattr(pg_paths_jobs, "get_client", lambda: client)
    store = pg_paths_jobs._index_store(leased)

    async def run() -> None:
        await store.set_state(ORG, NS, "git_head", "c" * 40)
        await store.insert_rows("code_index_state_extra", [{"org": ORG}])
        await store._ch.execute("SELECT 1")
        assert await store.get_state(ORG, NS, "git_head") == ""

    asyncio.run(run())
    assert client.calls == [
        ("query_one", False),  # the state row's version
        ("insert loom.code_index_state", True),
        ("insert loom.code_index_state_extra", True),
        ("execute", True),
        ("query_one", False),
    ]
    assert leases == 3  # a lease of its own for each write


def test_the_job_store_reads_no_other_namespaces_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import jobs

    batch_id = "00000000-0000-0000-0000-000000000001"
    job = jobs.Job(
        org=ORG,
        id=pg_paths_jobs._id(batch_id, NS),
        kind="code_paths",
        namespace=NS,
        payload={"batch_id": batch_id},
        attempts=1,
        token=1,
        deadline=0.0,
    )
    monkeypatch.setattr(pg_paths_jobs, "get_client", _Client)
    store = pg_paths_jobs.JobBatches(jobs.Held(job), 60)
    with pytest.raises(ValueError):
        asyncio.run(store.pending_paths_batches(ORG, "code-y"))
