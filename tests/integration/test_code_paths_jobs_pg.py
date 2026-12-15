"""Shipped indexes kept as Postgres jobs, on a database of the test's own (LOOM_PG_DSN),
with the ClickHouse side in memory (tests/unit/code_paths_kit.py): a `code.paths_ingest`
batch is a `code_paths` job started under the namespace's advisory lock, its header
written once beside it, each part recorded under the job's upload lease with no lease
store; the apply claims the namespace's oldest due job, writes each round under its
renewed lease, saves its cursor in the job, hands the job back at the budget or at a
wait, and fails it when overtaken or lost three times; the status, the retention sweep,
the org deletion, the bucket placement, sized for a shipment's last part, beside a
`code_scip` job of the same batch id, and an erasure's fence
(server/code/store/index/pg_paths_jobs.py, server/code/app/paths_ingest.py,
server/code/workers/paths_apply.py)."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.api.models_ingest import CodeScipIngestInput
from server.code.api.models_paths import CodePathsIngestInput, CodePathsStatusInput
from server.code.app import ingest as scip_ingest
from server.code.app import paths_ingest
from server.code.app.index import erasing
from server.code.app.index import paths_apply as apply
from server.code.domain.index import path_snapshot as fmt
from server.code.domain.index import paths_jobs, repos, scip_jobs
from server.code.store.index import pg_paths_jobs, pg_scip_jobs
from server.code.workers import paths_apply as worker
from server.core import instances, jobs, object_store, org_registry, pg, rmt_carry
from server.core.errors import ErasureRunningError, NotFoundError, ValidationError
from server.erasure.store import org_scope
from server.llm import customer
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.unit import code_paths_kit as kit
from tests.unit.claims_fake import FakeLockTable
from tests.unit.test_document_object_store import FakeS3

pytestmark = pytest.mark.asyncio

ORG, NS, MODEL = kit.ORG, kit.NS, kit.MODEL
A, B = "a" * 40, "b" * 40
KIND = paths_jobs.KIND
PAYLOAD_KEYS = {
    "batch_id",
    "commit_sha",
    "base_sha",
    "complete",
    "total_parts",
    "parts_in",
    "received",
    "paths_applied",
    "handed_back",
}


class _Embedder:
    model_name = MODEL

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return [[float(len(t)), 0.5] for t in texts]


class _Clock:
    """`time` for the worker and the apply: `monotonic` reads 0 for `checks` reads and is
    past every budget after."""

    def __init__(self) -> None:
        self.left = float("inf")

    def monotonic(self) -> float:
        self.left -= 1
        return 0.0 if self.left >= 0 else 1e12

    def time(self) -> float:
        return time.time()

    def allow(self, checks: float) -> None:
        self.left = checks


class _Leased:
    """The in-memory index as a job's apply writes it: each write sent under the lease
    the run renewed for it, whose end is recorded."""

    def __init__(
        self, env: SimpleNamespace, leased: Callable[[], AbstractAsyncContextManager[None]]
    ) -> None:
        self._env, self._leased = env, leased

    def __getattr__(self, name: str) -> Any:
        return getattr(self._env.store, name)

    async def _write(self, name: str, *args: Any, **kwargs: Any) -> Any:
        async with self._leased():
            self._env.lease_ends.append(rmt_carry.lease_writes_end())
            return await getattr(self._env.store, name)(*args, **kwargs)

    async def insert_rows(self, *args: Any, **kwargs: Any) -> None:
        await self._write("insert_rows", *args, **kwargs)

    async def set_state(self, *args: Any, **kwargs: Any) -> None:
        await self._write("set_state", *args, **kwargs)

    async def refresh_table_counts(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write("refresh_table_counts", *args, **kwargs)

    async def refresh_coverage(self, *args: Any, **kwargs: Any) -> Any:
        return await self._write("refresh_coverage", *args, **kwargs)


@pytest.fixture
async def env(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[SimpleNamespace]:
    """acme/code-x, an entry another instance indexes, under the Postgres authority: no
    namespace is being erased unless `erased` names it (`erased_since` only for a read
    since a second), no org is switched off, every replica knows a shipped index, and
    the lease store records every statement sent to it."""
    entries = [{"org": ORG, "namespace": NS, "repo": "acme/x", "indexer": "external"}]
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps(entries),
        "code_repo": "",
        "code_paths_apply_enabled": True,
        "storage_authority": "postgres",
    }.items():
        monkeypatch.setattr(settings, name, value)
    env = SimpleNamespace(
        store=kit.MemoryStore(),
        erased=set(),
        erased_since=set(),
        switched_off=set(),
        fleet=[paths_ingest.PATHS_MIGRATION],
        locks=FakeLockTable(),
        lease_ends=[],
        part_writes=0,
        hold=None,
        held=asyncio.Event(),
        clock=_Clock(),
    )

    async def read_live(ch: Any, **kw: Any) -> list[dict[str, Any]]:
        return [{"schema_version": v} for v in env.fleet]

    async def reached(org: str, ns: str, since: int | None = None) -> bool:
        return (org, ns) in env.erased or (since is not None and (org, ns) in env.erased_since)

    async def switched_off(org: str) -> bool:
        return org in env.switched_off

    async def nothing(*args: Any, **kw: Any) -> None:
        return None

    insert_part = env.store.insert_paths_part

    async def insert_paths_part(*args: Any) -> None:
        env.part_writes += 1
        if env.hold is not None:
            env.held.set()
            await env.hold.wait()
        await insert_part(*args)

    env.store.insert_paths_part = insert_paths_part
    monkeypatch.setattr(instances, "read_live", read_live)
    monkeypatch.setattr(paths_ingest, "get_client", lambda: object())
    monkeypatch.setattr("server.core.ch.get_client", lambda: env.locks)
    monkeypatch.setattr(erasing, "_reached", reached)
    monkeypatch.setattr(customer, "switched_off", switched_off)
    monkeypatch.setattr(worker, "ensure_registered", nothing)
    monkeypatch.setattr("server.code.app.index.repo_registry.refresh_db_repos", nothing)
    monkeypatch.setattr("server.embedding.embedder.get_embedder", lambda: _Embedder())
    monkeypatch.setattr(apply, "bootstrap_embedder", lambda: None)
    monkeypatch.setattr(paths_ingest, "CodeRepo", lambda: env.store)
    monkeypatch.setattr(worker, "CodeRepo", lambda: env.store)
    monkeypatch.setattr(pg_paths_jobs, "_index_store", lambda leased: _Leased(env, leased))
    monkeypatch.setattr(worker, "_served", worker._Served())
    monkeypatch.setattr(worker, "time", env.clock)
    monkeypatch.setattr(apply, "time", env.clock)

    async def work_refused() -> list[str]:
        return []

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        try:
            yield env
        finally:
            await pg.close_pool()


def _id(n: int) -> str:
    return str(uuid.UUID(int=n))


def _job_id(batch: str, kind: str = KIND) -> uuid.UUID:
    return scip_jobs.job_id(kind, batch, NS)


def _prefix(parts_at: str) -> str:
    """The object key prefix of a job's recorded bucket location."""
    return object_store.Location.parse(parts_at).key


def _cfg() -> Any:
    cfg = repos.repo_for_namespace(ORG, NS)
    assert cfg is not None
    return cfg


def _records(n: int, commit: str = kit.COMMIT) -> list[fmt.PathSnapshot]:
    return [
        kit.snapshot(f"src/f{i}.py", (f"f{i}", f"def f{i}():\n    return {i}\n"), commit=commit)
        for i in range(n)
    ]


def _shipment(records: list[fmt.PathSnapshot], **overrides: Any) -> tuple[Any, list[str]]:
    return kit.parts(records, cfg=_cfg(), **overrides)


async def _upload(batch: str, seq: int, head: Any, payloads: list[str], **kw: Any) -> Any:
    args = {
        "org": ORG,
        "namespace": NS,
        "batch_id": batch,
        "seq": seq,
        "payload": payloads[seq],
        "header": head if seq == 0 else None,
        **kw,
    }
    return await paths_ingest.handle_code_paths_ingest(CodePathsIngestInput(**args))


async def _ship(batch: str, records: list[fmt.PathSnapshot], **overrides: Any) -> Any:
    """Upload every part of a shipment of `records`; its header."""
    head, payloads = _shipment(records, **overrides)
    for seq in range(len(payloads)):
        await _upload(batch, seq, head, payloads)
    return head


async def _job(batch: str, kind: str = KIND) -> Any:
    return await pg.fetchrow(
        "SELECT *, lease_until::text AS due FROM loom.jobs WHERE org = $1 AND id = $2",
        ORG,
        _job_id(batch, kind),
    )


async def _status(batch: str) -> Any:
    return await paths_ingest.handle_code_paths_status(
        CodePathsStatusInput(org=ORG, namespace=NS, batch_id=batch)
    )


async def _pass(env: SimpleNamespace, checks: float = float("inf")) -> Any:
    env.clock.allow(checks)
    result = worker.CodePathsApplyResult()
    await worker._run(result)
    return result


async def _due_now(*batches: str) -> None:
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() WHERE id = ANY($1)",
        [_job_id(b) for b in batches],
    )


async def test_part_0_starts_a_job_with_its_header_once_and_the_last_part_makes_it_due(
    env: SimpleNamespace,
) -> None:
    batch = _id(1)
    head, payloads = _shipment(_records(30), part_chars=256)
    assert len(payloads) >= 3
    out = await _upload(batch, 0, head, payloads)
    assert (out.parts_received, out.total_parts, out.complete) == (1, len(payloads), False)
    job = await _job(batch)
    assert (job["kind"], job["state"], job["due"]) == (KIND, "ready", "infinity")
    assert job["serial_key"] == job["fair_key"] == job["namespace"] == NS
    assert set(job["payload"]) == PAYLOAD_KEYS  # no cursor, no header, no hashes
    assert job["payload"]["parts_in"] == "clickhouse"
    headers = await pg.fetch("SELECT header FROM loom.job_headers WHERE org = $1", ORG)
    assert [r["header"] for r in headers] == [head.canonical()]
    status = await _status(batch)
    assert (status.status, status.parts_received, status.paths) == ("pending", 1, 30)
    assert status.missing_parts == list(range(1, len(payloads)))
    for seq in range(1, len(payloads)):
        out = await _upload(batch, seq, head, payloads)
        job = await _job(batch)
        assert set(job["payload"]) == PAYLOAD_KEYS
    assert out.complete and out.parts_received == len(payloads)
    assert job["lease_until"] == job["created_at"]  # due at its creation
    hashes = await pg.fetchval(
        "SELECT count(*) FROM loom.job_part_hashes WHERE job_id = $1", _job_id(batch)
    )
    assert hashes == len(payloads) and env.part_writes == len(payloads)
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 1
    assert (await _status(batch)).missing_parts == []
    assert env.locks.statements == []  # no start lease, no part lease


async def test_a_part_again_is_kept_as_recorded_and_other_content_is_refused(
    env: SimpleNamespace,
) -> None:
    batch = _id(2)
    head, payloads = _shipment(_records(30), part_chars=256)
    await _upload(batch, 0, head, payloads)
    await _upload(batch, 1, head, payloads)
    writes = env.part_writes
    again = await _upload(batch, 1, head, payloads)
    assert again.parts_received == 2 and env.part_writes == writes  # nothing written
    with pytest.raises(ValidationError) as other:
        await _upload(batch, 1, head, payloads, payload=payloads[2])
    assert other.value.to_detail()["code"] == "BATCH_CONFLICT"
    other_head = kit.header(_cfg(), total_parts=len(payloads), paths=29)
    with pytest.raises(ValidationError) as restarted:
        await _upload(batch, 0, other_head, payloads)
    assert restarted.value.to_detail()["code"] == "BATCH_CONFLICT"
    with pytest.raises(ValidationError) as early:
        await _upload(_id(3), 1, head, payloads)
    assert early.value.to_detail()["code"] == "BATCH_NOT_STARTED"
    assert await _job(_id(3)) is None
    assert env.part_writes == writes and env.locks.statements == []


async def test_starts_are_ordered_by_creation_under_the_advisory_lock(
    env: SimpleNamespace,
) -> None:
    batches = [_id(n) for n in range(10, 18)]
    head, payloads = _shipment(_records(2))
    await asyncio.gather(*(_upload(b, 0, head, payloads) for b in batches))
    made = [(await _job(b))["created_at"] for b in batches]
    assert len(set(made)) == len(batches)


async def test_a_part_after_the_take_or_past_the_window_is_refused(env: SimpleNamespace) -> None:
    taken, old = _id(4), _id(5)
    head, payloads = _shipment(_records(30), part_chars=256)
    for batch in (taken, old):
        await _upload(batch, 0, head, payloads)
    await pg.execute(
        'UPDATE loom.jobs SET payload = payload || \'{"cursor": "0:0"}\' WHERE id = $1',
        _job_id(taken),
    )
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '7 days' WHERE id = $1", _job_id(old)
    )
    for batch, said in ((taken, "is being applied"), (old, "more than 6 days ago")):
        with pytest.raises(ValidationError) as refused:
            await _upload(batch, 1, head, payloads)
        assert refused.value.to_detail()["code"] == "BATCH_CONFLICT"
        assert said in refused.value.message
    assert env.part_writes == 2  # the part 0s


async def test_an_upload_refused_by_the_recheck_leaves_no_job_it_created(
    env: SimpleNamespace,
) -> None:
    batch = _id(6)
    head, payloads = _shipment(_records(2))
    env.erased_since.add((ORG, NS))  # an erasure that finished since the upload began
    with pytest.raises(ErasureRunningError):
        await _upload(batch, 0, head, payloads)
    assert await _job(batch) is None and env.part_writes == 0
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 0


async def test_an_erasure_waits_out_a_part_in_flight(env: SimpleNamespace) -> None:
    batch = _id(7)
    head, payloads = _shipment(_records(2))
    env.hold = asyncio.Event()
    upload = asyncio.create_task(_upload(batch, 0, head, payloads))
    await asyncio.wait_for(env.held.wait(), 10)
    async with pg.transaction() as conn:
        fenced = await jobs.fence_namespaces(conn, ORG, [NS])
    assert fenced.dropped == [_job_id(batch)]
    assert fenced.leases and min(fenced.leases) > 50  # the upload lease, which it waits out
    env.hold.set()
    with pytest.raises(NotFoundError):  # the job is cancelled: the part is not recorded
        await upload
    assert env.store.parts[(ORG, NS, batch)]  # landed within the lease the fence waits


async def test_a_code_scip_and_a_code_paths_batch_of_one_id_are_two_jobs(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = _id(8)

    class _ScipParts:
        async def insert_scip_part(self, *args: Any) -> None:
            return None

    monkeypatch.setattr(scip_ingest, "CodeRepo", lambda: _ScipParts())
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    await _ship(batch, _records(2))
    kinds = await pg.fetch("SELECT id, kind FROM loom.jobs ORDER BY kind")
    assert [(r["id"], r["kind"]) for r in kinds] == [
        (_job_id(batch, KIND), "code_paths"),
        (_job_id(batch, "code_scip"), "code_scip"),
    ]
    assert (await _status(batch)).total_parts == 1


async def test_the_apply_takes_the_job_writes_under_its_lease_and_completes_it(
    env: SimpleNamespace,
) -> None:
    batch = _id(9)
    await _ship(batch, _records(3))
    result = await _pass(env)
    assert (result.batches_applied, result.batches_failed, result.paths) == (1, 0, 3)
    job = await _job(batch)
    assert job["state"] == "done" and job["payload"]["cursor"]
    assert job["payload"]["paths_applied"] == 3 and set(job["payload"]) == PAYLOAD_KEYS | {"cursor"}
    assert env.lease_ends and all(end is not None for end in env.lease_ends)
    assert len(env.store.live("code_files", ORG, NS)) == 3
    assert env.store.state_of(ORG, NS)["git_head"][0] == kit.COMMIT
    status = await _status(batch)
    assert (status.status, status.paths_applied) == ("applied", 3) and status.applied_at
    assert env.locks.statements == []  # no apply lease


async def test_one_apply_per_namespace_and_the_oldest_due_first(env: SimpleNamespace) -> None:
    first, second = _id(20), _id(21)
    await _ship(first, _records(1))
    await _ship(second, _records(2))
    _, taken = await jobs.claim(KIND, limit=2, lease_s=60)
    assert [j.id for j in taken] == [_job_id(first)]
    assert (await jobs.claim(KIND, limit=2, lease_s=60))[1] == []


async def test_a_first_index_cut_into_passes_completes_and_a_hand_back_is_not_counted(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_ingest_round_files", 1)
    batch = _id(22)
    await _ship(batch, _records(5))
    passes = 0
    while (job := await _job(batch))["state"] != "done":
        passes += 1
        assert passes <= 6
        # the start of the pass, its first claim and one round; once every record is
        # applied, a whole budget for the list of live paths and the entry's state
        checks = 3 if job["payload"]["paths_applied"] < 5 else float("inf")
        result = await _pass(env, checks=checks)
        job = await _job(batch)
        assert job["attempts"] - job["payload"]["handed_back"] <= 1
        if job["state"] == "ready":
            assert result.partial and job["payload"]["cursor"]
            assert job["lease_until"] <= await pg.fetchval("SELECT now()")  # due at once
    assert passes == 6
    assert len(env.store.live("code_files", ORG, NS)) == 5


@pytest.mark.parametrize("wait", ["erased", "switched_off", "fleet", "refused"])
async def test_a_run_that_waits_hands_the_job_back_for_a_pass_interval(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, wait: str
) -> None:
    batch = _id(23)
    await _ship(batch, _records(2))
    if wait == "erased":
        env.erased.add((ORG, NS))
    elif wait == "switched_off":
        env.switched_off.add(ORG)
    elif wait == "fleet":
        env.fleet[:] = [paths_ingest.PATHS_MIGRATION - 1]
    else:
        monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: False)
    result = await _pass(env)
    assert result.batches_applied == result.batches_failed == 0
    job = await _job(batch)
    assert (job["state"], job["payload"]["handed_back"], job["attempts"]) == ("ready", 1, 1)
    assert "cursor" not in job["payload"] and job["last_error"]
    left = await pg.fetchval("SELECT extract(epoch FROM $1 - now())", job["lease_until"])
    assert 50 < left <= 60
    assert env.store.inserts == []


async def test_a_job_whose_runs_stopped_three_times_is_failed(env: SimpleNamespace) -> None:
    batch = _id(24)
    await _ship(batch, _records(2))
    await pg.execute("UPDATE loom.jobs SET attempts = 3 WHERE id = $1", _job_id(batch))
    result = await _pass(env)
    assert result.batches_failed == 1
    status = await _status(batch)
    assert status.status == "failed"
    assert status.error == f"VALIDATION_FAILED: {worker._STOPPED}"


@pytest.mark.parametrize("call", ["renew", "save"])
async def test_a_run_postgres_does_not_answer_hands_the_job_back(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    # A failover or a busy pool during a renewal before a write, or a round's save, is not
    # the batch's fault: the job is handed back at its cursor, and applies on its next run.
    batch = _id(45)
    await _ship(batch, _records(2))
    real = getattr(jobs, call)
    failed: list[str] = []

    async def once_unanswered(*args: Any, **kwargs: Any) -> Any:
        if not failed:
            failed.append(call)
            raise pg.PostgresUnavailableError("probe: failover")
        return await real(*args, **kwargs)

    monkeypatch.setattr(jobs, call, once_unanswered)
    result = await _pass(env)
    assert failed == [call] and result.batches_failed == 0
    job = await _job(batch)
    assert (job["state"], job["payload"]["handed_back"]) == ("ready", 1)
    assert (await _status(batch)).status == "pending"
    await _due_now(batch)
    assert (await _pass(env)).batches_applied == 1


@pytest.mark.parametrize("case", ["unowned", "overtaken", "stopped"])
async def test_an_org_suspended_after_the_claim_has_its_job_handed_back_not_failed(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    batch, later = _id(46), _id(47)
    if case == "overtaken":
        head, payloads = _shipment(_records(30), part_chars=256)
        await _upload(batch, 0, head, payloads)  # a part short
        await _ship(later, _records(2))
        assert (await _pass(env)).batches_applied == 1
        for seq in range(1, len(payloads)):
            await _upload(batch, seq, head, payloads)
    else:
        await _ship(batch, _records(2))
    if case == "unowned":  # the entry is indexed here now
        local = [{"org": ORG, "namespace": NS, "repo": "acme/x"}]
        monkeypatch.setattr(settings, "code_repos_json", json.dumps(local))
    if case == "stopped":
        await pg.execute("UPDATE loom.jobs SET attempts = 3 WHERE id = $1", _job_id(batch))
    # the org takes work when the run starts (not at all for "stopped") and is suspended
    # once the run has read what it would fail the job for
    asked: list[bool] = []

    def takes_work(org: str, refused: Any) -> bool:
        asked.append(len(asked) < (0 if case == "stopped" else 1))
        return asked[-1]

    monkeypatch.setattr(org_registry, "takes_work", takes_work)
    result = await _pass(env)
    expected = [False] if case == "stopped" else [True, False]
    assert result.batches_failed == 0 and asked[: len(expected)] == expected
    job = await _job(batch)
    assert job["state"] == "ready" and job["last_error"] == worker._NO_WORK
    assert (await _status(batch)).status == "pending"


async def test_an_overtaken_batch_is_failed(env: SimpleNamespace) -> None:
    older, younger = _id(25), _id(26)
    head, payloads = _shipment(_records(30), part_chars=256)
    await _upload(older, 0, head, payloads)  # a part short
    await _ship(younger, _records(2))
    assert (await _pass(env)).batches_applied == 1
    for seq in range(1, len(payloads)):
        await _upload(older, seq, head, payloads)
    result = await _pass(env)
    assert result.batches_failed == 1
    status = await _status(older)
    assert (status.status, status.error) == ("failed", worker._OVERTAKEN)


async def test_a_delta_off_its_base_waits_while_an_older_batch_is_ready(
    env: SimpleNamespace,
) -> None:
    snapshot, delta = _id(27), _id(28)
    await _ship(snapshot, _records(1, commit=A), commit_sha=A)
    await _ship(delta, _records(1, commit=B), commit_sha=B, base_sha=A)
    # the snapshot was handed back with a wait: ready, due in half a minute
    await pg.execute(
        "UPDATE loom.jobs SET lease_until = now() + interval '30 seconds' WHERE id = $1",
        _job_id(snapshot),
    )
    result = await _pass(env)
    assert result.batches_applied == result.batches_failed == 0
    waiting, ready = await _job(delta), await _job(snapshot)
    assert waiting["state"] == "ready" and waiting["payload"]["handed_back"] == 1
    assert "cursor" not in waiting["payload"]  # refused before the take
    assert abs((waiting["lease_until"] - ready["lease_until"]).total_seconds()) < 2
    await _due_now(snapshot, delta)
    result = await _pass(env)
    assert result.batches_applied == 2
    assert env.store.state_of(ORG, NS)["git_head"][0] == B


async def test_the_cursor_is_saved_under_the_token(env: SimpleNamespace) -> None:
    batch = _id(29)
    await _ship(batch, _records(2))
    (job,) = (await jobs.claim(KIND, limit=1, lease_s=60))[1]
    store = pg_paths_jobs.JobBatches(jobs.Held(job), 60)
    row = await store.batch()
    assert row["cursor"] == "" and row["header"] and row["created_at"]
    await store.write_paths_batch(row, cursor=apply._START)
    assert (await _job(batch))["payload"]["cursor"] == apply._START
    await pg.execute("UPDATE loom.jobs SET token = token + 1 WHERE id = $1", job.id)
    with pytest.raises(jobs.JobLost):
        await store.write_paths_batch(row, cursor="1:0", paths_applied=1)
    assert (await _job(batch))["payload"]["cursor"] == apply._START


async def test_an_erasure_fences_a_running_apply(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_ingest_round_files", 1)
    batch = _id(30)
    await _ship(batch, _records(3))
    one_round = apply._apply_round
    leases: list[float] = []

    async def fenced_after(run: Any, records: Any) -> None:
        await one_round(run, records)
        async with pg.transaction() as conn:
            leases.extend((await jobs.fence_namespaces(conn, ORG, [NS])).leases)

    monkeypatch.setattr(apply, "_apply_round", fenced_after)
    result = await _pass(env)
    assert result.batches_applied == result.batches_failed == 0
    assert leases and min(leases) > 100  # the run's lease, which the erasure waits out
    assert (await _job(batch))["state"] == "cancelled"
    assert len(env.store.live("code_files", ORG, NS)) == 1  # no write after the fence


async def test_the_retention_sweep_counts_a_jobs_header_and_hash_rows(
    env: SimpleNamespace,
) -> None:
    small, large, young = _id(31), _id(32), _id(33)
    for batch in (small, large, young):
        await _ship(batch, _records(1))
    big = _job_id(large)
    await pg.execute(
        "INSERT INTO loom.job_part_hashes (org, job_id, seq, payload_hash, bytes) "
        "SELECT $1, $2, s, 'h', 1 FROM generate_series(1, 16383) AS s",
        ORG,
        big,
    )
    await pg.execute(
        "UPDATE loom.jobs SET payload = jsonb_set(payload, '{received}', '16384') WHERE id = $1",
        big,
    )
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = ANY($1)",
        [_job_id(small), big],
    )
    await pg.execute(  # the large one first
        "UPDATE loom.jobs SET created_at = created_at - interval '1 minute' WHERE id = $1", big
    )
    # The large job's rows reach the bound: the statement takes no more, and its count, the
    # job, its header row and its 16,384 hash rows, says the sweep is not caught up.
    n, last = await pg_paths_jobs.sweep(500, None)
    assert n == 16386 and await _job(large) is None and await _job(small) is not None
    assert (
        await pg.fetchval("SELECT count(*) FROM loom.job_part_hashes WHERE job_id = $1", big) == 0
    )
    n, last = await pg_paths_jobs.sweep(500, last)
    assert n == 3 and await _job(small) is None  # the job, its header row and one hash row
    assert await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 1  # the young one's
    assert await _job(young) is not None


async def test_an_orgs_deletion_deletes_header_rows_in_batches_before_its_jobs(
    env: SimpleNamespace,
) -> None:
    for n in range(40, 45):
        await _ship(_id(n), _records(1))
    order = [b.table for b in org_scope.PG_ORG_BATCHES]
    assert order.index("loom.job_headers") < order.index("loom.jobs")
    assert order.index("loom.job_part_hashes") < order.index("loom.jobs")
    (headers,) = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.job_headers"]
    rounds, after = 0, None
    while True:
        async with pg.transaction() as conn:
            _, _, after = await org_scope.delete_pg_batch(conn, ORG, headers, after, 2)
        if after is None:
            break
        rounds += 1
    assert rounds == 3 and await pg.fetchval("SELECT count(*) FROM loom.job_headers") == 0
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs") == 5


async def test_in_the_bucket_each_kind_keeps_its_own_prefix_through_the_others_retention(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    bucket = FakeS3()
    monkeypatch.setattr(object_store, "_client", lambda: bucket)
    monkeypatch.setattr(settings, "document_s3_bucket", "parts")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    monkeypatch.setattr(scip_ingest, "CodeRepo", lambda: object())
    batch = _id(50)
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    await _ship(batch, _records(2))
    assert env.part_writes == 0  # in the bucket, not ClickHouse
    scip_prefix = _prefix((await _job(batch, "code_scip"))["payload"]["parts_at"])
    paths_prefix = _prefix((await _job(batch))["payload"]["parts_at"])
    assert scip_prefix != paths_prefix
    keys = list(bucket.keys())
    assert sum(k.startswith(scip_prefix) for k in keys) == 1
    assert sum(k.startswith(paths_prefix) for k in keys) == 1
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour' WHERE id = $1",
        _job_id(batch, "code_scip"),
    )
    assert (await pg_scip_jobs.sweep(500, None))[0] == 2  # the job and its one hash row
    keys = list(bucket.keys())
    assert not any(k.startswith(scip_prefix) for k in keys)
    assert sum(k.startswith(paths_prefix) for k in keys) == 1
    assert (await _pass(env)).batches_applied == 1  # read from its objects
    assert len(env.store.live("code_files", ORG, NS)) == 2


async def test_a_bucket_placement_is_sized_for_a_shipments_last_possible_part(
    env: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shipment may have more parts than a compiler-tier upload, so a prefix whose keys
    fit the compiler tier's bound can still be refused for a shipment, before its job."""
    monkeypatch.setattr(object_store, "_client", lambda: FakeS3())
    monkeypatch.setattr(settings, "document_s3_bucket", "parts")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    monkeypatch.setattr(scip_ingest, "CodeRepo", lambda: object())
    # pad the prefix so the compiler tier's last part has a key of exactly 1024 bytes
    base = len(object_store.new_scip_placement(ORG, NS, 0).key)
    room = 1024 - 32 - base - len(f"{settings.code_scip_max_parts - 1}-")
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals" + "x" * room)
    batch = _id(60)
    await scip_ingest.handle_code_scip_ingest(
        CodeScipIngestInput(
            org=ORG, namespace=NS, batch_id=batch, seq=0, total_parts=1, commit_sha=A, payload="{}"
        )
    )
    assert await _job(batch, "code_scip") is not None
    with pytest.raises(ValidationError, match="too long"):
        await _ship(batch, _records(1))
    assert await _job(batch) is None
