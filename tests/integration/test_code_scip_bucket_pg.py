"""Compiler-tier uploads whose parts are kept in the document bucket, under the Postgres
authority with `document_object_store=s3`, on a database of the test's own (LOOM_PG_DSN),
an in-memory bucket (FakeS3 of tests/unit/test_document_object_store.py) and the
ClickHouse side in memory: each part an object of the prefix its job recorded, named by
its put, the put sent too late or landing past its bound, the apply's reads, the
retention sweep, the namespace erasure with its census, a job placed under former
settings, and the org deletion (server/code/store/index/scip_objects.py,
server/core/object_store.py)."""

from __future__ import annotations

import asyncio
import contextlib
import threading
import uuid
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest

from server.code.domain.index.scip_jobs import KIND, job_id
from server.code.store.index import pg_scip_jobs
from server.core import object_store, pg
from server.core.errors import OverloadedError, ValidationError
from server.erasure.app import saga_steps
from server.erasure.store import census, org_scope, steps_held, steps_pg
from server.settings import settings
from tests.integration.test_code_scip_jobs_pg import (  # noqa: F401 — the `ch` fixture
    DELTA,
    NS,
    ORG,
    _apply_pass,
    _batch,
    _carry,
    _ClickHouse,
    _hashes,
    _job,
    _parts,
    _sha,
    _status,
    _upload,
    ch,
)
from tests.unit.test_document_object_store import FakeS3

pytestmark = pytest.mark.asyncio

BUCKET = "parts"
ROOT = "loom/originals-scip/"


class _Bucket(FakeS3):
    """The bucket, whose puts a test can hold on the bucket thread."""

    def __init__(self, clickhouse: _ClickHouse) -> None:
        super().__init__()
        self.ch = clickhouse
        self.hold: threading.Event | None = None
        self.arrived = threading.Event()
        self.puts: list[str] = []

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ChecksumSHA256: str) -> dict:
        self.puts.append(Key)
        if self.hold is not None:
            self.arrived.set()
            self.hold.wait(timeout=30)
        return super().put_object(Bucket=Bucket, Key=Key, Body=Body, ChecksumSHA256=ChecksumSHA256)

    def parts(self, prefix: str = ROOT) -> list[str]:
        return [k for k in self.keys() if k.startswith(prefix)]


@pytest.fixture
def bucket(ch: _ClickHouse, monkeypatch: pytest.MonkeyPatch) -> _Bucket:  # noqa: F811
    """The bucket, with the Postgres database and the ClickHouse side of `ch`, where no
    namespace is under a legal hold."""

    async def no_holds(*_a: Any, **_k: Any) -> list[str]:
        return []

    fake = _Bucket(ch)
    monkeypatch.setattr(object_store, "_client", lambda: fake)
    monkeypatch.setattr(steps_held, "held_namespaces", no_holds)
    monkeypatch.setattr(settings, "document_s3_bucket", BUCKET)
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    monkeypatch.setattr(settings, "document_object_store", "s3")
    return fake


async def _prefix(batch: str, ns: str = NS) -> str:
    """The bucket prefix the batch's job recorded when it was created."""
    job = await _job(batch, ns)
    return object_store.Location.parse(job["payload"]["parts_at"]).key


async def _puts(batch: str, ns: str = NS) -> dict[int, UUID | None]:
    rows = await pg.fetch(
        "SELECT seq, put_id FROM loom.job_part_hashes WHERE org = $1 AND job_id = $2",
        ORG,
        job_id(KIND, batch, ns),
    )
    return {r["seq"]: r["put_id"] for r in rows}


def _short_lease(monkeypatch: pytest.MonkeyPatch, bound_s: float) -> None:
    """An upload lease ending a second after the job takes the part, and an insert bound
    of `bound_s` after it."""
    monkeypatch.setattr(settings, "pg_lease_margin_seconds", 0.0)
    monkeypatch.setattr(pg_scip_jobs, "UPLOAD_LEASE_S", 1.0)
    monkeypatch.setattr(pg, "insert_bound_s", lambda: bound_s)


async def _held_upload(bucket: _Bucket, batch: str, payload: str) -> asyncio.Task[Any]:
    """An upload of seq 0 whose put waits on the bucket thread until `bucket.hold` is set."""
    bucket.hold, bucket.arrived = threading.Event(), threading.Event()
    upload = asyncio.create_task(_upload(batch, 0, total=2, payload=payload))
    assert await asyncio.to_thread(bucket.arrived.wait, 10)
    return upload


async def _until(check: Any) -> None:
    """Wait for a shielded put's own delete, which runs after its caller has gone."""
    for _ in range(100):
        if check():
            return
        await asyncio.sleep(0.05)
    raise AssertionError("not reached")


async def test_a_part_is_an_object_of_its_jobs_prefix_and_the_apply_reads_it(
    bucket: _Bucket,
) -> None:
    batch = _batch()
    await _upload(batch, 0)
    job = await _job(batch)
    assert job["payload"]["parts_in"] == "bucket"
    assert job["payload"]["parts_at"].startswith(f"s3://{BUCKET}/{ROOT}{ORG}/{NS}/")
    puts = await _puts(batch)
    assert bucket.parts() == [f"{await _prefix(batch)}0-{puts[0].hex}"]
    assert bucket.ch.parts == [] and bucket.ch.sent_by == []  # no code_scip_parts row
    assert (await _hashes(batch))[0] == (_sha(_parts(2)[0]), len(_parts(2)[0]))

    done = await _upload(batch, 1)
    assert (done.parts_received, done.complete) == (2, True)
    assert (await _apply_pass()).batches_applied == 1
    assert bucket.ch.reads == 0 and bucket.ch.decoded_in == [True]  # read from the bucket
    assert (await _status(batch)).status == "applied"


async def test_a_put_the_lease_no_longer_covers_is_not_sent(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_scip_jobs, "UPLOAD_LEASE_S", 0.0)
    with pytest.raises(OverloadedError):
        await _upload(_batch(), 0)
    assert bucket.puts == []


async def test_a_put_whose_slot_comes_after_the_lease_is_not_sent(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The lease holds when the upload asks for a transfer slot; a slot that frees only
    after the lease ended sends nothing, and the upload answers 503."""
    _short_lease(monkeypatch, bound_s=30.0)
    monkeypatch.setattr(settings, "ch_pool_wait_ms", 10_000)
    asked = asyncio.Event()
    transfer = object_store.transfer

    @contextlib.asynccontextmanager
    async def asking() -> Any:
        asked.set()
        async with transfer() as lease:
            yield lease

    monkeypatch.setattr(object_store, "transfer", asking)
    slots = object_store.loop_semaphore(object_store._TRANSFERS, object_store._TRANSFER_SLOTS)
    for _ in range(object_store._TRANSFER_SLOTS):
        await slots.acquire()
    upload = asyncio.create_task(_upload(_batch(), 0))
    await asyncio.wait_for(asked.wait(), 10)
    await asyncio.sleep(1.2)  # past the 1 s lease, the upload still waiting for a slot
    for _ in range(object_store._TRANSFER_SLOTS):
        slots.release()
    with pytest.raises(OverloadedError, match="not stored within its upload lease"):
        await upload
    assert bucket.puts == []


async def test_names_too_long_for_a_parts_key_are_refused_before_the_job_exists(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "document_s3_prefix", "p" * 1000)
    batch = _batch()
    with pytest.raises(ValidationError, match="too long for an object key"):
        await _upload(batch, 0)
    assert await _job(batch) is None and bucket.puts == []


async def test_a_reupload_adds_an_object_and_the_apply_reads_the_recorded_one(
    bucket: _Bucket,
) -> None:
    batch = _batch()
    for payload in ("{}", "{}", DELTA):  # the same content twice, then the recorded one
        await _upload(batch, 0, total=1, payload=payload)
    assert len(bucket.parts()) == 3
    recorded = f"{await _prefix(batch)}0-{(await _puts(batch))[0].hex}"
    assert recorded == bucket.puts[-1]
    result = await _apply_pass()
    assert (result.batches_applied, result.batches_failed) == (1, 0)


async def test_a_put_landing_past_its_bound_deletes_its_object_and_records_nothing(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Held on the bucket thread past the upload lease and the insert bound, a put deletes
    its own object once it ends, also when its request was cancelled meanwhile; the object
    another upload of the seq stored stays, and stays recorded."""
    batch = _batch()
    await _upload(batch, 0, total=2)
    kept = bucket.parts()
    _short_lease(monkeypatch, bound_s=0.2)
    for cancel in (False, True):
        upload = await _held_upload(bucket, batch, payload="other")
        if cancel:
            upload.cancel()
        await asyncio.sleep(1.5)  # past the lease's end and the bound
        assert bucket.hold is not None
        bucket.hold.set()
        with pytest.raises(asyncio.CancelledError if cancel else OverloadedError) as e:
            await upload
        if not cancel:
            assert e.value.extra["retry_after_s"] == 1
        await _until(lambda: bucket.parts() == kept)
        assert (await _hashes(batch))[0][0] == _sha(_parts(2)[0])
        assert (await _job(batch))["payload"]["received"] == 1


async def test_a_put_landing_inside_its_bound_is_recorded(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = _batch()
    _short_lease(monkeypatch, bound_s=30.0)
    upload = await _held_upload(bucket, batch, payload="late")
    await asyncio.sleep(1.2)  # past the lease's end, inside the bound
    assert bucket.hold is not None
    bucket.hold.set()
    assert (await upload).parts_received == 1
    assert bucket.parts() == [f"{await _prefix(batch)}0-{(await _puts(batch))[0].hex}"]


async def test_a_missing_object_fails_the_batch_naming_the_part(bucket: _Bucket) -> None:
    batch = _batch()
    await _upload(batch, 0, total=1, payload=DELTA)
    bucket.objects.clear()  # past the bucket's lifecycle rule
    assert (await _apply_pass()).batches_failed == 1
    status = await _status(batch)
    assert status.status == "failed" and "part 0" in status.error


async def test_a_carried_batch_keeps_its_parts_in_clickhouse(bucket: _Bucket) -> None:
    batch = _batch()
    await _carry(bucket.ch, batch, {0: _parts(2)[0]})
    await _upload(batch, 1)  # a later part goes where the job keeps its parts
    assert bucket.parts() == [] and len(bucket.ch.parts) == 2
    assert (await _puts(batch)) == {0: None, 1: None}
    assert (await _apply_pass()).batches_applied == 1


async def test_the_retention_sweep_deletes_a_jobs_row_then_its_recorded_prefix(
    bucket: _Bucket,
) -> None:
    """With no lifecycle rule: an old job's row goes, then every object of its recorded
    prefix, a refused part's among them; a job an upload holds keeps both; an upload after
    the sweep makes a new job under the same id, with a prefix of its own."""
    old, leased = _batch(), _batch()
    for batch in (old, leased):
        await _upload(batch, 0, total=2)
    old_prefix, leased_prefix = await _prefix(old), await _prefix(leased)
    refused = f"{old_prefix}1-{uuid.uuid4().hex}"  # a part whose record was refused
    bucket.objects[(BUCKET, refused)] = (b"x", datetime.now(UTC))
    await _age_jobs()
    await pg.execute(
        "UPDATE loom.jobs SET fenced_until = now() + interval '60 seconds' WHERE id = $1",
        job_id(KIND, leased, NS),
    )
    assert (await pg_scip_jobs.sweep(500, None))[0] == 2  # the job and its hash row
    assert await _job(old) is None and bucket.parts(old_prefix) == []
    assert await _job(leased) is not None and len(bucket.parts(leased_prefix)) == 1

    await _upload(old, 0, total=2)
    assert await _prefix(old) != old_prefix
    assert len(bucket.parts(await _prefix(old))) == 1


async def test_a_bucket_that_fails_the_sweeps_delete_leaves_the_rows_gone(
    bucket: _Bucket,
) -> None:
    """The rows go first: a bucket that fails raises, and the objects it kept are left to
    the bucket's lifecycle rule."""
    batch = _batch()
    await _upload(batch, 0, total=2)
    prefix = await _prefix(batch)
    await _age_jobs()
    bucket.fail = "list"
    with pytest.raises(object_store.ObjectStoreError):
        await pg_scip_jobs.sweep(500, None)
    assert await _job(batch) is None and len(bucket.parts(prefix)) == 1


async def test_a_job_placed_under_former_settings_keeps_its_parts_there(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A job keeps the bucket prefix it recorded: after a change of the prefix setting its
    apply reads there and the sweep deletes there, and a namespace erasure, whose purge
    lists only the configured root, refuses while such a job exists and keeps it, also
    when the former root sits below the configured one."""
    applied, swept, nested = _batch(), _batch(), _batch()
    await _upload(applied, 0, total=1, payload=DELTA)
    await _upload(swept, 0, total=2)
    swept_prefix = await _prefix(swept)
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/docs")
    assert (await _apply_pass()).batches_applied == 1
    with pytest.raises(RuntimeError, match="outside LOOM_DOCUMENT_S3_BUCKET"):
        await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS)
    assert await _job(applied) is not None and await _job(swept) is not None

    await _age_jobs()
    await pg_scip_jobs.sweep(500, None)
    assert bucket.parts(swept_prefix) == [] and bucket.parts() == []
    assert await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS) == 0

    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals-scip/old")
    await _upload(nested, 0, total=2)
    monkeypatch.setattr(settings, "document_s3_prefix", "loom/originals")
    assert (await _prefix(nested)).startswith(f"{ROOT}old-scip/{ORG}/{NS}/")
    with pytest.raises(RuntimeError, match="outside LOOM_DOCUMENT_S3_BUCKET"):
        await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS)
    assert await _job(nested) is not None


async def _age_jobs() -> None:
    """Every job past its retention, with no lease of an upload or a run left on it."""
    await pg.execute(
        "UPDATE loom.jobs SET created_at = now() - interval '31 days', "
        "fenced_until = now() - interval '1 hour', "
        "lease_until = LEAST(lease_until, now() - interval '1 hour')"
    )


async def test_a_namespace_erasure_deletes_its_parts_and_the_census_counts_any_left(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch, other = _batch(), _batch()
    await _upload(batch, 0, total=2)
    await _upload(other, 0, total=2, ns="code-y")
    assert await census.bucket_residue(ORG, [NS]) == {
        census.OBJECT_RESIDUE: 0,
        census.PART_RESIDUE: 1,
    }
    assert census.steps_to_reopen({census.PART_RESIDUE: 1}, "namespace") == {"code_index.purge"}

    await pg.execute("UPDATE loom.jobs SET fenced_until = now() - interval '1 hour'")
    assert await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS) == 1
    await _purge(monkeypatch)
    assert await census.part_residue(ORG, [NS]) == 0
    assert bucket.parts() == bucket.parts(await _prefix(other, "code-y"))  # another namespace's


async def test_a_put_past_the_erasures_wait_lands_after_its_census_and_deletes_itself(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch = _batch()
    _short_lease(monkeypatch, bound_s=0.2)
    upload = await _held_upload(bucket, batch, payload="late")
    # The fence waits out the lease the job reports and the bound: here already past.
    await pg.execute("UPDATE loom.jobs SET fenced_until = now() - interval '1 hour'")
    assert await steps_pg.delete_pg_cell_jobs_by_namespace(ORG, NS) == 1
    await _purge(monkeypatch)
    assert await census.part_residue(ORG, [NS]) == 0
    await asyncio.sleep(1.5)
    assert bucket.hold is not None
    bucket.hold.set()
    with pytest.raises(OverloadedError):
        await upload
    await _until(lambda: bucket.parts() == [])
    assert await _job(batch) is None


async def _purge(monkeypatch: pytest.MonkeyPatch) -> None:
    """`code_index.purge` of the namespace, its ClickHouse tables left out."""

    async def free(*_a: Any) -> None:
        return None

    async def no_tables(*_a: Any, **_k: Any) -> int:
        return 0

    monkeypatch.setattr(saga_steps.erasing, "refuse_while_in_use", free)
    monkeypatch.setattr(saga_steps.memory_steps, "purge_code_index_by_namespace", no_tables)
    assert await saga_steps._step_purge_code_index_by_ns(ORG, NS) == 0


async def test_an_orgs_deletion_deletes_its_parts(bucket: _Bucket) -> None:
    await _upload(_batch(), 0)
    another = f"{object_store.new_scip_placement('p', NS, 0).key}0-{uuid.uuid4().hex}"
    bucket.objects[(BUCKET, another)] = (b"x", datetime.now(UTC))
    assert await org_scope.part_residue(ORG) == 1
    await org_scope.delete_objects(ORG)
    assert await org_scope.part_residue(ORG) == 0
    assert bucket.parts() == [another]
