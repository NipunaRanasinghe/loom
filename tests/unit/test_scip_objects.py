"""The parts of compiler-tier uploads in the document bucket: their keys beside the
originals' root, a put bounded by when it must land (one that lands later deletes its own
object, also once its caller is gone), the census key that re-opens `code_index.purge`, and
under ClickHouse-only, which keeps the parts in ClickHouse, no listing of their root
(server/core/object_store.py, server/code/store/index/scip_objects.py,
server/erasure/store/census.py, server/erasure/store/org_scope.py)."""

from __future__ import annotations

import asyncio
import hashlib
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server.code.domain.index.scip_jobs import KIND, job_id
from server.core import object_store
from server.core.errors import ValidationError
from server.erasure.app import saga_steps
from server.erasure.store import census, org_scope
from tests.unit.test_document_object_store import BUCKET, FakeS3

JOB = job_id(KIND, str(uuid.UUID(int=7)), "n")
DATA = b'{"part": 0}'
SHA = hashlib.sha256(DATA).hexdigest()


class _Bucket(FakeS3):
    """FakeS3 whose puts can wait on the bucket thread, and which keeps what was listed."""

    def __init__(self) -> None:
        super().__init__()
        self.hold = threading.Event()
        self.hold.set()
        self.arrived = threading.Event()
        self.listed: list[str] = []
        self.deleted: list[str] = []

    def put_object(self, **kw: Any) -> dict:
        self.arrived.set()
        self.hold.wait(timeout=30)
        return super().put_object(**kw)

    def list_objects_v2(self, **kw: Any) -> dict:
        self.listed.append(kw["Prefix"])
        return super().list_objects_v2(**kw)

    def delete_objects(self, **kw: Any) -> dict:
        self.deleted.extend(o["Key"] for o in kw["Delete"]["Objects"])
        return super().delete_objects(**kw)


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch, settings_override: Any) -> _Bucket:
    fake = _Bucket()
    monkeypatch.setattr(object_store, "_client", lambda: fake)
    settings_override(
        document_object_store="s3", document_s3_bucket=BUCKET, document_s3_prefix="loom/originals"
    )
    return fake


def _location(org: str = "o", ns: str = "n") -> object_store.Location:
    return object_store.scip_part_location(org, ns, JOB, 3, uuid.uuid4())


def test_a_parts_key_sits_beside_the_originals_root_and_names_its_scope(s3: _Bucket) -> None:
    loc = _location("o/x", "a b")
    assert loc.bucket == BUCKET
    assert loc.key.startswith(f"loom/originals-scip/o%2Fx/a%20b/{JOB}/3-")
    assert not loc.key.startswith(object_store.root_prefix())
    assert object_store.scip_scope_of(loc.key) == ("o/x", "a b")
    original = object_store.new_location("o", "n", "0" * 64).key
    for key in (
        original,  # an original's, under its own root
        "loom/originals-scip/" + original[len(object_store.root_prefix()) :],
        f"loom/originals-scip/o/n/{JOB}/3",  # no put id
        f"loom/originals-scip/o/n/not-a-job/3-{uuid.uuid4().hex}",
    ):
        assert object_store.scip_scope_of(key) is None, key
    with pytest.raises(ValidationError, match="too long"):
        _location(ns="n" * 1000)


async def _put(loc: object_store.Location, landed_by: float) -> bool:
    async with object_store.transfer() as lease:
        return await object_store.put_by(loc, DATA, SHA, lease, landed_by)


def test_a_put_that_lands_by_its_bound_keeps_its_object(s3: _Bucket) -> None:
    loc = _location()
    assert asyncio.run(_put(loc, time.monotonic() + 30))
    assert s3.keys() == [loc.key]


def test_a_put_that_lands_past_its_bound_deletes_its_object(s3: _Bucket) -> None:
    loc = _location()
    assert not asyncio.run(_put(loc, time.monotonic() - 1))
    assert s3.keys() == []


def test_a_late_put_deletes_its_object_after_its_caller_is_cancelled(s3: _Bucket) -> None:
    loc = _location()

    async def go() -> None:
        s3.hold.clear()
        put = asyncio.create_task(_put(loc, time.monotonic() + 0.1))
        assert await asyncio.to_thread(s3.arrived.wait, 10)
        put.cancel()
        with pytest.raises(asyncio.CancelledError):
            await put
        await asyncio.sleep(0.2)  # the put ends past its bound
        s3.hold.set()
        for _ in range(250):  # the shielded put runs on without its caller
            if s3.deleted:
                return
            await asyncio.sleep(0.02)

    asyncio.run(go())
    assert s3.deleted == [loc.key] and s3.keys() == []


def test_a_failed_put_past_its_bound_deletes_what_it_may_have_left(s3: _Bucket) -> None:
    loc = _location()
    s3.objects[(BUCKET, loc.key)] = (DATA, datetime.now(UTC))
    s3.fail = "put"
    with pytest.raises(object_store.ObjectStoreError):
        asyncio.run(_put(loc, time.monotonic() - 1))
    assert s3.keys() == []


def test_parts_left_reopen_the_code_index_purge() -> None:
    assert census.steps_to_reopen({census.PART_RESIDUE: 2}, "namespace") == {"code_index.purge"}
    assert census.steps_to_reopen({census.PART_RESIDUE: 0}, "namespace") == set()


def test_clickhouse_only_lists_no_part_root(
    s3: _Bucket, monkeypatch: pytest.MonkeyPatch, settings_override: Any
) -> None:
    """ClickHouse-only keeps the parts in ClickHouse: the census, the org deletion and the
    namespace's code purge never list the parts' root, even with a bucket configured."""
    settings_override(storage_authority="clickhouse")
    assert asyncio.run(census.bucket_residue("o", ["n"])) == {census.OBJECT_RESIDUE: 0}
    assert asyncio.run(org_scope.part_residue("o")) == 0
    asyncio.run(org_scope.delete_objects("o"))

    async def free(*_a: Any) -> None:
        return None

    async def no_tables(*_a: Any, **_k: Any) -> int:
        return 0

    monkeypatch.setattr(saga_steps.erasing, "refuse_while_in_use", free)
    monkeypatch.setattr(saga_steps.memory_steps, "purge_code_index_by_namespace", no_tables)
    assert asyncio.run(saga_steps._step_purge_code_index_by_ns("o", "n")) == 0
    assert s3.listed and not any(p.startswith(object_store.scip_root()) for p in s3.listed)
