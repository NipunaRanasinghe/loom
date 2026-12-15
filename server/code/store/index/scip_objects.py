"""The parts of a compiler-tier upload kept in the document bucket: under the Postgres
authority, a `code_scip` job created while `document_object_store` is `s3` keeps each part
it takes as an object of its own prefix,
`<document_s3_prefix>-scip/<org>/<namespace>/<job id>/<seq>-<put id>`
(`object_store.scip_part_location`), and the part's hash row names the put that landed
(`loom.job_part_hashes.put_id`).

A put is sent only while the upload's lease holds, and must land by that lease's end plus
the insert bound: what an erasure that fenced the job, and a retention sweep that found it
quiet, wait out before they list. One that lands later deletes its own object. The objects
leave with their job: the retention sweep deletes a job's prefix before its row, and a
namespace's erasure lists the namespace's prefix after its jobs are gone."""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from uuid import UUID, uuid4

from server.core import object_store, pg
from server.settings import settings


async def put(
    org: str,
    namespace: str,
    job: UUID,
    seq: int,
    payload: str,
    payload_hash: str,
    *,
    ends_at: float,
) -> UUID | None:
    """Store one part of the job as an object of its own, sent before `ends_at`
    (`time.monotonic()`, the upload lease's end). Its put id, or None when the lease ended
    before the put was sent, or the put landed past the insert bound after it (its object
    deleted again)."""
    put_id = uuid4()
    loc = object_store.scip_part_location(org, namespace, job, seq, put_id)
    async with object_store.transfer() as lease:
        if time.monotonic() >= ends_at:  # the wait for a slot outlasted the lease
            return None
        landed_by = ends_at + pg.insert_bound_s()
        if not await object_store.put_by(loc, payload.encode(), payload_hash, lease, landed_by):
            return None
    return put_id


async def read(org: str, namespace: str, job: UUID, puts: Mapping[int, UUID]) -> dict[int, str]:
    """The payload of each named put, by seq; a part whose object is gone is left out."""
    found: dict[int, str] = {}
    for seq, put_id in sorted(puts.items()):
        loc = object_store.scip_part_location(org, namespace, job, seq, put_id)
        data = await object_store.read(loc)
        if data is not None:
            found[seq] = data.decode()
    return found


async def delete_jobs(jobs: Iterable[tuple[str, str, UUID]]) -> None:
    """Every object under each (org, namespace, job id)'s prefix: the parts it recorded,
    and those of uploads it refused or that a re-upload replaced."""
    prefixes = [object_store.scip_job_prefix(org, ns, job) for org, ns, job in jobs]
    if prefixes:
        await object_store.delete_under(settings.document_s3_bucket, prefixes, _is_part)


def _is_part(key: str) -> bool:
    return object_store.scip_scope_of(key) is not None
