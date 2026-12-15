"""The parts of a compiler-tier upload kept in the document bucket: under the Postgres
authority, a `code_scip` job created while `document_object_store` is `s3` keeps its parts
under a prefix of its own, `<document_s3_prefix>-scip/<org>/<namespace>/<placement>/`
(`object_store.new_scip_placement`), which its payload records with the bucket
(`parts_at`). Each part it takes is an object `<seq>-<put id>` there, and the part's hash
row names the put that landed (`loom.job_part_hashes.put_id`). Every later read and delete
goes to the recorded prefix, so a change of the bucket or prefix settings moves no job's
parts.

A put is sent only while the upload's lease holds, and must land by that lease's end plus
the insert bound: what an erasure that fenced the job, and a retention sweep that found it
quiet, wait out before they list. One that lands later deletes its own object. The objects
leave with their job: the retention sweep deletes a job's row and then its prefix, and a
namespace's erasure lists the namespace's prefix after its jobs are gone."""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from uuid import UUID, uuid4

from server.core import object_store, pg


def new_placement(org: str, namespace: str, max_parts: int) -> str:
    """The prefix a new job of the namespace keeps its parts under, as a location
    (`parts_at`). Refused before the job exists when the names leave no room in an object
    key for the seq of the job's last possible part and a put id: `max_parts` is the bound
    of the job's kind."""
    return object_store.new_scip_placement(org, namespace, max_parts - 1).uri()


async def put(
    parts_at: str, seq: int, payload: str, payload_hash: str, *, ends_at: float
) -> UUID | None:
    """Store one part as an object of its own under the job's prefix `parts_at`, sent
    before `ends_at` (`time.monotonic()`, the upload lease's end). Its put id, or None when
    the lease ended before the put was sent, or the put landed past the insert bound after
    it (its object deleted again)."""
    put_id = uuid4()
    loc = object_store.scip_part_location(object_store.Location.parse(parts_at), seq, put_id)
    async with object_store.transfer() as lease:
        if time.monotonic() >= ends_at:  # the wait for a slot outlasted the lease
            return None
        landed_by = ends_at + pg.insert_bound_s()
        if not await object_store.put_by(loc, payload.encode(), payload_hash, lease, landed_by):
            return None
    return put_id


async def read(parts_at: str, puts: Mapping[int, UUID]) -> dict[int, str]:
    """The payload of each named put under the job's prefix, by seq; a part whose object
    is gone is left out."""
    placement = object_store.Location.parse(parts_at)
    found: dict[int, str] = {}
    for seq, put_id in sorted(puts.items()):
        data = await object_store.read(object_store.scip_part_location(placement, seq, put_id))
        if data is not None:
            found[seq] = data.decode()
    return found


async def delete_job_parts(placements: Iterable[str]) -> None:
    """Every part under each job's recorded prefix: the parts it recorded, and those of
    uploads it refused or that a re-upload replaced. One listing a prefix."""
    by_bucket: dict[str, list[str]] = {}
    for uri in placements:
        loc = object_store.Location.parse(uri)
        by_bucket.setdefault(loc.bucket, []).append(loc.key)
    for bucket, prefixes in by_bucket.items():
        await object_store.delete_under(bucket, prefixes, object_store.is_scip_part)
