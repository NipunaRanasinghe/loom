"""code.paths_ingest / code.paths_status: how another Loom instance (the indexer
instance) ships the index of an entry this deployment does not index itself.

A shipment is uploaded in parts under one batch id. Part 0 carries the header and starts
the batch; every later part carries a slice of the body alone. A stored header and a
stored part never change: the same content again is accepted, other content is refused,
so the apply worker reads a batch that stands still and is the only writer of a batch
row after its first version.

A namespace's batches are started one at a time, under a lease, each created a second
or more after the one before: the apply takes them in that order. A part is stored under
a lease of its own, so two uploads of one part end as one stored part.

Under the Postgres authority a batch is a `code_paths` job (`pg_paths_jobs`): a start
holds the namespace's advisory lock in the transaction that creates the job, and a part
is stored under the job's upload lease and recorded under its row lock (`_ingest_job`).
No start or part lease is taken there.

The org and the namespace of every row written here are the ones the transport
authorized the caller as a writer on. Nothing reads either from the header or a payload.
"""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from urllib.parse import quote

from server.code.api.models_paths import (
    CodePathsIngestInput,
    CodePathsIngestOutput,
    CodePathsStatusInput,
    CodePathsStatusOutput,
)
from server.code.app.common import require_code_intel, resolve_code_identity
from server.code.app.index import erasing, tier_health
from server.code.app.ingest import (
    _JOB_STATUS,
    _lease_ended,
    _require_uuid,
    _shown_batch_error,
)
from server.code.app.spans import set_code_span_attributes
from server.code.domain.index import path_snapshot
from server.code.domain.index.blame_range import sha_text
from server.code.domain.index.path_snapshot import PathsHeader
from server.code.domain.index.repos import RepoConfig, externally_indexed, repo_for_namespace
from server.code.store.index import CodeRepo, pg_paths_jobs, scip_objects
from server.code.store.index.paths_staging import PathsBatch
from server.core import errors, leases, pg, pg_lease, rmt_carry
from server.core.ch import get_client, sequential_reads
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import NotFoundError, OverloadedError, ValidationError
from server.settings import settings

logger = logging.getLogger(__name__)

# The first build whose every replica knows the staging tables and applies a batch: the
# number of the migration that creates them (tests/unit/test_code_paths_ingest.py ties
# it to the file).
PATHS_MIGRATION = 248
# How many missing part numbers `code.paths_status` lists.
MISSING_PARTS_SHOWN = 1000
# The lease a batch is started under. A dead holder's lease expires, and so does one
# kept after a request whose insert was not answered (`_leased`): starts of the
# namespace wait that long.
_START_LEASE_TTL_S = 30  # not a setting: the lease protocol between replicas
# The lease a part is stored under. A statement under a lease is bounded by a share of
# the lease's time, and a part is megabytes. A namespace's purge waits this long for a
# part upload that began before its erasure (`erasing._holder`).
PART_LEASE_TTL_S = 60  # not a setting: the lease protocol between replicas
# How many days after it was started a batch takes parts. Less than the seven days a
# stored part lasts, so no batch is completed over parts that have expired. And far
# inside the thirty days of its row: a part that passed its checks lands while that row
# is there, where a namespace's purge finds it (`erasing._holder`).
PARTS_WINDOW_DAYS = 6  # not a setting: it follows from the staging tables' two TTLs


def start_lease_name(org: str, ns: str) -> str:
    return f"code_paths_start:{quote(org, safe='')}/{quote(ns, safe='')}"


def part_lease_name(org: str, ns: str, batch_id: str, seq: int) -> str:
    """The lease of one part of one batch. The batch id is written one way, so both
    spellings of a UUID that an upload may send name the same part."""
    where = f"{quote(org, safe='')}/{quote(ns, safe='')}"
    return f"code_paths_part:{where}/{uuid.UUID(batch_id)}/{seq}"


@asynccontextmanager
async def _leased(name: str, ttl_s: float, *, busy: str, unavailable: str) -> AsyncIterator[None]:
    """Run the block under the lease `name`. A lease another upload holds answers
    `busy`, and one the lease store cannot give answers `unavailable`, each with a
    one-second retry: the block writes nothing without its lease.

    A lease has no fencing: an insert the block sent still lands after the request is
    cancelled or loses the reply. Released then, the lease would let the next upload
    read before that insert and write beside it. `settle_writes` keeps the lease until
    it expires in that case, by when the insert has landed or can no longer land. It
    also bounds every insert of the block by the lease's end: a request held up past
    its lease inserts nothing, which is what lets a namespace's purge wait for a lease
    and no longer (`erasing._holder`)."""
    try:
        async with leases.holding(name, ttl_s=ttl_s, settle_writes=True) as held:
            if not held:
                raise OverloadedError(busy, retry_after_s=1)
            yield
    except leases.LeaseUnavailable as e:
        logger.warning("code.paths_ingest lease %s: %s", name, e.__cause__ or e)
        raise OverloadedError(unavailable, retry_after_s=1) from e


def _entry(org: str, ns: str) -> RepoConfig:
    """The namespace's entry, which must be one another Loom instance indexes."""
    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        raise NotFoundError(
            f"{org}/{ns} has no repository entry; code.repos lists the indexed namespaces"
        )
    if not externally_indexed(cfg):
        raise ValidationError(
            f"{org}/{ns} is indexed by this deployment; it takes no shipped index",
            code="INDEXED_HERE",
        )
    return cfg


async def fleet_takes_shipments() -> bool:
    """Whether every live replica runs a build that knows a shipped index: its staging
    tables, and the row that says a shipment is half applied. A fleet that cannot be
    read, or shows no live replica, does not. It gates an upload and the apply's take."""
    from server.auth.machines import fleet_at

    return await fleet_at(get_client(), PATHS_MIGRATION)


async def _require_taking_shipments(org: str, ns: str) -> None:
    """The deployment applies shipments, every live replica knows the staging tables, and
    the namespace is not being erased. An unread fleet or erasure ledger refuses."""
    if not settings.code_paths_apply_enabled:
        raise ValidationError(
            "this deployment applies no shipped index (LOOM_CODE_PATHS_APPLY_ENABLED); "
            "ask the operator",
            code="SHIPMENTS_OFF",
        )
    if not await fleet_takes_shipments():
        raise OverloadedError(
            "not every replica can take a shipped index yet; retry after the rollout",
            retry_after_s=30,
        )
    if await erasing.being_erased(org, ns):
        raise errors.ErasureRunningError(f"{org}/{ns} is being erased; ship to it after that")


async def _require_not_erased_since(org: str, ns: str, began: int) -> None:
    """Refuse when an erasure that may reach the namespace has not finished, or has
    finished since `began`, the second this upload began. It is asked under the lease a
    row is stored under, right before the insert: an upload held up between its first
    check and its lease then writes nothing once an erasure was recorded in between,
    whether that erasure still runs or is complete."""
    if await erasing.being_erased(org, ns, began):
        raise errors.ErasureRunningError(
            f"{org}/{ns} is being erased, or was erased since this upload began; "
            "ship to it after that"
        )


async def _record_refusal(repo: CodeRepo, cfg: RepoConfig, message: str, began: int) -> None:
    """Record a refused header on the entry's ingest tier: the one refusal that writes a
    row, so that this deployment's operator reads why the index stopped moving. The row
    is a state row of the namespace, so it is written as a batch row is: under the
    namespace's start lease, which bounds the insert and which the namespace's purge
    waits for, and after the erasure ledger is asked since the second the upload began.
    An erasure found there is the upload's answer, and nothing is written.

    The refusal itself does not wait for the lease. When another upload holds it, or the
    lease store does not answer, the record is skipped: the next upload of the shipment
    writes it. Under the Postgres authority too: there no start takes the lease, but this
    row belongs to no job whose lease an erasure's fence would wait out."""
    name = start_lease_name(cfg.org, cfg.namespace)
    try:
        async with leases.holding(name, ttl_s=_START_LEASE_TTL_S, settle_writes=True) as held:
            if held:
                await _require_not_erased_since(cfg.org, cfg.namespace, began)
                failure = tier_health.ToolOutputError(message, kind="shipment")
                await tier_health.record(repo, cfg.org, cfg.namespace, "ingest", failure)
    except leases.LeaseUnavailable as e:
        logger.warning("code.paths_ingest lease %s: %s; no record", name, e.__cause__ or e)


async def _fitting_header(
    repo: CodeRepo, cfg: RepoConfig, input: CodePathsIngestInput, began: int
) -> PathsHeader | None:
    """Part 0's header, which must fit this deployment; None for a later part, which
    carries none. A header that does not fit is refused whole and recorded on the
    entry's ingest tier (`_record_refusal`)."""
    if input.seq != 0:
        if input.header is not None:
            raise ValidationError("only part 0 of a batch carries its header")
        return None
    if input.header is None:
        raise ValidationError("part 0 of a batch carries its header")
    if why := path_snapshot.mismatch(input.header, cfg):
        message = path_snapshot.refusal(why)
        await _record_refusal(repo, cfg, message, began)
        raise ValidationError(message, code="INDEXER_MISMATCH")
    return input.header


async def _created_at(repo: CodeRepo, org: str, ns: str) -> datetime:
    """When a batch that starts now is created: after every batch the namespace holds,
    whatever this replica's clock, so that a namespace's batches apply in the order
    they were started. The caller holds the namespace's start lease, and the read is
    sequentially consistent: a batch another replica started a moment ago counts."""
    now = naive_utc_now().replace(microsecond=0)
    with sequential_reads():
        newest = await repo.newest_paths_batch_at(org, ns)
    return now if newest is None else max(now, newest + timedelta(seconds=1))


async def _start(
    repo: CodeRepo, org: str, ns: str, batch_id: str, header: PathsHeader, began: int
) -> PathsBatch | None:
    """Start the batch under the namespace's start lease: None once this call wrote its
    row, else the row another upload of its part 0 wrote meanwhile. The apply orders a
    namespace's batches by creation time, to the second: two starts that read the
    newest time together would share one, and a delta could then apply before the batch
    it follows. Nothing starts without the lease (`_leased`), and nothing starts in a
    namespace erased since the upload began (`_require_not_erased_since`)."""
    async with _leased(
        start_lease_name(org, ns),
        _START_LEASE_TTL_S,
        busy="another shipment of this namespace is being started; retry",
        unavailable="the lease a shipment of this namespace starts under is not available; retry",
    ):
        with sequential_reads():
            batch = await repo.get_paths_batch(org, ns, batch_id)
        if batch is None:
            await _require_not_erased_since(org, ns, began)
            await repo.insert_paths_batch(
                org,
                ns,
                batch_id,
                header=header.canonical(),
                commit_sha=header.commit_sha,
                base_sha=header.base_sha,
                complete=header.complete,
                total_parts=header.total_parts,
                created_at=await _created_at(repo, org, ns),
            )
        return batch


async def _batch_of(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodePathsIngestInput,
    header: PathsHeader | None,
    began: int,
) -> tuple[int, str]:
    """(part count, status) of the batch this part belongs to. Part 0 starts it, or
    finds it started with the same header; any other part needs it started and a number
    inside it. `began` is the second the upload began."""
    batch_id = input.batch_id
    with sequential_reads():
        batch = await repo.get_paths_batch(org, ns, batch_id)
    if batch is None and header is not None:
        batch = await _start(repo, org, ns, batch_id, header, began)
        if batch is None:
            return header.total_parts, "pending"
    if batch is None:
        raise ValidationError(
            f"upload part 0 of batch {batch_id}, which carries its header, before part {input.seq}",
            code="BATCH_NOT_STARTED",
        )
    if header is not None and str(batch["header"]) != header.canonical():
        raise ValidationError(
            f"batch {batch_id} was started with another header; start a new batch",
            code="BATCH_CONFLICT",
        )
    total = int(batch["total_parts"])
    if input.seq >= total:
        raise ValidationError(f"seq {input.seq} outside [0, {total})")
    return total, str(batch["status"])


async def _stored(
    repo: CodeRepo, org: str, ns: str, input: CodePathsIngestInput, payload_hash: str
) -> bool:
    """Whether the part is stored with this content. Other content under its number is
    refused: a stored part never changes."""
    batch_id, seq = input.batch_id, input.seq
    with sequential_reads():
        stored = await repo.paths_part_hash(org, ns, batch_id, seq)
    if stored and stored != payload_hash:
        raise ValidationError(
            f"part {seq} of batch {batch_id} was uploaded with other content; start a new batch",
            code="BATCH_CONFLICT",
        )
    return bool(stored)


async def _require_taking_parts(repo: CodeRepo, org: str, ns: str, batch_id: str, seq: int) -> None:
    """Refuse a part that its batch no longer takes, on the batch row as it is under the
    part's lease, right before the insert.

    A batch the apply worker has taken takes none: its row has a cursor, which the
    worker writes before it reads any part of the batch. A batch is taken once every
    part of it is stored, so a part that is missing after that has expired: a stored
    part lasts seven days, the batch row and its cursor thirty. No hash is left to hold
    an upload of that number to, and the worker may have read the bytes that are gone:
    its cursor is counted in them. The apply fails such a batch at the part it cannot
    read.

    Nor does a batch the apply settled since the part's first check, failed with no
    cursor (its entry removed or turned local, or refused before it was taken), a batch
    started more than `PARTS_WINDOW_DAYS` days ago, or one whose row is gone. So a part
    is stored only beside a batch row that has weeks left: the row is there when the
    part lands, and a namespace that holds no batch row has no part on its way."""
    with sequential_reads():
        batch = await repo.get_paths_batch(org, ns, batch_id)
    if batch is None:
        raise ValidationError(
            f"batch {batch_id} is no longer stored; start a new batch", code="BATCH_CONFLICT"
        )
    if (status := str(batch["status"])) != "pending":  # the answer of the first check
        raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
    if batch["cursor"]:
        raise ValidationError(
            f"batch {batch_id} is being applied and part {seq} of it is no longer stored; "
            "start a new batch",
            code="BATCH_CONFLICT",
        )
    if naive_utc_now() - batch["created_at"] > timedelta(days=PARTS_WINDOW_DAYS):
        raise ValidationError(
            f"batch {batch_id} was started more than {PARTS_WINDOW_DAYS} days ago and takes "
            "no further part; start a new batch",
            code="BATCH_CONFLICT",
        )


async def _store_part(
    repo: CodeRepo, org: str, ns: str, input: CodePathsIngestInput, status: str, began: int
) -> None:
    """Store the part unless it is stored: the same content again writes nothing, other
    content is refused, and a batch the apply has settled takes no part it lacks. A
    missing part is stored under its own lease, where its hash is read once more: two
    uploads of one part that both found it missing would both insert it, and the apply,
    which reads the newer of two rows, could then read another part than the one its
    saved cursor was counted in. Under that lease, too, no part is stored in a namespace
    erased since the upload began (`_require_not_erased_since`), nor for a batch that
    the apply worker has taken or that is past the days in which it takes parts
    (`_require_taking_parts`)."""
    batch_id, seq = input.batch_id, input.seq
    payload_hash = hashlib.sha256(input.payload.encode("utf-8")).hexdigest()
    if await _stored(repo, org, ns, input, payload_hash):
        return
    if status != "pending":
        raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
    async with _leased(
        part_lease_name(org, ns, batch_id, seq),
        PART_LEASE_TTL_S,
        busy="another upload of this part is being stored; retry",
        unavailable="the lease this part is stored under is not available; retry",
    ):
        if not await _stored(repo, org, ns, input, payload_hash):
            await _require_not_erased_since(org, ns, began)  # an erasure is the answer first
            await _require_taking_parts(repo, org, ns, batch_id, seq)
            await repo.insert_paths_part(org, ns, batch_id, seq, input.payload, payload_hash)


async def handle_code_paths_ingest(input: CodePathsIngestInput) -> CodePathsIngestOutput:
    """Accept one part of an index that another Loom instance built and ships for an entry."""
    require_code_intel()
    began = int(time.time())  # before the first erasure check: the leases' checks ask since it
    org, ns = resolve_code_identity(input.org, input.namespace)
    cfg = _entry(org, ns)
    await _require_taking_shipments(org, ns)
    if why := path_snapshot.part_problem(input.payload):
        raise ValidationError(why)
    repo = CodeRepo()
    header = await _fitting_header(repo, cfg, input, began)
    if pg.enabled():
        return await _ingest_job(repo, org, ns, input, header, began)
    total, status = await _batch_of(repo, org, ns, input, header, began)
    await _store_part(repo, org, ns, input, status, began)
    with sequential_reads():
        received = len(await repo.paths_parts_received(org, ns, input.batch_id))
    return CodePathsIngestOutput(
        batch_id=input.batch_id,
        parts_received=received,
        total_parts=total,
        complete=received >= total,
    )


def _batch_gone(batch_id: str) -> NotFoundError:
    return NotFoundError(f"paths batch {batch_id} takes no parts: an erasure has cancelled it")


def _part_check(
    batch_id: str, seq: int, payload_hash: str, header: PathsHeader | None
) -> pg_paths_jobs.Check:
    """The refusals a part meets under the Postgres authority, asked under the job's row
    lock when the upload leases the job and again when it records the part; the check
    answers whether the part is recorded with this content already. They are the ones
    `_batch_of`, `_stored` and `_require_taking_parts` make under the ClickHouse
    authority: a part 0 of another header, a number outside the batch, other content
    under a recorded number, and a batch that is settled, taken by the apply or started
    more than `PARTS_WINDOW_DAYS` days ago."""

    def check(found: pg_paths_jobs.Found) -> bool:
        if header is not None and found.header != header.canonical():
            raise ValidationError(
                f"batch {batch_id} was started with another header; start a new batch",
                code="BATCH_CONFLICT",
            )
        if seq >= found.total_parts:
            raise ValidationError(f"seq {seq} outside [0, {found.total_parts})")
        if found.recorded == payload_hash:
            return True
        if found.recorded:
            raise ValidationError(
                f"part {seq} of batch {batch_id} was uploaded with other content; "
                "start a new batch",
                code="BATCH_CONFLICT",
            )
        if (status := _JOB_STATUS[found.state]) != "pending":
            raise ValidationError(f"batch {batch_id} is already {status}", code="BATCH_CONFLICT")
        if found.taken or found.state != "ready":
            raise ValidationError(
                f"batch {batch_id} is being applied and takes no part; start a new batch",
                code="BATCH_CONFLICT",
            )
        if found.age_s > PARTS_WINDOW_DAYS * 86400:
            raise ValidationError(
                f"batch {batch_id} was started more than {PARTS_WINDOW_DAYS} days ago and "
                "takes no further part; start a new batch",
                code="BATCH_CONFLICT",
            )
        return False

    return check


async def _ingest_job(
    repo: CodeRepo,
    org: str,
    ns: str,
    input: CodePathsIngestInput,
    header: PathsHeader | None,
    began: int,
) -> CodePathsIngestOutput:
    """Under the Postgres authority the batch is a `code_paths` job (`pg_paths_jobs`), and
    a part is taken in three steps. The job is started by part 0 under the namespace's
    advisory lock, which orders the starts with no lease, and leased for the part under
    its row lock after `_part_check`; a job part 0 creates while `document_object_store`
    is `s3` keeps its parts under a bucket prefix of its own, drawn here, and any other in
    ClickHouse. Under that upload lease the erasure ledger is asked again since the upload
    began, and the part is stored before the lease ends, where the job was placed. The
    job then records it under its row lock, held to the same check: a part that a
    concurrent upload recorded with other content, or a batch the apply took meanwhile, is
    refused there. An erasure's fence reports the upload lease in every state, so it waits
    for a part in flight before it purges, and a part whose re-check ran after the erasure
    was recorded is refused. A job this upload created and was refused for before it
    stored a part is deleted again (`drop_unrecorded`)."""
    batch_id, seq = input.batch_id, input.seq
    payload_hash = hashlib.sha256(input.payload.encode("utf-8")).hexdigest()
    check = _part_check(batch_id, seq, payload_hash, header)
    parts_at = None
    if header is not None and settings.document_object_store == "s3":
        # refused here when the key of its last possible part does not fit
        parts_at = scip_objects.new_placement(org, ns, path_snapshot.MAX_PARTS)
    started = time.monotonic()
    begun = await pg_paths_jobs.begin_part(org, ns, batch_id, seq, header, check, parts_at=parts_at)
    if begun is None:
        raise ValidationError(
            f"upload part 0 of batch {batch_id}, which carries its header, before part {seq}",
            code="BATCH_NOT_STARTED",
        )
    if begun.state == "cancelled":
        raise _batch_gone(batch_id)
    if not begun.stored:
        ends_at = pg_lease.lease_deadline(pg_paths_jobs.UPLOAD_LEASE_S, started)
        put_id = None
        with rmt_carry.under_lease(ends_at):
            try:
                await _require_not_erased_since(org, ns, began)  # an erasure is the answer first
                if time.monotonic() >= ends_at:
                    raise _lease_ended()
            except Exception:
                await pg_paths_jobs.drop_unrecorded(org, begun)
                raise
            if begun.parts_in == "bucket":
                put_id = await scip_objects.put(
                    begun.parts_at, seq, input.payload, payload_hash, ends_at=ends_at
                )
                if put_id is None:
                    raise _lease_ended()
            else:
                await repo.insert_paths_part(org, ns, batch_id, seq, input.payload, payload_hash)
        size = len(input.payload.encode("utf-8"))
        recorded = await pg_paths_jobs.record_part(
            org, ns, batch_id, seq, payload_hash, size, check, put_id=put_id
        )
        if recorded is None:
            raise _batch_gone(batch_id)
        received, total = recorded
    else:
        received, total = begun.received, begun.total_parts
    return CodePathsIngestOutput(
        batch_id=batch_id,
        parts_received=received,
        total_parts=total,
        complete=received >= total,
    )


def _header_paths(header: str) -> int:
    """How many path records a stored header says its batch holds."""
    try:
        return PathsHeader.model_validate_json(header).paths
    except ValueError:
        return 0


async def handle_code_paths_status(input: CodePathsStatusInput) -> CodePathsStatusOutput:
    """Report a shipped index's batch: the parts stored and missing, and how far it is applied."""
    require_code_intel()
    _require_uuid(input.batch_id)
    org, ns = resolve_code_identity(input.org, input.namespace)
    repo = CodeRepo()
    if pg.enabled():
        return await _status_job(repo, org, ns, input.batch_id)
    batch = await repo.get_paths_batch(org, ns, input.batch_id)
    if batch is None:
        raise NotFoundError(f"paths batch not found: {input.batch_id}")
    received = set(await repo.paths_parts_received(org, ns, input.batch_id))
    total = int(batch["total_parts"])
    missing = [seq for seq in range(total) if seq not in received]
    set_code_span_attributes(route=str(batch["status"]), results=len(received))
    return CodePathsStatusOutput(
        batch_id=input.batch_id,
        status=str(batch["status"]),
        parts_received=len(received),
        total_parts=total,
        missing_parts=missing[:MISSING_PARTS_SHOWN],
        paths=_header_paths(str(batch["header"])),
        paths_applied=int(batch["paths_applied"]),
        # A stored error can carry the driver's text (a statement, an address): the kind.
        error=_shown_batch_error(str(batch["error"] or "")),
        commit_sha=sha_text(batch["commit_sha"]),
        applied_at=str(batch["applied_at"] or ""),
        git_head=await repo.get_state(org, ns, "git_head"),
    )


async def _status_job(repo: CodeRepo, org: str, ns: str, batch_id: str) -> CodePathsStatusOutput:
    """`code.paths_status` under the Postgres authority: the batch's job, its header and
    the part numbers it has not recorded."""
    found = await pg_paths_jobs.status(org, ns, batch_id, missing_shown=MISSING_PARTS_SHOWN)
    if found is None:
        raise NotFoundError(f"paths batch not found: {batch_id}")
    status = _JOB_STATUS[found.state]
    received = int(found.payload["received"])
    set_code_span_attributes(route=status, results=received)
    applied_at = ""
    if status == "applied" and found.finished_at is not None:
        applied_at = str(to_naive_utc(found.finished_at).replace(microsecond=0))
    return CodePathsStatusOutput(
        batch_id=batch_id,
        status=status,
        parts_received=received,
        total_parts=int(found.payload["total_parts"]),
        missing_parts=found.missing,
        paths=_header_paths(found.header),
        paths_applied=int(found.payload.get("paths_applied") or 0),
        error=_shown_batch_error(found.error if status == "failed" else ""),
        commit_sha=sha_text(found.payload.get("commit_sha")),
        applied_at=applied_at,
        git_head=await repo.get_state(org, ns, "git_head"),
    )
