"""The publish loop of the Postgres delivery pass: the rows of a Postgres head that a
`publish` job names, sent to the head's ClickHouse projection, for every publish kind
(docs/architecture/storage-layout.md, "Deliveries").

A `Publisher` is a job kind, the projection it fills and the read of the rows its jobs
name; the loop owns the rest. Each round takes every publisher in turn: it claims up to
`pg_delivery_batch_rows` of the kind's due jobs across orgs (`jobs.claim_spread`), sends
their rows under the earliest claimed lease in committed inserts of at most
`pg_publish_insert_rows` rows, and completes the round's jobs in one statement
(`jobs.complete_many`). A kind with a `Landed` hook hears of each committed insert, and
completes its round's jobs in a transaction it writes in too. Rounds repeat until none
claimed a job or the pass's budget ends: half of `pg_delivery_lease_seconds` from the
pass's start, which the audit outbox before the loop spends too. A writer that enqueued
its jobs held (`jobs.enqueue_held`) sends them itself the same way (`publish_held`).

A projection row is never given up: a resend leaves the highest version, so a failed send
retries its round's jobs with no attempts cap. When ClickHouse refused nothing (it is down,
or answered with a state that clears by itself) the publishers stop for the rest of the
pass and the round's jobs are due again after `pg_delivery_interval_seconds`; any other
failure retries them after a backoff doubling from that interval up to 300 s, and the loop
goes on with the next publisher. A job whose token moved (an erasure's fence cancelled it)
is left as it is by both the completion and the retry.

Each kind's backlog gauge (`backlog`) and retention sweep of its finished jobs (`sweep`)
come from its `Publisher` too.
"""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from server.core import ch, ch_errors, ch_writes, jobs, org_registry, pg, pg_lease
from server.core.ch_names import split_table
from server.core.error_summary import error_summary
from server.observability import pg_pipeline
from server.settings import settings
from server.workers import pass_context, pg_sweep

log = logging.getLogger(__name__)

# Seam for the tests: the budget's clock.
_clock = time.monotonic

# not a setting: the ceiling of a refused round's backoff, as long as a slow delivery waits
_MAX_BACKOFF_S = 300.0

# Each projection's partition (`ch_writes.partition_of`), from its live partition key read
# once per process: None for a table without one, whose inserts are never split.
_partitions: dict[str, ch_writes.Partition | None] = {}

# The finished jobs a kind's retention sweep deletes: delivered, or cancelled by an
# erasure; never a failed one, which has not delivered.
_SWEPT = ("done", "cancelled")

# The last org each kind's claims walked, kept across passes so that successive claims
# reach every org with due jobs, not only the first ones of each pass.
_after: dict[str, str] = {}


@dataclass(frozen=True)
class Landed:
    """What a kind does once its rows have landed, beside its jobs' completion."""

    # A sent row -> what the kind acts on once the row's job has ended, or None.
    pick: Callable[[dict[str, Any]], Any]
    # Awaited after each committed insert, with its rows, before any job ends.
    sent: Callable[[list[dict[str, Any]]], Awaitable[None]]
    # (conn, the jobs the completion ended, what `pick` gave for every row sent), in the
    # completion's transaction: a job whose token moved is not among them.
    completed: Callable[[Any, list[jobs.Job], list[Any]], Awaitable[None]]


@dataclass(frozen=True)
class Publisher:
    # The job kind it claims.
    kind: str
    # The ClickHouse projection its rows go to.
    table: str
    # (jobs, page) -> pages of at most `page` projection rows, each at its head's version;
    # an id with no head gives no row.
    rows: Callable[[Sequence[jobs.Job], int], AsyncIterator[list[dict[str, Any]]]]
    # None: the round's jobs end in one autocommit statement.
    landed: Landed | None = None

    @property
    def source(self) -> str:
        """The kind's `loom.pg.backlog` source, its kind less `.publish`."""
        return self.kind.removesuffix(".publish")


@dataclass
class PublishRun:
    claimed: int = 0
    completed: int = 0
    # Jobs released for a retry.
    retried: int = 0


def budget_end() -> float:
    """When a delivery pass that starts now starts no more rounds: half a delivery lease
    on, on `_clock`."""
    return _clock() + settings.pg_delivery_lease_seconds / 2


async def run(publishers: Sequence[Publisher], *, until: float) -> PublishRun:
    """Rounds over `publishers` until none claims a job, ClickHouse refuses nothing, or the
    clock passes `until`. Nothing is claimed while the cell gate is shut, nor from an org
    `org_registry.work_refused` leaves out."""
    result = PublishRun()
    if not publishers:
        return result
    refused = await org_registry.work_refused()
    if refused is None:
        return result
    while _clock() < until:
        pass_context.check_stop()
        claimed = 0
        for publisher in publishers:
            if _clock() >= until:
                break
            batch = await _claim(publisher, refused)
            if not batch:
                continue
            claimed += len(batch)
            result.claimed += len(batch)
            if not await _publish(publisher, batch, result):
                return result
        if not claimed:
            break
    return result


async def _claim(publisher: Publisher, refused: Sequence[str]) -> list[jobs.Job]:
    """Up to a batch of the kind's due jobs, claimed again from the last org walked while
    the batch has room and the last claim took a job."""
    limit = settings.pg_delivery_batch_rows
    batch: list[jobs.Job] = []
    while len(batch) < limit:
        org, taken = await jobs.claim_spread(
            publisher.kind,
            limit=limit - len(batch),
            lease_s=settings.pg_delivery_lease_seconds,
            after=_after.get(publisher.kind),
            refused=refused,
        )
        if org is not None:
            _after[publisher.kind] = org
        if not taken:
            break
        batch += taken
    return batch


async def _publish(publisher: Publisher, batch: list[jobs.Job], result: PublishRun) -> bool:
    """Send the batch's rows and end its jobs; False when ClickHouse refused nothing."""
    try:
        with pg_lease.leased(min(job.deadline for job in batch)):
            picked = await _send(publisher, batch)
    except Exception as e:  # noqa: BLE001 — a failed send retries its jobs, never drops them
        error = error_summary(e)
        stops = await _refused_nothing(e)
        if stops:
            delays = [float(settings.pg_delivery_interval_seconds)] * len(batch)
        else:
            delays = [_backoff(job.attempts) for job in batch]
        log.warning("pg_delivery: %d %s jobs not sent: %s", len(batch), publisher.kind, error)
        result.retried += await jobs.fail_many(batch, error, delays)
        return not stops
    result.completed += len(await _complete(publisher, batch, picked))
    return True


async def publish_held(publisher: Publisher, held: Sequence[jobs.Job]) -> None:
    """A writer's own send of the jobs it enqueued held (`jobs.enqueue_held`), once their
    transaction committed: their rows under the earliest lease, then their completion. A
    send that fails or outlasts the lease raises PublicationPending: each job is due again
    once its lease ends, and the delivery pass publishes it. A completion that fails after
    the rows landed is left to the delivery pass too, which sends them again."""
    if not held:
        return
    try:
        with pg_lease.leased(min(job.deadline for job in held)):
            picked = await _send(publisher, held)
    except Exception as e:  # a committed write's send is then the delivery pass's
        raise pg_lease.PublicationPending.after(e) from e
    try:
        await _complete(publisher, held, picked)
    except Exception as e:  # noqa: BLE001 — the rows landed; the delivery pass ends the jobs
        log.warning(
            "%s: %d held jobs not completed: %s", publisher.kind, len(held), error_summary(e)
        )


async def _send(publisher: Publisher, batch: Sequence[jobs.Job]) -> list[Any]:
    """The rows of the batch's jobs in committed inserts; what the kind's `Landed.pick`
    gave for each row sent."""
    landed = publisher.landed
    picked: list[Any] = []
    async for rows in publisher.rows(batch, settings.pg_publish_insert_rows):
        if not rows:
            continue
        await insert(publisher.table, rows)
        if landed is not None:
            picked += [p for p in map(landed.pick, rows) if p is not None]
            await landed.sent(rows)
    return picked


async def _complete(
    publisher: Publisher, batch: Sequence[jobs.Job], picked: list[Any]
) -> list[jobs.Job]:
    """End the batch's jobs still held under their tokens; returns those it ended."""
    landed = publisher.landed
    if landed is None:
        return await jobs.complete_many(batch)
    async with pg.transaction() as conn:
        ended = await jobs.complete_many(batch, conn=conn)
        await landed.completed(conn, ended, picked)
    return ended


async def _refused_nothing(e: BaseException) -> bool:
    """ClickHouse refused nothing, or the send ran out of its lease before it reached
    ClickHouse: the same rows land later."""
    if isinstance(e, pg_lease.PublicationPending | ch.LateSendError):
        return True
    return await ch_errors.refused_nothing(e, probe=True)


def _backoff(attempts: int) -> float:
    """A refused job's wait: the delivery interval, doubled at each claim it has had."""
    return min(settings.pg_delivery_interval_seconds * 2.0 ** max(attempts - 1, 0), _MAX_BACKOFF_S)


async def insert(table: str, rows: list[dict[str, Any]]) -> None:
    """One committed insert of `rows` into a projection, split into blocks of at most 100
    partitions when the live table has a partition key."""
    if not rows:
        return
    partition = await _partition(table)
    client = ch.get_client()
    for block in ch_writes.partition_blocks(rows, partition):
        await client.insert(table, block, settings=ch_writes.committed_insert_settings())


async def _partition(table: str) -> ch_writes.Partition | None:
    if table not in _partitions:
        db, name = split_table(table)
        row = await ch.get_client().query_one(
            "SELECT partition_key FROM system.tables WHERE database = {db:String} "
            "AND name = {t:String}",
            params={"db": db, "t": name},
        )
        _partitions[table] = ch_writes.partition_of(str((row or {}).get("partition_key") or ""))
    return _partitions[table]


async def backlog(publisher: Publisher, cap: int) -> pg_pipeline.Backlog:
    """The kind's jobs not yet delivered, for the pipeline gauges and health; none is ever
    parked."""
    pending, oldest = await jobs.backlog(publisher.kind, cap)
    return pg_pipeline.backlog_from({"pending": pending, "parked": 0, "oldest": oldest}, cap)


def sweep(publisher: Publisher) -> pg_sweep.Sweep:
    """The retention worker's sweep of the kind's finished jobs, each kept while a run of
    it may still send (`jobs.sweep`)."""

    async def delete(limit: int, after: datetime | None) -> tuple[int, datetime | None]:
        return await jobs.sweep(publisher.kind, 0, limit=limit, after=after, states=_SWEPT)

    async def due_age(after: datetime | None) -> float:
        return await jobs.finished_age(publisher.kind, 0, after=after, states=_SWEPT)

    return pg_sweep.Sweep(f"swept_{publisher.source}_jobs", "jobs", delete, due_age)
