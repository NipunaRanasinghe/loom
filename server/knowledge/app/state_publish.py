"""The publication of conversation message heads (`pg_conversation_states`) to their
ClickHouse projection, through the delivery pass's publish loop
(`server.workers.pg_publish_jobs`) or by the writer itself (`send`). The rules:
docs/architecture/storage-layout.md, "Conversation state".

A job names one thread and one saver, and sends each of its keys' heads while the head
still names that saver: a head a later write gave to another user is sent by that write's
job, which the other user's erasure fences.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Collection, Sequence
from contextlib import asynccontextmanager
from typing import Any

from server.core import jobs, pg
from server.core.ch import sequential_reads
from server.core.datetimes import to_naive_utc, to_naive_utc_second
from server.knowledge.domain.conversations import STATE_PUBLISH_KIND
from server.knowledge.store import pg_conversation_states as states
from server.settings import settings
from server.workers import pg_publish_jobs

KIND = STATE_PUBLISH_KIND
# The projection the publish jobs fill.
PROJECTION = "loom.conversation_states"


def _saver(job: jobs.Job) -> str:
    """The saver the job names; '-' for none."""
    return next(iter(job.payload.get("users") or {}), "-")


def _keys(job: jobs.Job) -> list[tuple[str, str, states.Key]]:
    thread_id = job.payload["thread_id"]
    return [(job.org, job.namespace, (thread_id, a, m)) for a, m in job.payload["keys"]]


def head_row(head: states.Head) -> dict[str, Any]:
    """The projection's row of a head as Postgres holds it."""
    return {
        "org": head.org,
        "namespace": head.namespace,
        "thread_id": head.thread_id,
        "agent": head.agent,
        "msg_id": head.msg_id,
        "user_id": head.user_id,
        "is_saved": head.is_saved,
        "saved_at": to_naive_utc(head.saved_at),
        "tombstoned_at": None
        if head.tombstoned_at is None
        else to_naive_utc_second(head.tombstoned_at),
        "summary_msg_id": head.summary_msg_id,
        "released": head.released,
        "ts": to_naive_utc(head.ts),
        "version": head.version,
    }


async def publish_rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
    """The rows of the jobs' keys, `page` keys at a time, a job's keys split across pages
    as they come: each head as Postgres holds it now, read durably, while it names the
    job's saver. A key with no head sends nothing."""
    wanted = [(key, _saver(job)) for job in batch for key in _keys(job)]
    for start in range(0, len(wanted), page):
        part = wanted[start : start + page]
        async with pg.durable_transaction() as conn:
            heads = await states.read_by_keys([key for key, _ in part], conn=conn)
        rows = []
        for key, saver in part:
            head = heads.get(key)
            if head is not None and head.saver == saver:
                rows.append(head_row(head))
        if rows:
            yield rows


async def _landed(rows: list[dict[str, Any]]) -> list[states.Sent]:
    """Mark the rows' namespaces for read-your-writes; returns the unclaimed tombstones
    among them that hold no release, each at its version, whose heads leave once their
    jobs end."""
    await states.mark({(r["org"], r["namespace"]) for r in rows})
    return [
        (r["org"], r["namespace"], r["thread_id"], r["agent"], r["msg_id"], int(r["version"]))
        for r in rows
        if r["tombstoned_at"] is not None and r["user_id"] == "-" and not r["released"]
    ]


async def _ended(conn: Any, ended: list[jobs.Job], tombstones: list[states.Sent]) -> None:
    """Delete the heads of the tombstones the ended jobs sent. A job whose token moved left
    its keys' heads to whoever holds it now."""
    named = {k for job in ended for k in _keys(job)}
    await states.delete_landed(conn, [t for t in tombstones if (t[0], t[1], t[2:5]) in named])


PUBLISHER = pg_publish_jobs.Publisher(
    KIND,
    PROJECTION,
    publish_rows,
    landed=pg_publish_jobs.Landed[states.Sent](_landed, _ended),
)


async def send(held: Sequence[jobs.Job]) -> None:
    """The writer's send of the publications it enqueued held, once its transaction
    committed; PublicationPending when they did not land in time, and the delivery pass
    publishes them."""
    await pg_publish_jobs.publish_held(PUBLISHER, held)


@asynccontextmanager
async def conversation_reads(org: str, namespaces: Collection[str]) -> AsyncIterator[None]:
    """The block's ClickHouse reads of the projection, read sequentially when a
    publication landed in one of `namespaces` within the read-your-writes window (and the
    second a mark may skip), or when the probe fails: one probe of
    `loom.conversation_marks`. Without the Postgres authority, or with a window of 0, the
    block reads as it would."""
    window = float(settings.ch_read_your_writes_window_s)
    if not pg.enabled() or window <= 0:
        yield
        return
    try:
        recent = await states.marked_within(org, namespaces, window + 1)
    except Exception:  # noqa: BLE001 — a failed probe reads sequentially, never stale
        recent = True
    with sequential_reads() if recent else contextlib.nullcontext():
        yield
