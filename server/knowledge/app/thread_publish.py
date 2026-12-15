"""The rows a round of `conversation_threads.publish` jobs sends to the Postgres thread
heads' projection, ClickHouse's `loom.conversation_threads`, through the delivery pass's
publish loop (`server.workers.pg_publish_jobs`). Why a job sends what it does:
docs/architecture/storage-layout.md, "Other heads".
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Any

from server.core import jobs, pg
from server.core.datetimes import to_naive_utc
from server.knowledge.domain.conversations import THREAD_PUBLISH_KIND
from server.knowledge.store import pg_threads

KIND = THREAD_PUBLISH_KIND
# The projection the publish jobs fill.
PROJECTION = "loom.conversation_threads"


def _user(job: jobs.Job) -> str:
    """The user the job names: the head's at its commit, '-' for none."""
    return next(iter(job.payload.get("users") or {}), "-")


def _key(job: jobs.Job) -> tuple[str, str, str]:
    return job.org, job.namespace, job.payload["thread_id"]


def _removal(job: jobs.Job) -> dict[str, Any]:
    """An expired head's removal version: no title, metadata or run, at the version its
    job carries."""
    gone = job.payload["gone"]
    return {
        "org": job.org,
        "namespace": job.namespace,
        "agent": gone["agent"],
        "thread_id": job.payload["thread_id"],
        "title": "",
        "metadata": "{}",
        "run_id": "-",
        "user_id": _user(job),
        "created_at": to_naive_utc(datetime.fromisoformat(gone["created_at"])),
        "updated_at": to_naive_utc(datetime.fromisoformat(gone["at"])),
        "tombstoned_at": None,
    }


def head_row(head: pg_threads.Head) -> dict[str, Any]:
    """The projection's row of a head as Postgres holds it."""
    return {
        "org": head.org,
        "namespace": head.namespace,
        "agent": head.agent,
        "thread_id": head.thread_id,
        "title": head.title,
        "metadata": head.metadata,
        "run_id": head.run_id,
        "user_id": head.user_id,
        "created_at": to_naive_utc(head.created_at),
        "updated_at": to_naive_utc(head.updated_at),
        "tombstoned_at": None,
    }


async def publish_rows(batch: Sequence[jobs.Job], page: int) -> AsyncIterator[list[dict[str, Any]]]:
    """The rows of the jobs, `page` jobs at a time, at most one per job: a head as Postgres
    holds it now, read durably, while it is projected and has the user its job names; a
    removal from its job alone."""
    for start in range(0, len(batch), page):
        part = batch[start : start + page]
        keys = [_key(job) for job in part if "gone" not in job.payload]
        heads: dict[tuple[str, str, str], pg_threads.Head] = {}
        if keys:
            async with pg.durable_transaction() as conn:
                heads = await pg_threads.fetch_heads(keys, conn=conn)
        rows = []
        for job in part:
            if "gone" in job.payload:
                rows.append(_removal(job))
                continue
            head = heads.get(_key(job))
            # An unprojected head is a later one, created after the job's head went.
            if head is not None and head.projected and head.user_id == _user(job):
                rows.append(head_row(head))
        if rows:
            yield rows
