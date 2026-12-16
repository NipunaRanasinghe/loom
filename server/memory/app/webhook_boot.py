"""The one-time step `queue_carried:memory_webhook_outbox` of the first boot under the
Postgres authority (`boot.MODE_STEPS`, `server/core/mode_steps.py`).

Under the Postgres authority a webhook event is a job of kind `webhook`
(`server/memory/store/pg_webhook_jobs.py`). A deployment upgraded from 1.4, or moved from
the ClickHouse authority, holds its events in ClickHouse's loom.memory_webhook_outbox and
their attempts in loom.memory_webhook_attempts. The step copies the events of the last 3
days not delivered a page at a time in the outbox's key order, each at its event id and
time with its counted attempts and last HTTP status (`pg_webhook_jobs.carried_job`): a
delivered event holds nothing a pass sends again. An event 1.4 had POSTed and goes again
keeps its `webhook-id`, so its receiver drops the repeat.

Every page that read an event records its last key, so the step ends on a read that finds
none. A boot stopped after the clear then reads no event again: the clear's two deletes run
apart, and an event read again after its attempts were deleted would be copied as untried.

It leaves out an event in the scope of an erasure the ledger has not completed, and one
Postgres cannot store or whose id is not 32 hex digits, which it counts in the log. Its
clear then deletes every row of both ClickHouse tables, those it left out included.
"""

from __future__ import annotations

import logging
from datetime import timedelta
from typing import Any

from server.core import jobs, mode_steps
from server.core.datetimes import naive_utc_now
from server.erasure.domain.scopes import Unfinished
from server.memory.store import pg_webhook_jobs as pg_hooks
from server.memory.store import webhooks as store

log = logging.getLogger("loom.memory.webhook_boot")

# Events read a page: small rows, two ClickHouse reads and one Postgres insert each.
_PAGE = 1000  # not a setting: a one-time copy's page


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Step:
    since = naive_utc_now() - timedelta(days=store.KEEP_DAYS)

    async def page(cursor: list[str] | None) -> mode_steps.Page:
        after = None if cursor is None else mode_steps.key_of(cursor)
        rows = await store.carried_events(ch, after, _PAGE, since=since)
        carried: list[jobs.Carried] = []
        bad_ids = 0
        for row in rows:
            if row["status"] == "delivered":
                continue
            if unfinished.covers(row["org"], row["namespace"], row["user_id"], row["session_id"]):
                continue
            if pg_hooks.job_id(str(row["event_id"])) is None:
                bad_ids += 1
                continue
            carried.append(pg_hooks.carried_job(row))

        async def insert(conn: Any) -> int:
            copied = await jobs.copy(conn, carried)
            if bad_ids + copied.skipped:
                log.warning(
                    "webhook outbox copy: %d event(s) left out, an identity Postgres cannot "
                    "store or an id not 32 hex digits",
                    bad_ids + copied.skipped,
                )
            return copied.inserted

        last = mode_steps.cursor(store.carried_key(rows[-1])) if rows else None
        return mode_steps.Page(insert, last)

    async def clear() -> None:
        await store.clear_outbox(ch)

    return mode_steps.Step(page, clear)
