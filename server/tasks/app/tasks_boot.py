"""The first boot under the Postgres authority copies the live tasks of ClickHouse's
`loom.tasks` into Postgres's, then empties the lease KeeperMap `loom.task_leases`: the
one-time step `tasks_copied`, run in chunks by every booting process
(`mode_steps.run_split`).

The plan makes one chunk per (org, inbox), and 16 for an inbox of more than a million row
versions: ranges of task_id in ClickHouse's own order, which compares a UUID's second
64-bit half first. The cuts split the four bits after a uuid4's variant (`BOUNDS`); the
first chunk has no lower bound and the last none above, so every task id falls in one.
An org or inbox Postgres cannot store gets no chunk.

A chunk first reads the idempotency keys more than one live task of its inbox holds:
the task a create under the key answers with keeps it, and the others are copied with the
key blank, so no page breaks the key's unique index. Each page then takes the next
`PAGE` live tasks by task_id. The lease is the task row's own columns, which every
answered claim and heartbeat wrote, so the KeeperMap is never read; `escalated_at` comes
from the outcome's key, and `ended_at` is `updated_at` for an ended task. A page leaves
out, and the chunk's cursor counts:

- a task in the scope of an erasure the ledger has not completed: of its namespace or org,
  or a reminder or question that names its user under a spelling the directory ties to them,
  as the saga's `pg_tasks.delete` matches it;
- with `retention_ended_tasks_days` above 0, an ended task past it;
- a task whose namespace Postgres cannot store.

A question's `q_` columns are computed from its brief, as a create's are. Other text
Postgres cannot store (a NUL, a lone surrogate) becomes U+FFFD, and such a task's key is
blanked when its key or poster held it. Once every chunk has passed, the finish truncates
the KeeperMap and moves `loom.task_seq` above every version and event seq ClickHouse holds,
before the step's pass is recorded.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

from server.core import mode_steps, pg
from server.core.ch import sequential_reads
from server.core.datetimes import utc_now
from server.erasure.domain.scopes import Unfinished
from server.settings import settings
from server.tasks.app.common import _loads
from server.tasks.domain.questions import QUESTION_KIND, question_columns
from server.tasks.domain.reminders import REMINDER_KIND
from server.tasks.domain.states import TERMINAL
from server.tasks.store import pg_tasks, tasks_copy
from server.tasks.store.rows import TaskRow

log = logging.getLogger(__name__)

STEP = "tasks_copied"
# Tasks a page reads.
PAGE = 10_000
# Row versions above which an inbox is copied in 16 chunks.
SPLIT_ROWS = 1_000_000  # not a setting: the copy runs once, at the first boot
_CUTS = [f"00000000-0000-0000-{0x8000 + k * 0x0400:04x}-000000000000" for k in range(1, 16)]
# The 16 chunks' [lo, hi) task_id ranges, None for no bound.
BOUNDS: list[tuple[str | None, str | None]] = list(zip([None, *_CUTS], [*_CUTS, None], strict=True))
_TEXT = (
    "q_run_namespace",
    "q_run_id",
    "q_addressed_to",
    "kind",
    "reason",
    "blocked_on",
    "title",
    "brief",
    "from_agent",
    "from_subject",
    "origin",
    "idempotency_key",
    "owner",
    "outcome",
    "last_actor",
)


def mode_step(ch: Any, unfinished: Unfinished) -> mode_steps.Split:
    """The step's plan, chunk pages and finish over the ClickHouse client `ch`."""
    from server.erasure.app.saga_steps import names_the_users

    keepers: dict[tuple[str, str], dict[tuple[str, str], str]] = {}
    # Per org, whether a task names a user of an unfinished user erasure.
    erased: dict[str, Callable[[TaskRow], bool]] = {}

    async def plan() -> list[dict[str, Any]]:
        chunks = []
        unstorable = 0
        for row in await tasks_copy.inbox_sizes(ch):
            org, inbox = str(row["org"]), str(row["inbox"])
            if pg.unstorable([org, inbox]):
                unstorable += 1
                continue
            ranges = BOUNDS if int(row["n"]) > SPLIT_ROWS else [(None, None)]
            chunks += [
                {"org": org, "inbox": inbox, "lo": lo, "hi": hi, "last": None} for lo, hi in ranges
            ]
        if unstorable:
            log.warning(
                "%s: %d inboxes not copied: their org or name holds text Postgres cannot store",
                STEP,
                unstorable,
            )
        return chunks

    async def page(cursor: dict[str, Any]) -> mode_steps.Page:
        org, inbox = cursor["org"], cursor["inbox"]
        if (org, inbox) not in keepers:
            keepers[org, inbox] = await tasks_copy.duplicate_keys(ch, org, inbox)
        if org not in erased:
            erased[org] = await names_the_users(org, [u for o, u in unfinished.users if o == org])
        rows = await tasks_copy.page(
            ch, org, inbox, lo=cursor["lo"], hi=cursor["hi"], after=cursor["last"], limit=PAGE
        )
        if not rows:
            _log_left_out(cursor)
            return mode_steps.Page(None, None)
        counts = {k: int(cursor.get(k) or 0) for k in ("erased", "expired", "unstorable")}
        kept = _kept(rows, keepers[org, inbox], unfinished, erased[org], counts)

        async def insert(conn: Any) -> int:
            return await pg_tasks.copy(conn, kept)

        return mode_steps.Page(insert, {**cursor, **counts, "last": str(rows[-1]["task_id"])})

    async def clear() -> None:
        await tasks_copy.truncate_task_leases(ch)
        # run_split reads the plan and the pages sequentially, but not the clear.
        with sequential_reads():
            high = await tasks_copy.highest_stamp(ch)
        await pg_tasks.raise_seq(high)

    return mode_steps.Split(plan, page, clear)


def _kept(
    rows: list[TaskRow],
    keepers: dict[tuple[str, str], str],
    unfinished: Unfinished,
    erased: Callable[[TaskRow], bool],
    counts: dict[str, int],
) -> list[dict[str, Any]]:
    """The rows of a page as the copy writes them; those left out are added to `counts`.
    `erased`: whether a reminder or question names a user of an unfinished erasure."""
    days = settings.retention_ended_tasks_days
    expired_before = utc_now().replace(tzinfo=None) - timedelta(days=days)
    kept = []
    for row in rows:
        org, namespace = str(row["org"]), str(row["namespace"])
        names_people = row["kind"] in (REMINDER_KIND, QUESTION_KIND)
        if unfinished.covers(org, namespace, "-") or (names_people and erased(row)):
            counts["erased"] += 1
        elif days > 0 and row["status"] in TERMINAL and row["updated_at"] < expired_before:
            counts["expired"] += 1
        elif pg.unstorable(namespace):
            counts["unstorable"] += 1
        else:
            kept.append(_copied(row, keepers))
    return kept


def _copied(row: TaskRow, keepers: dict[tuple[str, str], str]) -> dict[str, Any]:
    task: dict[str, Any] = {**row, **question_columns(row["kind"], row["brief"])}
    task_id = str(row["task_id"])
    key = (str(row["from_subject"]), str(row["idempotency_key"]))
    replaced = [c for c in _TEXT if pg.unstorable(task.get(c))]
    for c in replaced:
        task[c] = _storable(str(task[c]))
    if replaced:
        log.warning("%s: task %s: %s held text Postgres cannot store", STEP, task_id, replaced)
    if key in keepers and keepers[key] != task_id:
        task["idempotency_key"] = ""
    if {"from_subject", "idempotency_key"} & set(replaced):
        task["idempotency_key"] = ""
    task["escalated_at"] = _escalated_at(row)
    task["ended_at"] = row["updated_at"] if row["status"] in TERMINAL else None
    return task


def _storable(text: str) -> str:
    """`text` with each NUL and lone surrogate replaced by U+FFFD."""
    return "".join("�" if c == "\x00" or "\ud800" <= c <= "\udfff" else c for c in text)


def _escalated_at(row: TaskRow) -> datetime | None:
    outcome = _loads(row.get("outcome"), {})
    when = outcome.get("escalated_at") if isinstance(outcome, dict) else None
    try:
        return datetime.fromisoformat(when) if isinstance(when, str) else None
    except ValueError:
        return None


def _log_left_out(cursor: dict[str, Any]) -> None:
    counts = {k: int(cursor.get(k) or 0) for k in ("erased", "expired", "unstorable")}
    if any(counts.values()):
        log.warning(
            "%s: inbox %r of org %r: %d tasks not copied: %d in the scope of an erasure not "
            "completed, %d ended before retention_ended_tasks_days, %d of a namespace "
            "Postgres cannot store",
            STEP,
            cursor["inbox"],
            cursor["org"],
            sum(counts.values()),
            counts["erased"],
            counts["expired"],
            counts["unstorable"],
        )
