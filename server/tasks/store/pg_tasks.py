"""Under the Postgres authority, the task inbox's tasks: `loom.tasks`, one row per task
keyed by (org, task_id) with its lease in its own columns (owner, fence, lease_until),
and `loom.task_counts`, the tasks per (inbox, namespace, status, blocked_on) that the
table's statement triggers keep (Postgres migration 075_tasks.sql). ClickHouse-only keeps
the ReplacingMergeTree `loom.tasks` and the KeeperMap `loom.task_leases`
(`server/tasks/store/repo.py`).

Each write is one statement guarded on what its handler read, so of two concurrent writes
the later one changes nothing and its handler reads the task again: a claim on the todo
status and the fence, a heartbeat and the owner's writes on in_progress, the fence and the
owner, every other transition on the version. Every row a write changes takes a new
version from `loom.task_stamp()`, which is also its event's seq, inside a `writing()`
transaction: its lock waits are bounded, and one whose oldest stamp is older than
STAMP_AGE_S at its commit rolls back with a 503, since a cursor serves events from
LAG_SECONDS on. A commit that becomes visible past LAG_SECONDS after a stamp anyway (a
slow standby acknowledgement) is logged and counted, as an event a cursor may have passed.

Lists and counts read bounded index ranges whatever the inbox's history: a list walks one
range per status (or per counted (status, blocked_on) group, newest first), each stopping
at its limit, and task.counts sums `loom.task_counts` with one probe per group for its
oldest task. Text Postgres cannot store answers 422 naming its column, before the write's
statement (`pg.refuse_unstorable`); a read or a write guard that holds such text matches
nothing, and its statement is not sent.
"""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, NamedTuple, cast, get_args
from uuid import UUID

from server.core import org_registry, pg
from server.observability import metrics
from server.tasks.domain.cursors import LAG_SECONDS
from server.tasks.domain.questions import QUESTION_COLUMNS, question_columns
from server.tasks.domain.states import TERMINAL, TaskStatus
from server.tasks.store.rows import (
    TASK_FIELDS,
    InboxCountRow,
    OpenCountRow,
    OpenQuestionRow,
    QuestionCountRow,
    TaskRow,
    TaskWaitRow,
    is_uuid,
)

log = logging.getLogger(__name__)

# Seam for the tests: the clock a stamp's age is measured on.
_clock = time.monotonic

STATUSES: tuple[str, ...] = get_args(TaskStatus)
# A removal deletes the row, so no column marks one.
COLUMNS = tuple(c for c in TASK_FIELDS if c != "is_deleted")
_TIMES = ("not_before", "resume_at", "deadline", "lease_until", "created_at", "updated_at")
# The columns a transition may set; the key and the stamp are the store's.
_SETTABLE = frozenset(COLUMNS) - {"org", "task_id", "created_at", "updated_at", "version"}
# A write whose oldest stamp is older than this at its commit rolls back.
STAMP_AGE_S = LAG_SECONDS - 1
# Rows a sweep batch moves in one transaction.
# not a setting: what one transaction's UPDATE and its events' insert are sized for
BATCH = 1000
# How often a transaction that deadlocked is run again before its 503.
DEADLOCK_RETRIES = 3  # not a setting: the caller's resend after the 503 is the next try

_COLS = ", ".join(COLUMNS)
_T_COLS = ", ".join(f"t.{c}" for c in COLUMNS)
# A list reads the question columns too, which a caller may name in `fields`.
_LISTED = ", ".join([*COLUMNS, *QUESTION_COLUMNS])
# Each written row with how far its stamp is behind the database clock, in microseconds.
_RETURNING = (
    f"RETURNING {_T_COLS}, "
    "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint - t.version AS stamp_lag_us"
)
# ClickHouse's DateTime holds seconds, and the rows go there as events.
_SECOND = "date_trunc('second', clock_timestamp())"
_STAMP = f"version = loom.task_stamp(), updated_at = {_SECOND}"
_TERMINAL_SQL = "(" + ", ".join(f"'{s}'" for s in sorted(TERMINAL)) + ")"


def _second(value: datetime | None) -> datetime | None:
    """A datetime as Postgres stores it here: aware UTC at the second. A naive value is
    UTC, as the handlers write ClickHouse's."""
    if value is None:
        return None
    aware = value if value.tzinfo else value.replace(tzinfo=UTC)
    return aware.astimezone(UTC).replace(microsecond=0)


def _bind(column: str, value: Any) -> Any:
    if column in _TIMES:
        return _second(value)
    if column == "parent_task_id":
        return None if value in (None, "") else str(value)
    return value


def _naive(value: datetime) -> datetime:
    return value.astimezone(UTC).replace(tzinfo=None)


def _stored(values: Sequence[str]) -> list[str]:
    """`values` without the text Postgres cannot store, which no stored row holds."""
    return [v for v in values if not pg.unstorable(v)]


def _task(record: Mapping[str, Any], questions: Sequence[str] = ()) -> TaskRow:
    """A row as ClickHouse-only reads it: naive UTC times, UUID ids, and is_deleted, with
    the question columns named in `questions`."""
    row = {c: record[c] for c in [*COLUMNS, *questions] if c in record}
    for c in _TIMES:
        if row.get(c) is not None:
            row[c] = _naive(row[c])
    for c in ("task_id", "parent_task_id"):
        if row.get(c) is not None:
            row[c] = UUID(str(row[c]))
    row["is_deleted"] = 0
    return cast(TaskRow, row)


# ------------------------------------------------------------------ write transactions


@dataclass(frozen=True)
class _Stamp:
    org: str
    inbox: str
    task_id: str
    seq: int
    # How far the stamp was behind the database clock when its statement returned, and
    # the monotonic time then.
    lag_s: float
    returned: float


class Write:
    """A task write's transaction: its connection, and the stamps its statements drew."""

    def __init__(self, conn: Any) -> None:
        self.conn = conn
        self.stamps: list[_Stamp] = []

    async def rows(self, sql: str, *args: Any) -> list[TaskRow]:
        """Run a statement that writes task rows and RETURNs them with their stamps."""
        records = await self.conn.fetch(sql, *args)
        returned = _clock()
        out = []
        for record in records:
            task = _task(record)
            self.stamps.append(
                _Stamp(
                    task["org"],
                    task["inbox"],
                    str(task["task_id"]),
                    int(task["version"]),
                    int(record["stamp_lag_us"]) / 1_000_000,
                    returned,
                )
            )
            out.append(task)
        return out

    def oldest(self, now: float) -> float:
        """The age of the oldest stamp at `now`; 0 for none."""
        return max((s.lag_s + now - s.returned for s in self.stamps), default=0.0)


@asynccontextmanager
async def writing() -> AsyncIterator[Write]:
    """A task write's transaction. Its lock waits end at `pg_commit_lock_timeout_ms`, and
    it rolls back with a 503 when its oldest stamp is older than STAMP_AGE_S before the
    commit: past LAG_SECONDS a cursor may already serve later events."""
    async with pg.transaction() as conn:
        await pg.bound_lock_waits(conn)
        w = Write(conn)
        yield w
        if w.oldest(_clock()) > STAMP_AGE_S:
            raise pg.PostgresUnavailableError("a task write took too long to commit; retry")
    _count_late(w, _clock())


def _count_late(w: Write, now: float) -> None:
    """The commit's residual window: a stamp whose commit returned past LAG_SECONDS after
    it may be behind a cursor that passed its seq through a later event."""
    for s in w.stamps:
        age = s.lag_s + now - s.returned
        if age > LAG_SECONDS:
            log.warning(
                "a task event became visible %.1f s after its stamp; a cursor may have passed "
                "it: org=%s inbox=%s task=%s seq=%d",
                age,
                s.org,
                s.inbox,
                s.task_id,
                s.seq,
            )
            metrics.record_task_event_late_commit()


def _deadlocked(e: BaseException) -> bool:
    return getattr(e.__cause__, "sqlstate", None) == "40P01"


async def retry_deadlocks[T](attempt: Callable[[], Awaitable[T]]) -> T:
    """Run a transaction of several task statements, again after Postgres ended it for a
    deadlock, up to DEADLOCK_RETRIES times; the last error is raised (503)."""
    for _ in range(DEADLOCK_RETRIES):
        try:
            return await attempt()
        except pg.PostgresUnavailableError as e:
            if not _deadlocked(e):
                raise
            log.info("a task transaction deadlocked; running it again")
    return await attempt()


# ------------------------------------------------------------------ reads


async def fetch_task(org: str, task_id: str, *, inbox: str = "") -> TaskRow | None:
    """By the primary key; with `inbox`, a task of another inbox is not found."""
    if not is_uuid(task_id) or pg.unstorable(org):
        return None
    row = await pg.fetchrow(
        f"SELECT {_COLS} FROM loom.tasks WHERE org = $1 AND task_id = $2", org, str(task_id)
    )
    if row is None or (inbox and row["inbox"] != inbox):
        return None
    return _task(row)


async def fetch_task_by_key(org: str, inbox: str, subject: str, key: str) -> TaskRow | None:
    """The task `subject` posted into `inbox` under `key`: at most one (tasks_key)."""
    if not key or pg.unstorable((org, inbox, subject, key)):
        return None
    row = await pg.fetchrow(
        f"SELECT {_COLS} FROM loom.tasks WHERE org = $1 AND inbox = $2 AND from_subject = $3 "
        "AND idempotency_key = $4 AND idempotency_key <> ''",
        org,
        inbox,
        subject,
        key,
    )
    return None if row is None else _task(row)


class _Args:
    """Positional parameters, numbered as they are added."""

    def __init__(self, *first: Any) -> None:
        self.values = list(first)

    def add(self, value: Any) -> str:
        self.values.append(value)
        return f"${len(self.values)}"


def _project(records: Sequence[Mapping[str, Any]], fields: list[str] | None) -> list[TaskRow]:
    """The listed rows with the columns a caller asked for, the identity columns always
    among them; a question column only when asked for, as ClickHouse-only lists them."""
    if not fields:
        return [_task(r) for r in records]
    asked = [c for c in QUESTION_COLUMNS if c in fields]
    keep = {*fields, "org", "inbox", "task_id", "status", "version"}
    return [cast(TaskRow, {k: v for k, v in _task(r, asked).items() if k in keep}) for r in records]


def _per_status(statuses: str, where: str, order: str, outer: str, lim: str) -> str:
    """One walk of the index per status of `statuses` (an array parameter), each stopping
    at `lim`, merged in the list's order."""
    return (
        f"SELECT t.* FROM unnest({statuses}::text[]) AS s(status) "
        f"CROSS JOIN LATERAL (SELECT {_LISTED} FROM loom.tasks WHERE {where} "
        f"AND status = s.status ORDER BY {order} LIMIT {lim}) t "
        f"ORDER BY {outer} LIMIT {lim}"
    )


def _walk_filters(
    args: _Args,
    namespace: str | None,
    kinds: list[str],
    exclude_kinds: list[str],
    owner: str | None,
    for_me: Sequence[str] | None,
) -> list[str]:
    """The list's filters applied in the walk; `for_me` keeps the questions addressed to
    no one or to one of its spellings."""
    walk = []
    if namespace:
        walk.append(f"namespace = {args.add(namespace)}")
    if kinds:
        walk.append(f"kind = ANY({args.add(kinds)}::text[])")
    if exclude_kinds:
        walk.append(f"kind <> ALL({args.add(exclude_kinds)}::text[])")
    if owner:
        walk.append(f"owner = {args.add(owner)}")
    if for_me is not None:
        mine = args.add(_stored(for_me))
        walk.append(
            f"(kind <> 'question' OR q_addressed_to = '' OR q_addressed_to = ANY({mine}::text[]))"
        )
    return walk


async def list_tasks(
    org: str,
    *,
    inbox: str | None = None,
    namespace: str | None = None,
    statuses: list[str] | None = None,
    kinds: list[str] | None = None,
    exclude_kinds: list[str] | None = None,
    posted_by: str | None = None,
    from_subject: str | None = None,
    owner: str | None = None,
    limit: int = 100,
    fields: list[str] | None = None,
    newest_first: bool = False,
    for_me: Sequence[str] | None = None,
) -> list[TaskRow]:
    """`repo.list_tasks` under the Postgres authority, over an inbox or a poster.

    An inbox list walks tasks_queue once per listed status (all nine when none is named)
    or, newest first, tasks_age once per (status, blocked_on) group task_counts holds,
    each walk stopping at `limit`. `posted_by` walks tasks_inbox_subject and
    tasks_inbox_agent, one arm each, and `from_subject` with an inbox the first alone:
    those cost the poster's tasks in the inbox at most. Without an inbox, `from_subject`
    walks tasks_poster per status; newest first it sorts the poster's tasks of the
    listed statuses. The other filters (namespace, kinds, owner, `for_me`) are applied in
    the walk."""
    wanted = list(statuses) if statuses else list(STATUSES)
    kept = _stored(kinds or [])
    exclude = _stored(exclude_kinds or [])
    if (kinds and not kept) or pg.unstorable(
        (org, inbox, namespace, posted_by, from_subject, owner)
    ):
        return []  # no stored task holds such text
    args = _Args(org)
    walk = _walk_filters(args, namespace, kept, exclude, owner, for_me)
    lim = args.add(int(limit))
    order = "created_at DESC, task_id" if newest_first else "priority, created_at, task_id"
    outer = (
        "t.created_at DESC, t.task_id" if newest_first else "t.priority, t.created_at, t.task_id"
    )
    if inbox:
        base = f"org = $1 AND inbox = {args.add(inbox)}"
        poster = posted_by or from_subject
        if poster:
            if posted_by and from_subject:
                walk.append(f"from_subject = {args.add(from_subject)}")
            if statuses:
                walk.append(f"status = ANY({args.add(wanted)}::text[])")
            by = args.add(poster)
            arms = [f"from_subject = {by}"] + ([f"from_agent = {by}"] if posted_by else [])
            sql = " UNION ".join(
                f"(SELECT {_LISTED} FROM loom.tasks WHERE {' AND '.join([base, arm, *walk])} "
                f"ORDER BY {order} LIMIT {lim})"
                for arm in arms
            )
            sql = f"SELECT * FROM ({sql}) t ORDER BY {outer} LIMIT {lim}"
        elif newest_first:
            group = " AND ".join([base, "status = g.status", "blocked_on = g.blocked_on", *walk])
            sql = (
                "WITH g AS (SELECT status, blocked_on FROM loom.task_counts "
                f"WHERE {base} AND status = ANY({args.add(wanted)}::text[]) "
                "GROUP BY status, blocked_on HAVING sum(n) > 0) "
                f"SELECT t.* FROM g CROSS JOIN LATERAL (SELECT {_LISTED} FROM loom.tasks "
                f"WHERE {group} ORDER BY {order} LIMIT {lim}) t ORDER BY {outer} LIMIT {lim}"
            )
        else:
            sql = _per_status(args.add(wanted), " AND ".join([base, *walk]), order, outer, lim)
    elif from_subject:
        subject = args.add(from_subject)
        # tasks_poster leads with lower(from_subject); the exact match keeps the case.
        base = (
            f"org = $1 AND lower(from_subject) = lower({subject}::text) "
            f"AND from_subject = {subject}"
        )
        if newest_first:
            walk.append(f"status = ANY({args.add(wanted)}::text[])")
            where = " AND ".join([base, *walk])
            sql = f"SELECT {_LISTED} FROM loom.tasks WHERE {where} ORDER BY {order} LIMIT {lim}"
        else:
            sql = _per_status(args.add(wanted), " AND ".join([base, *walk]), order, outer, lim)
    else:
        raise ValueError("a task list names an inbox or a poster subject")
    return _project(await pg.fetch(sql, *args.values), fields)


async def inbox_counts(
    org: str,
    *,
    namespace: str | None = None,
    inbox: str | None = None,
    me: Sequence[str] = (),
) -> list[InboxCountRow]:
    """Tasks per (inbox, status, blocked_on, for_me) and each group's oldest, as
    ClickHouse-only's GROUP BY returns them: task_counts summed, the groups above 0 alone,
    less the open questions addressed to a person not among `me`, which get a row of their
    own (`for_me` 0) read through tasks_addressed_inbox or tasks_addressed_namespace. Each
    group's oldest is one backward probe of tasks_age that steps over the open questions
    split off, and none is sent for a group they fill. One statement, so the two counts are
    of one snapshot."""
    if pg.unstorable((org, namespace, inbox)):
        return []
    args = _Args(org)
    where = ["org = $1"]
    # Each group's oldest task, through tasks_age: of the namespace when one is named,
    # as an inbox may hold another namespace's tasks.
    probe = [
        "t.org = $1",
        "t.inbox = g.inbox",
        "t.status = g.status",
        "t.blocked_on = g.blocked_on",
        "g.n > coalesce(o.n, 0)",
    ]
    if inbox:
        where.append(f"inbox = {args.add(inbox)}")
    if namespace:
        name = args.add(namespace)
        where.append(f"namespace = {name}")
        probe.append(f"t.namespace = {name}")
    mine = args.add(_stored(me))
    probe.append(
        f"(t.kind <> 'question' OR t.status <> 'blocked' OR t.q_addressed_to = '' "
        f"OR t.q_addressed_to = ANY({mine}))"
    )
    filters = " AND ".join(where)
    rows = await pg.fetch(
        "WITH g AS (SELECT inbox, status, blocked_on, sum(n)::bigint AS n FROM loom.task_counts "
        f"WHERE {filters} GROUP BY inbox, status, blocked_on HAVING sum(n) > 0), "
        "o AS (SELECT inbox, status, blocked_on, count(*) AS n, min(created_at) AS oldest "
        f"FROM loom.tasks WHERE {filters} AND kind = 'question' AND status = 'blocked' "
        f"AND q_addressed_to <> '' AND q_addressed_to <> ALL({mine}::text[]) "
        "GROUP BY inbox, status, blocked_on) "
        "SELECT g.inbox, g.status, g.blocked_on, g.n - coalesce(o.n, 0) AS n, "
        "m.created_at AS oldest, o.n AS others, o.oldest AS others_oldest "
        "FROM g LEFT JOIN o USING (inbox, status, blocked_on) "
        f"LEFT JOIN LATERAL (SELECT t.created_at FROM loom.tasks t WHERE {' AND '.join(probe)} "
        "ORDER BY t.created_at LIMIT 1) m ON true ORDER BY g.inbox, g.status, g.blocked_on",
        *args.values,
    )
    counts = []
    for r in rows:
        # A group with no task of `me` has no oldest and no row of its own.
        if r["n"] > 0 and r["oldest"] is not None:
            counts.append(_inbox_count(r, 1, r["n"], r["oldest"]))
        if r["others"]:
            counts.append(_inbox_count(r, 0, r["others"], r["others_oldest"]))
    return counts


def _inbox_count(group: Mapping[str, Any], for_me: int, n: int, oldest: datetime) -> InboxCountRow:
    return InboxCountRow(
        inbox=str(group["inbox"]),
        status=str(group["status"]),
        blocked_on=str(group["blocked_on"]),
        for_me=for_me,
        n=int(n),
        oldest=_naive(oldest),
    )


async def triage_waiting(org: str, inbox: str) -> int:
    """The inbox's tasks in triage, for an empty pull's note."""
    if pg.unstorable((org, inbox)):
        return 0
    n = await pg.fetchval(
        "SELECT coalesce(sum(n), 0) FROM loom.task_counts "
        "WHERE org = $1 AND inbox = $2 AND status = 'triage'",
        org,
        inbox,
    )
    return max(int(n or 0), 0)


# ------------------------------------------------------------------ writes

# A new row's columns, a question's `q_` columns among them (Postgres migration
# 089_task_questions.sql): written from its brief, never changed after.
_INSERTED = [*(c for c in COLUMNS if c not in ("version", "updated_at")), *QUESTION_COLUMNS]
_CREATE = (
    f"INSERT INTO loom.tasks AS t ({', '.join(_INSERTED)}, version, updated_at, ended_at) "
    f"VALUES ({', '.join(f'${n}' for n in range(1, len(_INSERTED) + 1))}, "
    f"loom.task_stamp(), {_SECOND}, "
    f"CASE WHEN ${_INSERTED.index('status') + 1}::text IN {_TERMINAL_SQL} THEN {_SECOND} END) "
    "ON CONFLICT (org, inbox, from_subject, idempotency_key) WHERE idempotency_key <> '' "
    f"DO NOTHING {_RETURNING}"
)

# The claim's changes, shared by a claim and a pull: the owner ($3), the lease's seconds
# ($4) and the actor ($5).
_CLAIMED = (
    "status = 'in_progress', owner = $3, fence = t.fence + 1, attempt = t.attempt + 1, "
    f"lease_until = {_SECOND} + make_interval(secs => $4), reason = '', blocked_on = '', "
    f"last_actor = $5, {_STAMP}"
)
_CLAIM = (
    f"UPDATE loom.tasks t SET {_CLAIMED} WHERE t.org = $1 AND t.task_id = $2 "
    "AND t.status = 'todo' AND t.fence = $6 AND (t.not_before IS NULL OR t.not_before <= now()) "
    f"{_RETURNING}"
)
# A pull and the resume sweep lock their batch in a MATERIALIZED CTE, so it runs once. As a
# subquery in UPDATE ... FROM it can be the inner side of a nested loop (on a table with no
# statistics yet), run again for each row, and lock and update past its LIMIT.
_PULL = (
    "WITH c AS MATERIALIZED (SELECT org, task_id FROM loom.tasks "
    "WHERE org = $1 AND inbox = $2 AND status = 'todo' "
    "AND (not_before IS NULL OR not_before <= now()) "
    "AND ($7::text[] IS NULL OR kind = ANY($7::text[])) "
    "AND ($8::text[] IS NULL OR kind <> ALL($8::text[])) "
    "ORDER BY priority, created_at, task_id LIMIT $6 FOR UPDATE SKIP LOCKED) "
    f"UPDATE loom.tasks t SET {_CLAIMED} FROM c "
    f"WHERE t.org = c.org AND t.task_id = c.task_id AND t.status = 'todo' {_RETURNING}"
)
# What _load_owned checks on the row it read, in the statement: in progress, at the fence
# ($3), and the caller's agent ($4) the owner unless it is '-'.
_OWNED = (
    "t.org = $1 AND t.task_id = $2 AND t.status = 'in_progress' AND t.fence = $3 "
    "AND ($4::text = '-' OR t.owner IN ('', $4::text))"
)
_HEARTBEAT = (
    f"UPDATE loom.tasks t SET lease_until = {_SECOND} + make_interval(secs => $5), "
    f"last_actor = $6, {_STAMP} WHERE {_OWNED} {_RETURNING}"
)


async def create(w: Write, row: Mapping[str, Any]) -> TaskRow | None:
    """Insert a new task; None when the poster's idempotency key already holds one (the
    caller reads it, `fetch_task_by_key`). A task with no key is a plain insert."""
    row = {**row, **question_columns(str(row.get("kind") or ""), str(row.get("brief") or "{}"))}
    pg.refuse_unstorable({c: row.get(c) for c in _INSERTED})
    rows = await w.rows(_CREATE, *(_bind(c, row.get(c)) for c in _INSERTED))
    return rows[0] if rows else None


async def claim(
    w: Write, org: str, task_id: str, *, fence: int, owner: str, lease_seconds: int, actor: str
) -> TaskRow | None:
    """Claim a todo task at the fence its handler read, its not_before passed; None when
    another claimant or a transition came first."""
    pg.refuse_unstorable({"owner": owner, "last_actor": actor})
    if pg.unstorable(org):
        return None  # no stored task is in such an org
    rows = await w.rows(_CLAIM, org, str(task_id), owner, float(lease_seconds), actor, int(fence))
    return rows[0] if rows else None


async def pull(
    w: Write,
    org: str,
    inbox: str,
    *,
    limit: int,
    owner: str,
    lease_seconds: int,
    actor: str,
    kinds: list[str] | None = None,
    exclude_kinds: list[str] | None = None,
) -> list[TaskRow]:
    """Claim up to `limit` todo tasks of the inbox in one statement, by priority and age,
    skipping the rows other pulls hold; the claimed rows in that order."""
    pg.refuse_unstorable({"owner": owner, "last_actor": actor})
    wanted = [k for k in kinds or [] if not pg.unstorable(k)]
    if (kinds and not wanted) or pg.unstorable((org, inbox)):
        return []  # no stored task has such a kind, org or inbox
    exclude = [k for k in exclude_kinds or [] if not pg.unstorable(k)]
    rows = await w.rows(
        _PULL,
        org,
        inbox,
        owner,
        float(lease_seconds),
        actor,
        int(limit),
        wanted or None,
        exclude or None,
    )
    return sorted(rows, key=lambda r: (r["priority"], r["created_at"], str(r["task_id"])))


async def heartbeat(
    w: Write, org: str, task_id: str, *, fence: int, agent: str, lease_seconds: int, actor: str
) -> TaskRow | None:
    """Extend the lease of the owner's task in progress at the fence; None when the task
    is no longer in progress there, or another agent owns it. A HOT update: no index
    holds a column it sets."""
    pg.refuse_unstorable({"last_actor": actor})
    if pg.unstorable((org, agent)):
        return None  # no stored task is in such an org or owned by such an agent
    rows = await w.rows(
        _HEARTBEAT, org, str(task_id), int(fence), agent, float(lease_seconds), actor
    )
    return rows[0] if rows else None


def _sets(changes: Mapping[str, Any], args: _Args) -> list[str]:
    """The SET terms of `changes`; a status change also sets `ended_at` when it ends the
    task and clears it otherwise."""
    sets = []
    for column, value in changes.items():
        if column not in _SETTABLE:
            raise ValueError(f"{column} is not a column a task write sets")
        param = args.add(_bind(column, value))
        sets.append(f"{column} = {param}")
        if column == "status":
            sets.append(f"ended_at = CASE WHEN {param}::text IN {_TERMINAL_SQL} THEN {_SECOND} END")
    return sets


async def owner_write(
    w: Write,
    org: str,
    task_id: str,
    *,
    fence: int,
    agent: str,
    actor: str,
    changes: Mapping[str, Any],
) -> TaskRow | None:
    """The owner's write on its task in progress (progress, defer, block, complete,
    fail), guarded as a heartbeat is; None when the guard fails."""
    pg.refuse_unstorable({**changes, "last_actor": actor})
    if pg.unstorable((org, agent)):
        return None  # no stored task is in such an org or owned by such an agent
    args = _Args(org, str(task_id), int(fence), agent)
    sets = [*_sets(changes, args), f"last_actor = {args.add(actor)}", _STAMP]
    sql = f"UPDATE loom.tasks t SET {', '.join(sets)} WHERE {_OWNED} {_RETURNING}"
    rows = await w.rows(sql, *args.values)
    return rows[0] if rows else None


async def transition(
    w: Write, task: Mapping[str, Any], changes: Mapping[str, Any], *, actor: str
) -> TaskRow | None:
    """Apply `changes` to the task at the version its handler read (`task`); None when a
    write landed since, and the handler reads the task again."""
    pg.refuse_unstorable({**changes, "last_actor": actor})
    args = _Args(task["org"], str(task["task_id"]), int(task["version"]))
    sets = [*_sets(changes, args), f"last_actor = {args.add(actor)}", _STAMP]
    sql = (
        f"UPDATE loom.tasks t SET {', '.join(sets)} "
        f"WHERE t.org = $1 AND t.task_id = $2 AND t.version = $3 {_RETURNING}"
    )
    rows = await w.rows(sql, *args.values)
    return rows[0] if rows else None


async def reassign(
    task: Mapping[str, Any],
    *,
    cancel: Mapping[str, Any],
    child: Mapping[str, Any],
    actor: str,
    on_written: Callable[[Write, TaskRow, TaskRow], Awaitable[None]] | None = None,
) -> tuple[TaskRow, TaskRow] | None:
    """Cancel the task at the version its handler read and insert its replacement in
    another inbox, both or neither; None when a write landed since. `on_written` runs
    in the transaction with the two rows (their events' outbox rows). Its two statements
    take the counter rows of two inboxes, so a reassign the other way can deadlock with
    it: the transaction runs again then."""

    async def attempt() -> tuple[TaskRow, TaskRow] | None:
        async with writing() as w:
            old = await transition(w, task, cancel, actor=actor)
            if old is None:
                return None
            new = await create(w, child)
            if new is None:
                raise ValueError("a replacement task carries no idempotency key")
            if on_written is not None:
                await on_written(w, old, new)
            return old, new

    return await retry_deadlocks(attempt)


# ------------------------------------------------------------------ sweeps

OnBatch = Callable[[Write, list[TaskRow]], Awaitable[None]]


class Expiry(NamedTuple):
    """A lease the sweep ends: the task at the fence it read, back to todo, or blocked on a
    human once its inbox's max_attempts is spent, with the event's reason."""

    org: str
    task_id: str
    fence: int
    blocked: bool
    reason: str


class Escalation(NamedTuple):
    """A triage task the sweep escalates, at the version it read, with the outcome that
    names when."""

    org: str
    task_id: str
    version: int
    outcome: str


_DUE_LEASES = (
    "SELECT org, task_id, inbox, fence, attempt, owner FROM loom.tasks t "
    "WHERE t.status = 'in_progress' AND t.lease_until < now() "
    f"AND {org_registry.pg_refused_sql('t.org', 1)} ORDER BY t.lease_until LIMIT $2"
)
# A heartbeat that renewed the lease since the read fails the guard and keeps it.
_EXPIRE = (
    "UPDATE loom.tasks t SET status = CASE WHEN u.blocked THEN 'blocked' ELSE 'todo' END, "
    "blocked_on = CASE WHEN u.blocked THEN 'human' ELSE t.blocked_on END, owner = '', "
    f"lease_until = NULL, reason = u.reason, last_actor = $6, {_STAMP} "
    "FROM unnest($1::text[], $2::uuid[], $3::bigint[], $4::boolean[], $5::text[]) "
    "AS u(org, task_id, fence, blocked, reason) "
    "WHERE t.org = u.org AND t.task_id = u.task_id AND t.status = 'in_progress' "
    f"AND t.fence = u.fence AND t.lease_until < now() {_RETURNING}"
)
# Locked once, in a MATERIALIZED CTE, as _PULL is.
_RESUME = (
    "WITH d AS MATERIALIZED (SELECT s.org, s.task_id FROM loom.tasks s "
    "WHERE s.status = 'deferred' AND s.resume_at <= now() "
    f"AND {org_registry.pg_refused_sql('s.org', 1)} "
    "ORDER BY s.resume_at LIMIT $2 FOR UPDATE SKIP LOCKED) "
    "UPDATE loom.tasks t SET status = 'todo', resume_at = NULL, reason = '', last_actor = $3, "
    f"{_STAMP} FROM d "
    f"WHERE t.org = d.org AND t.task_id = d.task_id AND t.status = 'deferred' {_RETURNING}"
)
# One probe of tasks_triage per inbox, past the inbox's own threshold.
_STALE_TRIAGE = (
    f"SELECT {_T_COLS}, i.after_s FROM unnest($1::text[], $2::text[], $3::integer[]) "
    "AS i(org, inbox, after_s) CROSS JOIN LATERAL (SELECT * FROM loom.tasks s "
    "WHERE s.org = i.org AND s.inbox = i.inbox AND s.status = 'triage' "
    "AND s.escalated_at IS NULL AND s.created_at < now() - make_interval(secs => i.after_s) "
    f"ORDER BY s.created_at LIMIT $4) t WHERE {org_registry.pg_refused_sql('t.org', 5)}"
)
_ESCALATE = (
    f"UPDATE loom.tasks t SET outcome = u.outcome, escalated_at = $5, last_actor = $6, {_STAMP} "
    "FROM unnest($1::text[], $2::uuid[], $3::bigint[], $4::text[]) "
    "AS u(org, task_id, version, outcome) "
    "WHERE t.org = u.org AND t.task_id = u.task_id AND t.version = u.version "
    f"AND t.status = 'triage' AND t.escalated_at IS NULL {_RETURNING}"
)


async def due_leases(refused: Sequence[str], *, limit: int) -> list[dict[str, Any]]:
    """Leases past their end, oldest first, through tasks_leased: each task's org, id,
    inbox, fence, attempt and owner. The `refused` orgs' tasks (`work_refused`) and the
    deleted orgs' are left out."""
    rows = await pg.fetch(_DUE_LEASES, list(refused), int(limit))
    return [dict(r) for r in rows]


async def _in_batches(
    step: Callable[[Write], Awaitable[list[TaskRow]]], on_batch: OnBatch | None
) -> list[TaskRow]:
    async with writing() as w:
        rows = await step(w)
        if rows and on_batch is not None:
            await on_batch(w, rows)
    return rows


async def expire(
    due: Sequence[Expiry], *, actor: str, until: float, on_batch: OnBatch | None = None
) -> int:
    """End the leases in `due`, BATCH a transaction, until they are done or the clock
    passes `until`; `on_batch` runs in each batch's transaction with the rows it moved.
    The tasks moved."""
    moved = 0
    for start in range(0, len(due), BATCH):
        part = due[start : start + BATCH]

        async def step(w: Write, part: Sequence[Expiry] = part) -> list[TaskRow]:
            return await w.rows(
                _EXPIRE,
                [e.org for e in part],
                [str(e.task_id) for e in part],
                [int(e.fence) for e in part],
                [e.blocked for e in part],
                [e.reason for e in part],
                actor,
            )

        moved += len(await _in_batches(step, on_batch))
        if _clock() >= until:
            break
    return moved


async def resume(
    refused: Sequence[str], *, actor: str, until: float, on_batch: OnBatch | None = None
) -> int:
    """Deferred tasks past resume_at back to todo, BATCH a transaction through
    tasks_resume, until a batch comes back short or the clock passes `until`."""
    moved = 0
    while True:

        async def step(w: Write) -> list[TaskRow]:
            return await w.rows(_RESUME, list(refused), BATCH, actor)

        rows = await _in_batches(step, on_batch)
        moved += len(rows)
        if len(rows) < BATCH or _clock() >= until:
            return moved


async def stale_triage(
    inboxes: Sequence[tuple[str, str, int]], refused: Sequence[str], *, limit: int
) -> list[tuple[TaskRow, int]]:
    """The unescalated triage tasks of each (org, inbox, threshold in seconds) older than
    the threshold, `limit` per inbox at most, each with its threshold."""
    if not inboxes:
        return []
    rows = await pg.fetch(
        _STALE_TRIAGE,
        [i[0] for i in inboxes],
        [i[1] for i in inboxes],
        [int(i[2]) for i in inboxes],
        int(limit),
        list(refused),
    )
    return [(_task(r), int(r["after_s"])) for r in rows]


async def escalate(
    due: Sequence[Escalation],
    *,
    escalated_at: datetime,
    actor: str,
    until: float,
    on_batch: OnBatch | None = None,
) -> int:
    """Escalate the triage tasks in `due`, each at the version read, BATCH a transaction,
    until they are done or the clock passes `until`. An escalated task leaves
    tasks_triage."""
    moved = 0
    for start in range(0, len(due), BATCH):
        part = due[start : start + BATCH]

        async def step(w: Write, part: Sequence[Escalation] = part) -> list[TaskRow]:
            return await w.rows(
                _ESCALATE,
                [e.org for e in part],
                [str(e.task_id) for e in part],
                [int(e.version) for e in part],
                [e.outcome for e in part],
                _second(escalated_at),
                actor,
            )

        moved += len(await _in_batches(step, on_batch))
        if _clock() >= until:
            break
    return moved


def _ended_past(after: str, days: str) -> str:
    """The ended tasks past the retention (`days`), from the sweep's cursor (`after`)."""
    return (
        f"ended_at IS NOT NULL AND ended_at < now() - make_interval(days => {days}) "
        f"AND ended_at >= coalesce({after}::timestamptz, '-infinity')"
    )


_DELETE_ENDED = (
    "WITH gone AS (DELETE FROM loom.tasks WHERE ctid IN ("
    f"SELECT ctid FROM loom.tasks WHERE {_ended_past('$2', '$3')} "
    "ORDER BY ended_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING ended_at) "
    "SELECT count(*), max(ended_at) FROM gone"
)
_ENDED_AGE = (
    "SELECT extract(epoch FROM now() - ended_at - make_interval(days => $2)) "
    f"FROM loom.tasks WHERE {_ended_past('$1', '$2')} ORDER BY ended_at LIMIT 1"
)


async def delete_ended(
    limit: int, after: datetime | None = None, *, days: int
) -> tuple[int, datetime | None]:
    """Delete up to `limit` tasks that ended more than `days` ago, oldest first from
    `after` (a `pg_sweep.Sweep`'s cursor), through tasks_ended; the counter trigger takes
    them out of task_counts. Returns how many, and the latest end deleted."""
    row = await pg.fetchrow(_DELETE_ENDED, int(limit), after, int(days))
    return int(row[0]), row[1]


async def ended_age(after: datetime | None = None, *, days: int) -> float:
    """Seconds since the first task `delete_ended` would delete from `after` became due;
    0 for none."""
    age = await pg.fetchval(_ENDED_AGE, after, int(days))
    return float(age or 0)


# ------------------------------------------------------------------ the first boot's copy

# The columns the copy writes: a task row's, with when it was escalated and when it ended,
# and a question's `q_` columns, which the copy computes from its brief.
_ENDS = ("escalated_at", "ended_at")
_COPIED = (*COLUMNS, *_ENDS, *QUESTION_COLUMNS)
# The copy's staging table, on the boot's migration session: its rows go at each commit.
_STAGE = "CREATE TEMPORARY TABLE IF NOT EXISTS tasks_copy (LIKE loom.tasks) ON COMMIT DELETE ROWS"
_INSERT_COPIED = (
    f"INSERT INTO loom.tasks ({', '.join(_COPIED)}) SELECT {', '.join(_COPIED)} "
    "FROM tasks_copy ON CONFLICT (org, task_id) DO NOTHING"
)
# Never back: above the floor, above the database clock in microseconds, and above
# whatever the sequence already gave.
_RAISE_SEQ = (
    "SELECT setval('loom.task_seq', greatest((SELECT last_value FROM loom.task_seq), "
    "$1::bigint, (extract(epoch FROM clock_timestamp()) * 1000000)::bigint))"
)


async def copy(conn: Any, rows: Sequence[Mapping[str, Any]]) -> int:
    """Insert a page of the first boot's copy (`server/tasks/app/tasks_boot.py`), on the
    migration session `conn` in the transaction that advances the copy's cursor: a COPY
    into the staging table, then one insert that skips a task already copied, so a page
    copied again adds nothing. The tasks inserted."""
    if not rows:
        return 0
    await conn.execute(_STAGE)
    records = [
        tuple(_second(r.get(c)) if c in _ENDS else _bind(c, r.get(c)) for c in _COPIED)
        for r in rows
    ]
    await conn.copy_records_to_table("tasks_copy", records=records, columns=_COPIED)
    status = await conn.execute(_INSERT_COPIED)
    return int(status.split()[-1])


async def raise_seq(floor: int) -> None:
    """Move task_seq above `floor` (the highest version and event seq ClickHouse holds)
    and the database clock, never back: the copy's finish, so every stamp after it is
    above every row it copied and every event ClickHouse holds."""
    await pg.fetchval(_RAISE_SEQ, int(floor))


async def namespace_counts(orgs: Sequence[str], keys: Sequence[str] | None) -> list[dict[str, Any]]:
    """The tasks of `orgs` per (org, namespace), and with `keys` ('org/namespace') of those
    namespaces alone: what an instance export leaves behind."""
    orgs = [o for o in orgs if not pg.unstorable(o)]
    if not orgs:
        return []
    rows = await pg.fetch(
        "SELECT org, namespace, count(*) AS n FROM loom.tasks WHERE org = ANY($1::text[]) "
        "AND ($2::text[] IS NULL OR org || '/' || namespace = ANY($2::text[])) "
        "GROUP BY org, namespace",
        orgs,
        None if keys is None else [k for k in keys if not pg.unstorable(k)],
    )
    return [dict(r) for r in rows]


# ------------------------------------------------------------------ questions
#
# The question reads of `server/tasks/store/questions.py` and `repo.task_waits`. A
# question's `q_` columns hold its asking run and the person it is for (Postgres migration
# 089_task_questions.sql): a run's questions read tasks_question_runs, a namespace's open
# ones tasks_open_questions. Times come back naive UTC, as ClickHouse-only's do.

_QUESTION = "org = $1 AND kind = 'question'"
_OF_RUN = f"{_QUESTION} AND q_run_id = $3 AND q_run_namespace = $2"
# A question waits for its person in `blocked`, until it is answered or dismissed.
_OPEN = "status = 'blocked'"
# Whether the question is for anyone, or for one of the caller's principal spellings ($3).
_FOR_ME = "(q_addressed_to = '' OR q_addressed_to = ANY($3::text[]))"


async def run_open_questions(
    org: str, run_ns: str, run_id: str, *, limit: int
) -> list[dict[str, Any]]:
    """The open questions a run asked, oldest first: `task_id` and `title`."""
    if pg.unstorable((org, run_ns, run_id)):
        return []
    rows = await pg.fetch(
        f"SELECT task_id, title FROM loom.tasks WHERE {_OF_RUN} AND {_OPEN} "
        "ORDER BY created_at, task_id LIMIT $4",
        org,
        run_ns,
        run_id,
        int(limit),
    )
    return [dict(r) for r in rows]


async def run_questions(org: str, run_ns: str, run_id: str, *, limit: int) -> list[TaskRow]:
    """Every question a run asked, newest first, with the person it is for."""
    if pg.unstorable((org, run_ns, run_id)):
        return []
    rows = await pg.fetch(
        f"SELECT {_COLS}, q_addressed_to FROM loom.tasks WHERE {_OF_RUN} "
        "ORDER BY created_at DESC, task_id LIMIT $4",
        org,
        run_ns,
        run_id,
        int(limit),
    )
    return [_task(r, ["q_addressed_to"]) for r in rows]


async def open_questions_by_run(org: str, run_ids: Sequence[str]) -> list[OpenCountRow]:
    """`questions.open_counts_by_run` in one statement: one row per asking run and namespace
    the open questions wait in, with the oldest one's id and inbox, ties broken by id."""
    ids = _stored(sorted(set(run_ids)))
    if pg.unstorable(org) or not ids:
        return []
    rows = await pg.fetch(
        "SELECT q_run_namespace, q_run_id, namespace, count(*) AS n, min(created_at) AS oldest, "
        "(array_agg(task_id::text ORDER BY created_at, task_id))[1] AS oldest_id, "
        "(array_agg(inbox ORDER BY created_at, task_id))[1] AS oldest_inbox "
        f"FROM loom.tasks WHERE {_QUESTION} AND q_run_id = ANY($2::text[]) AND {_OPEN} "
        "GROUP BY q_run_namespace, q_run_id, namespace",
        org,
        ids,
    )
    return [
        OpenCountRow(
            run_ns=r["q_run_namespace"],
            rid=r["q_run_id"],
            namespace=r["namespace"],
            n=int(r["n"]),
            oldest=_naive(r["oldest"]),
            oldest_q=(r["oldest_id"], r["oldest_inbox"]),
        )
        for r in rows
    ]


async def namespace_open_questions(
    org: str, ns: str, me: Sequence[str], *, limit: int
) -> list[OpenQuestionRow]:
    """The open questions of a namespace for `me` or for anyone, oldest first, at most
    `limit`; no title and no brief."""
    if pg.unstorable((org, ns)):
        return []
    rows = await pg.fetch(
        "SELECT task_id, inbox, from_agent, q_addressed_to, created_at FROM loom.tasks "
        f"WHERE {_QUESTION} AND namespace = $2 AND {_OPEN} AND {_FOR_ME} "
        "ORDER BY created_at, task_id LIMIT $4",
        org,
        ns,
        _stored(me),
        int(limit),
    )
    return [
        OpenQuestionRow(
            task_id=r["task_id"],
            inbox=r["inbox"],
            from_agent=r["from_agent"],
            addressed=r["q_addressed_to"],
            created_at=_naive(r["created_at"]),
        )
        for r in rows
    ]


async def question_counts(
    org: str, nss: Sequence[str], me: Sequence[str], *, limit: int
) -> list[QuestionCountRow]:
    """Open questions per namespace, inbox and whether they are for `me` or anyone."""
    names = _stored(nss)
    if pg.unstorable(org) or not names:
        return []
    rows = await pg.fetch(
        f"SELECT namespace, inbox, {_FOR_ME} AS for_me, count(*) AS n, "
        "min(created_at) AS oldest FROM loom.tasks "
        f"WHERE {_QUESTION} AND namespace = ANY($2::text[]) AND {_OPEN} "
        "GROUP BY namespace, inbox, for_me ORDER BY namespace, inbox, for_me LIMIT $4",
        org,
        names,
        _stored(me),
        int(limit),
    )
    return [
        QuestionCountRow(
            namespace=r["namespace"],
            inbox=r["inbox"],
            for_me=int(r["for_me"]),
            n=int(r["n"]),
            oldest=_naive(r["oldest"]),
        )
        for r in rows
    ]


async def task_waits(org: str, pairs: Sequence[tuple[str, str]]) -> list[TaskWaitRow]:
    """`repo.task_waits` in one statement over the primary key: the tasks of the
    `(inbox, task_id)` pairs, ids canonical, that are blocked on a person; a task of
    another inbox than its pair names is not found."""
    kept = [(inbox, tid) for inbox, tid in pairs if not pg.unstorable(inbox)]
    if pg.unstorable(org) or not kept:
        return []
    rows = await pg.fetch(
        "SELECT inbox, task_id::text AS tid, updated_at FROM loom.tasks "
        "WHERE org = $1 AND (inbox, task_id) IN "
        "(SELECT * FROM unnest($2::text[], $3::uuid[])) "
        "AND status = 'blocked' AND blocked_on = 'human'",
        org,
        [inbox for inbox, _ in kept],
        [tid for _, tid in kept],
    )
    return [
        TaskWaitRow(inbox=r["inbox"], tid=r["tid"], updated_at=_naive(r["updated_at"]))
        for r in rows
    ]
