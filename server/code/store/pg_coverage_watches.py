"""loom.code_coverage_watches under the Postgres authority: one row per (org, namespace,
commit_sha, inbox), with the ClickHouse table's columns but its version and deletion flag.

A watch is one upsert that answers the row its key holds (`watch`), an unwatch deletes it
(`unwatch`), and a delivery marks it once (`mark_delivered`). The notify pass walks the
undelivered watches by key from the key it read last (`pending`) and first deletes, in
bounded batches, the watches delivered more than 3 days ago and those undelivered 30 days
after they were last watched (`expire`). A namespace's erasure deletes its watches in the
Postgres step `pg_cell_jobs.delete`. The first boot under the Postgres authority copies
the undelivered ClickHouse watches (`copy`, `server/code/app/watches_boot.py`); from then
on ClickHouse's table is not read.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.code.domain.coverage_watch import CoverageWatch
from server.core import org_registry, pg
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.errors import ValidationError

# A delivered watch is kept this long: a later watch of its key answers it as delivered.
DELIVERED_DAYS = 3  # not a setting: a watch of the same key after it posts nothing anyway
# An undelivered watch ends this long after it was last watched: far past any index lag,
# so its commit is one no tier will cover, and a watcher that still wants it watches again.
UNDELIVERED_DAYS = 30  # not a setting: what a watch waits for, not a retention choice
_BATCH = 1000  # not a setting: rows a retention statement deletes

KEY = ("org", "namespace", "commit_sha", "inbox")
_COLUMNS = "org, namespace, commit_sha, inbox, created_by, created_at, delivered_at"
_KEY_MATCH = "org = $1 AND namespace = $2 AND commit_sha = $3 AND inbox = $4"

# A second watch of a key answers the row the first made, and an undelivered one starts
# its 30 days again.
_WATCH = (
    "INSERT INTO loom.code_coverage_watches AS w (org, namespace, commit_sha, inbox, "
    "created_by) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (org, namespace, commit_sha, inbox) "
    "DO UPDATE SET created_at = CASE WHEN w.delivered_at IS NULL THEN now() "
    f"ELSE w.created_at END RETURNING {_COLUMNS}"
)
_UNWATCH = f"DELETE FROM loom.code_coverage_watches WHERE {_KEY_MATCH} RETURNING 1"
_DELIVERED = (
    f"UPDATE loom.code_coverage_watches SET delivered_at = now() WHERE {_KEY_MATCH} "
    "AND delivered_at IS NULL RETURNING delivered_at"
)
# The copy of a page of ClickHouse watches; a watch Postgres already holds stays.
_COPY = (
    "INSERT INTO loom.code_coverage_watches (org, namespace, commit_sha, inbox, created_by, "
    "created_at) SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], "
    "$5::text[], $6::timestamptz[]) ON CONFLICT (org, namespace, commit_sha, inbox) DO NOTHING"
)
_EXPIRE_DELIVERED = (
    "WITH gone AS (DELETE FROM loom.code_coverage_watches WHERE ctid IN ("
    "SELECT ctid FROM loom.code_coverage_watches WHERE delivered_at IS NOT NULL "
    f"AND delivered_at < now() - make_interval(days => {DELIVERED_DAYS}) "
    "ORDER BY delivered_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING 1) "
    "SELECT count(*) FROM gone"
)
_EXPIRE_UNDELIVERED = (
    "WITH gone AS (DELETE FROM loom.code_coverage_watches WHERE ctid IN ("
    "SELECT ctid FROM loom.code_coverage_watches WHERE delivered_at IS NULL "
    f"AND created_at < now() - make_interval(days => {UNDELIVERED_DAYS}) "
    "ORDER BY created_at LIMIT $1 FOR UPDATE SKIP LOCKED) RETURNING 1) "
    "SELECT count(*) FROM gone"
)


def _watch(row: Any) -> CoverageWatch:
    return CoverageWatch(
        org=row["org"],
        namespace=row["namespace"],
        commit_sha=row["commit_sha"],
        inbox=row["inbox"],
        created_by=row["created_by"],
        created_at=to_naive_utc(row["created_at"]),
        delivered_at=to_naive_utc(row["delivered_at"]),
        is_deleted=0,
        version=0,
    )


def key_of(watch: CoverageWatch) -> tuple[str, str, str, str]:
    return (watch.org, watch.namespace, watch.commit_sha, watch.inbox)


async def watch(
    org: str, namespace: str, commit_sha: str, inbox: str, created_by: str
) -> CoverageWatch:
    """The watch of the key, made now unless one is there; a second watch, racing or
    later, answers the row the first made, and restarts an undelivered one's 30 days."""
    named = [org, namespace, commit_sha, inbox, created_by]
    if pg.unstorable(named):
        raise ValidationError("the watch's inbox or its creator holds a NUL or a lone surrogate")
    return _watch(await pg.fetchrow(_WATCH, *named))


async def unwatch(org: str, namespace: str, commit_sha: str, inbox: str) -> bool:
    """Delete the watch of the key; whether there was one."""
    named = [org, namespace, commit_sha, inbox]
    if pg.unstorable(named):
        return False
    return bool(await pg.fetch(_UNWATCH, *named))


async def mark_delivered(watch: CoverageWatch) -> datetime | None:
    """Mark the watch delivered now; when, or None when it was delivered already or is
    gone."""
    at: datetime | None = await pg.fetchval(_DELIVERED, *key_of(watch))
    return to_naive_utc(at)


async def pending(
    after: Sequence[str] | None, *, limit: int, refused: Sequence[str]
) -> list[CoverageWatch]:
    """Up to `limit` undelivered watches past the key `after` (None: from the first), in
    key order, but the `refused` orgs' (`org_registry.work_refused`) and a deleted org's."""
    args: list[Any] = [list(refused), int(limit)]
    past = ""
    if after is not None:
        args.extend(after)
        past = " AND (w.org, w.namespace, w.commit_sha, w.inbox) > ($3, $4, $5, $6)"
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.code_coverage_watches w WHERE w.delivered_at IS NULL "
        f"AND {org_registry.pg_refused_sql('w.org', 1)}{past} "
        "ORDER BY w.org, w.namespace, w.commit_sha, w.inbox LIMIT $2",
        *args,
    )
    return [_watch(r) for r in rows]


async def expire() -> int:
    """Delete the watches delivered more than 3 days ago and the undelivered ones last
    watched more than 30 days ago, a batch at a time until a batch is short; how many."""
    gone = 0
    for sql in (_EXPIRE_DELIVERED, _EXPIRE_UNDELIVERED):
        while True:
            n = int(await pg.fetchval(sql, _BATCH) or 0)
            gone += n
            if n < _BATCH:
                break
    return gone


def storable(row: dict[str, Any]) -> bool:
    """Whether Postgres can hold the ClickHouse watch `row`: none of its text holds a NUL
    or a lone surrogate."""
    return not pg.unstorable([str(row[c]) for c in (*KEY, "created_by")])


async def copy(conn: Any, rows: Sequence[dict[str, Any]]) -> int:
    """Insert the undelivered watches `rows` a ClickHouse-only build wrote, each
    `storable`, on the caller's transaction; those Postgres holds already stay. Returns how
    many it inserted."""
    if not rows:
        return 0
    columns: list[list[Any]] = [[str(r[c]) for r in rows] for c in (*KEY, "created_by")]
    columns.append([as_aware_utc(r["created_at"]) for r in rows])
    status = await conn.execute(_COPY, *columns)
    return int(str(status).split()[-1])
