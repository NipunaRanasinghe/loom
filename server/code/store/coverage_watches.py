"""SQL for `loom.code_coverage_watches` and the one `task_events` row a watch
posts when its commit is covered.

The watch table is a ReplacingMergeTree by `version`: every write carries
every column, a read is `FINAL … is_deleted = 0` under
`select_sequential_consistency` (a watch written a moment ago on another
replica must be seen by the next worker pass). Under the Postgres authority the watches
are Postgres's (`pg_coverage_watches`): its first boot copies the undelivered rows of this
table and then empties it (`undelivered_watches`, `clear_watches`).
"""

from __future__ import annotations

import dataclasses
import uuid
from collections.abc import Sequence
from datetime import datetime
from typing import Any

from server.code.domain.coverage_watch import CoverageWatch
from server.core import org_registry
from server.core.repo_base import _CHClient, _default_client

WATCH_COLS = (
    "org, namespace, commit_sha, inbox, created_by, created_at, delivered_at, is_deleted, version"
)
WATCH_FIELDS: tuple[str, ...] = tuple(c.strip() for c in WATCH_COLS.split(","))

READY_EVENT = "code.coverage.ready"
_EVENT_ID_NS = uuid.UUID("5b0e7f6e-3c2a-4b8e-9d1f-6a0c2e4d8b17")
_INSERT_SETTINGS: dict[str, Any] = {"async_insert": 0, "wait_for_async_insert": 1}


def event_id(org: str, namespace: str, commit_sha: str, inbox: str) -> str:
    """The ready event's task_id: one per (org, namespace, commit, inbox), so a
    re-run finds the event it already wrote instead of writing a second."""
    return str(uuid.uuid5(_EVENT_ID_NS, f"{org}\x1f{namespace}\x1f{commit_sha}\x1f{inbox}"))


def _watch(row: dict[str, Any]) -> CoverageWatch:
    return CoverageWatch(
        org=str(row["org"]),
        namespace=str(row["namespace"]),
        commit_sha=str(row["commit_sha"]),
        inbox=str(row["inbox"]),
        created_by=str(row.get("created_by") or ""),
        created_at=row["created_at"],
        delivered_at=row.get("delivered_at"),
        is_deleted=int(row.get("is_deleted") or 0),
        version=int(row["version"]),
    )


async def fetch_watch(
    org: str, namespace: str, commit_sha: str, inbox: str, *, ch: _CHClient | None = None
) -> CoverageWatch | None:
    ch = ch or _default_client()
    row = await ch.query_one(
        f"SELECT {WATCH_COLS} FROM loom.code_coverage_watches FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND commit_sha = {sha:String} AND inbox = {inbox:String} AND is_deleted = 0 "
        "LIMIT 1 SETTINGS select_sequential_consistency = 1",
        params={"org": org, "ns": namespace, "sha": commit_sha, "inbox": inbox},
    )
    return _watch(row) if row else None


async def pending_watches(
    *, limit: int = 5000, refused: Sequence[str], ch: _CHClient | None = None
) -> list[CoverageWatch]:
    """Every live watch not yet delivered, org-wide, but the `refused` orgs'
    (`org_registry.work_refused`)."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"limit": int(limit)}
    waiting = org_registry.ch_refused_sql("org", refused, params)
    rows = await ch.query_all(
        f"SELECT {WATCH_COLS} FROM loom.code_coverage_watches FINAL "
        f"WHERE is_deleted = 0 AND delivered_at IS NULL{waiting} "
        "ORDER BY org, namespace, commit_sha, inbox LIMIT {limit:UInt32} "
        "SETTINGS select_sequential_consistency = 1",
        params=params,
    )
    return [_watch(r) for r in rows]


async def undelivered_watches(
    after: Sequence[str] | None, limit: int, *, since: datetime, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` live watches not delivered and made after `since`, past the key
    `after` (org, namespace, commit_sha, inbox) in the table's key order: a page of the
    copy the first boot under the Postgres authority makes
    (`server/code/app/watches_boot.py`). The filter applies after FINAL's merge, so a
    watch whose newest version is delivered or deleted is never read."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"lim": int(limit), "since": since}
    past = ""
    if after is not None:
        # The plain bound is what the key analysis uses; the tuple orders within it.
        past = (
            " AND org >= {org:String} AND (org, namespace, commit_sha, inbox)"
            " > ({org:String}, {ns:String}, {sha:String}, {inbox:String})"
        )
        params.update(org=after[0], ns=after[1], sha=after[2], inbox=after[3])
    return await ch.query_all(
        "SELECT org, namespace, commit_sha, inbox, created_by, created_at"
        " FROM loom.code_coverage_watches FINAL"
        " WHERE is_deleted = 0 AND delivered_at IS NULL AND created_at > {since:DateTime}"
        f"{past} ORDER BY org, namespace, commit_sha, inbox LIMIT {{lim:UInt32}}",
        params=params,
    )


async def clear_watches(*, ch: _CHClient | None = None) -> None:
    """Submit the delete of every watch, not waited for: under the Postgres authority no
    path reads the table once the first boot copied the undelivered ones."""
    ch = ch or _default_client()
    await ch.execute(
        "ALTER TABLE loom.code_coverage_watches DELETE WHERE 1 SETTINGS mutations_sync = 0"
    )


async def insert_watch_version(watch: CoverageWatch, *, ch: _CHClient | None = None) -> None:
    ch = ch or _default_client()
    row = dataclasses.asdict(watch)
    await ch.insert("loom.code_coverage_watches", [row], settings=dict(_INSERT_SETTINGS))


async def ready_event_exists(
    org: str, inbox: str, task_id: str, *, ch: _CHClient | None = None
) -> bool:
    ch = ch or _default_client()
    return bool(await _ready_event_seqs(org, inbox, task_id, ch=ch))


async def insert_ready_event(row: dict[str, Any], *, ch: _CHClient | None = None) -> bool:
    """Insert the ready event; True when this row landed.
    Why the dedup token and its retry: docs/architecture/rolling-upgrades.md, rule 10."""
    ch = ch or _default_client()
    task_id = str(row["task_id"])
    settings = {**_INSERT_SETTINGS, "insert_deduplication_token": task_id}
    await ch.insert("loom.task_events", [row], settings=settings)
    seqs = await _ready_event_seqs(row["org"], row["inbox"], task_id, ch=ch)
    if seqs:
        return int(row["seq"]) in seqs
    settings["insert_deduplication_token"] = f"{task_id}:{uuid.uuid4().hex}"
    await ch.insert("loom.task_events", [row], settings=settings)
    return True


async def _ready_event_seqs(org: str, inbox: str, task_id: str, *, ch: _CHClient) -> set[int]:
    rows = await ch.query_all(
        "SELECT seq FROM loom.task_events "
        "WHERE org = {org:String} AND inbox = {inbox:String} AND task_id = {tid:UUID} "
        "AND event = {event:String} SETTINGS select_sequential_consistency = 1",
        params={"org": org, "inbox": inbox, "tid": task_id, "event": READY_EVENT},
    )
    return {int(r["seq"]) for r in rows}
