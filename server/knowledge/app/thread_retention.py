"""The retention of conversation thread heads under the Postgres authority: a head leaves
once its `updated_at` is older than its thread's conversation window and ClickHouse holds
no live turn of the thread, the rule of the conversation offloads
(docs/architecture/storage-layout.md). Without it heads would grow for good, about one per
session, and a thread would keep a title written from turns retention removed.

The window is the turns' own: the namespace's `retention_days`, else its org's default,
else `retention_conversations_days`; a namespace with none keeps its heads, as it keeps
its turns. The walk goes namespace by namespace in key order and, in each, reads pages of
heads past the window through their age index, asks ClickHouse which of a page's threads
still hold a live turn, and deletes the others unless written since the read
(`pg_threads.expire`), which enqueues the removal of a projected head's row from the
projection: an insert, never a mutation. It runs in the knowledge plane's retention
worker after its sweeps, within the same budget, and keeps its position under its own key
of the worker's cursor. A walk that went over every namespace starts again once
`pg_sweep_rescan_seconds` have passed since it began.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from server.knowledge.store import pg_threads, thread_turns
from server.settings import settings
from server.storage import retention_overrides
from server.workers import pass_context

# The walk's key in the retention worker's cursor.
KEY = "thread_heads"

# Seams for the tests: the budget's clock and the wall clock.
_clock = time.monotonic
_now = time.time

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass
class Expired:
    deleted: int = 0
    # The walk stopped before it went over every namespace.
    part_way: bool = False


@dataclass
class _Walk:
    # The namespace in progress, None once the walk went over every one.
    ns: tuple[str, str] | None
    # The (created_at, thread_id) of the last head it read there, None for none yet.
    after: tuple[datetime, str] | None
    # When the walk began, in epoch seconds.
    began: int


def _load(cursor: str) -> _Walk | None:
    """The walk the cursor holds; None for none, or one this build cannot read."""
    try:
        saved = json.loads(cursor or "{}")[KEY]
        ns = None if saved["ns"] is None else (str(saved["ns"][0]), str(saved["ns"][1]))
        after = None
        if saved["after"] is not None:
            at = _EPOCH + timedelta(microseconds=int(saved["after"][0]))
            after = (at, str(saved["after"][1]))
        return _Walk(ns, after, int(saved["began"]))
    except (KeyError, TypeError, ValueError, IndexError):
        return None


def _save(walk: _Walk) -> None:
    """Leave the walk under its key, keeping the cursor's other keys: the sweeps'."""
    try:
        cursor = json.loads(pass_context.current_cursor() or "{}")
    except ValueError:
        cursor = {}
    if not isinstance(cursor, dict):
        cursor = {}
    after = None
    if walk.after is not None:
        at, thread_id = walk.after
        after = [(at - _EPOCH) // timedelta(microseconds=1), thread_id]
    cursor[KEY] = {"ns": walk.ns, "after": after, "began": walk.began}
    pass_context.set_cursor(json.dumps(cursor, separators=(",", ":")))


async def _windows(ch: Any) -> Callable[[str, str], int]:
    """(org, namespace) -> the conversation window in days, 0 for none."""
    namespaces = {
        (str(o["org"]), str(o["namespace"])): int(o["retention_days"] or 0)
        for o in await retention_overrides.fetch_namespace_overrides(ch)
    }
    orgs = await retention_overrides.fetch_org_defaults(ch)
    default = max(0, int(settings.retention_conversations_days))
    return lambda org, ns: namespaces.get((org, ns)) or orgs.get(org) or default


async def walk(ch: Any, *, batch: int, until: float) -> Expired:
    """Delete the heads past their window whose thread holds no live turn, a page of
    `batch` at a time, from where the last pass stopped until the clock passes `until`."""
    now = int(_now())
    walk = _load(pass_context.resume_cursor())
    if walk is None or (walk.ns is None and now - walk.began >= settings.pg_sweep_rescan_seconds):
        walk = _Walk(await pg_threads.next_namespace(("", "")), None, now)
        _save(walk)
    if walk.ns is None:
        return Expired()
    window = await _windows(ch)
    at = datetime.fromtimestamp(now, UTC)
    out = Expired()
    while walk.ns is not None and _clock() < until:
        pass_context.check_stop()
        org, namespace = walk.ns
        days = window(org, namespace)
        heads: list[pg_threads.Head] = []
        if days > 0:
            heads = await pg_threads.aged(
                org,
                namespace,
                changed_before=at - timedelta(days=days),
                after=walk.after,
                limit=batch,
            )
        if heads:
            live = await thread_turns.live_threads(
                org, namespace, [h.thread_id for h in heads], ch=ch
            )
            seen = [(h.thread_id, h.updated_at) for h in heads if h.thread_id not in live]
            out.deleted += len(await pg_threads.expire(org, namespace, seen))
            walk.after = (heads[-1].created_at, heads[-1].thread_id)
        if len(heads) < batch:
            walk.ns, walk.after = await pg_threads.next_namespace((org, namespace)), None
        _save(walk)
    out.part_way = walk.ns is not None
    return out
