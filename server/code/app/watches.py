"""Coverage watches: a push when every index tier covers a commit.

A consumer that reviews merged PRs would otherwise poll
`code.index_status commit=<sha>` until `commit_coverage.ready`. A watch
names the commit and one of the consumer's task inboxes; once the commit is
covered, one `code.coverage.ready` row lands in `loom.task_events` for that
inbox, so `/v1/task/watch`, `task.updates` and the inbox's signed webhook
carry it like any other task event.

Exactly once: the event's `task_id` is derived from (org, namespace, commit,
inbox), and the delivery holds a lease on that id while it checks for the
event and inserts it. A crash between the event insert and the watch's
delivered version leaves a pending watch whose event already exists; the next
pass writes the delivered version and emits nothing.

Under the Postgres authority a watch is a row of Postgres's
loom.code_coverage_watches: delivered is one update of it, and the pass walks the
undelivered watches by key, so every watch is reached in turn however many wait on a
commit no tier covers. A watch is deleted 3 days after its delivery, or 30 days after
it was last watched while still undelivered: watching it again keeps it waiting.
"""

from __future__ import annotations

import dataclasses
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from server.code.domain.coverage_watch import CoverageWatch
from server.code.domain.index.state import IndexState
from server.code.store import coverage_watches as repo
from server.code.store import pg_coverage_watches as pg_repo
from server.core import leases, org_registry, pg
from server.core.datetimes import naive_utc_now
from server.core.errors import PreconditionFailedError
from server.tasks.app.inboxes import next_version, server_version

log = logging.getLogger(__name__)

ACTOR = "process:code_coverage_notify"


async def coverage_for(cfg: Any, commit: str, state: IndexState) -> dict[str, Any]:
    """`code.index_status`'s `commit_coverage` block for `commit`, judged
    against the heads in `state` (the namespace's `code_index_state` rows)."""
    from server.code.app.index.commit_coverage import commit_coverage
    from server.code.app.index.mirrors import history_dir
    from server.code.domain.index.compiler_tiers import compiler_tiers, state_value

    tiers = compiler_tiers(cfg.scip_producer, state, {})
    git_dir, gap = await history_dir(cfg)
    head = state_value(state, "git_head")
    return await commit_coverage(git_dir, commit, head, tiers, gap=gap)


def tier_summary(coverage: dict[str, Any]) -> list[dict[str, Any]]:
    """The tiers as the event carries them: which producer, at which watermark."""
    return [
        {
            "producer": str(t.get("producer") or ""),
            "label": str(t.get("label") or ""),
            "watermark": str(t.get("watermark") or ""),
        }
        for t in coverage.get("tiers") or []
    ]


@dataclass(frozen=True, slots=True)
class NotifyResult:
    """One delivery pass: the pending watches it read, how many it delivered,
    how many of those posted their event now, how many name a namespace
    that is no longer configured, and, under the Postgres authority, how many
    watches past their time it deleted."""

    pending: int
    delivered: int = 0
    emitted: int = 0
    unknown_namespace: int = 0
    expired: int = 0


# Under the Postgres authority, the key of the last watch the notify walk reached: the
# next pass reads past it. None starts the walk from the first key.
_walked_to: tuple[str, str, str, str] | None = None


def new_watch(
    org: str, namespace: str, commit_sha: str, inbox: str, created_by: str
) -> CoverageWatch:
    return CoverageWatch(
        org=org,
        namespace=namespace,
        commit_sha=commit_sha,
        inbox=inbox,
        created_by=created_by,
        created_at=naive_utc_now(),
        delivered_at=None,
        is_deleted=0,
        version=next_version(),
    )


def next_watch_version(
    watch: CoverageWatch,
    *,
    delivered_at: Any = None,
    is_deleted: int | None = None,
) -> CoverageWatch:
    """The watch's next version: delivered at `delivered_at` and/or deleted."""
    return dataclasses.replace(
        watch,
        delivered_at=delivered_at if delivered_at is not None else watch.delivered_at,
        is_deleted=watch.is_deleted if is_deleted is None else is_deleted,
        version=next_version(),
    )


async def watch(
    org: str, namespace: str, commit_sha: str, inbox: str, created_by: str
) -> CoverageWatch:
    """The watch of the key, made now unless one is there. Under the Postgres authority
    it is one upsert, which restarts an undelivered watch's 30 days."""
    if pg.enabled():
        return await pg_repo.watch(org, namespace, commit_sha, inbox, created_by)
    found = await repo.fetch_watch(org, namespace, commit_sha, inbox)
    if found is not None:
        return found
    made = new_watch(org, namespace, commit_sha, inbox, created_by)
    await repo.insert_watch_version(made)
    return made


async def unwatch(org: str, namespace: str, commit_sha: str, inbox: str) -> bool:
    """Delete the watch of the key; whether there was one."""
    if pg.enabled():
        return await pg_repo.unwatch(org, namespace, commit_sha, inbox)
    found = await repo.fetch_watch(org, namespace, commit_sha, inbox)
    if found is None:
        return False
    await repo.insert_watch_version(next_watch_version(found, is_deleted=1))
    return True


def _event_row(
    watch: CoverageWatch, task_id: str, tiers: list[dict[str, Any]], seq: int
) -> dict[str, Any]:
    """`seq` is from the server's clock (`server_version`), as every task event's:
    the task cursors order by it across replicas."""
    payload = {"namespace": watch.namespace, "commit": watch.commit_sha, "tiers": tiers}
    return {
        "org": watch.org,
        "inbox": watch.inbox,
        "namespace": watch.namespace,
        "task_id": task_id,
        "seq": seq,
        "event": repo.READY_EVENT,
        "from_status": "",
        "to_status": "",
        "actor": ACTOR,
        "agent": "",
        "from_subject": watch.created_by,
        "fence": 0,
        "version": seq,
        "reason": "",
        "patch": json.dumps(payload, sort_keys=True),
        "note": f"{watch.namespace}@{watch.commit_sha[:12]} is covered by every index tier",
        "ts": datetime.fromtimestamp(seq / 1_000_000, UTC).replace(tzinfo=None),
    }


async def deliver(watch: CoverageWatch, coverage: dict[str, Any]) -> tuple[bool, CoverageWatch]:
    """Post the ready event (unless it already exists) and mark the watch delivered
    (a new version, or under the Postgres authority its row). Returns (emitted now, the
    delivered watch)."""
    from server.tasks.app import wakeups as task_wakeups

    org, inbox = watch.org, watch.inbox
    task_id = repo.event_id(org, watch.namespace, watch.commit_sha, inbox)
    emitted = False
    # Deliveries of one event run one at a time across replicas, from the
    # check to the insert, so a racing one finds the event and posts nothing.
    async with leases.holding(f"code.coverage.ready/{task_id}", ttl_s=60, wait_s=10) as held:
        if not held:
            raise PreconditionFailedError("another delivery of this ready event is still running")
        if not await repo.ready_event_exists(org, inbox, task_id):
            row = _event_row(watch, task_id, tier_summary(coverage), await server_version())
            # False when a delivery whose lease ran out stored the event first.
            emitted = await repo.insert_ready_event(row)
    if emitted:
        task_wakeups.notify(
            task_wakeups.inbox_key(org, inbox),
            task_wakeups.poster_key(org, watch.created_by),
        )
    if pg.enabled():
        # None: a racing delivery marked it first, or it was unwatched meanwhile.
        at = await pg_repo.mark_delivered(watch)
        return emitted, dataclasses.replace(watch, delivered_at=at or naive_utc_now())
    delivered = next_watch_version(watch, delivered_at=naive_utc_now())
    await repo.insert_watch_version(delivered)
    return emitted, delivered


async def notify_once(*, limit: int = 5000) -> NotifyResult:
    """One pass: every pending watch, grouped by namespace with one state
    read per namespace; the covered ones are delivered. Under the Postgres
    authority the pass first deletes the watches past their time
    (`pg_coverage_watches.expire`) and reads up to `limit` watches from the key the
    last pass reached, starting again from the first after a short page. The walk
    moves past each watch before checking it, so a pass cut by its deadline goes on
    after the watch it was cut on, which the next lap checks again."""
    from server.code.domain.index.repos import derived_once, repo_for_namespace
    from server.code.store.index import CodeRepo

    global _walked_to
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return NotifyResult(pending=0)
    expired = 0
    walking = pg.enabled()
    walked_to: tuple[str, str, str, str] | None = None
    if walking:
        expired = await pg_repo.expire()
        watches = await pg_repo.pending(_walked_to, limit=limit, refused=refused)
        if len(watches) == limit:
            walked_to = pg_repo.key_of(watches[-1])
    else:
        watches = await repo.pending_watches(limit=limit, refused=refused)
    watches = [w for w in watches if org_registry.takes_work(w.org, refused)]
    if not watches:
        _walked_to = walked_to
        return NotifyResult(pending=0, expired=expired)
    delivered = emitted = unknown = 0
    groups: dict[tuple[str, str], list[CoverageWatch]] = {}
    for w in watches:
        groups.setdefault((w.org, w.namespace), []).append(w)
    states = await CodeRepo().all_state_many(list(groups))
    with derived_once():  # each namespace is asked for its entry
        for (org, ns), rows in groups.items():
            cfg = repo_for_namespace(org, ns)
            if cfg is None:
                unknown += len(rows)
                if walking:
                    _walked_to = pg_repo.key_of(rows[-1])
                continue
            state = states.get((org, ns)) or {}
            for w in rows:
                # Past the watch before its check, so one slower than the pass's deadline
                # does not hold back the watches after it; a delivery is safe to repeat.
                if walking:
                    _walked_to = pg_repo.key_of(w)
                try:
                    coverage = await coverage_for(cfg, w.commit_sha, state)
                    if coverage.get("ready"):
                        posted, _ = await deliver(w, coverage)
                        delivered += 1
                        emitted += int(posted)
                except Exception as e:  # noqa: BLE001 — one watch must not stop the pass
                    log.warning("code_coverage_notify: %s/%s@%s: %s", org, ns, w.commit_sha, e)
    # Past the full page's last key, or after a short page back to the first.
    _walked_to = walked_to
    return NotifyResult(
        pending=len(watches),
        delivered=delivered,
        emitted=emitted,
        unknown_namespace=unknown,
        expired=expired,
    )
