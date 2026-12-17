"""Every statement on the suggestion tables: the jobs the suggestion pass owes
(`loom.memory_suggestion_jobs`), the suggestions it makes (`loom.memory_suggestions`) and
the suggestions people rejected (`loom.memory_suggestion_rejections`), with the row
builders. A state change is a new version; reads of a current state use FINAL. The
erasure statements are `server/erasure/store/steps_memory.py`'s; `memory.redact` deletes
the older versions that still hold a redacted row's text (`purge_redacted_text`)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Final

from server.core.ch import sequential_reads
from server.core.ch_writes import encodable_row
from server.core.hashing import hash_text
from server.core.repo_base import _CHClient, _default_client
from server.memory.domain.link_suggestions import (
    JOB_KEEP,
    JOB_WINDOW,
    JOBS_TABLE,
    LIST_SCAN,
    MAX_PER_REPLY,
    REJECTIONS_TABLE,
    STALE_SWEEP,
    TABLE,
    JobState,
    SuggestionState,
    retain_until,
)
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.store.redaction import Scrub, run_scrubs
from server.memory.store.rows import next_version

JOB_COLS: Final = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "session_id",
    "run_id",
    "capture_id",
    "memory_ids",
    "line_tags",
    "owner",
    "enqueued_by",
    "capture_origin",
    "read_scope",
    "state",
    "skip_reason",
    "attempts",
    "lease_until",
    "suggested",
    "tokens_in",
    "tokens_out",
    "model",
    "enqueued_at",
    "updated_at",
    "version",
)
COLS: Final = (
    "org",
    "namespace",
    "fingerprint",
    "id",
    "type",
    "state",
    "memory_key",
    "memory_id",
    "memory_sha256",
    "agent",
    "user_id",
    "session_id",
    "suggested_kind",
    "suggested_status",
    "relation",
    "from_key",
    "to_key",
    "target_key",
    "target_memory_id",
    "target_sha256",
    "target_user_id",
    "reason",
    "quote",
    "said_by",
    "owners",
    "capture_id",
    "workstream",
    "held",
    "model",
    "prompt_version",
    "first_seen_at",
    "suggested_at",
    "expires_at",
    "decided_by",
    "decided_at",
    "decision_code",
    "decision_note",
    "retain_until",
    "version",
)
REJECTION_COLS: Final = (
    "org",
    "namespace",
    "fingerprint",
    "user_id",
    "target_user_id",
    "session_id",
    "decided_at",
    "version",
)
_JOB_SELECT: Final = ", ".join(JOB_COLS)
_SELECT: Final = ", ".join(COLS)
# not a setting: a key read answers at most this many suggestions per key asked, in all.
_PER_KEY: Final = 20
# not a setting: the most suggestions one key read answers.
_KEYS_READ_CAP: Final = 2000
# not a setting: the most suggestions one read of rows' suggestions answers.
_ROWS_READ_CAP: Final = 10_000
# not a setting: the pending kind suggestions a pass shows the model beside its candidates.
_PENDING_KINDS: Final = 10


@dataclass(frozen=True, slots=True)
class Job:
    """A job row as read. `owner` and `enqueued_by` keep the capture's principals as
    stamped: the pass replays them, and erasure matches them by the user's spellings."""

    org: str
    namespace: str
    agent: str
    user_id: str
    session_id: str
    run_id: str
    capture_id: str
    memory_ids: tuple[str, ...]
    line_tags: tuple[str, ...]
    owner: str
    enqueued_by: str
    capture_origin: str
    read_scope: str
    state: JobState
    skip_reason: str
    attempts: int
    lease_until: datetime
    suggested: int
    tokens_in: int
    tokens_out: int
    model: str
    enqueued_at: datetime
    updated_at: datetime
    version: int

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> Job:
        arrays = {"memory_ids": tuple(row["memory_ids"]), "line_tags": tuple(row["line_tags"])}
        return cls(**{c: row[c] for c in JOB_COLS} | arrays)

    def as_row(self) -> dict[str, Any]:
        """Every column, the arrays as lists."""
        row = {c: getattr(self, c) for c in JOB_COLS}
        return row | {"memory_ids": list(self.memory_ids), "line_tags": list(self.line_tags)}


def job_version(job: Job, *, now: datetime, **changes: Any) -> dict[str, Any]:
    """The next version of `job`: `changes` applied, `updated_at` now. `enqueued_at`, the
    partition key, is kept: a version in another partition never merges with the old."""
    return replace(job, **changes, updated_at=now, version=next_version()).as_row() | {
        "enqueued_at": job.enqueued_at
    }


def suggestion_version(
    row: Mapping[str, Any], *, state: SuggestionState, now: datetime, **changes: Any
) -> dict[str, Any]:
    """The next version of a stored suggestion, in `state`. `first_seen_at`, the partition
    key, is kept; a decided version holds no reason or quote; `retain_until` never
    decreases."""
    if unknown := changes.keys() - set(COLS):
        raise TypeError(f"no such suggestion column: {', '.join(sorted(unknown))}")
    new = {c: row[c] for c in COLS} | changes
    if state != "pending":
        new |= {"reason": "", "quote": ""}
    return new | {
        # As read, a FixedString is bytes.
        "fingerprint": hash_text(row["fingerprint"]),
        "state": state,
        "first_seen_at": row["first_seen_at"],
        "retain_until": retain_until(
            state, expires_at=new["expires_at"], now=now, previous=row["retain_until"]
        ),
        "version": next_version(),
    }


def rejection_row(row: Mapping[str, Any], *, now: datetime) -> dict[str, Any]:
    """The rejection of a stored suggestion: its pair and the ends' identities, no text."""
    return {
        "org": row["org"],
        "namespace": row["namespace"],
        "fingerprint": hash_text(row["fingerprint"]),
        "user_id": row["user_id"],
        "target_user_id": row["target_user_id"],
        "session_id": row["session_id"],
        "decided_at": now,
        "version": next_version(),
    }


async def put_jobs(rows: Sequence[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    if rows:
        await (ch or _default_client()).insert(JOBS_TABLE, list(rows))


async def put_suggestions(rows: Sequence[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    if rows:
        # A reason or quote is model text, which may hold what UTF-8 cannot encode.
        await (ch or _default_client()).insert(TABLE, [encodable_row(r) for r in rows])


async def put_rejections(rows: Sequence[dict[str, Any]], *, ch: _CHClient | None = None) -> None:
    if rows:
        await (ch or _default_client()).insert(REJECTIONS_TABLE, list(rows))


async def due_jobs(
    *, limit: int, exclude_orgs: Sequence[str], now: datetime, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The jobs owed, oldest first, of the newest two daily partitions: owed, or running
    under a lease that ran out, as a pass that died leaves them. Every org's but
    `exclude_orgs`: a queue the worker reads for every org, bounded by partition."""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_JOB_SELECT}
        FROM loom.memory_suggestion_jobs FINAL
        WHERE enqueued_at >= {{since:DateTime64(3)}}
          AND org NOT IN {{refused:Array(String)}}
          AND state IN ('owed', 'running')
          AND lease_until <= {{now:DateTime64(3)}}
        ORDER BY enqueued_at, org, namespace, capture_id
        LIMIT {{limit:UInt32}}
        """,
        params={
            "since": now - JOB_WINDOW,
            "refused": list(exclude_orgs),
            "now": now,
            "limit": limit,
        },
    )


async def stale_jobs(
    *, now: datetime, limit: int = STALE_SWEEP, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The jobs still owed or running past the due read's window, which it no longer takes,
    until the TTL drops them. No lease filter: the read is for a sweep that ends each job,
    never a claim, so no pass runs a job twice through it. A job claimed just before it left
    the window is read while its pass runs; of the sweep's end and the pass's, the newer
    version is the job's state, and the suggestions the pass wrote stay either way."""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_JOB_SELECT}
        FROM loom.memory_suggestion_jobs FINAL
        WHERE enqueued_at >= {{floor:DateTime64(3)}} AND enqueued_at < {{since:DateTime64(3)}}
          AND state IN ('owed', 'running')
        ORDER BY enqueued_at, org, namespace, capture_id
        LIMIT {{limit:UInt32}}
        """,
        params={"floor": now - JOB_KEEP, "since": now - JOB_WINDOW, "limit": limit},
    )


async def job(
    org: str, namespace: str, capture_id: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """A capture's job at its newest version, read in sequence: the check of a claim."""
    with sequential_reads():
        return await (ch or _default_client()).query_one(
            f"""
            SELECT {_JOB_SELECT} FROM loom.memory_suggestion_jobs FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}} AND capture_id = {{cid:String}}
            LIMIT 1
            """,
            params={"org": org, "ns": namespace, "cid": capture_id},
        )


async def by_fingerprints(
    org: str, namespace: str, fps: Sequence[str], *, ch: _CHClient | None = None
) -> dict[str, dict[str, Any]]:
    """The stored suggestions of `fps`, by fingerprint, whatever their state."""
    if not fps:
        return {}
    rows = await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND fingerprint IN {{fps:Array(FixedString(64))}}
        LIMIT {{n:UInt32}}
        """,
        params={"org": org, "ns": namespace, "fps": list(fps), "n": len(fps)},
    )
    return {hash_text(r["fingerprint"]): r for r in rows}


async def rejected(
    org: str, namespace: str, fps: Sequence[str], *, ch: _CHClient | None = None
) -> set[str]:
    """Those of `fps` a person rejected: a point read, whatever the table's size."""
    if not fps:
        return set()
    rows = await (ch or _default_client()).query_all(
        """
        SELECT fingerprint FROM loom.memory_suggestion_rejections FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND fingerprint IN {fps:Array(FixedString(64))}
        LIMIT {n:UInt32}
        """,
        params={"org": org, "ns": namespace, "fps": list(fps), "n": len(fps)},
    )
    return {hash_text(r["fingerprint"]) for r in rows}


async def by_ids(
    org: str, namespace: str, ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The stored suggestions of the wire ids, whatever their state. Up to two rows an id,
    so a collision of two fingerprints' prefixes is seen, never hidden. `id` has no index: the
    read covers the namespace's suggestions, which the TTL bounds."""
    if not ids:
        return []
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        PREWHERE id IN {{ids:Array(String)}}
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
        LIMIT {{n:UInt32}}
        """,
        params={"org": org, "ns": namespace, "ids": list(ids), "n": 2 * len(ids)},
    )


def _pending_where(
    *,
    now: datetime,
    owner: str | None = None,
    since: datetime | None = None,
    keys: Sequence[str] = (),
    workstream: str = "",
    include_held: bool = True,
) -> tuple[str, dict[str, Any]]:
    """The live pending suggestions of a namespace, each filter only when given."""
    where = [
        "org = {org:String} AND namespace = {ns:String}",
        "state = 'pending' AND expires_at > {now:DateTime64(3)}",
    ]
    params: dict[str, Any] = {"now": now}
    if owner is not None:
        where.append("has(owners, {owner:String})")
        params["owner"] = owner
    if since is not None:
        where.append("suggested_at > {since:DateTime64(3)}")
        params["since"] = since
    if keys:
        where.append("(from_key IN {keys:Array(String)} OR to_key IN {keys:Array(String)})")
        params["keys"] = list(keys)
    if workstream:
        where.append("workstream = {ws:String}")
        params["ws"] = workstream
    if not include_held:
        where.append("held = 0")
    return " AND ".join(where), params


async def pending_page(
    org: str,
    namespace: str,
    *,
    now: datetime,
    owner: str | None = None,
    since: datetime | None = None,
    keys: Sequence[str] = (),
    workstream: str = "",
    include_held: bool = True,
    after: tuple[datetime, str] | None = None,
    scan: int = LIST_SCAN,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `scan` live pending suggestions, newest first, after the cursor `after`
    (`suggested_at`, fingerprint) of the page before."""
    where, params = _pending_where(
        now=now,
        owner=owner,
        since=since,
        keys=keys,
        workstream=workstream,
        include_held=include_held,
    )
    if after is not None:
        where += " AND (suggested_at, fingerprint) < ({c_at:DateTime64(3)}, {c_fp:FixedString(64)})"
        params |= {"c_at": after[0], "c_fp": after[1]}
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        WHERE {where}
        ORDER BY suggested_at DESC, fingerprint DESC
        LIMIT {{scan:UInt32}}
        """,
        params={"org": org, "ns": namespace, "scan": scan, **params},
    )


async def pending_count(
    org: str,
    namespace: str,
    *,
    now: datetime,
    owner: str | None = None,
    since: datetime | None = None,
    keys: Sequence[str] = (),
    workstream: str = "",
    include_held: bool = True,
    ch: _CHClient | None = None,
) -> int:
    """How many live pending suggestions `pending_page`'s filters keep."""
    where, params = _pending_where(
        now=now,
        owner=owner,
        since=since,
        keys=keys,
        workstream=workstream,
        include_held=include_held,
    )
    row = await (ch or _default_client()).query_one(
        f"SELECT count() AS n FROM loom.memory_suggestions FINAL WHERE {where} LIMIT 1",
        params={"org": org, "ns": namespace, **params},
    )
    return int(row["n"]) if row else 0


async def pending_for_keys(
    org: str,
    namespace: str,
    keys: Sequence[str],
    *,
    now: datetime,
    kinds_only: bool = False,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The live pending suggestions naming one of `keys` at either end, newest first, at
    most `_PER_KEY` per key asked in all (`_KEYS_READ_CAP` at most), so a busy key can crowd
    out a quiet one. With `kinds_only`, every kind suggestion on those keys: a kind's
    fingerprint is its key and kind, so a key holds at most one a kind."""
    if not keys:
        return []
    where, params = _pending_where(now=now, keys=keys)
    limit = min(_PER_KEY * len(keys), _KEYS_READ_CAP)
    if kinds_only:
        where += " AND type = 'kind'"
        limit = len(KIND_TYPES) * len(keys)
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        WHERE {where}
        ORDER BY suggested_at DESC
        LIMIT {{limit:UInt32}}
        """,
        params={"org": org, "ns": namespace, "limit": limit, **params},
    )


async def pending_for_rows(
    org: str, namespace: str, memory_ids: Sequence[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The pending suggestions whose new-row end is one of `memory_ids`, expired ones too."""
    if not memory_ids:
        return []
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND memory_id IN {{ids:Array(String)}} AND state = 'pending'
        LIMIT {{n:UInt32}}
        """,
        params={
            "org": org,
            "ns": namespace,
            "ids": list(memory_ids),
            "n": min(MAX_PER_REPLY * len(memory_ids), _ROWS_READ_CAP),
        },
    )


async def pending_naming(
    org: str, namespace: str, key: str, sha: str, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The pending suggestions bound to the revision `sha` of `key` at either end."""
    return await (ch or _default_client()).query_all(
        f"""
        SELECT {_SELECT} FROM loom.memory_suggestions FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}} AND state = 'pending'
          AND (from_key = {{key:String}} OR to_key = {{key:String}})
          AND ((memory_key = {{key:String}} AND memory_sha256 = {{sha:String}})
               OR (target_key = {{key:String}} AND target_sha256 = {{sha:String}}))
        LIMIT {_ROWS_READ_CAP}
        """,
        params={"org": org, "ns": namespace, "key": key, "sha": sha},
    )


async def pending_kind_rows(
    org: str,
    namespace: str,
    *,
    exclude_keys: Sequence[str],
    now: datetime,
    limit: int = _PENDING_KINDS,
    ch: _CHClient | None = None,
) -> list[tuple[str, str, str]]:
    """(key, kind, status) of the keys with a live pending kind suggestion whose row is not
    held, newest first, but `exclude_keys`: each key's newest suggestion."""
    rows = await (ch or _default_client()).query_all(
        """
        SELECT memory_key, argMax(suggested_kind, suggested_at) AS kind,
               argMax(suggested_status, suggested_at) AS status, max(suggested_at) AS at
        FROM loom.memory_suggestions FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND type = 'kind' AND state = 'pending' AND expires_at > {now:DateTime64(3)}
          AND held = 0 AND memory_key NOT IN {exclude:Array(String)}
        GROUP BY memory_key
        ORDER BY at DESC
        LIMIT {limit:UInt32}
        """,
        params={
            "org": org,
            "ns": namespace,
            "now": now,
            "exclude": list(exclude_keys),
            "limit": limit,
        },
    )
    return [(str(r["memory_key"]), str(r["kind"]), str(r["status"])) for r in rows]


# The suggestion versions that still hold the text of a redacted revision of a key at either
# end; spelled out so the mutation inventory sees it.
_REDACTED_TEXT_PURGE: Final = "ALTER TABLE loom.memory_suggestions DELETE"
_REDACTED_TEXT_WHERE: Final = """org = {org:String} AND namespace = {ns:String}
  AND (from_key = {key:String} OR to_key = {key:String})
  AND ((memory_key = {key:String} AND memory_sha256 = {sha:String})
       OR (target_key = {key:String} AND target_sha256 = {sha:String}))
  AND (reason != '' OR quote != '')"""


async def purge_redacted_text(
    org: str, namespace: str, key: str, sha: str, *, ch: _CHClient | None = None
) -> int:
    """Delete every version of a suggestion bound to the revision `sha` of `key` that still
    holds a reason or a quote, and answer how many there were. A pending version a refresh
    replaced and a decided suggestion's earlier versions keep their text until a merge or
    their own TTL; the count reads without FINAL, so it sees them, never the blank current
    version, and a second run submits nothing. A mutation waited for on every replica, so
    the bytes are gone when it returns; the counts read sequentially, so they see a version
    another replica just wrote."""
    scrub = Scrub(
        TABLE,
        _REDACTED_TEXT_PURGE,
        _REDACTED_TEXT_WHERE,
        {"org": org, "ns": namespace, "key": key, "sha": sha},
    )
    with sequential_reads():
        return (await run_scrubs([scrub], apply=True, ch=ch))[TABLE]
