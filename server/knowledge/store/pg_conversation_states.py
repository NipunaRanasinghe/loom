"""The saved state and tombstone of each conversation message under the Postgres authority:
`loom.conversation_states` in Postgres, one head per (org, namespace, thread_id, agent,
msg_id), published to ClickHouse's `loom.conversation_states`
(schemas/pg_migrations/054_conversation_states.sql; docs/architecture/storage-layout.md,
"Conversation state").

A head holds a message a user saved, the claim a flag-clearing unsave keeps, the release a
removing unsave leaves (`released_by`), or a tombstone. A tombstone nobody claimed or
released leaves Postgres once its projection row has landed (`delete_landed`), and the
projection keeps it; a release outlasts a later tombstone until retention or its releaser's
erasure takes the head. That erasure only clears a release no landed tombstone holds, and
the head stays.
`ts` is the newest `ts` of the message's rows that a writer read, and only rises; `version`
is the commit's clock in microseconds and rises with every write of a head, so the
projection's ReplacingMergeTree(version) orders the versions as Postgres committed them.

Each write enqueues its publication in its own transaction (`publish`): one job per
thread and saver, so a user's erasure cancels exactly the jobs of that user's heads. A
caller never passes a Postgres statement a key Postgres cannot store (`pg.unstorable`);
`latest_version` reads such a key's state from ClickHouse.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Sequence
from datetime import datetime
from typing import Any, NamedTuple

from server.core import cell_ch, jobs, pg, unconfirmed
from server.core.ch import get_client, own_write_reads, sequential_reads
from server.core.datetimes import as_aware_utc
from server.core.errors import BackendUnavailableError
from server.knowledge.domain.conversations import STATE_PUBLISH_KIND
from server.settings import settings

# A message key within a namespace: (thread_id, agent, msg_id).
Key = tuple[str, str, str]
# A head at the version a publication sent: (org, namespace, thread_id, agent, msg_id,
# version).
Sent = tuple[str, str, str, str, str, int]

# A saved head's widest index entry is its saver's (`conversation_states_by_user`, and
# `conversation_states_released` for its releaser): the org, the user and the key.
# Postgres refuses an entry over 2,704 bytes, so their text stays within this bound, which
# leaves room for the entry's and its columns' headers.
# not a setting: Postgres's btree entry limit fixes it
_KEY_MAX_BYTES = 2560

# The commit's clock in microseconds, from the epoch, so the session's time zone does not
# enter it.
_NOW_US = "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint"
# A changed head's version: the clock, or one past its last, so it always rises.
_NEXT = f"GREATEST({_NOW_US}, s.version + 1)"
_COLUMNS = (
    "s.org, s.namespace, s.thread_id, s.agent, s.msg_id, s.user_id, s.is_saved, s.saved_at, "
    "s.tombstoned_at, s.summary_msg_id, s.released_by, s.released_ts, s.ts, s.version"
)
_KEY = "s.org = $1 AND s.namespace = $2 AND s.thread_id = $3 AND s.agent = $4 AND s.msg_id = $5"

# A tombstone of each key ($3..$5, with its newest ts $6) not saved and not tombstoned.
_TOMBSTONE = f"""
INSERT INTO loom.conversation_states AS s (org, namespace, thread_id, agent, msg_id,
    tombstoned_at, summary_msg_id, ts, version)
SELECT $1, $2, k.thread_id, k.agent, k.msg_id, $7, $8, k.ts, {_NOW_US}
FROM unnest($3::text[], $4::text[], $5::text[], $6::timestamptz[])
    AS k(thread_id, agent, msg_id, ts)
ORDER BY k.thread_id, k.agent, k.msg_id
ON CONFLICT (org, namespace, thread_id, agent, msg_id) DO UPDATE SET
    tombstoned_at = EXCLUDED.tombstoned_at, summary_msg_id = EXCLUDED.summary_msg_id,
    ts = GREATEST(s.ts, EXCLUDED.ts), version = {_NEXT}
WHERE s.tombstoned_at IS NULL AND NOT s.is_saved
RETURNING {_COLUMNS}
"""
# A save by $6: the first saver of an unowned message takes it, and its own saver's next
# save keeps it; a tombstoned head refuses.
_CLAIM = f"""
INSERT INTO loom.conversation_states AS s (org, namespace, thread_id, agent, msg_id,
    user_id, is_saved, saved_at, ts, version)
VALUES ($1, $2, $3, $4, $5, $6, true, $7, $8, {_NOW_US})
ON CONFLICT (org, namespace, thread_id, agent, msg_id) DO UPDATE SET is_saved = true,
    user_id = EXCLUDED.user_id, released_by = '', released_ts = NULL,
    saved_at = coalesce(s.saved_at, EXCLUDED.saved_at), ts = GREATEST(s.ts, EXCLUDED.ts),
    version = {_NEXT}
WHERE s.user_id IN ('-', '', EXCLUDED.user_id) AND s.tombstoned_at IS NULL
RETURNING {_COLUMNS}
"""
# The key is among the messages of a user erasure that has not completed.
_ERASING = """
SELECT EXISTS (SELECT 1 FROM loom.erased_messages e JOIN loom.erasure_ledger l
    ON l.org = e.org AND l.id = e.erasure_id
    WHERE e.org = $1 AND e.namespace = $2 AND e.thread_id = $3 AND e.agent = $4
      AND e.msg_id = $5 AND l.completed_at IS NULL)
"""
# An unsave by $6 of a message it saved: the flag cleared, the claim kept.
_CLEAR = f"""
UPDATE loom.conversation_states s SET is_saved = false, saved_at = NULL, version = {_NEXT}
WHERE {_KEY} AND s.is_saved AND s.user_id = $6
RETURNING {_COLUMNS}
"""
# A removing unsave by $6: the head kept, unowned and naming its releaser and its `ts` at
# the release, the bound of the rows the unsave deleted.
_RELEASE = f"""
UPDATE loom.conversation_states s SET is_saved = false, saved_at = NULL, user_id = '-',
    released_by = $6, released_ts = s.ts, version = {_NEXT}
WHERE {_KEY} AND s.is_saved AND s.user_id = $6
RETURNING {_COLUMNS}
"""
# The unclaimed tombstone heads of the pairs a completed publication sent, each still at
# the version sent, locked in key order; those that hold no release are deleted. A released
# head is locked too: an erasure page of its releaser that holds it is waited for, and the
# release it cleared is read from the locked row.
_DELETE_LANDED = """
WITH picked AS (
    SELECT s.org, s.namespace, s.thread_id, s.agent, s.msg_id, s.released_by
    FROM loom.conversation_states s
    JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[])
        AS p(org, namespace, thread_id, agent, msg_id, version)
      ON s.org = p.org AND s.namespace = p.namespace AND s.thread_id = p.thread_id
     AND s.agent = p.agent AND s.msg_id = p.msg_id AND s.version = p.version
    WHERE s.tombstoned_at IS NOT NULL AND s.user_id = '-'
    ORDER BY 1, 2, 3, 4, 5 FOR UPDATE OF s
), gone AS (
    DELETE FROM loom.conversation_states s USING picked p
    WHERE p.released_by = '' AND s.org = p.org AND s.namespace = p.namespace
      AND s.thread_id = p.thread_id AND s.agent = p.agent AND s.msg_id = p.msg_id
    RETURNING 1
)
SELECT count(*) FROM gone
"""

# A key's tombstone in ClickHouse: a stamped row of the message, or a tombstone version in
# the projection.
_KEY_TOMBSTONED = (
    "org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String} "
    "AND agent = {agent:String} AND msg_id = {mid:String} AND tombstoned_at IS NOT NULL"
)
_TOMBSTONES = (
    f"(SELECT count() FROM loom.conversations WHERE {_KEY_TOMBSTONED}) "
    f"+ (SELECT count() FROM loom.conversation_states WHERE {_KEY_TOMBSTONED})"
)
# The same on every replica the cluster lists, and how many it lists ('' host).
_EVERY_REPLICA = (
    "SELECT h, p, n FROM clusterAllReplicas({cluster:String}, view(SELECT hostName() AS h, "
    f"tcpPort() AS p, {_TOMBSTONES} AS n)) "
    "UNION ALL SELECT '' AS h, toUInt16(0) AS p, count() AS n FROM (SELECT DISTINCT host_name, "
    "port FROM system.clusters WHERE cluster = {cluster:String}) "
    f"{cell_ch.CLUSTER_SQL}, select_sequential_consistency = 0"
)


class Head(NamedTuple):
    """A message's head as stored; times are aware UTC."""

    org: str
    namespace: str
    thread_id: str
    agent: str
    msg_id: str
    user_id: str
    is_saved: bool
    saved_at: datetime | None
    tombstoned_at: datetime | None
    summary_msg_id: str
    released_by: str
    released_ts: datetime | None
    ts: datetime
    version: int

    @property
    def key(self) -> Key:
        return self.thread_id, self.agent, self.msg_id

    @property
    def saver(self) -> str:
        """The user a publication of the head names, '-' for none: its saver, or its
        releaser while no tombstone holds it."""
        if self.user_id not in ("-", ""):
            return self.user_id
        if self.released_by and self.tombstoned_at is None:
            return self.released_by
        return "-"


def key_too_long(org: str, namespace: str, key: Key, user_id: str) -> bool:
    """Whether a head of `key` saved by `user_id` would make an index entry Postgres
    refuses. The text must be storable (`pg.unstorable`)."""
    return sum(len(part.encode()) for part in (org, namespace, *key, user_id)) > _KEY_MAX_BYTES


def headless(org: str, namespace: str, key: Key, user_id: str) -> bool:
    """Whether Postgres cannot store a head of `key` saved by `user_id`: text it cannot
    store, or a key too long for its indexes."""
    return pg.unstorable((org, namespace, *key, user_id)) or key_too_long(
        org, namespace, key, user_id
    )


def _head(row: Any) -> Head:
    return Head(**{field: row[field] for field in Head._fields})


class Claimed(NamedTuple):
    """A save's head, and its publication's job, held by the writer to send."""

    head: Head
    job: jobs.Job


class _Refused(Exception):
    """A claim's check found the key erased or tombstoned: its transaction rolls back."""


async def upsert_tombstones(
    conn: Any,
    org: str,
    namespace: str,
    keys: Iterable[tuple[str, str, str, datetime]],
    *,
    at: datetime,
    summary_msg_id: str = "",
) -> list[Head]:
    """Tombstone each key, each (thread_id, agent, msg_id, ts) with `ts` the newest of the
    message's rows the caller read, in `conn`'s transaction: a saved message and one
    tombstoned already are left as they are. `summary_msg_id` is the compaction summary
    the tombstones belong to, '' for an undo's. Returns the heads it changed, in key
    order; the caller counts and publishes those alone."""
    newest: dict[Key, datetime] = {}
    for thread_id, agent, msg_id, ts in keys:
        key = (thread_id, agent, msg_id)
        newest[key] = max(ts, newest.get(key, ts))
    if not newest:
        return []
    ordered = sorted(newest)
    rows = await conn.fetch(
        _TOMBSTONE,
        org,
        namespace,
        [k[0] for k in ordered],
        [k[1] for k in ordered],
        [k[2] for k in ordered],
        [newest[k] for k in ordered],
        at,
        summary_msg_id,
    )
    return sorted(map(_head, rows), key=lambda h: h.key)


async def claim_saved(
    org: str, namespace: str, key: Key, *, ts: datetime, user_id: str, at: datetime
) -> Claimed | None:
    """A save of `key` by `user_id` at `at`, with `ts` the newest of the message's rows the
    caller read: the head claimed, and its publication enqueued held, in one transaction.
    None when another user owns the message, it is tombstoned, or an erasure that has not
    completed took it (as CH-only answers a message another user owns).

    Both checks run after the upsert, while the transaction holds the key's row: an
    erasure page that committed while the upsert waited on its lock is seen by the next
    statement, and a tombstone whose head its landed publication deleted is in ClickHouse
    alone, inserted before that delete. The transaction stays open across the ClickHouse
    read, with the idle allowance of one read."""
    thread_id, agent, msg_id = key
    try:
        async with pg.transaction() as conn:
            await conn.execute(
                f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_read_ms()}"
            )
            row = await conn.fetchrow(
                _CLAIM, org, namespace, thread_id, agent, msg_id, user_id, at, ts
            )
            if row is None:
                return None
            if await conn.fetchval(_ERASING, org, namespace, thread_id, agent, msg_id):
                raise _Refused
            if await tombstoned(org, namespace, key):
                raise _Refused
            head = _head(row)
            (job,) = await publish(conn, org, namespace, [head], held=True)
    except _Refused:
        return None
    return Claimed(head, job)


async def tombstoned(org: str, namespace: str, key: Key) -> bool:
    """Whether ClickHouse holds a tombstone of `key`, read so that every acknowledged
    insert counts: one sequential read on one server and on SharedMergeTree; on a
    replicated cluster, where a sequential read waits only for quorum inserts, a read of
    every replica the cluster lists, which fails when one does not answer."""
    thread_id, agent, msg_id = key
    params = {"org": org, "ns": namespace, "tid": thread_id, "agent": agent, "mid": msg_id}
    client = get_client()
    listing = await unconfirmed.listing()
    if listing is None or listing.shared:
        with sequential_reads():
            row = await client.query_one(f"SELECT {_TOMBSTONES} AS n", params=params)
        return int((row or {}).get("n") or 0) > 0
    rows = await client.query_all(_EVERY_REPLICA, {**params, "cluster": listing.cluster})
    listed = max((int(r["n"]) for r in rows if not r["h"]), default=1)
    answers = {(str(r["h"]), int(r["p"])): int(r["n"]) for r in rows if r["h"]}
    if len(answers) < listed:
        raise BackendUnavailableError(
            "a ClickHouse replica did not answer the conversation tombstone check; retry"
        )
    return any(answers.values())


async def latest_version(org: str, namespace: str, key: Key) -> Head | None:
    """The key's latest version in ClickHouse's `loom.conversation_states`, read
    sequentially, as a head with no release (the projection carries none): all the saved
    state a key with no head has."""
    thread_id, agent, msg_id = key
    with own_write_reads():
        row = await get_client().query_one(
            "SELECT user_id, is_saved, saved_at, tombstoned_at, summary_msg_id, ts, version "
            "FROM loom.conversation_states WHERE org = {org:String} AND namespace = {ns:String} "
            "AND thread_id = {tid:String} AND agent = {agent:String} AND msg_id = {mid:String} "
            "ORDER BY version DESC LIMIT 1",
            params={"org": org, "ns": namespace, "tid": thread_id, "agent": agent, "mid": msg_id},
        )
    if row is None:
        return None
    return Head(
        org=org,
        namespace=namespace,
        thread_id=thread_id,
        agent=agent,
        msg_id=msg_id,
        user_id=str(row["user_id"]),
        is_saved=bool(row["is_saved"]),
        saved_at=as_aware_utc(row["saved_at"]),
        tombstoned_at=as_aware_utc(row["tombstoned_at"]),
        summary_msg_id=str(row["summary_msg_id"]),
        released_by="",
        released_ts=None,
        ts=as_aware_utc(row["ts"]),
        version=int(row["version"]),
    )


async def clear_saved(
    conn: Any, org: str, namespace: str, key: Key, *, user_id: str
) -> Head | None:
    """A flag-clearing unsave by `user_id` of a message it saved, in `conn`'s transaction:
    the claim is kept. None when the user has not saved it."""
    row = await conn.fetchrow(_CLEAR, org, namespace, *key, user_id)
    return None if row is None else _head(row)


async def release_saved(
    conn: Any, org: str, namespace: str, key: Key, *, user_id: str
) -> Head | None:
    """A removing unsave by `user_id` of a message it saved, in `conn`'s transaction: the
    head stays, unsaved and unowned, naming the user in `released_by`, and its publication
    supersedes the saved version in the projection. None when the user has not saved
    it."""
    row = await conn.fetchrow(_RELEASE, org, namespace, *key, user_id)
    return None if row is None else _head(row)


def _users(saver: str) -> dict[str, dict[str, Any]]:
    """A job's `users`, which a user's erasure finds it by: none for '-'."""
    return {} if saver == "-" else {saver: {}}


async def publish(
    conn: Any, org: str, namespace: str, heads: Sequence[Head], *, held: bool
) -> list[jobs.Job]:
    """Enqueue the heads' publication in `conn`'s transaction: one job per thread and saver
    (`Head.saver`), naming the thread at the payload's top level, the keys, and the saver
    under `users`. `held`: each job starts running under a delivery lease, for the writer
    to send once it commits (`state_publish.send`), and the jobs are returned; else they
    are ready for the delivery pass, and none is returned."""
    groups: dict[tuple[str, str], list[list[str]]] = {}
    for head in heads:
        groups.setdefault((head.thread_id, head.saver), []).append([head.agent, head.msg_id])
    out = []
    for (thread_id, saver), keys in sorted(groups.items()):
        payload = {"thread_id": thread_id, "keys": keys, "users": _users(saver)}
        if held:
            out.append(
                await jobs.enqueue_held(
                    org,
                    STATE_PUBLISH_KIND,
                    payload,
                    namespace=namespace,
                    lease_s=settings.pg_delivery_lease_seconds,
                    conn=conn,
                )
            )
        else:
            await jobs.enqueue(org, STATE_PUBLISH_KIND, payload, namespace=namespace, conn=conn)
    return out


async def delete_landed(conn: Any, sent: Collection[Sent]) -> int:
    """In the transaction that completes the publications that sent them, delete the
    unclaimed tombstone heads of `sent`, each still at the version sent, in statements of
    at most `pg_publish_insert_rows`: their projection rows have landed and keep the
    tombstones. A head a later write moved stays, and so does a released one: its release
    is what its releaser's erasure and a ClickHouse restore's re-run of the unsave read.
    Returns how many."""
    ordered = sorted(set(sent))
    page = settings.pg_publish_insert_rows
    deleted = 0
    for start in range(0, len(ordered), page):
        part = ordered[start : start + page]
        columns = [[s[i] for s in part] for i in range(6)]
        deleted += int(await conn.fetchval(_DELETE_LANDED, *columns) or 0)
    return deleted


async def read_by_keys(
    keys: Sequence[tuple[str, str, Key]], *, conn: Any = None
) -> dict[tuple[str, str, Key], Head]:
    """The heads of `keys`, each (org, namespace, key), in one statement, in `conn`'s
    transaction when given."""
    stored = sorted(set(keys))
    if not stored:
        return {}
    fetch = pg.fetch if conn is None else conn.fetch
    rows = await fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_states s "
        "JOIN unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) "
        "AS k(org, namespace, thread_id, agent, msg_id) ON s.org = k.org "
        "AND s.namespace = k.namespace AND s.thread_id = k.thread_id AND s.agent = k.agent "
        "AND s.msg_id = k.msg_id",
        [k[0] for k in stored],
        [k[1] for k in stored],
        [k[2][0] for k in stored],
        [k[2][1] for k in stored],
        [k[2][2] for k in stored],
    )
    return {(h.org, h.namespace, h.key): h for h in map(_head, rows)}


async def publication_pending(org: str, namespace: str, keys: Collection[Key]) -> bool:
    """Whether a ready or running publication of one of `keys` is unfinished: a replay of
    the write that enqueued it answers PUBLICATION_PENDING until it lands. One probe of
    `jobs_by_thread` per thread."""
    if not keys:
        return False
    ordered = sorted(set(keys))
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM unnest($4::text[], $5::text[], $6::text[]) "
            "AS k(thread_id, agent, msg_id) JOIN loom.jobs j ON j.org = $1 AND j.namespace = $2 "
            "AND j.kind = $3 AND (j.payload->>'thread_id') COLLATE \"C\" = k.thread_id "
            "WHERE j.state IN ('ready', 'running') "
            "AND j.payload->'keys' @> jsonb_build_array(jsonb_build_array(k.agent, k.msg_id)))",
            org,
            namespace,
            STATE_PUBLISH_KIND,
            [k[0] for k in ordered],
            [k[1] for k in ordered],
            [k[2] for k in ordered],
        )
    )


# --- read-your-writes -------------------------------------------------------------------


async def mark(pairs: Collection[tuple[str, str]]) -> None:
    """Record that a publication landed in each (org, namespace) of `pairs`, autocommit: a
    mark written within the last second is left as it is, so concurrent writers do not
    queue on it."""
    ordered = sorted(set(pairs))
    if not ordered:
        return
    await pg.execute(
        "INSERT INTO loom.conversation_marks AS m (org, namespace, written_at) "
        "SELECT o, n, now() FROM unnest($1::text[], $2::text[]) AS u(o, n) "
        "ON CONFLICT (org, namespace) DO UPDATE SET written_at = EXCLUDED.written_at "
        "WHERE m.written_at < EXCLUDED.written_at - interval '1 second'",
        [p[0] for p in ordered],
        [p[1] for p in ordered],
    )


async def marked_within(org: str, namespaces: Collection[str], window_s: float) -> bool:
    """Whether a publication landed in one of `namespaces` within `window_s` seconds."""
    return bool(
        await pg.fetchval(
            "SELECT EXISTS (SELECT 1 FROM loom.conversation_marks WHERE org = $1 "
            "AND namespace = ANY($2::text[]) AND written_at > now() - make_interval(secs => $3))",
            org,
            sorted(set(namespaces)),
            float(window_s),
        )
    )


# --- the retention walk -----------------------------------------------------------------


async def next_namespace(after: tuple[str, str]) -> tuple[str, str] | None:
    """The first (org, namespace) holding a head past `after`, a skip over the primary
    key."""
    row = await pg.fetchrow(
        "SELECT org, namespace FROM loom.conversation_states WHERE (org, namespace) > ($1, $2) "
        "ORDER BY org, namespace LIMIT 1",
        *after,
    )
    return None if row is None else (row["org"], row["namespace"])


async def oldest(org: str, namespace: str) -> datetime | None:
    """The oldest `ts` of the namespace's heads, by the age index."""
    oldest: datetime | None = await pg.fetchval(
        "SELECT min(ts) FROM loom.conversation_states WHERE org = $1 AND namespace = $2",
        org,
        namespace,
    )
    return oldest


async def delete_older(
    org: str, namespace: str, *, before_ts: datetime, before_version: int, limit: int
) -> int:
    """Delete up to `limit` of the namespace's heads older than `before_ts` and written
    before `before_version`, by the age index; returns how many."""
    return int(
        await pg.fetchval(
            "WITH gone AS (DELETE FROM loom.conversation_states WHERE ctid IN ("
            "SELECT ctid FROM loom.conversation_states WHERE org = $1 AND namespace = $2 "
            "AND ts < $3 AND version < $4 ORDER BY ts LIMIT $5 FOR UPDATE SKIP LOCKED) "
            "RETURNING 1) SELECT count(*) FROM gone",
            org,
            namespace,
            before_ts,
            before_version,
            limit,
        )
        or 0
    )


async def clock_us(conn: Any = None) -> int:
    """The Postgres clock in microseconds, as a head's version reads it, in `conn`'s
    transaction when given."""
    fetchval = pg.fetchval if conn is None else conn.fetchval
    return int(await fetchval(f"SELECT {_NOW_US}"))


# --- restores ---------------------------------------------------------------------------

# A full key, with its namespace: (org, namespace, thread_id, agent, msg_id).
FullKey = tuple[str, str, str, str, str]


async def page(after: FullKey | None, limit: int) -> list[Head]:
    """Up to `limit` heads past `after` in key order, every one from the start for None."""
    after = after or ("", "", "", "", "")
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_states s "
        "WHERE (s.org, s.namespace, s.thread_id, s.agent, s.msg_id) > ($1, $2, $3, $4, $5) "
        "ORDER BY s.org, s.namespace, s.thread_id, s.agent, s.msg_id LIMIT $6",
        *after,
        limit,
    )
    return [_head(r) for r in rows]


async def marked_since(
    since: datetime, after: tuple[str, str], limit: int
) -> list[tuple[str, str]]:
    """Up to `limit` namespaces, each (org, namespace), past `after` in key order whose
    mark is at or after `since`: a publication landed in each since then."""
    rows = await pg.fetch(
        "SELECT org, namespace FROM loom.conversation_marks WHERE (org, namespace) > ($1, $2) "
        "AND written_at >= $3 ORDER BY org, namespace LIMIT $4",
        *after,
        since,
        limit,
    )
    return [(r["org"], r["namespace"]) for r in rows]


async def compacted_since(since: datetime) -> list[Head]:
    """The heads a compaction tombstoned at or after `since`: one scan, run once by a
    restore."""
    rows = await pg.fetch(
        f"SELECT {_COLUMNS} FROM loom.conversation_states s "
        "WHERE s.tombstoned_at >= $1 AND s.summary_msg_id <> '' "
        "ORDER BY s.org, s.namespace, s.thread_id, s.agent, s.msg_id",
        since,
    )
    return [_head(r) for r in rows]


# The columns a write-back takes from the projection.
_WRITTEN_BACK = (
    "org",
    "namespace",
    "thread_id",
    "agent",
    "msg_id",
    "user_id",
    "is_saved",
    "saved_at",
    "tombstoned_at",
    "summary_msg_id",
    "ts",
    "version",
)


# A version written back that a head's release outlasts: an unclaimed tombstone.
_KEEPS_RELEASE = "EXCLUDED.tombstoned_at IS NOT NULL AND EXCLUDED.user_id = '-'"


async def write_back(conn: Any, heads: Sequence[Head]) -> int:
    """Write each of `heads`, versions the projection holds, where the head is older or
    missing; returns how many changed. The projection carries no release, so a head
    written back holds none, except a released head that takes an unclaimed tombstone: it
    keeps its release, as a landing leaves it."""
    ordered = sorted(heads, key=lambda h: (h.org, h.namespace, h.key))
    if not ordered:
        return 0
    return int(
        await conn.fetchval(
            "WITH written AS (INSERT INTO loom.conversation_states AS s (org, namespace, "
            "thread_id, agent, msg_id, user_id, is_saved, saved_at, tombstoned_at, "
            "summary_msg_id, ts, version) SELECT * FROM unnest($1::text[], $2::text[], "
            "$3::text[], $4::text[], $5::text[], $6::text[], $7::bool[], $8::timestamptz[], "
            "$9::timestamptz[], $10::text[], $11::timestamptz[], $12::bigint[]) "
            "ON CONFLICT (org, namespace, thread_id, agent, msg_id) DO UPDATE SET "
            "user_id = EXCLUDED.user_id, is_saved = EXCLUDED.is_saved, "
            "saved_at = EXCLUDED.saved_at, tombstoned_at = EXCLUDED.tombstoned_at, "
            "summary_msg_id = EXCLUDED.summary_msg_id, "
            f"released_by = CASE WHEN {_KEEPS_RELEASE} THEN s.released_by ELSE '' END, "
            f"released_ts = CASE WHEN {_KEEPS_RELEASE} THEN s.released_ts END, "
            "ts = EXCLUDED.ts, version = EXCLUDED.version WHERE s.version < EXCLUDED.version "
            "RETURNING 1) SELECT count(*) FROM written",
            *[[getattr(h, f) for h in ordered] for f in _WRITTEN_BACK],
        )
        or 0
    )


async def delete_keys(conn: Any, keys: Collection[FullKey]) -> int:
    """Delete the heads of `keys`, in key order; returns how many."""
    ordered = sorted(set(keys))
    if not ordered:
        return 0
    return int(
        await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.conversation_states s USING unnest($1::text[], "
            "$2::text[], $3::text[], $4::text[], $5::text[]) AS k(org, namespace, thread_id, "
            "agent, msg_id) WHERE s.org = k.org AND s.namespace = k.namespace "
            "AND s.thread_id = k.thread_id AND s.agent = k.agent AND s.msg_id = k.msg_id "
            "RETURNING 1) SELECT count(*) FROM gone",
            *[[k[i] for k in ordered] for i in range(5)],
        )
        or 0
    )


async def undo_compaction(conn: Any, keys: Collection[FullKey], summary_msg_id: str) -> int:
    """Take back the tombstones of the compaction `summary_msg_id` on `keys`: a claimed
    or released head keeps its claim or release at a new version, any other goes.
    Returns how many."""
    ordered = sorted(set(keys))
    if not ordered:
        return 0
    columns = [[k[i] for k in ordered] for i in range(5)]
    match = (
        "s.org = k.org AND s.namespace = k.namespace AND s.thread_id = k.thread_id "
        "AND s.agent = k.agent AND s.msg_id = k.msg_id AND s.summary_msg_id = $6 "
        "AND s.tombstoned_at IS NOT NULL"
    )
    keys_sql = (
        "unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[]) "
        "AS k(org, namespace, thread_id, agent, msg_id)"
    )
    kept = await conn.fetchval(
        f"WITH kept AS (UPDATE loom.conversation_states s SET tombstoned_at = NULL, "
        f"summary_msg_id = '', version = {_NEXT} FROM {keys_sql} "
        f"WHERE {match} AND (s.user_id <> '-' OR s.released_by <> '') RETURNING 1) "
        "SELECT count(*) FROM kept",
        *columns,
        summary_msg_id,
    )
    gone = await conn.fetchval(
        f"WITH gone AS (DELETE FROM loom.conversation_states s USING {keys_sql} "
        f"WHERE {match} AND s.user_id = '-' AND s.released_by = '' RETURNING 1) "
        "SELECT count(*) FROM gone",
        *columns,
        summary_msg_id,
    )
    return int(kept or 0) + int(gone or 0)


# --- the first boot's copy of the saved state ---------------------------------------------

_COPY_WALK = ("walk_org", "walk_namespace", "walk_thread")


async def lock_copy(conn: Any) -> tuple[str, str, str] | None:
    """In `conn`'s transaction, the saved-state copy's walk row locked, so the pages of
    processes booting together queue: the last (org, namespace, thread_id) a page copied,
    ('', '', '') at the start, or None once the copy has ended."""
    await conn.execute(
        "INSERT INTO loom.saved_states_backfill (id) VALUES (true) ON CONFLICT (id) DO NOTHING"
    )
    row = await conn.fetchrow(
        "SELECT copied_through, walk_org, walk_namespace, walk_thread "
        "FROM loom.saved_states_backfill WHERE id FOR NO KEY UPDATE"
    )
    if row["copied_through"] is not None:
        return None
    org, namespace, thread_id = (json.loads(row[c]) if row[c] else "" for c in _COPY_WALK)
    return org, namespace, thread_id


async def advance_copy(conn: Any, last: tuple[str, str, str]) -> None:
    """Save `last`, the page's last thread, as JSON: a key Postgres cannot store as text
    still saves."""
    await conn.execute(
        "UPDATE loom.saved_states_backfill SET walk_org = $1, walk_namespace = $2, "
        "walk_thread = $3 WHERE id",
        *(json.dumps(part) for part in last),
    )


async def end_copy(conn: Any) -> None:
    await conn.execute(
        "UPDATE loom.saved_states_backfill SET copied_through = now(), walk_org = '', "
        "walk_namespace = '', walk_thread = '' WHERE id"
    )


async def copy_ended() -> bool:
    """Whether the saved-state copy has ended; no row is a copy not started."""
    return bool(
        await pg.fetchval("SELECT copied_through IS NOT NULL FROM loom.saved_states_backfill")
    )


async def insert_copied(conn: Any, heads: Sequence[Head]) -> list[Head]:
    """Insert the copied heads where no head of their key exists; returns those inserted,
    whose projection rows the copy sends. A key with a head keeps it: the copy runs again
    only after a Postgres restore to a point before it ended, and the head is newer."""
    if not heads:
        return []
    ordered = sorted(heads, key=lambda h: (h.org, h.namespace, h.key))
    rows = await conn.fetch(
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
        "user_id, is_saved, saved_at, ts, version) SELECT * FROM unnest("
        "$1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], "
        "$7::bool[], $8::timestamptz[], $9::timestamptz[], $10::bigint[]) "
        "ON CONFLICT DO NOTHING RETURNING org, namespace, thread_id, agent, msg_id",
        *[
            [getattr(h, f) for h in ordered]
            for f in (
                "org",
                "namespace",
                "thread_id",
                "agent",
                "msg_id",
                "user_id",
                "is_saved",
                "saved_at",
                "ts",
                "version",
            )
        ],
    )
    inserted = {(r["org"], r["namespace"], r["thread_id"], r["agent"], r["msg_id"]) for r in rows}
    return [h for h in ordered if (h.org, h.namespace, *h.key) in inserted]
