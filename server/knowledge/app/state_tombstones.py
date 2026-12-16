"""Conversation tombstones under the Postgres authority: a compaction and an undo page
commit each turn's tombstone as a Postgres head and publish it before they answer, where
ClickHouse-only stamps `tombstoned_at` with a waited mutation (docs/architecture/
storage-layout.md, "Conversation state").

A save still flags the turn's rows, so the caller holds the saved-message lock of the
threads and the rows are read again under it: a turn saved since the caller read it keeps
its rows live.

A key Postgres cannot store (`pg.unstorable`) has no head. Its tombstone version goes
straight into the projection, in a waited insert sent before the transaction of the other
keys commits: no save can claim such a key, so nothing needs a head to order against it.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from datetime import datetime

from server.core import pg
from server.core.datetimes import as_aware_utc
from server.core.pg_lease import PublicationPending
from server.knowledge.app import state_publish
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_conversation_states as states
from server.workers import pg_publish_jobs

# A turn read for its tombstone: (thread_id, agent, msg_id, ts), `ts` the newest of its rows
# the writer read.
Read = tuple[str, str, str, datetime]


def newest(rows: Sequence[Read]) -> list[Read]:
    """One entry per key, at the newest `ts` of its rows (a save racing an append can
    leave two), as aware UTC: ClickHouse reads it back naive."""
    out: dict[states.Key, datetime] = {}
    for thread_id, agent, msg_id, read_ts in rows:
        key = (thread_id, agent, msg_id)
        ts = as_aware_utc(read_ts)
        out[key] = max(ts, out.get(key, ts))
    return [(*key, ts) for key, ts in sorted(out.items())]


async def tombstone(
    org: str, namespace: str, rows: Sequence[Read], *, at: datetime, summary_msg_id: str = ""
) -> tuple[set[states.Key], PublicationPending | None]:
    """Tombstone the turns of `rows` at `at` and publish them, under the saved-message
    lock of their threads: the keys tombstoned (a key saved or tombstoned since the caller
    read it is not), and the PublicationPending the caller raises once its other writes
    are done, or None once the rows landed. `summary_msg_id` names the compaction summary,
    '' for an undo."""
    read = newest(rows)
    saved = await conversation_repo.saved_turns(org, namespace, [r[:3] for r in read])
    read = [r for r in read if r[:3] not in saved]
    if not read:
        return set(), None
    at = as_aware_utc(at)
    direct = [r for r in read if pg.unstorable(r[:3])]
    stored = [r for r in read if not pg.unstorable(r[:3])]
    async with pg.transaction() as conn:
        if direct:
            # The transaction waits on the direct insert, and on the read of the
            # projection's partition key the first insert into it makes.
            idle_ms = pg.idle_across_ch_ms(reads=1, writes=1)
            await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        heads = await states.upsert_tombstones(
            conn, org, namespace, stored, at=at, summary_msg_id=summary_msg_id
        )
        held = await states.publish(conn, org, namespace, heads, held=True)
        if direct:
            version = await states.clock_us(conn)
            await pg_publish_jobs.insert(
                state_publish.PROJECTION,
                [_row(org, namespace, r, at, summary_msg_id, version) for r in direct],
            )
    if direct:
        await states.mark({(org, namespace)})
    pending = None
    try:
        await state_publish.send(held)
    except PublicationPending as e:
        pending = e
    return {h.key for h in heads} | {r[:3] for r in direct}, pending


def _row(
    org: str, namespace: str, read: Read, at: datetime, summary_msg_id: str, version: int
) -> dict[str, object]:
    thread_id, agent, msg_id, ts = read
    head = states.Head(
        org=org,
        namespace=namespace,
        thread_id=thread_id,
        agent=agent,
        msg_id=msg_id,
        user_id="-",
        is_saved=False,
        saved_at=None,
        tombstoned_at=at,
        summary_msg_id=summary_msg_id,
        released_by="",
        released_ts=None,
        ts=ts,
        version=version,
    )
    return state_publish.head_row(head)


async def head_tombstoned(org: str, namespace: str, key: states.Key) -> bool:
    """Whether the head of `key` holds a tombstone. A save reads it under the lock before
    the projection: the projection shows a tombstone only once its publication lands, and
    the landing deletes the head only after that. A key Postgres cannot store has no head,
    and its tombstone is in the projection before the lock is released."""
    if pg.unstorable(key):
        return False
    head = (await states.read_by_keys([(org, namespace, key)])).get((org, namespace, key))
    return head is not None and head.tombstoned_at is not None


async def replayed(org: str, namespace: str, keys: Collection[states.Key]) -> None:
    """PublicationPending while a publication of one of `keys`, which the request read, has
    not landed: a replay of the write that enqueued it answers so until it does. A key
    Postgres cannot store has no publication job."""
    stored = [k for k in keys if not pg.unstorable(k)]
    if await states.publication_pending(org, namespace, stored):
        raise PublicationPending
