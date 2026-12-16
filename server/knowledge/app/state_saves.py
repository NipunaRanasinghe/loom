"""Saves and unsaves of a conversation message under the Postgres authority: the message's
head takes them (`pg_conversation_states`) and the writer publishes it before it answers,
where ClickHouse-only rewrites the message's rows with a waited mutation
(docs/architecture/storage-layout.md, "Conversation state").

A message whose head Postgres cannot store (text it cannot store, or a key too long for its
indexes) has no head, and a save of it is refused before any write. Its only saved state is
the one the boot copy put in the projection (`saved_boot`), so an unsave reads the saver
there and writes its next version there, as a tombstone of such a key does
(`state_tombstones`): no save can claim the key, so nothing needs a head to order against
it.
"""

from __future__ import annotations

from datetime import UTC, datetime

from server.core import jobs, pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError
from server.knowledge.app import state_publish
from server.knowledge.store import pg_conversation_states as states
from server.knowledge.store import pg_threads
from server.workers import pg_publish_jobs


def refuse_headless(org: str, namespace: str, key: states.Key, user_id: str) -> None:
    """ValidationError (422) for a save of a message whose head Postgres cannot store:
    naming the first field that holds text it cannot store or, for a key past the bytes its
    indexes take, the longest part of the key."""
    thread_id, agent, msg_id = key
    pg_threads.refuse_unstorable(
        conversation_id=thread_id, agent=agent, message_id=msg_id, user_id=user_id
    )
    if states.key_too_long(org, namespace, key, user_id):
        parts = {
            "org": org,
            "namespace": namespace,
            "conversation_id": thread_id,
            "agent": agent,
            "message_id": msg_id,
            "user_id": user_id,
        }
        longest = max(parts, key=lambda name: len(parts[name].encode()))
        raise ValidationError(
            f"{longest} is too long: the org, namespace, conversation_id, agent, message_id "
            "and user_id together pass the bytes Postgres can index",
            field=longest,
        )


async def claim(
    org: str, namespace: str, key: states.Key, *, ts: datetime, user_id: str
) -> list[jobs.Job] | None:
    """A save of `key` by `user_id`, `ts` the newest of the message's rows read: its held
    publication, or None when another user owns it, it is tombstoned, or an erasure that
    has not completed took it."""
    claimed = await states.claim_saved(
        org, namespace, key, ts=as_aware_utc(ts), user_id=user_id, at=datetime.now(UTC)
    )
    return None if claimed is None else [claimed.job]


async def headless_saver(org: str, namespace: str, key: states.Key) -> str | None:
    """The saver of a message whose head Postgres cannot store, from its latest version in
    the projection, where the boot copy put its save; None when that version is not
    saved."""
    latest = await states.latest_version(org, namespace, key)
    return latest.user_id if latest is not None and latest.is_saved else None


async def unsave(
    org: str, namespace: str, key: states.Key, *, user_id: str, remove: bool
) -> list[jobs.Job]:
    """An unsave of `key` by the user who saved it: the flag cleared with the claim kept,
    or, removing, the head released. Its held publication; none when the user has not
    saved it, or for a key with no head, whose unsaved version it inserted into the
    projection itself."""
    if states.headless(org, namespace, key, user_id):
        await _unsave_headless(org, namespace, key, user_id=user_id, remove=remove)
        return []
    async with pg.transaction() as conn:
        write = states.release_saved if remove else states.clear_saved
        head = await write(conn, org, namespace, key, user_id=user_id)
        if head is None:
            return []
        return await states.publish(conn, org, namespace, [head], held=True)


async def _unsave_headless(
    org: str, namespace: str, key: states.Key, *, user_id: str, remove: bool
) -> None:
    """The unsave of a message with no head, under the caller's saved-message lock: its
    latest projection version unsaved, keeping the claim or, removing, naming no user, as a
    published head of either reads there, in a waited insert at the Postgres clock. Nothing
    when that version is not saved by `user_id`, so no live version follows a tombstone."""
    latest = await states.latest_version(org, namespace, key)
    if latest is None or not latest.is_saved or latest.user_id != user_id:
        return
    unsaved = latest._replace(
        user_id="-" if remove else user_id,
        is_saved=False,
        saved_at=None,
        version=await states.clock_us(),
    )
    await pg_publish_jobs.insert(state_publish.PROJECTION, [state_publish.head_row(unsaved)])
    await states.mark({(org, namespace)})
