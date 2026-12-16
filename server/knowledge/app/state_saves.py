"""Saves and unsaves of a conversation message under the Postgres authority: the message's
head takes them (`pg_conversation_states`) and the writer publishes it before it answers,
where ClickHouse-only rewrites the message's rows with a waited mutation
(docs/architecture/storage-layout.md, "Conversation state").

A message whose head Postgres cannot store (text it cannot store, or a key too long for its
indexes) has no head, so it is neither saved nor unsaved: both refuse it before any write.
"""

from __future__ import annotations

from datetime import UTC, datetime

from server.core import jobs, pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError
from server.knowledge.store import pg_conversation_states as states
from server.knowledge.store import pg_threads


def refuse_headless(org: str, namespace: str, key: states.Key, user_id: str) -> None:
    """ValidationError (422) for a save or an unsave of a message whose head Postgres
    cannot store: naming the first field that holds text it cannot store, or the key's
    length past what its indexes take."""
    thread_id, agent, msg_id = key
    pg_threads.refuse_unstorable(
        conversation_id=thread_id, agent=agent, message_id=msg_id, user_id=user_id
    )
    if states.key_too_long(org, namespace, key, user_id):
        raise ValidationError(
            "message_id is too long: with the org, namespace, conversation_id, agent and "
            "user_id it passes the bytes Postgres can index",
            field="message_id",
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


async def unsave(
    org: str, namespace: str, key: states.Key, *, user_id: str, remove: bool
) -> list[jobs.Job]:
    """An unsave of `key` by the user who saved it: the flag cleared with the claim kept,
    or, removing, the head released. Its held publication; none when the user has not
    saved it."""
    async with pg.transaction() as conn:
        write = states.release_saved if remove else states.clear_saved
        head = await write(conn, org, namespace, key, user_id=user_id)
        if head is None:
            return []
        return await states.publish(conn, org, namespace, [head], held=True)
