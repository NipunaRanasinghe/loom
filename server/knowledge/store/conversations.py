"""Repository for the loom.conversations table.

Conversations are append-only message logs scoped to (org, namespace,
agent, thread_id). One row per message; readers fetch a thread by id
or page through recent threads.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import AsyncIterator, Collection
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, NotRequired, TypedDict, cast

from pydantic import BaseModel, ConfigDict

from server.core import org_registry, pg
from server.core.ch import own_write_reads, sequential_reads
from server.core.ch_errors import WIDTH_MISMATCH_CODE, error_code
from server.core.ch_params import chunks
from server.core.ch_writes import batched_insert_settings, committed_insert_settings
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import OverloadedError
from server.core.repo_base import _CHClient, _default_client
from server.core.vectors import codes_state
from server.identity.domain.read_scope import ReadFilters, scope_where
from server.knowledge.domain import turn_liveness, turn_saves
from server.knowledge.domain.conversations import (
    EMBEDDED_EXCERPT_CHARS,
    LISTED_MARGIN_CHARS,
    THREAD_EXCERPT_CHARS,
    TITLE_REFUSED,
    ConversationRole,
    without_title_refused,
)
from server.knowledge.domain.session_reach import Reach, reach_sql
from server.knowledge.store import pg_conversation_states, pg_threads, thread_turns
from server.settings import settings

# The projection's rows a statement over one message, one thread or a list of threads reads
# for their tombstones (`turn_liveness`), bound as the statement binds its own rows.
_KEY_BOUND = (
    "org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String} "
    "AND agent = {agent:String} AND msg_id = {mid:String}"
)
_THREAD_BOUND = "org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String}"
_THREADS_BOUND = (
    "org = {org:String} AND namespace = {ns:String} AND thread_id IN {tids:Array(String)}"
)


def _live(bound: str) -> str:
    return turn_liveness.live_sql(bound, heads=pg.enabled())


@asynccontextmanager
async def saved_message_write_lock(org: str, namespace: str, thread_id: str) -> AsyncIterator[None]:
    """Serialize saved-state commits and embedding hand-offs for one thread."""
    from server.core.leases import LeaseBusy, LeaseLost, cluster_lease

    identity = json.dumps([org, namespace, thread_id], separators=(",", ":"))
    name = "conversation-saved:" + hashlib.sha256(identity.encode()).hexdigest()
    try:
        async with cluster_lease(name, ttl_s=30, wait_s=30):
            yield
    except (LeaseBusy, LeaseLost) as exc:
        raise OverloadedError("the conversation's saved state is busy; retry") from exc


class MessageRow(BaseModel):
    model_config = ConfigDict(frozen=True)

    org: str
    namespace: str
    agent: str
    thread_id: str
    msg_id: str
    role: ConversationRole
    content: str
    reasoning: str = ""
    user_id: str = "-"
    run_id: str = "-"
    metadata: str = "{}"
    tokens: int = 0
    ts: datetime
    # Whom the turn belongs to (`session_owner()`); '' for a turn written before writers
    # were recorded.
    writer: str = ""


class MessageInsert(BaseModel):
    model_config = ConfigDict(frozen=True)

    org: str
    namespace: str
    agent: str
    thread_id: str
    msg_id: str
    role: str
    content: str
    reasoning: str = ""
    user_id: str = "-"
    run_id: str = "-"
    metadata: str = "{}"
    tokens: int = 0
    # Set by conversation.save_message: the user picked this turn for search.
    is_saved: bool = False
    saved_at: datetime | None = None
    ts: datetime | None = None  # CH supplies now() when None
    # Whom the turn belongs to (`session_owner()`), which session reach compares; '' is nobody's.
    writer: str = ""


class ThreadRow(TypedDict):
    """A thread's live metadata row as `fetch_thread` reads it."""

    thread_id: str
    title: str
    metadata: str  # JSON-encoded
    run_id: str
    user_id: str
    created_at: datetime
    updated_at: datetime
    agent: str


class ThreadInsertRow(TypedDict):
    """A loom.conversation_threads version row. `tombstoned_at` is sent by the
    writers that replace a row (update, the titler) so the new version stays
    live; conversation.create leaves it to the column default."""

    org: str
    namespace: str
    agent: str
    thread_id: str
    title: str
    metadata: str
    run_id: str
    user_id: str
    created_at: datetime
    updated_at: datetime
    tombstoned_at: NotRequired[datetime | None]


class ConversationEmbeddingRow(TypedDict):
    org: str
    namespace: str
    agent: str
    thread_id: str
    msg_id: str
    role: str
    content_excerpt: str
    embedding_model: str
    embedding_dim: int
    embedding: list[float]
    user_id: str
    run_id: str
    embed_attempts: int
    embed_last_error: str
    embed_failed_at: datetime | None
    is_saved: bool
    saved_at: datetime | None
    ts: datetime
    # The turn's writer, copied from its message row.
    writer: str


def _hydrate(row: dict[str, Any]) -> MessageRow:
    return MessageRow(
        org=row.get("org", "") or "",
        namespace=row.get("namespace", "") or "",
        agent=row.get("agent", "") or "",
        thread_id=row.get("thread_id", "") or "",
        msg_id=row["msg_id"],
        role=row["role"],
        content=row["content"],
        reasoning=row.get("reasoning", "") or "",
        user_id=row.get("user_id", "-") or "-",
        run_id=row.get("run_id", "-") or "-",
        metadata=row.get("metadata", "{}") or "{}",
        tokens=int(row.get("tokens", 0) or 0),
        ts=row["ts"],
        writer=row.get("writer", "") or "",
    )


async def append(
    msg: MessageInsert,
    *,
    once_per_identity: bool = False,
    ch: _CHClient | None = None,
) -> None:
    """Append one message. ts defaults to now() at the CH side.

    `once_per_identity` derives the insert's deduplication token from the
    message's identity, so concurrent writers of one (thread_id, msg_id) land
    one row: the table's deduplication window keeps the first block and drops
    the rest. Only within a month's partition, and only while the first block's
    token is still in the window; a block whose rows were since deleted still
    drops a new one, which the caller re-reads to detect."""
    ch = ch or _default_client()
    row: dict[str, Any] = {
        "org": msg.org,
        "namespace": msg.namespace,
        "agent": msg.agent,
        "thread_id": msg.thread_id,
        "msg_id": msg.msg_id,
        "role": msg.role,
        "content": msg.content,
        "reasoning": msg.reasoning,
        "user_id": msg.user_id,
        "run_id": msg.run_id,
        "metadata": msg.metadata,
        "tokens": int(msg.tokens),
        "is_saved": msg.is_saved,
        "saved_at": msg.saved_at,
        "writer": msg.writer,
    }
    if msg.ts is not None:
        row["ts"] = msg.ts
    if once_per_identity:
        # Committed: a replicated table keeps the tokens of committed and of
        # buffered inserts apart, so every writer of an identity sends it alike.
        identity = "\x1f".join((msg.org, msg.namespace, msg.agent, msg.thread_id, msg.msg_id))
        insert_settings: dict[str, Any] = {
            **committed_insert_settings(),
            "insert_deduplication_token": "conversation-turn:"
            + hashlib.sha256(identity.encode()).hexdigest(),
        }
    else:
        insert_settings = batched_insert_settings()
    await ch.insert("loom.conversations", [row], settings=insert_settings)


async def message_exists(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    live_only: bool = False,
    ch: _CHClient | None = None,
) -> bool:
    """Whether a turn exists, including tombstones unless `live_only` is set.

    Append deduplication includes tombstones so a retry cannot recreate a deleted turn.
    """
    ch = ch or _default_client()
    with own_write_reads():
        row = await ch.query_one(
            f"""
            SELECT 1 AS ok FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND agent = {{agent:String}} AND thread_id = {{tid:String}}
              AND msg_id = {{mid:String}}
              AND ({_live(_KEY_BOUND)} OR NOT {{live_only:Bool}})
            LIMIT 1
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "mid": msg_id,
                "live_only": live_only,
            },
        )
    return bool(row and row.get("ok"))


class StoredMessage(BaseModel):
    """What conversation.save_message judges a stored (thread_id, msg_id) by,
    over every row it has (a racing append can leave two)."""

    model_config = ConfigDict(frozen=True)

    role: str
    content: str
    user_id: str = "-"
    run_id: str
    ts: datetime
    saved_at: datetime | None = None
    # Every distinct owner on the rows; '-' is an unowned transcript turn.
    owners: tuple[str, ...]
    tombstoned: bool
    # Rows not yet saved for `user_id` (unflagged, or owned by '-').
    unsaved: int
    # The latest row's writer, which a re-embed of the stored turn keeps.
    writer: str = ""


async def message_state(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    user_id: str,
    ch: _CHClient | None = None,
) -> StoredMessage | None:
    """The stored rows of (thread_id, msg_id) folded into one verdict, or None
    when no row exists. Matches the rows `message_exists` dedupes on, so
    save_message decides on the same rows an append would skip over."""
    ch = ch or _default_client()
    tombstoned = turn_liveness.tombstoned_sql(_KEY_BOUND, heads=pg.enabled())
    with own_write_reads():
        row = await ch.query_one(
            f"""
            SELECT count() AS n,
                   argMax(role, ts) AS role,
                   argMax(content, ts) AS content,
                   argMax(user_id, ts) AS last_user_id,
                   argMax(run_id, ts) AS run_id,
                   argMax(writer, ts) AS writer,
                   max(ts) AS last_ts,
                   max(saved_at) AS last_saved_at,
                   groupUniqArray(user_id) AS owners,
                   countIf({tombstoned}) > 0 AS tombstoned,
                   countIf(NOT is_saved OR user_id != {{uid:String}}) AS unsaved
            FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND agent = {{agent:String}} AND thread_id = {{tid:String}}
              AND msg_id = {{mid:String}}
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "mid": msg_id,
                "uid": user_id,
            },
        )
    if not row or not int(row["n"]):
        return None
    stored = StoredMessage(
        role=str(row["role"]),
        content=str(row["content"]),
        user_id=str(row.get("last_user_id") or "-"),
        run_id=str(row["run_id"]),
        ts=row["last_ts"],
        saved_at=row.get("last_saved_at"),
        owners=tuple(sorted(str(o) for o in row["owners"])),
        tombstoned=bool(row["tombstoned"]),
        unsaved=int(row["unsaved"]),
        writer=str(row.get("writer") or ""),
    )
    if not pg.enabled():
        return stored
    return _with_head(stored, await _head(org, namespace, (thread_id, agent, msg_id)), user_id)


async def _head(
    org: str, namespace: str, key: tuple[str, str, str]
) -> pg_conversation_states.Head | None:
    """The message's head; None for a key Postgres cannot store, which has none."""
    if pg.unstorable((org, namespace, *key)):
        return None
    return (await pg_conversation_states.read_by_keys([(org, namespace, key)])).get(
        (org, namespace, key)
    )


def _with_head(
    stored: StoredMessage, head: pg_conversation_states.Head | None, user_id: str
) -> StoredMessage:
    """Under the Postgres authority a message's saved state is its head's, exact at its
    commit, whatever the rows' flags say: its saver is one of the owners and the message's
    user, and its rows are saved for `user_id` only when the head is saved by that user."""
    saver = head.user_id if head is not None and head.user_id not in ("-", "") else ""
    saved = head is not None and head.is_saved
    return stored.model_copy(
        update={
            "user_id": saver or stored.user_id,
            "saved_at": to_naive_utc(head.saved_at) if saved and head is not None else None,
            "owners": tuple(sorted({*stored.owners, saver} - {""})),
            "tombstoned": stored.tombstoned
            or (head is not None and head.tombstoned_at is not None),
            "unsaved": 0 if saved and saver == user_id else 1,
        }
    )


class StoredEmbedding(BaseModel):
    """The live embedding rows of one message, as save_message repairs them."""

    model_config = ConfigDict(frozen=True)

    # Rows under the embedder the saved search ranks with that hold a vector; a
    # failed embed's placeholder (embedding_dim 0) is not one.
    current: int
    # Rows of any model not yet saved for `user_id`.
    unsaved: int
    # Rows another user owns, which a save for `user_id` must not take over.
    foreign: int
    # Include retired versions: a repair must replace them even on a slower clock.
    version_ts: datetime | None = None
    # Replacement-key-wide (any agent) counts for loom.conversation_embeddings,
    # whose ORDER BY (org, namespace, embedding_model, thread_id, msg_id) omits agent.
    key_current: int = 0
    key_foreign: int = 0
    # Another agent's live row under this key whose agent holds no live copy of this
    # exact turn (role and whole content) in loom.conversations. Two agents that
    # logged the identical turn share one row, which is no conflict; the row's
    # excerpt never decides it, since different turns can share any prefix.
    key_other_agent: int = 0
    # Another agent's live user or assistant turn under this key, in
    # loom.conversations, that is not this turn: its vector may not be written yet.
    key_other_turn: int = 0


async def embedding_state(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    user_id: str,
    embedding_model: str,
    role: str,
    content: str,
    ch: _CHClient | None = None,
) -> StoredEmbedding:
    """Whether the message has an embedding row under `embedding_model`, and how
    many of its live rows still lack the saved flag or the owner. `role` and
    `content` are the turn this agent holds under the key."""
    ch = ch or _default_client()
    # The message's copies under any agent, whose tombstones the turn reads.
    copies = _live(
        "org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String} "
        "AND msg_id = {mid:String}"
    )
    with own_write_reads():
        row = await ch.query_one(
            f"""
            WITH agent = {{agent:String}} AND tombstoned_at IS NULL AS live
            SELECT countIf(live AND embedding_model = {{model:String}}
                           AND embedding_dim > 0) AS current,
                   countIf(live AND (NOT is_saved OR user_id != {{uid:String}})) AS unsaved,
                   countIf(live AND user_id NOT IN ('-', '', {{uid:String}})) AS foreign,
                   countIf(tombstoned_at IS NULL AND embedding_model = {{model:String}}
                           AND embedding_dim > 0) AS key_current,
                   countIf(tombstoned_at IS NULL AND embedding_model = {{model:String}}
                           AND user_id NOT IN ('-', '', {{uid:String}})) AS key_foreign,
                   countIf(agent != {{agent:String}} AND tombstoned_at IS NULL
                           AND embedding_model = {{model:String}}
                           AND agent NOT IN (
                               SELECT agent FROM loom.conversations
                               WHERE org = {{org:String}} AND namespace = {{ns:String}}
                                 AND thread_id = {{tid:String}} AND msg_id = {{mid:String}}
                                 AND {copies} AND role = {{role:String}}
                                 AND lower(hex(SHA256(content))) = {{sha:String}}))
                           AS key_other_agent,
                   maxOrNullIf(ts, embedding_model = {{model:String}}) AS version_ts,
                   (SELECT count() FROM loom.conversations
                    WHERE org = {{org:String}} AND namespace = {{ns:String}}
                      AND thread_id = {{tid:String}} AND msg_id = {{mid:String}}
                      AND agent != {{agent:String}} AND {copies}
                      AND role IN ('user', 'assistant')
                      AND NOT (role = {{role:String}}
                               AND lower(hex(SHA256(content))) = {{sha:String}}))
                       AS key_other_turn
            FROM loom.conversation_embeddings FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND thread_id = {{tid:String}} AND msg_id = {{mid:String}}
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "mid": msg_id,
                "uid": user_id,
                "model": embedding_model,
                "role": role,
                # A digest keeps a long turn out of the query parameters.
                "sha": hashlib.sha256(content.encode()).hexdigest(),
            },
        )
    if not row:
        return StoredEmbedding(current=0, unsaved=0, foreign=0)
    return StoredEmbedding(
        current=int(row["current"]),
        unsaved=int(row["unsaved"]),
        foreign=int(row["foreign"]),
        version_ts=row.get("version_ts"),
        key_current=int(row.get("key_current") or 0),
        key_foreign=int(row.get("key_foreign") or 0),
        key_other_agent=int(row.get("key_other_agent") or 0),
        key_other_turn=int(row.get("key_other_turn") or 0),
    )


async def saved_message_owner(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    table: str = "loom.conversations",
    ch: _CHClient | None = None,
) -> str | None:
    """The owner of a live, saved row of (thread_id, msg_id), or None. A
    transcript append asks after its embedding row landed: a save that ran
    while the append was embedding marked the rows it could see, not this one."""
    if table not in SAVED_MESSAGE_TABLES:
        raise ValueError(f"not a saved-message table: {table}")
    if table == "loom.conversations" and pg.enabled():
        # The head, exact at its commit: its publication may not have landed yet.
        head = await _head(org, namespace, (thread_id, agent, msg_id))
        return head.user_id if head is not None and head.is_saved else None
    ch = ch or _default_client()
    final = " FINAL" if table == "loom.conversation_embeddings" else ""
    with own_write_reads():
        row = await ch.query_one(
            f"""
            SELECT user_id FROM {table}{final}
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND agent = {{agent:String}} AND thread_id = {{tid:String}}
              AND msg_id = {{mid:String}} AND is_saved AND tombstoned_at IS NULL
            LIMIT 1
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "mid": msg_id,
            },
        )
    return str(row["user_id"]) if row else None


SAVED_MESSAGE_TABLES = ("loom.conversations", "loom.conversation_embeddings")


def _embedding_versions(replace: str, where: str) -> str:
    """A new version of each of a turn's embedding rows that `where` selects, with the
    columns `replace` sets. It copies the row's latest version (`FINAL`, so a row handed to
    another agent's copy is that copy's) at its own `ts`, and the later insert wins the
    tie (`ReplacingMergeTree(ts)`). `where` runs in a subquery: beside the `REPLACE` it
    would read the replaced values."""
    return f"""
        INSERT INTO loom.conversation_embeddings
        SELECT * REPLACE ({replace})
        FROM (
            SELECT * FROM loom.conversation_embeddings FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND agent = {{agent:String}} AND thread_id = {{tid:String}}
              AND msg_id = {{mid:String}} AND {where}
        )
        """


async def mark_message_saved(
    table: str,
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    user_id: str,
    ch: _CHClient | None = None,
) -> None:
    """Flag the live rows of a stored turn in `table` (one of
    SAVED_MESSAGE_TABLES) as saved by `user_id`, leaving every other column —
    run_id included — as written. A synchronous mutation, so the next
    saved-message search sees it; rows already saved for the user are skipped.

    Only rows nobody owns ('-') or `user_id` owns are claimed. Under ClickHouse-only
    the mutation itself decides: mutations on a table apply in order, so of two saves
    claiming one unowned turn the first takes it and the second matches nothing. Under
    the Postgres authority an embedding row takes a version row instead, an insert of
    what a sequential read selects, so only `saved_message_write_lock`, which the
    callers hold, keeps two saves apart; a turn's rows are refused, since its head takes
    the save (`state_saves.claim`)."""
    if table not in SAVED_MESSAGE_TABLES:
        raise ValueError(f"not a saved-message table: {table}")
    if table == "loom.conversations" and pg.enabled():
        raise ValueError("under the Postgres authority a save claims the message's head")
    ch = ch or _default_client()
    params = {
        "org": org,
        "ns": namespace,
        "agent": agent,
        "tid": thread_id,
        "mid": msg_id,
        "uid": user_id,
        # bound: a replicated table refuses now64() in the ClickHouse-only mutation
        "at": naive_utc_now(),
    }
    if table == "loom.conversation_embeddings" and pg.enabled():
        sql = _embedding_versions(
            "true AS is_saved, {uid:String} AS user_id, "
            "coalesce(saved_at, {at:DateTime64(3, 'UTC')}) AS saved_at",
            "tombstoned_at IS NULL AND user_id IN ('-', '', {uid:String}) "
            "AND (NOT is_saved OR user_id != {uid:String})",
        )
        with sequential_reads():
            await ch.execute(sql, params)
        return
    await ch.execute(
        f"""
        ALTER TABLE {table}
        UPDATE is_saved = true, user_id = {{uid:String}},
               saved_at = coalesce(saved_at, {{at:DateTime64(3, 'UTC')}})
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND agent = {{agent:String}} AND thread_id = {{tid:String}}
          AND msg_id = {{mid:String}} AND tombstoned_at IS NULL
          AND user_id IN ('-', '', {{uid:String}})
          AND (NOT is_saved OR user_id != {{uid:String}})
        SETTINGS mutations_sync = 2
        """,
        params=params,
    )


async def write_saved_embeddings(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    user_id: str,
    is_saved: bool,
    saved_at: datetime | None,
    ch: _CHClient,
) -> None:
    """Under the Postgres authority, after a ClickHouse restore: a version row of each
    live embedding row of a turn with the saver, flag and `saved_at` its head holds. The
    head decides then, so unlike `mark_message_saved` no owner check applies."""
    sql = _embedding_versions(
        "{saved:Bool} AS is_saved, {uid:String} AS user_id, "
        "{at:Nullable(DateTime64(3, 'UTC'))} AS saved_at",
        "tombstoned_at IS NULL",
    )
    params = {
        "org": org,
        "ns": namespace,
        "agent": agent,
        "tid": thread_id,
        "mid": msg_id,
        "uid": user_id,
        "saved": is_saved,
        "at": saved_at,
    }
    with sequential_reads():
        await ch.execute(sql, params)


async def unsave_message(
    table: str,
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    user_id: str,
    remove: bool,
    when: datetime,
    ch: _CHClient | None = None,
) -> None:
    """Withdraw `user_id`'s saved rows of a turn in `table` (one of
    SAVED_MESSAGE_TABLES): clear the flag, or remove an unrecorded transcript
    and retire its vector. Only rows saved by that user change. The synchronous
    mutation makes the next saved-message search omit the turn. Under the Postgres
    authority an embedding row takes a version row instead, as `mark_message_saved`
    writes it."""
    if table not in SAVED_MESSAGE_TABLES:
        raise ValueError(f"not a saved-message table: {table}")
    ch = ch or _default_client()
    embeddings = table == "loom.conversation_embeddings"
    removing_embedding = remove and embeddings
    if removing_embedding:
        # One vector can index another agent's live copy of this turn.
        await tombstone_embeddings(
            org,
            namespace,
            agent,
            thread_id,
            msg_ids=[msg_id],
            when=when,
            preserve_saved=False,
            ch=ch,
        )
    params = {
        "org": org,
        "ns": namespace,
        "agent": agent,
        "tid": thread_id,
        "mid": msg_id,
        "uid": user_id,
        "when": when,
    }
    if embeddings and pg.enabled():
        replace = "false AS is_saved, NULL AS saved_at"
        where = "is_saved AND user_id = {uid:String}"
        if remove:
            replace += ", {when:DateTime} AS tombstoned_at"
        else:
            where = "tombstoned_at IS NULL AND " + where
        with sequential_reads():
            await ch.execute(_embedding_versions(replace, where), params)
        return
    if table == "loom.conversations" and pg.enabled():
        # The head takes the unsave (`state_saves`); a removing one deletes the rows the
        # claim covered, which keep the user their writer wrote.
        if remove:
            await ch.execute(
                """
                DELETE FROM loom.conversations
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND agent = {agent:String} AND thread_id = {tid:String}
                  AND msg_id = {mid:String} AND tombstoned_at IS NULL
                  AND user_id IN ('-', '', {uid:String})
                SETTINGS lightweight_deletes_sync = 2
                """,
                params=params,
            )
        return
    deleting = remove and table == "loom.conversations"
    tombstone = ", tombstoned_at = {when:DateTime}" if removing_embedding else ""
    statement = (
        f"DELETE FROM {table}"
        if deleting
        else f"ALTER TABLE {table} UPDATE is_saved = false, saved_at = NULL{tombstone}"
    )
    sync = "lightweight_deletes_sync" if deleting else "mutations_sync"
    live = "" if removing_embedding else "AND tombstoned_at IS NULL"
    await ch.execute(
        f"""
        {statement}
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND agent = {{agent:String}} AND thread_id = {{tid:String}}
          AND msg_id = {{mid:String}} {live}
          AND is_saved AND user_id = {{uid:String}}
        SETTINGS {sync} = 2
        """,
        params=params,
    )


async def list_saved_messages(
    org: str,
    namespace: str,
    agent: str,
    *,
    scope: ReadFilters,
    user_id: str,
    listed: int,
    conversation_id: str | None = None,
    before: tuple[datetime, str, str] | None = None,
    limit: int = 50,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """One page of `user_id`'s live saved messages, newest first, keyed by
    (saved_at, thread_id, msg_id). Grouped per message: a save racing a
    transcript append can leave two rows of one turn, and a page lists it once.
    `before` is the last key of the previous page. `content` is the message's first
    `listed` characters, what the listing checks and cuts.

    Under the Postgres authority the saved keys and their `saved_at` are the user's
    claims in the projection, each confirmed on its latest version."""
    ch = ch or _default_client()
    if pg.enabled():
        return await _list_saved_from_states(
            org,
            namespace,
            agent,
            scope=scope,
            user_id=user_id,
            listed=listed,
            conversation_id=conversation_id,
            before=before,
            limit=limit,
            ch=ch,
        )
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "c.saved_at IS NOT NULL",
        "is_saved",
        "tombstoned_at IS NULL",
        "user_id = {uid:String}",
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "uid": user_id,
        "lim": int(limit),
        "listed": int(listed),
    }
    if agent not in ("*", "-"):
        where.append("agent = {agent:String}")
        params["agent"] = agent
    if conversation_id:
        where.append("thread_id = {tid:String}")
        params["tid"] = conversation_id
    where.extend(scope_where(scope, params))
    having = ""
    if before is not None:
        having = (
            "HAVING (saved_at, thread_id, msg_id) < "
            "({b_ts:DateTime64(3)}, {b_tid:String}, {b_mid:String})"
        )
        params.update(b_ts=before[0], b_tid=before[1], b_mid=before[2])
    return await ch.query_all(
        f"""
        SELECT thread_id, msg_id, any(role) AS role,
               argMax(substringUTF8(content, 1, {{listed:UInt32}}), ts) AS content,
               max(c.saved_at) AS saved_at
        FROM loom.conversations AS c
        WHERE {" AND ".join(where)}
        GROUP BY thread_id, msg_id
        {having}
        ORDER BY saved_at DESC, thread_id DESC, msg_id DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


_NAMESPACE_STATES = "org = {org:String} AND namespace = {ns:String}"


def _saver_scope(scope: ReadFilters, params: dict[str, Any]) -> list[str]:
    """`scope_where` over messages the user `{uid}` saved, under the Postgres authority:
    each one's user is its saver, so an own_user token reads them only as that user."""
    if not scope.narrowed:
        return []
    params["scope_uid"] = scope.user_id
    return ["{uid:String} = {scope_uid:String}"]


async def _list_saved_from_states(
    org: str,
    namespace: str,
    agent: str,
    *,
    scope: ReadFilters,
    user_id: str,
    listed: int,
    conversation_id: str | None,
    before: tuple[datetime, str, str] | None,
    limit: int,
    ch: _CHClient,
) -> list[dict[str, Any]]:
    bound = turn_saves.claimed_bound(_NAMESPACE_STATES, "{uid:String}")
    where = [
        "c.org = {org:String}",
        "c.namespace = {ns:String}",
        # A saved key's latest version holds no tombstone: a tombstone is terminal.
        turn_liveness.stamp_sql("c"),
        turn_saves.saved_by_sql("{uid:String}", bound, alias="c"),
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "uid": user_id,
        "lim": int(limit),
        "listed": int(listed),
    }
    if agent not in ("*", "-"):
        where.append("c.agent = {agent:String}")
        params["agent"] = agent
    if conversation_id:
        where.append("c.thread_id = {tid:String}")
        params["tid"] = conversation_id
    where.extend(_saver_scope(scope, params))
    having = ""
    if before is not None:
        having = (
            "HAVING (saved_at, thread_id, msg_id) < "
            "({b_ts:DateTime64(3)}, {b_tid:String}, {b_mid:String})"
        )
        params.update(b_ts=before[0], b_tid=before[1], b_mid=before[2])
    return await ch.query_all(
        f"""
        SELECT c.thread_id AS thread_id, c.msg_id AS msg_id, any(c.role) AS role,
               argMax(substringUTF8(c.content, 1, {{listed:UInt32}}), c.ts) AS content,
               max(states.{turn_saves.SAVED_AT}) AS saved_at
        FROM loom.conversations AS c{turn_saves.state_join(bound)}
        WHERE {" AND ".join(where)}
        GROUP BY thread_id, msg_id
        {having}
        ORDER BY saved_at DESC, thread_id DESC, msg_id DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


async def saved_message_ids(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_ids: list[str],
    *,
    scope: ReadFilters,
    user_id: str,
    ch: _CHClient | None = None,
) -> set[str]:
    """The ids among `msg_ids` of one thread that `user_id` has live saved rows for."""
    ch = ch or _default_client()
    if pg.enabled():
        return await _saved_ids_from_states(
            org, namespace, agent, thread_id, msg_ids, scope=scope, user_id=user_id, ch=ch
        )
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "thread_id = {tid:String}",
        "msg_id IN {mids:Array(String)}",
        "is_saved",
        "tombstoned_at IS NULL",
        "user_id = {uid:String}",
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "tid": thread_id,
        "mids": list(msg_ids),
        "uid": user_id,
    }
    if agent not in ("*", "-"):
        where.append("agent = {agent:String}")
        params["agent"] = agent
    where.extend(scope_where(scope, params))
    rows = await ch.query_all(
        f"""
        SELECT DISTINCT msg_id FROM loom.conversations
        WHERE {" AND ".join(where)}
        """,
        params=params,
    )
    return {str(r["msg_id"]) for r in rows}


async def _saved_ids_from_states(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_ids: list[str],
    *,
    scope: ReadFilters,
    user_id: str,
    ch: _CHClient,
) -> set[str]:
    bound = _THREAD_BOUND + " AND msg_id IN {mids:Array(String)}"
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "thread_id = {tid:String}",
        "msg_id IN {mids:Array(String)}",
        turn_liveness.stamp_sql(),
        turn_saves.saved_by_sql("{uid:String}", bound),
    ]
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "tid": thread_id,
        "mids": list(msg_ids),
        "uid": user_id,
    }
    if agent not in ("*", "-"):
        where.append("agent = {agent:String}")
        params["agent"] = agent
    where.extend(_saver_scope(scope, params))
    rows = await ch.query_all(
        f"SELECT DISTINCT msg_id FROM loom.conversations WHERE {' AND '.join(where)}",
        params=params,
    )
    return {str(r["msg_id"]) for r in rows}


async def namespace_logging_enabled(
    org: str,
    namespace: str,
    *,
    ch: _CHClient | None = None,
) -> bool:
    """Per-namespace conversation-logging switch (the Record conversations switch
    on the dashboard's Conversations page).

    Fails CLOSED: an absent namespace row or a NULL column means "not
    recording". Storing someone's chat transcripts is the kind of thing that
    must be asked for, and the two cases that reach the absent branch — a
    namespace written to before it was ever registered, and a NULL column —
    are both "nobody has expressed a preference": defaulting those to on would
    keep transcripts for a namespace whose owner never answered the question.

    Turn it on per namespace with `conversation.set_logging` or that switch.
    """
    ch = ch or _default_client()
    r = await ch.query_one(
        """
        SELECT conversation_logging_enabled AS e
        FROM loom.namespaces FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
        LIMIT 1
        """,
        params={"org": org, "ns": namespace},
    )
    if r is None or r.get("e") is None:
        return False
    return bool(r["e"])


async def session_reach_rows(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The directory facts session reach reads for each of `namespaces` that has a row:
    its owner, its Record conversations switch and its retention days, with the org's
    retention days beside them. Primary-key lookups on (org, namespace)."""
    ch = ch or _default_client()
    return await ch.query_all(
        """
        SELECT namespace, owner_email, conversation_logging_enabled, retention_days,
               (SELECT any(retention_days) FROM loom.org_retention FINAL
                WHERE org = {org:String}) AS org_retention_days
        FROM loom.namespaces FINAL
        WHERE org = {org:String} AND namespace IN {nss:Array(String)}
        LIMIT {n:UInt32}
        """,
        params={"org": org, "nss": list(namespaces), "n": len(namespaces)},
    )


async def insert_thread(
    row: ThreadInsertRow,
    *,
    ch: _CHClient | None = None,
) -> None:
    """Insert one loom.conversation_threads row. Used by
    conversation.create — RMT(updated_at) collapses on (org, ns, agent,
    thread_id), so re-create on the same tuple updates title/metadata."""
    ch = ch or _default_client()
    await ch.insert(
        "loom.conversation_threads",
        [cast(dict[str, Any], row)],
        settings=committed_insert_settings(),
    )


async def fetch_thread(
    org: str,
    namespace: str,
    agent: str | None,
    thread_id: str,
    *,
    ch: _CHClient | None = None,
) -> ThreadRow | None:
    """Return the thread-level metadata row, or None if absent. `agent=None`
    reads it whoever owns it (a thread is one row per thread_id).

    `loom.conversation_threads` is ReplacingMergeTree(updated_at) so
    FINAL collapses earlier (title/metadata) versions; we read the
    latest. `metadata` arrives as a JSON-encoded string — callers parse
    if they need structure (the handler does).
    """
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "tid": thread_id}
    agent_clause = ""
    if agent is not None:
        agent_clause = "AND agent = {agent:String}"
        params["agent"] = agent
    row = await ch.query_one(
        f"""
        SELECT thread_id, title, metadata, run_id, user_id, created_at, updated_at, agent
        FROM loom.conversation_threads FINAL
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND thread_id = {{tid:String}}
          AND tombstoned_at IS NULL
          {agent_clause}
        LIMIT 1
        """,
        params=params,
    )
    return cast(ThreadRow | None, row)


async def insert_embedding(
    row: ConversationEmbeddingRow,
    *,
    ch: _CHClient | None = None,
) -> None:
    """Insert one loom.conversation_embeddings row: a turn conversation.append
    embeds, or the summary conversation.compact writes."""
    ch = ch or _default_client()
    insert_settings = embedding_insert_settings(row["embedding"])
    batched = insert_settings.get("async_insert") == 1
    try:
        await ch.insert(
            "loom.conversation_embeddings", [cast(dict[str, Any], row)], settings=insert_settings
        )
    except Exception as e:  # only a shared-flush width error (190) is resent; the rest re-raise
        if not (batched and error_code(e) == WIDTH_MISMATCH_CODE):
            raise
        # Another insert's vector failed the shared flush; this row is sent alone.
        await ch.insert(
            "loom.conversation_embeddings",
            [cast(dict[str, Any], row)],
            settings=committed_insert_settings(),
        )


def embedding_insert_settings(vector: list[float]) -> dict[str, Any]:
    """Batched when the column is plain, or when the vector fits the width the column
    is coded at and the served model writes that width. Committed otherwise (never
    probed, a model change or rebuild pending): a vector of another width fails the
    whole flush it is in (code 190), so it is sent alone."""
    table = "loom.conversation_embeddings"
    if codes_state.is_coded(table, "embedding") is False:
        return batched_insert_settings()
    width = codes_state.stored_width(table, "embedding")
    if width == int(settings.embedding_dim) and len(vector) in (0, width):
        return batched_insert_settings()
    return committed_insert_settings()


# A thread metadata row that shows the titler's work: a title, or its mark that it
# refused one (`shows_titler_work` in Python). Binds `refused` to TITLE_REFUSED.
TITLED_ROW = "(title != '' OR JSONExtractBool(metadata, {refused:String}))"
# Thread metadata ClickHouse reads as a JSON object (`readable_metadata` in Python). The
# titler leaves a thread with any other alone: its refusal mark would replace it.
READABLE_METADATA = "(JSONType(metadata) = 'Object')"


async def untitle_emptied_threads(
    org: str,
    namespace: str,
    thread_ids: Collection[str],
    *,
    when: datetime,
    ch: _CHClient | None = None,
) -> None:
    """Blank the title, and drop the titler's refusal mark, of each of `thread_ids` that
    holds no live turn of any agent: the titler wrote them from the turns just removed.
    The row stays live, so the titler titles the thread again once turns reach it. A new
    ReplacingMergeTree(updated_at) version per row, not a mutation; an equal `updated_at`
    keeps the later insert. Under the Postgres authority the thread heads are blanked
    (`pg_threads.untitle`) and their publications carry it here."""
    if not thread_ids:
        return
    ch = ch or _default_client()
    if pg.enabled():
        # The titles are the heads': ClickHouse finds the emptied threads, Postgres blanks.
        live = await thread_turns.live_threads(org, namespace, thread_ids, ch=ch)
        await pg_threads.untitle(org, namespace, set(thread_ids) - live)
        return
    # Sequential: a title another replica wrote, and the turns' waited tombstones.
    with sequential_reads():
        rows = await ch.query_all(
            f"""
            SELECT {_THREAD_COLUMNS} FROM loom.conversation_threads FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND thread_id IN {{tids:Array(String)}} AND tombstoned_at IS NULL
              AND {TITLED_ROW}
              AND thread_id NOT IN (
                  SELECT thread_id FROM loom.conversations
                  WHERE org = {{org:String}} AND namespace = {{ns:String}}
                    AND thread_id IN {{tids:Array(String)}} AND tombstoned_at IS NULL
              )
            """,
            params={
                "org": org,
                "ns": namespace,
                "tids": sorted(thread_ids),
                "refused": TITLE_REFUSED,
            },
        )
    if rows:
        untitled = [
            {
                **r,
                "title": "",
                "metadata": without_title_refused(r["metadata"]),
                "updated_at": max(when, r["updated_at"]),
            }
            for r in rows
        ]
        await ch.insert("loom.conversation_threads", untitled, settings=committed_insert_settings())


# One turn of a thread, however many agents logged it: its id and its content, since a
# msg_id is unique per agent only and a client may number its own turns. The content hash
# also orders two turns that share a millisecond and an id; the page cursor carries only
# (ts, msg_id), so a page boundary that falls between two such turns skips the second.
# The cursor is a wire format the other build of a rollout reads, so carrying the hash
# too is a change under docs/architecture/rolling-upgrades.md, rule 4.
TURN = "msg_id, cityHash64(content)"


async def list_thread(
    org: str,
    namespace: str,
    agent: str | None,
    thread_id: str,
    *,
    run_id: str | None = None,
    after: tuple[datetime, str] | None = None,
    limit: int = 500,
    order: str = "asc",
    reach: Reach,
    ch: _CHClient | None = None,
) -> list[MessageRow]:
    """Ordered messages within one thread that the caller's `reach` holds, with optional
    cursor pagination.

    `after`: `(ts, msg_id)` of the previous page's last row — returns
    only messages strictly after it. `run_id`: restrict to one agent run.
    `agent=None`: every agent's messages in the thread, a turn two agents both
    logged once.
    `order`: `asc` (oldest first, the default) or `desc` (newest first —
    the thread's tail; `after` is an ascending cursor and is not combined
    with it).
    """
    direction = "DESC" if str(order).lower() == "desc" else "ASC"
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "tid": thread_id,
        "limit": int(limit),
    }
    where = [
        "org = {org:String}",
        "namespace = {ns:String}",
        "thread_id = {tid:String}",
        _live(_THREAD_BOUND),
        reach_sql(reach, params),
    ]
    if agent is not None:
        where.append("agent = {agent:String}")
        params["agent"] = agent
    page_where: list[str] = []
    if after is not None:
        ts_after, msg_after = after
        page_where.append(
            "(ts, msg_id) > (toDateTime64({ts:String}, 3, 'UTC'), {mid:String})",
        )
        # A basic-mode `toDateTime64` reads `YYYY-MM-DD hh:mm:ss.fff`; the
        # `+00:00` suffix `isoformat()` puts on an aware datetime is a parse
        # error on the deployed build (26.8.1: code 6), so the cursor is
        # rendered as a naive UTC literal, the way audit.list renders its own.
        if ts_after.tzinfo is not None:
            ts_after = ts_after.astimezone(UTC).replace(tzinfo=None)
        millis = f"{ts_after.microsecond // 1000:03d}"
        params["ts"] = ts_after.strftime("%Y-%m-%d %H:%M:%S.") + millis
        params["mid"] = msg_after
    if run_id is not None:
        where.append("run_id = {run_id:String}")
        params["run_id"] = run_id

    columns = """org, namespace, agent, thread_id, msg_id, role, content,
               reasoning, user_id, run_id, metadata, tokens, ts, writer"""
    if agent is not None:
        # One agent's read pages its own rows as stored, in the one WHERE; its count is
        # the same rows (count_thread_msgs).
        where += page_where
        page_where = []
    source = f"loom.conversations WHERE {' AND '.join(where)}"
    if agent is None:
        # Two agents logging the same turn store it under one content-hashed msg_id. A
        # read across agents keeps each turn's first copy before it pages, so a later
        # copy never slips past the cursor onto the next page. That reads the thread
        # from its start on every page: a thread is one key prefix, and the copy before
        # the cursor is what says a later one is not a new turn.
        source = f"""(
            SELECT {columns} FROM {source}
            ORDER BY ts ASC, msg_id ASC, cityHash64(content) ASC, agent ASC
            LIMIT 1 BY {TURN}
        )"""
    order_by = f"ts {direction}, msg_id {direction}, cityHash64(content) {direction}"
    sql = f"""
        SELECT {columns}
        FROM {source}
        {"WHERE " + " AND ".join(page_where) if page_where else ""}
        ORDER BY {order_by}
        LIMIT {{limit:UInt32}}
        """
    if pg.enabled():
        # Each message shows its saver as its user, as a save's rewrite shows it
        # ClickHouse-only (`turn_saves`).
        picked = ", ".join(
            f"{turn_saves.user_column('c')} AS user_id" if c == "user_id" else f"c.{c} AS {c}"
            for c in (part.strip() for part in columns.split(","))
        )
        joined = turn_saves.state_join(_THREAD_BOUND)
        sql = f"SELECT {picked} FROM ({sql}) AS c{joined} ORDER BY {order_by}"
    rows = await ch.query_all(sql, params=params)
    return [_hydrate(r) for r in rows]


async def count_thread_msgs(
    org: str,
    namespace: str,
    agent: str | None,
    thread_id: str,
    *,
    reach: Reach,
    ch: _CHClient | None = None,
) -> int:
    """Turns in one (org, ns, agent, thread_id) that the caller's `reach` holds: the rows
    its list pages through. `agent=None` counts every agent's distinct turns (`TURN`): two
    agents logging the same turn store it under one content-hashed id, which a
    read across agents shows once.

    Used by `conversation.get` to populate `msg_count` whether or not
    the caller asked for the messages payload.
    """
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "tid": thread_id}
    reach_clause = reach_sql(reach, params)
    agent_clause = ""
    if agent is not None:
        agent_clause = "AND agent = {agent:String}"
        params["agent"] = agent
    turns = "count()" if agent is not None else f"uniqExact({TURN})"
    row = await ch.query_one(
        f"""
        SELECT {turns} AS n
        FROM loom.conversations
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND thread_id = {{tid:String}}
          AND {_live(_THREAD_BOUND)}
          AND {reach_clause}
          {agent_clause}
        """,
        params=params,
    )
    return int(row["n"]) if row else 0


async def recent_threads(
    org: str,
    namespace: str,
    *,
    window_days: int,
    limit: int,
    offset: int = 0,
    agent: str | None = None,
    count_turns: bool = True,
    last_turn: bool = True,
    reach: Reach,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The namespace's threads with a live message in the caller's `reach` in the window.
    Most recent first, ties by thread_id; `offset` skips that many. Each carries its message
    count, first/last seen and last turn, all read from the turns in reach. `count_turns`:
    the message count is the thread's distinct turns, as an opened thread shows; off, the
    window's raw row count (for a caller that does not read the count). `last_turn`: the
    latest message's agent (`last_agent`), role and first
    `THREAD_EXCERPT_CHARS + LISTED_MARGIN_CHARS` characters (`last_content`, so the listing
    can check them for a high shape before it cuts the excerpt); off, they are empty. With
    both off, the page's threads are not read whole."""
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "wd": window_days,
        "lim": limit,
        "off": offset,
    }
    # Both statements: a thread with no turn in reach is not listed, and the count and the
    # last turn of a listed one are read from the turns in reach.
    reach_clause = reach_sql(reach, params)
    agent_clause = ""
    if agent:
        agent_clause = " AND agent = {agent:String}"
        params["agent"] = agent
    if pg.enabled():
        page = await _recent_live_threads(ch, params, reach_clause + agent_clause)
        return await _with_turns(
            ch,
            params,
            page,
            reach_clause,
            agent_clause,
            count_turns=count_turns,
            last_turn=last_turn,
        )
    rows = await ch.query_all(
        f"""
        SELECT
            thread_id,
            count()                                          AS msg_count,
            min(ts)                                          AS first_seen,
            max(ts)                                          AS last_seen
        FROM loom.conversations
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND ts > now() - toIntervalDay({{wd:UInt32}})
          AND tombstoned_at IS NULL
          AND {reach_clause}
          {agent_clause}
        GROUP BY thread_id
        ORDER BY last_seen DESC, thread_id ASC
        LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}
        """,
        params=params,
    )
    return await _with_turns(
        ch, params, rows, reach_clause, agent_clause, count_turns=count_turns, last_turn=last_turn
    )


async def _with_turns(
    ch: _CHClient,
    params: dict[str, Any],
    rows: list[dict[str, Any]],
    reach_clause: str,
    agent_clause: str,
    *,
    count_turns: bool,
    last_turn: bool,
) -> list[dict[str, Any]]:
    """`recent_threads`' page `rows` with the message count and last turn each asks for."""
    blank = {"last_agent": "", "last_role": "", "last_content": ""}
    if not rows or not (count_turns or last_turn):
        return [{**r, **blank} for r in rows]
    # The count an opened thread shows (each thread whole, one per turn however many agents
    # logged it) and the last turn, for the page's threads only: an exact distinct count,
    # or every thread's last turn, over the whole window would hold every turn's key or
    # text in memory to rank threads it then drops. The last turn's agent, role and text
    # come from one argMax, `msg_id` breaking a `ts` tie, so they name the same turn.
    selected = ["thread_id"]
    if count_turns:
        count = "count()" if "agent" in params else f"uniqExact({TURN})"
        selected.append(f"{count} AS n")
    if last_turn:
        selected.append(
            "argMax((agent, toString(role), substringUTF8(content, 1, {listed:UInt32})),"
            " (ts, msg_id)) AS last_turn"
        )
    counted = await ch.query_all(
        f"""
        SELECT {", ".join(selected)}
        FROM loom.conversations
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND thread_id IN {{tids:Array(String)}}
          AND {_live(_THREADS_BOUND)}
          AND {reach_clause}
          {agent_clause}
        GROUP BY thread_id
        """,
        params={
            **params,
            "tids": [r["thread_id"] for r in rows],
            "listed": THREAD_EXCERPT_CHARS + LISTED_MARGIN_CHARS,
        },
    )
    by_thread = {r["thread_id"]: r for r in counted}
    out = []
    for r in rows:
        keyed = by_thread.get(r["thread_id"])
        if keyed is None:
            continue  # its last live turn was deleted between the two statements
        last_agent, last_role, last_content = keyed["last_turn"] if last_turn else ("", "", "")
        out.append(
            {
                **r,
                "msg_count": keyed["n"] if count_turns else r["msg_count"],
                "last_agent": last_agent,
                "last_role": last_role,
                "last_content": last_content,
            }
        )
    return out


# not a setting: the least a short page of `recent_threads` widens its candidates by
_RECENT_WIDEN = 4


async def _recent_live_threads(
    ch: _CHClient, params: dict[str, Any], terms: str
) -> list[dict[str, Any]]:
    """`recent_threads`' page under the Postgres authority, where a removed turn's rows
    carry no stamp. Candidate threads come from their unstamped rows, and the page from
    their live turns in the window: the candidates widen until the page's last thread sorts
    before every thread they leave out."""
    limit, offset = int(params["lim"]), int(params["off"])
    end = offset + limit
    asked = offset + 2 * limit
    recent = "ts > now() - toIntervalDay({wd:UInt32})"
    while True:
        candidates = await ch.query_all(
            f"""
            SELECT thread_id, max(ts) AS last_seen
            FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND {recent} AND {turn_liveness.stamp_sql()} AND {terms}
            GROUP BY thread_id
            ORDER BY last_seen DESC, thread_id ASC
            LIMIT {{asked:UInt32}}
            """,
            params={**params, "asked": asked},
        )
        kept: list[dict[str, Any]] = []
        for part in chunks([str(r["thread_id"]) for r in candidates]):
            kept += await ch.query_all(
                f"""
                SELECT thread_id, count() AS msg_count, min(ts) AS first_seen,
                       max(ts) AS last_seen
                FROM loom.conversations
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND thread_id IN {{tids:Array(String)}} AND {recent}
                  AND {_live(_THREADS_BOUND)} AND {terms}
                GROUP BY thread_id
                """,
                params={**params, "tids": part},
            )
        # Newest live turn first, ties by thread_id.
        kept.sort(key=lambda r: str(r["thread_id"]))
        kept.sort(key=lambda r: r["last_seen"], reverse=True)
        if len(candidates) < asked:
            break
        # A thread left out has no live turn newer than the last candidate's rows.
        if len(kept) >= end and _sorts_before(kept[end - 1], candidates[-1]):
            break
        asked *= max(_RECENT_WIDEN, math.ceil(2 * limit / max(len(kept), 1)))
    return kept[offset:end]


def _sorts_before(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether thread `a` comes no later than `b` in the list: newer first, ties by
    thread_id."""
    if a["last_seen"] != b["last_seen"]:
        return bool(a["last_seen"] > b["last_seen"])
    return str(a["thread_id"]) <= str(b["thread_id"])


async def thread_titles(
    org: str,
    namespace: str,
    thread_ids: list[str],
    *,
    ch: _CHClient | None = None,
) -> dict[str, str]:
    """thread_id → title of the live metadata rows among `thread_ids`. A point
    lookup, not a JOIN: FINAL on a JOIN side trips the new analyzer."""
    if not thread_ids:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT thread_id, title FROM loom.conversation_threads FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND thread_id IN {ids:Array(String)} AND tombstoned_at IS NULL
        """,
        params={"org": org, "ns": namespace, "ids": thread_ids},
    )
    return {str(t["thread_id"]): str(t.get("title") or "") for t in rows}


async def live_threads(
    org: str,
    namespace: str,
    thread_ids: list[str],
    *,
    reach: Reach,
    ch: _CHClient | None = None,
) -> set[str]:
    """Those of `thread_ids` that hold a live message in the namespace within the caller's
    `reach`, as `conversation.get` opens a thread from its turns in reach. A deleted or
    erased thread's tombstoned messages count for nothing. The caller binds a list that
    fits one parameter."""
    if not thread_ids:
        return set()
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "tids": thread_ids, "n": len(thread_ids)}
    reach_clause = reach_sql(reach, params)
    rows = await ch.query_all(
        f"""
        SELECT DISTINCT thread_id FROM loom.conversations
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND thread_id IN {{tids:Array(String)}} AND {_live(_THREADS_BOUND)}
          AND {reach_clause}
        LIMIT {{n:UInt32}}
        """,
        params=params,
    )
    return {str(r["thread_id"]) for r in rows}


async def live_turns(
    org: str,
    namespace: str,
    thread_ids: list[str],
    msg_ids: list[str],
    *,
    reach: Reach,
    ch: _CHClient | None = None,
) -> dict[str, set[str]]:
    """Of `thread_ids`, each that holds a live message in the namespace within the caller's
    `reach`, with those of `msg_ids` that name a live message of it in reach. A thread whose
    named messages were all deleted maps to an empty set. Each msg_id is matched in every
    thread, so the caller keeps of a thread's ids those it asked of that thread, and binds
    lists that fit one parameter."""
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "tids": thread_ids,
        "mids": msg_ids,
        "n": len(thread_ids),
    }
    reach_clause = reach_sql(reach, params)
    rows = await ch.query_all(
        f"""
        SELECT thread_id,
               groupUniqArrayIf(msg_id, msg_id IN {{mids:Array(String)}}) AS live_msgs
        FROM loom.conversations
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND thread_id IN {{tids:Array(String)}} AND {_live(_THREADS_BOUND)}
          AND {reach_clause}
        GROUP BY thread_id
        LIMIT {{n:UInt32}}
        """,
        params=params,
    )
    return {str(r["thread_id"]): {str(m) for m in r.get("live_msgs") or ()} for r in rows}


async def live_messages(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Every live message of one thread, oldest first, a compaction summary ahead of
    the turns at its `ts` (it sits at its first source's `ts`, so it leads the window it
    was written over). loom.conversations is a plain MergeTree: FINAL is illegal there
    (code 181), and conversation.append's existence check keeps msg_ids unique.

    Under the Postgres authority the read is sequential: a compaction that missed an
    earlier one's tombstones on a lagging replica would restate those turns again."""
    ch = ch or _default_client()
    params = {"org": org, "ns": namespace, "agent": agent, "tid": thread_id}
    bound = _THREAD_BOUND + " AND agent = {agent:String}"
    if pg.enabled():
        # Each turn's saved state and user are its key's latest version (`turn_saves`).
        with sequential_reads():
            return await ch.query_all(
                f"""
            SELECT c.msg_id AS msg_id, c.role AS role, c.content AS content, c.ts AS ts,
                   c.metadata AS metadata, {turn_saves.user_column("c")} AS user_id,
                   c.run_id AS run_id, states.{turn_saves.SAVED} AS is_saved,
                   c.writer AS writer
            FROM loom.conversations AS c{turn_saves.state_join(bound)}
            WHERE c.org = {{org:String}} AND c.namespace = {{ns:String}}
              AND c.agent = {{agent:String}} AND c.thread_id = {{tid:String}}
              AND {_live(bound, "c")}
            ORDER BY ts ASC,
              NOT (role = 'system' AND notEmpty(JSONExtractArrayRaw(metadata, 'compacted_from'))),
              msg_id ASC
            """,
                params=params,
            )
    live = _live(bound)
    return await ch.query_all(
        f"""
        SELECT msg_id, role, content, ts, metadata, user_id, run_id, is_saved, writer
        FROM loom.conversations
        WHERE org = {{org:String}}
          AND namespace = {{ns:String}}
          AND agent = {{agent:String}}
          AND thread_id = {{tid:String}}
          AND {live}
        ORDER BY ts ASC,
          NOT (role = 'system' AND notEmpty(JSONExtractArrayRaw(metadata, 'compacted_from'))),
          msg_id ASC
        """,
        params=params,
    )


async def removed_msg_ids(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_ids: Collection[str],
    writers: Collection[str],
    *,
    ch: _CHClient | None = None,
) -> set[str]:
    """Those of `msg_ids` whose turn in one agent's thread, written by one of `writers`,
    was removed and left its tombstone (`conversation.undo_import`, a compaction): the
    turns conversation.import answers `deleted` for, read on the rows its existence check
    reads. A turn a session delete or an erasure purged has no row left and is not among
    them. Another writer's turn is never read: its removal would answer whether it held a
    given text."""
    wanted = sorted({m for m in msg_ids if m})
    if not wanted or not writers:
        return set()
    ch = ch or _default_client()
    removed = turn_liveness.tombstoned_sql(
        _THREAD_BOUND + " AND agent = {agent:String} AND msg_id IN {mids:Array(String)}",
        heads=pg.enabled(),
    )
    with own_write_reads():
        rows = await ch.query_all(
            f"""
            SELECT DISTINCT msg_id FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND thread_id = {{tid:String}} AND agent = {{agent:String}}
              AND msg_id IN {{mids:Array(String)}}
              AND writer IN {{writers:Array(String)}}
              AND {removed}
            LIMIT {{n:UInt32}}
            """,
            params={
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "mids": wanted,
                "writers": sorted(set(writers)),
                "n": len(wanted),
            },
        )
    return {str(r["msg_id"]) for r in rows}


async def tombstone_messages(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_ids: list[str],
    *,
    when: datetime,
    ch: _CHClient | None = None,
) -> None:
    """Tombstone the named messages of one thread and their embeddings, so
    conversation.search stops returning them too. The messages mutation is
    synchronous, so the next read sees a coherent thread. Saved rows are checked
    by the mutation itself, including saves made while the summary was generated.
    Embeddings are tombstoned before the messages, so a retry repeats both; a
    second pass closes the race `tombstone_embedding_if_message_gone` describes."""
    ch = ch or _default_client()
    await tombstone_embeddings(org, namespace, agent, thread_id, msg_ids=msg_ids, when=when, ch=ch)
    for part in chunks(msg_ids):
        await ch.execute(
            """
            ALTER TABLE loom.conversations
            UPDATE tombstoned_at = {now:DateTime}
            WHERE org = {org:String}
              AND namespace = {ns:String}
              AND agent = {agent:String}
              AND thread_id = {tid:String}
              AND msg_id IN {ids:Array(String)}
              AND NOT is_saved
            SETTINGS mutations_sync = 2
            """,
            params={
                "now": when,
                "org": org,
                "ns": namespace,
                "agent": agent,
                "tid": thread_id,
                "ids": part,
            },
        )
    await tombstone_embeddings(org, namespace, agent, thread_id, msg_ids=msg_ids, when=when, ch=ch)


async def tombstone_embedding_if_message_gone(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    msg_id: str,
    *,
    ch: _CHClient | None = None,
) -> None:
    """Retire a late embedding if its source was removed while embedding ran.

    Unsave deletes unrecorded transcripts and a session delete purges its turns;
    compaction leaves tombstones.
    Reconciliation keeps a live peer's vector and identity in either case.
    """
    ch = ch or _default_client()
    gone = turn_liveness.removed_at_sql(_KEY_BOUND, heads=pg.enabled())
    with sequential_reads():
        row = await ch.query_one(
            f"""
            SELECT count() AS n, {gone} AS gone FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}} AND agent = {{agent:String}}
              AND thread_id = {{tid:String}} AND msg_id = {{mid:String}}
            """,
            params={"org": org, "ns": namespace, "agent": agent, "tid": thread_id, "mid": msg_id},
        )
    if row and (not row["n"] or row["gone"] is not None):
        await tombstone_embeddings(
            org,
            namespace,
            agent,
            thread_id,
            msg_ids=[msg_id],
            when=row["gone"] or datetime.now(UTC),
            ch=ch,
        )


# Rows written by build N-1 and by earlier builds hold the first 240 characters of the
# turn, and a re-embed keeps that excerpt. A row's excerpt is compared whole against a
# peer's content cut at this length and at EMBEDDED_EXCERPT_CHARS. It is not
# conversation_search_excerpt_chars, the cut a search hit shows.
_SHORT_EXCERPT_CHARS = 240  # not a setting: stored rows are matched at this length


def _peer_turns() -> str:
    """Live copies of the thread's turns that search indexes (user and assistant turns,
    and compaction summaries); `full` is the text append embeds. Under the Postgres
    authority a copy's saved state and user are its key's latest version
    (`turn_saves`), which a hand-off writes onto the embedding."""
    if pg.enabled():
        return f"""
    SELECT c.msg_id AS msg_id, c.agent AS agent, c.role AS role, c.run_id AS run_id,
      {turn_saves.user_column("c")} AS user_id, states.{turn_saves.SAVED} AS is_saved,
      states.{turn_saves.SAVED_AT} AS saved_at, c.writer AS writer, c.ts AS ts,
      substringUTF8(c.content, 1, {{embedded:UInt32}}) AS full
    FROM loom.conversations AS c{turn_saves.state_join(_THREAD_BOUND)}
    WHERE c.org = {{org:String}} AND c.namespace = {{ns:String}}
      AND c.thread_id = {{tid:String}}
      AND (c.agent != {{agent:String}} OR ({{preserve_saved:Bool}} AND states.{turn_saves.SAVED}))
      AND {_live(_THREAD_BOUND, "c")}
      AND (c.role IN ('user', 'assistant')
           OR (c.role = 'system'
               AND notEmpty(JSONExtractArrayRaw(c.metadata, 'compacted_from'))))
"""
    return f"""
    SELECT msg_id, agent, role, run_id, user_id, is_saved, saved_at, writer, ts,
      substringUTF8(content, 1, {{embedded:UInt32}}) AS full
    FROM loom.conversations
    WHERE org = {{org:String}} AND namespace = {{ns:String}}
      AND thread_id = {{tid:String}}
      AND (agent != {{agent:String}} OR ({{preserve_saved:Bool}} AND is_saved))
      AND {_live(_THREAD_BOUND)}
      AND (role IN ('user', 'assistant')
           OR (role = 'system' AND notEmpty(JSONExtractArrayRaw(metadata, 'compacted_from'))))
"""


def _peer_copies() -> str:
    """Each peer copy with the text a row would hold for it at either excerpt length."""
    return (
        "SELECT msg_id, agent, arrayJoin([full, substringUTF8(full, 1, {short:UInt32})])"
        " AS excerpt FROM (" + _peer_turns() + ")"
    )


_RECONCILE_ROUNDS = 8


def _unheld_embeddings(turns: str) -> str:
    """The thread's live embedding rows of the turns `turns` selects whose own agent
    holds no peer copy of them: `agent`'s rows, and rows handed to a peer that has
    since removed its copy."""
    return (
        "SELECT * FROM loom.conversation_embeddings FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND thread_id = {tid:String} AND tombstoned_at IS NULL AND "
        + turns
        + " AND (msg_id, content_excerpt, agent) NOT IN"
        " (SELECT msg_id, excerpt, agent FROM (" + _peer_copies() + "))"
    )


def _reconcile_sql(turns: str) -> str:
    """A version row for each unheld row: passed to the latest peer copy that holds
    it (its agent, role, run, user and writer, so it answers that copy's searches,
    reach and erasure), or tombstoned when none does. `matched` marks a join match: an unmatched
    row reads its default, 0 (any field of `holder`, the agent included, can be
    empty).

    The copy must hold the text the row's vector was built from (`embedded`). A row
    holding the 240-character cut of its own agent's message (a tombstoned one keeps
    its content) is taken as built from that message's longer cut, as append built it;
    a re-embed built it from the 240 characters, which the row cannot show, so a peer
    sharing only those does not take it. One holding exactly 240 characters with no
    such message to check could have been built from more, so it passes to nobody
    (`known = 0`)."""
    keep = "p.matched = 1 AND e.known = 1"
    own = "s.found = 1 AND u.content_excerpt = substringUTF8(s.src, 1, {short:UInt32})"
    return (
        "INSERT INTO loom.conversation_embeddings"
        " SELECT e.* EXCEPT (embedded, known) REPLACE ("
        f"if({keep}, p.holder.1, e.agent) AS agent, if({keep}, p.holder.2, e.role) AS role,"
        f" if({keep}, p.holder.3, e.run_id) AS run_id,"
        f" if({keep}, p.holder.4, e.user_id) AS user_id,"
        f" if({keep}, p.holder.5, e.is_saved) AS is_saved,"
        f" if({keep}, p.holder.6, e.saved_at) AS saved_at,"
        f" if({keep}, p.holder.7, e.writer) AS writer,"
        f" if({keep}, NULL, {{now:DateTime}}) AS tombstoned_at)"
        f" FROM (SELECT u.*, if({own}, s.src, u.content_excerpt) AS embedded,"
        f" ({own}) OR lengthUTF8(u.content_excerpt) != {{short:UInt32}} AS known"
        " FROM (" + _unheld_embeddings(turns) + ") AS u"
        " LEFT JOIN (SELECT agent, msg_id, 1 AS found,"
        " any(substringUTF8(content, 1, {embedded:UInt32})) AS src FROM loom.conversations"
        " WHERE org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String}"
        " GROUP BY agent, msg_id) AS s ON u.agent = s.agent AND u.msg_id = s.msg_id) AS e"
        " LEFT JOIN (SELECT msg_id, full, 1 AS matched,"
        " argMax((agent, role, run_id, user_id, is_saved, saved_at, writer), ts) AS holder"
        " FROM (" + _peer_turns() + ") GROUP BY msg_id, full) AS p"
        " ON e.msg_id = p.msg_id AND e.embedded = p.full"
    )


async def tombstone_embeddings(
    org: str,
    namespace: str,
    agent: str,
    thread_id: str,
    *,
    msg_ids: list[str],
    when: datetime,
    preserve_saved: bool = True,
    ch: _CHClient | None = None,
) -> None:
    """Tombstone the embeddings of `agent`'s turns `msg_ids` in one thread.

    The embeddings key has no agent, so a turn several agents logged is one row. It
    stays while another agent holds a live copy with the row's text, and passes to that
    copy when its own agent holds none. The reconcile copies the row with its `ts`, so
    the copy replaces it in its partition (the later insert wins a `ts` tie)."""
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "now": when,
        "org": org,
        "ns": namespace,
        "agent": agent,
        "tid": thread_id,
        "embedded": EMBEDDED_EXCERPT_CHARS,
        "short": _SHORT_EXCERPT_CHARS,
        "preserve_saved": preserve_saved,
    }
    turns = "msg_id IN {ids:Array(String)}"
    # Sequential reads: on a multi-replica service a lagging replica could miss a turn
    # appended just before, leaving its embedding live once its message is tombstoned.
    with sequential_reads():
        for part in chunks(msg_ids):
            bound = {**params, "ids": part}
            # A reconcile can read a peer's copy as live and land after that peer removed
            # its copy. So it repeats until a read taken after its last write finds no
            # unheld row; a round goes again only when a write landed on these turns
            # between its reconcile and that read.
            for _ in range(_RECONCILE_ROUNDS):
                await ch.execute(_reconcile_sql(turns), bound)
                if not await ch.query_all(
                    "SELECT 1 FROM (" + _unheld_embeddings(turns) + ") LIMIT 1", params=bound
                ):
                    break
            else:
                raise OverloadedError(
                    f"embeddings of thread {thread_id} kept changing; retry", retry_after_s=1
                )


async def titler_candidates(
    *,
    window_hours: int,
    min_turns: int,
    limit: int,
    exclude_orgs: Collection[str],
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Recent threads with at least `min_turns` live messages in namespaces that record
    conversations, untitled, not deleted, not marked `title_refused` and with metadata
    ClickHouse reads (`READABLE_METADATA`), most recent first; none of `exclude_orgs` (orgs
    whose model calls are switched off, and those `org_registry.work_refused` lists).

    Under the Postgres authority the first statement takes `2 x limit` candidates by their
    unstamped rows, and a second, bounded by the candidates, keeps those whose live turns
    still reach `min_turns`."""
    ch = ch or _default_client()
    heads = pg.enabled()
    params: dict[str, Any] = {
        "wh": window_hours,
        "mt": min_turns,
        "lim": 2 * limit if heads else limit,
        "refused": TITLE_REFUSED,
    }
    waiting = org_registry.ch_refused_sql("c.org", sorted(exclude_orgs), params, "off")
    candidates = await ch.query_all(
        f"""
        SELECT c.org AS org, c.namespace AS namespace, c.thread_id AS thread_id,
               argMax(c.agent, c.ts) AS agent, count() AS n, min(c.ts) AS created_at
        FROM loom.conversations AS c
        INNER JOIN loom.namespaces AS n FINAL
                ON c.org = n.org AND c.namespace = n.namespace
        WHERE n.active = true AND n.conversation_logging_enabled = true
          AND {turn_liveness.stamp_sql("c")}
          AND c.ts > now() - toIntervalHour({{wh:UInt32}}){waiting}
          -- Titled and deleted threads are not candidates: skipped after
          -- the LIMIT, they filled it every pass and older untitled
          -- threads were never reached. Nor is a thread marked
          -- title_refused: its title, or every opening turn, read as high.
          -- Nor one whose metadata the titler leaves alone.
          AND (c.org, c.namespace, c.thread_id) NOT IN (
              SELECT org, namespace, thread_id FROM loom.conversation_threads FINAL
              WHERE tombstoned_at IS NOT NULL OR title != ''
                 OR JSONExtractBool(metadata, {{refused:String}})
                 OR NOT {READABLE_METADATA}
          )
        GROUP BY c.org, c.namespace, c.thread_id
        HAVING n >= {{mt:UInt32}}
        ORDER BY max(c.ts) DESC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )
    if not heads or not candidates:
        return candidates
    keys = [(str(r["org"]), str(r["namespace"]), str(r["thread_id"])) for r in candidates]
    bound = "(org, namespace, thread_id) IN {keys:Array(Tuple(String, String, String))}"
    return await ch.query_all(
        f"""
        SELECT org, namespace, thread_id, argMax(agent, ts) AS agent, count() AS n,
               min(ts) AS created_at
        FROM loom.conversations
        WHERE {bound} AND ts > now() - toIntervalHour({{wh:UInt32}}) AND {_live(bound)}
        GROUP BY org, namespace, thread_id
        HAVING n >= {{mt:UInt32}}
        ORDER BY max(ts) DESC
        LIMIT {{lim:UInt32}}
        """,
        params={"keys": keys, "wh": window_hours, "mt": min_turns, "lim": limit},
    )


_THREAD_COLUMNS = (
    "org, namespace, agent, thread_id, title, metadata, run_id, user_id, "
    "created_at, updated_at, tombstoned_at"
)


async def thread_rows(
    keys: list[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str, str], ThreadInsertRow]:
    """The live version of each thread's metadata row, tombstoned or not, in
    one statement, keyed by (org, namespace, thread_id).

    No `tombstoned_at` filter: a deleted thread must read as deleted, not as
    untitled — otherwise a title write (tombstoned_at unset, newer
    updated_at) resurrects it under FINAL. Every column is read because a
    title write is a new ReplacingMergeTree(updated_at) version and must carry
    all of them forward.
    """
    if not keys:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        f"""
        SELECT {_THREAD_COLUMNS} FROM loom.conversation_threads FINAL
        WHERE (org, namespace, thread_id) IN {{keys:Array(Tuple(String, String, String))}}
        """,
        params={"keys": keys},
    )
    return {
        (str(r["org"]), str(r["namespace"]), str(r["thread_id"])): cast("ThreadInsertRow", r)
        for r in rows
    }


async def opening_turns(
    org: str, namespace: str, thread_id: str, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The first live user/assistant turns of a thread (any agent), oldest first."""
    ch = ch or _default_client()
    live = _live("org = {o:String} AND namespace = {ns:String} AND thread_id = {tid:String}")
    return await ch.query_all(
        f"""
        SELECT role, content FROM loom.conversations
        WHERE org = {{o:String}} AND namespace = {{ns:String}} AND thread_id = {{tid:String}}
          AND {live} AND role IN ('user', 'assistant')
        ORDER BY ts ASC, msg_id ASC
        LIMIT {{lim:UInt32}}
        """,
        params={"o": org, "ns": namespace, "tid": thread_id, "lim": limit},
    )


# The rows ClickHouse-only saved: what the first Postgres-mode boot copies into heads.
_SAVED_ROWS = (
    "is_saved AND tombstoned_at IS NULL AND (org, namespace, thread_id) > "
    "({after_org:String}, {after_ns:String}, {after_tid:String})"
)


async def saved_page(
    after: tuple[str, str, str], rows: int, *, ch: _CHClient | None = None
) -> tuple[list[dict[str, Any]], tuple[str, str, str] | None]:
    """The saved messages of the threads past `after` in the table's key order, about
    `rows` saved rows' worth, cut at a thread's end so no message spans two pages: one row
    per message key with its saver (the latest row's `user_id`), its first `saved_at`
    (`first_saved`) and its newest `ts` (`last_ts`). Also the page's last thread, None
    when the page is the table's last."""
    ch = ch or _default_client()
    params: dict[str, Any] = {
        "after_org": after[0],
        "after_ns": after[1],
        "after_tid": after[2],
        "skip": max(rows - 1, 0),
    }
    with sequential_reads():
        cut = await ch.query_one(
            f"SELECT org, namespace, thread_id FROM loom.conversations WHERE {_SAVED_ROWS} "
            "ORDER BY org, namespace, thread_id LIMIT 1 OFFSET {skip:UInt64}",
            params=params,
        )
        last = None if cut is None else (cut["org"], cut["namespace"], cut["thread_id"])
        upto = ""
        if last is not None:
            upto = (
                " AND (org, namespace, thread_id) <= "
                "({last_org:String}, {last_ns:String}, {last_tid:String})"
            )
            params.update(last_org=last[0], last_ns=last[1], last_tid=last[2])
        found = await ch.query_all(
            "SELECT org, namespace, thread_id, agent, msg_id, argMax(user_id, ts) AS user_id, "
            "coalesce(min(saved_at), max(ts)) AS first_saved, max(ts) AS last_ts "
            "FROM loom.conversations "
            f"WHERE {_SAVED_ROWS}{upto} "
            "GROUP BY org, namespace, thread_id, agent, msg_id "
            "ORDER BY org, namespace, thread_id, agent, msg_id",
            params=params,
        )
    return found, last
