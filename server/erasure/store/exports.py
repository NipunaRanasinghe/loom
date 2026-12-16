"""The reads behind `erasure.export`: a subject's rows per section."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from typing import Any, cast

from server.core import pg
from server.core.datetimes import to_naive_utc
from server.core.naming import NOT_RESERVED_PG, not_reserved_sql
from server.core.principals import COLLECTION_PREFIX
from server.core.repo_base import _CHClient, _default_client
from server.erasure.store.rows import (
    AgentEventExportRow,
    AuditExportRow,
    ChunkExportRow,
    ConversationExportRow,
    ConversationThreadExportRow,
    MemoryExportRow,
)
from server.knowledge.domain import turn_liveness, turn_saves
from server.memory.domain.content_keys import key_sql, open_row
from server.observability.store.event_reads import MASKED_EVENTS

# Export-side reads (data subject access request).


@dataclass(frozen=True)
class Shown:
    """The namespaces an export may show its caller, applied in each read before
    its LIMIT so hidden rows never take a visible row's place: none of
    `hidden`, never a mirror, and of the collections only `collections` (None: every
    one)."""

    hidden: tuple[str, ...] = ()
    collections: tuple[str, ...] | None = None

    def clause(self) -> tuple[str, dict[str, Any]]:
        sql = f" AND namespace NOT IN {{shown_hidden:Array(String)}} AND {not_reserved_sql()}"
        params: dict[str, Any] = {"shown_hidden": list(self.hidden)}
        if self.collections is not None:
            sql += (
                " AND (NOT startsWith(namespace, {shown_prefix:String})"
                " OR namespace IN {shown_collections:Array(String)})"
            )
            params["shown_prefix"] = COLLECTION_PREFIX
            params["shown_collections"] = list(self.collections)
        return sql, params

    def pg_clause(self, first: int) -> tuple[str, list[Any]]:
        """`clause` for a Postgres read: the SQL, its arguments numbered from `$first`. A
        name Postgres cannot store holds no row, so it is left out."""
        hidden = [n for n in self.hidden if not pg.unstorable(n)]
        sql = f" AND NOT (namespace = ANY(${first}::text[])) AND {NOT_RESERVED_PG}"
        args: list[Any] = [hidden]
        if self.collections is not None:
            sql += (
                f" AND (NOT starts_with(namespace, ${first + 1})"
                f" OR namespace = ANY(${first + 2}::text[]))"
            )
            args += [COLLECTION_PREFIX, [n for n in self.collections if not pg.unstorable(n)]]
        return sql, args


_EVERY = Shown()


async def export_memory(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[MemoryExportRow]:
    """Read loom.memory rows for one (org, user_id|namespace) scope.
    Returns +1 row beyond the requested limit so the caller can detect
    truncation."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    scope_clause = (
        "user_id = {scope:String}" if scope_type == "user_id" else "namespace = {scope:String}"
    )
    tomb_clause = "" if include_tombstoned else " AND tombstoned_at IS NULL"
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, session_id, memory_id,
               memory_key, memory_type,
               value, confidence, source_trace, version, tombstoned_at, created_at,
               expires_at, sensitivity
        FROM loom.memory FINAL
        WHERE org = {{org:String}} AND {scope_clause}{tomb_clause}{shown_sql}
        ORDER BY namespace, agent, memory_key
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "scope": scope_value, "lim": int(limit), **shown_params},
    )
    # memory_id is a UUID column; the export carries it as a string.
    return cast("list[MemoryExportRow]", [{**r, "memory_id": str(r["memory_id"])} for r in rows])


# The export's columns of a head's row JSON that are times, stored as ISO text: a subset
# of `pg_memory.DATETIME_COLS`, which this layer cannot import (pinned in a unit test).
_PG_TIMES = ("tombstoned_at", "created_at", "expires_at")


# The defaults of the fields the export reads that a stored head may leave out: this
# layer cannot import the memory store, so the copy is pinned equal to
# `pg_memory.SPARSE_DEFAULTS` in the tests.
_SPARSE = {"source_trace": "", "sensitivity": ""}


async def export_memory_heads(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: Shown = _EVERY,
) -> list[MemoryExportRow]:
    """`export_memory` under the Postgres authority: the heads it holds, so a committed
    write ClickHouse has not received yet is in, and a delete it has not received is
    out. Returns +1 row beyond the requested limit, as `export_memory` does."""
    if pg.unstorable((org, scope_value)):
        return []  # no head holds what Postgres cannot store
    column = "user_id" if scope_type == "user_id" else "namespace"
    shown_sql, shown_args = shown.pg_clause(4)
    where = f"org = $1 AND {column} = $2{shown_sql}"
    if not include_tombstoned:
        where += " AND row->>'tombstoned_at' IS NULL"
    rows = await pg.fetch(
        "SELECT org, namespace, agent, user_id, session_id, memory_id::text AS memory_id, "
        f"memory_key, version, row, {key_sql('c')} AS content_key FROM loom.memory_current c "
        f"WHERE {where} ORDER BY namespace, agent, memory_key LIMIT $3",
        org,
        scope_value,
        int(limit),
        *shown_args,
    )
    out: list[MemoryExportRow] = []
    for r in rows:
        head = open_row(r["row"], r["content_key"])
        times = {
            col: datetime.fromisoformat(head[col]) if head.get(col) else None for col in _PG_TIMES
        }
        # The keys in `export_memory`'s SELECT order, so the JSON reads the same.
        row = {
            "org": r["org"],
            "namespace": r["namespace"],
            "agent": r["agent"],
            "user_id": r["user_id"],
            "session_id": r["session_id"],
            "memory_id": r["memory_id"],
            "memory_key": r["memory_key"],
            "memory_type": head["memory_type"],
            "value": head["value"],
            "confidence": head["confidence"],
            "source_trace": head.get("source_trace", _SPARSE["source_trace"]),
            "version": r["version"],
            "tombstoned_at": times["tombstoned_at"],
            "created_at": times["created_at"],
            "expires_at": times["expires_at"],
            "sensitivity": head.get("sensitivity", _SPARSE["sensitivity"]),
        }
        out.append(cast("MemoryExportRow", row))
    return out


async def export_knowledge(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[ChunkExportRow]:
    """Read loom.chunks rows in one namespace, or the ones one user wrote."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    column = "user_id" if scope_type == "user_id" else "namespace"
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, source_uri, chunk_idx, content, context, tags, doc_metadata,
               chunk_metadata, ingested_at, doc_superseded_at, embedding_model,
               embedding_dim
        FROM loom.chunks
        WHERE org = {{org:String}} AND {column} = {{scope:String}}{shown_sql}
        ORDER BY namespace, source_uri, chunk_idx
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "scope": scope_value, "lim": int(limit), **shown_params},
    )
    return cast("list[ChunkExportRow]", rows)


# The text a conversation row carries, counted against the section's byte budget.
_CONVERSATION_BYTES = "length(content) + length(reasoning) + length(metadata)"
_CONVERSATION_ORDER = "namespace, thread_id, ts, msg_id"
_CONVERSATION_COLUMNS = (
    "org",
    "namespace",
    "agent",
    "user_id",
    "thread_id",
    "msg_id",
    "role",
    "content",
    "reasoning",
    "metadata",
    "tokens",
    "run_id",
    "ts",
    "is_saved",
    "saved_at",
    "tombstoned_at",
)


def _from_states(column: str) -> str:
    """A conversation export column under the Postgres authority, read through
    `gone_join` and `state_join`."""
    if column == "tombstoned_at":
        return turn_liveness.joined_tombstoned_column()
    if column == "user_id":
        return f"{turn_saves.user_column()} AS user_id"
    if column == "is_saved":
        return f"states.{turn_saves.SAVED} AS is_saved"
    if column == "saved_at":
        return f"states.{turn_saves.SAVED_AT} AS saved_at"
    return column


async def export_conversations(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    max_bytes: int,
    as_of: datetime,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> tuple[list[ConversationExportRow], bool]:
    """Read loom.conversations rows (transcript turns and saved messages) in one
    namespace, or the ones one user owns, oldest first per thread: at most `limit`
    of them, and whether rows past `limit` or past `max_bytes` of text were left
    out. Only turns stamped no later than `as_of` (the export's start) are read.

    A turn has no size cap, so the rows stop once the text before a row reaches
    `max_bytes`. The first statement finds where they stop from the text lengths
    alone, and also returns the first row past the budget, which says more rows
    exist. The second reads the text of the rows up to that point. Neither reads a
    turn appended after `as_of`; one written meanwhile with an earlier stamp of its
    own can still be read, and is dropped, as the first statement never measured it.
    A measured turn missing from the read (pushed out by such a write, or deleted
    meanwhile) marks the section truncated, so the page can then even be empty."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    column = "user_id" if scope_type == "user_id" else "namespace"
    source, live = "loom.conversations", turn_liveness.stamp_sql()
    columns = ", ".join(_CONVERSATION_COLUMNS)
    in_scope = f"{column} = {{scope:String}}"
    if pg.enabled():
        # The scope's tombstones and saved state in the projection, through joins that
        # spill to disk: a user's turns are not a key range of it, so a user scope reads
        # the org's tombstones. A user's turns are its own and those it claims
        # (`turn_saves`), so its saved state is read from its claims alone.
        bound = "org = {org:String}"
        saves = bound
        if column == "namespace":
            bound = saves = bound + " AND namespace = {scope:String}"
        else:
            saves = turn_saves.claimed_bound(bound, "{scope:String}")
            in_scope = f"{turn_saves.user_column()} = {{scope:String}}"
        source += turn_liveness.gone_join(bound) + turn_saves.state_join(saves)
        live = turn_liveness.joined_live_sql()
        columns = ", ".join(map(_from_states, _CONVERSATION_COLUMNS))
    tomb_clause = "" if include_tombstoned else f" AND {live}"
    where = (
        f"org = {{org:String}} AND {in_scope}"
        f" AND ts <= {{as_of:DateTime64(3)}}{tomb_clause}{shown_sql}"
    )
    read_settings = turn_liveness.GONE_JOIN_SETTINGS if pg.enabled() else None
    params: dict[str, Any] = {
        "org": org,
        "scope": scope_value,
        "as_of": as_of,
        **shown_params,
    }
    # A row's sums depend only on the rows before it, so the windows need only the
    # rows the page can hold, plus one.
    sizes = await ch.query_all(
        f"""
        SELECT namespace, thread_id, ts, msg_id, row_bytes, bytes_before
        FROM (
            SELECT namespace, thread_id, ts, msg_id, row_bytes,
                   sum(row_bytes) OVER (ORDER BY {_CONVERSATION_ORDER}
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS bytes_before,
                   sum(row_bytes) OVER (ORDER BY {_CONVERSATION_ORDER}
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING) AS bytes_before_previous
            FROM (
                SELECT namespace, thread_id, ts, msg_id, {_CONVERSATION_BYTES} AS row_bytes
                FROM {source}
                WHERE {where}
                ORDER BY {_CONVERSATION_ORDER}
                LIMIT {{lim:UInt64}}
            )
        )
        WHERE bytes_before_previous < {{max_bytes:UInt64}}
        ORDER BY {_CONVERSATION_ORDER}
        """,
        # One row past `limit` says more exist; its text is never read.
        params={**params, "lim": int(limit) + 1, "max_bytes": int(max_bytes)},
        settings=read_settings,
    )
    kept = [s for s in sizes if int(s["bytes_before"]) < max_bytes][:limit]
    if not kept:
        return [], False
    last = kept[-1]
    rows = await ch.query_all(
        f"""
        SELECT {columns}, {_CONVERSATION_BYTES} AS row_bytes
        FROM {source}
        WHERE {where}
          AND ({_CONVERSATION_ORDER}) <= ({{last_ns:String}}, {{last_tid:String}},
                                          {{last_ts:DateTime64(3)}}, {{last_mid:String}})
        ORDER BY {_CONVERSATION_ORDER}
        LIMIT {{kept:UInt64}}
        """,
        params={
            **params,
            "last_ns": last["namespace"],
            "last_tid": last["thread_id"],
            "last_ts": last["ts"],
            "last_mid": last["msg_id"],
            "kept": len(kept),
        },
        settings=read_settings,
    )
    # Keyed by size too: two copies of one turn tie on the sort key, and the read may
    # return a copy the size pass did not count.
    measured = Counter(_turn_key(s) for s in kept)
    served: list[dict[str, Any]] = []
    for r in rows:
        key = _turn_key(r)
        del r["row_bytes"]
        if measured[key] > 0:
            measured[key] -= 1
            served.append(r)
    left_out = len(kept) < len(sizes) or measured.total() > 0
    return cast("list[ConversationExportRow]", served), left_out


def _turn_key(row: dict[str, Any]) -> tuple[Any, ...]:
    return (row["namespace"], row["thread_id"], row["ts"], row["msg_id"], int(row["row_bytes"]))


async def export_conversation_threads(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[ConversationThreadExportRow]:
    """Read loom.conversation_threads rows (titles and metadata) in one
    namespace, or the ones one user owns."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    column = "user_id" if scope_type == "user_id" else "namespace"
    tomb_clause = "" if include_tombstoned else " AND tombstoned_at IS NULL"
    rows = await ch.query_all(
        f"""
        SELECT org, namespace, agent, user_id, thread_id, title, metadata, run_id,
               created_at, updated_at, tombstoned_at
        FROM loom.conversation_threads FINAL
        WHERE org = {{org:String}} AND {column} = {{scope:String}}{tomb_clause}{shown_sql}
        ORDER BY namespace, thread_id
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "scope": scope_value, "lim": int(limit), **shown_params},
    )
    return cast("list[ConversationThreadExportRow]", rows)


# The columns of a thread's export row, in `export_conversation_threads`' order.
_THREAD_COLUMNS = (
    "org, namespace, agent, user_id, thread_id, title, metadata, run_id, created_at, updated_at"
)


async def export_conversation_thread_heads(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[ConversationThreadExportRow]:
    """`export_conversation_threads` under the Postgres authority: the thread heads it
    holds, so a write ClickHouse has not received yet is in and an erased head is out.
    With `include_tombstoned`, also the rows an older build stamped deleted, which only
    ClickHouse holds. Returns +1 row beyond the requested limit, as that read does."""
    out: list[dict[str, Any]] = []
    if not pg.unstorable((org, scope_value)):
        column = "user_id" if scope_type == "user_id" else "namespace"
        shown_sql, shown_args = shown.pg_clause(4)
        rows = await pg.fetch(
            f"SELECT {_THREAD_COLUMNS} FROM loom.conversation_threads "
            f"WHERE org = $1 AND {column} = $2{shown_sql} ORDER BY namespace, thread_id LIMIT $3",
            org,
            scope_value,
            int(limit),
            *shown_args,
        )
        out = [
            {
                **dict(r),
                "created_at": to_naive_utc(r["created_at"]),
                "updated_at": to_naive_utc(r["updated_at"]),
                "tombstoned_at": None,
            }
            for r in rows
        ]
    if include_tombstoned:
        ch = ch or _default_client()
        shown_ch, shown_params = shown.clause()
        column = "user_id" if scope_type == "user_id" else "namespace"
        out += await ch.query_all(
            f"""
            SELECT {_THREAD_COLUMNS}, tombstoned_at
            FROM loom.conversation_threads FINAL
            WHERE org = {{org:String}} AND {column} = {{scope:String}}
              AND tombstoned_at IS NOT NULL{shown_ch}
            ORDER BY namespace, thread_id
            LIMIT {{lim:UInt64}}
            """,
            params={"org": org, "scope": scope_value, "lim": int(limit), **shown_params},
        )
        out.sort(key=lambda r: (r["namespace"], r["thread_id"]))
    return cast("list[ConversationThreadExportRow]", out[:limit])


async def export_agent_events(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[AgentEventExportRow]:
    """Read masked event rows in one scope, newest-first."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    scope_clause = (
        "user_id = {scope:String}" if scope_type == "user_id" else "namespace = {scope:String}"
    )
    rows = await ch.query_all(
        f"""
        SELECT ts, org, namespace, agent, user_id, session_id, operation, request_id,
               trace_id, latency_ms, input_tokens,
               output_tokens, embedding_tokens, upstream_cost_usd, bytes_written,
               success, error_code, kind, args
        FROM {MASKED_EVENTS}
        WHERE org = {{org:String}} AND {scope_clause}{shown_sql}
        ORDER BY ts DESC
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "scope": scope_value, "lim": int(limit), **shown_params},
    )
    return cast("list[AgentEventExportRow]", rows)


async def export_audit_namespace(
    org: str,
    namespace: str,
    *,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[AuditExportRow]:
    """Audit rows tagged with this namespace."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    rows = await ch.query_all(
        f"""
        SELECT ts, event_type, org, namespace, actor, subject, request_id
        FROM loom.audit_log
        WHERE org = {{org:String}} AND namespace = {{ns:String}}{shown_sql}
        ORDER BY ts DESC
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "ns": namespace, "lim": int(limit), **shown_params},
    )
    return cast("list[AuditExportRow]", rows)


async def export_audit_by_subject_substring(
    org: str,
    needle: str,
    *,
    limit: int,
    shown: Shown = _EVERY,
    ch: _CHClient | None = None,
) -> list[AuditExportRow]:
    """audit_log has no native user_id column; subject is a JSON blob.
    Substring-scan for user_id scope — coarse but adequate against the
    audit-log shape (the row is rewritten + re-hashed during erasure
    anyway, so a slightly-imprecise scan is fine)."""
    ch = ch or _default_client()
    shown_sql, shown_params = shown.clause()
    rows = await ch.query_all(
        f"""
        SELECT ts, event_type, org, namespace, actor, subject, request_id
        FROM loom.audit_log
        WHERE org = {{org:String}}
          AND position(subject, {{needle:String}}) > 0{shown_sql}
        ORDER BY ts DESC
        LIMIT {{lim:UInt64}}
        """,
        params={"org": org, "needle": needle, "lim": int(limit), **shown_params},
    )
    return cast("list[AuditExportRow]", rows)
