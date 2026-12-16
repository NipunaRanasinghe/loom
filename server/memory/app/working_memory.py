"""working_memory.* handlers.

Working memory is a small agent-editable scratchpad loaded into context,
not a retrieval corpus. It is scoped to (org, namespace, agent, user_id,
session_id) and kept in its own table so it cannot pollute memory.search.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable
from html import escape
from typing import Any

from fastapi import HTTPException

from server.core import lease_writes, pg
from server.core.ch import get_client, own_write_reads
from server.core.datetimes import naive_utc_now as _now
from server.core.errors import BackendUnavailableError, ValidationError
from server.core.repo_base import _CHClient
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.memory.api.models_working_memory import (
    DEFAULT_CHAR_LIMIT,
    WorkingMemoryAppendInput,
    WorkingMemoryBlock,
    WorkingMemoryDeleteInput,
    WorkingMemoryDeleteOutput,
    WorkingMemoryGetInput,
    WorkingMemoryGetOutput,
    WorkingMemoryMutationOutput,
    WorkingMemoryRenderInput,
    WorkingMemoryRenderOutput,
    WorkingMemoryReplaceInput,
    WorkingMemorySetInput,
)
from server.memory.app.scratchpad import run_rows
from server.memory.store import pg_working_memory
from server.memory.store.rows import next_version, version_over
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)


def _trim_to_limit(content: str, char_limit: int) -> None:
    if len(content) > char_limit:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "WORKING_MEMORY_LIMIT_EXCEEDED",
                "message": (
                    f"working-memory content length {len(content)} exceeds char_limit {char_limit}"
                ),
                "value_length": len(content),
                "char_limit": char_limit,
            },
        )


def fill_ratio(value_length: int, char_limit: int) -> float:
    """len/limit rounded to three places; 0.0 for a degenerate limit."""
    if char_limit <= 0:
        return 0.0
    return round(value_length / char_limit, 3)


def _scope_where(alias: str = "") -> str:
    p = f"{alias}." if alias else ""
    return (
        f"{p}org = {{org:String}} AND {p}namespace = {{ns:String}} "
        f"AND {p}agent = {{agent:String}} AND {p}user_id = {{uid:String}} "
        f"AND {p}session_id = {{sid:String}} AND {p}run_id = {{run:String}}"
    )


def _params(input: Any) -> dict[str, Any]:
    return {
        "org": input.org,
        "ns": input.namespace,
        "agent": input.agent,
        "uid": input.user_id,
        "sid": input.session_id,
        "run": input.run_id,
    }


def _row_identity(input: Any) -> dict[str, Any]:
    return {
        "org": input.org,
        "namespace": input.namespace,
        "agent": input.agent,
        "user_id": input.user_id,
        "session_id": input.session_id,
        "run_id": input.run_id,
    }


def _in_read_scope(input: Any) -> bool:
    """Blocks are read by their exact identity, so the request's own user and
    session decide whether the read scope admits them."""
    scope = request_scope()
    return row_in_read_scope(scope, input.user_id, input.session_id)


async def _top_row(input: Any) -> dict[str, Any] | None:
    """The block's newest row, a tombstone included: a write stamps its version above
    it, so a tombstone from a writer whose clock runs ahead cannot hide the write. The
    read sees the caller's own last write. Under the Postgres authority, the block's row,
    which no tombstone replaces."""
    if pg.enabled():
        return await pg_working_memory.get(_row_identity(input), input.block_key)
    with own_write_reads():
        return await get_client().query_one(
            f"""
            SELECT block_key, content, char_limit, version, created_at, updated_at,
                   tombstoned_at
            FROM loom.working_memory FINAL
            WHERE {_scope_where()}
              AND block_key = {{key:String}}
            LIMIT 1
            """,
            params={**_params(input), "key": input.block_key},
        )


def _live(top: dict[str, Any] | None) -> dict[str, Any] | None:
    """The block's live head: its top row unless that is a tombstone."""
    return top if top is not None and top.get("tombstoned_at") is None else None


async def handle_working_memory_get(
    input: WorkingMemoryGetInput,
) -> WorkingMemoryGetOutput:
    if not _in_read_scope(input):
        return WorkingMemoryGetOutput(found=False, block_key=input.block_key)
    row = _live(await _top_row(input))
    if row is None:
        return WorkingMemoryGetOutput(found=False, block_key=input.block_key)
    content = str(row.get("content") or "")
    char_limit = int(row.get("char_limit") or DEFAULT_CHAR_LIMIT)
    return WorkingMemoryGetOutput(
        found=True,
        block_key=str(row["block_key"]),
        content=content,
        char_limit=char_limit,
        version=int(row.get("version") or 0),
        updated_at=row.get("updated_at"),
        fill_ratio=fill_ratio(len(content), char_limit),
    )


def _lease_client(ch: _CHClient) -> _CHClient:
    return ch


def _admission_wait_s() -> float:
    return settings.working_memory_lease_wait_s


def _lease_name(input: Any) -> str:
    """The block's lease. The name holds a digest, so no org or user reaches Keeper or
    the logs, and a stripe that is always 0, so `lease_writes.fence_id` can name it."""
    key = [
        input.org,
        input.namespace,
        input.agent,
        input.user_id,
        input.session_id,
        input.run_id,
        input.block_key,
    ]
    encoded = json.dumps(key, separators=(",", ":")).encode()
    return "working_memory/" + hashlib.sha256(encoded).hexdigest() + "/0"


# The new content and char_limit from the live head (None for a missing or deleted
# block). It raises to write nothing.
Change = Callable[[dict[str, Any] | None], tuple[str, int]]


class _NoBlock(Exception):
    """Raised by `delete`'s change when the block has no live head."""


# The answer to a write whose send or commit may have landed.
_MAY_HAVE_LANDED = "the working-memory write may have landed; read the block before resending"


async def _write_block(input: Any, change: Change, *, tombstone: bool = False) -> dict[str, Any]:
    """Write one version row of the block from its live head, with the block's lease held
    from the read to the end of the insert, so concurrent writes to one block each build
    on the last. Returns the row written.

    A write whose send may have landed answers 503 with `outcome_unknown` and leaves the
    lease to expire, so nothing reads the block before that send has landed or stopped.
    Every earlier refusal wrote nothing. Under the Postgres authority, `_write_pg`."""
    if pg.enabled():
        return await _write_pg(input, change, delete=tombstone)
    try:
        async with lease_writes.fenced_many(
            [_lease_name(input)], ch=_lease_client(get_client()), wait_s=_admission_wait_s()
        ) as uncertain:
            top = await _top_row(input)
            head = _live(top)
            content, char_limit = change(head)
            now = _now()
            row = {
                **_row_identity(input),
                "block_key": input.block_key,
                "content": content,
                "char_limit": char_limit,
                # The block keeps the time it was first written.
                "created_at": (head or {}).get("created_at") or now,
                "updated_at": now,
                "tombstoned_at": now if tombstone else None,
                "version": version_over(int(top["version"])) if top else next_version(),
            }
            uncertain(True)
            try:
                # Committed, not batched: the table is partitioned by (org, namespace), so
                # a shared flush still makes a part per namespace, and a flush that spans
                # more than 100 namespaces fails for every insert in it.
                await get_client().insert("loom.working_memory", [row])
            except Exception as e:  # any failure after the send may have landed
                raise BackendUnavailableError(
                    _MAY_HAVE_LANDED, operation="working_memory", outcome_unknown=True
                ) from e
            uncertain(False)
            return row
    except lease_writes.FenceUnavailableError as e:
        # Refused before the read: the same call can be sent again, append included.
        e.extra["retryable"] = True
        raise


async def _write_pg(input: Any, change: Change, *, delete: bool) -> dict[str, Any]:
    """The write under the Postgres authority: one transaction that locks the block's row
    from the read to the commit, with no lease and no ClickHouse statement
    (`pg_working_memory.write`). A failure before the commit wrote nothing, so the same
    call can be sent again; a commit whose answer was lost answers 503 `outcome_unknown`,
    as the ClickHouse write does, and the block can be read at once."""
    identity = _row_identity(input)
    if pg_working_memory.unstorable_key(identity, input.block_key):
        raise ValidationError(
            "the block's key holds a NUL character or a lone surrogate, or is longer than "
            "Postgres can index"
        )
    try:
        return await pg_working_memory.write(identity, input.block_key, change, delete=delete)
    except pg.PostgresUnavailableError as e:
        if pg.may_have_committed(e):
            raise pg.PostgresUnavailableError(_MAY_HAVE_LANDED, outcome_unknown=True) from e
        raise


def _mutation_output(row: dict[str, Any]) -> WorkingMemoryMutationOutput:
    content, char_limit = row["content"], row["char_limit"]
    return WorkingMemoryMutationOutput(
        block_key=row["block_key"],
        version=row["version"],
        char_limit=char_limit,
        value_length=len(content),
        fill_ratio=fill_ratio(len(content), char_limit),
    )


def _char_limit(head: dict[str, Any]) -> int:
    return int(head.get("char_limit") or DEFAULT_CHAR_LIMIT)


async def handle_working_memory_set(
    input: WorkingMemorySetInput,
) -> WorkingMemoryMutationOutput:
    """Write the block's content as given."""
    char_limit = int(input.char_limit or DEFAULT_CHAR_LIMIT)
    # The size does not depend on the head, so it is checked before the lease.
    _trim_to_limit(input.content, char_limit)
    row = await _write_block(input, lambda head: (input.content, char_limit))
    return _mutation_output(row)


async def handle_working_memory_append(
    input: WorkingMemoryAppendInput,
) -> WorkingMemoryMutationOutput:
    """Write head + separator + addition, or the addition alone to a missing block."""

    def change(head: dict[str, Any] | None) -> tuple[str, int]:
        if head is None:
            content, char_limit = input.addition, DEFAULT_CHAR_LIMIT
        else:
            content = str(head.get("content") or "") + input.separator + input.addition
            char_limit = _char_limit(head)
        _trim_to_limit(content, char_limit)
        return content, char_limit

    row = await _write_block(input, change)
    return _mutation_output(row)


async def handle_working_memory_replace(
    input: WorkingMemoryReplaceInput,
) -> WorkingMemoryMutationOutput:
    """Replace `old` with `new` in the head."""

    def change(head: dict[str, Any] | None) -> tuple[str, int]:
        if head is None:
            raise HTTPException(
                status_code=404,
                detail={
                    "code": "WORKING_MEMORY_BLOCK_NOT_FOUND",
                    "message": f"working-memory block {input.block_key!r} does not exist",
                },
            )
        content = str(head.get("content") or "")
        if input.old not in content:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "SUBSTRING_NOT_FOUND",
                    "message": f"substring {input.old!r} not found in {input.block_key!r}",
                },
            )
        content = content.replace(input.old, input.new)
        char_limit = _char_limit(head)
        _trim_to_limit(content, char_limit)
        return content, char_limit

    row = await _write_block(input, change)
    return _mutation_output(row)


async def handle_working_memory_delete(
    input: WorkingMemoryDeleteInput,
) -> WorkingMemoryDeleteOutput:
    """Write a tombstone over the live head; a missing block is not deleted."""

    def change(head: dict[str, Any] | None) -> tuple[str, int]:
        if head is None:
            raise _NoBlock
        return str(head.get("content") or ""), _char_limit(head)

    try:
        await _write_block(input, change, tombstone=True)
    except _NoBlock:
        return WorkingMemoryDeleteOutput(deleted=False, block_key=input.block_key)
    return WorkingMemoryDeleteOutput(deleted=True, block_key=input.block_key)


async def _render_rows(input: WorkingMemoryRenderInput) -> list[dict[str, Any]]:
    """The identity's live blocks in `block_key` order, only `block_keys` when given."""
    if pg.enabled():
        return await pg_working_memory.blocks(
            _row_identity(input), input.block_keys, int(input.limit)
        )
    where = [_scope_where(), "tombstoned_at IS NULL"]
    params = _params(input)
    if input.block_keys:
        where.append("block_key IN {keys:Array(String)}")
        params["keys"] = list(input.block_keys)
    with own_write_reads():  # must see the note written a call ago
        return await get_client().query_all(
            f"""
            SELECT block_key, content, char_limit, version, updated_at
            FROM loom.working_memory FINAL
            WHERE {" AND ".join(where)}
            ORDER BY block_key
            LIMIT {{lim:UInt32}}
            """,
            params={**params, "lim": int(input.limit)},
        )


async def handle_working_memory_render(
    input: WorkingMemoryRenderInput,
) -> WorkingMemoryRenderOutput:
    if not _in_read_scope(input):
        return WorkingMemoryRenderOutput(rendered="", block_count=0, total_chars=0)
    rows = await _render_rows(input)
    blocks = [
        WorkingMemoryBlock(
            block_key=str(row["block_key"]),
            content=str(row.get("content") or ""),
            char_limit=int(row.get("char_limit") or DEFAULT_CHAR_LIMIT),
            version=int(row.get("version") or 0),
            updated_at=row.get("updated_at"),
        )
        for row in rows
    ]
    if input.format == "markdown":
        rendered = "\n\n".join(f"## {b.block_key}\n{b.content}" for b in blocks)
    else:
        rendered = "\n".join(
            (
                f'<working-memory block="{escape(b.block_key, quote=True)}">'
                f"{escape(b.content)}"
                "</working-memory>"
            )
            for b in blocks
        )
    return WorkingMemoryRenderOutput(
        rendered=rendered,
        blocks=blocks,
        block_count=len(blocks),
        total_chars=sum(len(b.content) for b in blocks),
    )


async def render_run_blocks(
    org: str,
    namespace: str,
    run_id: str,
    *,
    limit: int = 5,
    max_chars: int = 4000,
    ch: Any | None = None,
) -> str:
    """The run's working-memory blocks as markdown, newest first, for a reader that has
    the run_id but not the writer's full identity: memory.ask is asked with agent="*",
    while the run scope wrote its notes as the agent it runs as. The run_id is unique to
    one execution, so (org, namespace, run_id) is the scope, narrowed by the request's
    read scope (`scratchpad.run_rows`). '' when the run has no blocks or the read fails;
    a refused read scope raises, as the rest of the call would."""
    if not run_id or run_id == "-":
        return ""
    request_scope()  # a refusal is the caller's error, not a failed read
    ch = ch or get_client()
    try:
        rows = await run_rows(ch, org, namespace, run_id, limit=limit)
    except Exception as e:  # noqa: BLE001 — a scratchpad read never blocks an answer
        degradations.partial("memory.ask", "run_scratchpad_unread", e)
        log.warning("working_memory: run block read failed (open): %s", e)
        return ""
    parts = [
        f"## {row['block_key']}\n{str(row.get('content') or '').strip()}"
        for row in rows
        if str(row.get("content") or "").strip()
    ]
    text = "\n\n".join(parts)
    return text[:max_chars]
