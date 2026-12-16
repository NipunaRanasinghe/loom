"""`conversation.undo_import`: tombstone the turns one `loom ingest-transcript` run wrote,
one page per call, and only those the caller wrote and nobody saved."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from datetime import datetime
from typing import Any, Final

from server.core import pg
from server.core.ch import sequential_reads
from server.core.ch_params import fitting
from server.core.datetimes import naive_utc_now
from server.knowledge.api.models_conversations import (
    ConversationUndoImportInput,
    ConversationUndoImportOutput,
)
from server.knowledge.app import state_tombstones
from server.knowledge.app.session_reach import my_writer_list
from server.knowledge.domain.conversations import shows_titler_work
from server.knowledge.store import conversation_batches as batches
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_threads
from server.memory.app.provenance import session_owner

# not a setting: bounds one request's embedding reconciles (two per thread), and the
# titles it blanks that an earlier call left
UNDO_THREADS_PER_CALL: Final = 10
# not a setting: bounds the page read; page_of cuts it to one bound parameter
UNDO_TURNS_PER_CALL: Final = 1000
# not a setting: bounds one call's scans for the titles an earlier call left, under the
# Postgres authority, when the first finds only threads whose change is not published yet
UNDO_LEFT_TITLED_STATEMENTS: Final = 2
# not a setting: the pending publish jobs' threads one call reads; one bound parameter
# carries those it sends
UNDO_PENDING_THREADS: Final = 2000


async def handle_conversation_undo_import(
    input: ConversationUndoImportInput,
) -> ConversationUndoImportOutput:
    """Count the batch's live turns and the threads an apply changes (`dry_run`), or
    tombstone its next page: at most UNDO_THREADS_PER_CALL threads and the keys one bound
    parameter carries. The call that reads the last page also blanks the titles an earlier
    call that stopped after its mutation left on threads it emptied. `more` asks the
    caller to send the same input again."""
    writers = list(await my_writer_list(input.org, session_owner()))
    out = ConversationUndoImportOutput(batch_id=input.batch_id)
    if not writers:
        return out
    # An undo right after the import must see the import's rows on any replica.
    if input.dry_run:
        with sequential_reads():
            size = await batches.batch_size(input.org, input.namespace, writers, input.batch_id)
        if pg.enabled():
            left, _ = await _left_titled_heads(input, writers, apply=False)
        else:
            with sequential_reads():
                left = await batches.left_titled_threads(
                    input.org,
                    input.namespace,
                    writers,
                    input.batch_id,
                    threads=UNDO_THREADS_PER_CALL,
                )
        threads = size["threads"] + len(left)
        return out.model_copy(update={"turns_removed": size["turns"], "threads": threads})
    with sequential_reads():
        rows = await batches.batch_page(
            input.org, input.namespace, writers, input.batch_id, turns=UNDO_TURNS_PER_CALL
        )
    page = batches.page_of(rows, max_threads=UNDO_THREADS_PER_CALL)
    taken = sum(len(ids) for ids in page.values())
    removed, threads = taken, len(page)
    when = naive_utc_now()
    if taken:
        # Every page thread's lease, in one global order, so two undos never wait on each
        # other in a cycle; a thread id two agents share is one lease.
        async with AsyncExitStack() as stack:
            for tid in sorted({tid for _, tid in page}):
                await stack.enter_async_context(
                    conversation_repo.saved_message_write_lock(input.org, input.namespace, tid)
                )
            if pg.enabled():
                removed, threads = await _tombstone_page_heads(input, page, rows, when)
            else:
                await batches.tombstone_batch_page(
                    input.org, input.namespace, writers, input.batch_id, page, when=when
                )
        if len(rows) == UNDO_TURNS_PER_CALL or taken < len(rows):
            return out.model_copy(
                update={"turns_removed": removed, "threads": threads, "more": True}
            )
    # No page reaches a thread whose turns are all gone, so a rerun after a call that
    # stopped between its mutation and the titles blanks them here.
    if pg.enabled():
        left, more = await _left_titled_heads(input, writers, apply=True)
        return out.model_copy(
            update={"turns_removed": removed, "threads": threads + len(left), "more": more}
        )
    with sequential_reads():
        left = await batches.left_titled_threads(
            input.org, input.namespace, writers, input.batch_id, threads=UNDO_THREADS_PER_CALL
        )
    await conversation_repo.untitle_emptied_threads(input.org, input.namespace, left, when=when)
    more = len(left) == UNDO_THREADS_PER_CALL
    return out.model_copy(
        update={"turns_removed": taken, "threads": len(page) + len(left), "more": more}
    )


async def _tombstone_page_heads(
    input: ConversationUndoImportInput,
    page: Mapping[tuple[str, str], Sequence[str]],
    rows: Sequence[Mapping[str, Any]],
    when: datetime,
) -> tuple[int, int]:
    """Under the Postgres authority, one page's tombstones as heads, in
    `tombstone_batch_page`'s order: each thread's embeddings, the turns, the titles of the
    threads it emptied, the embeddings again. Returns the turns and the threads it
    tombstoned, which leave out a turn saved or tombstoned since the page was read. A
    publication of the page's turns that has not landed, its own or a call's before it,
    answers PUBLICATION_PENDING once the writes are done."""
    org, namespace = input.org, input.namespace
    newest = {(str(r["agent"]), str(r["thread_id"]), str(r["msg_id"])): r["last_ts"] for r in rows}
    keys = [(tid, agent, mid) for (agent, tid), ids in page.items() for mid in ids]
    for (agent, tid), ids in page.items():
        await conversation_repo.tombstone_embeddings(
            org, namespace, agent, tid, msg_ids=list(ids), when=when
        )
    taken, pending = await state_tombstones.tombstone(
        org, namespace, [(t, a, m, newest[(a, t, m)]) for t, a, m in keys], at=when
    )
    # Sequential: the emptied threads are read through the projection rows just sent.
    with sequential_reads():
        await conversation_repo.untitle_emptied_threads(
            org, namespace, {tid for _, tid in page}, when=when
        )
    for (agent, tid), ids in page.items():
        await conversation_repo.tombstone_embeddings(
            org, namespace, agent, tid, msg_ids=list(ids), when=when
        )
    if pending is not None:
        raise pending
    await state_tombstones.replayed(org, namespace, keys)
    return len(taken), len({(agent, tid) for tid, agent, _ in taken})


async def _left_titled_heads(
    input: ConversationUndoImportInput, writers: list[str], *, apply: bool
) -> tuple[list[str], bool]:
    """Under the Postgres authority, the titles an earlier call left: the threads whose
    heads it blanks (with `apply`, else those it would), and whether more may be left.
    The scan reads the projection's titled rows and the threads of the namespace's
    pending publish jobs, whose titles may not have reached it; the heads say which still
    show the titler's work. A statement whose threads all show none, their change not yet
    published, is followed by one more past its last; the pending threads one parameter
    could not carry leave `more` set, since no scan reaches them."""
    org, namespace = input.org, input.namespace
    read = await pg_threads.pending_threads(org, namespace, limit=UNDO_PENDING_THREADS + 1)
    pending = fitting(read[:UNDO_PENDING_THREADS])
    after = ""
    found: list[str] = []
    done: list[str] = []
    for _ in range(UNDO_LEFT_TITLED_STATEMENTS if apply else 1):
        with sequential_reads():
            found = await batches.left_titled_or_pending(
                org,
                namespace,
                writers,
                input.batch_id,
                pending=pending,
                after=after,
                threads=UNDO_THREADS_PER_CALL,
            )
        if apply:
            done = [h.thread_id for h in await pg_threads.untitle(org, namespace, found)]
        else:
            heads = await pg_threads.fetch_heads([(org, namespace, t) for t in found])
            done = [
                t
                for t in found
                if (h := heads.get((org, namespace, t))) and shows_titler_work(h.title, h.metadata)
            ]
        if done or len(found) < UNDO_THREADS_PER_CALL:
            break
        after = found[-1]
    return done, len(pending) < len(read) or len(found) == UNDO_THREADS_PER_CALL
