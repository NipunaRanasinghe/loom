"""The turns one `loom ingest-transcript` run wrote, found by their `metadata.import_batch`,
and their tombstoning one page at a time (`conversation.undo_import`).

`loom.conversations` is a plain MergeTree, so its reads take no `FINAL`. Each page is
tombstoned with one `ALTER TABLE … UPDATE` the call waits for: the next call reads the
next page, and an unfinished mutation would hand it the same turns again. The title of a
thread a page empties is blanked after the mutation; `left_titled_threads` finds those a
call that stopped in between left titled.

Under the Postgres authority a page's tombstones are heads the call publishes before it
answers (`server.knowledge.app.state_tombstones`), and every read takes the projection's
tombstones of the batch's own threads (`turn_liveness`).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from server.core import pg
from server.core.ch_params import fitting
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain import turn_liveness, turn_saves
from server.knowledge.domain.conversations import TITLE_REFUSED
from server.knowledge.store.conversations import (
    TITLED_ROW,
    tombstone_embeddings,
    untitle_emptied_threads,
)

# The batch's rows, live or not.
_BATCH = (
    "org = {org:String} AND namespace = {ns:String} AND writer IN {writers:Array(String)}"
    " AND JSONExtractString(metadata, 'import_batch') = {batch:String}"
)
# The projection's rows of the batch's own threads, a primary-key range of it.
_BATCH_THREADS = (
    "org = {org:String} AND namespace = {ns:String}"
    " AND thread_id IN (SELECT thread_id FROM loom.conversations WHERE " + _BATCH + ")"
)


def _live() -> str:
    return turn_liveness.live_sql(_BATCH_THREADS, heads=pg.enabled())


def _batch_where() -> str:
    """The caller's live, unsaved turns of one batch: the reads and the mutation share it,
    so a turn saved or tombstoned after the read stays as it is. Under the Postgres
    authority a turn is saved by its latest version in the projection (`turn_saves`)."""
    saved = turn_saves.saved_sql(_BATCH_THREADS, heads=pg.enabled())
    return f"""
    org = {{org:String}} AND namespace = {{ns:String}}
    AND writer IN {{writers:Array(String)}}
    AND {_live()} AND NOT {saved}
    AND JSONExtractString(metadata, 'import_batch') = {{batch:String}}
"""


def _page_sql() -> str:
    """The next keys of the batch. Under the Postgres authority each carries the newest
    `ts` of its rows, which its head takes; the tombstone filter comes before the LIMIT,
    since undo has no cursor and each call reads from the start."""
    if pg.enabled():
        return (
            "SELECT agent, thread_id, msg_id, max(ts) AS last_ts FROM loom.conversations WHERE"
            + _batch_where()
            + "GROUP BY agent, thread_id, msg_id ORDER BY agent, thread_id, msg_id"
            " LIMIT {turns:UInt32}"
        )
    return (
        "SELECT DISTINCT agent, thread_id, msg_id FROM loom.conversations WHERE"
        + _batch_where()
        + "ORDER BY agent, thread_id, msg_id LIMIT {turns:UInt32}"
    )


def _size_sql() -> str:
    return (
        "SELECT uniqExact(agent, thread_id, msg_id) AS turns,"
        " uniqExact(agent, thread_id) AS threads FROM loom.conversations WHERE" + _batch_where()
    )


_TOMBSTONE_PAGE_SQL = """
ALTER TABLE loom.conversations
UPDATE tombstoned_at = {now:DateTime}
WHERE org = {org:String} AND namespace = {ns:String}
  AND thread_id IN {tids:Array(String)}
  AND (agent, thread_id, msg_id) IN {keys:Array(Tuple(String, String, String))}
  AND writer IN {writers:Array(String)}
  AND JSONExtractString(metadata, 'import_batch') = {batch:String}
  AND tombstoned_at IS NULL AND NOT is_saved
SETTINGS mutations_sync = 2
"""

# Threads holding the caller's tombstoned turns of the batch and no live turn of any agent
# whose metadata row still shows the titler's work. The batch is scanned once; the turns
# of its threads are read by key.
_LEFT_TITLED_SQL = (
    """
SELECT thread_id FROM loom.conversations
WHERE org = {org:String} AND namespace = {ns:String}
  AND thread_id IN (
      SELECT thread_id FROM loom.conversations
      WHERE org = {org:String} AND namespace = {ns:String}
        AND writer IN {writers:Array(String)}
        AND tombstoned_at IS NOT NULL
        AND JSONExtractString(metadata, 'import_batch') = {batch:String}
  )
  AND thread_id IN (
      SELECT thread_id FROM loom.conversation_threads FINAL
      WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
        AND """
    + TITLED_ROW
    + """
  )
GROUP BY thread_id
HAVING countIf(tombstoned_at IS NULL) = 0
ORDER BY thread_id LIMIT {threads:UInt32}
"""
)


def _left_titled_or_pending_sql() -> str:
    """`_LEFT_TITLED_SQL` under the Postgres authority, where the projection may trail the
    heads: a thread of a publish job not yet run is a candidate too, and a second
    statement goes on past the first's last thread. The turns' tombstones are read from
    the projection too, over the batch's threads."""
    removed = turn_liveness.tombstoned_sql(_BATCH_THREADS, heads=True)
    return (
        f"""
SELECT thread_id FROM loom.conversations
WHERE org = {{org:String}} AND namespace = {{ns:String}} AND thread_id > {{after:String}}
  AND thread_id IN (
      SELECT thread_id FROM loom.conversations
      WHERE org = {{org:String}} AND namespace = {{ns:String}}
        AND writer IN {{writers:Array(String)}}
        AND {removed}
        AND JSONExtractString(metadata, 'import_batch') = {{batch:String}}
  )
  AND (thread_id IN (
      SELECT thread_id FROM loom.conversation_threads FINAL
      WHERE org = {{org:String}} AND namespace = {{ns:String}} AND tombstoned_at IS NULL
        AND """
        + TITLED_ROW
        + f"""
  ) OR thread_id IN {{pending:Array(String)}})
GROUP BY thread_id
HAVING countIf({turn_liveness.live_sql(_BATCH_THREADS, heads=True)}) = 0
ORDER BY thread_id LIMIT {{threads:UInt32}}
"""
    )


def _params(org: str, namespace: str, writers: Sequence[str], batch: str) -> dict[str, Any]:
    return {"org": org, "ns": namespace, "writers": list(writers), "batch": batch}


async def batch_page(
    org: str,
    namespace: str,
    writers: Sequence[str],
    batch: str,
    *,
    turns: int,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The next `turns` distinct `{agent, thread_id, msg_id}` of the batch, in key order."""
    ch = ch or _default_client()
    params = {**_params(org, namespace, writers, batch), "turns": turns}
    return await ch.query_all(_page_sql(), params=params)


async def batch_size(
    org: str, namespace: str, writers: Sequence[str], batch: str, *, ch: _CHClient | None = None
) -> dict[str, int]:
    """`{"turns", "threads"}` the batch still holds; a duplicated row counts once."""
    ch = ch or _default_client()
    rows = await ch.query_all(_size_sql(), params=_params(org, namespace, writers, batch))
    row = rows[0] if rows else {}
    return {"turns": int(row.get("turns") or 0), "threads": int(row.get("threads") or 0)}


def page_of(
    rows: Sequence[Mapping[str, Any]], *, max_threads: int
) -> dict[tuple[str, str], list[str]]:
    """The leading rows whose keys fit one bound parameter, stopping before a thread past
    `max_threads`, grouped by (agent, thread_id). The page read orders by (agent,
    thread_id, msg_id), so a thread's rows are contiguous."""
    keys = [(str(r["agent"]), str(r["thread_id"]), str(r["msg_id"])) for r in rows]
    page: dict[tuple[str, str], list[str]] = {}
    for agent, tid, mid in fitting(keys):
        if (agent, tid) not in page and len(page) == max_threads:
            break
        page.setdefault((agent, tid), []).append(mid)
    return page


async def tombstone_batch_page(
    org: str,
    namespace: str,
    writers: Sequence[str],
    batch: str,
    page: Mapping[tuple[str, str], Sequence[str]],
    *,
    when: datetime,
    ch: _CHClient | None = None,
) -> None:
    """Tombstone one page: each thread's embeddings, the turns in one waited mutation,
    the title of each thread it emptied, then the embeddings again for a hand-off that
    landed meanwhile (the order of `tombstone_messages`)."""
    if not page:
        return
    ch = ch or _default_client()
    tids = sorted({tid for _, tid in page})
    for (agent, tid), ids in page.items():
        await tombstone_embeddings(org, namespace, agent, tid, msg_ids=list(ids), when=when, ch=ch)
    await ch.execute(
        _TOMBSTONE_PAGE_SQL,
        params={
            **_params(org, namespace, writers, batch),
            "now": when,
            "tids": tids,
            "keys": [(agent, tid, mid) for (agent, tid), ids in page.items() for mid in ids],
        },
    )
    await untitle_emptied_threads(org, namespace, tids, when=when, ch=ch)
    for (agent, tid), ids in page.items():
        await tombstone_embeddings(org, namespace, agent, tid, msg_ids=list(ids), when=when, ch=ch)


async def left_titled_threads(
    org: str,
    namespace: str,
    writers: Sequence[str],
    batch: str,
    *,
    threads: int,
    ch: _CHClient | None = None,
) -> list[str]:
    """Up to `threads` ids of threads the batch's tombstoned turns emptied whose title, or
    the titler's refusal mark, is still set: a call that stopped between its mutation and
    the titles left them, and no later page reaches them."""
    ch = ch or _default_client()
    params = {
        **_params(org, namespace, writers, batch),
        "threads": threads,
        "refused": TITLE_REFUSED,
    }
    return [str(r["thread_id"]) for r in await ch.query_all(_LEFT_TITLED_SQL, params=params)]


async def left_titled_or_pending(
    org: str,
    namespace: str,
    writers: Sequence[str],
    batch: str,
    *,
    pending: Sequence[str],
    after: str,
    threads: int,
    ch: _CHClient | None = None,
) -> list[str]:
    """`left_titled_threads` under the Postgres authority, past thread `after`: the threads
    the projection shows titled, and those of `pending`, whose publication may not have
    reached it. Which still show the titler's work is the heads' to say."""
    ch = ch or _default_client()
    params = {
        **_params(org, namespace, writers, batch),
        "threads": threads,
        "refused": TITLE_REFUSED,
        "pending": list(pending),
        "after": after,
    }
    rows = await ch.query_all(_left_titled_or_pending_sql(), params=params)
    return [str(r["thread_id"]) for r in rows]
