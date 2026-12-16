"""The ClickHouse statements that the Postgres authority's conversation thread heads need
(server/knowledge/store/pg_threads.py): which threads still hold a live turn, a thread's
opening turns with the user who wrote each, the copy of ClickHouse's thread rows into the
heads, and the rebuild of their projection from them. ClickHouse-only runs none of them.

`loom.conversations` is a plain MergeTree, read without `FINAL`. Every read of a live turn
is sequentially consistent: a guard or a delete decided on a replica that has not seen a
tombstone would keep a title written from the removed turns.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Collection
from typing import Any

from server.core import pg
from server.core.ch import sequential_reads
from server.core.ch_writes import committed_insert_settings
from server.core.key_range import after_key_params, after_key_sql
from server.core.repo_base import _CHClient, _default_client
from server.knowledge.domain import turn_liveness, turn_saves

# The rebuild's twin, named as server/core/schema/table_rebuild.py names its twins.
TWIN_SUFFIX = "_rebuild"
# The columns a copied row carries, in the head's order.
_COPY_COLUMNS = (
    "org, namespace, thread_id, agent, title, metadata, run_id, user_id, created_at, updated_at"
)
_KEY = ("org", "namespace", "thread_id")
# The projection's rows of one thread, for their tombstones.
_THREAD = "org = {org:String} AND namespace = {ns:String} AND thread_id = {tid:String}"


async def live_threads(
    org: str, namespace: str, thread_ids: Collection[str], *, ch: _CHClient | None = None
) -> set[str]:
    """Those of `thread_ids` that hold a live turn of any agent."""
    if not thread_ids:
        return set()
    ch = ch or _default_client()
    live = turn_liveness.live_sql(
        "org = {org:String} AND namespace = {ns:String} AND thread_id IN {tids:Array(String)}",
        heads=pg.enabled(),
    )
    with sequential_reads():
        rows = await ch.query_all(
            f"""
            SELECT DISTINCT thread_id FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND thread_id IN {{tids:Array(String)}} AND {live}
            """,
            params={"org": org, "ns": namespace, "tids": sorted(thread_ids)},
        )
    return {str(r["thread_id"]) for r in rows}


async def has_live_turn(
    org: str, namespace: str, thread_id: str, *, user_id: str, ch: _CHClient | None = None
) -> bool:
    """Whether the thread holds a live turn of `user_id`, or of anyone when it is '-'."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "tid": thread_id}
    live = turn_liveness.live_sql(_THREAD, heads=pg.enabled())
    by_user = ""
    if user_id != "-":
        # A turn's user is its saver, if it has one (`turn_saves`).
        by_user = "AND " + turn_saves.user_is_sql("{user:String}", _THREAD, heads=pg.enabled())
        params["user"] = user_id
    with sequential_reads():
        rows = await ch.query_all(
            f"""
            SELECT 1 FROM loom.conversations
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND thread_id = {{tid:String}} AND {live} {by_user}
            LIMIT 1
            """,
            params=params,
        )
    return bool(rows)


async def opening_turns(
    org: str, namespace: str, thread_id: str, *, limit: int, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """The first live user/assistant turns of a thread (any agent), oldest first, each with
    the user it belongs to: its saver, if it has one (`turn_saves`), else its writer's."""
    ch = ch or _default_client()
    bound = "org = {o:String} AND namespace = {ns:String} AND thread_id = {tid:String}"
    params = {"o": org, "ns": namespace, "tid": thread_id, "lim": limit}
    if pg.enabled():
        with sequential_reads():
            return await ch.query_all(
                f"""
                SELECT c.role AS role, c.content AS content,
                       {turn_saves.user_column("c")} AS user_id
                FROM loom.conversations AS c{turn_saves.state_join(bound)}
                WHERE c.org = {{o:String}} AND c.namespace = {{ns:String}}
                  AND c.thread_id = {{tid:String}}
                  AND {turn_liveness.live_sql(bound, heads=True, alias="c")}
                  AND c.role IN ('user', 'assistant')
                ORDER BY c.ts ASC, c.msg_id ASC
                LIMIT {{lim:UInt32}}
                """,
                params=params,
            )
    live = turn_liveness.live_sql(bound, heads=False)
    with sequential_reads():
        return await ch.query_all(
            f"""
            SELECT role, content, user_id FROM loom.conversations
            WHERE org = {{o:String}} AND namespace = {{ns:String}} AND thread_id = {{tid:String}}
              AND {live} AND role IN ('user', 'assistant')
            ORDER BY ts ASC, msg_id ASC
            LIMIT {{lim:UInt32}}
            """,
            params=params,
        )


async def thread_row_count(*, ch: _CHClient | None = None) -> int:
    """The rows of `loom.conversation_threads`, every version, which ClickHouse answers
    from its parts' metadata."""
    ch = ch or _default_client()
    rows = await ch.query_all("SELECT count() AS n FROM loom.conversation_threads")
    return int(rows[0]["n"]) if rows else 0


async def copy_page(
    after: tuple[str, str, str], limit: int, *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """Up to `limit` live thread rows past `after` in (org, namespace, thread_id) order, each
    its newest version: a page of the copy into the heads. A thread created again has
    versions in more than one `created_at` partition, so FINAL merges across them. The
    key bound is written column by column, so the primary index reads only the range past
    it (`server.core.key_range`)."""
    ch = ch or _default_client()
    with sequential_reads():
        return await ch.query_all(
            f"""
            SELECT {_COPY_COLUMNS} FROM loom.conversation_threads FINAL
            WHERE {after_key_sql(_KEY, ("String",) * 3)} AND tombstoned_at IS NULL
            ORDER BY org, namespace, thread_id
            LIMIT {{lim:UInt32}}
            SETTINGS do_not_merge_across_partitions_select_final = 0
            """,
            params={"lim": limit, **after_key_params(after)},
        )


async def replace_table(
    table: str, pages: AsyncIterator[list[dict[str, Any]]], *, ch: _CHClient | None = None
) -> int:
    """Fill a twin of `table` with the rows of `pages`, exchange it in and drop the old
    table: the rows written. A failed fill drops its twin."""
    ch = ch or _default_client()
    twin = table + TWIN_SUFFIX
    # A twin a run cut short left is read by nothing.
    await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
    rows = 0
    try:
        await ch.execute(f"CREATE TABLE {twin} AS {table}")
        async for page in pages:
            await ch.insert(twin, page, settings=committed_insert_settings())
            rows += len(page)
        await ch.execute(f"EXCHANGE TABLES {table} AND {twin}")
    except BaseException:
        await ch.execute(f"DROP TABLE IF EXISTS {twin} SYNC")
        raise
    await ch.execute(f"DROP TABLE {twin} SYNC")
    return rows
