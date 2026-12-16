"""ClickHouse's `loom.context_blobs` rows of context offloads under the Postgres authority:
the bytes of an offload written where no bucket is configured (a `#offload/<write id>`
row, kept to its expiry by the table's TTL), the reads of those and of the rows earlier
builds wrote under the caller's key, which copied heads name, and the boot copy's pages.
The heads are in Postgres (`pg_context_offloads`).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from server.core.ch import get_client
from server.memory.store.pg_context_offloads import CH_KEY_PREFIX
from server.memory.store.rows import next_version


async def insert(row: dict[str, Any], *, ch: Any = None) -> None:
    """One offload's bytes as a row: `row` holds the writer's identity, the row's key, the
    content and its sha256, size, type and times."""
    await (ch or get_client()).insert(
        "loom.context_blobs",
        [{**row, "summary": "", "tombstoned_at": None, "version": next_version()}],
    )


async def content(
    org: str, namespace: str, blob_key: str, sha256: str, *, ch: Any = None
) -> str | None:
    """The content of the key's row holding `sha256`, or None when no row does: a point read
    by the sort key, no FINAL, since every version of a key with one sha holds the same
    bytes."""
    row = await (ch or get_client()).query_one(
        "SELECT content FROM loom.context_blobs WHERE org = {org:String} "
        "AND namespace = {ns:String} AND blob_key = {key:String} AND sha256 = {sha:String} "
        "AND tombstoned_at IS NULL LIMIT 1",
        params={"org": org, "ns": namespace, "key": blob_key, "sha": sha256},
    )
    return None if row is None else str(row.get("content") or "")


async def held(
    org: str, keys: Sequence[tuple[str, str, str]], *, ch: Any = None
) -> set[tuple[str, str]]:
    """The (namespace, blob_key) of `keys`, each (namespace, blob_key, sha256) of `org`, that
    a row still holds with that sha256."""
    if not keys:
        return set()
    rows = await (ch or get_client()).query_all(
        "SELECT DISTINCT namespace, blob_key FROM loom.context_blobs "
        "WHERE org = {org:String} AND (namespace, blob_key, sha256) IN "
        "{keys:Array(Tuple(String, String, String))} AND tombstoned_at IS NULL",
        params={"org": org, "keys": [tuple(k) for k in keys]},
    )
    return {(str(r["namespace"]), str(r["blob_key"])) for r in rows}


_COPY_COLUMNS = (
    "org, namespace, blob_key, agent, user_id, session_id, run_id, summary, content_type, "
    "sha256, content_bytes, created_at, expires_at"
)


async def copy_page(
    after: tuple[str, str, str], limit: int, *, pages: str, ch: Any
) -> tuple[list[dict[str, Any]], tuple[str, str, str] | None]:
    """A page of the live offloads earlier builds wrote under the caller's key, past the
    (org, namespace, blob_key) `after` in key order: not a search's parked page (keys
    starting `pages`), not an `#offload/` row. Returns the rows and the last key read, None
    at the end."""
    rows = await ch.query_all(
        f"SELECT {_COPY_COLUMNS} FROM loom.context_blobs FINAL "
        "WHERE (org, namespace, blob_key) > ({org:String}, {ns:String}, {key:String}) "
        "AND NOT startsWith(blob_key, {page:String}) AND NOT startsWith(blob_key, {own:String}) "
        "AND tombstoned_at IS NULL AND expires_at > now() "
        "ORDER BY org, namespace, blob_key LIMIT {limit:UInt32}",
        params={
            "org": after[0],
            "ns": after[1],
            "key": after[2],
            "page": pages,
            "own": CH_KEY_PREFIX,
            "limit": limit,
        },
    )
    if len(rows) < limit:
        return rows, None
    last = rows[-1]
    return rows, (str(last["org"]), str(last["namespace"]), str(last["blob_key"]))
