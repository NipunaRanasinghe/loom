"""The ClickHouse reads that copy the document-source registry, its push setup and its
mirrors into Postgres at the first boot under the Postgres authority
(`server/knowledge/app/sources_boot.py`).

A page is two reads: the keys of the next rows past the cursor, without FINAL so that the
LIMIT stops the read, then the newest row of each key in that range, with FINAL. ClickHouse's
key analysis skips a tuple comparison, so each bound is spelled out column by column. Under
the Postgres authority no build writes these tables but an erasure, so the copy reads
them frozen (`mode_steps.run_once` reads each page sequentially consistent)."""

from __future__ import annotations

from typing import Any, NamedTuple

from server.core.repo_base import _CHClient, _default_client
from server.knowledge.store import pg_source_push, pg_sources

Key = tuple[str, str, str]


class CopyPage(NamedTuple):
    rows: list[dict[str, Any]]
    last: Key | None  # the page's last key; None once the table ended


class Table(NamedTuple):
    name: str
    key: str  # the third column of the sorting key (org, namespace, key)
    select: str


SOURCES = Table(
    "loom.knowledge_sources",
    "name",
    ", ".join(
        "toString(source_id) AS source_id" if c == "source_id" else c for c in pg_sources.COLUMNS
    ),
)
PUSH = Table(
    "loom.knowledge_source_push",
    "source_id",
    ", ".join((*pg_source_push.COLUMNS, "source_class", "updated_at")),
)
MIRRORS = Table("loom.knowledge_mirrors", "mirror", "org, namespace, mirror, deleted, version")


async def page(table: Table, after: Key, limit: int, *, ch: _CHClient | None = None) -> CopyPage:
    """The newest rows of the next `limit` keys of `table` past `after`, in key order."""
    ch = ch or _default_client()
    k = table.key
    past = (
        "(org > {a_org:String} OR (org = {a_org:String} AND (namespace > {a_ns:String}"
        f" OR (namespace = {{a_ns:String}} AND {k} > {{a_key:String}}))))"
    )
    start = {"a_org": after[0], "a_ns": after[1], "a_key": after[2]}
    keys = await ch.query_one(
        f"SELECT count() AS n, max((org, namespace, toString({k}))) AS last FROM ("
        f"SELECT org, namespace, {k} FROM {table.name} WHERE {past} "
        f"ORDER BY org, namespace, {k} LIMIT {{lim:UInt32}}) SETTINGS max_threads = 1",
        params={**start, "lim": int(limit)},
    )
    if not keys or not int(keys["n"]):
        return CopyPage([], None)
    org, namespace, key = (str(v) for v in keys["last"])
    last = (org, namespace, key)
    rows = await ch.query_all(
        f"SELECT {table.select} FROM {table.name} FINAL "
        f"WHERE org >= {{a_org:String}} AND org <= {{z_org:String}} AND {past} "
        "AND (org < {z_org:String} OR (org = {z_org:String} AND (namespace < {z_ns:String}"
        f" OR (namespace = {{z_ns:String}} AND {k} <= {{z_key:String}})))) "
        f"ORDER BY org, namespace, {k}",
        params={**start, "z_org": last[0], "z_ns": last[1], "z_key": last[2]},
    )
    return CopyPage(rows, last if int(keys["n"]) == limit else None)


__all__ = ["MIRRORS", "PUSH", "SOURCES", "CopyPage", "Key", "Table", "page"]
