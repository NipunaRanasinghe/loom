"""A conversation thread's title, metadata and run as the request path reads them: under the
Postgres authority the thread's head in Postgres (server/knowledge/store/pg_threads.py),
which no write brings back once an erasure deleted it; under ClickHouse-only the live row
of ClickHouse's `loom.conversation_threads`. A Postgres-mode read sends no statement on
that table, which there is the heads' projection for the titler's scan. A key Postgres
cannot store holds no head and reads as none."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import Any

from server.core import pg
from server.core.datetimes import to_naive_utc
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_threads, session_lexical


def _row(head: pg_threads.Head) -> dict[str, Any]:
    """A head in the shape of ClickHouse's row (`ThreadRow`), its times naive UTC."""
    return {
        "thread_id": head.thread_id,
        "title": head.title,
        "metadata": head.metadata,
        "run_id": head.run_id,
        "user_id": head.user_id,
        "created_at": to_naive_utc(head.created_at),
        "updated_at": to_naive_utc(head.updated_at),
        "agent": head.agent,
    }


async def fetch_thread(
    org: str, namespace: str, agent: str | None, thread_id: str
) -> Mapping[str, Any] | None:
    """The thread's metadata, or with `agent` only when that agent owns it; None when it
    has none."""
    if pg.enabled():
        head = await pg_threads.fetch_head(org, namespace, thread_id, agent=agent)
        return None if head is None else _row(head)
    return await conversation_repo.fetch_thread(org, namespace, agent, thread_id)


async def namespace_titles(org: str, namespace: str, thread_ids: list[str]) -> dict[str, str]:
    """thread_id -> title of those of `thread_ids` that have metadata."""
    if pg.enabled():
        titles = await pg_threads.titles(org, [(namespace, t) for t in thread_ids])
        return {thread_id: title for (_, thread_id), title in titles.items()}
    return await conversation_repo.thread_titles(org, namespace, thread_ids)


async def session_titles(
    org: str, pairs: Collection[tuple[str, str]]
) -> dict[tuple[str, str], str]:
    """(namespace, thread_id) -> title of those of `pairs` that have metadata, across
    namespaces: a search's hits."""
    if pg.enabled():
        return await pg_threads.titles(org, pairs)
    return await session_lexical.thread_titles(org, list(pairs))


async def head_title(org: str, namespace: str, thread_id: str) -> str:
    """Under the Postgres authority, the thread's title, '' when it has no head."""
    head = await pg_threads.fetch_head(org, namespace, thread_id)
    return "" if head is None else head.title
