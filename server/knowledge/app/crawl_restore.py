"""Offline restore retires every crawl registration and invalidates its approvals."""

from __future__ import annotations

import dataclasses
from typing import Any

from server.core.ch import get_client, set_query_tag
from server.knowledge.app import sources as source_ops
from server.knowledge.app.connected_restore import offline_refusal
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.sources import KnowledgeSource, retired
from server.knowledge.store import sources as source_store
from server.settings import settings


async def _retire(source: KnowledgeSource, *, ch: Any) -> None:
    # A crawl row can carry a worker marker. The worker step runs first and, where it
    # reads the registry, verified or refused that row; here it is retired like any
    # other, its raw columns kept.
    async with source_ops.sources_lease(source.org, source.namespace):
        pending = await source_ops._queue_retirement(source)
        current = await source_store.latest_source(source.org, source.namespace, source.name, ch=ch)
        if (
            current is not None
            and current.credential_mode == "crawl"
            and current.source_id == source.source_id
        ):
            await source_store.insert_source(
                dataclasses.replace(retired(current, pending), crawl_generation=""), ch=ch
            )


async def restore_all(*, apply: bool, ch: Any) -> None:
    """No restored crawl approval survives: an administrator registers the source again."""
    if ch is not get_client():
        raise RestoreRefused("crawl_restore_target_mismatch")
    set_query_tag("knowledge.crawl.restore")
    if why := await offline_refusal(ch):
        raise RestoreRefused(why)
    maximum = settings.knowledge_crawl_registry_scan_limit
    for org in await source_store.crawl_orgs(maximum=maximum, ch=ch):
        history = await source_store.crawl_history(org, maximum=maximum, ch=ch)
        if not apply:
            continue
        if why := await offline_refusal(ch):
            raise RestoreRefused(why)
        seen = set()
        for source in history:
            identity = source.namespace, source.source_id
            if identity not in seen:
                await _retire(source, ch=ch)
                seen.add(identity)
        await source_store.invalidate_crawl_approvals(org, ch=ch)
