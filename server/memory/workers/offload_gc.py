"""Deletes the context offload objects no head names, once a day old, under the Postgres
authority.

It walks the objects under the offloads root of the document bucket
(`object_store.offload_root`). An object no head names is the bytes of a write whose head
never committed, of a head whose object delete failed (a replacement's, the retention
sweep's), or of a head a Postgres restore lost.

It walks the prefix a page of 1,000 keys at a time from where the last pass stopped (the
pass cursor), as the originals' sweep walks theirs (`server.knowledge.workers.blob_gc`),
`document_blob_gc_object_pages` pages a pass. Each page is one listing, one probe of the
heads' write id index for the page's keys (`pg_context_offloads.named`) and one delete. At
the end of the prefix the cursor is the root itself, which sorts before every key under
it, so the next pass starts over. Keys Loom writes fit the cursor (`object_store.MAX_KEY`).
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import timedelta

from server.core import object_store, pg
from server.memory.store import pg_context_offloads as heads
from server.settings import settings
from server.workers import pass_context
from server.workers.status import record_pass

log = logging.getLogger(__name__)

WORKER = "context_offload_gc"
_OBJECT_PAGE = 1000  # not a setting: the S3 listing's limit
# Far longer than an offload takes from its upload to its head's commit, so an object this
# old that no head names will never have one.
ORPHAN_AGE = timedelta(days=1)  # not a setting: a bound on a write's own duration


@dataclass(frozen=True)
class OffloadGcResult:
    objects: int  # objects no head named, deleted this pass


def _writes(page: object_store.Page) -> dict[tuple[str, str, uuid.UUID], str]:
    """The page's offload objects old enough to delete, by (org, namespace, write id)."""
    out = {}
    for listed in page.objects:
        scope = object_store.offload_scope_of(listed.key)
        if scope is None or page.at - listed.modified < ORPHAN_AGE:
            continue
        org, namespace, _user, write_id = scope
        if pg.unstorable((org, namespace)):
            continue  # no write stores such a name: not an offload's
        try:
            out[(org, namespace, uuid.UUID(hex=write_id))] = listed.key
        except ValueError:
            continue
    return out


async def _walk() -> int:
    bucket = settings.document_s3_bucket
    root = object_store.offload_root()
    after = pass_context.resume_cursor()
    if not after.startswith(root):
        after = ""  # a cursor from before a prefix change
    swept = 0
    for _ in range(int(settings.document_blob_gc_object_pages)):
        try:
            page = await object_store.list_page(
                bucket, root, start_after=after, max_keys=_OBJECT_PAGE
            )
        except object_store.ObjectStoreError as e:
            # The next pass resumes from this cursor.
            pass_context.note_failure(e, "context_offload_gc: bucket walk")
            break
        writes = _writes(page)
        named = await heads.named([(org, ns, w.hex) for org, ns, w in writes])
        doomed = [key for (org, ns, w), key in writes.items() if (org, ns, w.hex) not in named]
        try:
            await object_store.delete(bucket, doomed)
            swept += len(doomed)
        except object_store.ObjectStoreError as e:
            # The next walk tries them again.
            pass_context.note_failure(e, "context_offload_gc: bucket delete")
        after = page.objects[-1].key if page.more and page.objects else ""
        # Set after every page, so a pass cut at its deadline keeps this page's progress.
        pass_context.set_cursor(after or root)
        if not after:
            break
    return swept


async def run_pass() -> OffloadGcResult:
    swept = 0
    with record_pass(WORKER) as rec:
        if settings.document_s3_bucket:
            swept = await _walk()
        rec.outcome = {"objects_deleted": swept}
    if swept:
        log.info("%s: deleted %d offload object(s) no head names", WORKER, swept)
    else:
        pass_context.mark_idle()
    return OffloadGcResult(objects=swept)
