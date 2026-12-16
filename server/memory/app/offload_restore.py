"""The context offload heads after a restore, run by `loom reconcile` once the erasures ran
again, with every server and worker stopped (docs/operations/backup-and-recovery.md): the
live heads whose bytes no store holds any more are deleted, org by org, and every other
head is kept, so nothing a writer asked to keep is lost.

- After a Postgres restore a head restored to a write the point kept may name an object a
  replacement after the point deleted. The org's live heads under its offloads prefix in
  the configured bucket, read in their keys' order, are matched against one listing of
  that prefix, a page at a time; a head whose object the listing lacks goes. An object
  whose head the restore lost is left to the bucket walk
  (`server.memory.workers.offload_gc`).
- After a ClickHouse restore a head may name an `#offload/` row written after the point.
  The org's live `ch:` heads are read a page at a time and their rows by key and sha256; a
  head whose row is gone, or holds other bytes, goes.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any, Literal

from server.core import object_store, pg
from server.core.ch_params import chunks
from server.memory.store import offload_rows
from server.memory.store import pg_context_offloads as heads
from server.settings import settings

# not a setting: the heads one statement reads or deletes, and a listing's page
_PAGE = 1000

_Gone = tuple[str, str, uuid.UUID]


@dataclass
class Reconciled:
    checked: int = 0
    deleted: int = 0

    def line(self) -> str:
        return (
            f"context offloads: {self.checked} live heads checked, {self.deleted} whose bytes "
            "are gone deleted"
        )


async def reconcile(restored: Literal["clickhouse", "postgres"], *, ch: Any) -> Reconciled:
    """Under the Postgres authority, delete the live heads whose bytes the restore of
    `restored` left in no store."""
    done = Reconciled()
    if not pg.enabled():
        return done
    for org in await heads.orgs_with_heads():
        if restored == "postgres":
            await _objects(org, done)
        else:
            await _rows(org, done, ch=ch)
    return done


async def _listed(bucket: str, prefix: str) -> AsyncIterator[str]:
    after = ""
    while True:
        page = await object_store.list_page(bucket, prefix, start_after=after, max_keys=_PAGE)
        for listed in page.objects:
            yield listed.key
        if not page.more or not page.objects:
            return
        after = page.objects[-1].key


async def _objects(org: str, done: Reconciled) -> None:
    """`org`'s live heads whose object its offloads prefix no longer holds. Both reads go
    in key order (a str compares by code point, which is UTF-8's byte order), so one walk
    of each decides. A head naming another bucket, or a key outside the prefix (written
    before a prefix change), is kept: no listing here can say."""
    bucket = settings.document_s3_bucket
    if not bucket:
        return
    prefix = object_store.offload_prefix(org)
    listing = _listed(bucket, prefix)
    current = await anext(listing, None)
    gone: list[_Gone] = []
    async for h in heads.bucket_heads(org, object_store.Location(bucket, prefix).uri()):
        done.checked += 1
        key = object_store.Location.parse(h["location"]).key
        while current is not None and current < key:
            current = await anext(listing, None)
        if current != key:
            gone.append((h["namespace"], h["blob_key"], h["write_id"]))
        if len(gone) >= _PAGE:
            done.deleted += await heads.delete_heads(org, gone)
            gone = []
    done.deleted += await heads.delete_heads(org, gone)


async def _rows(org: str, done: Reconciled, *, ch: Any) -> None:
    """`org`'s live `ch:` heads whose row ClickHouse no longer holds with their bytes."""
    after = ("", "")
    while True:
        page = await heads.row_heads(org, after=after, limit=_PAGE)
        done.checked += len(page)
        rows = [(h["namespace"], heads.ch_key(h["location"]) or "", h["sha256"]) for h in page]
        held: set[tuple[str, str]] = set()
        for batch in chunks(rows):
            held |= await offload_rows.held(org, batch, ch=ch)
        gone = [
            (h["namespace"], h["blob_key"], h["write_id"])
            for h, (ns, key, _) in zip(page, rows, strict=True)
            if (ns, key) not in held
        ]
        done.deleted += await heads.delete_heads(org, gone)
        if len(page) < _PAGE:
            return
        after = (page[-1]["namespace"], page[-1]["blob_key"])
