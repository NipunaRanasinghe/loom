"""context.offload and context.fetch under the Postgres authority: the offload is a head in
Postgres (`pg_context_offloads`) whose bytes are never there
(docs/architecture/storage-layout.md, "Context offloads").

- With `document_object_store = s3` the bytes are an object in the document bucket under
  the offloads root (`object_store.offload_location`), written with their sha256; without
  one they are a `loom.context_blobs` row keyed `#offload/<write id>` with the offload's
  expiry, which the table's TTL removes.
- A repeat of the content the key's live head holds, by the same user, writes no bytes: it
  moves the head's expiry and sets its summary and type in place, unless a `ch:` row would
  expire before the new expiry.
- Any other write puts the bytes first, then the head in one transaction, then deletes
  the object the head named before. A replaced row is left to its TTL, and an object
  whose delete failed, or whose head never committed, to the bucket walk
  (`server.memory.workers.offload_gc`).
- A fetch reads the head, then the bytes where it says. Bytes that are gone (a restore,
  or a replacement that committed after the head was read) answer found=false, after one
  more read of the head finds it names no other location; a store that fails answers 503.
  A key Postgres cannot store has no head: found=false, as ClickHouse-only answers.
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime
from typing import Any

from server.core import object_store
from server.core.datetimes import as_aware_utc, to_naive_utc
from server.core.errors import ValidationError
from server.core.pg import unstorable
from server.memory.store import offload_rows
from server.memory.store import pg_context_offloads as heads
from server.settings import settings

log = logging.getLogger(__name__)


def refuse_unstorable(**columns: object) -> None:
    """ValidationError (422) naming the first of `columns` that holds text Postgres cannot
    store: the head would have no home."""
    for name, value in columns.items():
        if unstorable(value):
            raise ValidationError(
                f"{name} holds a NUL character or a lone surrogate, which Postgres cannot store",
                field=name,
            )


def _repeats(held: heads.Head, new: heads.Offload) -> bool:
    """Whether `held`'s bytes serve `new`: the same content by the same user (an object's
    key and a row's identity name the user whose erasure deletes them), and a row that
    outlives the new expiry. The type is kept on the head alone, so a refresh sets it."""
    if (held.sha256, held.user_id) != (new.sha256, new.user_id):
        return False
    if heads.ch_key(held.location) is None:
        return True
    return held.bytes_expires_at is not None and new.expires_at <= held.bytes_expires_at


async def _put_bytes(new: heads.Offload, raw: bytes, text: str) -> heads.Head:
    """The bytes of a new write stored, and the head that names them."""
    write_id = uuid.uuid4()
    if settings.document_object_store == "s3":
        loc = object_store.offload_location(new.org, new.namespace, new.user_id, write_id.hex)
        async with object_store.transfer() as lease:
            await object_store.put(loc, raw, new.sha256, lease)
        return heads.Head(**vars(new), write_id=write_id, location=loc.uri(), bytes_expires_at=None)
    key = heads.CH_KEY_PREFIX + write_id.hex
    await offload_rows.insert(
        {
            "org": new.org,
            "namespace": new.namespace,
            "agent": new.agent,
            "user_id": new.user_id,
            "session_id": new.session_id,
            "run_id": new.run_id,
            "blob_key": key,
            "content": text,
            "content_bytes": new.content_bytes,
            "content_type": new.content_type,
            "sha256": new.sha256,
            "created_at": to_naive_utc(new.created_at),
            "expires_at": to_naive_utc(new.expires_at),
        }
    )
    return heads.Head(
        **vars(new),
        write_id=write_id,
        location=heads.ch_location(key),
        bytes_expires_at=new.expires_at,
    )


async def offload(
    identity: dict[str, Any],
    *,
    blob_key: str,
    text: str,
    raw: bytes,
    sha256: str,
    content_type: str,
    summary: str,
    created_at: datetime,
    expires_at: datetime,
) -> None:
    """Store the offload of `text` under `blob_key`: a repeat moves the live head's expiry,
    anything else writes new bytes and replaces the head. Times are naive UTC and stored in
    whole seconds."""
    refuse_unstorable(**identity, content_type=content_type, summary=summary)
    new = heads.Offload(
        **identity,
        blob_key=blob_key,
        summary=summary,
        content_type=content_type,
        sha256=sha256,
        content_bytes=len(raw),
        created_at=as_aware_utc(created_at.replace(microsecond=0)),
        expires_at=as_aware_utc(expires_at.replace(microsecond=0)),
    )
    held = await heads.read(new.org, new.namespace, blob_key)
    if held is not None and _repeats(held, new) and await heads.refresh(held, new):
        return
    replaced = await heads.write(await _put_bytes(new, raw, text))
    if replaced is not None:
        try:
            await object_store.delete_locations([replaced])
        except object_store.ObjectStoreError as e:
            # No head names it now: the bucket walk deletes it once it is a day old.
            log.warning("context.offload: the replaced object was not deleted: %s", e)


async def _content(head: heads.Head) -> str | None:
    """The head's bytes as text, or None when its store no longer holds them; a store that
    fails raises (503)."""
    key = heads.ch_key(head.location)
    if key is not None:
        return await offload_rows.content(head.org, head.namespace, key, head.sha256)
    data = await object_store.read(object_store.Location.parse(head.location))
    return None if data is None else data.decode("utf-8")


async def fetch(org: str, namespace: str, blob_key: str) -> tuple[heads.Head, str] | None:
    """The key's live head and its content; None when it has no live head or its bytes are
    gone. Bytes gone under a head read before a replacement committed are read where the
    head names them now."""
    if unstorable((org, namespace, blob_key)):
        return None  # no head holds what Postgres cannot store
    head = await heads.read(org, namespace, blob_key)
    if head is None:
        return None
    text = await _content(head)
    if text is not None:
        return head, text
    again = await heads.read(org, namespace, blob_key)
    if again is None or again.location == head.location:
        return None
    text = await _content(again)
    return None if text is None else (again, text)
