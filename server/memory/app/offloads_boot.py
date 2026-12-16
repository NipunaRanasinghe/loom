"""The copy of the context offloads ClickHouse's `loom.context_blobs` holds into Postgres
heads, run once before a process serves under the Postgres authority.

Under the Postgres authority an offload is a head in `loom.context_offloads`
(`offload_heads`); a deployment whose earlier build offloaded holds each offload as a row
under the caller's key alone. The first boot copies the live ones: a walk in
(org, namespace, blob_key) order, a page at a time, each page one transaction that locks
the walk row in `loom.offloads_backfill`, reads the page's rows and inserts a head for
each that names its row (`ch:<blob_key>`, with the row's sha256 and its expiry as the
bytes' expiry), then saves the page's last key. No bytes move: the rows stay, and expire
by their own TTL. The release that brings the heads is a full stop, so nothing else
writes while the copy runs, and every booting process walks to the end before it serves.
A search's parked pages stay rows. A row with an identity column or a type Postgres
cannot store gets no head, and the copy counts it; a NUL in a summary is dropped. The rows
in the scope of an erasure not completed are left out, so the saga, when it resumes,
meets no head the copy brought back.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.core.datetimes import as_aware_utc
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import unfinished
from server.memory.app.search_pages import PAGE_PREFIX
from server.memory.store import offload_rows
from server.memory.store import pg_context_offloads as heads

log = logging.getLogger("loom.memory.offloads_boot")

# not a setting: a page's rows, one ClickHouse read by key range and one insert
PAGE_ROWS = 2000

_STORED = (
    "org",
    "namespace",
    "blob_key",
    "agent",
    "user_id",
    "session_id",
    "run_id",
    "content_type",
    "sha256",
)


@dataclass
class Copied:
    pages: int = 0
    heads: int = 0
    # Rows holding text Postgres cannot store in a key, identity or type column: no head.
    unstorable: int = 0
    # Rows in the scope of an erasure not completed.
    left_out: int = 0


async def copy_at_boot(ch: Any) -> Copied:
    """Under the Postgres authority, copy ClickHouse's offloads into heads unless the copy
    has ended. ClickHouse-only, nothing."""
    if not pg.enabled():
        return Copied()
    with query_tag("boot.offloads_copy"):
        if await heads.copy_ended():
            return Copied()
        copied = await walk(ch)
    if copied.pages:
        log.info(
            "copied %d context offloads into Postgres; %d holding text Postgres cannot store "
            "left without a head; %d left out for an erasure not completed",
            copied.heads,
            copied.unstorable,
            copied.left_out,
        )
    return copied


async def walk(ch: Any) -> Copied:
    """The walk from its saved key to the end; returns at once once another process ended
    it."""
    copied = Copied()
    left_out = unfinished(await ledger_reads.uncompleted())
    # The boot's own session: no statement timeout, so a page queued behind another
    # process's waits for it and never fails the boot.
    async with pg.migration_session() as conn:
        while True:
            async with conn.transaction():
                # Idle in the transaction while the ClickHouse read runs.
                idle_ms = pg.idle_across_ch_ms(reads=1)
                await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
                after = await heads.lock_copy(conn)
                if after is None:
                    return copied
                rows, last = await offload_rows.copy_page(
                    after, PAGE_ROWS, pages=PAGE_PREFIX, ch=ch
                )
                kept = [
                    r for r in rows if not left_out.covers(r["org"], r["namespace"], r["user_id"])
                ]
                stored = [r for r in kept if not pg.unstorable([r[c] for c in _STORED])]
                copied.heads += await heads.insert_copied(conn, [_head(r) for r in stored])
                if last is None:
                    await heads.end_copy(conn)
                else:
                    await heads.advance_copy(conn, last)
            copied.pages += 1
            copied.unstorable += len(kept) - len(stored)
            copied.left_out += len(rows) - len(kept)
            if last is None:
                return copied


def _head(row: dict[str, Any]) -> heads.Head:
    expires = as_aware_utc(row["expires_at"])
    return heads.Head(
        org=row["org"],
        namespace=row["namespace"],
        blob_key=row["blob_key"],
        agent=row["agent"],
        user_id=row["user_id"],
        session_id=row["session_id"],
        run_id=row["run_id"],
        summary=str(row["summary"]).replace("\x00", ""),
        content_type=row["content_type"],
        sha256=row["sha256"],
        content_bytes=int(row["content_bytes"]),
        created_at=as_aware_utc(row["created_at"]),
        expires_at=expires,
        write_id=uuid.uuid4(),
        location=heads.ch_location(row["blob_key"]),
        bytes_expires_at=expires,
    )
