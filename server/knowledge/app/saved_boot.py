"""The copy of the saved state ClickHouse's `loom.conversations` holds into the conversation
message heads, run once before a process serves under the Postgres authority, or by
`loom knowledge copy-saved`.

Under the Postgres authority a message's saved state is its head
(server/knowledge/store/pg_conversation_states.py), published to ClickHouse's
`loom.conversation_states`; the rows keep what their writer wrote. A deployment whose
earlier build saved messages holds that state on the rows alone (`is_saved`, `saved_at`,
the saver as `user_id`). The first boot copies it: a walk in (org, namespace, thread_id)
order, a page at a time, each page one transaction that locks the walk row in
`loom.saved_states_backfill`, reads the page's saved messages, inserts the heads no head of
their key holds, sends those heads' projection rows and marks their namespaces, then saves
the page's last thread. The release that brings the heads is a full stop, so nothing else
writes while the copy runs, and a stop before the commit leaves no head: the page is read
again and sent again, which the projection keeps at a later version. A message whose head
Postgres cannot store (`pg_conversation_states.headless`: a NUL in its key or its saver, or
a key too long for the indexes) gets its projection row and no head, and its saver's unsave
writes the next version there (`state_saves.unsave_headless`). The messages in the scope of
an erasure not completed are left out, so the saga, when it resumes, meets none the copy
brought back. The rows are not cleared: they are the messages.

A boot copies only as many saved rows as fit its share of the startup budget
(`SAVED_BOOT_COPY_MAX_ROWS`); more are copied by the command with every process stopped
(docs/operations/upgrades.md).
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from server.core import pg
from server.core.ch import query_tag
from server.core.datetimes import as_aware_utc
from server.erasure.app import ledger_reads
from server.erasure.domain.scopes import parse_namespace_list, parse_session_scope
from server.knowledge.app import state_publish
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_conversation_states as states
from server.workers import pg_publish_jobs

log = logging.getLogger("loom.knowledge.saved_boot")

# The saved rows one walker copies in this copy's 240 s share of the 900 s startup budget,
# at the rate the thread copy assumes for hosted stores (about 4,200 heads a second). A
# count above it refuses the boot and names the command.
# not a setting: it sizes the copy to the startup probe's budget, which no setting moves
SAVED_BOOT_COPY_MAX_ROWS = 1_000_000
# not a setting: a page's saved rows, two ClickHouse reads by key range and one insert
PAGE_ROWS = 5000
COMMAND = "loom knowledge copy-saved"


class SavedCopyTooLarge(RuntimeError):
    """The saved rows are more than a boot copies within its budget."""


@dataclass
class Copied:
    pages: int = 0
    heads: int = 0
    # Saved messages whose head Postgres cannot store: a projection row, no head.
    headless: int = 0
    # Saved messages in the scope of an erasure not completed.
    left_out: int = 0


@dataclass(frozen=True)
class _LeftOut:
    """The scopes of the erasures not completed. An org whose scope cannot be read is left
    out whole."""

    orgs: frozenset[str]
    namespaces: frozenset[tuple[str, str]]
    users: frozenset[tuple[str, str]]
    sessions: frozenset[tuple[str, str, str]]

    def covers(self, row: dict[str, Any]) -> bool:
        org = row["org"]
        return (
            org in self.orgs
            or (org, row["namespace"]) in self.namespaces
            or (org, row["user_id"]) in self.users
            or (org, row["namespace"], row["thread_id"]) in self.sessions
        )


def _left_out(ledger: list[dict[str, Any]]) -> _LeftOut:
    orgs: set[str] = set()
    namespaces: set[tuple[str, str]] = set()
    users: set[tuple[str, str]] = set()
    sessions: set[tuple[str, str, str]] = set()
    for row in ledger:
        org, scope_type, value = str(row["org"]), row["scope_type"], str(row["scope_value"])
        try:
            if scope_type == "user_id":
                users.add((org, value))
            elif scope_type == "namespace":
                namespaces.add((org, value))
            elif scope_type == "namespace_list":
                namespaces.update((org, ns) for ns in parse_namespace_list(value))
            elif scope_type == "session":
                session = parse_session_scope(value)
                sessions.add((org, session.namespace, session.session_id))
            else:
                orgs.add(org)
        except ValueError:
            orgs.add(org)
    return _LeftOut(frozenset(orgs), frozenset(namespaces), frozenset(users), frozenset(sessions))


async def copy_at_boot(ch: Any) -> Copied:
    """Under the Postgres authority, copy the saved messages into heads unless the copy has
    ended; refuses the boot when they are too many for it. ClickHouse-only, nothing."""
    if not pg.enabled():
        return Copied()
    with query_tag("boot.saved_states_copy"):
        if await states.copy_ended():
            return Copied()
        rows = await conversation_repo.saved_row_count(SAVED_BOOT_COPY_MAX_ROWS, ch=ch)
        if rows > SAVED_BOOT_COPY_MAX_ROWS:
            raise SavedCopyTooLarge(
                f"loom.conversations holds more than {SAVED_BOOT_COPY_MAX_ROWS} saved rows, "
                f"more than a boot copies into Postgres: stop every process, run `{COMMAND}` "
                "with this build, then start the servers"
            )
        copied = await walk(ch)
    if copied.pages:
        log.info(
            "copied %d saved conversation messages into Postgres; %d whose head Postgres "
            "cannot store kept in ClickHouse alone; %d left out for an erasure not completed",
            copied.heads,
            copied.headless,
            copied.left_out,
        )
    return copied


async def walk(ch: Any, *, say: Callable[[Copied], None] | None = None) -> Copied:
    """The walk from its saved key to the end; returns at once when it has ended, and once
    another process ended it. `say` hears the totals after each page."""
    copied = Copied()
    left_out = _left_out(await ledger_reads.uncompleted())
    # The boot's own session: no statement timeout, so a page queued behind another
    # process's waits for it and never fails the boot.
    async with pg.migration_session() as conn:
        while True:
            async with conn.transaction():
                # Idle in the transaction while the ClickHouse reads and the send run.
                idle_ms = pg.idle_across_ch_ms(reads=2, writes=1)
                await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
                after = await states.lock_copy(conn)
                if after is None:
                    return copied
                rows, last = await conversation_repo.saved_page(after, PAGE_ROWS, ch=ch)
                kept = [r for r in rows if not left_out.covers(r)]
                version = await states.clock_us(conn)
                headless: list[states.Head] = []
                stored: list[states.Head] = []
                for head in (_head(r, version) for r in kept):
                    if states.headless(head.org, head.namespace, head.key, head.user_id):
                        headless.append(head)
                    else:
                        stored.append(head)
                inserted = await states.insert_copied(conn, stored)
                sent = headless + inserted
                await pg_publish_jobs.insert(
                    state_publish.PROJECTION, [state_publish.head_row(h) for h in sent]
                )
                await states.mark({(h.org, h.namespace) for h in sent})
                if last is None:
                    await states.end_copy(conn)
                else:
                    await states.advance_copy(conn, last)
            copied.pages += 1
            copied.heads += len(inserted)
            copied.headless += len(headless)
            copied.left_out += len(rows) - len(kept)
            if say is not None:
                say(copied)
            if last is None:
                return copied


def _head(row: dict[str, Any], version: int) -> states.Head:
    return states.Head(
        org=row["org"],
        namespace=row["namespace"],
        thread_id=row["thread_id"],
        agent=row["agent"],
        msg_id=row["msg_id"],
        user_id=row["user_id"],
        is_saved=True,
        saved_at=as_aware_utc(row["first_saved"]),
        tombstoned_at=None,
        summary_msg_id="",
        released_by="",
        released_ts=None,
        ts=as_aware_utc(row["last_ts"]),
        version=version,
    )
