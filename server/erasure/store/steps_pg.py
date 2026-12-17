"""Erasure of the Postgres memory authority: heads, revisions, their deliveries, journal
rows, staged vectors, redaction rows and content keys, and the replay answers, the first
step of a saga so nothing is published again from what it removes.

The step deletes in pages: transactions of at most `pg_erasure_page_rows` heads and
revisions, each cut from what the scope still holds, so a page's hold grows with the
page, not the scope, but for one read: a user page tests the tags of every consolidated
head in its namespaces for its dependents (`_DEPENDENTS`). Each page first takes the
scope's refusal locks exclusively, which orders it against commits and their erasure and
refusal checks: a namespace page its namespaces; a user page the user's `user_erasure`
lock, then, once it has read its cut, the cut's namespaces, so a commit of another user
in another namespace is not refused by the page's locks (`refusals.lock_erasure`,
`refusals.lock_namespaces`). A commit that has not taken its refusal locks yet answers
503 at once (`refusals.RefusalLocked`); its retry after the erasure refuses a write of a
memory the erasure removed (`pg_memory.MemoryErased`) or reads its peers anew when its
verdict links one (`pg_memory.PeerErased`); a commit that holds them makes the erasure
wait, and the erasure removes what that commit wrote in the erased scope. On a page and
between pages, the open ledger row of the erasure refuses every commit it may reach
(`refusals.ErasureUnfinished`): a user erasure's, every commit of the organization. A
page then advances the generations of the namespaces it removes rows from, so an
admission that captured the old one checks the gap again. A user's scope also takes the
consolidated rows the user's memories fed in their own namespace, in the same page as
the rows that fed them, so a crash leaves both or neither. A user's last page marks the
saga's step. Then the step waits out every publisher that may still be sending what any
page deleted: a publisher stops sending when its lease is about to end, an insert it
sent before then starts within the transit allowance of the lease's end
(`pg_lease.leased`), and it runs for at most the write limit (`ch.write_limit_s`,
`pg.wait_out`). The ClickHouse steps that follow then find every copy that arrives
within that bound. After the wait a namespace's step deletes every unconfirmed marker of
the namespaces and marks the saga's step in one transaction: a digest send a page
waited out commits its marker once its insert has landed, holding no lock a page takes.

`pg_knowledge.delete` does the same for knowledge documents: it removes the scope's
heads, deliveries, ingestion jobs, uploads and dataset catalog rows, and a namespace's
source worker metadata (`_PG_WORKER_METADATA`) and its sources' sync states
(`loom.cursors`, `loom.cursor_entries`), under the namespaces' document lock, keeps the
document ids of every version of the scope's documents as evidence that refuses a
write built from them (`loom.erased_documents`), and waits out the removed deliveries'
publishers.

`pg_learnings.delete` erases the learnings queue (`loom.learning_candidates`,
`loom.learning_supporters`) after the ClickHouse step `learnings_queue.delete`, a page of
rows per transaction under the org's definition lock (docs/architecture/storage-layout.md,
the Postgres tables).

`pg_vector_state.delete` deletes a namespace's document vector index and postings state
(`loom.chunk_vector_state`), after `chunk_vectors.drop` has dropped the index.

`pg_working_memory.delete` removes the scope's working-memory blocks in pages, each under
the same refusal locks a memory page takes. No publisher sends a block to ClickHouse, so
it waits for nothing.

`pg_threads.delete` removes the scope's conversation thread heads, and refuses while the
copy of ClickHouse's thread rows into the heads has not ended (`ThreadsCopyOpen`): a copy
page between it and the ClickHouse step would bring an erased thread back.

`pg_conversation_states.delete` removes the scope's conversation message heads, except that
a head a user released stays with a release that names no user. A user's pages record the
keys they take in `loom.erased_messages`, with the erasure's ledger row, for
`conversations.tombstone` to delete the messages by (`erased_messages`) and for a save to
refuse while the erasure runs.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import json
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from datetime import datetime
from typing import Any, NamedTuple
from uuid import UUID

from server.core import (
    content_deliveries,
    jobs,
    lease_writes,
    object_store,
    org_quota,
    pg,
    pg_cursors,
    usage_counts,
)
from server.core.ch_params import chunks
from server.core.datetimes import to_naive_utc
from server.erasure.domain.held_scope import DocFilter
from server.erasure.domain.scopes import ERASED, parse_session_scope
from server.erasure.store.mutations import current_doc_filter, doc_filter_sql
from server.erasure.store.predicates import (
    ERASED_RELEASED,
    ERASED_SAVED,
    ERASED_SAVED_EMBEDDINGS,
    PERSON_COLUMNS,
    PRINCIPAL_KINDS,
    label_actors,
)
from server.knowledge.domain.conversations import STATE_PUBLISH_KIND, THREAD_PUBLISH_KIND
from server.knowledge.domain.sources import SYNC_STATE_CONSUMER, SYNC_STATE_COPY
from server.knowledge.domain.suites import PG_TABLES
from server.knowledge.domain.sweep_cursors import SWEEP_POSITIONS
from server.memory.domain.assistant_rules import SOURCE_KIND as ASSISTANT_RULE_KIND
from server.memory.domain.content_keys import key_sql, open_row
from server.memory.domain.curator import REPORT_SOURCE_PREFIX
from server.memory.domain.definitions import CURATOR_DRAFT_KIND, writer_fence
from server.memory.domain.head_row import TYPED_HEAD_FIELDS, head_row
from server.memory.domain.pg_followers import (
    DELETE_CONTENT_KEYS_SQL,
    HISTORY,
    delete_deliveries_sql,
    delete_followers_sql,
    evidence_cte,
    lock_late_sql,
    lock_markers_sql,
)
from server.settings import settings
from server.tasks.domain.questions import QUESTION_KIND
from server.tasks.domain.reminders import REMINDER_KIND

log = logging.getLogger(__name__)

# A memory's rows a page removes beside its head: its revisions (`HISTORY`), and its
# redaction rows, which outlive its journal rows by up to the horizon
# (`pg_journal.trim_redactions`), so a memory whose head and journal rows are gone is still
# found by them.
_ROWS = (
    f"{HISTORY} UNION ALL SELECT org, namespace, user_id, memory_id, NULL "
    "FROM loom.memory_redactions"
)

# The consolidated heads a page's user rows fed, under any identity, with their revision
# counts: tagged `consolidated` and `src:<key>` with a key the user ($4) holds in the
# page's cut ($2, $3), in the head's own namespace (`predicates.CONSOLIDATED_IN`), the
# cut's own ids aside. A row of another namespace built from a key of the same name is
# not the user's, so each tag is matched with its namespace. `tagged` is materialized so
# each consolidated head's tags are expanded once per page. It reads every consolidated
# head of the cut's namespaces, so its cost grows with those namespaces until the tags
# have an index.
_DEPENDENTS = f"""
WITH cut AS (SELECT * FROM unnest($2::text[], $3::uuid[]) AS p(namespace, memory_id)),
mine AS (
    SELECT DISTINCT namespace, 'src:' || k AS tag FROM (
        SELECT c.namespace, c.memory_key AS k FROM loom.memory_current c JOIN cut
        USING (namespace, memory_id)
        WHERE c.org = $1 AND c.memory_id = ANY($3::uuid[]) AND c.user_id = $4
        UNION SELECT r.namespace, r.memory_key FROM loom.memory_journal r
        JOIN cut USING (namespace, memory_id)
        WHERE r.org = $1 AND r.memory_id = ANY($3::uuid[]) AND r.user_id = $4
        UNION SELECT r.namespace, coalesce(r.memory_key, r.row->>'memory_key')
        FROM loom.memory_revisions r JOIN cut USING (namespace, memory_id)
        WHERE r.org = $1 AND r.memory_id = ANY($3::uuid[]) AND r.user_id = $4) AS keys),
tagged AS MATERIALIZED (
    SELECT c.namespace, c.memory_id, t.tag FROM loom.memory_current c
    CROSS JOIN LATERAL jsonb_array_elements_text(c.row->'tags') AS t(tag)
    WHERE c.org = $1 AND c.consolidated AND c.namespace IN (SELECT namespace FROM mine)),
hits AS (
    SELECT DISTINCT h.namespace, h.memory_id FROM tagged h
    JOIN mine ON (mine.namespace, mine.tag) = (h.namespace, h.tag)
    WHERE (h.namespace, h.memory_id) NOT IN (SELECT namespace, memory_id FROM cut))
SELECT h.namespace, h.memory_id, (SELECT count(*) FROM ({_ROWS}) r
    WHERE r.org = $1 AND r.memory_id = h.memory_id AND r.namespace = h.namespace) AS n
FROM hits h
"""


# `memory_deliveries.targets`' audit-row bit: a copy of `pg_memory.AUDIT_ROW`, which this
# layer cannot import (pinned equal in test_pg_authority).
_AUDIT_ROW = 4
# The order every locker of heads takes them in: a copy of `pg_memory._KEY_ORDER`,
# unaliased (pinned equal in test_pg_authority).
_KEY_ORDER = "ORDER BY org, namespace, agent, user_id, session_id, memory_key"

# The order every locker of knowledge heads takes them in: a copy of
# `pg_documents._KEY_ORDER`, which this layer cannot import (pinned equal in
# test_pg_authority).
_KNOWLEDGE_KEY_ORDER = "ORDER BY org, namespace, source_uri"

_BUMP_SCOPES = (
    "INSERT INTO loom.scope_generations AS g (org, scope, generation) "
    'SELECT $1, ns, 1 FROM unnest($2::text[]) AS ns ORDER BY ns COLLATE "C" '
    "ON CONFLICT (org, scope) DO UPDATE SET generation = g.generation + 1"
)

_DELETE_MARKERS = (
    "DELETE FROM loom.memory_unconfirmed WHERE org = $1 AND namespace = ANY($2::text[])"
)


async def _erase(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's rows out of Postgres, then the wait for their publishers and for the
    content sends in flight, the longer of the two, then, for a namespace, the delete of
    the namespaces' markers with the saga's mark."""
    # Read once, before the pages and after the ledger row committed: a content send whose
    # row commits later checks the refusals after that, meets the open ledger row and sends
    # nothing. A user erasure refuses every send of the org (`scopes.may_cover`) and its
    # capture reads rows other identities derived from the user's: it reads the org's rows.
    sends = await content_deliveries.in_scope(org, namespaces if user_id is None else None)
    removed, leases = await _erase_once(org, namespaces, user_id)
    # A delivery another holder finished is kept settled until the insert bound has
    # passed after its lease and any fence (`pg_memory.sweep_settled`): its lease is
    # among these.
    await pg.wait_out(leases)
    # The rows' deadlines are absolute: after the leases' wait, this waits only the rest.
    await content_deliveries.wait_gone(org, sends)
    if namespaces is not None:
        # Every row of the namespaces is gone, so every marker goes: a direct write's too,
        # which names no revision. After the wait: a digest send the pages waited out
        # commits its marker once its insert lands, holding no lock a page takes. The mark
        # commits with the delete, so a restored copy holds both or neither.
        async with pg.dedicated(session_class="long") as conn, conn.transaction():
            await conn.execute(_DELETE_MARKERS, org, namespaces)
            await _mark_step(conn, org)
    return removed


async def _earlier_run(
    conn: Any, org: str, namespaces: list[str] | None, table: str = "loom.erased_memories"
) -> list[float]:
    """An earlier run of this erasure that removed rows and stopped before its wait, as a
    lease: its evidence (`table`) says until when a publisher of them may still land one
    (`quiet_at`), and this run, which finds them gone, waits as long. Read before this run
    deletes anything. A user's scope has no column to read the evidence by: the org's
    stands for it, another erasure's wait in the org included."""
    where = "org = $1 AND quiet_at > now()"
    params: list[Any] = [org]
    if namespaces is not None:
        where += " AND namespace = ANY($2::text[])"
        params.append(namespaces)
    left_s = await conn.fetchval(
        f"SELECT extract(epoch FROM max(quiet_at) - now()) FROM {table} WHERE {where}",
        *params,
    )
    # `pg.wait_out` adds the insert bound to a lease; `quiet_at` holds it already.
    return [] if left_s is None else [float(left_s) - pg.insert_bound_s()]


async def _erase_once(
    org: str, namespaces: list[str] | None, user_id: str | None
) -> tuple[int, list[float]]:
    """One run of the step without its wait: the rows it removed and the leases of their
    publishers, over every page."""
    limit = settings.pg_erasure_page_rows
    names = sorted(set(namespaces or []))
    removed = 0
    leases: list[float] = []
    took_ms: list[int] = []
    # A large scope takes longer than a request's statement budget, on the client's
    # timeout as on the server's: its own connection, with neither. Each page commits
    # before the next begins, so nothing is held between them.
    async with pg.dedicated(session_class="long") as conn:
        last = False
        while not last:
            started = time.monotonic()
            n, page_leases, last = await _erase_page(conn, org, names, user_id, limit)
            took_ms.append(int((time.monotonic() - started) * 1000))
            if not n and not last:
                # Every page but the last removes a row; anything else would spin.
                raise RuntimeError("an erasure page removed nothing before its last page")
            removed += n
            leases += page_leases
    log.info(
        "erasure pg step: %d pages, first %d ms, longest %d ms",
        len(took_ms),
        took_ms[0],
        max(took_ms),
    )
    return removed, leases


def _within[T](rows: Sequence[tuple[T, int]], limit: int) -> list[T]:
    """The longest prefix of `rows`, each an id and its revision count, whose heads and
    revisions stay within `limit`, and never less than one id: a memory with more
    revisions is a page of its own."""
    taken: list[T] = []
    size = 0
    for item, revisions in rows:
        size += 1 + revisions
        if taken and size > limit:
            break
        taken.append(item)
    return taken


def _page[T](
    dependents: Sequence[tuple[T, int]], cut: Sequence[tuple[T, int]], limit: int
) -> tuple[list[T], list[T]]:
    """A user page within `limit`: the dependents first, then the cut. Removing a
    dependent before the rows that fed it is always safe, as it is in the scope either
    way; a user row removed without its dependents would leave them unfound, since a
    later page finds a dependent only through the keys the user still holds."""
    taken = _within([*dependents, *cut], limit)
    return taken[: len(dependents)], taken[len(dependents) :]


async def _erase_page(
    conn: Any, org: str, names: list[str], user_id: str | None, limit: int
) -> tuple[int, list[float], bool]:
    """One page of the step in its own transaction, committed on return: the rows it
    removed, the leases of their publishers, and whether it was the last page, which
    marks a user's step (a namespace's marks after its wait, `_erase`)."""
    from server.erasure.store.consent import current_policy

    refusals = current_policy()
    async with conn.transaction():
        # Idle in this transaction while a twin insert of its refusals runs; a user's
        # capture of chunks and embeddings raises the limit for its reads.
        idle_ms = pg.idle_across_ch_ms(writes=1)
        await conn.execute(f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}")
        await refusals.lock_erasure(conn, org, user_id)
        if user_id is None:
            await refusals.lock_namespaces(conn, org, names)
        # Read before this page deletes anything; a user's scope reads the org's evidence.
        earlier = await _earlier_run(conn, org, names if user_id is None else None)
        sends = await _summary_sends(conn, org, names, user_id)
        candidates, read_all = await _candidates(conn, org, names, user_id, limit)
        cut = _within(candidates, limit)
        dependents: list[tuple[str, UUID]] = []
        if user_id is not None and cut:
            # A dependent is in the namespace of the row that fed it: with the cut's
            # namespaces held, no commit adds one there before the page's commit.
            await refusals.lock_namespaces(conn, org, [ns for ns, _ in cut])
            found = await conn.fetch(
                _DEPENDENTS, org, [ns for ns, _ in cut], [i for _, i in cut], user_id
            )
            counted = [((d["namespace"], d["memory_id"]), int(d["n"])) for d in found]
            counts = dict(candidates)
            dependents, cut = _page(counted, [(p, counts[p]) for p in cut], limit)
        last = read_all and len(cut) == len(candidates)
        pairs = [*dependents, *cut]
        args: list[Any] = [org, [ns for ns, _ in pairs], [i for _, i in pairs]]
        where_c, where_r = _page_where(""), _page_where("r.")
        if user_id is not None:
            # A user's own rows, or a dependent: never another identity's row of a pair.
            args += [user_id, [ns for ns, _ in dependents], [i for _, i in dependents]]
            listed = "(SELECT * FROM unnest($5::text[], $6::uuid[]))"
            where_c += f" AND (user_id = $4 OR (namespace, memory_id) IN {listed})"
            where_r += f" AND (r.user_id = $4 OR (r.namespace, r.memory_id) IN {listed})"
        # Locks in a commit's order: heads by key (`_KEY_ORDER`), then generations, then the
        # page's deliveries by seq, found by their revisions' seqs, locked before their
        # leases are read so a claim cannot take one between the read and the delete
        # (`claim_due` skips locked rows).
        await conn.execute(
            f"SELECT 1 FROM loom.memory_current WHERE {where_c} {_KEY_ORDER} FOR UPDATE",
            *args,
        )
        # Advancing each generation makes an admission that captured the old one check its
        # gap again, and a commit that judged it before judge again. A dependent is in the
        # namespace of the row that fed it.
        bumped = names if user_id is None else sorted({ns for ns, _ in pairs})
        await conn.execute(_BUMP_SCOPES, org, bumped)
        await conn.execute(
            "SELECT 1 FROM loom.memory_deliveries d WHERE (d.org, d.namespace, d.seq) IN ("
            f"SELECT r.org, r.namespace, r.seq FROM ({HISTORY}) r WHERE {where_r}) "
            "ORDER BY d.org, d.namespace, d.seq FOR UPDATE OF d",
            *args,
        )
        # Then their markers and their late-stamped journal rows, before the journal: a
        # drop's copy of a marked revision or of a late row is deleted below or waits for
        # this page.
        await conn.execute(lock_markers_sql(where_r), *args)
        await conn.execute(lock_late_sql(where_r), *args)
        await _capture_history(conn, where_r, where_c, args, user_id)
        # The page's counter rows go with its memory ids, locked in key order as the usage
        # fold locks them (`pg_memory.fold_usage`); a racing fold's row goes with the id's
        # evidence (`pg_memory.sweep_erasure_evidence`).
        await conn.execute(
            "DELETE FROM loom.memory_usage_counters WHERE (org, namespace, memory_id) IN ("
            "SELECT u.org, u.namespace, u.memory_id FROM loom.memory_usage_counters u "
            f"WHERE {_page_where('u.')} ORDER BY u.org, u.namespace, u.memory_id "
            "FOR UPDATE OF u)",
            *args[:3],
        )
        # The deliveries go before the journal rows that find them, each owed audit row
        # moved to the outbox, its leases read (any committed since the locks above
        # included) and each removed id kept as deletion evidence, refused at a commit. The
        # revisions' unconfirmed markers (`server.core.unconfirmed`) and the revisions an
        # older build left go with them.
        removed = await conn.fetchrow(
            delete_deliveries_sql(
                where_r, f"${len(args) + 1}", lease_left=pg.LEASE_LEFT_S, audit_row=_AUDIT_ROW
            ),
            *args,
            pg.insert_bound_s(),
        )
        # The page's journal rows, staged vectors and redaction rows go with its memories,
        # each id kept as evidence.
        follow = await conn.fetchval(delete_followers_sql(where_r), *args)
        heads = await conn.fetchrow(
            f"WITH gone AS (DELETE FROM loom.memory_current WHERE {where_c} "
            "RETURNING org, namespace, memory_id, row->>'tombstoned_at' AS tombstoned_at), "
            f"{evidence_cte()} SELECT count(*) AS n, "
            "count(*) FILTER (WHERE tombstoned_at IS NULL) AS live FROM gone",
            *args,
        )
        # In the rows' transaction, so the key goes with them. The ciphertext they leave in
        # freed pages and backups stays readable until the key's partition is rewritten and
        # the backups and WAL archived before then expire (storage-authority.md).
        await conn.execute(DELETE_CONTENT_KEYS_SQL, *args[:3])
        if last and user_id is not None:
            await _mark_step(conn, org)
        # Last, so the counter row is the last lock taken and held only to the commit.
        await usage_counts.apply(conn, org, org_quota.MEMORIES, -int(heads["live"]), key=org)
    leases = [float(x) for x in [*removed["left_s"], *earlier, *sends]]
    return int(removed["old_revisions"] or 0) + int(heads["n"]) + int(follow), leases, last


# The latest lease of the verified digest sends in flight (`summary_sources`) in the
# namespaces ($2), or of the user ($2) in every namespace.
_NAMESPACE_SENDS = (
    "SELECT extract(epoch FROM max(lease_until) - now()) FROM loom.summary_deliveries "
    "WHERE org = $1 AND namespace = ANY($2::text[])"
)
_USER_SENDS = (
    "SELECT extract(epoch FROM max(lease_until) - now()) FROM loom.summary_deliveries "
    "WHERE org = $1 AND user_id = $2"
)


async def _summary_sends(conn: Any, org: str, names: list[str], user_id: str | None) -> list[float]:
    """The lease left on the digest sends in flight in the page's scope, as one lease. As in
    `_candidates`, `user_id` picks the scope: the user's rows in every namespace, with
    `names` unread, or else the rows of `names`. Read under the lock a digest's checking
    transaction shares (the user's `user_erasure` lock, or each namespace's), so a delivery
    committed before it is found and none commits after (the open ledger row refuses it).
    Read, not deleted: a send has one lease, and a run of the step after a crash reads it
    again."""
    if user_id is None:
        left_s = await conn.fetchval(_NAMESPACE_SENDS, org, names)
    else:
        left_s = await conn.fetchval(_USER_SENDS, org, user_id)
    return [] if left_s is None else [float(left_s)]


def _page_where(alias: str) -> str:
    """A statement's rows of the page's (namespace, memory_id) pairs ($2, $3). The id arm
    comes first so it reads the (org, memory_id) index; a restored namespace keeps the
    ids, so the pair decides."""
    return (
        f"{alias}org = $1 AND {alias}memory_id = ANY($3::uuid[]) AND "
        f"({alias}namespace, {alias}memory_id) IN (SELECT * FROM unnest($2::text[], $3::uuid[]))"
    )


async def _candidates(
    conn: Any, org: str, names: list[str], user_id: str | None, limit: int
) -> tuple[list[tuple[tuple[str, UUID], int]], bool]:
    """Up to `limit` of the scope's own memories, each a (namespace, memory_id) pair with
    its count of rows beside its head (`_ROWS`): heads, then, if fewer, memories whose head
    is gone. Read from what the scope still holds, never from a cursor, so a rerun or
    another build resumes where any run stopped. True with them when the reads found every
    memory left."""
    if user_id is None:
        scope_args: list[Any] = [names]
        scope_c = "namespace = ANY($2::text[])"
        scope_r = "r.namespace = ANY($2::text[])"
        no_head = ""
    else:
        scope_args = [user_id]
        scope_c, scope_r = "user_id = $2", "r.user_id = $2"
        no_head = " AND c.user_id = r.user_id"
    found = await conn.fetch(
        f"SELECT namespace, memory_id FROM loom.memory_current WHERE org = $1 AND {scope_c} "
        "LIMIT $3",
        org,
        *scope_args,
        limit,
    )
    pairs = [(f["namespace"], f["memory_id"]) for f in found]
    read_all = len(found) < limit
    if read_all:
        # Rows, not distinct pairs, so the read stops at `limit` however the memories'
        # revisions spread.
        found = await conn.fetch(
            f"SELECT r.namespace, r.memory_id FROM ({_ROWS}) r "
            f"WHERE r.org = $1 AND {scope_r} AND NOT EXISTS (SELECT 1 FROM "
            "loom.memory_current c WHERE c.org = r.org AND c.memory_id = r.memory_id "
            f"AND c.namespace = r.namespace{no_head}) LIMIT $3",
            org,
            *scope_args,
            limit,
        )
        read_all = len(found) < limit
        # Each memory once, in the order read.
        pairs += list(dict.fromkeys((f["namespace"], f["memory_id"]) for f in found))
    counts = await conn.fetch(
        f"SELECT (SELECT count(*) FROM ({_ROWS}) r WHERE r.org = $1 "
        "AND r.memory_id = p.memory_id AND r.namespace = p.namespace) AS n "
        "FROM unnest($2::text[], $3::uuid[]) WITH ORDINALITY AS p(namespace, memory_id, i) "
        "ORDER BY p.i",
        org,
        [ns for ns, _ in pairs],
        [i for _, i in pairs],
    )
    return [(p, int(c["n"])) for p, c in zip(pairs, counts, strict=True)], read_all


async def _capture_history(
    conn: Any, where_r: str, where_c: str, args: list[Any], user_id: str | None
) -> None:
    """Keep payload fingerprints and dependent keys before native history is removed.

    A revision whose payload an older build cleared keeps only typed metadata. Its
    plaintext is captured from `loom.memory_versions` by `memory.refusals.delivered`,
    after this step's wait; its keys still find raw dependents.
    Each batch's refusals also go to the refusal twin before the page commits.
    """
    from server.erasure.store.refusals import capture_native_chunks, record_with_twin

    async def capture(batch: list[dict[str, Any]]) -> None:
        payloads = [
            open_row(source["row"], source["content_key"])
            for source in batch
            if source["row"] is not None
        ]
        await record_with_twin(
            conn,
            payloads,
            scope_kind="namespace" if user_id is None else "user_id",
            scope_value=user_id,
        )
        if user_id is not None:
            await capture_native_chunks(
                conn,
                [
                    {key: value for key, value in row.items() if key not in ("row", "content_key")}
                    for row in batch
                ],
                user_id,
            )

    revisions = (
        f"SELECT r.row, {key_sql('r')} AS content_key, r.org, r.namespace, "
        "coalesce(r.agent, r.row->>'agent', '') AS agent, "
        "r.user_id, coalesce(r.memory_key, r.row->>'memory_key', '') AS memory_key "
        f"FROM loom.memory_revisions r WHERE {where_r}"
    )
    # A journal row is stored as a head is: its typed columns and the rest of its row.
    journal = (
        f"SELECT {', '.join('r.' + f for f in TYPED_HEAD_FIELDS)}, r.payload->'row' AS row, "
        f"{key_sql('r')} AS content_key FROM loom.memory_journal r WHERE {where_r}"
    )
    heads = (
        f"SELECT {', '.join(TYPED_HEAD_FIELDS)}, row, {key_sql('c')} AS content_key "
        f"FROM loom.memory_current c WHERE {where_c}"
    )
    batch: list[dict[str, Any]] = []

    async def add(source: dict[str, Any]) -> None:
        batch.append(source)
        if len(batch) >= 1000:
            await capture(batch)
            batch.clear()

    async for source in conn.cursor(revisions, *args):
        await add(dict(source))
    for stored in (journal, heads):
        async for source in conn.cursor(stored, *args):
            # The payload is its row, opened, with its typed columns laid over it.
            await add({**dict(source), "row": head_row(source)})
    await capture(batch)


async def _mark_step(conn: Any, org: str) -> None:
    """The running saga's step recorded in its ledger row, in this step's transaction
    (`pg_ledger.mark_step`); outside a saga, or in a release runner's step, nothing."""
    from server.erasure.store import mutations, pg_ledger

    saga, step = mutations.current_saga()
    if saga and step and not step.startswith(mutations.RELEASE_STEP_PREFIX):
        await pg_ledger.mark_step(conn, org, saga, step)


def _storable(namespace: str | Sequence[str]) -> list[str]:
    """The namespace names Postgres can store: a name it cannot holds no row there."""
    names = [namespace] if isinstance(namespace, str) else namespace
    return [n for n in names if not pg.unstorable(n)]


async def delete_pg_memory_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = _storable(namespace)
    if pg.unstorable(org) or not names:
        return 0
    return await _erase(org, names, None)


async def delete_pg_memory_by_user(org: str, user_id: str) -> int:
    if pg.unstorable((org, user_id)):
        return 0  # no row holds what Postgres cannot store
    return await _erase(org, None, user_id)


async def _erase_knowledge(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's knowledge heads, deliveries, ingestion jobs, uploads and dataset catalog
    rows (`loom.knowledge_heads`, `loom.knowledge_deliveries`, `loom.knowledge_jobs`,
    `loom.knowledge_uploads`, `loom.knowledge_datasets`) and a namespace's source worker
    enrollment, account, approval and reader rows (`_PG_WORKER_METADATA`) out of
    Postgres, their documents' ids kept as deletion evidence, then the wait for the
    publishers of those deliveries, so the documents step below finds every copy they
    could land."""
    import asyncpg

    # A user's scope can grow by a namespace that sorts before one it holds, against a
    # concurrent erasure's order, and Postgres then aborts one side: run again. The
    # third attempt's deadlock is raised.
    for attempt in range(3):
        try:
            removed, leases = await _erase_knowledge_once(org, namespaces, user_id)
            break
        except asyncpg.exceptions.DeadlockDetectedError:
            if attempt == 2:
                raise
    await pg.wait_out(leases)
    return removed


async def _erase_knowledge_once(
    org: str, namespaces: list[str] | None, user_id: str | None
) -> tuple[int, list[float]]:
    # A large scope outlasts a request's statement budget: its own connection, with none.
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        # Idle in this transaction while each ClickHouse evidence read runs.
        await conn.execute(
            f"SET LOCAL idle_in_transaction_session_timeout = {pg.idle_across_ch_read_ms()}"
        )
        arg: list[str] | str  # the namespaces, or the user
        scoped: list[str] | None  # None: a user's scope reads the org's evidence
        if user_id is None:
            names = sorted(set(namespaces or []))
            where, arg, scoped = "org = $1 AND namespace = ANY($2::text[])", names, names
            await _lock_knowledge(conn, org, names)
        else:
            where, arg, scoped = "org = $1 AND user_id = $2", user_id, None
            await _lock_user_knowledge(conn, org, user_id)
        # The legal-hold filter of the step: held documents keep their heads, deliveries
        # and dataset rows, and no fence names their ids.
        f = current_doc_filter()
        kept, held_args = _pg_doc_filter(f)
        all_args: list[Any] = [org, arg, *held_args]
        doc_where = where + kept
        earlier = await _earlier_run(conn, org, scoped, "loom.erased_documents")
        # Locks in a commit's order: heads by key, then the deliveries.
        await conn.execute(
            f"SELECT 1 FROM loom.knowledge_heads WHERE {doc_where} {_KNOWLEDGE_KEY_ORDER} "
            "FOR UPDATE",
            *all_args,
        )
        # A parked delivery's last send is covered by its `fenced_until`, and a settled
        # one's (taken over and finished) replaced request by its lease.
        leases = await conn.fetch(
            f"DELETE FROM loom.knowledge_deliveries d WHERE {doc_where} RETURNING d.namespace, "
            f"d.row->>'doc_id' AS doc_id, {pg.LEASE_LEFT_S} AS left_s",
            *all_args,
        )
        heads = await conn.fetch(
            f"DELETE FROM loom.knowledge_heads WHERE {doc_where} "
            "RETURNING namespace, row->>'doc_id' AS doc_id, NOT deleted AS live",
            *all_args,
        )
        left = [float(r["left_s"]) for r in leases]
        # Every version's doc_id, ClickHouse's too, read under the namespaces' locks: a
        # write built from a read of any of them, one a later write replaced included,
        # keeps its id and is refused. A write that reads after the erasure carries none
        # (a new version takes a fresh id, and a deleted document lends none).
        quiet_s = max(left) + pg.insert_bound_s() if left else 0.0
        removed = sorted({(r["namespace"], r["doc_id"]) for r in [*leases, *heads] if r["doc_id"]})
        await _keep_evidence(conn, org, removed, quiet_s)
        async for page in documents_in_clickhouse(org, scoped, user_id):
            await _keep_evidence(conn, org, page, quiet_s)
        # A release runner or an erasable page changes only its documents' rows: the
        # erasure's own run deleted the scope's jobs, uploads, worker metadata and sync
        # states.
        whole = f is None or f.mode != "include"
        worker_metadata = (
            await _delete_worker_metadata(conn, org, scoped) if scoped is not None and whole else 0
        )
        # The scope's sources' sync states, mirrors' included: a source added again
        # under a name resumes none of an erased one's listing.
        states = (
            await pg_cursors.delete_namespaces(conn, org, SYNC_STATE_CONSUMER, scoped)
            if scoped is not None and whole
            else 0
        )
        # Last, so their row locks are held only to the commit (a take skips a locked job,
        # `pg_jobs.take`); a run's next read or save of a deleted job finds no row and
        # stops (`JobGone`).
        jobs = (
            await conn.fetchval(
                f"WITH gone AS (DELETE FROM loom.knowledge_jobs WHERE {where} RETURNING 1)"
                " SELECT count(*) FROM gone",
                org,
                arg,
            )
            if whole
            else 0
        )
        uploads = (
            await conn.fetchval(
                f"WITH gone AS (DELETE FROM loom.knowledge_uploads WHERE {where} RETURNING 1)"
                " SELECT count(*) FROM gone",
                org,
                arg,
            )
            if whole
            else 0
        )
        catalog = await conn.fetchval(
            f"WITH gone AS (DELETE FROM loom.knowledge_datasets WHERE {doc_where} RETURNING 1)"
            " SELECT count(*) FROM gone",
            *all_args,
        )
        await _mark_step(conn, org)
        # Last: the counter row is held only to the commit, never across the reads above.
        live = sum(1 for r in heads if r["live"])
        await usage_counts.apply(conn, org, org_quota.DOCUMENTS, -live, key=org)
    count = (
        len(heads)
        + len(leases)
        + int(jobs)
        + int(uploads)
        + int(catalog)
        + worker_metadata
        + states
    )
    return count, [*left, *earlier]


# Source worker metadata: a collection's approvals, and the enrollment challenges,
# accounts and reader links of canonical sign-in owners (`subject`), never an end user's
# (`user_id` is '-'). Namespace erasure deletes every row; an owner's deprovisioning
# deletes the owner's (`pg_mcp_worker_enrollment.SUBJECT_TABLES`); a user erasure holds none.
_PG_WORKER_METADATA = (
    "loom.mcp_worker_enrollment_challenges",
    "loom.mcp_worker_accounts",
    "loom.mcp_worker_approvals",
    "loom.mcp_worker_source_readers",
)


def _pg_doc_filter(f: DocFilter | None, first: int = 3) -> tuple[str, list[Any]]:
    """The Postgres form of the legal-hold filter on a document table, its arguments
    numbered from `first`: held addresses left out (`exclude`), held namespaces left out
    (`outside`), or only the filter's addresses (`include`)."""
    if f is None:
        return "", []
    if f.mode == "outside":
        return f" AND NOT (namespace = ANY(${first}::text[]))", [list(f.namespaces)]
    pairs = (
        f"(namespace, source_uri) IN (SELECT * FROM unnest(${first}::text[], ${first + 1}::text[]))"
    )
    args: list[Any] = [[ns for ns, _ in f.docs], [uri for _, uri in f.docs]]
    if f.mode == "include":
        return f" AND {pairs}", args
    return f" AND NOT {pairs}", args


async def held_unpublished_heads(
    org: str,
    namespaces: Sequence[str],
    tags: Sequence[str],
    uris: Sequence[str],
    *,
    spellings: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Heads of `namespaces` that a delivery still owes ClickHouse, tagged with one of
    `tags` or at one of `uris`: (namespace, source_uri, tags, blob_path, artifact_sha256).
    A held document committed here whose loom.documents row is not published yet is
    among them. With `spellings`, only the heads those users wrote or that name one of
    them in `PERSON_COLUMNS`, as a user's documents step reaches them."""
    if not pg.enabled() or pg.unstorable(org):
        return []
    names = [n for n in namespaces if not pg.unstorable(n)]
    if not names:
        return []
    args: list[Any] = [org, names, list(tags), list(uris)]
    mine = ""
    if spellings:
        mine = f" AND (lower(h.user_id) = ANY($5::text[]) OR {_pg_document_person('$5')})"
        args.append([s for s in spellings if not pg.unstorable(s)])
    rows = await pg.fetch(
        "SELECT h.namespace, h.source_uri, "
        "ARRAY(SELECT jsonb_array_elements_text(COALESCE(h.row->'tags', '[]'::jsonb))) AS tags, "
        "COALESCE(h.row->>'blob_path', '') AS blob_path, "
        "COALESCE(h.row->>'artifact_sha256', '') AS artifact_sha256 "
        "FROM loom.knowledge_heads h WHERE h.org = $1 AND h.namespace = ANY($2::text[]) "
        "AND ((h.row->'tags') ?| $3::text[] OR h.source_uri = ANY($4::text[]))"
        f"{mine} AND EXISTS (SELECT 1 FROM loom.knowledge_deliveries d WHERE d.org = h.org "
        "AND d.namespace = h.namespace AND d.source_uri = h.source_uri AND NOT d.settled)",
        *args,
    )
    return [dict(r) for r in rows]


async def _delete_worker_metadata(conn: Any, org: str, namespaces: list[str]) -> int:
    removed = 0
    for table in _PG_WORKER_METADATA:
        count = await conn.fetchval(
            f"WITH gone AS (DELETE FROM {table} WHERE org = $1 AND namespace = ANY($2::text[])"
            " RETURNING 1) SELECT count(*) FROM gone",
            org,
            namespaces,
        )
        removed += int(count)
    return removed


async def documents_in_clickhouse(
    org: str, namespaces: list[str] | None, user_id: str | None, *, ch: Any = None
) -> AsyncIterator[list[tuple[str, str]]]:
    """The (namespace, doc_id) of every loom.documents version of the scope ClickHouse
    holds, merged-away ones aside, page by page along the table's key (each namespace
    by source URI), each read sequentially consistent: a version another replica
    acknowledged is among them. A user's scope first reads the namespaces holding the
    user's rows. Under a legal-hold filter, a held document's ids are not among them.
    """
    from server.core.ch import get_client, sequential_reads

    ch = ch or get_client()
    size = settings.pg_erasure_evidence_page_rows
    mine = "" if user_id is None else " AND user_id = {uid:String}"
    if user_id is None:
        names = sorted(namespaces or [])
    else:
        with sequential_reads():
            rows = await ch.query_all(
                "SELECT DISTINCT namespace FROM loom.documents "
                "WHERE org = {org:String} AND user_id = {uid:String} ORDER BY namespace",
                params={"org": org, "uid": user_id},
            )
        names = [str(r["namespace"]) for r in rows]
    held, held_params = doc_filter_sql("loom.documents")
    for ns in names:
        params: dict[str, Any] = {
            "org": org,
            "ns": ns,
            "uid": user_id,
            "n": size,
            "uri": "",
            "id": "",
            **held_params,
        }
        while True:
            with sequential_reads():
                rows = await ch.query_all(
                    "SELECT DISTINCT source_uri, toString(doc_id) AS id FROM loom.documents "
                    f"WHERE org = {{org:String}} AND namespace = {{ns:String}}{mine}{held} "
                    # The plain bound is what the key analysis uses (it skips the
                    # granules before it); the tuple orders ids within a source.
                    "AND source_uri >= {uri:String} "
                    "AND (source_uri, id) > ({uri:String}, {id:String}) "
                    "ORDER BY source_uri, id LIMIT {n:UInt32}",
                    params=params,
                )
            page = [(str(r["source_uri"]), str(r["id"])) for r in rows]
            if page:
                yield [(ns, doc_id) for _, doc_id in page]
            if len(page) < size:
                break
            params["uri"], params["id"] = page[-1]


async def _keep_evidence(conn: Any, org: str, gone: list[tuple[str, str]], quiet_s: float) -> None:
    if not gone:
        return
    await conn.execute(
        "INSERT INTO loom.erased_documents AS e (org, namespace, doc_id, quiet_at) "
        "SELECT $1, ns, id, now() + make_interval(secs => $4) "
        "FROM unnest($2::text[], $3::text[]) AS g(ns, id) "
        "ON CONFLICT (org, namespace, doc_id) DO UPDATE SET erased_at = now(), "
        "quiet_at = GREATEST(e.quiet_at, EXCLUDED.quiet_at)",
        org,
        [ns for ns, _ in gone],
        [doc_id for _, doc_id in gone],
        quiet_s,
    )


async def _lock_knowledge(conn: Any, org: str, namespaces: list[str]) -> None:
    """These namespaces' document lock alone (`pg.KNOWLEDGE_LOCK_KEY`), in the sorted
    order the caller passes: their commits wait for this transaction."""
    for ns in namespaces:
        await conn.execute(f"SELECT pg_advisory_xact_lock({pg.KNOWLEDGE_LOCK_KEY})", org, ns)


async def _lock_user_knowledge(conn: Any, org: str, user_id: str) -> None:
    """Lock every namespace holding the user's documents or the dataset catalog rows
    Postgres holds of theirs (a headless source's, which an approval writes under this
    lock), reading again once they are locked until no namespace more holds one: a commit
    landed meanwhile is in scope. An approval adding a first Postgres row elsewhere (of a
    dataset only ClickHouse held) is found by the residue census, and the saga runs
    again."""
    locked: set[str] = set()
    while True:
        held = {
            r["namespace"]
            for r in await conn.fetch(
                "SELECT namespace FROM loom.knowledge_heads WHERE org = $1 AND user_id = $2 "
                "UNION SELECT namespace FROM loom.knowledge_deliveries "
                "WHERE org = $1 AND user_id = $2 "
                "UNION SELECT namespace FROM loom.knowledge_datasets "
                "WHERE org = $1 AND user_id = $2",
                org,
                user_id,
            )
        }
        if held <= locked:
            return
        await _lock_knowledge(conn, org, sorted(held - locked))
        locked |= held


async def delete_pg_knowledge_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    # Before the sync states are copied, a delete here would have the rows it deleted
    # copied back from ClickHouse: the step fails and runs again after the copy.
    await pg_cursors.require_done(SYNC_STATE_COPY)
    names = _storable(namespace)
    if pg.unstorable(org) or not names:
        return 0
    return await _erase_knowledge(org, names, None)


async def delete_pg_vector_state_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespace's document vector index and postings state: no method row is left
    to say the erased namespace has an index."""
    names = [
        n
        for n in ([namespace] if isinstance(namespace, str) else namespace)
        if not pg.unstorable(n)
    ]
    if pg.unstorable(org) or not names:
        return 0
    async with pg.transaction() as conn:
        n = await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.chunk_vector_state "
            "WHERE org = $1 AND namespace = ANY($2::text[]) RETURNING 1) "
            "SELECT count(*) FROM gone",
            org,
            sorted(set(names)),
        )
        await _mark_step(conn, org)
    return int(n or 0)


async def delete_pg_knowledge_by_user(org: str, user_id: str) -> int:
    """The knowledge the user wrote, in any namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_knowledge(org, None, user_id)


async def _erase_cell_jobs(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's jobs out of `loom.jobs` (`server/core/jobs.py`). First the finished jobs
    the step deletes whole and no run can still send under go, in batches
    (`jobs.erase_finished`), so the fence's transaction locks only what is left, however
    many finished jobs the scope keeps for its status reads. Then two transactions. The
    first cancels the jobs the step deletes and scrubs the scope's part from the others,
    raising each token, so no run starts on what the step erases and a run in flight writes
    nothing more. Once those runs' leases have passed, the second deletes the cancelled jobs
    and the scrubbed jobs' index rows of what their payloads no longer hold. A run of the
    step after a crash between any two finds the rest and waits again."""
    finished = await jobs.erase_finished(org, namespaces=namespaces, user_id=user_id)
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        if user_id is None:
            fenced = await jobs.fence_namespaces(conn, org, namespaces or [])
        else:
            fenced = await jobs.fence_user(conn, org, user_id)
    await pg.wait_out(fenced.leases)
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        removed = await jobs.erase_fenced(conn, org, fenced, namespaces=namespaces, user_id=user_id)
        await _mark_step(conn, org)
    return finished + removed


# The namespaces' upload jobs whose parts sit under a bucket prefix (`parts_at`, drawn when
# each was created) other than `<org>/<namespace>/<placement>/` below the configured bucket
# and parts root ($3): a former root may sit below the configured one.
_PARTS_ELSEWHERE = """
SELECT count(*) FROM loom.jobs WHERE org = $1 AND namespace = ANY($2::text[])
  AND payload->>'parts_in' = 'bucket' AND NOT (
    starts_with(payload->>'parts_at', $3::text)
    AND substr(payload->>'parts_at', length($3::text) + 1) ~ '^[^/]+/[^/]+/[0-9a-f]{32}/$')
"""


async def delete_pg_cell_jobs_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    await _refuse_parts_elsewhere(org, names)
    return await _erase_cell_jobs(org, names, None)


async def _refuse_parts_elsewhere(org: str, namespaces: list[str]) -> None:
    """Fail the step closed, as the originals' step does, while a job of the scope keeps
    upload parts outside the configured bucket and prefix: its row is the only record of
    where they are, and `code_index.purge` lists only the configured root. A job made after
    this read stores no part, since its upload asks the erasure ledger again first."""
    root = object_store.Location(settings.document_s3_bucket, object_store.scip_root()).uri()
    elsewhere = await pg.fetchval(_PARTS_ELSEWHERE, org, namespaces, root)
    if elsewhere:
        raise RuntimeError(
            f"{elsewhere} compiler-tier upload job(s) of this scope keep parts outside "
            "LOOM_DOCUMENT_S3_BUCKET and LOOM_DOCUMENT_S3_PREFIX"
        )


async def delete_pg_cell_jobs_by_user(org: str, user_id: str) -> int:
    """The jobs carrying the user's content or memories, in any namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_cell_jobs(org, None, user_id)


async def delete_pg_suites_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' regression suites in Postgres (`_PG_SUITES`), deleted in one
    transaction under their suite locks, so no suite write and no page of the boot's copy
    commits beside it."""
    # A name Postgres cannot store holds no row there.
    names = [
        n
        for n in ([namespace] if isinstance(namespace, str) else namespace)
        if not pg.unstorable(n)
    ]
    if pg.unstorable(org) or not names:
        return 0
    total = 0
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await pg.lock_suites(conn, org, names, exclusive=True)
        for table in _PG_SUITES:
            status = await conn.execute(
                f"DELETE FROM {table} WHERE org = $1 AND namespace = ANY($2::text[])", org, names
            )
            total += int(status.split()[-1])
        await _mark_step(conn, org)
    return total


async def delete_pg_schema_checks_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' schema-check definitions in Postgres, deleted in one transaction
    holding the org's schema-check lock exclusive: a set commits before it, and is
    deleted, or after it, and reads the erasure (`pg_schema_checks.turn`)."""
    names = _storable(namespace)
    if pg.unstorable(org) or not names:
        return 0
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await pg.fence_schema_checks(conn, org)
        status = await conn.execute(
            "DELETE FROM loom.knowledge_schema_checks "
            "WHERE org = $1 AND namespace = ANY($2::text[])",
            org,
            names,
        )
        await _mark_step(conn, org)
    return int(status.split()[-1])


async def scrub_pg_schema_checks_by_user(org: str, spellings: Sequence[str]) -> int:
    """The schema-check definitions the user wrote under any of their spellings
    (`label_actors`), in every namespace of the org, their `actor` the sentinel: the rows
    stay. Under the org's schema-check lock, as the namespace's delete."""
    actors = _label_actors(spellings)
    if pg.unstorable(org) or not actors:
        return 0
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await pg.fence_schema_checks(conn, org)
        status = await conn.execute(
            "UPDATE loom.knowledge_schema_checks SET actor = $3 "
            "WHERE org = $1 AND actor = ANY($2::text[])",
            org,
            actors,
            ERASED,
        )
        await _mark_step(conn, org)
    return int(status.split()[-1])


# A page of a scope's working-memory blocks deleted by primary key: `{pred}` binds $2.
_DELETE_BLOCKS = """
WITH gone AS (
    DELETE FROM loom.working_memory
    WHERE (org, namespace, agent, user_id, session_id, run_id, block_key) IN (
        SELECT org, namespace, agent, user_id, session_id, run_id, block_key
        FROM loom.working_memory WHERE org = $1 AND {pred} LIMIT $3
    )
    RETURNING 1
)
SELECT count(*) FROM gone
"""


async def _erase_working_memory(
    org: str, pred: str, values: Sequence[str], user_id: str | None
) -> int:
    """The working-memory blocks matching `pred` ($2) for each of `values` out of Postgres,
    in pages of at most `pg_erasure_page_rows`, each its own transaction under the
    erasure's refusal locks: `lock_erasure`, and with no `user_id` (a namespace scope,
    `values` its namespaces) each namespace's own lock. So a write of the scope answers
    `RefusalLocked` while a page runs and none commits beside it. A page that deleted
    fewer than it asked for ends its value, and only the last value's marks the step."""
    from server.erasure.store.consent import current_policy

    refusals = current_policy()
    limit = settings.pg_erasure_page_rows
    sql = _DELETE_BLOCKS.format(pred=pred)
    removed = 0
    # A large scope outlasts a request's statement budget: its own connection, with none.
    async with pg.dedicated(session_class="long") as conn:
        for n, value in enumerate(values):
            deleted = limit
            while deleted == limit:
                async with conn.transaction():
                    await refusals.lock_erasure(conn, org, user_id)
                    if user_id is None:
                        await refusals.lock_namespaces(conn, org, [value])
                    deleted = int(await conn.fetchval(sql, org, value, limit))
                    if deleted < limit and n == len(values) - 1:
                        await _mark_step(conn, org)
                removed += deleted
    return removed


async def delete_pg_working_memory_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    # A name Postgres cannot store holds no row there.
    names = sorted(
        {
            n
            for n in ([namespace] if isinstance(namespace, str) else namespace)
            if not pg.unstorable(n)
        }
    )
    if pg.unstorable(org) or not names:
        return 0
    return await _erase_working_memory(org, "namespace = $2", names, None)


async def delete_pg_working_memory_by_user(org: str, user_id: str) -> int:
    """The user's blocks in every namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0  # no row holds what Postgres cannot store
    return await _erase_working_memory(org, "user_id = $2", [user_id], user_id)


# The document catalog under the Postgres authority (server/knowledge/store/pg_blobs.py):
# one row per original saying where its bytes are, and one per end user and object they
# uploaded. `documents.tombstone` reads them where it reads the ClickHouse catalog and
# upload records, and deletes the objects, the ClickHouse rows and, in a user's scope, the
# catalog rows of each batch it erases; the Postgres-only step `pg_document_catalog.delete`,
# right after it, deletes the namespace's rows or the user's upload records, and is what a
# Postgres restore's replay runs.
_CATALOG = "loom.document_catalog"
_UPLOADERS = "loom.document_uploaders"
_IN_PAIRS = "(namespace, sha256) IN (SELECT * FROM unnest($2::text[], $3::text[]))"


def _storable_pairs(pairs: Sequence[tuple[str, str]]) -> list[list[str]]:
    held = [p for p in pairs if not pg.unstorable(list(p))]
    return [[p[0] for p in held], [p[1] for p in held]]


async def catalog_scope_counts(
    org: str, root: str, *, namespaces: Sequence[str] = (), pairs: Sequence[tuple[str, str]] = ()
) -> tuple[int, int]:
    """Of the catalog rows of `namespaces` or of `pairs` (namespace, sha), how many name an
    object, and how many of those name one outside `root` or Loom's layout below it (four
    segments): `_erasure_bucket`'s two counts."""
    if pg.unstorable(org):
        return 0, 0
    if namespaces:
        where = "namespace = ANY($2::text[])"
        args: list[Any] = [[n for n in namespaces if not pg.unstorable(n)]]
    else:
        where, args = _IN_PAIRS, _storable_pairs(pairs)
    n = len(args) + 2
    row = await pg.fetchrow(
        "SELECT count(*) FILTER (WHERE location <> '') AS stored, "
        f"count(*) FILTER (WHERE location <> '' AND NOT (starts_with(location, ${n}) AND "
        f"cardinality(string_to_array(substr(location, length(${n}) + 1), '/')) = 4)) "
        f"AS elsewhere FROM {_CATALOG} WHERE org = $1 AND {where}",
        org,
        *args,
        root,
    )
    return int(row["stored"] or 0), int(row["elsewhere"] or 0)


async def uploaded_by(org: str, user_id: str) -> list[tuple[str, str]]:
    """The (namespace, sha) of every original the user's upload records name."""
    if pg.unstorable((org, user_id)):
        return []
    rows = await pg.fetch(
        f"SELECT DISTINCT namespace, sha256 FROM {_UPLOADERS} WHERE org = $1 AND user_id = $2",
        org,
        user_id,
    )
    return sorted((str(r["namespace"]), str(r["sha256"])) for r in rows)


async def others_uploads(
    org: str, user_id: str, pairs: Sequence[tuple[str, str]], min_age_s: int
) -> list[tuple[tuple[str, str], str, bool]]:
    """The objects other users' upload records of `pairs` locate, each with its original
    and whether a record of it is younger than `min_age_s`."""
    if pg.unstorable(org):
        return []
    # No row holds a user id Postgres cannot store: every record is another user's.
    rows = await pg.fetch(
        "SELECT namespace, sha256, location, "
        "bool_or(created_at > now() - make_interval(secs => $5)) AS young "
        f"FROM {_UPLOADERS} WHERE org = $1 AND {_IN_PAIRS} AND location <> '' "
        "AND user_id <> $4 GROUP BY namespace, sha256, location",
        org,
        *_storable_pairs(pairs),
        "" if pg.unstorable(user_id) else user_id,
        float(min_age_s),
    )
    return [
        ((str(r["namespace"]), str(r["sha256"])), str(r["location"]), bool(r["young"]))
        for r in rows
    ]


async def catalog_named(
    org: str, pairs: Sequence[tuple[str, str]]
) -> set[tuple[tuple[str, str], str]]:
    """The objects the catalog rows of `pairs` name, with their original."""
    if pg.unstorable(org):
        return set()
    rows = await pg.fetch(
        f"SELECT namespace, sha256, location FROM {_CATALOG} "
        f"WHERE org = $1 AND {_IN_PAIRS} AND location <> ''",
        org,
        *_storable_pairs(pairs),
    )
    return {((str(r["namespace"]), str(r["sha256"])), str(r["location"])) for r in rows}


def _pg_blob_filter(f: DocFilter | None, first: int) -> tuple[str, list[Any]]:
    """The Postgres form of the legal-hold filter on an original's rows
    (`DocFilter.predicate`'s `blob` kind), its arguments numbered from `first`: under
    `exclude` the held namespaces' originals but those only erasable documents name are
    left out, under `outside` the held namespaces, and under `include` only the filter's
    originals are taken."""
    if f is None:
        return "", []
    if f.mode == "outside":
        return f" AND NOT (namespace = ANY(${first}::text[]))", [list(f.namespaces)]
    blobs = [b for part in f.blobs for b in part]
    named = f"(namespace, sha256) IN (SELECT * FROM unnest(${first}::text[], ${first + 1}::text[]))"
    args: list[Any] = [[ns for ns, _ in blobs], [sha for _, sha in blobs]]
    if f.mode == "include":
        return f" AND {named}", args
    return (
        f" AND (NOT (namespace = ANY(${first + 2}::text[])) OR {named})",
        [*args, list(f.namespaces)],
    )


async def _delete_pages(conn: Any, table: str, where: str, args: Sequence[Any]) -> int:
    """Delete `table`'s rows matching `where` a page of `pg_erasure_page_rows` at a time,
    each page its own transaction, so no lock is held across a large scope."""
    limit = settings.pg_erasure_page_rows
    n = len(args) + 1
    total = 0
    while True:
        status = await conn.execute(
            f"DELETE FROM {table} WHERE ctid = ANY(ARRAY("
            f"SELECT ctid FROM {table} WHERE {where} LIMIT ${n}))",
            *args,
            limit,
        )
        deleted = int(status.split()[-1])
        total += deleted
        if deleted < limit:
            return total


# The catalog rows of the user's originals but one naming an object another user's upload
# record locates, which that user's document still needs.
_NOT_OTHERS_WRITE = (
    f"NOT (location <> '' AND EXISTS (SELECT 1 FROM {_UPLOADERS} u "
    f"WHERE u.org = {_CATALOG}.org AND u.namespace = {_CATALOG}.namespace "
    f"AND u.sha256 = {_CATALOG}.sha256 AND u.location = {_CATALOG}.location "
    "AND u.user_id <> $4))"
)


async def delete_user_catalog_rows(
    org: str, user_id: str, originals: Sequence[tuple[str, str]]
) -> int:
    """The catalog rows of the user's own `originals` (namespace, sha), one batch of
    `documents.tombstone`'s, after their objects went: but one naming an object another
    user's upload record locates. The rows deleted."""
    pairs = _storable_pairs(originals)
    if pg.unstorable(org) or not pairs[0]:
        return 0
    status = await pg.execute(
        f"DELETE FROM {_CATALOG} WHERE org = $1 AND {_IN_PAIRS} AND {_NOT_OTHERS_WRITE}",
        org,
        *pairs,
        "" if pg.unstorable(user_id) else user_id,
    )
    return int(status.split()[-1])


async def delete_catalog_rows_naming(
    org: str, originals: Sequence[tuple[str, str]], gone: Sequence[str]
) -> int:
    """The catalog rows of `originals` naming an object of `gone`, which the user's erasure
    deleted: a write whose row landed after the batch's delete. The rows deleted."""
    pairs = _storable_pairs(originals)
    if pg.unstorable(org) or not pairs[0]:
        return 0
    status = await pg.execute(
        f"DELETE FROM {_CATALOG} WHERE org = $1 AND {_IN_PAIRS} AND location = ANY($4::text[])",
        org,
        *pairs,
        [g for g in gone if not pg.unstorable(g)],
    )
    return int(status.split()[-1])


async def delete_pg_document_catalog_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' catalog rows and upload records in Postgres, a page at a time,
    after `documents.tombstone` deleted their objects and ClickHouse rows: an original a
    legal hold keeps keeps its rows (`_pg_blob_filter`). Then the sweep's positions in
    them, a row each at most, which hold no original's content."""
    names = [
        n
        for n in ([namespace] if isinstance(namespace, str) else namespace)
        if not pg.unstorable(n)
    ]
    if pg.unstorable(org) or not names:
        return 0
    kept, held_args = _pg_blob_filter(current_doc_filter(), 3)
    where = "org = $1 AND namespace = ANY($2::text[])" + kept
    async with pg.dedicated(session_class="long") as conn:
        n = await _delete_pages(conn, _CATALOG, where, [org, names, *held_args])
        n += await _delete_pages(conn, _UPLOADERS, where, [org, names, *held_args])
        async with conn.transaction():
            await pg_cursors.delete_namespaces(conn, org, SWEEP_POSITIONS, names)
            await _mark_step(conn, org)
    return n


async def delete_pg_document_catalog_by_user(
    org: str, user_id: str, originals: Sequence[tuple[str, str]]
) -> int:
    """After `documents.tombstone` erased the user's own `originals` (namespace, sha):
    their catalog rows again (`delete_user_catalog_rows`), which the tombstone deleted
    unless a Postgres restore brought them back, its replay running this step alone; then
    every upload record of the user's but those of an original a legal hold keeps."""
    if pg.unstorable((org, user_id)):
        return 0
    n, page = 0, settings.pg_erasure_page_rows
    for at in range(0, len(originals), page):
        n += await delete_user_catalog_rows(org, user_id, originals[at : at + page])
    kept, held_args = _pg_blob_filter(current_doc_filter(), 3)
    async with pg.dedicated(session_class="long") as conn:
        n += await _delete_pages(
            conn, _UPLOADERS, "org = $1 AND user_id = $2" + kept, [org, user_id, *held_args]
        )
        async with conn.transaction():
            await _mark_step(conn, org)
    return n


def _pg_names_user(key: str, param: str) -> str:
    """A document row (`row`) whose `key` (`kind:subject`) names the user under one of
    their spellings (`param`, lower-cased)."""
    return f"lower(regexp_replace(row->>'{key}', '{PRINCIPAL_KINDS}', '')) = ANY({param}::text[])"


# The tables whose document rows those keys are on.
_PG_DOCUMENT_TABLES = frozenset({"loom.knowledge_heads", "loom.knowledge_deliveries"})


def _pg_document_person(param: str) -> str:
    """A document row naming the user in one of `PERSON_COLUMNS` (`DOCUMENT_PERSON`)."""
    return "(" + " OR ".join(_pg_names_user(k, param) for k in PERSON_COLUMNS) + ")"


async def scrub_pg_document_people(
    org: str, spellings: Sequence[str], *, before: datetime | None = None
) -> int:
    """Stand ERASED in for the user in the document heads and owed rows of any writer that
    name them (`spellings`, lower-cased) in one of `PERSON_COLUMNS`, with `before` only
    for a name set before that time (as `steps_living_documents.scrub_document_people`),
    then wait out the publishers that may still send an owed row as it was, so the
    ClickHouse rewrite after this finds every copy. Under a legal-hold filter, a held
    document's rows keep the name (`_pg_doc_filter`). The values rewritten; 0 without the
    Postgres authority."""
    names = [s for s in spellings if not pg.unstorable(s)]
    if not pg.enabled() or pg.unstorable(org) or not names:
        return 0
    bound = [] if before is None else [to_naive_utc(before)]
    f = current_doc_filter()
    locked, held_args = _pg_doc_filter(f)
    kept, _ = _pg_doc_filter(f, 4 + len(bound))
    rewritten, leases = 0, []
    # A user's documents span the org: its own connection, with no statement timeout.
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        # Locked in a commit's order: heads by key, then the deliveries.
        await conn.execute(
            "SELECT 1 FROM loom.knowledge_heads "
            f"WHERE org = $1 AND {_pg_document_person('$2')}{locked} "
            f"{_KNOWLEDGE_KEY_ORDER} FOR UPDATE",
            org,
            names,
            *held_args,
        )
        for key, set_at in PERSON_COLUMNS.items():
            erased = f"row = jsonb_set(row, '{{{key}}}', to_jsonb($3::text))"
            named = f"org = $1 AND {_pg_names_user(key, '$2')}"
            if bound:  # the row keeps its times as ClickHouse's ISO text
                named += f" AND (row->>'{set_at}')::timestamp < $4"
            named += kept
            rewritten += int(
                await conn.fetchval(
                    f"WITH s AS (UPDATE loom.knowledge_heads SET {erased} WHERE {named}"
                    " RETURNING 1) SELECT count(*) FROM s",
                    org,
                    names,
                    ERASED,
                    *bound,
                    *held_args,
                )
            )
            owed = await conn.fetch(
                f"UPDATE loom.knowledge_deliveries d SET {erased} WHERE {named}"
                f" RETURNING {pg.LEASE_LEFT_S} AS left_s",
                org,
                names,
                ERASED,
                *bound,
                *held_args,
            )
            rewritten += len(owed)
            leases += [float(r["left_s"]) for r in owed if r["left_s"] is not None]
    await pg.wait_out(leases)
    return rewritten


# The learnings queue (`pg_learnings.delete`): the most rows a transaction deletes or
# blanks in one table.
# not a setting: each page's transaction holds the org's learnings lock, which every writer waits on
_LEARNINGS_BATCH = 1000


def _delete_by_keys(table: str, cols: tuple[str, ...], types: tuple[str, ...]) -> str:
    """The statement that deletes a namespace's ($2) rows of `table` by their keys after
    (org, namespace), one array per key column from $3: how many it deleted."""
    arrays = ", ".join(f"${i + 3}::{t}[]" for i, t in enumerate(types))
    match = " AND ".join(f"t.{c} = k.{c}" for c in cols)
    return (
        f"WITH gone AS (DELETE FROM {table} t USING unnest({arrays}) AS k({', '.join(cols)}) "
        f"WHERE t.org = $1 AND t.namespace = $2 AND {match} RETURNING 1) "
        "SELECT count(*) FROM gone"
    )


# A namespace's supporter rows and candidates by their key after (org, namespace), and
# the statement that deletes a page of each.
_SUPPORTER_ROW = ("candidate_id", "user_id", "session_id")
_DROP_NAMESPACE_SUPPORTERS = _delete_by_keys(
    "loom.learning_supporters", _SUPPORTER_ROW, ("uuid", "text", "text")
)
_DROP_NAMESPACE_CANDIDATES = _delete_by_keys(
    "loom.learning_candidates", ("candidate_id",), ("uuid",)
)
# A user's supporter rows, by the key after (org, user_id) of their index.
_SUPPORTER_KEY = ("namespace", "candidate_id", "session_id")


async def _lock_learnings(conn: Any, org: str) -> None:
    """The org's definition lock alone, to the end of the transaction: every write of the
    learnings queue waits, at most until `pg_commit_lock_timeout_ms`, and so does this."""
    await pg.bound_lock_waits(conn)
    await conn.execute(f"SELECT pg_advisory_xact_lock({pg.DEFINITION_LOCK_KEY})", org)


def _page_sql(table: str, cols: tuple[str, ...], scope: str, *, after: bool) -> str:
    """A page of `table`'s keys `cols` where `scope` is $2, in key order: from the first,
    or after the key bound from $3."""
    key = ", ".join(cols)
    past = f" AND ({key}) > ({', '.join(f'${i + 3}' for i in range(len(cols)))})" if after else ""
    return (
        f"SELECT {key} FROM {table} WHERE org = $1 AND {scope} = $2{past} "
        f"ORDER BY {key} LIMIT {_LEARNINGS_BATCH}"
    )


async def _key_pages(
    conn: Any, org: str, table: str, cols: tuple[str, ...], scope: str, value: str
) -> AsyncIterator[list[tuple[Any, ...]]]:
    """Each page of `table`'s keys `cols` where `scope` is `value`, in key order, read with
    no transaction open: a row committed behind a read is left to the census."""
    after: list[Any] = []
    while True:
        sql = _page_sql(table, cols, scope, after=bool(after))
        keys = [tuple(r) for r in await conn.fetch(sql, org, value, *after)]
        if keys:
            yield keys
        if len(keys) < _LEARNINGS_BATCH:
            return
        after = list(keys[-1])


async def _end_learnings(conn: Any, org: str) -> None:
    """The step's last transaction: the lock once more, so every writer that held it when
    the erasure began has committed before the census counts, and the step's mark."""
    async with conn.transaction():
        await _lock_learnings(conn, org)
        await _mark_step(conn, org)


def _columns(keys: list[tuple[Any, ...]]) -> list[list[Any]]:
    """`keys` as one list per key column, the arrays a statement unnests."""
    return [list(col) for col in zip(*keys, strict=True)]


async def delete_pg_learnings_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' supporter rows, then their candidates."""
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    removed = 0
    async with pg.dedicated(session_class="long") as conn:
        for ns in names:
            # A private review holds the namespace's writer fence from its ledger check
            # through its publication: once it is let go, the review's facts were refused
            # or landed before this erasure deleted the namespace's memories.
            async with lease_writes.fenced_many([writer_fence(org, ns)]):
                pass
            for table, cols, drop in (
                ("loom.learning_supporters", _SUPPORTER_ROW, _DROP_NAMESPACE_SUPPORTERS),
                ("loom.learning_candidates", ("candidate_id",), _DROP_NAMESPACE_CANDIDATES),
            ):
                async for keys in _key_pages(conn, org, table, cols, "namespace", ns):
                    async with conn.transaction():
                        await _lock_learnings(conn, org)
                        removed += int(await conn.fetchval(drop, org, ns, *_columns(keys)))
        await _end_learnings(conn, org)
    return removed


def _drop_or_blank(orphans: str) -> str:
    """The statement that deletes each pending candidate the `orphans` query names
    (`namespace`, `candidate_id`) that still holds its text, and blanks a decided one's
    `proposed_value` at the next version, so its decision stays and it never comes back
    as pending: how many it changed."""
    match = (
        "c.org = $1 AND c.namespace = o.namespace AND c.candidate_id = o.candidate_id "
        "AND c.proposed_value <> ''"
    )
    return (
        f"WITH o AS ({orphans}), "
        f"dropped AS (DELETE FROM loom.learning_candidates c USING o WHERE {match} "
        "AND c.status = 'pending' RETURNING 1), "
        "blanked AS (UPDATE loom.learning_candidates c SET proposed_value = '', "
        f"version = c.version + 1 FROM o WHERE {match} AND c.status <> 'pending' RETURNING 1) "
        "SELECT (SELECT count(*) FROM dropped) + (SELECT count(*) FROM blanked)"
    )


# A page of the user's supporter rows ($2, keys $3 to $5), with what each counted.
_DROP_SUPPORTERS = (
    "DELETE FROM loom.learning_supporters s "
    "USING unnest($3::text[], $4::uuid[], $5::text[]) AS k(namespace, candidate_id, session_id) "
    "WHERE s.org = $1 AND s.user_id = $2 AND s.namespace = k.namespace "
    "AND s.candidate_id = k.candidate_id AND s.session_id = k.session_id "
    "RETURNING s.namespace, s.candidate_id, s.actor, s.confidence"
)
# The support counters of the candidates whose supporter rows ($3 to $6) the user ($2)
# lost, after the delete: a session and its confidence per row, the user once no row of
# the user is left on the candidate (a candidate's rows can span two pages), and each
# writer no row left names.
_SUPPORT_DOWN = """
WITH gone AS (
    SELECT namespace, candidate_id, count(*)::int AS sessions, sum(confidence) AS confidence,
        array_agg(DISTINCT actor) AS actors
    FROM unnest($3::text[], $4::uuid[], $5::text[], $6::float8[])
        AS g(namespace, candidate_id, actor, confidence)
    GROUP BY namespace, candidate_id)
UPDATE loom.learning_candidates c SET
    support_sessions = c.support_sessions - gone.sessions,
    support_confidence = c.support_confidence - gone.confidence,
    support_users = c.support_users - (NOT EXISTS (SELECT FROM loom.learning_supporters s
        WHERE s.org = $1 AND s.namespace = c.namespace AND s.candidate_id = c.candidate_id
        AND s.user_id = $2))::int,
    support_writers = c.support_writers - (SELECT count(*) FROM unnest(gone.actors) AS a(actor)
        WHERE NOT EXISTS (SELECT FROM loom.learning_supporters s WHERE s.org = $1
        AND s.namespace = c.namespace AND s.candidate_id = c.candidate_id
        AND s.actor = a.actor))::int
FROM gone
WHERE c.org = $1 AND c.namespace = gone.namespace AND c.candidate_id = gone.candidate_id
"""
# The assistant rules among those candidates ($2, $3) that no supporter row backs.
_DROP_UNBACKED_RULES = _drop_or_blank(
    "SELECT DISTINCT k.namespace, k.candidate_id "
    "FROM unnest($2::text[], $3::uuid[]) AS k(namespace, candidate_id) "
    "JOIN loom.learning_candidates c ON c.org = $1 AND c.namespace = k.namespace "
    f"AND c.candidate_id = k.candidate_id WHERE c.source_kind = '{ASSISTANT_RULE_KIND}' "
    "AND NOT EXISTS (SELECT FROM loom.learning_supporters s WHERE s.org = $1 "
    "AND s.namespace = k.namespace AND s.candidate_id = k.candidate_id)"
)
# The curator drafts ($2, $3) whose report is gone; each one's status is read again here.
_DROP_ORPHAN_DRAFTS = _drop_or_blank(
    "SELECT * FROM unnest($2::text[], $3::uuid[]) AS k(namespace, candidate_id)"
)
# The org's curator drafts that hold their text and answer a missing-knowledge report.
_REPORT_DRAFTS = (
    "SELECT namespace, candidate_id, source_resource_id FROM loom.learning_candidates "
    f"WHERE org = $1 AND source_kind = '{CURATOR_DRAFT_KIND}' AND proposed_value <> '' "
    f"AND source_resource_id LIKE '{REPORT_SOURCE_PREFIX}%'"
)


async def delete_pg_learnings_by_user(org: str, user_id: str) -> int:
    """The user's supporter rows, then the candidates left without what they rest on: an
    assistant rule no supporter backs, in the transaction that deleted its last supporter,
    and a curator draft whose missing-knowledge report the reports' step deleted. A
    pending one is deleted; a decided one keeps its decision with its text blanked."""
    if pg.unstorable(org):
        return 0  # no row holds what Postgres cannot store
    removed = 0
    async with pg.dedicated(session_class="long") as conn:
        # Postgres holds no supporter row of a user id it cannot store, but ClickHouse
        # held that user's reports, so the drafts that answered them are still taken.
        if not pg.unstorable(user_id):
            supporters = _key_pages(
                conn, org, "loom.learning_supporters", _SUPPORTER_KEY, "user_id", user_id
            )
            async for keys in supporters:
                async with conn.transaction():
                    await _lock_learnings(conn, org)
                    removed += await _drop_supporters(conn, org, user_id, keys)
        async for orphans in _orphan_drafts(conn, org):
            async with conn.transaction():
                await _lock_learnings(conn, org)
                removed += int(await conn.fetchval(_DROP_ORPHAN_DRAFTS, org, *_columns(orphans)))
        await _end_learnings(conn, org)
    return removed


async def _drop_supporters(conn: Any, org: str, user_id: str, keys: list[tuple[Any, ...]]) -> int:
    """A page of the user's supporter rows, their candidates' counters taken down, and the
    assistant rules they leave with no supporter."""
    gone = await conn.fetch(_DROP_SUPPORTERS, org, user_id, *_columns(keys))
    if not gone:
        return 0
    names, ids = [r["namespace"] for r in gone], [r["candidate_id"] for r in gone]
    actors, confidences = [r["actor"] for r in gone], [r["confidence"] for r in gone]
    await conn.execute(_SUPPORT_DOWN, org, user_id, names, ids, actors, confidences)
    return len(gone) + int(await conn.fetchval(_DROP_UNBACKED_RULES, org, names, ids))


def _drafts_page_sql(*, after: bool, since: bool) -> str:
    """A page of the report drafts in key order, from the first or after the key bound
    in the next two parameters; with `since`, only those proposed or decided after $2."""
    first = 3 if since else 2
    when = " AND greatest(proposed_at, decided_at) > $2" if since else ""
    past = f" AND (namespace, candidate_id) > (${first}, ${first + 1})" if after else ""
    order = f"ORDER BY namespace, candidate_id LIMIT {_LEARNINGS_BATCH}"
    return f"{_REPORT_DRAFTS}{when}{past} {order}"


async def _orphan_drafts(
    conn: Any, org: str, since: datetime | None = None
) -> AsyncIterator[list[tuple[str, UUID]]]:
    """Each page of the org's curator drafts that hold their text and answer a
    missing-knowledge report ClickHouse no longer holds (`predicates.ORPHAN_LEARNINGS`),
    or only those proposed or decided after `since`, read with no transaction open."""
    bound = [] if since is None else [since]
    after: list[Any] = []
    while True:
        sql = _drafts_page_sql(after=bool(after), since=since is not None)
        rows = await conn.fetch(sql, org, *bound, *after)
        drafts = [
            (
                r["namespace"],
                r["candidate_id"],
                r["source_resource_id"][len(REPORT_SOURCE_PREFIX) :],
            )
            for r in rows
        ]
        held = await _held_reports(org, sorted({(ns, report) for ns, _, report in drafts}))
        if orphans := [(ns, cid) for ns, cid, report in drafts if (ns, report) not in held]:
            yield orphans
        if len(rows) < _LEARNINGS_BATCH:
            return
        after = [drafts[-1][0], drafts[-1][1]]


async def _held_reports(org: str, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
    """The (namespace, report id) pairs `loom.knowledge_reports` still holds, any version,
    read in sequence: on a replica behind an acknowledged report, the draft that answers
    it would read as an orphan."""
    from server.core.ch import get_client, sequential_reads
    from server.core.repo_base import query_all_sliced

    with sequential_reads():
        rows = await query_all_sliced(
            get_client(),
            "SELECT DISTINCT namespace, report_id FROM loom.knowledge_reports "
            "WHERE org = {org:String} "
            "AND (namespace, report_id) IN {pairs:Array(Tuple(String, String))}",
            {"org": org, "pairs": pairs},
            "pairs",
        )
    return {(str(r["namespace"]), str(r["report_id"])) for r in rows}


async def _erase_run_claims(org: str, namespaces: list[str] | None, user_id: str | None) -> int:
    """The scope's run-id claims out of `loom.run_claims` (`server/tasks/store/pg_run_claims.py`),
    in one transaction that marks the step. A claim lives only while its begin writes the
    run row, so a scope holds few."""
    async with pg.transaction() as conn:
        if user_id is None:
            status = await conn.execute(
                "DELETE FROM loom.run_claims WHERE org = $1 AND namespace = ANY($2::text[])",
                org,
                namespaces,
            )
        else:
            status = await conn.execute(
                "DELETE FROM loom.run_claims WHERE org = $1 AND user_id = $2", org, user_id
            )
        await _mark_step(conn, org)
    return int(str(status).split()[-1])


async def delete_pg_run_claims_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    return await _erase_run_claims(org, names, None)


async def delete_pg_run_claims_by_user(org: str, user_id: str) -> int:
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_run_claims(org, None, user_id)


# A page of a scope's conversation thread heads deleted, picked in key order and locked:
# `{pred}` binds $2, and `{order}` is the key past it, which the scope's index serves.
# The lock is taken below the LIMIT, so a head another transaction deleted is passed over
# and the page is short only when the scope has no more heads.
_DELETE_THREAD_PAGE = """
WITH picked AS (
    SELECT namespace, thread_id FROM loom.conversation_threads
    WHERE org = $1 AND {pred} ORDER BY {order} LIMIT $3 FOR UPDATE
), gone AS (
    DELETE FROM loom.conversation_threads t USING picked p
    WHERE t.org = $1 AND t.namespace = p.namespace AND t.thread_id = p.thread_id
    RETURNING 1
)
SELECT count(*) FROM gone
"""


class ThreadsCopyOpen(RuntimeError):
    """The copy of ClickHouse's thread rows into the heads has not ended."""


# Off for `loom reconcile`'s replays, which run with every process stopped, so no copy
# page runs beside them.
_copy_checked: contextvars.ContextVar[bool] = contextvars.ContextVar("copy_checked", default=True)


@contextlib.contextmanager
def threads_copy_unchecked() -> Iterator[None]:
    """`pg_threads.delete` runs while the copy of the thread rows has not ended."""
    token = _copy_checked.set(False)
    try:
        yield
    finally:
        _copy_checked.reset(token)


async def _require_threads_copied(conn: Any) -> None:
    """Refuse, in `conn`'s transaction, while the copy of ClickHouse's thread rows has
    not ended (no row is a copy not ended): a copy page between this step and the
    ClickHouse step would read the scope's rows back into heads. The copy's end commits in
    its last page's transaction, so a plain read sees it only once committed."""
    if not _copy_checked.get():
        return
    ended = await conn.fetchval("SELECT copied_through IS NOT NULL FROM loom.threads_backfill")
    if not ended:
        raise ThreadsCopyOpen(
            "the copy of the ClickHouse conversation thread rows into Postgres has not ended; "
            "the erasure resumes once it has"
        )


async def _erase_threads(org: str, parts: list[tuple[str, str, str]]) -> int:
    """The scope's conversation thread heads out of Postgres, in pages of at most
    `pg_erasure_page_rows`, each its own transaction: a namespace or a user can hold a
    head for every session it had. `parts` are the scope's predicates in order, each with
    its argument and key order. A page locks the heads it picks, so a write of one waits
    and none is left unread, and a page that picked fewer than it asked for ends its part;
    only the last part's marks the step, so a Postgres restore between two pages runs the
    step again. Their publications are fenced by `pg_cell_jobs.delete`, which runs next.
    Each page refuses while the copy of the thread rows has not ended."""
    limit = settings.pg_erasure_page_rows
    removed = 0
    # A large scope outlasts a request's statement budget: its own connection, with none.
    async with pg.dedicated(session_class="long") as conn:
        for n, (pred, arg, order) in enumerate(parts):
            page_sql = _DELETE_THREAD_PAGE.format(pred=pred, order=order)
            picked = limit
            while picked == limit:
                async with conn.transaction():
                    await _require_threads_copied(conn)
                    picked = int(await conn.fetchval(page_sql, org, arg, limit))
                    if picked < limit and n == len(parts) - 1:
                        await _mark_step(conn, org)
                removed += picked
    return removed


async def delete_pg_threads_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    # One namespace at a time, so each page is a range of the primary key.
    return await _erase_threads(org, [("namespace = $2", ns, "thread_id") for ns in names])


async def delete_pg_threads_by_user(org: str, user_id: str) -> int:
    """The heads of the user's threads, in any namespace of the org."""
    if pg.unstorable((org, user_id)):
        return 0
    return await _erase_threads(org, [("user_id = $2", user_id, "namespace, thread_id")])


async def delete_pg_threads_by_session(org: str, namespace: str, session_id: str) -> int:
    """The session's thread head (`session_id` is the thread's id) and its publications.
    One transaction deletes the head, cancels the thread's ready and running publish jobs
    and marks the step; once their runs, and those of the jobs that ended with a send in
    flight (`jobs.fence_thread`), can no longer send, the jobs it cancelled are deleted.
    `conversations.tombstone`, which runs next, then finds every projection row they
    could land. The transaction refuses while the copy of the thread rows has not
    ended."""
    if pg.unstorable((org, namespace, session_id)):
        return 0  # no row holds what Postgres cannot store
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await _require_threads_copied(conn)
        heads = await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.conversation_threads WHERE org = $1 "
            "AND namespace = $2 AND thread_id = $3 RETURNING 1) SELECT count(*) FROM gone",
            org,
            namespace,
            session_id,
        )
        fenced = await jobs.fence_thread(conn, org, THREAD_PUBLISH_KIND, namespace, session_id)
        await _mark_step(conn, org)
    await pg.wait_out(fenced.leases)
    deleted = (
        await jobs.delete_ids(org, THREAD_PUBLISH_KIND, fenced.dropped) if fenced.dropped else 0
    )
    return int(heads) + deleted


# The task inbox's tasks under the Postgres authority (server/tasks/store/pg_tasks.py): a
# namespace's go page by page, by task_id keyset through tasks_namespace, each page read
# with no transaction open and deleted by key in a transaction of its own. A page read from
# the start of the range would walk the index entries of every task deleted so far, which a
# held xmin horizon keeps from being marked dead. A task created meanwhile below the cursor
# is counted by the census, which fails the saga for a retry.
_TASK_PAGE = (
    "SELECT task_id FROM loom.tasks WHERE org = $1 AND namespace = $2 ORDER BY task_id LIMIT $3"
)
_TASK_NEXT_PAGE = (
    "SELECT task_id FROM loom.tasks WHERE org = $1 AND namespace = $2 AND task_id > $4 "
    "ORDER BY task_id LIMIT $3"
)
_DELETE_TASKS = (
    "DELETE FROM loom.tasks WHERE org = $1 AND task_id = ANY($2::uuid[]) "
    "RETURNING status = 'in_progress' AS leased"
)
# A user's tasks are the reminders whose brief names one of their accounts and the
# questions addressed to them in the brief or posted by their token. Both kinds are
# reserved, so the kind alone finds them: read through tasks_reminders_questions, a page at
# a time, and matched here as `predicates.PERSON_TASKS` matches them. The kinds are written
# into the statements, so the partial index serves their generic plans.
_PERSON_TASKS = (
    "SELECT task_id, kind, brief, from_subject FROM loom.tasks WHERE org = $1 "
    f"AND kind IN ('{REMINDER_KIND}', '{QUESTION_KIND}')"
)
# The first page and the next ones are separate statements, as for _TASK_PAGE: an optional
# cursor would be a filter under a generic plan, which reads every row before it again.
_PERSON_PAGE = f"{_PERSON_TASKS} ORDER BY task_id LIMIT $2"
_PERSON_NEXT_PAGE = f"{_PERSON_TASKS} AND task_id > $3 ORDER BY task_id LIMIT $2"


async def _task_pages(conn: Any, first: str, following: str, *keys: Any) -> AsyncIterator[Any]:
    """The non-empty pages of tasks by task_id: `first` takes the `keys` and the page size,
    `following` those and the last page's task_id."""
    limit = settings.pg_erasure_page_rows
    page = await conn.fetch(first, *keys, limit)
    while page:
        yield page
        if len(page) < limit:
            return
        page = await conn.fetch(following, *keys, limit, page[-1]["task_id"])


def _brief_value(brief: str, key: str) -> Any:
    try:
        return json.loads(brief).get(key)
    except (ValueError, AttributeError):
        return None


def _names_the_user(row: Any, spellings: frozenset[str], actors: frozenset[str]) -> bool:
    if row["kind"] == REMINDER_KIND:
        accounts = _brief_value(row["brief"], "accounts")
        return isinstance(accounts, list) and any(
            a in spellings for a in accounts if isinstance(a, str)
        )
    if row["from_subject"].lower() in spellings:
        return True
    addressed = _brief_value(row["brief"], "addressed_to")
    return isinstance(addressed, str) and addressed in actors


async def _person_tasks(conn: Any, org: str, spellings: Sequence[str]) -> list[UUID]:
    """The ids of the org's tasks that name one of the user's `spellings`."""
    wanted, actors = frozenset(spellings), frozenset(label_actors(spellings))
    found: list[UUID] = []
    async for page in _task_pages(conn, _PERSON_PAGE, _PERSON_NEXT_PAGE, org):
        found += [r["task_id"] for r in page if _names_the_user(r, wanted, actors)]
    return found


async def _delete_tasks(conn: Any, org: str, ids: Sequence[UUID]) -> tuple[int, bool]:
    """Delete tasks by id in one transaction; how many, and whether one was in progress."""
    async with conn.transaction():
        await pg.bound_lock_waits(conn)
        gone = await conn.fetch(_DELETE_TASKS, org, list(ids))
    return len(gone), any(r["leased"] for r in gone)


async def delete_pg_tasks_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' tasks, page by page, then their counter rows, which the trigger left
    at 0, in the transaction that marks the step. A task deleted in progress may still
    have its last heartbeat's event on the way to ClickHouse, which sends it unawaited:
    the step waits the insert bound before its mark then, so the ClickHouse step after it
    finds the event."""
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    removed, leased = 0, False
    async with pg.dedicated(session_class="long") as conn:
        for name in names:
            async for page in _task_pages(conn, _TASK_PAGE, _TASK_NEXT_PAGE, org, name):
                n, was_leased = await _delete_tasks(conn, org, [r["task_id"] for r in page])
                removed, leased = removed + n, leased or was_leased
    if leased:
        log.info("erasure pg step: waiting the insert bound for deleted tasks' heartbeats")
        await asyncio.sleep(pg.insert_bound_s())
    async with pg.transaction() as conn:
        await conn.execute(
            "DELETE FROM loom.task_counts WHERE org = $1 AND namespace = ANY($2::text[])",
            org,
            names,
        )
        await _mark_step(conn, org)
    return removed


async def delete_pg_tasks_by_user(org: str, spellings: Sequence[str]) -> int:
    """The reminder tasks whose brief names the user under any of their `spellings` and the
    questions addressed to them or posted by their token, in every namespace of the org,
    page by page. The tasks' events stay: they hold no brief and no question text."""
    if pg.unstorable(org):
        return 0
    removed = 0
    limit = settings.pg_erasure_page_rows
    async with pg.dedicated(session_class="long") as conn:
        found = await _person_tasks(conn, org, [s for s in spellings if not pg.unstorable(s)])
        for start in range(0, len(found), limit):
            removed += (await _delete_tasks(conn, org, found[start : start + limit]))[0]
        async with conn.transaction():
            await _mark_step(conn, org)
    return removed


# The task events the send pass has not sent (server/tasks/store/pg_task_outbox.py), a
# namespace's found through outbox_inbox's org prefix. A send of a row starts before its
# lease's end, or before the fence parking kept (`_SENDS_UNTIL`, NULL for a row never
# claimed), and lands within the insert bound. A row goes once that is past; the step
# waits out the latest time left and deletes again, so it keeps nothing between its
# statements, and one cut off runs again and still waits for each send.
_SENDS_UNTIL = "GREATEST(NULLIF(lease_until, 'infinity'), fenced_until)"
_DELETE_UNSENT = (
    "WITH gone AS (DELETE FROM loom.task_outbox WHERE org = $1 AND namespace = ANY($2::text[]) "
    f"AND COALESCE({_SENDS_UNTIL}, '-infinity') <= now() - make_interval(secs => $3) "
    "RETURNING 1) SELECT count(*) FROM gone"
)
_LEFT = (
    f"SELECT count(*) AS n, extract(epoch FROM max({_SENDS_UNTIL}) - now()) AS left_s "
    "FROM loom.task_outbox WHERE org = $1 AND namespace = ANY($2::text[])"
)
# Waits for rows a pass holds before the step fails and the saga runs it again: a pass that
# takes them again after each wait is one whose sends ClickHouse does not answer.
_OUTBOX_WAITS = 3  # not a setting: the saga's next run of the step is the next try


async def delete_pg_task_outbox_by_namespace(org: str, namespace: str | Sequence[str]) -> int:
    """The namespaces' task events not yet sent, each once no send of it can land, before
    the ClickHouse step deletes the events that landed. `pg_tasks.delete` ran first, so no
    transition of their tasks commits another."""
    names = sorted(set(_storable(namespace)))
    if pg.unstorable(org) or not names:
        return 0
    removed = 0
    for waits in range(_OUTBOX_WAITS + 1):
        async with pg.transaction() as conn:
            await pg.bound_lock_waits(conn)
            removed += int(await conn.fetchval(_DELETE_UNSENT, org, names, pg.insert_bound_s()))
            left = await conn.fetchrow(_LEFT, org, names)
            if not left["n"]:
                await _mark_step(conn, org)
        if not left["n"]:
            return removed
        if waits == _OUTBOX_WAITS:
            break
        # A send of a row left starts before that time and lands within the bound. A row
        # left with no send committed after the delete's snapshot; the next delete takes it.
        await pg.wait_out([] if left["left_s"] is None else [float(left["left_s"])])
    raise RuntimeError("the task event send pass still holds this namespace's events; retry")


# A session erasure's fence: the session's extraction jobs (whose requests hold its raw
# turns; `jobs_by_session`) locked in id order and cancelled, each with the seconds a run of
# it may still send. One whose turn came under its run's token (`turn`,
# `pg_extraction_jobs.take_turn`) may be calling a model until its lease ends, as may one an
# earlier fence cancelled after its turn came, and a finished one sent until its end. A
# ready job, or a claimed one still waiting its turn in its pass, which its turn finds
# fenced, has only its last failed run's `fenced_until`, if any. A projection_repair job
# names its writer's session too and is left to the user and namespace scopes on purpose, as
# a session erasure leaves the ClickHouse authority's projection failures. The cancel copies
# `jobs._CANCEL_SET` and the delete below `jobs._DELETE_IDS` with its kind written in: keep
# them in step.
_FENCE_SESSION = """
WITH locked AS (
    SELECT j.id, extract(epoch FROM CASE
        WHEN j.state = 'ready' THEN j.fenced_until
        WHEN j.state IN ('done', 'failed') THEN j.lease_until
        WHEN j.state = 'running' AND (j.summary->>'turn')::bigint = j.token THEN j.lease_until
        WHEN j.state = 'cancelled' AND (j.summary->>'turn')::bigint = j.token - 1
            THEN j.lease_until
        ELSE j.fenced_until
        END - now()) AS left_s
    FROM loom.jobs j
    WHERE j.org = $1 AND j.namespace = $2 AND j.session_id = $3 AND j.kind = 'extraction'
    ORDER BY j.id FOR UPDATE OF j
), cancelled AS (
    UPDATE loom.jobs j SET token = j.token + 1, state = 'cancelled',
        finished_at = clock_timestamp(), updated_at = clock_timestamp(),
        lease_until = CASE WHEN j.state = 'running' THEN j.lease_until ELSE clock_timestamp() END
    FROM locked WHERE j.org = $1 AND j.id = locked.id AND j.state IN ('ready', 'running')
)
SELECT id, left_s FROM locked
"""
_DELETE_SESSION_JOBS = (
    "WITH gone AS (DELETE FROM loom.jobs WHERE org = $1 AND kind = 'extraction' "
    "AND id = ANY($2::uuid[]) RETURNING 1) SELECT count(*) FROM gone"
)
_SESSION_RESIDUE = (
    "SELECT count(*) FROM loom.jobs j WHERE j.org = $1 AND j.namespace = $2 "
    "AND j.session_id = $3 AND j.kind = 'extraction'"
)
_SESSION_ENQUEUED_AFTER = _SESSION_RESIDUE + " AND j.created_at > $4"
# A thread head's `updated_at` is its write's time floored to the second: the write may be
# up to a second later.
_THREAD_WRITTEN = "updated_at + interval '1 second'"
# What each session step deletes that was written after $4 (`pg_session_written_after`).
_SESSION_WRITES = {
    "pg_cell_jobs.delete": _SESSION_ENQUEUED_AFTER,
    "pg_threads.delete": (
        "SELECT count(*) FROM loom.conversation_threads WHERE org = $1 AND namespace = $2 "
        f"AND thread_id = $3 AND {_THREAD_WRITTEN} > $4"
    ),
    "pg_conversation_states.delete": (
        "SELECT count(*) FROM loom.conversation_states WHERE org = $1 AND namespace = $2 "
        "AND thread_id = $3 AND to_timestamp(version / 1e6) > $4"
    ),
}


async def delete_pg_cell_jobs_by_session(org: str, namespace: str, session_id: str) -> int:
    """The session's extraction jobs out of `loom.jobs`, whatever their state, found by
    `jobs_by_session`: each cancelled first, its token raised, so no turn starts on it and
    a replay under way writes nothing more; then, once the replays under way can no longer
    send, deleted, and the step marked, in one transaction. A claimed job still waiting its
    turn is waited for only as long as its last failed run may still send. A run of the
    step after a crash between the two finds the rest and waits again."""
    if pg.unstorable((org, namespace, session_id)):
        return 0
    async with pg.transaction() as conn:
        fenced = await conn.fetch(_FENCE_SESSION, org, namespace, session_id)
    await pg.wait_out([float(r["left_s"]) for r in fenced if r["left_s"] is not None])
    async with pg.transaction() as conn:
        deleted = await conn.fetchval(_DELETE_SESSION_JOBS, org, [r["id"] for r in fenced])
        await _mark_step(conn, org)
    return int(deleted or 0)


# A page of at most $2 of a scope's conversation message heads deleted, picked in key
# order and locked: `{pred}` binds $3 (and $4), and `{order}` is the key past it, which the
# scope's index serves. A user's page records the keys it deletes as the erasure's ($4).
_DELETE_STATE_PAGE = """
WITH picked AS (
    SELECT namespace, thread_id, agent, msg_id FROM loom.conversation_states
    WHERE org = $1 AND {pred} ORDER BY {order} LIMIT $2 FOR UPDATE
), gone AS (
    DELETE FROM loom.conversation_states s USING picked p
    WHERE s.org = $1 AND s.namespace = p.namespace AND s.thread_id = p.thread_id
      AND s.agent = p.agent AND s.msg_id = p.msg_id
    RETURNING s.namespace, s.thread_id, s.agent, s.msg_id
){record}
SELECT count(*) FROM gone
"""
_RECORD_SAVED = """, recorded AS (
    INSERT INTO loom.erased_messages (org, erasure_id, namespace, thread_id, agent, msg_id)
    SELECT $1, $4, namespace, thread_id, agent, msg_id FROM gone WHERE $4::uuid IS NOT NULL
    ON CONFLICT DO NOTHING
)"""
# A page of at most $2 of the heads a user ($3) released, recorded with each release's
# `ts`. Each head keeps its release, naming no user, so its turn keeps the head that marks
# it as one the compaction skipped (storage-layout.md, "Conversation state").
_RELEASED_PAGE = """
WITH picked AS (
    SELECT s.namespace, s.thread_id, s.agent, s.msg_id, s.released_ts
    FROM loom.conversation_states s WHERE s.org = $1 AND s.released_by = $3
    ORDER BY s.namespace, s.thread_id, s.agent, s.msg_id LIMIT $2 FOR UPDATE OF s
), recorded AS (
    INSERT INTO loom.erased_messages (org, erasure_id, namespace, thread_id, agent, msg_id,
        released_ts)
    SELECT $1, $4, namespace, thread_id, agent, msg_id, released_ts FROM picked
    WHERE $4::uuid IS NOT NULL ON CONFLICT DO NOTHING
), replaced AS (
    UPDATE loom.conversation_states s SET released_by = NULL, released_ts = NULL
    FROM picked p WHERE s.org = $1 AND s.namespace = p.namespace
      AND s.thread_id = p.thread_id AND s.agent = p.agent AND s.msg_id = p.msg_id
)
SELECT count(*) FROM picked
"""


# A page of a scope's heads in `conn`'s transaction, given its row limit: returns how many
# heads it picked.
_Page = Callable[[Any, int], Awaitable[int]]


def _state_page(org: str, pred: str, order: str, *args: Any, record: bool = False) -> _Page:
    """A page of `_DELETE_STATE_PAGE`, which binds the org, the limit, then `args`."""
    sql = _DELETE_STATE_PAGE.format(pred=pred, order=order, record=_RECORD_SAVED if record else "")

    async def page(conn: Any, limit: int) -> int:
        return int(await conn.fetchval(sql, org, limit, *args))

    return page


def _released_page(org: str, user_id: str, erasure: UUID | None) -> _Page:
    """A page of the heads the user released."""

    async def page(conn: Any, limit: int) -> int:
        return int(await conn.fetchval(_RELEASED_PAGE, org, limit, user_id, erasure))

    return page


def _erasure_id() -> UUID | None:
    """The running saga's erasure id; None outside a saga."""
    from server.erasure.store import mutations

    saga, _ = mutations.current_saga()
    return UUID(saga) if saga else None


async def _erase_states(
    org: str, pages: list[_Page], *, session: tuple[str, str] | None = None
) -> int:
    """The scope's conversation message heads out of Postgres. `pages` are its pages in
    order, each run a transaction of at most `pg_erasure_page_rows` heads at a time until
    one picks fewer; the last transaction marks the step. A session's thread's publish
    jobs are then fenced, waited out and deleted; the other scopes leave theirs to
    `pg_cell_jobs.delete`."""
    limit = settings.pg_erasure_page_rows
    removed = 0
    fenced = None
    # A large scope outlasts a request's statement budget: its own connection, with none.
    async with pg.dedicated(session_class="long") as conn:
        for n, page in enumerate(pages):
            last = n == len(pages) - 1 and session is None
            picked = limit
            while picked == limit:
                async with conn.transaction():
                    picked = await page(conn, limit)
                    if picked < limit and last:
                        await _mark_step(conn, org)
                removed += picked
        if session is not None:
            # A transaction that holds no head: a completion locks its jobs, then its heads.
            async with conn.transaction():
                fenced = await jobs.fence_thread(conn, org, STATE_PUBLISH_KIND, *session)
                await _mark_step(conn, org)
    if fenced is not None:
        await pg.wait_out(fenced.leases)
        if fenced.dropped:
            removed += await jobs.delete_ids(org, STATE_PUBLISH_KIND, fenced.dropped)
    return removed


async def delete_pg_conversation_states_by_namespace(
    org: str, namespace: str | Sequence[str]
) -> int:
    names = sorted(
        {
            n
            for n in ([namespace] if isinstance(namespace, str) else namespace)
            if not pg.unstorable(n)
        }
    )
    if pg.unstorable(org) or not names:
        return 0
    # One namespace at a time, so each page is a range of the primary key.
    pages = [_state_page(org, "namespace = $3", "thread_id, agent, msg_id", ns) for ns in names]
    return await _erase_states(org, pages)


async def delete_pg_conversation_states_by_user(org: str, user_id: str) -> int:
    """The heads the user saved or claims, then the release of each head the user
    released (`_RELEASED_PAGE`), each page recording its keys as the running erasure's
    (`erased_messages`)."""
    if pg.unstorable((org, user_id)) or user_id == "-":
        return 0
    erasure = _erasure_id()
    saved = _state_page(
        org,
        "user_id = $3 AND user_id <> '-'",
        "namespace, thread_id, agent, msg_id",
        user_id,
        erasure,
        record=True,
    )
    return await _erase_states(org, [saved, _released_page(org, user_id, erasure)])


async def delete_pg_conversation_states_by_session(
    org: str, namespace: str, session_id: str
) -> int:
    """The session's message heads (`session_id` is the thread's id), then their
    publications."""
    if pg.unstorable((org, namespace, session_id)):
        return 0  # no row holds what Postgres cannot store
    page = _state_page(
        org, "namespace = $3 AND thread_id = $4", "agent, msg_id", namespace, session_id
    )
    return await _erase_states(org, [page], session=(namespace, session_id))


class ErasedMessages(NamedTuple):
    """The message keys a user erasure took from the heads, each (namespace, thread_id,
    agent, msg_id): those the user saved or claimed, and those the user released, each
    with its release's `ts`."""

    saved: list[tuple[str, str, str, str]]
    released: list[tuple[tuple[str, str, str, str], datetime]]


async def erased_messages(org: str) -> ErasedMessages:
    """The keys the running user erasure recorded; none outside a saga, or without the
    Postgres authority."""
    erasure = _erasure_id()
    if not pg.enabled() or erasure is None or pg.unstorable(org):
        return ErasedMessages([], [])
    rows = await pg.fetch(
        "SELECT namespace, thread_id, agent, msg_id, released_ts FROM loom.erased_messages "
        "WHERE org = $1 AND erasure_id = $2 ORDER BY namespace, thread_id, agent, msg_id",
        org,
        erasure,
    )
    keys = [
        ((r["namespace"], r["thread_id"], r["agent"], r["msg_id"]), r["released_ts"]) for r in rows
    ]
    return ErasedMessages(
        saved=[k for k, ts in keys if ts is None],
        released=[(k, to_naive_utc(ts)) for k, ts in keys if ts is not None],
    )


def erased_message_terms(erased: ErasedMessages) -> list[tuple[str, str, dict[str, Any]]]:
    """Each ClickHouse statement a user erasure runs over its erased keys, as (table,
    predicate, parameters): the messages and projection rows of the keys the user saved
    or claimed, their embeddings (keyed without the agent), and the unowned rows of the
    keys the user released up to the release, which the removing unsave had deleted."""
    terms: list[tuple[str, str, dict[str, Any]]] = []
    for chunk in chunks(erased.saved):
        for table in ("loom.conversations", "loom.conversation_states"):
            terms.append((table, ERASED_SAVED, {"saved": chunk}))
        three = sorted({(n, t, m) for n, t, _, m in chunk})
        terms.append(("loom.conversation_embeddings", ERASED_SAVED_EMBEDDINGS, {"saved3": three}))
    for part in chunks(erased.released):
        terms.append(
            (
                "loom.conversations",
                ERASED_RELEASED,
                {"released": [k for k, _ in part], "released_ts": [ts for _, ts in part]},
            )
        )
    return terms


async def delete_pg_idempotency(org: str) -> int:
    """The org's replay answers: as loom.idempotency's step, the scope is the org (no
    column names the end user, and `row_namespace` only the namespace that held the row
    of a call addressed by a row's id). A claim a request in flight holds is
    fenced instead, its token advanced and its lease ended: that request's commit no
    longer matches it and is refused (`pg_memory.IdempotencyFenced`), so no answer
    it built from erased rows is stored, and a retry takes the claim over above it."""
    if not pg.enabled() or pg.unstorable(org):
        return 0
    # Alone under the org's claim lock for the fence only: every claim is fenced here or
    # stamped after `fenced_at` (`idempotency.check_owned`).
    async with pg.transaction() as conn:
        await pg.fence_lock(conn, org)
        await conn.execute(
            "UPDATE loom.idempotency SET lease_token = lease_token + 1, lease_until = now() "
            "WHERE org = $1 AND state = 'running'",
            org,
        )
        fenced_at = await conn.fetchval(
            "INSERT INTO loom.idempotency_fences AS f (org, fenced_at) "
            "VALUES ($1, clock_timestamp()) "
            "ON CONFLICT (org) DO UPDATE SET fenced_at = GREATEST(f.fenced_at, EXCLUDED.fenced_at) "
            "RETURNING fenced_at",
            org,
        )
    # Its own connection, with no statement timeout: an org keeps a day of keys.
    async with pg.dedicated(session_class="long") as conn:
        n = await conn.fetchval(
            "WITH gone AS (DELETE FROM loom.idempotency WHERE org = $1 AND state <> 'running' "
            "AND created_at <= $2 RETURNING 1) SELECT count(*) FROM gone",
            org,
            fenced_at,
        )
    return int(n or 0)


# A namespace's regression suites: no user axis, as their ClickHouse tables have none.
_PG_SUITES = tuple(PG_TABLES.values())
# The census of the Postgres tables that can hold memory content: what a saga
# must leave at zero in its scope, and the step that owns each.
PG_CENSUS: dict[str, str] = {
    "pg:loom.memory_current": "pg_memory.delete",
    "pg:loom.memory_revisions": "pg_memory.delete",
    "pg:loom.memory_journal": "pg_memory.delete",
    "pg:loom.memory_vector_stage": "pg_memory.delete",
    "pg:loom.memory_redactions": "pg_memory.delete",
    # A revision's markers, and in a namespace scope a direct write's (`pg_residue`).
    "pg:loom.memory_unconfirmed": "pg_memory.delete",
    "pg:loom.idempotency": "idempotency.delete",
    "pg:loom.knowledge_heads": "pg_knowledge.delete",
    "pg:loom.knowledge_deliveries": "pg_knowledge.delete",
    "pg:loom.knowledge_jobs": "pg_knowledge.delete",
    "pg:loom.knowledge_uploads": "pg_knowledge.delete",
    "pg:loom.mcp_worker_enrollment_challenges": "pg_knowledge.delete",
    "pg:loom.mcp_worker_accounts": "pg_knowledge.delete",
    "pg:loom.mcp_worker_approvals": "pg_knowledge.delete",
    "pg:loom.mcp_worker_source_readers": "pg_knowledge.delete",
    "pg:loom.knowledge_datasets": "pg_knowledge.delete",
    # A job's payload may hold memory content: counted through the namespace it acts in,
    # job_memories and job_users (`jobs.NAMESPACE_RESIDUE`, `jobs.USER_RESIDUE`). An
    # instance transfer's job is under no org and acts in no namespace: the step
    # `instance_transfers.drop` deletes it, found and counted through
    # `loom.instance_transfer_orgs` as a ledger transfer is.
    "pg:loom.jobs": "pg_cell_jobs.delete",
    # A user scope counts the user's supporter rows and the curator drafts whose report is
    # gone (a candidate has no user column).
    "pg:loom.learning_candidates": "pg_learnings.delete",
    "pg:loom.learning_supporters": "pg_learnings.delete",
    # Briefs, notes and outcomes quote code and issue text: a namespace's tasks, and a
    # user's reminder tasks, whose brief names the accounts that should act, and questions
    # addressed to them or posted by their token. Counted below, since a task has no user
    # column.
    "pg:loom.tasks": "pg_tasks.delete",
    # A task event's note and reason quote what its caller wrote. An event names user '-'
    # (an ordinary task write sets no user), so a user scope holds none.
    "pg:loom.task_outbox": "pg_task_outbox.delete",
    **{f"pg:{table}": "pg_suites.delete" for table in _PG_SUITES},
    # A thread's title, metadata and run: by namespace, user and session. Its publish
    # jobs are counted with `loom.jobs` in a namespace's and a user's scope.
    "pg:loom.conversation_threads": "pg_threads.delete",
    # A user scope counts the definitions the user wrote (`_BY_ACTOR`), as the step
    # rewrites their actor and keeps them.
    "pg:loom.knowledge_schema_checks": "pg_schema_checks.erase",
    "pg:loom.working_memory": "pg_working_memory.delete",
    # An original's catalog row has no user column, as loom.document_blobs has none: a
    # user scope counts only their upload records.
    f"pg:{_CATALOG}": "pg_document_catalog.delete",
    f"pg:{_UPLOADERS}": "pg_document_catalog.delete",
    # A message's saved state and its saver, by namespace, session, saver and releaser.
    "pg:loom.conversation_states": "pg_conversation_states.delete",
}
# Substrates of PG_CENSUS a user scope holds no row of, so counts only in a namespace's.
PG_NAMESPACE_ONLY = frozenset(
    "pg:" + t for t in (*_PG_WORKER_METADATA, *_PG_SUITES, "loom.task_outbox", _CATALOG)
)
# The substrates of PG_CENSUS a session scope counts: its thread head, its message heads
# and its extraction jobs, since its other rows are ClickHouse's under either authority,
# and its projection_repair jobs are the user and namespace scopes' (`_FENCE_SESSION`).
PG_SESSION = frozenset(
    {"pg:loom.conversation_threads", "pg:loom.conversation_states", "pg:loom.jobs"}
)


def pg_census(scope_type: str) -> dict[str, str]:
    """PG_CENSUS's substrates a scope counts: a user scope leaves out PG_NAMESPACE_ONLY,
    and a session scope counts PG_SESSION alone."""
    if scope_type == "namespace":
        return PG_CENSUS
    if scope_type == "session":
        return {t: step for t, step in PG_CENSUS.items() if t in PG_SESSION}
    return {t: step for t, step in PG_CENSUS.items() if t not in PG_NAMESPACE_ONLY}


# The Postgres tables that hold none, with the reason.
PG_NO_MEMORY_CONTENT: dict[str, str] = {
    "loom.memory_refusals": "durable consent fingerprints, no removed plaintext; survives erasure",
    "loom.authority": "the deployment's recorded authority and epoch; no tenant data.",
    "loom.authority_mover_scopes": (
        "each scope's fingerprint at its last pre-copy (counts and hashes, no content); "
        "truncated at the authority switch."
    ),
    "loom.authority_mover_copy": "the id of the pre-copy this Postgres holds; no tenant data.",
    "loom.cell_first": "whether this cell is the deployment's first, and its name; no tenant data.",
    "loom.tenancy_mode": "the cell's tenancy mode (recording or enforced); no tenant data.",
    "loom.cell_probe": "a nonce `loom cell prepare` writes and deletes; no tenant data.",
    "loom.auth_attempts": (
        "counts of sign-in, sign-up and exchange attempts by kind, keyed HMACs of identifiers "
        "and client addresses, and 10-second buckets; swept after a day at most."
    ),
    "loom.auth_attempt_slots": (
        "per attempt kind, how many new keys each of its last 16 slots admitted; no keys "
        "and no tenant data."
    ),
    "loom.oauth_signin_state": (
        "sign-in state keyed by a digest (codes, device grants, sessions' current tokens), "
        "including optional verified sign-in email metadata; swept past its expiry, no "
        "memory content."
    ),
    "loom.signing_keys": (
        "token signing keys sealed with the root secret, and the root secret's own record; "
        "no tenant data."
    ),
    "loom.tenancy": (
        "the orgs this cell holds, by name and since when; no memory content, and kept "
        "after an erasure so an org's name never comes free for another cell."
    ),
    "loom.cell_self": (
        "the configuration fingerprints the directory accepted for this cell (hosts, "
        "issuers, org patterns, store ids); no tenant data."
    ),
    "loom.orgs": (
        "the cell's replica of each org's row in the router's org directory (state, display "
        "name, origin, version, the owner claim's hash and times); no memory content; only "
        "the cell's org directory sync worker writes it. Move class: fenced."
    ),
    "loom.org_admins": (
        "auth plane: the account subjects a redeemed owner claim made org admins of an org, "
        "and when each was granted or revoked; no memory content. A revoked row is kept, as "
        "a revoked grant is, and no erasure deletes a row: org.update remove_org_admin "
        "revokes one. Move class: fenced."
    ),
    "loom.org_oidc_connections": (
        "auth plane: an org's own OIDC sign-in connections (issuer, client id, the sealed "
        "client secret, email domains, roles, admin group), which the org's admin writes "
        "with org.sso.set; no memory content; deleted with the org. Move class: fenced."
    ),
    "loom.org_token_issuers": (
        "auth plane: an org's own end-user token issuers (issuer, the URL of its keys, "
        "audiences), which the org's admin writes with org.issuers.set; no memory content; "
        "deleted with the org. Move class: fenced."
    ),
    "loom.org_usage_counts": (
        "each org's counts of live memory heads and live sources, sharded, and when the org "
        "was last recounted; no memory content. An erasure's own deletes lower the counts."
    ),
    "loom.org_deletions": (
        "the org_delete job's record of each org it erases: its step, its place in each "
        "step, the time its stop wait started and the org's final usage sums; no memory "
        "content, kept after the org is deleted. Move class: fenced."
    ),
    "loom.org_sync_state": (
        "the org directory sync worker's place in the router's feed; no tenant data. Move "
        "class: the cell's."
    ),
    "loom.org_registry_state": (
        "when this cell's org registry became required and was backfilled; no tenant data. "
        "Move class: the cell's."
    ),
    "loom.cell_readers": (
        "each process's last read of the cell state and the org change it had applied; "
        "no tenant data; swept a day after the process stops reading."
    ),
    "loom.scope_generations": "a counter per (org, scope); no content.",
    "loom.cache_generations": (
        "a change counter per (org, kind) the process caches listen for; an org, a kind and "
        "a number, no content."
    ),
    "loom.mirror_deliveries": (
        "what ClickHouse is owed of the security mirrors: an org, a table name, the owed "
        "row's key values, lease times and a bounded error text; no content. Deleted once "
        "the row lands, and with the org."
    ),
    "loom.graph_inflight": (
        "a random token and a start time per graph projection in flight; no content; "
        "deleted at the projection's end, or by the namespace's next begin once stale."
    ),
    "loom.graph_writes": "a graph-write counter and its last time per namespace; no content.",
    "loom.leases": "a lease's name, holder, nonce, fencing token and times; no content.",
    "loom.cell_heartbeats": (
        "each running process's cell, tenancy mode and configuration fingerprint, by instance "
        "id; no tenant data, and the leader deletes a row an hour past its last beat."
    ),
    "loom.budget_warning_claims": (
        "the event id and UTC day of each budget warning sent; no content; a claim deletes "
        "its org's rows from before the previous day, and the org's go with it."
    ),
    "loom.org_scan_slots": (
        "an org's search scan slots and the cell's pool: a holder token, the org holding a "
        "pool row and a time per slot; no content. The org's own rows are deleted with it; "
        "a pool row names its last holder until another claim takes it."
    ),
    "loom.knowledge_mirror_latch": (
        "one deployment-wide row: when the knowledge mirror latch was set and when a boot "
        "copied the KeeperMap latch; no tenant identity or content, so no tenant erasure "
        "lifts it."
    ),
    "loom.suites_backfill": (
        "when the boot's copy of the ClickHouse suite rows ended, or the copy in progress "
        "with the last (org, namespace) it copied; no content."
    ),
    "loom.mode_step_passes": (
        "a one-time step's name and when it passed; while it runs, the last key its copy "
        "committed, which may name a user, cleared when it passes, and no saga runs until "
        "then; no content."
    ),
    "loom.suite_sends": (
        "a random token and a deadline per row; no content, and no build writes it."
    ),
    "loom.summary_deliveries": (
        "a user id, a random token and a lease end per verified digest send in flight; no "
        "content. Deleted by its sender once the insert landed, or past its lease and the "
        "insert bound by the namespace's next send; an erasure waits its lease out."
    ),
    "loom.chunk_vector_state": (
        "the state of a namespace's document vector index and of its postings: names, a "
        "method or state word, counters, version ids, and a cursor and sampled keys that "
        "copy a `loom.chunks` key; no chunk text and no vector; deleted with its org."
    ),
    "loom.erased_messages": (
        "the message keys a user erasure took from the conversation heads, with its ledger "
        "row; ids only, deleted with that row (ON DELETE CASCADE)."
    ),
    "loom.conversation_marks": (
        "when a conversation-state publication last landed in a namespace; no content."
    ),
    "loom.threads_backfill": (
        "how far the copy of the ClickHouse thread rows has gone: when it ended, or the "
        "walk in progress with the last (org, namespace, thread_id) it copied; no content."
    ),
    "loom.content_deliveries": (
        "a random token and a lease end per (org, namespace) of a content send in flight; "
        "no content. Deleted by its sender once its send answered, or past its lease and "
        "the insert bound by the retention sweep; an erasure waits for its rows."
    ),
    "loom.memory_usage_counters": (
        "the usage fold's counts and last recall time per (org, namespace, memory_id); no "
        "content; deleted by erasure (`_erase_once`) and, when a racing fold adds one "
        "back, by the sweep of the id's deletion evidence."
    ),
    "loom.memory_deliveries": (
        "which targets a revision still owes, by (org, namespace, seq), and the commit time "
        "naming its journal row; deleted with its revision (`_erase_page`)."
    ),
    "loom.memory_journal_floor": (
        "per namespace, the highest seq and newest commit time of a dropped journal "
        "partition; no content; erasure deletes none."
    ),
    "loom.content_keys": (
        "the key a memory's sealed rows are encrypted under, per (org, namespace, memory_id); "
        "no content; deleted with the last row of its memory (`_erase_page`) and with the org."
    ),
    "loom.pg_migrations": "the migration ledger; no tenant data.",
    "loom.idempotency_fences": (
        "when an erasure last removed an org's replay answers, the census's bound; no content."
    ),
    "loom.erased_memories": (
        "deletion evidence: the namespace and id of each erased memory, when, and when "
        "its publishers are quiet; no content; swept after LOOM_PG_ERASURE_EVIDENCE_HOURS."
    ),
    "loom.speaker_erasure_items": (
        "a speaker erasure's write-ahead lists (addresses, decision keys), which a restore's "
        "replay reads; deleted with its loom.erasure_ledger row."
    ),
    "loom.erasure_ledger": (
        "the erasures requested of the deployment (the scope each matched, no content), "
        "which a restore runs again; swept after LOOM_ERASURE_LEDGER_DAYS once completed, "
        "an unfinished one after 90 days."
    ),
    "loom.erased_documents": (
        "deletion evidence: the namespace and doc_id of each version of an erased knowledge "
        "document, when, and when its publishers are quiet; no content; swept after "
        "LOOM_PG_ERASURE_EVIDENCE_HOURS."
    ),
    "loom.audit_outbox": (
        "audit rows on their way to loom.audit_log, which outlives an erasure: keys and "
        "ids, never values; deleted once published, or parked with their last_error."
    ),
    "loom.job_users": (
        "the users whose content a job's payload carries, by id; no content; deleted with "
        "its job (ON DELETE CASCADE) or by the erasure that scrubs the user's part "
        "(`pg_cell_jobs.delete`)."
    ),
    "loom.run_claims": (
        "the run ids a `run.begin` claimed and the user and session of each, until its run "
        "row is written; no run text. Deleted by the namespace's or the user's erasure "
        "(`pg_run_claims.delete`) and with the org."
    ),
    "loom.job_memories": (
        "the memories whose content a job's payload carries, by namespace, id and user; no "
        "content; deleted with its job (ON DELETE CASCADE) or by the namespace's or the "
        "user's erasure that scrubs them (`pg_cell_jobs.delete`)."
    ),
    "loom.cursors": (
        "a document source's sync state: stamps, statuses, counters, upstream ids and "
        "addresses, revisions and reason codes, the boot copy's record under org '', "
        "under org '' the originals sweep's bytes walk position (an org, a namespace and "
        "an original's sha256, no bytes) and its namespace walk position (an org and a "
        "namespace), and the sweep's position in a namespace (an original's sha256); no "
        "memory or document content; deleted by the namespace erasure "
        "(`pg_knowledge.delete`, the positions `pg_document_catalog.delete`) and with the "
        "org."
    ),
    "loom.cursor_entries": (
        "the entries of a loom.cursors row's maps keyed by document (upstream addresses, "
        "revisions, tries, reason codes); no memory or document content; deleted with its "
        "row by the namespace erasure (`pg_knowledge.delete`) and with the org."
    ),
    "loom.task_counts": (
        "the count of tasks per (inbox, namespace, status, blocked_on) and shard; no "
        "content. The namespace's erasure deletes its rows (`pg_tasks.delete`), and the org's "
        "go with it, after its tasks."
    ),
    "loom.job_part_hashes": (
        "the hash and size of each part an upload job recorded, and the put that stored it "
        "in the document bucket; no content, the bytes are objects in the bucket or rows of "
        "loom.code_scip_parts; deleted with its job (ON DELETE CASCADE), which "
        "`pg_cell_jobs.delete` deletes with the namespace's jobs."
    ),
}


# The Postgres tables a namespace's memory, knowledge documents, ingestion jobs, uploads,
# datasets, source worker metadata, schema checks, originals' catalog and upload records,
# jobs, learnings queue, thread heads or working-memory blocks live in, which the in-use
# check reads. A redaction's row is not among them: it would hold the namespace in use for
# the journal's horizon after its last memory went. The journal is: a namespace whose
# memories all left their heads holds its revisions there alone, and a read of it plans and
# locks every hourly partition (storage-authority.md, "The journal and the vector stage").
PG_IN_USE_TABLES = (
    "loom.memory_current",
    "loom.memory_journal",
    "loom.memory_revisions",
    "loom.memory_vector_stage",
    "loom.knowledge_heads",
    "loom.knowledge_deliveries",
    "loom.knowledge_jobs",
    "loom.knowledge_uploads",
    *_PG_WORKER_METADATA,
    "loom.knowledge_datasets",
    *_PG_SUITES,
    "loom.knowledge_schema_checks",
    _CATALOG,
    _UPLOADERS,
    "loom.jobs",
    "loom.learning_candidates",
    "loom.learning_supporters",
    "loom.conversation_threads",
    "loom.tasks",
    "loom.working_memory",
)

# The PG_CENSUS tables whose rows a user step finds by who wrote them, not by `user_id`
# (a schema check's is '-'), with the column that holds the user's label actor
# (`predicates.label_actors`).
_BY_ACTOR = {"loom.knowledge_schema_checks": "actor"}
# The steps that own them, which need the user's spellings to count a user's rows.
BY_ACTOR_STEPS = frozenset(PG_CENSUS["pg:" + table] for table in _BY_ACTOR)


def _label_actors(spellings: Sequence[str]) -> list[str]:
    return [a for a in label_actors(spellings) if not pg.unstorable(a)]


async def pg_holds_namespace(org: str, namespace: str) -> bool:
    """Whether the Postgres authority holds a memory head, revision or staged vectors, a
    knowledge document head or delivery, an ingestion job, an upload, a dataset catalog row,
    a source worker enrollment challenge, approval, account or reader row, a schema-check
    definition, an original's catalog row or upload record, a job, a learning candidate or
    supporter, a task, a conversation thread head, or a working-memory block of (org,
    namespace): one committed but not yet delivered to ClickHouse is in no census table
    there, and a block is in none."""
    if not pg.enabled() or pg.unstorable(org) or pg.unstorable(namespace):
        return False
    branches = [f"SELECT 1 FROM {t} WHERE org = $1 AND namespace = $2" for t in PG_IN_USE_TABLES]
    row = await pg.fetchrow(" UNION ALL ".join(branches) + " LIMIT 1", org, namespace)
    return row is not None


# The Postgres tables an erasure keeps a held document's rows in.
_PG_HELD_TABLES = frozenset({*_PG_DOCUMENT_TABLES, "loom.knowledge_datasets"})
# The tables of originals, which a held namespace keeps but for those only erasable
# documents name (`_pg_blob_filter`): their rows in a held namespace are not counted, and
# its erasable originals are left to the step.
_PG_HELD_BLOB_TABLES = frozenset({_CATALOG, _UPLOADERS})


def _not_held(first: int) -> str:
    return (
        f" AND NOT ((namespace, source_uri) IN (SELECT * FROM unnest(${first}::text[],"
        f" ${first + 1}::text[])))"
    )


# The substrates `pg_residue` counts apart from the in-use tables.
_COUNTED_APART = frozenset({"loom.jobs", "loom.conversation_threads", "loom.tasks"})
# A scope's thread heads. A count runs under the scope's thread locks held exclusive (the
# namespaces', or the user's): a titler write in flight holds its namespace's and its head's
# user's shared, so it commits before the count reads and its head is counted.
_THREAD_COUNT = "SELECT count(*) FROM loom.conversation_threads WHERE org = $1 AND {pred}"
# A user's message heads: a released head names its user only as its releaser.
_STATES_OF_USER = "(user_id = $2 OR released_by = $2)"


async def _session_threads(org: str, scope_value: str) -> int:
    """The session's thread head, counted under its namespace's thread lock."""
    session = parse_session_scope(scope_value)
    namespace, thread_id = session.namespace, session.session_id
    if pg.unstorable((org, namespace, thread_id)):
        return 0  # no row holds what Postgres cannot store
    # Its own connection, with no statement timeout: the lock waits for a title in flight.
    async with pg.dedicated(session_class="long") as conn, conn.transaction():
        await pg.lock_threads(conn, org, [namespace], exclusive=True)
        n = await conn.fetchval(
            _THREAD_COUNT.format(pred="namespace = $2 AND thread_id = $3"),
            org,
            namespace,
            thread_id,
        )
    return int(n or 0)


async def _session_jobs(org: str, scope_value: str) -> int:
    """The session's extraction jobs."""
    session = parse_session_scope(scope_value)
    named = (org, session.namespace, session.session_id)
    if pg.unstorable(named):
        return 0  # no row holds what Postgres cannot store
    return int(await pg.fetchval(_SESSION_RESIDUE, *named) or 0)


async def _scope_threads(conn: Any, org: str, scope_type: str, pred: str, arg: Any) -> int:
    """The scope's thread heads, counted under their thread locks."""
    async with conn.transaction():
        if scope_type == "namespace":
            await pg.lock_threads(conn, org, arg, exclusive=True)
        else:
            await pg.lock_thread_user(conn, org, arg, exclusive=True)
        n = await conn.fetchval(_THREAD_COUNT.format(pred=pred), org, arg)
    return int(n or 0)


async def _session_states(org: str, scope_value: str) -> int:
    """The session's message heads."""
    session = parse_session_scope(scope_value)
    if pg.unstorable((org, session.namespace, session.session_id)):
        return 0  # no row holds what Postgres cannot store
    n = await pg.fetchval(
        "SELECT count(*) FROM loom.conversation_states WHERE org = $1 AND namespace = $2 "
        "AND thread_id = $3",
        org,
        session.namespace,
        session.session_id,
    )
    return int(n or 0)


async def pg_residue(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    *,
    spellings: Sequence[str] = (),
    held_documents: Sequence[tuple[str, str]] = (),
    held_namespaces: Sequence[str] = (),
) -> dict[str, int]:
    """Rows still in scope per Postgres substrate; no substrate without the Postgres
    authority. A user's document heads and owed rows include those of any writer that
    name the user (`spellings`, lower-cased) as their publisher, protector or
    hidden-passage reviewer (`PERSON_COLUMNS`), and its tasks are the reminders whose
    brief names one of them and the questions addressed to one of them or posted by their
    token (the user id alone when there are none), as `pg_tasks.delete` matches them. The
    rows of `held_documents`, which a legal hold keeps, are not residue, nor are the
    originals' rows of `held_namespaces`. A session scope counts its thread head, its
    message heads and its extraction jobs (`PG_SESSION`)."""
    if not pg.enabled():
        return {}
    if scope_type == "session":
        return {
            "pg:loom.conversation_threads": await _session_threads(org, str(scope_value)),
            "pg:loom.conversation_states": await _session_states(org, str(scope_value)),
            "pg:loom.jobs": await _session_jobs(org, str(scope_value)),
        }
    census = pg_census(scope_type)
    out = dict.fromkeys(census, 0)
    arg: Any
    if scope_type == "namespace":
        pred, arg = "namespace = ANY($2::text[])", _storable(scope_value)
        held = bool(arg)
    else:
        pred, arg = "user_id = $2", scope_value
        held = not pg.unstorable(scope_value)
    if pg.unstorable(org) or (scope_type == "namespace" and not held):
        return out  # no row holds what Postgres cannot store
    # Its own connection, with no statement timeout: the evidence of a large erasure
    # takes as long to count back as the erasure took to write.
    # A memory the erasure removed under another identity (a user's consolidated
    # dependents) cannot come back while its evidence is kept: a commit of the id into its
    # namespace is refused (`pg_memory.MemoryErased`), so the scope's own rows are the
    # residue.
    names = [s for s in spellings if not pg.unstorable(s)]
    async with pg.dedicated(session_class="long") as conn:
        if scope_type != "namespace":
            # A candidate has no user column: a user scope counts the org's curator drafts
            # whose report is gone, whatever the user id, as the user's step takes them.
            out["pg:loom.learning_candidates"] = sum(
                [len(page) async for page in _orphan_drafts(conn, org)]
            )
        if not held:
            return out
        # The redactions' rows count though they hold no namespace in use. A job, a task
        # and a thread head (under its locks) are counted by their own statements below,
        # and a user scope's candidates above.
        skip = (
            _COUNTED_APART
            if scope_type == "namespace"
            else _COUNTED_APART | {"loom.learning_candidates"}
        )
        for table in (*PG_IN_USE_TABLES, "loom.memory_redactions"):
            if "pg:" + table not in census or table in skip:
                continue
            kept = held_documents if table in _PG_HELD_TABLES else ()
            pairs: list[Any] = [[ns for ns, _ in kept], [uri for _, uri in kept]] if kept else []
            if table in _PG_HELD_BLOB_TABLES and held_namespaces:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1 AND {pred}"
                    " AND NOT (namespace = ANY($3::text[]))",
                    org,
                    arg,
                    list(held_namespaces),
                )
            elif scope_type != "namespace" and table in _BY_ACTOR:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1 AND {_BY_ACTOR[table]} = ANY($2)",
                    org,
                    _label_actors(names),
                )
            elif scope_type != "namespace" and table in _PG_DOCUMENT_TABLES:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1"
                    f" AND ({pred} OR {_pg_document_person('$3')})"
                    + (_not_held(4) if kept else ""),
                    org,
                    arg,
                    names,
                    *pairs,
                )
            else:
                in_scope = await conn.fetchval(
                    f"SELECT count(*) FROM {table} WHERE org = $1 AND {pred}"
                    + (_not_held(3) if kept else ""),
                    org,
                    arg,
                    *pairs,
                )
            out["pg:" + table] = int(in_scope or 0)
        # The markers of a revision, and in a namespace scope a direct write's too. In a
        # user's scope a direct write's marker stands for an insert other users' rows
        # share: the sweep deletes it once every replica answers the same for it.
        of_revision = "" if scope_type == "namespace" else " AND seq IS NOT NULL"
        marked = await conn.fetchval(
            f"SELECT count(*) FROM loom.memory_unconfirmed WHERE org = $1 AND {pred}" + of_revision,
            org,
            arg,
        )
        out["pg:loom.memory_unconfirmed"] = int(marked or 0)
        jobs_residue = jobs.NAMESPACE_RESIDUE if scope_type == "namespace" else jobs.USER_RESIDUE
        out["pg:loom.jobs"] = int(await conn.fetchval(jobs_residue, org, arg) or 0)
        out["pg:loom.conversation_threads"] = await _scope_threads(conn, org, scope_type, pred, arg)
        states_pred = pred if scope_type == "namespace" else _STATES_OF_USER
        out["pg:loom.conversation_states"] = int(
            await conn.fetchval(
                f"SELECT count(*) FROM loom.conversation_states WHERE org = $1 AND {states_pred}",
                org,
                arg,
            )
            or 0
        )
        if scope_type == "namespace":
            tasks = await conn.fetchval(
                "SELECT count(*) FROM loom.tasks WHERE org = $1 AND namespace = ANY($2::text[])",
                org,
                arg,
            )
            out["pg:loom.task_outbox"] = int(
                await conn.fetchval(
                    "SELECT count(*) FROM loom.task_outbox "
                    "WHERE org = $1 AND namespace = ANY($2::text[])",
                    org,
                    arg,
                )
                or 0
            )
        else:
            tasks = len(await _person_tasks(conn, org, names or [str(scope_value).lower()]))
        out["pg:loom.tasks"] = int(tasks or 0)
        out["pg:loom.idempotency"] = int(
            await conn.fetchval(
                # Answers claimed before the step last ran (a takeover restarts
                # `created_at`); every answer when it never ran.
                "SELECT count(*) FROM loom.idempotency WHERE org = $1 AND state <> 'running' "
                "AND created_at <= COALESCE("
                "(SELECT fenced_at FROM loom.idempotency_fences WHERE org = $1), 'infinity')",
                org,
            )
            or 0
        )
    return out


# Each PG_CENSUS table a write lands in, with the column that dates the write; the jobs
# count by their enqueue (`jobs.NAMESPACE_ENQUEUED_AFTER`). Every other table the steps
# delete is written with one of these, or holds nothing a writer would miss (a redaction, an
# unconfirmed marker). Approvals keep no write time (the failover runbook in
# docs/operations/backup-and-recovery.md). A commit writes the journal; the revisions hold
# what an older build or the authority mover wrote. A candidate dates from its proposal or
# its decision, whichever is later.
_WRITE_TIMES = {
    "loom.memory_journal": "committed_at",
    "loom.memory_revisions": "committed_at",
    "loom.knowledge_heads": "committed_at",
    "loom.knowledge_jobs": "created_at",
    "loom.knowledge_uploads": "created_at",
    "loom.knowledge_datasets": "to_timestamp(version / 1e9)",  # the writer's time_ns
    "loom.mcp_worker_enrollment_challenges": "to_timestamp(issued_at)",
    "loom.mcp_worker_accounts": "updated_at",
    "loom.mcp_worker_source_readers": "updated_at",
    "loom.suite_revisions": "written_at",
    "loom.suite_result_sets": "recorded_at",
    "loom.suite_drafts": "drafted_at",
    "loom.learning_candidates": "greatest(proposed_at, decided_at)",
    "loom.learning_supporters": "created_at",
    "loom.knowledge_schema_checks": "at",
    "loom.working_memory": "updated_at",
    _CATALOG: "written_at",
    _UPLOADERS: "created_at",
    "loom.conversation_threads": _THREAD_WRITTEN,
    "loom.conversation_states": "to_timestamp(version / 1e6)",  # the commit's microseconds
}
# A journal row a drop's carry-forward (a late delivery's among them) or `loom migrate`
# copied is stamped with the copy's now(). A revision with a row dated by the cut, in the
# journal or in the revisions, was committed by then and is not counted. Once the journal
# drops the partition of a revision's commit hour, a copy taken after the cut is its only
# row, and it counts.
_NOT_A_COPY = (
    " AND NOT EXISTS (SELECT 1 FROM loom.memory_journal o WHERE o.org = $1 "
    "AND (o.namespace, o.seq) = (t.namespace, t.seq) AND o.committed_at <= $3)"
    " AND NOT EXISTS (SELECT 1 FROM loom.memory_revisions r WHERE r.org = $1 "
    "AND (r.namespace, r.seq) = (t.namespace, t.seq) AND r.committed_at <= $3)"
)


async def pg_written_after(
    org: str,
    scope_type: str,
    scope_value: str | Sequence[str],
    after: datetime,
    steps: set[str],
    *,
    spellings: Sequence[str] = (),
) -> int | None:
    """The rows of a user (`user_id`) or of namespaces (`namespace`) written after `after`
    that `steps` delete (`_WRITE_TIMES`, and the jobs enqueued since): what running them
    again would delete that was written then. A user's learnings step also takes the org's
    curator drafts whose report is gone, whatever the user id, so those proposed or decided
    since count too. A user's `spellings` find the rows of a table the user step reaches by
    who wrote them (`_BY_ACTOR`). None when the memory steps run and the journal, the only
    dated record of a memory write, dropped a row committed after `after`: in one of the
    namespaces, or in any namespace of the org for a user."""
    arg: Any
    if scope_type == "namespace":
        pred, arg = "namespace = ANY($2::text[])", _storable(scope_value)
        held = bool(arg)
    else:
        pred, arg = "user_id = $2", scope_value
        held = not pg.unstorable(scope_value)
    census = pg_census(scope_type)
    of_scope = {} if scope_type == "namespace" else {"loom.conversation_states": _STATES_OF_USER}
    # A candidate has no user column: a user scope counts its curator drafts below.
    skip = set() if scope_type == "namespace" else {"loom.learning_candidates"}
    counted, by_actor = [], []
    for table, at in _WRITE_TIMES.items():
        if census.get(f"pg:{table}") not in steps or table in skip:
            continue
        if scope_type != "namespace" and table in _BY_ACTOR:
            by_actor.append(
                f"(SELECT count(*) FROM {table} WHERE org = $1"
                f" AND {_BY_ACTOR[table]} = ANY($3::text[]) AND {at} > $2)"
            )
        else:
            counted.append(
                f"(SELECT count(*) FROM {table} t WHERE org = $1 AND {of_scope.get(table, pred)}"
                f" AND {at} > $3" + (_NOT_A_COPY if table == "loom.memory_journal" else "") + ")"
            )
    if "pg_cell_jobs.delete" in steps:
        enqueued = (
            jobs.NAMESPACE_ENQUEUED_AFTER if scope_type == "namespace" else jobs.USER_ENQUEUED_AFTER
        )
        counted.append(f"({enqueued})")
    if not held:
        counted = []  # no row holds what Postgres cannot store
    drafts = scope_type != "namespace" and "pg_learnings.delete" in steps
    if pg.unstorable(org) or not (counted or by_actor or drafts):
        return 0
    counts = " + ".join(counted)
    if counted and census.get("pg:loom.memory_journal") in steps:
        # A drop raises the floor of each namespace it took rows of to their newest commit
        # time (`pg_journal._raise_floor`); the floor keeps no user.
        floor = "org = $1 AND through_committed_at > $3"
        if scope_type == "namespace":
            floor += f" AND {pred}"
        counts = (
            f"CASE WHEN EXISTS (SELECT 1 FROM loom.memory_journal_floor WHERE {floor}) "
            f"THEN NULL ELSE {counts} END"
        )
    # Its own connection, with no statement timeout: it reads every row of the scope, as the
    # steps it stands in for would. The rows counted by who wrote them bind no user_id, so
    # they are a statement of their own.
    total = 0
    async with pg.dedicated(session_class="long") as conn:
        if counted:
            count = await conn.fetchval(f"SELECT {counts}", org, arg, after)
            if count is None:
                return None
            total += int(count)
        if by_actor:
            actors = _label_actors(spellings)
            total += int(
                await conn.fetchval(f"SELECT {' + '.join(by_actor)}", org, after, actors) or 0
            )
        if drafts:
            total += sum([len(page) async for page in _orphan_drafts(conn, org, after)])
    return total


async def pg_session_written_after(
    org: str, namespace: str, session_id: str, after: datetime, steps: set[str]
) -> int:
    """The session's rows written after `after` that `steps`, run again, would delete: its
    extraction jobs enqueued since, and its thread and message heads written since."""
    named = (org, namespace, session_id)
    if pg.unstorable(named):
        return 0  # no row holds what Postgres cannot store
    counted = [f"({sql})" for step, sql in _SESSION_WRITES.items() if step in steps]
    if not counted:
        return 0
    return int(await pg.fetchval("SELECT " + " + ".join(counted), *named, after) or 0)
