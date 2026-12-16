"""Repository for the BM25 document-frequency aggregates, `loom.chunk_term_freq`
(knowledge chunks), `loom.memory_term_freq` (memory excerpts) and
`loom.session_term_freq` (recorded conversation turns and kept evidence), and for the
spelling roll-up `loom.memory_spelling_freq` (memory excerpts).

The views that fold them only see INSERTs. Supersession (knowledge) and
tombstoning (memory) are ALTER UPDATEs the views never observe, so document
frequency accumulates the vocabulary of rows that are no longer live, and a
spelling stays counted for a row deleted or no longer served. A rebuild deletes
one namespace's aggregate rows and re-inserts them from the live rows with the
views' own SELECT (a knowledge chunk's terms are those of its context and its
text). `loom.memory_embeddings` is a ReplacingMergeTree: without FINAL an older,
untombstoned version of a tombstoned row still counts as live.

`backfill_sessions` fills `loom.session_term_freq` for the turns written before its views,
one (namespace, month) at a time, where the session_term_backfill migration is too large to
run at boot (`server.core.schema.prechecks.session_backfill_fits`).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from server.core import bm25, leases, pg
from server.core.ch import statement_timeout
from server.core.naming import is_reserved_name
from server.core.schema.prechecks import BACKFILLED
from server.knowledge.domain import turn_liveness
from server.knowledge.domain.live_chunks import live_chunk_sql
from server.memory.domain import spelling_rollup_sql

PLANES = ("knowledge", "memory", "sessions", "spelling")

# Per session corpus: its table, the time column its month is taken from, the key of a
# distinct turn and the turns counted, which `_live` narrows to the live ones. The views of
# schemas/migrations/*_session_lexical.sql and the session_term_backfill migration spell the
# same SELECT.
_SESSION_CORPORA = {
    "conversation": (
        "loom.conversations",
        "ts",
        "(thread_id, msg_id, toString(cityHash64(content)))",
        "role IN ('user', 'assistant') AND content != ''",
    ),
    "evidence": (
        "loom.memory_evidence",
        "observed_at",
        "(session_id, toString(role), toString(content_sha256))",
        "role IN ('user', 'assistant') AND source_type = 'message' AND content != ''",
    ),
}


# A frequent term's state is a 3 KiB sketch, one per (namespace, month, term): the bounds
# the session_term_backfill migration runs under keep the statement's memory small.
_SESSION_BOUNDS = (
    "max_threads = 4, max_bytes_before_external_group_by = 268435456, max_block_size = 8192, "
    "min_insert_block_size_rows = 8192, min_insert_block_size_bytes = 0"
)


# The projection's tombstones a month's rebuild reads: a head dates from its message's
# newest row, so those of the month's turns date from that month or later.
_MONTH_STATES = (
    "org = {org:String} AND namespace = {ns:String}"
    " AND ts >= makeDate(intDiv({month:UInt32}, 100), {month:UInt32} % 100, 1)"
)


def _live(corpus: str, *, heads: bool = False) -> str:
    """The live turns a session corpus counts. With `heads` (the conversations under the
    Postgres authority) the statement reads through `turn_liveness.gone_join`."""
    counted = _SESSION_CORPORA[corpus][3]
    if corpus == "evidence":
        return f"{counted} AND tombstoned_at IS NULL"
    if heads:
        return f"{counted} AND {turn_liveness.joined_live_sql()}"
    return f"{counted} AND {turn_liveness.stamp_sql()}"


def _session_insert(corpus: str, *, by_month: bool = False, heads: bool = False) -> str:
    """The INSERT of one session corpus's statistics for {org}/{ns}, or for its {month}.
    With `heads` (the conversations of a month, under the Postgres authority) the turns
    the projection tombstoned are left out through a join that spills to disk."""
    table, at, key, _ = _SESSION_CORPORA[corpus]
    live = _live(corpus, heads=heads)
    bounds = _SESSION_BOUNDS
    if heads:
        table += turn_liveness.gone_join(_MONTH_STATES)
        bounds += "".join(f", {k} = {v!r}" for k, v in turn_liveness.GONE_JOIN_SETTINGS.items())
    words = f"arrayFilter(t -> length(t) >= {bm25.MIN_TERM_LEN}, toks)"
    month = f" AND toYYYYMM({at}) = {{month:UInt32}}" if by_month else ""
    return f"""
        INSERT INTO loom.session_term_freq
            (org, namespace, corpus, term_hash, month, df_state, rows, dl_sum)
        SELECT org, namespace, '{corpus}', term_hash, month, uniqCombined64State(12)(k),
               toUInt64(countIf(term_hash = 0)), toUInt64(sumIf(dl, term_hash = 0))
        FROM (
            SELECT org, namespace, toYYYYMM({at}) AS month, {key} AS k,
                   splitByNonAlpha(lowerUTF8(content)) AS toks,
                   length({words}) AS dl,
                   arrayPushFront(arrayMap(t -> cityHash64(t), arrayDistinct({words})),
                                  toUInt64(0)) AS hashes
            FROM {table}
            WHERE org = {{org:String}} AND namespace = {{ns:String}} AND {live}{month}
        )
        ARRAY JOIN hashes AS term_hash
        GROUP BY org, namespace, month, term_hash
        SETTINGS {bounds}
        """


# The marker a filled namespace leaves; ('', '') marks every namespace filled.
_MARKER_SQL = f"""
    INSERT INTO loom.session_term_freq (org, namespace, corpus, term_hash, month, rows, dl_sum)
    SELECT {{org:String}}, {{ns:String}}, '{BACKFILLED}', 0, 0, 0, 0
    """

# Per plane: its aggregate table and the statements that refill a namespace of it.
_REBUILD_SQL: dict[str, tuple[str, tuple[str, ...]]] = {
    "knowledge": (
        "loom.chunk_term_freq",
        (
            """
        INSERT INTO loom.chunk_term_freq (org, namespace, term, df_state, df_added_at)
        SELECT org, namespace, term, uniqExactState((source_uri, chunk_idx)) AS df_state, now()
        FROM loom.chunks
        ARRAY JOIN """
            + bm25.terms_sql("concat(context, ' ', content)")
            + """ AS term
        WHERE org = {org:String} AND namespace = {ns:String}
          AND content != '' AND """
            + live_chunk_sql(namespace="ns")
            + """
        GROUP BY org, namespace, term
        """,
        ),
    ),
    "memory": (
        "loom.memory_term_freq",
        (
            """
        INSERT INTO loom.memory_term_freq (org, namespace, term, df_state, df_added_at)
        SELECT org, namespace, term,
               uniqExactState((toString(agent), user_id, session_id, toString(scope),
                               toString(embedding_model), memory_key)) AS df_state,
               now()
        FROM loom.memory_embeddings FINAL
        ARRAY JOIN """
            + bm25.terms_sql("content_excerpt")
            + """ AS term
        WHERE org = {org:String} AND namespace = {ns:String}
          AND embedding_dim > 0 AND tombstoned_at IS NULL
        GROUP BY org, namespace, term
        """,
        ),
    ),
    "sessions": (
        "loom.session_term_freq",
        (*(_session_insert(c) for c in _SESSION_CORPORA), _MARKER_SQL),
    ),
}


async def rebuild(
    ch: Any, *, org: str, namespace: str, planes: tuple[str, ...] = PLANES
) -> dict[str, int]:
    """Delete-then-reinsert the term-frequency aggregate of (org, namespace) for
    each plane from its live rows, the spelling plane under the namespace's rebuild
    claim (`spelling_rollup_sql.rebuild_claim`). Returns the aggregate rows deleted per
    plane. LeaseBusy when another rebuild keeps the claim past the wait."""
    if is_reserved_name(namespace):
        return dict.fromkeys(planes, 0)  # private candidates contribute no corpus statistics
    deleted: dict[str, int] = {}
    params = {"org": org, "ns": namespace}
    for plane in planes:
        if plane == "spelling":
            deleted[plane] = await _rebuild_spellings(ch, org, namespace)
            continue
        table, inserts = _REBUILD_SQL[plane]
        deleted[plane] = await _delete(ch, table, params)
        if plane == "sessions" and pg.enabled():
            await _rebuild_sessions_by_month(ch, params)
            continue
        for sql in inserts:
            await ch.execute(sql, params=params)
    return deleted


async def _rebuild_sessions_by_month(ch: Any, params: dict[str, str]) -> None:
    """The session plane's refill under the Postgres authority: the conversations month by
    month, each month's join reading the tombstones of that month on, then the evidence
    and the marker."""
    table, at, *_ = _SESSION_CORPORA["conversation"]
    months = await ch.query_all(
        f"SELECT DISTINCT toYYYYMM({at}) AS m FROM {table} "
        "WHERE org = {org:String} AND namespace = {ns:String} ORDER BY m",
        params=params,
    )
    for m in months:
        await ch.execute(
            _session_insert("conversation", by_month=True, heads=True),
            params={**params, "month": m["m"]},
        )
    await ch.execute(_session_insert("evidence"), params=params)
    await ch.execute(_MARKER_SQL, params=params)


async def backfill_sessions(ch: Any, *, progress: Callable[[str], None] = print) -> int:
    """Fill `loom.session_term_freq` for every namespace of both session tables, one
    (namespace, month) at a time, and mark each namespace filled; a namespace already
    marked is skipped, so a killed run resumes. Ends with the global marker the
    session_term_backfill migration reads. Without a DELETE, a namespace refilled after a
    kill adds the same turns to the same states, which leaves df and the corpus size as
    they were. Returns the namespaces found."""
    pairs: set[tuple[str, str]] = set()
    for table, *_ in _SESSION_CORPORA.values():
        rows = await ch.query_all(f"SELECT DISTINCT org, namespace FROM {table}")
        pairs.update((str(r["org"]), str(r["namespace"])) for r in rows)
    marked = await ch.query_all(
        "SELECT DISTINCT org, namespace FROM loom.session_term_freq WHERE corpus = {c:String}",
        params={"c": BACKFILLED},
    )
    done = {(str(r["org"]), str(r["namespace"])) for r in marked}
    for k, (org, ns) in enumerate(sorted(pairs), 1):
        if (org, ns) not in done:
            params: dict[str, Any] = {"org": org, "ns": ns}
            for corpus, (table, at, *_) in _SESSION_CORPORA.items():
                months = await ch.query_all(
                    f"SELECT DISTINCT toYYYYMM({at}) AS m FROM {table} "
                    "WHERE org = {org:String} AND namespace = {ns:String}",
                    params=params,
                )
                for m in months:
                    await ch.execute(
                        _session_insert(corpus, by_month=True), params={**params, "month": m["m"]}
                    )
            await ch.execute(_MARKER_SQL, params=params)
        progress(f"{k}/{len(pairs)} namespaces")
    await ch.execute(_MARKER_SQL, params={"org": "", "ns": ""})
    return len(pairs)


async def _rebuild_spellings(ch: Any, org: str, namespace: str) -> int:
    """Delete-then-refold the namespace's spelling counts under its claim, which a user
    erasure's rebuild also holds, one range of its keys a statement. The rows deleted."""
    async with leases.cluster_leases(
        [spelling_rollup_sql.rebuild_claim(org, namespace)],
        ttl_s=spelling_rollup_sql.CLAIM_TTL_S,
        wait_s=spelling_rollup_sql.CLAIM_WAIT_S,
        ch=ch,
    ):
        deleted = await _delete(ch, spelling_rollup_sql.TABLE, {"org": org, "ns": namespace})
        sample = await ch.query_all(
            spelling_rollup_sql.SAMPLE_SQL,
            params={"org": org, "ns": [namespace], "every": spelling_rollup_sql.SAMPLE_EVERY},
        )
        for sql, params in spelling_rollup_sql.fold_slices(org, [namespace], sample):
            with statement_timeout(spelling_rollup_sql.FOLD_TIMEOUT_S):
                await ch.execute(sql, params=params)
    return deleted


async def _delete(ch: Any, table: str, params: dict[str, str]) -> int:
    """Delete the namespace's rows of `table`; the rows deleted."""
    row = await ch.query_one(
        f"SELECT count() AS n FROM {table} "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        params=params,
    )
    n = int((row or {}).get("n") or 0)
    if n:
        await ch.execute(
            f"ALTER TABLE {table} DELETE "
            "WHERE org = {org:String} AND namespace = {ns:String} "
            "SETTINGS mutations_sync = 2",
            params=params,
        )
    return n
