"""Session search: past-session turns ranked by their words (BM25 over the whole turn), by
meaning (the conversation embeddings) or by both, fused by reciprocal rank. The turns come
from two sources: the recorded conversations, and the turns extraction keeps as evidence
(`memory.set_from_messages`), which a namespace keeps with recording off too. A session
found in both is served from its conversation alone. `conversation.search`,
`conversation.search_saved_messages` and the `conversations` section of `context.pack`
read turns through `search`.

A search waits on each step in turn:
1. the caller's reach in the namespaces searched;
2. the word statistics of the query's and the phrase's words over both sources, the
   narrowing, and the per-partition count of a source only when the statistics estimate
   more candidates than one statement scores;
3. the words ranking of each source and the meaning leg together; the meaning leg waits
   for the words when a phrase bounds it to the turns holding the phrase;
4. the evidence turns of sessions that have conversation rows left out, then fusion;
5. the page: at most two hits a session, the turn numbers and text, then the sensitivity
   check and the excerpts off the event loop, then titles and who said each turn;
6. on an empty page, the sentence that says why.
"""

from __future__ import annotations

import asyncio
import logging
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Literal, cast

from server.auth.context import current_auth
from server.auth.own_namespace import creator_owns
from server.core import bm25, pg, scan_slots
from server.core.ch import get_client
from server.embedding import get_embedder
from server.identity.domain.read_scope import ReadFilters
from server.knowledge.app import bm25 as bm25_app
from server.knowledge.app import state_publish, thread_heads
from server.knowledge.app.conversation_search import ConversationVectorQuery, vector_search
from server.knowledge.app.session_reach import session_reach, token_creators
from server.knowledge.domain.conversations import EMBEDDED_EXCERPT_CHARS
from server.knowledge.domain.session_reach import Reach
from server.knowledge.domain.session_refs import (
    MINE_NOTE,
    TOKEN_NOTE,
    Said,
    SessionHit,
    Source,
    by_label,
    cap_per_session,
    excerpt,
    phrase_pattern,
    rrf,
)
from server.knowledge.store import session_lexical
from server.knowledge.store.session_lexical import Scoring, TurnFilter
from server.memory.domain.sensitivity import HELD_MARGIN, without_high
from server.observability import degradations, metrics
from server.observability.otel import traced
from server.settings import settings

log = logging.getLogger(__name__)

# Candidate rows a ranking statement returns, at most.
MAX_WINDOW = 200  # not a setting: bounds the rows a page is built from
# A query token held by at most this share of turns is rare: a turn holding any rare token
# is a candidate. A query with no rare token needs a turn holding all its tokens.
RARE_SHARE = 0.2  # not a setting: the narrowing's shape

# The sentences an empty page gives, the first whose cause holds (`_empty_note`); the two
# about the caller's writer list are `MINE_NOTE` and `TOKEN_NOTE`.
SEMANTIC_NOTE = (
    "Search by meaning reads recorded conversations only; {ns} records none; "
    'try search_mode "lexical".'
)
NOTHING_KEPT_WORKER_OFF_NOTE = (
    "No past-session turns are kept for {ns} (the extraction worker is off and recording is off)."
)
NOTHING_KEPT_NOTE = "No past-session turns are kept for {ns} yet."
NO_MATCH_NOTE = "No past-session turn matched."


@dataclass(frozen=True)
class SessionQuery:
    org: str
    # The addressed namespace.
    namespace: str
    # "*" or "-" reads every agent's turns; any other value, that one agent's.
    agent: str
    # Every namespace searched, the addressed one first (`namespaces_to_search`).
    namespaces: list[str]
    query: str
    # An exact phrase every hit holds; None for none.
    phrase: str | None
    mode: Literal["hybrid", "semantic", "lexical"]
    order: Literal["relevance", "recent"]
    since: datetime | None
    until: datetime | None
    # Only the caller's own sessions, in every namespace.
    mine: bool
    thread_id: str | None
    role: str | None
    run_id: str | None
    user_id: str | None
    top_k: int
    # The words leg's weight in hybrid fusion; the meaning leg weighs 1.
    lexical_weight: float
    # The token's read ceiling (`request_scope`).
    scope: ReadFilters
    # Only the turns whose metadata names this repository id. The embeddings carry none,
    # so a search with it reads by words alone.
    repo: str | None = None
    # Every session but this one (the caller's current session, already in its context).
    exclude_thread: str | None = None
    # Where turns are read from: recorded conversations, kept evidence, or both.
    sources: tuple[Source, ...] = ("conversation", "evidence")
    # Only the turns a user saved through conversation.save_message (conversations only).
    saved_only: bool = False


@dataclass(frozen=True)
class SessionPage:
    # At most `top_k` turns, best first, each numbered, titled and labelled.
    hits: list[SessionHit]
    # More turns matched the words than one statement scores: only the newest months were.
    lexical_truncated: bool = False
    # Why the page is empty, in one sentence; '' when it has hits.
    empty_note: str = ""
    # The caller's writer list the page was read with (`my_writer_list`): whose sessions
    # the caller may delete (`conversations.deletable_sessions`).
    mine: tuple[str, ...] = ()


@dataclass(frozen=True)
class _WordsLeg:
    # Both sources' turns in one ranked list.
    hits: list[SessionHit]
    # The candidate cap left a source's older months out.
    truncated: bool
    # The word statistics read; None when none were read or the read failed.
    stats: bm25_app.SessionStats | None


_NO_WORDS = _WordsLeg(hits=[], truncated=False, stats=None)
_TABLES = {"conversation": session_lexical.CONVERSATIONS, "evidence": session_lexical.EVIDENCE}


def leg_window(top_k: int) -> int:
    """The turns each leg ranks for a page of `top_k`, with spares for the ones the page
    drops (deleted since, a session's third hit, or reading as high)."""
    return min(4 * top_k + HELD_MARGIN, MAX_WINDOW)


async def search(q: SessionQuery) -> SessionPage:
    # A conversation state written in one of the namespaces within the read-your-writes
    # window has its projection read sequentially.
    async with state_publish.conversation_reads(q.org, q.namespaces):
        return await _search(q)


async def _search(q: SessionQuery) -> SessionPage:
    # Under the Postgres authority every ClickHouse read of the search counts on one of the
    # org's scan slots, as a memory search's do.
    with traced("session_search", mode=q.mode), scan_slots.counting(q.org):
        reach = await session_reach(q.org, q.namespaces)
        everyone, mine_only = reach.split(mine=q.mine)
        if not everyone and not mine_only:
            return SessionPage(
                hits=[], empty_note=await _empty_note(q, reach, None), mine=reach.mine
            )
        window = leg_window(q.top_k)
        turns = _turn_filter(q, reach)
        reachable = [ns for ns in q.namespaces if ns in everyone or ns in mine_only]
        words_wanted = q.mode != "semantic" or q.phrase is not None
        meaning_wanted = (
            q.mode != "lexical"
            and bool(q.query.strip())
            and q.repo is None
            and "conversation" in q.sources
        )
        if meaning_wanted and q.phrase is not None:
            # The meaning leg reads only the recorded turns that hold the phrase, in their
            # namespace. In semantic mode the words leg only finds those turns, so it reads
            # the conversations alone: kept turns would take places in its window.
            words_q = replace(q, sources=("conversation",)) if q.mode == "semantic" else q
            words = await _words(words_q, turns, reach, window)
            keys: dict[str, list[tuple[str, str]]] = {}
            for h in words.hits:
                if h.source == "conversation":
                    keys.setdefault(h.namespace, []).append((h.session_id, h.msg_id))
            holding = [ns for ns in reachable if ns in keys]
            semantic = await _meaning(q, reach, holding, window, keys) if keys else []
        else:
            words, semantic = await asyncio.gather(
                _words(q, turns, reach, window) if words_wanted else _no_words(),
                _meaning(q, reach, reachable, window, None) if meaning_wanted else _no_turns(),
            )
        hits = await _page(q, reach, ranked=_fused(words.hits, semantic, q))
        metrics.record_session_hits(Counter((h.source, h.match) for h in hits))
        note = "" if hits else await _empty_note(q, reach, words.stats)
        return SessionPage(
            hits=hits, lexical_truncated=words.truncated, empty_note=note, mine=reach.mine
        )


def _turn_filter(q: SessionQuery, reach: Reach) -> TurnFilter:
    phrase = q.phrase or ""
    return TurnFilter(
        org=q.org,
        namespaces=q.namespaces,
        reach=reach,
        mine=q.mine,
        phrase_tokens=bm25.query_tokens(phrase, min_len=1),
        phrase_re=phrase_pattern(phrase),
        since=q.since,
        until=q.until,
        agent=None if q.agent in ("*", "-") else q.agent,
        thread_id=q.thread_id,
        exclude_thread=q.exclude_thread,
        role=q.role,
        run_id=q.run_id,
        user_id=q.user_id,
        repo=q.repo,
        saved_only=q.saved_only,
        scope=q.scope,
        named_session=True,
    )


async def _no_words() -> _WordsLeg:
    return _NO_WORDS


async def _no_turns() -> list[SessionHit]:
    return []


async def _words(q: SessionQuery, turns: TurnFilter, reach: Reach, window: int) -> _WordsLeg:
    """The words leg: each source's turns ranked by BM25 over the query's rarest tokens
    (newest first under `recent`, or when no statistics could be read), merged into one
    list on the one scale both share, the evidence of sessions that have conversation rows
    left out. The query's words narrow the read (in semantic mode only the phrase does) and
    a phrase narrows it too. A query whose words are all too short to index matches
    nothing."""
    tokens = bm25.query_tokens(q.query, min_len=bm25.MIN_TERM_LEN)[: bm25_app.MAX_STAT_TOKENS]
    if q.query.strip() and not tokens and q.phrase is None:
        return _NO_WORDS
    # The phrase's indexed words, whose statistics bound the turns holding the phrase.
    phrase_words = bm25.query_tokens(q.phrase or "", min_len=bm25.MIN_TERM_LEN)
    stat_tokens = list(dict.fromkeys([*tokens, *phrase_words]))[: bm25_app.MAX_STAT_TOKENS]
    stats = None
    if stat_tokens:
        with traced("ch.query.session_term_freq", tokens=len(stat_tokens)):
            # One read over both sources: their scores share its IDFs and average length.
            stats = await bm25_app.session_stats(
                get_client(),
                org=q.org,
                namespaces=q.namespaces,
                corpora=q.sources,
                floor_months=reach.floor_months(),
                tokens=stat_tokens,
            )
    tokens = bm25_app.rarest(tokens, stats)
    scoring = None
    rare: list[str] = []
    if stats is not None and tokens:
        scoring = Scoring(
            tokens=tokens,
            idfs=[bm25.idf(stats.df[t], stats.n) for t in tokens],
            avgdl=stats.avgdl,
        )
        rare = [t for t in tokens if stats.df[t] <= RARE_SHARE * stats.n]
    # In semantic mode the words leg only lists the phrase's turns for the meaning leg,
    # which finds turns by meaning: the query's words do not narrow them.
    if tokens and q.mode != "semantic":
        # Without statistics no word is known to be rare: a turn holding any is a candidate.
        any_of = rare if scoring is not None else tokens
        turns = replace(turns, narrow="any" if any_of else "all", narrow_tokens=any_of or tokens)
    estimate = _estimate(turns, stats, phrase_words)
    order = q.order if scoring is not None else "recent"
    ranked = await asyncio.gather(
        *(
            _ranked(source, turns, scoring, rare, estimate, window=window, order=order)
            for source in q.sources
        )
    )
    hits = await _without_recorded_sessions(q.org, [h for found, _ in ranked for h in found])
    if order == "relevance":
        hits.sort(key=lambda h: (-h.score, -h.ts.timestamp()))
    else:
        hits.sort(key=lambda h: h.ts, reverse=True)
    return _WordsLeg(hits=hits[:window], truncated=any(cut for _, cut in ranked), stats=stats)


async def _ranked(
    source: Source,
    turns: TurnFilter,
    scoring: Scoring | None,
    rare: list[str],
    estimate: int | None,
    *,
    window: int,
    order: Literal["relevance", "recent"],
) -> tuple[list[SessionHit], bool]:
    """One source's first `window` turns under `turns`, and whether the candidate cap left
    its older months out."""
    turns, truncated = await _capped(source, turns, estimate)
    with traced("ch.query.session_lexical", stmt=f"rank_{source}"):
        if source == "conversation" and pg.enabled():
            rows, short = await session_lexical.rank_live_conversations(
                turns,
                scoring,
                window=window,
                order=order,
                counted=rare,
                cap=settings.conversation_search_max_candidates,
            )
            truncated = truncated or short
        elif source == "conversation":
            rows = await session_lexical.rank_conversations(
                turns, scoring, window=window, order=order, counted=rare
            )
        else:
            rows = await session_lexical.rank_evidence(
                turns, scoring, window=window, order=order, counted=rare
            )
    hits = [
        SessionHit(
            namespace=str(r["namespace"]),
            session_id=str(r["session_id"]),
            msg_id=str(r.get("msg_id") or ""),
            content_hash=int(r["h"]) if source == "conversation" else None,
            said=r["said"],
            ts=r["ts"],
            writer=str(r["writer"] or ""),
            source=source,
            match="lexical",
            score=float(r["lexical"]),
            sha=str(r.get("sha") or ""),
            rare_matched=int(r["matched"]),
        )
        for r in rows
    ]
    return hits, truncated


async def _without_recorded_sessions(org: str, hits: list[SessionHit]) -> list[SessionHit]:
    """`hits` without the evidence turns of sessions that have conversation rows: such a
    session is served from its recording, which holds every turn."""
    pairs = {(h.namespace, h.session_id) for h in hits if h.source == "evidence"}
    if not pairs:
        return hits
    with traced("ch.query.session_lexical", stmt="sessions_with_conversations"):
        recorded = await session_lexical.sessions_with_conversations(org, sorted(pairs))
    return [
        h for h in hits if h.source == "conversation" or (h.namespace, h.session_id) not in recorded
    ]


def _estimate(
    turns: TurnFilter, stats: bm25_app.SessionStats | None, phrase_words: list[str]
) -> int | None:
    """At most how many turns `turns` reads, from the statistics: the summed frequency of
    the rare words a turn holds any of, the lowest of the words a turn holds all of, and
    the lowest of the phrase's words read. None without statistics or an indexed word. The
    statistics count both sources, so each source's estimate is at most this."""
    if stats is None:
        return None
    bounds = []
    if turns.narrow == "any":
        bounds.append(sum(stats.df[t] for t in turns.narrow_tokens))
    elif turns.narrow == "all":
        bounds.append(min(stats.df[t] for t in turns.narrow_tokens))
    bounds += [stats.df[t] for t in phrase_words if t in stats.df]
    return min(bounds) if bounds else None


async def _capped(
    source: Source, turns: TurnFilter, estimate: int | None
) -> tuple[TurnFilter, bool]:
    """`turns`, read from `source`'s newest partitions only when more of its turns match
    than `conversation_search_max_candidates`, and whether it was cut. The statistics'
    estimate decides whether to count; the count decides the cut. No estimate (no
    statistics, or no word long enough to index) and a search inside one thread are never
    cut."""
    cap = settings.conversation_search_max_candidates
    if estimate is None or estimate <= cap or turns.thread_id:
        return turns, False
    with traced("ch.query.session_lexical", stmt="candidate_partitions"):
        partitions = await session_lexical.candidate_partitions(turns, table=_TABLES[source])
    if sum(n for _, n in partitions) <= cap:
        return turns, False
    # From the newest partition back, the oldest one whose running total still fits; the
    # newest alone when it does not fit by itself.
    floor, total = partitions[0][0], 0
    for partition, n in partitions:
        total += n
        if total > cap:
            break
        floor = partition
    metrics.record_session_truncated(source=source)
    return replace(turns, partition_floor=floor), True


async def _meaning(
    q: SessionQuery,
    reach: Reach,
    namespaces: list[str],
    window: int,
    keys: dict[str, list[tuple[str, str]]] | None,
) -> list[SessionHit]:
    """The meaning leg: the `window` nearest recorded turns over `namespaces`, by cosine
    similarity; when a phrase bounds it, only each namespace's `keys` (thread_id, msg_id).
    An embedder that fails leaves the words leg to answer alone."""
    embedder = get_embedder()
    try:
        vector = await embedder.embed(q.query[:EMBEDDED_EXCERPT_CHARS])
    except Exception as e:  # noqa: BLE001 — the words leg answers without the meaning leg
        log.warning("conversation search: query embedding failed: %s", type(e).__name__)
        degradations.partial("embedder", "conversation_semantic_dropped", e)
        return []
    max_distance = 1.0 - settings.conversation_search_min_similarity

    def query_in(namespace: str) -> ConversationVectorQuery:
        return ConversationVectorQuery(
            org=q.org,
            namespace=namespace,
            agent=q.agent,
            embedding_model=embedder.model_name,
            query_vec=vector,
            top_k=window,
            scope=q.scope,
            reach=reach,
            mine=q.mine,
            thread_id=q.thread_id,
            exclude_thread=q.exclude_thread,
            role=q.role,
            run_id=q.run_id,
            user_id=q.user_id,
            saved_only=q.saved_only,
            max_distance=max_distance,
            named_session=True,
            since=q.since,
            until=q.until,
            keys=None if keys is None else keys[namespace],
        )

    found = await asyncio.gather(*(vector_search(query_in(ns)) for ns in namespaces))
    hits = [
        SessionHit(
            namespace=ns,
            session_id=h.thread_id,
            msg_id=h.msg_id,
            content_hash=None,
            # The statement reads user and assistant turns only.
            said=cast(Said, h.role),
            ts=h.ts,
            writer=h.writer,
            source="conversation",
            match="semantic",
            score=1.0 - h.distance,
        )
        for ns, ns_hits in zip(namespaces, found, strict=True)
        for h in ns_hits
    ]
    # Across namespaces by similarity; within one, the statement's order breaks a tie.
    hits.sort(key=lambda h: -h.score)
    return hits[:window]


def _fused(
    lexical: list[SessionHit], semantic: list[SessionHit], q: SessionQuery
) -> list[SessionHit]:
    """One ranked list: the words leg's order in `lexical` mode, the meaning leg's in
    `semantic` mode, and in `hybrid` both fused by reciprocal rank, the words leg weighted
    `lexical_weight`. A turn both legs found is one hit, labelled `both`. Under `recent`
    the list is newest first."""
    if q.mode == "lexical":
        ranked = list(lexical)
    elif q.mode == "semantic":
        ranked = list(semantic)
    else:
        ranked = _rrf_merge(lexical, semantic, q.lexical_weight)
    if q.order == "recent":
        ranked.sort(key=lambda h: h.ts, reverse=True)
    return ranked


def _rrf_merge(
    lexical: list[SessionHit], semantic: list[SessionHit], weight: float
) -> list[SessionHit]:
    """The two legs fused by weighted reciprocal rank. A meaning hit is the words hit of
    the same turn when the words leg found it: the embeddings key a turn by its msg_id
    alone, the words leg by its text's hash too. Ties keep the words leg first."""
    hits = {h.key: h for h in lexical}
    words_key: dict[tuple[str, str, str, str], tuple[str, str, str, str, int | str | None]] = {}
    for h in lexical:
        if h.source == "conversation":
            words_key.setdefault(h.turn_id, h.key)
    semantic_keys = []
    for h in semantic:
        key = words_key.get(h.turn_id)
        if key is None:
            key = h.key
            hits[key] = h
        else:
            hits[key] = replace(hits[key], match="both")
        semantic_keys.append(key)
    scores = rrf([([h.key for h in lexical], weight), (semantic_keys, 1.0)])
    return sorted(hits.values(), key=lambda h: -scores[h.key])


async def _page(q: SessionQuery, reach: Reach, ranked: list[SessionHit]) -> list[SessionHit]:
    """The first `top_k` of `ranked` that still exist and do not read as high, at most
    `PER_SESSION` a session (any number inside a search of one thread), each with its turn
    number, its excerpt, its thread's title and who said it."""
    size = q.top_k + HELD_MARGIN
    numbered = await _numbered(
        q.org, ranked[:size] if q.thread_id else cap_per_session(ranked, size)
    )
    words = bm25.query_tokens(q.query, min_len=bm25.MIN_TERM_LEN)[: bm25_app.MAX_STAT_TOKENS]
    needles = [q.phrase or "", *words]
    chars = settings.conversation_search_excerpt_chars
    # Both read whole turns, which can be long: off the event loop.
    kept = await asyncio.to_thread(_finish, numbered, needles, q.top_k, chars)
    others = {h.writer for h in kept if h.writer not in reach.mine}
    # Only a recorded session has a thread, and so a title.
    threads = [(h.namespace, h.session_id) for h in kept if h.source == "conversation"]
    titles, creators = await asyncio.gather(
        thread_heads.session_titles(q.org, threads),
        token_creators(q.org, others),
    )
    return [
        replace(
            h,
            title=titles.get((h.namespace, h.session_id), ""),
            by=by_label(h.writer, reach.mine, own=reach.by_ns[h.namespace].own, creators=creators),
        )
        for h in kept
    ]


async def _numbered(org: str, hits: list[SessionHit]) -> list[SessionHit]:
    """`hits` with their turn numbers and whole text, in order; the recorded and the
    evidence turns are read together. A hit whose turn is gone (deleted between the reads)
    is dropped."""
    recorded = [h for h in hits if h.source == "conversation"]
    kept = [h for h in hits if h.source == "evidence"]
    with traced("ch.query.session_lexical", stmt="turn_numbers"):
        recorded_rows, kept_rows = await asyncio.gather(
            session_lexical.conversation_turn_numbers(
                org, [(h.namespace, h.session_id, h.msg_id) for h in recorded]
            ),
            session_lexical.evidence_turn_numbers(
                org, [(h.namespace, h.session_id, h.said, h.sha) for h in kept]
            ),
        )
    # A words hit names its recorded turn by the hash of its text. A meaning hit, keyed by
    # msg_id alone, takes the first turn of its session with that msg_id that its own
    # writer logged: another writer may have given a different turn the same msg_id.
    by_hash: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    first: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for r in sorted(recorded_rows, key=lambda r: int(r["n"])):
        turn = (str(r["namespace"]), str(r["thread_id"]), str(r["msg_id"]))
        by_hash[(*turn, int(r["h"]))] = r
        for writer in r["writers"]:
            first.setdefault((*turn, str(writer)), r)
    # An evidence hit names its turn by who said it and its text's sha256.
    by_sha = {
        (str(r["namespace"]), str(r["session_id"]), str(r["said"]), str(r["sha"])): r
        for r in kept_rows
    }
    out = []
    for h in hits:
        if h.source == "evidence":
            row = by_sha.get((h.namespace, h.session_id, h.said, h.sha))
        elif h.content_hash is None:
            row = first.get((h.namespace, h.session_id, h.msg_id, h.writer))
        else:
            row = by_hash.get((h.namespace, h.session_id, h.msg_id, h.content_hash))
        if row is None:
            continue
        content_hash = int(row["h"]) if h.source == "conversation" else None
        out.append(
            replace(h, turn=int(row["n"]), content=str(row["turn_text"]), content_hash=content_hash)
        )
    return out


def _finish(hits: list[SessionHit], needles: list[str], top_k: int, chars: int) -> list[SessionHit]:
    """The first `top_k` of `hits` whose text does not read as high, each with its excerpt
    centred on the first needle it holds."""
    kept = without_high(hits, lambda h: h.content, top_k)
    return [replace(h, excerpt=excerpt(h.content, needles, chars)) for h in kept]


async def _empty_note(q: SessionQuery, reach: Reach, stats: bm25_app.SessionStats | None) -> str:
    """Why a page is empty, the first cause that holds:
    1. a search by meaning where no namespace searched records conversations;
    2. no namespace records and the word statistics count no turn of either source: the
       extraction worker is off, or nothing is kept yet (a new namespace, a backlog of
       deferred extraction, turns past retention, a client that sends none);
    3. the caller's writer list limited the addressed namespace and the token's maker owns
       it: this token searches only what it wrote there;
    4. the caller's writer list limited the addressed namespace (not own, recording off);
    5. otherwise nothing matched."""
    ns = q.namespace
    records_nothing = not any(r.recording for r in reach.by_ns.values())
    if q.mode == "semantic" and records_nothing:
        return SEMANTIC_NOTE.format(ns=ns)
    if records_nothing and stats is not None and stats.n == 0:
        if not settings.extraction_queue_enabled:
            return NOTHING_KEPT_WORKER_OFF_NOTE.format(ns=ns)
        return NOTHING_KEPT_NOTE.format(ns=ns)
    addressed = reach.by_ns.get(ns)
    limited = addressed is not None and not addressed.everyone
    if (
        addressed is not None
        and (limited or q.mine)
        and await creator_owns(q.org, ns, addressed.owner_email, current_auth())
    ):
        return TOKEN_NOTE.format(ns=ns)
    if limited and not q.mine:
        return MINE_NOTE.format(ns=ns)
    return NO_MATCH_NOTE
