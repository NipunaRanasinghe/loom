"""The statements of session search over past-session turns, from two sources: the recorded
conversations (`loom.conversations`) and the turns extraction keeps as evidence
(`loom.memory_evidence`, written by `memory.set_from_messages`). Each function builds one
statement from its arguments and returns rows; the ranking logic is
`server.knowledge.app.session_search`, `memory.recall` pages the evidence through
`evidence_page` and `evidence_count`, and `conversation.get {ref}` reads the turns around a
hit through `session_source` and the two windows, numbered as search numbers them.

Only user and assistant turns are searched. Each source's text index is on one expression,
and every predicate spells that expression exactly (`TurnTable.text`): any other spelling reads
every granule. The conversations index is on `lowerUTF8(content)`, the evidence index on the
stored column `content_lc`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from server.core import bm25, pg
from server.core.ch import caller_shaped
from server.core.ch_params import chunks
from server.core.repo_base import _CHClient, _default_client
from server.identity.domain.read_scope import (
    WHOLE_NAMESPACE,
    ReadFilters,
    scope_where,
    session_where,
)
from server.knowledge.domain import turn_liveness, turn_saves
from server.knowledge.domain.session_reach import Reach, reach_sql
from server.knowledge.store.lexical import text_index_settings


@dataclass(frozen=True, slots=True)
class TurnTable:
    """A table session search reads turns from, and the names its statements use."""

    name: str
    # The text index's expression: the only spelling the index answers.
    text: str
    # When the turn was said.
    time: str
    # The session id column.
    session: str


CONVERSATIONS = TurnTable("loom.conversations", "lowerUTF8(content)", "ts", "thread_id")
EVIDENCE = TurnTable("loom.memory_evidence", "content_lc", "observed_at", "session_id")
# How many of the counted tokens a turn holds (`words` is the turn's split text).
_MATCHED = "arraySum(t -> has(words, t), {counted:Array(String)})"
_SCORE = bm25.bm25_sum_sql(
    bm25.tf_array_sql("countEqual(words, tok)", "{toks:Array(String)}"),
    "{idfs:Array(Float32)}",
    dl="dl",
    avgdl="{avgdl:Float32}",
)


def _words(table: TurnTable) -> str:
    """A turn's words for its score, its length and its counted tokens, split once."""
    return (
        f"WITH splitByNonAlpha({table.text}) AS words, "
        f"length(arrayFilter(t -> length(t) >= {bm25.MIN_TERM_LEN}, words)) AS dl"
    )


@dataclass(frozen=True, slots=True)
class TurnFilter:
    """Which past-session turns one statement reads."""

    org: str
    namespaces: list[str]
    # The caller's reach in `namespaces`: whose turns it reads, and the retention window.
    reach: Reach
    # Only the caller's own sessions, in every namespace.
    mine: bool = False
    # The words that narrow the read through the text index: a turn holding any of them,
    # all of them, or no narrowing (a phrase or the other filters narrow).
    narrow: Literal["any", "all", "none"] = "none"
    narrow_tokens: list[str] = field(default_factory=list)
    # An exact phrase: every one of its tokens, any length, for the index, and the
    # word-bounded RE2 pattern a turn's lower-cased text must match; '' for no phrase.
    phrase_tokens: list[str] = field(default_factory=list)
    phrase_re: str = ""
    since: datetime | None = None
    until: datetime | None = None
    # One agent's turns; None reads every agent's.
    agent: str | None = None
    # One session's turns, and the turns of every session but one.
    thread_id: str | None = None
    exclude_thread: str | None = None
    role: str | None = None
    run_id: str | None = None
    user_id: str | None = None
    # Only the turns whose metadata names this repository id.
    repo: str | None = None
    # Only the turns a user saved through conversation.save_message (conversations only).
    saved_only: bool = False
    # The token's read ceiling.
    scope: ReadFilters = WHOLE_NAMESPACE
    # The oldest partition id read; '' reads every one. Set past the candidate cap.
    partition_floor: str = ""
    # Only the rows of a named session: '' and '-' name none.
    named_session: bool = False


@dataclass(frozen=True, slots=True)
class Scoring:
    """What the words ranking scores with: the query's rarest tokens with their IDFs, and
    the average turn length, all from the namespaces' word statistics."""

    tokens: list[str]
    idfs: list[float]
    avgdl: float


def ms_text(at: datetime) -> str:
    """`at` as the DateTime64(3) text ClickHouse parses: the driver binds a datetime
    parameter to the second, which would drop the end of an `until` window. A naive `at`
    is UTC, never the host's local time."""
    if at.tzinfo is None:
        at = at.replace(tzinfo=UTC)
    return at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


# The projection's rows of the namespaces a search reads.
_STATES_SCOPE = "org = {org:String} AND namespace IN {nss:Array(String)}"


def _user_is(param: str) -> str:
    """The turns of the user `param` across the searched namespaces, under the Postgres
    authority: the user's own rows and the keys the user claims."""
    bound = turn_saves.claimed_bound(_STATES_SCOPE, param)
    return turn_saves.user_is_sql(param, bound, heads=True)


def _scope_and_saved(f: TurnFilter, params: dict[str, Any], *, states: bool) -> list[str]:
    """The read scope's predicates and the saved-only one; with `states`, the user and
    the saved state read through the projection."""
    terms = []
    if states and f.scope.narrowed:
        params["scope_uid"] = f.scope.user_id
        terms.append(_user_is("{scope_uid:String}"))
        terms.extend(session_where(f.scope, params))
    else:
        terms.extend(scope_where(f.scope, params))
    if f.saved_only:
        if states:
            terms.append(turn_saves.saved_sql(turn_saves.saved_bound(_STATES_SCOPE), heads=True))
        else:
            terms.append("is_saved")
    return terms


def where(
    f: TurnFilter,
    params: dict[str, Any],
    *,
    table: TurnTable = CONVERSATIONS,
    count_only: bool = False,
) -> list[str]:
    """The predicates of a statement over `f` in `table`, their values bound into `params`.
    `count_only` (the partition count) leaves out the phrase's pattern and the partition
    floor, so the count is answered from the text index alone."""
    params.update(org=f.org, nss=list(f.namespaces))
    terms = [
        "org = {org:String}",
        "namespace IN {nss:Array(String)}",
        "role IN ('user', 'assistant')",
        # Under the Postgres authority a ranking's candidates are then checked by key
        # (`rank_live_conversations`), and the partition count reads no projection.
        turn_liveness.stamp_sql() if table is CONVERSATIONS else "tombstoned_at IS NULL",
        reach_sql(f.reach, params, time_column=table.time, mine=f.mine),
    ]
    if table is EVIDENCE:
        # Evidence also holds documents; only the messages are turns.
        terms.append("source_type = 'message'")
    if f.named_session:
        terms.append(f"{table.session} NOT IN ('', '-')")
    if f.narrow != "none" and f.narrow_tokens:
        function = "hasAnyTokens" if f.narrow == "any" else "hasAllTokens"
        terms.append(f"{function}({table.text}, {{narrow:Array(String)}})")
        params["narrow"] = list(f.narrow_tokens)
    if f.phrase_tokens:
        terms.append(f"hasAllTokens({table.text}, {{ptoks:Array(String)}})")
        params["ptoks"] = list(f.phrase_tokens)
    if f.phrase_re and not count_only:
        terms.append(f"match({table.text}, {{pre:String}})")
        params["pre"] = f.phrase_re
    if f.since is not None:
        terms.append(f"{table.time} >= {{since:DateTime64(3, 'UTC')}}")
        params["since"] = ms_text(f.since)
    if f.until is not None:
        terms.append(f"{table.time} <= {{until:DateTime64(3, 'UTC')}}")
        params["until"] = ms_text(f.until)
    equalities = {
        "agent": f.agent,
        table.session: f.thread_id,
        "role": f.role,
        "run_id": f.run_id,
        "user_id": f.user_id,
    }
    # Under the Postgres authority a turn's user and saved state are its key's latest
    # version in the projection (`turn_saves`), read by the user's claims or the
    # namespaces' saves.
    states = table is CONVERSATIONS and pg.enabled()
    for column, value in equalities.items():
        if value is not None:
            params[f"eq_{column}"] = value
            if states and column == "user_id":
                terms.append(_user_is("{eq_user_id:String}"))
            else:
                terms.append(f"{column} = {{eq_{column}:String}}")
    if f.exclude_thread is not None:
        terms.append(f"{table.session} != {{not_session:String}}")
        params["not_session"] = f.exclude_thread
    if f.repo is not None:
        terms.append("JSONExtractString(metadata, 'repo') = {repo:String}")
        params["repo"] = f.repo
    terms.extend(_scope_and_saved(f, params, states=states))
    if f.partition_floor and not count_only:
        terms.append("_partition_id >= {pfloor:String}")
        params["pfloor"] = f.partition_floor
    return terms


def _ranked_columns(
    table: TurnTable, scoring: Scoring | None, counted: Sequence[str], params: dict[str, Any]
) -> tuple[str, str, str]:
    """(the WITH clause, the score, the matched count) of a ranking statement over
    `table`, their values bound into `params`. Without `scoring` every score is 0, and
    without `counted` every count is 0; the turn's text is split only when one needs it."""
    score, matched = "toFloat32(0)", "toUInt32(0)"
    if scoring is not None:
        score = _SCORE
        params.update(toks=scoring.tokens, idfs=scoring.idfs, avgdl=max(scoring.avgdl, 1.0))
    if counted:
        matched = _MATCHED
        params["counted"] = list(counted)
    split = scoring is not None or bool(counted)
    return (_words(table) if split else ""), score, matched


async def rank_conversations(
    f: TurnFilter,
    scoring: Scoring | None,
    *,
    window: int,
    order: Literal["relevance", "recent"],
    counted: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """S1: the first `window` recorded turns under `f`, best BM25 score first (`relevance`)
    or newest first (`recent`); without `scoring` every score is 0. One row per turn however
    many agents logged it, keyed (namespace, thread_id, msg_id, h), `h` the hash of its
    text. `matched` is how many of `counted` the turn holds. A row carries keys and the
    score, never the text: the page reads that for its own turns."""
    return await _rank(f, scoring, window=window, order=order, counted=counted, ch=ch)


async def _rank(
    f: TurnFilter,
    scoring: Scoring | None,
    *,
    window: int,
    order: Literal["relevance", "recent"],
    counted: Sequence[str],
    by_agent: bool = False,
    ch: _CHClient | None,
) -> list[dict[str, Any]]:
    """The words ranking of `rank_conversations`; `by_agent` keeps one row per turn and
    agent, each with its `agent`."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"window": int(window)}
    terms = where(f, params)
    words, score, matched = _ranked_columns(CONVERSATIONS, scoring, counted, params)
    order_by = "lexical DESC, ts DESC" if order == "relevance" else "ts DESC"
    agent = ", agent" if by_agent else ""
    last = f"{matched} AS matched{agent}"
    with caller_shaped():
        return await ch.query_all(
            f"""
            {words}
            SELECT namespace, thread_id AS session_id, msg_id, cityHash64(content) AS h,
                   toString(role) AS said, ts, writer, {score} AS lexical, {last}
            FROM loom.conversations
            WHERE {" AND ".join(terms)}
            ORDER BY {order_by}
            LIMIT 1 BY namespace, thread_id, msg_id, h{agent}
            LIMIT {{window:UInt32}}
            """,
            params=params,
            **text_index_settings(terms),
        )


# not a setting: the candidates one words ranking returns per turn of the window, under the
# Postgres authority; 95% of them compacted still fill the window
LIVE_CANDIDATES_PER_TURN = 20


async def rank_live_conversations(
    f: TurnFilter,
    scoring: Scoring | None,
    *,
    window: int,
    order: Literal["relevance", "recent"],
    counted: Sequence[str] = (),
    cap: int,
    ch: _CHClient | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """`rank_conversations` under the Postgres authority, where a compacted turn's rows
    carry no stamp, and whether the window came back short with the candidates capped.

    One ranking returns `min(cap, 20 x window)` candidates, one per turn and agent, checked
    against the projection by key: the first `2 x window`, then the rest while the window
    is short. A short window from a full ranking ranks again for more, up to `cap`, and
    checks only the new candidates."""
    ch = ch or _default_client()
    per_slice = LIVE_CANDIDATES_PER_TURN * window
    asked = min(cap, per_slice)
    kept: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    checked: set[tuple[str, str, str, str]] = set()

    async def keep(rows: Sequence[dict[str, Any]]) -> None:
        part = [r for r in rows if _state_key(r) not in checked]
        checked.update(_state_key(r) for r in part)
        gone = await _tombstoned(ch, f.org, part)
        for r in part:
            turn = (r["namespace"], r["session_id"], r["msg_id"], r["h"])
            if turn in seen or _state_key(r) in gone:
                continue
            seen.add(turn)
            kept.append({k: v for k, v in r.items() if k != "agent"})

    rows = await _rank(f, scoring, window=asked, order=order, counted=counted, by_agent=True, ch=ch)
    for part in (rows[: 2 * window], rows[2 * window :]):
        if len(kept) < window and part:
            await keep(part)
    while len(kept) < window and len(rows) == asked < cap:
        more = 2 * (window - len(kept)) * asked // max(len(kept), 1)
        asked = min(cap, asked + max(per_slice, more))
        rows = await _rank(
            f, scoring, window=asked, order=order, counted=counted, by_agent=True, ch=ch
        )
        await keep(rows)
    return kept[:window], len(kept) < window and len(rows) == cap


def _state_key(row: Mapping[str, Any]) -> tuple[str, str, str, str]:
    """A ranked row's key in the projection, (namespace, thread_id, agent, msg_id)."""
    return (str(row["namespace"]), str(row["session_id"]), str(row["agent"]), str(row["msg_id"]))


async def _tombstoned(
    ch: _CHClient, org: str, rows: Sequence[dict[str, Any]]
) -> set[tuple[str, str, str, str]]:
    """The (namespace, thread_id, agent, msg_id) of `rows` whose key the projection
    tombstoned, read by exactly those keys."""
    keys = sorted({_state_key(r) for r in rows})
    gone: set[tuple[str, str, str, str]] = set()
    for part in chunks(keys):
        found = await ch.query_all(
            f"SELECT DISTINCT namespace, thread_id, agent, msg_id FROM {turn_liveness.STATES} "
            "WHERE org = {org:String} AND (namespace, thread_id, agent, msg_id) "
            "IN {keys:Array(Tuple(String, String, String, String))} "
            "AND tombstoned_at IS NOT NULL",
            params={"org": org, "keys": part},
        )
        gone.update(
            (str(r["namespace"]), str(r["thread_id"]), str(r["agent"]), str(r["msg_id"]))
            for r in found
        )
    return gone


async def rank_evidence(
    f: TurnFilter,
    scoring: Scoring | None,
    *,
    window: int,
    order: Literal["relevance", "recent"],
    counted: Sequence[str] = (),
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """S2: the first `window` evidence turns under `f`, ranked as `rank_conversations`
    ranks recorded ones. One row per turn however many extraction windows kept it, keyed
    (namespace, session_id, said, sha), `sha` its text's content_sha256. No FINAL: an
    evidence row is written once and never updated, so no id has two versions."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"window": int(window)}
    terms = where(f, params, table=EVIDENCE)
    words, score, matched = _ranked_columns(EVIDENCE, scoring, counted, params)
    order_by = "lexical DESC, observed_at DESC" if order == "relevance" else "observed_at DESC"
    with caller_shaped():
        return await ch.query_all(
            f"""
            {words}
            SELECT namespace, session_id, toString(role) AS said,
                   toString(content_sha256) AS sha, toTimeZone(observed_at, 'UTC') AS ts,
                   writer, {score} AS lexical, {matched} AS matched
            FROM loom.memory_evidence
            WHERE {" AND ".join(terms)}
            ORDER BY {order_by}
            LIMIT 1 BY namespace, session_id, role, content_sha256
            LIMIT {{window:UInt32}}
            """,
            params=params,
            **text_index_settings(terms),
        )


async def candidate_partitions(
    f: TurnFilter, *, table: TurnTable = CONVERSATIONS, ch: _CHClient | None = None
) -> list[tuple[str, int]]:
    """S3: (partition, turns) under `f` in `table`, newest partition first: what the
    candidate cap walks when the statistics estimate more candidates than it scores. The
    phrase's pattern is left out so the count is read from the text index, an
    overestimate."""
    ch = ch or _default_client()
    params: dict[str, Any] = {}
    terms = where(f, params, table=table, count_only=True)
    rows = await ch.query_all(
        f"""
        SELECT _partition_id AS p, count() AS n
        FROM {table.name}
        WHERE {" AND ".join(terms)}
        GROUP BY p
        ORDER BY p DESC
        """,
        params=params,
        settings={"query_plan_direct_read_from_text_index": 1},
    )
    return [(str(r["p"]), int(r["n"])) for r in rows]


async def sessions_with_conversations(
    org: str, pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> set[tuple[str, str]]:
    """S4: those of `pairs` (namespace, session id) that have recorded conversation rows,
    live or deleted: an evidence hit of such a session is left out, so a session is found
    in one source only."""
    if not pairs:
        return set()
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT DISTINCT namespace, thread_id
        FROM loom.conversations
        WHERE org = {org:String}
          AND (namespace, thread_id) IN {pairs:Array(Tuple(String, String))}
        """,
        params={"org": org, "pairs": sorted(set(pairs))},
    )
    return {(str(r["namespace"]), str(r["thread_id"])) for r in rows}


def _conversation_turns(sessions: str, carried: str) -> str:
    """The numbered recorded turns of the sessions `sessions` selects: the one numbering a
    search hit's ref (S5) and a window read (S9) share, so both name the same turn. One row
    per user or assistant turn however many agents logged it, keyed (namespace, thread_id,
    msg_id, h), `h` the hash of its text, numbered `n` from 1 in the order said. A deleted
    turn keeps its number, so deleting one does not renumber the rest; `live` says whether
    a copy of it is live. Only the rows `carried` holds carry their text (`turn_text`, a
    name that does not shadow the `content` the hash reads) and their live writers
    (`writers`) through the numbering."""
    live = turn_liveness.live_sql(f"org = {{org:String}} AND {sessions}", heads=pg.enabled())
    return f"""
        SELECT namespace, thread_id, msg_id, h, said, first_ts, turn_text, writers, live,
               row_number() OVER (PARTITION BY namespace, thread_id
                                  ORDER BY first_ts, msg_id, h) AS n
        FROM (
            SELECT namespace, thread_id, msg_id, cityHash64(content) AS h,
                   any(toString(role)) AS said, min(ts) AS first_ts,
                   anyIf(content, {carried}) AS turn_text,
                   groupUniqArrayIf(writer, {carried} AND {live}) AS writers,
                   countIf({live}) > 0 AS live
            FROM loom.conversations
            WHERE org = {{org:String}} AND {sessions}
              AND role IN ('user', 'assistant')
            GROUP BY namespace, thread_id, msg_id, h
        )"""


def _evidence_turns(sessions: str, carried: str) -> str:
    """The numbered kept turns of the sessions `sessions` selects: the one numbering a search
    hit's ref (S6) and a window read (S10) share. One row per user or assistant turn, its
    first copy written however many extraction windows kept it, numbered `n` from 1 in the
    order said: windows in the order written (`created_at`), then each message's place in
    its window (`metadata.index`). A later window that repeats a turn never moves it. Only
    the rows `carried` holds carry their text (`turn_text`)."""
    return f"""
        SELECT namespace, session_id, said, sha, ts, writer, turn_text,
               row_number() OVER (PARTITION BY namespace, session_id
                                  ORDER BY created_at, idx, evidence_id) AS n
        FROM (
            SELECT namespace, session_id, role, content_sha256, toString(role) AS said,
                   toString(content_sha256) AS sha, toTimeZone(observed_at, 'UTC') AS ts,
                   writer, created_at, evidence_id,
                   JSONExtractUInt(metadata, 'index') AS idx,
                   if({carried}, content, '') AS turn_text
            FROM loom.memory_evidence
            WHERE org = {{org:String}} AND {sessions}
              AND role IN ('user', 'assistant') AND source_type = 'message'
              AND tombstoned_at IS NULL
            ORDER BY created_at, idx, evidence_id
            LIMIT 1 BY namespace, session_id, role, content_sha256
        )"""


async def session_writers(
    org: str, pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], set[str]]:
    """S11: (namespace, session id) -> the writers of every row of that session, recorded,
    embedded or kept for extraction, live or deleted: who may delete it (`delete_verdict`).
    The embeddings count on their own: retention expires a turn's row but not its embedding,
    which keeps part of the turn's text. A row with no writer adds ''. A session with no
    rows is left out."""
    if not pairs:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT DISTINCT namespace, thread_id AS session_id, writer
        FROM loom.conversations
        WHERE org = {org:String}
          AND (namespace, thread_id) IN {pairs:Array(Tuple(String, String))}
        UNION ALL
        SELECT DISTINCT namespace, thread_id AS session_id, writer
        FROM loom.conversation_embeddings
        WHERE org = {org:String}
          AND (namespace, thread_id) IN {pairs:Array(Tuple(String, String))}
        UNION ALL
        SELECT DISTINCT namespace, session_id, writer
        FROM loom.memory_evidence
        WHERE org = {org:String}
          AND (namespace, session_id) IN {pairs:Array(Tuple(String, String))}
        """,
        params={"org": org, "pairs": sorted(set(pairs))},
    )
    writers: dict[tuple[str, str], set[str]] = {}
    for r in rows:
        writers.setdefault((str(r["namespace"]), str(r["session_id"])), set()).add(str(r["writer"]))
    return writers


async def conversation_turn_numbers(
    org: str, keys: list[tuple[str, str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """S5: each live turn of `keys` (namespace, thread_id, msg_id), with its place in its
    session (`n`), the hash of its text (`h`), its text (`turn_text`) and the writers of
    its live rows (`writers`), numbered by `_conversation_turns`. Only the turns of `keys`
    carry their text through the numbering. A msg_id two agents gave to different turns
    returns each."""
    if not keys:
        return []
    ch = ch or _default_client()
    pairs = sorted({(ns, sid) for ns, sid, _ in keys})
    on_page = "(namespace, thread_id, msg_id) IN {keys:Array(Tuple(String, String, String))}"
    turns = _conversation_turns(
        "(namespace, thread_id) IN {pairs:Array(Tuple(String, String))}", on_page
    )
    return await ch.query_all(
        f"""
        SELECT namespace, thread_id, msg_id, h, n, turn_text, writers
        FROM ({turns})
        WHERE {on_page} AND live
        """,
        params={"org": org, "pairs": pairs, "keys": sorted(set(keys))},
    )


async def evidence_turn_numbers(
    org: str, keys: list[tuple[str, str, str, str]], *, ch: _CHClient | None = None
) -> list[dict[str, Any]]:
    """S6: each evidence turn of `keys` (namespace, session_id, said, sha), with its place
    in its session (`n`) and its text (`turn_text`), numbered by `_evidence_turns`. Only
    the turns of `keys` carry their text."""
    if not keys:
        return []
    ch = ch or _default_client()
    pairs = sorted({(ns, sid) for ns, sid, _, _ in keys})
    turns = _evidence_turns(
        "(namespace, session_id) IN {pairs:Array(Tuple(String, String))}",
        "(namespace, session_id, toString(role), toString(content_sha256))"
        " IN {keys:Array(Tuple(String, String, String, String))}",
    )
    return await ch.query_all(
        f"""
        SELECT namespace, session_id, said, sha, n, turn_text
        FROM ({turns})
        WHERE (namespace, session_id, said, sha)
              IN {{keys:Array(Tuple(String, String, String, String))}}
        """,
        params={"org": org, "pairs": pairs, "keys": sorted(set(keys))},
    )


async def session_source(
    org: str, namespaces: list[str], session_id: str, *, ch: _CHClient | None = None
) -> set[tuple[str, str]]:
    """S8: (namespace, source) for each of `namespaces` that holds session `session_id`:
    `conversation` when it has recorded rows, live or deleted (the rule search serves a
    session by), and `evidence` when it has kept user or assistant turns."""
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT DISTINCT namespace, 'conversation' AS source
        FROM loom.conversations
        WHERE org = {org:String} AND namespace IN {nss:Array(String)}
          AND thread_id = {sid:String}
        UNION ALL
        SELECT DISTINCT namespace, 'evidence' AS source
        FROM loom.memory_evidence
        WHERE org = {org:String} AND namespace IN {nss:Array(String)}
          AND session_id = {sid:String}
          AND source_type = 'message' AND role IN ('user', 'assistant')
        """,
        params={"org": org, "nss": list(namespaces), "sid": session_id},
    )
    return {(str(r["namespace"]), str(r["source"])) for r in rows}


def _window_params(
    org: str, namespace: str, session_id: str, first: int, last: int, writers: Sequence[str] | None
) -> dict[str, Any]:
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "sid": session_id,
        "first": int(first),
        "last": int(last),
    }
    if writers is not None:
        # A turn with no writer ('') is nobody's, whatever the list holds.
        params["writer_list"] = [w for w in writers if w]
    return params


async def conversation_window(
    org: str,
    namespace: str,
    session_id: str,
    first: int,
    last: int,
    *,
    writers: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """S9: the live recorded turns numbered `first` to `last` of one session, in order, as
    `_conversation_turns` numbers them for search: each with who said it (`said`), when
    (`ts`), its live writers (`writers`) and its text (`turn_text`). `total` is the
    session's highest number. With `writers`, only the turns one of them logged; None reads
    every turn. Every turn of the session is read once to number it, so each carries its
    text: the window is cut by number after the numbering."""
    ch = ch or _default_client()
    turns = _conversation_turns("namespace = {ns:String} AND thread_id = {sid:String}", "true")
    mine = "" if writers is None else "AND hasAny(writers, {writer_list:Array(String)})"
    return await ch.query_all(
        f"""
        SELECT n, said, first_ts AS ts, writers, turn_text, total
        FROM (SELECT *, max(n) OVER () AS total FROM ({turns}))
        WHERE n BETWEEN {{first:UInt32}} AND {{last:UInt32}} AND live {mine}
        ORDER BY n
        """,
        params=_window_params(org, namespace, session_id, first, last, writers),
    )


async def evidence_window(
    org: str,
    namespace: str,
    session_id: str,
    first: int,
    last: int,
    *,
    writers: Sequence[str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """S10: the kept turns numbered `first` to `last` of one session, in order, as
    `_evidence_turns` numbers them for search, in the row shape of `conversation_window`
    (`writers` holds the first copy's writer). With `writers`, only the turns one of them
    wrote; None reads every turn."""
    ch = ch or _default_client()
    turns = _evidence_turns("namespace = {ns:String} AND session_id = {sid:String}", "true")
    mine = "" if writers is None else "AND writer IN {writer_list:Array(String)}"
    return await ch.query_all(
        f"""
        SELECT n, said, ts, [writer] AS writers, turn_text, total
        FROM (SELECT *, max(n) OVER () AS total FROM ({turns}))
        WHERE n BETWEEN {{first:UInt32}} AND {{last:UInt32}} {mine}
        ORDER BY n
        """,
        params=_window_params(org, namespace, session_id, first, last, writers),
    )


async def evidence_page(
    f: TurnFilter,
    scoring: Scoring | None,
    *,
    counted: Sequence[str],
    order: Literal["relevance", "recent"],
    limit: int,
    offset: int = 0,
    cursor: tuple[datetime, str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """`memory.recall`'s page: `limit` evidence turns under `f` with their text, best BM25
    score first then newest (`relevance`, paged by `offset`), or newest first (`recent`,
    paged by the keyset `cursor`, the last row's (observed_at, evidence_id)). Each turn is
    one row however many extraction windows kept it: its first copy written, chosen before
    the page is cut, so a turn never shows on two pages. `matched` is how many of `counted`
    it holds. The copies are collapsed over every candidate, so the sort is not a top-N."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"lim": int(limit), "off": int(offset) if order == "relevance" else 0}
    terms = where(f, params, table=EVIDENCE)
    words, score, matched = _ranked_columns(EVIDENCE, scoring, counted, params)
    after = ""
    if order == "recent" and cursor is not None:
        after = "WHERE (observed_at, evidence_id) < ({cur_ts:DateTime}, {cur_id:UUID})"
        params["cur_ts"], params["cur_id"] = cursor
    order_by = "observed_at DESC, evidence_id DESC"
    if order == "relevance":
        order_by = "lexical DESC, " + order_by
    # The projected copies are aliased away from the column names the keyset compares.
    return await ch.query_all(
        f"""
        SELECT toString(evidence_id) AS eid, session_id, said, actor,
               toString(observed_at) AS observed, content, matched
        FROM (
            {words}
            SELECT evidence_id, namespace, session_id, role, content_sha256,
                   toString(role) AS said, actor, observed_at, content,
                   {score} AS lexical, {matched} AS matched
            FROM loom.memory_evidence
            WHERE {" AND ".join(terms)}
            ORDER BY created_at, evidence_id
            LIMIT 1 BY namespace, session_id, role, content_sha256
        )
        {after}
        ORDER BY {order_by}
        LIMIT {{lim:UInt32}} OFFSET {{off:UInt32}}
        """,
        params=params,
        **text_index_settings(terms),
    )


async def evidence_count(f: TurnFilter, *, ch: _CHClient | None = None) -> int:
    """S12: how many evidence turns `f` matches, each counted once however many extraction
    windows kept it: `memory.recall`'s `total_matched`."""
    ch = ch or _default_client()
    params: dict[str, Any] = {}
    terms = where(f, params, table=EVIDENCE)
    rows = await ch.query_all(
        f"""
        SELECT uniqExact(namespace, session_id, role, content_sha256) AS n
        FROM loom.memory_evidence
        WHERE {" AND ".join(terms)}
        """,
        params=params,
        **text_index_settings(terms),
    )
    return int(rows[0]["n"]) if rows else 0


async def thread_titles(
    org: str, pairs: list[tuple[str, str]], *, ch: _CHClient | None = None
) -> dict[tuple[str, str], str]:
    """S7: (namespace, thread_id) -> the thread's latest title, for the threads that have
    one, across namespaces in one statement."""
    if not pairs:
        return {}
    ch = ch or _default_client()
    rows = await ch.query_all(
        """
        SELECT namespace, thread_id, argMax(title, updated_at) AS title
        FROM loom.conversation_threads
        WHERE org = {org:String}
          AND (namespace, thread_id) IN {pairs:Array(Tuple(String, String))}
        GROUP BY namespace, thread_id
        """,
        params={"org": org, "pairs": sorted(set(pairs))},
    )
    return {(str(r["namespace"]), str(r["thread_id"])): str(r["title"] or "") for r in rows}
