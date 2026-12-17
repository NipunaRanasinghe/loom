"""The readers of a conversation turn's tombstone, saved state and user, in both modes.

ClickHouse-only, every statement that tests `tombstoned_at`, `is_saved`, `saved_at` or the
message's `user_id` on loom.conversations sends the text it sent before those became
Postgres heads: its SHA-256 is pinned. Under the Postgres authority no statement tests the
row's own column: it reaches the stamp only through `server.knowledge.domain.turn_liveness`
and the saved state and user only through `server.knowledge.domain.turn_saves`, whose
builders read the projection (docs/architecture/storage-layout.md, "Conversation state"). A
function of a switched module that tests the stamp itself is named in `KEPT_STAMP`. The
module scan reads the literal text, so a statement that names the table through a variable
is not seen, e.g. `saved_message_owner`'s `FROM {table}`.
"""

from __future__ import annotations

import ast
import hashlib
import re
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli import instance_export
from server.core import pg
from server.erasure.store import exports
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.knowledge.domain import turn_liveness, turn_saves
from server.knowledge.store import conversation_batches as batches
from server.knowledge.store import conversations as repo
from server.knowledge.store import session_lexical, thread_turns
from server.memory.store import term_freq
from tests.unit.session_reach_fakes import everyone

ROOT = Path(__file__).resolve().parents[2]
REACH = everyone("ns")
OWN = ReadFilters(scope="own_user", user_id="u", session_id=None)
AT = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)


class Recorder:
    """A ClickHouse client that records each statement and answers `rows` to the reads
    whose text holds a key of `rows`, else nothing."""

    def __init__(self, rows: dict[str, list[dict[str, Any]]] | None = None) -> None:
        self.sql: list[str] = []
        self.rows = rows or {}

    def _answer(self, sql: str) -> list[dict[str, Any]]:
        self.sql.append(sql)
        return next((list(r) for k, r in self.rows.items() if k in sql), [])

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        return self._answer(sql)

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        rows = self._answer(sql)
        return rows[0] if rows else None

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.sql.append(sql)

    async def insert(self, table: str, rows: Any, settings: Any = None) -> None:
        self.sql.append(f"INSERT INTO {table}")


def _filter(**kw: Any) -> session_lexical.TurnFilter:
    return session_lexical.TurnFilter(org="o", namespaces=["ns"], reach=REACH, **kw)


_SIZED = {"namespace": "ns", "thread_id": "t", "ts": AT, "msg_id": "m", "row_bytes": 2}
_SIZED["bytes_before"] = 0
_RANKED = {"namespace": "ns", "session_id": "t", "agent": "a", "msg_id": "m", "h": 1}
_THREAD = [{"thread_id": "t", "msg_count": 2, "first_seen": AT, "last_seen": AT}]
_COUNTED = [{"thread_id": "t", "n": 2, "last_turn": ("a", "user", "hi")}]
Call = Callable[[Recorder], Awaitable[Any]]

# Every builder whose statements test a turn's tombstone, with representative arguments, and
# the rows its reads are answered with.
CALLS: dict[str, tuple[Call, dict[str, list[dict[str, Any]]]]] = {
    "message_exists": (
        lambda ch: repo.message_exists("o", "ns", "a", "t", "m", live_only=True, ch=ch),
        {},
    ),
    "message_state": (
        lambda ch: repo.message_state("o", "ns", "a", "t", "m", user_id="u", ch=ch),
        {},
    ),
    "embedding_state": (
        lambda ch: repo.embedding_state(
            "o",
            "ns",
            "a",
            "t",
            "m",
            user_id="u",
            embedding_model="e",
            role="user",
            content="hi",
            ch=ch,
        ),
        {},
    ),
    "list_thread.agent": (
        lambda ch: repo.list_thread("o", "ns", "a", "t", after=(AT, "m"), reach=REACH, ch=ch),
        {},
    ),
    "list_thread.any_agent": (
        lambda ch: repo.list_thread("o", "ns", None, "t", run_id="r", reach=REACH, ch=ch),
        {},
    ),
    "count_thread_msgs": (
        lambda ch: repo.count_thread_msgs("o", "ns", None, "t", reach=REACH, ch=ch),
        {},
    ),
    "recent_threads": (
        lambda ch: repo.recent_threads("o", "ns", window_days=7, limit=5, reach=REACH, ch=ch),
        {
            "GROUP BY thread_id\n        ORDER BY": _THREAD,
            "LIMIT {asked:UInt32}": _THREAD,
            "count() AS msg_count": _THREAD,
            "argMax((agent": _COUNTED,
        },
    ),
    "live_threads": (
        lambda ch: repo.live_threads("o", "ns", ["t"], reach=REACH, ch=ch),
        {},
    ),
    "live_turns": (
        lambda ch: repo.live_turns("o", "ns", ["t"], ["m"], reach=REACH, ch=ch),
        {},
    ),
    "live_messages": (lambda ch: repo.live_messages("o", "ns", "a", "t", ch=ch), {}),
    "removed_msg_ids": (
        lambda ch: repo.removed_msg_ids("o", "ns", "a", "t", ["m"], ["w"], ch=ch),
        {},
    ),
    "tombstone_embedding_if_message_gone": (
        lambda ch: repo.tombstone_embedding_if_message_gone("o", "ns", "a", "t", "m", ch=ch),
        {},
    ),
    "tombstone_embeddings": (
        lambda ch: repo.tombstone_embeddings("o", "ns", "a", "t", msg_ids=["m"], when=AT, ch=ch),
        {},
    ),
    "titler_candidates": (
        lambda ch: repo.titler_candidates(
            window_hours=24, min_turns=2, limit=10, exclude_orgs=(), ch=ch
        ),
        {"HAVING n >=": [{"org": "o", "namespace": "ns", "thread_id": "t", "n": 3}]},
    ),
    "opening_turns": (lambda ch: repo.opening_turns("o", "ns", "t", limit=4, ch=ch), {}),
    "thread_turns.live_threads": (
        lambda ch: thread_turns.live_threads("o", "ns", ["t"], ch=ch),
        {},
    ),
    "thread_turns.has_live_turn": (
        lambda ch: thread_turns.has_live_turn("o", "ns", "t", user_id="u", ch=ch),
        {},
    ),
    "thread_turns.opening_turns": (
        lambda ch: thread_turns.opening_turns("o", "ns", "t", limit=4, ch=ch),
        {},
    ),
    "rank_conversations": (
        lambda ch: session_lexical.rank_conversations(
            _filter(user_id="u"), None, window=20, order="recent", ch=ch
        ),
        {},
    ),
    "rank_live_conversations": (
        lambda ch: session_lexical.rank_live_conversations(
            _filter(), None, window=20, order="recent", cap=1000, ch=ch
        ),
        {"cityHash64(content) AS h": [_RANKED]},
    ),
    "candidate_partitions": (
        lambda ch: session_lexical.candidate_partitions(_filter(), ch=ch),
        {},
    ),
    "conversation_turn_numbers": (
        lambda ch: session_lexical.conversation_turn_numbers("o", [("ns", "t", "m")], ch=ch),
        {},
    ),
    "conversation_window": (
        lambda ch: session_lexical.conversation_window("o", "ns", "t", 1, 5, ch=ch),
        {},
    ),
    "batch_page": (lambda ch: batches.batch_page("o", "ns", ["w"], "b", turns=10, ch=ch), {}),
    "batch_size": (lambda ch: batches.batch_size("o", "ns", ["w"], "b", ch=ch), {}),
    "left_titled_or_pending": (
        lambda ch: batches.left_titled_or_pending(
            "o", "ns", ["w"], "b", pending=["t"], after="", threads=10, ch=ch
        ),
        {},
    ),
    "term_freq.rebuild": (
        lambda ch: term_freq.rebuild(ch, org="o", namespace="ns", planes=("sessions",)),
        {"toYYYYMM(ts) AS m": [{"m": 202605}]},
    ),
    "instance_export._left_behind": (
        lambda ch: instance_export._left_behind(ch, ["o"], None),
        {},
    ),
    "export_conversations": (
        lambda ch: exports.export_conversations(
            "o",
            "namespace",
            "ns",
            include_tombstoned=False,
            limit=10,
            max_bytes=1000,
            as_of=AT,
            ch=ch,
        ),
        {"bytes_before_previous": [_SIZED]},
    ),
    "export_conversations.user": (
        lambda ch: exports.export_conversations(
            "o",
            "user_id",
            "u",
            include_tombstoned=True,
            limit=10,
            max_bytes=1000,
            as_of=AT,
            ch=ch,
        ),
        {"bytes_before_previous": [_SIZED]},
    ),
    "list_saved_messages": (
        lambda ch: repo.list_saved_messages(
            "o",
            "ns",
            "a",
            scope=OWN,
            user_id="u",
            listed=100,
            conversation_id="t",
            before=(AT, "t", "m"),
            ch=ch,
        ),
        {},
    ),
    "saved_message_ids": (
        lambda ch: repo.saved_message_ids(
            "o", "ns", "a", "t", ["m"], scope=WHOLE_NAMESPACE, user_id="u", ch=ch
        ),
        {},
    ),
    "rank_conversations.saved": (
        lambda ch: session_lexical.rank_conversations(
            _filter(saved_only=True, scope=OWN), None, window=20, order="recent", ch=ch
        ),
        {},
    ),
}


# What ClickHouse-only sent before conversation tombstones became Postgres heads, by
# builder: the SHA-256 of its statements (`_digest`), cut to 16 hex digits.
DIGESTS = {
    "batch_page": "6f8c72770c4de3a3",
    "batch_size": "b23e6ce0b41cabbc",
    "candidate_partitions": "27d3741e58b980cd",
    "conversation_turn_numbers": "d9b5e2f5358d3771",
    "conversation_window": "eb0fdeac933c22f5",
    "count_thread_msgs": "394c2f7c6a9244a2",
    "embedding_state": "a29fd399524e7e52",
    "export_conversations": "ab4977b1785257af",
    "export_conversations.user": "f5ee6db4d8c08461",
    "instance_export._left_behind": "30a3070696fc5503",
    "list_saved_messages": "23a81146a4118e9b",
    "list_thread.agent": "f845ced56e14280f",
    "list_thread.any_agent": "c3d6cafd3b94d168",
    "live_messages": "c71df4850618988f",
    "live_threads": "9f5a9e920e2c7da4",
    "live_turns": "f0b659c976db77db",
    "message_exists": "4520f2e6b9daab41",
    "message_state": "c7adeb6e64a025df",
    "opening_turns": "babbe8f98daa831f",
    "rank_conversations": "612bf39c54359424",
    "rank_conversations.saved": "aa19e0406aa62875",
    "recent_threads": "b5c64b11d39794cb",
    "removed_msg_ids": "4d6276bfd985db3d",
    "saved_message_ids": "daaceb0ae188221c",
    "term_freq.rebuild": "a104b62e0b14c82d",
    "thread_turns.has_live_turn": "1cd81155dd25a132",
    "thread_turns.live_threads": "72480e83c6f9c36f",
    "thread_turns.opening_turns": "44ba0919fbf19cfb",
    "titler_candidates": "6bae5d943e1bbfe7",
    "tombstone_embedding_if_message_gone": "8942e839b59640a1",
    "tombstone_embeddings": "1840344f1d1df98f",
}
# Builders only the Postgres authority calls, and those whose ClickHouse-only text is its
# own: none has a digest.
POSTGRES_ONLY = {"left_titled_or_pending", "rank_live_conversations"}
# Builders whose statements keep the bare stamp by design, with why.
BARE_STAMP = {
    # The candidate cap's count reads the text index alone, an overestimate already: a
    # tombstone only lowers the true count.
    "candidate_partitions": "reads no projection",
}


async def _sent(name: str, monkeypatch: pytest.MonkeyPatch, *, heads: bool) -> list[str]:
    monkeypatch.setattr(pg, "enabled", lambda: heads)
    call, rows = CALLS[name]
    ch = Recorder(rows)
    await call(ch)
    return ch.sql


def _digest(statements: list[str]) -> str:
    return hashlib.sha256("\x00".join(statements).encode()).hexdigest()[:16]


def test_every_builder_is_classified() -> None:
    assert set(CALLS) == set(DIGESTS) | POSTGRES_ONLY


@pytest.mark.asyncio
@pytest.mark.parametrize("name", sorted(DIGESTS))
async def test_clickhouse_only_sends_what_it_sent(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent = await _sent(name, monkeypatch, heads=False)
    assert sent and _digest(sent) == DIGESTS[name]
    assert not any(turn_liveness.STATES in sql for sql in sent)


# A statement's text that the builders of `turn_liveness` returned is marked, so the
# rendered-statement check below can take it out.
_OPEN, _CLOSE = "\x01", "\x02"
_MARKED = re.compile(f"{_OPEN}[^{_OPEN}{_CLOSE}]*{_CLOSE}")
_BUILDERS = (
    "stamp_sql",
    "live_sql",
    "tombstoned_sql",
    "removed_at_sql",
    "gone_join",
    "joined_live_sql",
    "joined_tombstoned_column",
)
_CONVERSATIONS = re.compile(r"\bFROM loom\.conversations(?!\w)")


@pytest.fixture
def marked(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _BUILDERS:
        built = getattr(turn_liveness, name)

        def wrapped(*a: Any, _built: Any = built, **kw: Any) -> str:
            return f"{_OPEN}{_built(*a, **kw)}{_CLOSE}"

        monkeypatch.setattr(turn_liveness, name, wrapped)


def _unmarked(sql: str) -> str:
    while (cut := _MARKED.sub("", sql)) != sql:
        sql = cut
    return sql


_STAMP = re.compile(r"\btombstoned_at\b")


def _selects(sql: str) -> list[str]:
    """Each SELECT of `sql` without the subqueries it holds, cut at UNION ALL."""
    levels: list[str] = []
    stack: list[list[str]] = [[]]
    for ch in sql:
        if ch == "(":
            stack.append([ch])
        elif ch == ")" and len(stack) > 1:
            group = "".join(stack.pop()) + ch
            if re.search(r"\bSELECT\b", group, re.IGNORECASE):
                levels.append(group)
            else:
                stack[-1].append(group)
        else:
            stack[-1].append(ch)
    levels.append("".join(stack[0]))
    return [part for level in levels for part in re.split(r"\bUNION ALL\b", level)]


def stamp_tests(sql: str) -> list[str]:
    """The SELECTs of `sql` over loom.conversations that still test `tombstoned_at` once
    the builders' text is taken out."""
    return [s for s in _selects(_unmarked(sql)) if _CONVERSATIONS.search(s) and _STAMP.search(s)]


def test_the_check_finds_a_bare_stamp() -> None:
    bare = "SELECT a FROM loom.conversations WHERE org = 'o' AND tombstoned_at IS NULL"
    assert stamp_tests(bare)
    nested = (
        "SELECT * FROM loom.conversation_embeddings FINAL WHERE tombstoned_at IS NULL"
        " AND agent NOT IN (SELECT agent FROM loom.conversations WHERE x = 1)"
    )
    assert not stamp_tests(nested)
    assert stamp_tests(nested.replace("x = 1", "tombstoned_at IS NULL"))
    marked = f"SELECT a FROM loom.conversations WHERE {_OPEN}tombstoned_at IS NULL{_CLOSE}"
    assert not stamp_tests(marked)
    other = "SELECT b FROM t WHERE tombstoned_at IS NULL"
    assert not stamp_tests(f"{bare.replace('tombstoned_at IS NULL', 'true')} UNION ALL {other}")


@pytest.mark.asyncio
@pytest.mark.parametrize("name", sorted(set(CALLS) - set(BARE_STAMP)))
async def test_postgres_reads_tombstones_through_the_builders(
    name: str, monkeypatch: pytest.MonkeyPatch, marked: None
) -> None:
    sent = await _sent(name, monkeypatch, heads=True)
    assert sent
    assert [b for sql in sent for b in stamp_tests(sql)] == []
    assert any(turn_liveness.STATES in _unmarked(sql) or _OPEN in sql for sql in sent)


# --- saved state and the message's user ---------------------------------------------------

# A read of a turn's saved state or of its user from loom.conversations' own columns: any
# `is_saved`, `saved_at` or `user_id` the statement names, other than as the name an `AS`
# gives, and each of them a `*` leaves to the row (those its EXCEPT and REPLACE lists do not
# name). A bare name counts as the column even where ClickHouse would read a SELECT's alias,
# but for the alias a reader in `ALIASES` names.
_STATE = ("is_saved", "saved_at", "user_id")
_STATE_COLUMN = re.compile(rf"(?<![.\w])(?:\w+\.)?\b(?:{'|'.join(_STATE)})\b")
# The SELECT a list follows, the tokens that split a list, and a REPLACE entry's name.
_SELECT = re.compile(r"\bSELECT\b")
_LIST_TOKENS = re.compile(r"[(),]|\bFROM\b")
_DEFINES = re.compile(r"(?s).*\bAS (?P<name>\w+)\s*")
# An item that ends in a `*` and its EXCEPT, REPLACE or APPLY lists, matched by its end:
# whatever comes before the `*`, such as a DISTINCT, a TOP or a table name, is its `lead`.
_STAR = re.compile(r"(?s)(?P<lead>(?:.*\W)?)\*(?P<rest>(?:\s*(?:EXCEPT|REPLACE|APPLY)\b.*)?)\s*")
_TRANSFORM = re.compile(r"\s*(?P<kind>EXCEPT|REPLACE)\s*\(")


def _split(text: str, pos: int) -> tuple[list[str], int]:
    """The items of the list at `pos` of `text`, split at its top-level commas, and where
    the list ends: at a top-level FROM, at the `)` that closes it, or at the end of `text`."""
    depth, item, items = 0, pos, []
    for m in _LIST_TOKENS.finditer(text, pos):
        if m[0] == "(":
            depth += 1
        elif m[0] == ")" and depth:
            depth -= 1
        elif not depth:
            items.append(text[item : m.start()])
            if m[0] != ",":
                return items, m.start()
            item = m.end()
    items.append(text[item:])
    return items, len(text)


def _select_list(select: str) -> tuple[str, list[str], str]:
    """The text up to the SELECT, the items of its list, and the text from its FROM on."""
    start = _SELECT.search(select)
    if start is None:
        return select, [], ""
    items, end = _split(select, start.end())
    return select[: start.end()], items, select[end:]


def _read_text(item: str) -> str:
    """The text of a select-list item that names columns, with a `*` written, after its
    lead, as the state columns it leaves to the row, without those its EXCEPT list drops."""
    star = _STAR.fullmatch(item)
    if star is None:
        return item
    taken, replaced, rest, pos = set(_STATE), [], star["rest"], 0
    while transform := _TRANSFORM.match(rest, pos):
        entries, end = _split(rest, transform.end())
        for entry in entries:
            if transform["kind"] == "EXCEPT":
                taken.discard(entry.strip())
            else:
                replaced.append(entry)
                if aliased := _DEFINES.fullmatch(entry):
                    taken.discard(aliased["name"])
        pos = end + 1
    return " ".join([star["lead"], *sorted(taken), *replaced])


def _reads_a_column(select: str, alias: str | None) -> bool:
    head, items, tail = _select_list(select)
    listed = "\n".join(map(_read_text, items))
    if alias and re.search(rf"\bAS {alias}\b", listed):
        tail = re.sub(rf"(?<![.\w]){alias}\b", "", tail)
    return any(
        not text[: m.start()].endswith("AS ")
        for text in (head, listed, tail)
        for m in _STATE_COLUMN.finditer(text)
    )


_STATE_BUILDERS = ("saved_sql", "user_is_sql", "saved_by_sql", "state_join", "user_column")
# Builders whose Postgres statements keep the rows' own columns by design, with why.
OWN_COLUMNS = {
    # The rows' owners decide a save before its claim; the head replaces their saved
    # state and adds its saver (`conversations._with_head`).
    "message_state": "the head replaces the rows' saved state",
    "embedding_state": "conversation_embeddings' own saved state (A8)",
}
# Builders whose statements read, outside the SELECT list, a name that list defines from the
# projection, with the name: ClickHouse reads the alias there.
ALIASES = {"list_saved_messages": "saved_at"}
# Builders whose page is read as ClickHouse-only reads it, under an outer read that replaces
# each row's `user_id` with the message's (`turn_saves.user_column`): the selected `user_id`
# of the SELECTs it takes its rows from is the row's.
REPLACED_USER = ("list_thread.agent", "list_thread.any_agent")
_REPLACES_USER = re.compile(
    rf"SELECT c\.\* REPLACE \({_OPEN}[^{_CLOSE}]*{_CLOSE} AS user_id\) FROM \("
)
# That outer read once the builders' text is taken out, a SELECT, and a FROM that reads a
# subquery.
_REPLACED = re.compile(r"SELECT c\.\* REPLACE \( AS user_id\) FROM \(")
_SELECT_AT = re.compile(r"\s*SELECT\b")
_FROM_SUBQUERY = re.compile(r"FROM\s*\(")


@pytest.fixture
def marked_states(monkeypatch: pytest.MonkeyPatch, marked: None) -> None:
    for name in _STATE_BUILDERS:
        built = getattr(turn_saves, name)

        def wrapped(*a: Any, _built: Any = built, **kw: Any) -> str:
            return f"{_OPEN}{_built(*a, **kw)}{_CLOSE}"

        monkeypatch.setattr(turn_saves, name, wrapped)


def state_tests(sql: str, *, replaced_user: bool = False, alias: str | None = None) -> list[str]:
    """The SELECTs of `sql` over loom.conversations that still read a row's saved state or
    user once the builders' text is taken out; `replaced_user` leaves out the selected
    `user_id` of the SELECTs whose rows the outer read that replaces it takes, and `alias`
    a bare use of that name past the list of a SELECT that defines it."""
    text = _unmarked(sql)
    if replaced_user:
        text = _without_replaced_user(text)
    return [s for s in _selects(text) if _CONVERSATIONS.search(s) and _reads_a_column(s, alias)]


def _without_replaced_user(sql: str) -> str:
    """`sql` without the selected `user_id` of the SELECT the outer read wraps, and of each
    SELECT that one reads FROM in turn."""
    wrapper = _REPLACED.search(sql)
    if wrapper is None:
        return sql
    pos = wrapper.end()
    while select := _SELECT_AT.match(sql, pos):
        items, end = _split(sql, select.end())
        kept = ",".join(item for item in items if item.strip() != "user_id")
        sql = f"{sql[: select.end()]}{kept} {sql[end:]}"
        nested = _FROM_SUBQUERY.match(sql, select.end() + len(kept) + 1)
        if nested is None:
            return sql
        pos = nested.end()
    return sql


def test_the_check_finds_a_saved_or_user_read() -> None:
    assert state_tests("SELECT a FROM loom.conversations WHERE org = 'o' AND is_saved")
    for read in ("user_id = {u:String}", "user_id <> 'x'", "user_id NOT IN ('-')"):
        assert state_tests(f"SELECT a FROM loom.conversations WHERE {read}")
    assert state_tests("SELECT msg_id, user_id FROM loom.conversations WHERE org = 'o'")
    assert state_tests("SELECT argMax(user_id, ts) AS u FROM loom.conversations GROUP BY k")
    assert not state_tests("SELECT s.x AS is_saved FROM loom.conversations AS c")
    # A bare name is the column unless the reader names it as an alias its SELECT defines.
    defined = "SELECT max(s.t) AS saved_at FROM loom.conversations ORDER BY saved_at"
    assert state_tests(defined)
    assert not state_tests(defined, alias="saved_at")
    qualified = defined.replace("ORDER BY saved_at", "WHERE c.saved_at > 0")
    assert state_tests(qualified, alias="saved_at")
    assert state_tests(defined.replace("s.t", "saved_at"), alias="saved_at")
    undefined = "SELECT k FROM loom.conversations ORDER BY saved_at"
    assert state_tests(undefined, alias="saved_at")
    assert state_tests("SELECT s.u AS user_id FROM loom.conversations WHERE user_id = 'x'")
    marked = f"SELECT a FROM loom.conversations WHERE {_OPEN}user_id = {{u:String}}{_CLOSE}"
    assert not state_tests(marked)
    column = f"SELECT {_OPEN}if(s.u != '', s.u, user_id){_CLOSE} AS user_id FROM loom.conversations"
    assert not state_tests(column)
    # A `*` takes each state column its EXCEPT and REPLACE lists leave to the row, after
    # whatever comes before it, which is read too, and a REPLACE item reads the column, a
    # sibling's name included.
    stars = (
        "*",
        "c.*",
        "`c`.*",
        '"c".*',
        "loom.conversations.*",
        "* EXCEPT (is_saved)",
        "* REPLACE (s.u AS user_id)",
        "* APPLY (f)",
    )
    leads = (
        "DISTINCT *",
        "DISTINCT ON (lower(k)) *",
        "DISTINCT ON (k)*",
        "ALL *",
        "TOP 5 *",
        "TOP(5)*",
        "DISTINCT TOP 5 c.*",
    )
    for star in (*stars, *leads):
        assert state_tests(f"SELECT {star} FROM loom.conversations AS c")
    every = "* EXCEPT (is_saved, saved_at, user_id)"
    assert not state_tests(f"SELECT {every} FROM loom.conversations")
    assert state_tests(f"SELECT DISTINCT ON (user_id) {every} FROM loom.conversations")
    assert state_tests("SELECT * REPLACE (if(x, 'a', user_id) AS user_id) FROM loom.conversations")
    kept = "SELECT * EXCEPT (is_saved, saved_at) REPLACE ({} AS user_id) FROM loom.conversations"
    assert not state_tests(kept.format("s.u"))
    assert state_tests(kept.format("if(x, 'a', user_id)"))
    sibling = "s.u AS user_id, concat(user_id, 'x') AS msg_id"
    assert state_tests(kept.replace("{} AS user_id", sibling))
    assert state_tests("SELECT DISTINCT ON (user_id) k FROM loom.conversations")
    for item in ("count(*)", "a * b", "count( * )"):
        assert not state_tests(f"SELECT {item} FROM loom.conversations WHERE org = 'o'")


def test_a_replaced_user_is_only_the_one_the_outer_read_takes() -> None:
    page = "SELECT msg_id, user_id, ts FROM loom.conversations WHERE org = 'o'"
    outer = f"SELECT c.* REPLACE ({_OPEN}u{_CLOSE} AS user_id) FROM ({{}}) AS c ORDER BY ts"
    assert state_tests(outer.format(page))
    assert not state_tests(outer.format(page), replaced_user=True)
    # A SELECT the outer read takes its rows from through another one.
    through = f"SELECT msg_id, user_id, ts FROM ({page}) WHERE ts > 0"
    assert not state_tests(outer.format(through), replaced_user=True)
    for read in ("AND user_id = {u:String}", "AND is_saved"):
        assert state_tests(outer.format(f"{page} {read}"), replaced_user=True)
    assert state_tests(outer.format(page.replace("user_id", "c.user_id")), replaced_user=True)
    sibling = f"{page} AND agent IN (SELECT user_id FROM loom.conversations WHERE org = 'o')"
    assert state_tests(outer.format(sibling), replaced_user=True)
    assert state_tests(page, replaced_user=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", sorted(set(CALLS) - set(OWN_COLUMNS)))
async def test_postgres_reads_saved_state_through_the_builders(
    name: str, monkeypatch: pytest.MonkeyPatch, marked_states: None
) -> None:
    sent = await _sent(name, monkeypatch, heads=True)
    replaced = name in REPLACED_USER
    if replaced:
        assert all(_REPLACES_USER.search(sql) for sql in sent)
    found = [
        b for sql in sent for b in state_tests(sql, replaced_user=replaced, alias=ALIASES.get(name))
    ]
    assert found == []


@pytest.mark.parametrize("name", sorted({*OWN_COLUMNS, *ALIASES}))
def test_each_exempt_builder_is_one(name: str) -> None:
    assert name in CALLS


# --- the modules -------------------------------------------------------------------------

# The columns whose value under the Postgres authority is not the row's own, and the read
# scope's builders that test `user_id`.
MOVED = ("tombstoned_at", "is_saved", "saved_at", "user_id", "scope_where", "user_where")
_TABLE = re.compile(r"loom\.conversations\b(?!_)|[\"']conversations[\"']")
# Modules that read a moved column of loom.conversations, each switched to the builders (its
# readers are in CALLS) ...
SWITCHED = {
    "server/knowledge/store/conversations.py",
    "server/knowledge/store/session_lexical.py",
    "server/knowledge/store/conversation_batches.py",
    "server/knowledge/store/thread_turns.py",
    "server/memory/store/term_freq.py",
    "server/cli/instance_export.py",
    "server/erasure/store/exports.py",
}
# ... or reading or naming it for another reason.
ALLOWED = {
    "server/knowledge/domain/turn_liveness.py": "the builders",
    "server/knowledge/domain/turn_saves.py": "the builders",
    "server/core/schema/mode_views.py": (
        "the SQL view's variant, which joins the projection itself (test_mode_views.py)"
    ),
    "server/knowledge/store/pg_conversation_states.py": "a save's own tombstone check",
    "server/knowledge/app/state_restore.py": "a restore reads both copies of a tombstone",
    "server/knowledge/app/saved_boot.py": "the boot copy of the rows' saved state",
    "server/core/schema/prechecks.py": (
        "a name-in-use check that may count a namespace whose turns are all compacted: it "
        "refuses a reserved name only, never serves a turn"
    ),
    "server/erasure/store/mutations.py": "the erasure steps match rows by scope",
    "server/erasure/store/stamped.py": "the erasure steps match rows by scope",
    "server/erasure/store/steps_pg.py": "the erasure steps match rows by scope",
    "server/insights/app/ops.py": "the operator's SQL over the raw tables",
    "server/knowledge/app/conversations.py": (
        "conversation_threads' own column, and the request's user_id"
    ),
    "server/erasure/app/handlers.py": "the request's user and scope, no statement",
    "server/erasure/domain/scopes.py": "a scope's user column, which the steps match",
    "server/erasure/store/census.py": "the census counts rows by scope",
    "server/erasure/store/steps_ledgers.py": (
        "the erasure steps match a row's own user beside the erased keys"
    ),
    "server/knowledge/api/models_conversations.py": "wire models",
    "server/memory/api/models_context.py": "wire models",
    "server/memory/app/context_pack.py": "the request's user, read through session search",
    "server/observability/event_args.py": "event arguments, no statement",
    "server/settings/catalog.py": "setting comments",
    "server/transport/lean_results.py": "wire fields",
    "server/transport/mcp_tools.py": "wire fields",
}


def _readers() -> set[str]:
    found = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        if _TABLE.search(text) and any(re.search(rf"\b{c}\b", text) for c in MOVED):
            found.add(str(path.relative_to(ROOT)))
    return found


def test_every_module_that_reads_a_moved_column_is_classified() -> None:
    readers = _readers()
    assert readers - SWITCHED - set(ALLOWED) == set()
    assert (SWITCHED | set(ALLOWED)) - readers == set()


def test_every_switched_module_has_a_builder_in_calls() -> None:
    names = {n for call, _ in CALLS.values() for n in call.__code__.co_names}
    aliases = {"conversations": "repo", "conversation_batches": "batches"}
    for module in SWITCHED:
        stem = Path(module).stem
        assert aliases.get(stem, stem) in names, module


# Functions of a switched module that test the stamp of loom.conversations outside the
# builders, by `<file>:<name>`, with why.
KEPT_STAMP = {
    "conversations.py:_recent_unstamped_threads": (
        "ClickHouse-only; the Postgres authority reads `_recent_live_threads`"
    ),
    "conversations.py:untitle_emptied_threads": (
        "its ClickHouse-only statement; the Postgres authority reads `thread_turns.live_threads`"
    ),
    "conversation_batches.py:_LEFT_TITLED_SQL": (
        "ClickHouse-only; the Postgres authority sends `_left_titled_or_pending_sql`"
    ),
    "conversations.py:list_saved_messages": "a saved turn, which a tombstone skips",
    "conversations.py:saved_message_ids": "a saved turn, which a tombstone skips",
    "conversations.py:saved_page": "the first boot's copy, run before any tombstone head",
    "conversations.py:unsave_message": (
        "its ClickHouse-only statement; the Postgres authority deletes a saved key's rows, "
        "whose head holds no tombstone"
    ),
}
_FROM = re.compile(r"\bFROM\b")


def _units(tree: ast.Module) -> Iterator[tuple[str, ast.AST]]:
    """The functions, methods and module-level assignments of a module, by name."""
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef):
                    yield f"{node.name}.{item.name}", item
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            yield node.name, node
        elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            yield node.targets[0].id, node


def _literals(unit: ast.AST) -> Iterator[str]:
    """The strings of `unit` but its docstrings, an f-string with its values blanked."""
    skipped = set()
    for node in ast.walk(unit):
        if isinstance(node, ast.JoinedStr):
            skipped.update(id(v) for v in node.values)
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr):
            skipped.add(id(body[0].value))
    for node in ast.walk(unit):
        if id(node) in skipped:
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            yield node.value
        elif isinstance(node, ast.JoinedStr):
            yield "".join(v.value if isinstance(v, ast.Constant) else " x " for v in node.values)


def _tests_stamp(text: str) -> bool:
    """Whether `text` tests `tombstoned_at` in a SELECT over loom.conversations, or in a
    predicate that names no table, which a statement joins later."""
    return any(
        _STAMP.search(part) and (_CONVERSATIONS.search(part) or not _FROM.search(part))
        for part in _selects(text)
    )


def _bare_stamps(source: str) -> list[str]:
    """The units of `source` that read loom.conversations and test its stamp themselves."""
    found = []
    for name, unit in _units(ast.parse(source)):
        texts = list(_literals(unit))
        if any(_CONVERSATIONS.search(t) for t in texts) and any(map(_tests_stamp, texts)):
            found.append(name)
    return found


def test_the_module_check_finds_a_bare_stamp() -> None:
    statement = (
        "async def f(ch):\n"
        '    await ch.query_all("SELECT msg_id FROM loom.conversations WHERE org = 1"\n'
        '                       " AND tombstoned_at IS NULL")\n'
    )
    assert _bare_stamps(statement) == ["f"]
    fragment = (
        "def g():\n"
        '    where = ["org = 1", "tombstoned_at IS NULL"]\n'
        '    return f"SELECT a FROM loom.conversations WHERE {where}"\n'
    )
    assert _bare_stamps(fragment) == ["g"]
    built = 'def h():\n    return f"SELECT a FROM loom.conversations WHERE {_live(b)}"\n'
    other_table = (
        "def i():\n"
        '    """No `tombstoned_at` filter."""\n'
        '    return ("SELECT a FROM loom.conversation_embeddings WHERE tombstoned_at IS NULL"\n'
        '            " AND m IN (SELECT m FROM loom.conversations)")\n'
    )
    assert _bare_stamps(built + other_table) == []


def test_no_switched_module_tests_the_stamp_outside_the_builders() -> None:
    found = {
        f"{Path(module).name}:{name}"
        for module in SWITCHED
        for name in _bare_stamps((ROOT / module).read_text())
    }
    assert found == set(KEPT_STAMP)
