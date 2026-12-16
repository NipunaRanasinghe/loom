"""Conversation tombstones under the Postgres authority: the heads a compaction or an undo
writes (`state_tombstones`), and the reads that leave their turns out where the rows carry
no stamp: a session search's candidates and the thread list."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.core import pg
from server.core.pg_lease import PublicationPending
from server.knowledge.app import state_publish, state_tombstones
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_conversation_states as states
from server.knowledge.store import session_lexical
from server.workers import pg_publish_jobs
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl
from tests.unit.session_reach_fakes import everyone

AT = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)


class _Conn:
    def __init__(self) -> None:
        self.executed: list[str] = []

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)


class _Writes:
    def __init__(self) -> None:
        self.conn = _Conn()
        self.flagged: set[tuple[str, str, str]] = set()
        self.upserted: list[Any] = []
        self.direct: list[dict[str, Any]] = []
        self.marked: list[Any] = []
        self.sent: list[Any] = []
        self.late = False


@pytest.fixture
def writes(monkeypatch: pytest.MonkeyPatch) -> _Writes:
    """The transaction, the heads and the publication, recorded: a key named `saved` is
    one a save claimed, which the upsert leaves as it is, and the keys of `flagged` are
    those whose rows a save flagged."""
    state = _Writes()

    @asynccontextmanager
    async def transaction():
        yield state.conn

    async def saved_turns(org, namespace, keys):
        return {k for k in keys if k in state.flagged}

    async def upsert(conn, org, namespace, keys, *, at, summary_msg_id=""):
        keys = list(keys)
        state.upserted.append((org, namespace, keys, at, summary_msg_id))
        return [
            states.Head(
                org=org,
                namespace=namespace,
                thread_id=t,
                agent=a,
                msg_id=m,
                user_id="-",
                is_saved=False,
                saved_at=None,
                tombstoned_at=at,
                summary_msg_id=summary_msg_id,
                released_by="",
                released_ts=None,
                ts=ts,
                version=7,
            )
            for t, a, m, ts in keys
            if m != "saved"
        ]

    async def publish(conn, org, namespace, heads, *, held):
        assert conn is state.conn and held
        return [h.key for h in heads]

    async def clock_us(conn=None):
        assert conn is state.conn
        return 9

    async def insert(table, rows):
        assert table == state_publish.PROJECTION
        state.direct.extend(rows)

    async def mark(pairs):
        state.marked.append(sorted(pairs))

    async def send(held):
        state.sent.append(held)
        if state.late:
            raise PublicationPending

    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(conversation_repo, "saved_turns", saved_turns)
    monkeypatch.setattr(states, "upsert_tombstones", upsert)
    monkeypatch.setattr(states, "publish", publish)
    monkeypatch.setattr(states, "clock_us", clock_us)
    monkeypatch.setattr(states, "mark", mark)
    monkeypatch.setattr(pg_publish_jobs, "insert", insert)
    monkeypatch.setattr(state_publish, "send", send)
    return state


async def test_heads_take_each_keys_newest_ts_and_count_what_the_upsert_changed(writes):
    """Two rows of one message (a save racing an append) give one head at the newer ts,
    read back naive from ClickHouse; a key a save claimed is not counted."""
    naive = AT.replace(tzinfo=None)
    rows = [
        ("t", "a", "m1", naive),
        ("t", "a", "m1", naive + timedelta(seconds=5)),
        ("t", "a", "saved", naive),
    ]
    taken, pending = await state_tombstones.tombstone("o", "n", rows, at=naive, summary_msg_id="s")
    assert taken == {("t", "a", "m1")} and pending is None
    [(org, ns, keys, at, summary)] = writes.upserted
    assert (org, ns, at, summary) == ("o", "n", AT, "s")
    assert keys == [("t", "a", "m1", AT + timedelta(seconds=5)), ("t", "a", "saved", AT)]
    assert writes.sent == [[("t", "a", "m1")]]
    assert writes.direct == [] and writes.marked == []
    assert writes.conn.executed == []  # the transaction waits on no ClickHouse insert


async def test_a_key_postgres_cannot_store_is_tombstoned_straight_into_the_projection(writes):
    """A NUL in a msg_id has no head: its tombstone version is inserted before the other
    keys commit, at a version from the Postgres clock, and the namespace is marked."""
    rows = [("t", "a", "m1", AT), ("t", "a", "nul\x00id", AT)]
    taken, pending = await state_tombstones.tombstone("o", "n", rows, at=AT, summary_msg_id="s")
    assert taken == {("t", "a", "m1"), ("t", "a", "nul\x00id")} and pending is None
    assert [keys for _, _, keys, _, _ in writes.upserted] == [[("t", "a", "m1", AT)]]
    [row] = writes.direct
    assert row == {
        "org": "o",
        "namespace": "n",
        "thread_id": "t",
        "agent": "a",
        "msg_id": "nul\x00id",
        "user_id": "-",
        "is_saved": False,
        "saved_at": None,
        "tombstoned_at": AT.replace(tzinfo=None),
        "summary_msg_id": "s",
        "ts": AT.replace(tzinfo=None),
        "version": 9,
    }
    assert writes.marked == [[("o", "n")]]
    # The transaction stays open across the direct insert, so it may idle that long.
    idle_ms = pg.idle_across_ch_ms(reads=1, writes=1)
    assert writes.conn.executed == [f"SET LOCAL idle_in_transaction_session_timeout = {idle_ms}"]


async def test_a_turn_whose_rows_a_save_flagged_is_left_out(writes):
    """A save still flags the rows: a turn saved since the caller read it is not
    tombstoned, a key Postgres cannot store included, and is not counted."""
    writes.flagged = {("t", "a", "m2"), ("t", "a", "nul\x00id")}
    rows = [("t", "a", "m1", AT), ("t", "a", "m2", AT), ("t", "a", "nul\x00id", AT)]
    taken, pending = await state_tombstones.tombstone("o", "n", rows, at=AT)
    assert taken == {("t", "a", "m1")} and pending is None
    assert [keys for _, _, keys, _, _ in writes.upserted] == [[("t", "a", "m1", AT)]]
    assert writes.direct == []


async def test_a_window_saved_whole_writes_nothing(writes):
    writes.flagged = {("t", "a", "m1")}
    assert await state_tombstones.tombstone("o", "n", [("t", "a", "m1", AT)], at=AT) == (
        set(),
        None,
    )
    assert writes.upserted == [] and writes.sent == []


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_saved_check_reads_the_flag_on_the_rows() -> None:
    """A key with a flagged row is saved, whatever its other rows; another namespace's
    flagged row is not."""
    ch = LocalCH(
        ddl("conversations"),
        "INSERT INTO loom.conversations (org, namespace, agent, thread_id, msg_id, role, "
        "content, is_saved) VALUES ('o', 'n', 'a', 't', 'm1', 'user', 'x', false), "
        "('o', 'n', 'a', 't', 'm2', 'user', 'x', false), "
        "('o', 'n', 'a', 't', 'm2', 'user', 'x', true), "
        "('o', 'other', 'a', 't', 'm3', 'user', 'x', true)",
    )
    keys = [("t", "a", "m1"), ("t", "a", "m2"), ("t", "a", "m3")]
    assert await conversation_repo.saved_turns("o", "n", keys, ch=ch) == {("t", "a", "m2")}


async def test_a_late_publication_is_returned_for_the_caller_to_raise(writes):
    writes.late = True
    taken, pending = await state_tombstones.tombstone("o", "n", [("t", "a", "m1", AT)], at=AT)
    assert taken == {("t", "a", "m1")} and isinstance(pending, PublicationPending)


async def test_a_replay_answers_pending_while_a_publication_of_its_keys_is_unfinished(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    asked: list[Any] = []

    async def unfinished(org, namespace, keys):
        asked.append((org, namespace, list(keys)))
        return bool(keys)

    monkeypatch.setattr(states, "publication_pending", unfinished)
    with pytest.raises(PublicationPending):
        await state_tombstones.replayed("o", "n", [("t", "a", "m1")])
    await state_tombstones.replayed("o", "n", [])
    # A key Postgres cannot store has no job, and Postgres would refuse it as a parameter.
    await state_tombstones.replayed("o", "n", [("t", "a", "nul\x00id")])
    assert asked == [("o", "n", [("t", "a", "m1")]), ("o", "n", []), ("o", "n", [])]


# --- a session search's candidates --------------------------------------------------------


class _Ranked:
    """The words ranking and the projection: `_rank` answers the first `window` of
    `rows`, and the tombstone read answers the keys of `gone` it was asked for."""

    def __init__(self, rows: list[dict[str, Any]], gone: set[tuple[str, ...]]) -> None:
        self.rows, self.gone = rows, gone
        self.ranked: list[int] = []
        self.checked: list[int] = []

    async def rank(self, f, scoring, *, window, order, counted, by_agent, ch):
        assert by_agent
        self.ranked.append(window)
        return self.rows[:window]

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM loom.conversation_states" in sql and params["org"] == "o"
        self.checked.append(len(params["keys"]))
        keys = [k for k in params["keys"] if tuple(k) in self.gone]
        columns = ("namespace", "thread_id", "agent", "msg_id")
        return [dict(zip(columns, k, strict=True)) for k in keys]


def _row(i: int, agent: str = "a", msg_id: str = "") -> dict[str, Any]:
    msg = msg_id or f"m{i}"
    return {"namespace": "n", "session_id": "t", "msg_id": msg, "h": 1, "agent": agent, "n": i}


def _gone(*rows: dict[str, Any]) -> set[tuple[str, ...]]:
    return {(r["namespace"], r["session_id"], r["agent"], r["msg_id"]) for r in rows}


async def _search(ranked: _Ranked, monkeypatch, *, window: int, cap: int):
    monkeypatch.setattr(session_lexical, "_rank", ranked.rank)
    f = SimpleNamespace(org="o")
    return await session_lexical.rank_live_conversations(
        f, None, window=window, order="relevance", cap=cap, ch=ranked
    )


async def test_a_search_ranks_once_and_checks_its_candidates_in_two_slices(monkeypatch):
    rows = [_row(i) for i in range(100)]
    ranked = _Ranked(rows, _gone(*rows[:3]))
    kept, short = await _search(ranked, monkeypatch, window=2, cap=500)
    assert [r["n"] for r in kept] == [3, 4] and short is False
    assert "agent" not in kept[0]
    assert ranked.ranked == [40] and ranked.checked == [4, 36]


async def test_a_live_copy_of_another_agents_compacted_turn_is_found(monkeypatch):
    """One agent compacted the turn and another logged the same text: the second copy is
    live, and the turn is listed once."""
    rows = [_row(0, "a", "m"), _row(1, "b", "m"), _row(2, "c", "m"), _row(3)]
    ranked = _Ranked(rows, _gone(rows[0]))
    kept, _ = await _search(ranked, monkeypatch, window=2, cap=500)
    assert [r["n"] for r in kept] == [1, 3]


async def test_a_search_whose_candidates_are_compacted_ranks_again_for_what_it_needs(
    monkeypatch,
):
    rows = [_row(i) for i in range(300)]
    ranked = _Ranked(rows, _gone(*rows[:25]))
    kept, short = await _search(ranked, monkeypatch, window=1, cap=500)
    assert [r["n"] for r in kept] == [25] and short is False
    # No live turn among the first 20: the next ranking asks for twice the window at that
    # share more, and checks only the 40 candidates not checked yet.
    assert ranked.ranked == [20, 60] and ranked.checked == [2, 18, 40]
    # Still none among the first 60: it ranks again, for 120 more.
    ranked = _Ranked(rows, _gone(*rows[:100]))
    kept, short = await _search(ranked, monkeypatch, window=1, cap=500)
    assert [r["n"] for r in kept] == [100] and short is False
    assert ranked.ranked == [20, 60, 180] and ranked.checked == [2, 18, 40, 120]


async def test_a_short_window_at_the_cap_is_reported_truncated(monkeypatch):
    rows = [_row(i) for i in range(30)]
    ranked = _Ranked(rows, _gone(*rows))
    assert await _search(ranked, monkeypatch, window=1, cap=20) == ([], True)
    # a ranking that came back short had every candidate: nothing is cut
    ranked = _Ranked(rows[:5], _gone(*rows[:5]))
    assert await _search(ranked, monkeypatch, window=1, cap=100) == ([], False)
    assert ranked.ranked == [20]


# --- the thread list ----------------------------------------------------------------------


def _ago(hours: int) -> str:
    at = datetime.now(UTC) - timedelta(hours=hours)
    return at.strftime("%Y-%m-%d %H:%M:%S")


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_thread_list_drops_an_emptied_thread_before_offset_and_limit(monkeypatch):
    """The newest thread's turns were all compacted: its rows carry no stamp, and the list
    starts at the next thread, on every page."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    turns = [("emptied", "e1", 1), ("emptied", "e2", 2), ("second", "s1", 3), ("third", "x1", 4)]
    values = ", ".join(
        f"('o', 'n', 'a', 't-{tid}', '{mid}', 'user', 'turn {mid}', '{_ago(h)}')"
        for tid, mid, h in turns
    )
    ch = LocalCH(
        ddl("conversations"),
        ddl("conversation_states"),
        "INSERT INTO loom.conversations (org, namespace, agent, thread_id, msg_id, role, "
        f"content, ts) VALUES {values}",
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
        f"tombstoned_at, ts, version) VALUES ('o', 'n', 't-emptied', 'a', 'e1', now(), "
        f"'{_ago(1)}', 1), ('o', 'n', 't-emptied', 'a', 'e2', now(), '{_ago(2)}', 1)",
    )

    async def page(offset: int) -> list[tuple[str, int]]:
        rows = await conversation_repo.recent_threads(
            "o", "n", window_days=30, limit=1, offset=offset, reach=everyone("n"), ch=ch
        )
        return [(r["thread_id"], r["msg_count"]) for r in rows]

    assert await page(0) == [("t-second", 1)]
    assert await page(1) == [("t-third", 1)]
    assert await page(2) == []
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert await page(0) == [("t-emptied", 2)]  # ClickHouse-only reads the stamp alone


def _inserted(rows: list[tuple[str, str, int]], *, stamped: bool = False) -> str:
    """Turns of agent `a`, each (thread_id, msg_id, hours ago); `stamped` as
    ClickHouse-only removes them."""
    at = "now()" if stamped else "NULL"
    values = ", ".join(
        f"('o', 'n', 'a', '{tid}', '{mid}', 'user', 'turn {mid}', '{_ago(h)}', {at})"
        for tid, mid, h in rows
    )
    return (
        "INSERT INTO loom.conversations (org, namespace, agent, thread_id, msg_id, role, "
        f"content, ts, tombstoned_at) VALUES {values}"
    )


def _tombstones(rows: list[tuple[str, str, int]]) -> str:
    values = ", ".join(
        f"('o', 'n', '{tid}', 'a', '{mid}', now(), '{_ago(h)}', 1)" for tid, mid, h in rows
    )
    return (
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
        f"tombstoned_at, ts, version) VALUES {values}"
    )


async def _listed(ch: LocalCH, *, limit: int, offset: int = 0) -> list[tuple[str, int, str]]:
    rows = await conversation_repo.recent_threads(
        "o", "n", window_days=30, limit=limit, offset=offset, reach=everyone("n"), ch=ch
    )
    return [(r["thread_id"], r["msg_count"], r["last_content"]) for r in rows]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_the_thread_list_counts_the_whole_thread_in_both_modes(monkeypatch):
    """A thread with turns older than the window: its count and last turn cover the whole
    thread, and its raw count and first seen the window alone, as ClickHouse-only reads
    them. A thread whose only turn in the window was removed is not listed, however live its
    older turns."""
    live = [
        ("t-A", "a1", 1),
        ("t-A", "a2", 40 * 24),
        ("t-A", "a3", 41 * 24),
        ("t-B", "b1", 40 * 24),
    ]
    removed = [("t-B", "b2", 2)]
    stores = {
        True: LocalCH(
            ddl("conversations"),
            ddl("conversation_states"),
            _inserted([*live, *removed]),
            _tombstones(removed),
        ),
        False: LocalCH(ddl("conversations"), _inserted(live), _inserted(removed, stamped=True)),
    }
    for heads, ch in stores.items():
        monkeypatch.setattr(pg, "enabled", lambda heads=heads: heads)
        assert await _listed(ch, limit=5) == [("t-A", 3, "turn a1")]
        rows = await conversation_repo.recent_threads(
            "o", "n", window_days=30, limit=5, count_turns=False, reach=everyone("n"), ch=ch
        )
        assert [(r["thread_id"], r["msg_count"]) for r in rows] == [("t-A", 1)]
        assert rows[0]["first_seen"] == rows[0]["last_seen"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_a_thread_whose_newest_turns_were_removed_takes_its_place_by_its_live_ones(
    monkeypatch,
):
    """Threads A and B rank first by their unstamped rows, but their newest turns were
    removed: the newer live turn of C comes first on every page, as ClickHouse-only
    lists it."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    removed = [("t-A", "a2", 1), ("t-B", "b2", 2)]
    ch = LocalCH(
        ddl("conversations"),
        ddl("conversation_states"),
        _inserted([("t-A", "a1", 100), ("t-B", "b1", 90), ("t-C", "c1", 50), *removed]),
        _tombstones(removed),
    )
    assert [t for t, _, _ in await _listed(ch, limit=1)] == ["t-C"]
    assert [t for t, _, _ in await _listed(ch, limit=1, offset=1)] == ["t-B"]
    assert [t for t, _, _ in await _listed(ch, limit=10)] == ["t-C", "t-B", "t-A"]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    stamped = LocalCH(
        ddl("conversations"),
        _inserted([("t-A", "a1", 100), ("t-B", "b1", 90), ("t-C", "c1", 50)]),
        _inserted(removed, stamped=True),
    )
    assert [t for t, _, _ in await _listed(stamped, limit=10)] == ["t-C", "t-B", "t-A"]


class _Threads:
    """A ClickHouse client for the thread list under the Postgres authority: the candidate
    read and the check of their live turns answer `rows`, and the read of the page's threads
    whole records the threads it asks for."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows
        self.whole: list[list[str]] = []

    async def query_all(self, sql: str, params: dict[str, Any], **_: Any) -> list[dict[str, Any]]:
        if "LIMIT {asked:UInt32}" in sql:
            return self.rows
        if "count() AS msg_count" in sql:
            return [r for r in self.rows if r["thread_id"] in params["tids"]]
        self.whole.append(list(params["tids"]))
        return [{"thread_id": t, "n": 9, "last_turn": ("a", "user", t)} for t in params["tids"]]


async def test_the_thread_list_reads_only_its_page_whole_and_only_when_asked(monkeypatch):
    """The page comes from the check of the candidates; the count and the last turn read the
    page's threads whole, and nothing when the caller asks for neither."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    rows = [
        {"thread_id": f"t{i}", "msg_count": i, "first_seen": AT, "last_seen": AT - timedelta(i)}
        for i in (1, 2, 3)
    ]

    async def listed(**fields: bool) -> list[tuple[str, int, str]]:
        page = await conversation_repo.recent_threads(
            "o", "n", window_days=30, limit=1, offset=1, reach=everyone("n"), ch=ch, **fields
        )
        return [(r["thread_id"], r["msg_count"], r["last_content"]) for r in page]

    ch = _Threads(rows)
    assert await listed() == [("t2", 9, "t2")]
    assert ch.whole == [["t2"]]
    ch = _Threads(rows)
    assert await listed(count_turns=False, last_turn=False) == [("t2", 2, "")]
    assert ch.whole == []
