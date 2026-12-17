"""The grant cache's watermark under the Postgres authority: generations bumped in the
change's transaction, notices sent after its commit, and each web process's listener
(server/core/pg_generations.py, server/core/pg_listen.py, server/core/grant_cache.py);
and ClickHouse-only's watermark as it was."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator
from typing import Any

import pytest

from server import boot
from server.core import grant_cache, pg, pg_generations, pg_listen
from server.core.grant_cache import COLLECTIONS, GRANTS, GROUPS, NAMESPACES, GrantMap
from server.settings import settings

ORG = "acme"


class _Conn:
    """One transaction's connection: its statements go to the shared log."""

    def __init__(self, store: _PG, name: str) -> None:
        self.store, self.name = store, name
        self.staged: dict[tuple[str, str], int] = {}

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.store.log.append((self.name, sql, args))
        if sql == pg_generations._BUMP:
            org, kind = args
            key = (org, kind)
            self.staged[key] = self.staged.get(key, self.store.generations.get(key, 0)) + 1
            return self.staged[key]
        return None

    async def execute(self, sql: str, *args: Any) -> str:
        self.store.log.append((self.name, sql, args))
        return ""


class _PG:
    """`pg.transaction` and `pg.execute` with no Postgres behind them, recording every
    statement by the transaction that sent it ('pool' for a statement of its own)."""

    def __init__(self) -> None:
        self.log: list[tuple[str, str, tuple[Any, ...]]] = []
        self.generations: dict[tuple[str, str], int] = {}
        self.notices: list[str] = []
        self.commits = 0
        self.commit_held: asyncio.Event | None = None
        self.committing = asyncio.Event()
        self.commit_error: BaseException | None = None
        self.notify_errors = 0

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[_Conn]:
        conn = _Conn(self, f"tx{self.commits + 1}")
        yield conn
        self.log.append((conn.name, "COMMIT", ()))
        self.committing.set()
        if self.commit_held is not None:
            await self.commit_held.wait()
        if self.commit_error is not None:
            raise self.commit_error
        self.commits += 1
        self.generations.update(conn.staged)
        self.on_commit()

    def on_commit(self) -> None:
        pass

    async def execute(self, sql: str, *args: Any) -> str:
        self.log.append(("pool", sql, args))
        if "pg_notify" in sql:
            if self.notify_errors:
                self.notify_errors -= 1
                raise pg.PostgresUnavailableError("down")
            self.notices.extend(args[1])
        return ""

    def statements(self, name: str) -> list[str]:
        return [sql for who, sql, _ in self.log if who == name]


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _PG:
    fake = _PG()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", fake.transaction)
    monkeypatch.setattr(pg, "execute", fake.execute)
    grant_cache.clear()
    yield fake
    grant_cache.clear()


def _kinds(store: _PG, name: str) -> list[str]:
    return [args[1] for who, sql, args in store.log if who == name and "cache_generations" in sql]


def _no_notify_in(store: _PG, name: str) -> None:
    assert not any("pg_notify" in sql or "NOTIFY" in sql for sql in store.statements(name))


async def test_a_change_under_postgres_bumps_its_generation_and_the_policy_then_notifies(
    store: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import ch

    def no_clickhouse() -> Any:
        raise AssertionError("a change under Postgres writes no acl_versions row")

    monkeypatch.setattr(ch, "get_client", no_clickhouse)
    await grant_cache.changed(ORG, ["alice"], kind=GROUPS)
    statements = store.statements("tx1")
    assert statements[0] == pg_generations._BUMP
    assert "pg_advisory_xact_lock" in statements[1]
    assert "loom.scope_generations" in statements[2]
    assert statements[3] == "COMMIT"
    _no_notify_in(store, "tx1")
    # After the commit, in a statement of its own that waits for no standby.
    ((where, sql, args),) = [entry for entry in store.log if "pg_notify" in entry[1]]
    assert where == "pool" and store.log.index((where, sql, args)) > store.log.index(
        ("tx1", "COMMIT", ())
    )
    assert "set_config('synchronous_commit', 'off', true)" in sql
    assert store.notices == [f"groups:1:{ORG}"]


async def test_a_change_drops_this_process_s_entries_even_when_its_bump_fails(
    store: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    dropped: list[tuple[str, str]] = []
    monkeypatch.setattr(
        grant_cache, "invalidate", lambda org, _s=None, *, kind: dropped.append((org, kind))
    )
    store.commit_error = pg.PostgresUnavailableError("down")
    with pytest.raises(pg.PostgresUnavailableError):
        await grant_cache.changed(ORG, kind=COLLECTIONS)
    assert dropped == [(ORG, COLLECTIONS)] and store.notices == []


async def test_a_head_transaction_takes_heads_then_generations_by_kind_then_the_policy(
    store: _PG,
) -> None:
    """Register, collection.create, an account's deactivation and a claim release change
    several kinds in one transaction: every such transaction locks in the same order."""
    async with grant_cache.writing() as tx:
        await tx.conn.execute("INSERT INTO loom.namespaces VALUES (1)")
        tx.changing(ORG, kind=NAMESPACES, namespace="team")
        await tx.conn.execute("INSERT INTO loom.namespace_grants VALUES (1)")
        tx.changing(ORG, ["alice"], kind=GRANTS)
        tx.changing(ORG, kind=COLLECTIONS)
        _no_notify_in(store, "tx1")
    statements = store.statements("tx1")
    assert statements[:2] == [
        "INSERT INTO loom.namespaces VALUES (1)",
        "INSERT INTO loom.namespace_grants VALUES (1)",
    ]
    assert _kinds(store, "tx1") == [COLLECTIONS, GRANTS, NAMESPACES]
    assert "pg_advisory_xact_lock" in statements[5] and statements[-1] == "COMMIT"
    _no_notify_in(store, "tx1")
    assert store.notices == [
        f"collections:1:{ORG}:team",
        f"grants:1:{ORG}:team",
        f"namespaces:1:{ORG}:team",
    ]


async def test_a_registry_change_alone_moves_no_policy(store: _PG) -> None:
    async with grant_cache.writing() as tx:
        tx.changing(ORG, kind=NAMESPACES, namespace="a")
        tx.changing(ORG, kind=NAMESPACES, namespace="b")
    assert not any("pg_advisory_xact_lock" in s for s in store.statements("tx1"))
    # Two names: the notice names none, which drops the org's snapshots whole.
    assert store.notices == [f"namespaces:1:{ORG}"]


async def test_a_rolled_back_head_transaction_drops_nothing_and_sends_nothing(
    store: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    dropped: list[str] = []
    monkeypatch.setattr(grant_cache, "invalidate", lambda org, *_a, **_k: dropped.append(org))
    with pytest.raises(ValueError):
        async with grant_cache.writing() as tx:
            tx.changing(ORG)
            raise ValueError("refused")
    assert dropped == [] and store.notices == []


async def test_a_commit_whose_outcome_is_unknown_drops_here_and_sends_no_notice(
    store: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    dropped: list[str] = []
    monkeypatch.setattr(grant_cache, "invalidate", lambda org, *_a, **_k: dropped.append(org))
    store.commit_error = pg.PostgresUnavailableError("lost", outcome_unknown=True)
    with pytest.raises(pg.PostgresUnavailableError):
        async with grant_cache.writing() as tx:
            tx.changing(ORG, ["alice"])
    assert dropped == [ORG] and store.notices == []


async def test_a_read_between_the_head_write_and_its_commit_is_not_kept(
    store: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no listener, the writer's own process serves its change once the write
    returns: its entries are dropped after the commit, not before it."""
    committed = {"team": 1}
    written = {"team": 3}

    async def read(org: str, subject: str) -> GrantMap:
        return GrantMap(ranks=dict(committed), spellings=frozenset({subject}))

    monkeypatch.setattr(grant_cache, "_read", read)
    monkeypatch.setattr(store, "on_commit", lambda: committed.update(written))
    store.commit_held = asyncio.Event()

    async def write() -> None:
        async with grant_cache.writing() as tx:
            await tx.conn.execute("UPDATE loom.namespace_grants SET role = 'admin'")
            tx.changing(ORG, ["alice"])

    writer = asyncio.create_task(write())
    await store.committing.wait()
    assert (await grant_cache.grant_map(ORG, "alice")).rank("team") == 1
    store.commit_held.set()
    await writer
    assert (await grant_cache.grant_map(ORG, "alice")).rank("team") == 3


async def test_a_notice_that_fails_twice_is_logged_and_the_change_still_returns(
    store: _PG, caplog: pytest.LogCaptureFixture
) -> None:
    store.notify_errors = 2
    await grant_cache.changed(ORG)
    assert store.notices == [] and "not sent" in caplog.text
    store.notify_errors = 1
    await grant_cache.changed(ORG)
    assert store.notices == [f"grants:2:{ORG}"]


# -- the blacklist's generation -----------------------------------------------------------


@pytest.fixture
def no_watermark(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The blacklist guard with its ClickHouse watermark insert refused: its module's own
    `get_client`, which it bound when it loaded, and the store's insert."""
    from server.memory.app import blacklist_guard

    def no_clickhouse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a blacklist change under Postgres writes no blacklist_version row")

    monkeypatch.setattr(blacklist_guard, "get_client", no_clickhouse)
    monkeypatch.setattr(blacklist_guard._repo, "insert_version", no_clickhouse)
    return blacklist_guard


async def test_a_blacklist_change_bumps_its_org_s_generation_and_policy_then_notifies(
    store: _PG, no_watermark: Any
) -> None:
    await no_watermark._bump_version("add:x", org=ORG)
    tx = [(sql, args) for who, sql, args in store.log if who == "tx1"]
    assert tx[0] == (pg_generations._BUMP, (ORG, "blacklist"))
    assert "pg_advisory_xact_lock" in tx[1][0] and tx[1][1] == (ORG, "*")
    assert "loom.scope_generations" in tx[2][0] and tx[2][1] == (ORG, "*")
    assert tx[3][0] == "COMMIT" and len(tx) == 4
    ((where, sql, _),) = [entry for entry in store.log if "pg_notify" in entry[1]]
    assert where == "pool" and store.notices == [f"blacklist:1:{ORG}"]
    # A global pattern, stored under org '*', moves the deployment's generation and policy.
    await no_watermark._bump_version("add:g", org="*")
    tx = [(sql, args) for who, sql, args in store.log if who == "tx2"]
    assert tx[0] == (pg_generations._BUMP, ("", "blacklist")) and tx[2][1] == ("", "*")
    assert store.notices[-1] == "blacklist:1:"


async def test_a_blacklist_change_whose_commit_fails_sends_no_notice(
    store: _PG, no_watermark: Any
) -> None:
    store.commit_error = pg.PostgresUnavailableError("down")
    with pytest.raises(pg.PostgresUnavailableError):
        await no_watermark._bump_version("add:x", org=ORG)
    assert store.notices == [] and not any("pg_notify" in sql for _, sql, _ in store.log)


async def test_a_blacklist_change_whose_notice_fails_twice_fails(
    store: _PG, no_watermark: Any, caplog: pytest.LogCaptureFixture
) -> None:
    store.notify_errors = 2
    with pytest.raises(pg.PostgresUnavailableError):
        await no_watermark._bump_version("add:x", org=ORG)
    assert store.commits == 1 and store.notices == []
    # Without `strict` the second failure is logged and the caller returns.
    store.notify_errors = 2
    await pg_generations.notify([f"blacklist:1:{ORG}"])
    assert "not sent" in caplog.text
    store.notify_errors = 1
    await no_watermark._bump_version("add:y", org=ORG)
    assert store.notices == [f"blacklist:2:{ORG}"]


def test_the_generation_seen_is_the_one_a_notice_or_a_whole_read_set() -> None:
    grant_cache.clear()
    assert grant_cache.seen_generation(ORG, "blacklist") == 0
    grant_cache.generation_heard(ORG, "blacklist", 3)
    assert grant_cache.seen_generation(ORG, "blacklist") == 3
    grant_cache.generations_read([(ORG, "blacklist", 5), ("", "blacklist", 1)])
    assert grant_cache.seen_generation(ORG, "blacklist") == 5
    assert grant_cache.seen_generation("", "blacklist") == 1
    grant_cache.clear()
    assert grant_cache.seen_generation(ORG, "blacklist") == 0


# -- the marks ----------------------------------------------------------------------------


@pytest.fixture
def marks() -> Any:
    grant_cache.clear()
    grant_cache.heard()
    yield grant_cache._marks
    grant_cache.clear()


@pytest.fixture
def hooks(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str | None]]:
    called: list[tuple[str, str | None]] = []
    monkeypatch.setattr(grant_cache, "_namespace_hooks", [lambda o, n: called.append((o, n))])
    return called


def test_a_higher_generation_moves_the_mark_and_a_lower_one_does_not(marks: Any) -> None:
    grant_cache.generation_heard(ORG, GRANTS, 2)
    assert marks[(ORG, GRANTS)] == 1
    grant_cache.generation_heard(ORG, GRANTS, 1)  # late
    grant_cache.generation_heard(ORG, GRANTS, 2)  # already seen
    assert marks[(ORG, GRANTS)] == 1
    grant_cache.generation_heard(ORG, GRANTS, 3)
    assert marks[(ORG, GRANTS)] == 2 and (ORG, GROUPS) not in marks


def test_a_named_registry_notice_goes_to_the_hooks_and_moves_no_mark(
    marks: Any, hooks: list[tuple[str, str | None]]
) -> None:
    grant_cache.generations_read([(ORG, NAMESPACES, 4)])
    assert hooks == [(ORG, None)]  # the first read of the org names nothing
    before = dict(marks)
    grant_cache.generation_heard(ORG, NAMESPACES, 5, "team:a")
    assert hooks[1:] == [(ORG, "team:a")] and marks == before
    assert grant_cache._seen[(ORG, NAMESPACES)] == 5
    # A name-only notice counts nothing.
    grant_cache.generation_heard(ORG, NAMESPACES, 0, "bench-1")
    assert hooks[2:] == [(ORG, "bench-1")] and grant_cache._seen[(ORG, NAMESPACES)] == 5


def test_a_named_notice_that_skips_a_generation_drops_the_org_whole(
    marks: Any, hooks: list[tuple[str, str | None]]
) -> None:
    grant_cache.generations_read([(ORG, NAMESPACES, 4)])
    before = marks[(ORG, NAMESPACES)]
    grant_cache.generation_heard(ORG, NAMESPACES, 6, "team")
    assert hooks[1:] == [(ORG, None), (ORG, "team")]
    assert marks[(ORG, NAMESPACES)] == before + 1


def test_a_read_moves_the_marks_that_moved_and_drops_a_moved_registry_whole(
    marks: Any, hooks: list[tuple[str, str | None]]
) -> None:
    grant_cache.generations_read([(ORG, GRANTS, 1), (ORG, NAMESPACES, 1), ("other", GRANTS, 1)])
    before, hooks[:] = dict(marks), []
    grant_cache.generations_read([(ORG, GRANTS, 3), (ORG, NAMESPACES, 2), ("other", GRANTS, 1)])
    assert marks[(ORG, GRANTS)] == before[(ORG, GRANTS)] + 1
    assert marks[("other", GRANTS)] == before[("other", GRANTS)]
    assert hooks == [(ORG, None)]


async def test_a_writer_s_registry_change_reaches_its_own_hooks_after_the_commit(
    store: _PG, hooks: list[tuple[str, str | None]], monkeypatch: pytest.MonkeyPatch
) -> None:
    at_commit: list[list[tuple[str, str | None]]] = []
    monkeypatch.setattr(store, "on_commit", lambda: at_commit.append(list(hooks)))
    async with grant_cache.writing() as tx:
        tx.changing(ORG, kind=NAMESPACES, namespace="team")
    assert at_commit == [[]] and hooks == [(ORG, "team")]


# -- the listener -------------------------------------------------------------------------


class _Session:
    """A listen session: what it was asked, and the notices the test delivers."""

    def __init__(self, rows: list[dict[str, Any]], *, delivers: bool = True) -> None:
        self.rows, self.delivers = rows, delivers
        self.callback: Any = None
        self.ended: Any = None
        self.pings = 0
        self.ping_error: BaseException | None = None

    def add_termination_listener(self, callback: Any) -> None:
        self.ended = callback

    async def add_listener(self, channel: str, callback: Any) -> None:
        assert channel == "loom_generation"
        self.callback = callback

    async def fetch(self, sql: str, *_a: Any, timeout: float) -> list[dict[str, Any]]:  # noqa: ASYNC109 — asyncpg's API
        assert sql == pg_generations.READ_ALL
        return list(self.rows)

    async def fetchval(self, sql: str, *, timeout: float) -> int:  # noqa: ASYNC109 — asyncpg's API
        assert sql == "SELECT 1"
        self.pings += 1
        if self.ping_error is not None:
            raise self.ping_error
        return 1

    def notify(self, payload: str) -> None:
        if self.delivers:
            self.callback(self, 1, "loom_generation", payload)


@pytest.fixture
def listening(monkeypatch: pytest.MonkeyPatch) -> Any:
    """The listener over fake sessions, opened in turn; the pool's statements recorded."""
    monkeypatch.setattr(settings, "acl_watermark_poll_seconds", 0.02)
    monkeypatch.setattr(settings, "acl_watermark_max_stale_seconds", 0.2)
    monkeypatch.setattr(pg_listen, "_FIRST_DELAY_S", 0.01)
    state = type("S", (), {})()
    state.sessions, state.pool, state.table = [], [], []

    @contextlib.asynccontextmanager
    async def listen_session() -> AsyncIterator[_Session]:
        session = state.sessions[len(state.opened)]
        state.opened.append(session)
        yield session

    async def execute(sql: str, *args: Any) -> str:
        state.pool.append(sql)
        for payload in args[1]:
            for session in state.opened[-1:]:
                session.notify(payload)
        return ""

    async def fetch(sql: str, *_a: Any) -> list[dict[str, Any]]:
        state.pool.append(sql)
        return list(state.table)

    state.opened = []
    monkeypatch.setattr(pg, "listen_session", listen_session)
    monkeypatch.setattr(pg, "execute", execute)
    monkeypatch.setattr(pg, "fetch", fetch)
    grant_cache.clear()
    yield state
    grant_cache.clear()


def _row(org: str, kind: str, generation: int) -> dict[str, Any]:
    return {"org": org, "kind": kind, "generation": generation}


async def _until(condition: Any) -> None:
    async with asyncio.timeout(5):
        while not condition():  # noqa: ASYNC110 — the listener's task changes it
            await asyncio.sleep(0.005)


async def test_a_verified_session_moves_marks_on_notices_and_pings_when_quiet(
    listening: Any,
) -> None:
    session = _Session([_row(ORG, GRANTS, 1)])
    listening.sessions.append(session)
    task = pg_listen.start()
    try:
        await _until(lambda: grant_cache._marks.get((ORG, GRANTS)) == 1)
        session.notify(f"grants:2:{ORG}")
        await _until(lambda: grant_cache._marks.get((ORG, GRANTS)) == 2)
        await _until(lambda: session.pings >= 2)
        assert grant_cache.fresh()
        # The probe took a notice's statement, which waits for no standby, and a verified
        # session polls nothing on the pool.
        assert listening.pool == [pg_generations._NOTIFY]
    finally:
        task.cancel()


async def test_a_session_whose_probe_never_arrives_polls_on_the_pool(
    listening: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A transaction-mode pooler accepts LISTEN and delivers nothing."""
    listening.sessions.append(_Session([], delivers=False))
    listening.table = [_row(ORG, GRANTS, 1)]
    task = pg_listen.start()
    try:
        await _until(lambda: grant_cache._marks.get((ORG, GRANTS)) == 1)
        listening.table = [_row(ORG, GRANTS, 2)]
        await _until(lambda: grant_cache._marks.get((ORG, GRANTS)) == 2)
        await _until(lambda: "hears no notices" in caplog.text)
        assert grant_cache.fresh()
    finally:
        task.cancel()


async def test_a_session_the_server_ends_reopens_and_reads_what_moved_meanwhile(
    listening: Any,
) -> None:
    first = _Session([_row(ORG, GRANTS, 1)])
    listening.sessions += [first, _Session([_row(ORG, GRANTS, 4), _row(ORG, GROUPS, 1)])]
    listening.table = [_row(ORG, GRANTS, 1)]
    task = pg_listen.start()
    try:
        await _until(lambda: first.callback is not None and grant_cache.fresh())
        first.ended(first)  # pg_terminate_backend
        await _until(lambda: len(listening.opened) == 2)
        await _until(lambda: grant_cache._marks.get((ORG, GROUPS)) == 1)
        assert grant_cache._seen[(ORG, GRANTS)] == 4
    finally:
        task.cancel()


async def test_a_failed_ping_closes_the_session(listening: Any) -> None:
    first = _Session([])
    first.ping_error = ConnectionError("gone")
    listening.sessions += [first, _Session([])]
    task = pg_listen.start()
    try:
        await _until(lambda: len(listening.opened) == 2)
    finally:
        task.cancel()


def test_marks_go_stale_with_nothing_heard(marks: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "acl_watermark_max_stale_seconds", 5.0)
    assert grant_cache.fresh()
    monkeypatch.setattr(grant_cache, "_polled_at", time.monotonic() - 6.0)
    assert not grant_cache.fresh()
    assert grant_cache._writes(ORG, GRANTS) < 0  # nothing cached is served


async def test_a_notice_that_does_not_parse_moves_nothing(marks: Any) -> None:
    pg_listen._heard("grants:x:acme")
    pg_listen._heard("grants")
    assert marks == {}


async def test_one_listen_session_a_process(monkeypatch: pytest.MonkeyPatch) -> None:
    opened: list[int] = []

    async def connect(**kwargs: Any) -> Any:
        opened.append(kwargs["statement_timeout_ms"])
        return object()

    async def close(_conn: Any) -> None:
        pass

    monkeypatch.setattr(pg, "connect_dedicated", connect)
    monkeypatch.setattr(pg, "_close", close)
    async with pg.listen_session():
        with pytest.raises(RuntimeError, match="one listen session"):
            async with pg.listen_session():
                pass
    async with pg.listen_session():
        pass
    assert opened == [settings.pg_statement_timeout_ms] * 2


# -- boot and ClickHouse-only -------------------------------------------------------------


@pytest.mark.parametrize("postgres", [True, False])
async def test_a_web_process_watches_the_watermark_of_its_mode(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    from unittest.mock import AsyncMock

    from server.auth import keyring, revocation

    calls: list[str] = []
    for mod in (revocation, keyring):
        monkeypatch.setattr(mod, "start_refresh_loop", lambda *_a: "loop")
    monkeypatch.setattr(revocation, "load_at_boot", AsyncMock())
    monkeypatch.setattr(keyring, "refresh", AsyncMock())
    monkeypatch.setattr(pg, "enabled", lambda: postgres)

    async def note(what: str) -> None:
        calls.append(what)

    monkeypatch.setattr(pg_listen, "poll", lambda: note("pg_listen.poll"))
    monkeypatch.setattr(pg_listen, "start", lambda: "listener")
    monkeypatch.setattr(grant_cache, "poll", lambda: note("grant_cache.poll"))
    monkeypatch.setattr(grant_cache, "start_poll_loop", lambda *_a: "poll loop")
    loops = await boot.start_token_state()
    if postgres:
        assert calls == ["pg_listen.poll"] and loops[2] == "listener"
    else:
        assert calls == ["grant_cache.poll"] and loops[2] == "poll loop"


async def test_clickhouse_only_keeps_its_watermark_statements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No Postgres statement and main's ClickHouse statements, byte for byte."""
    from server.core import ch

    inserts: list[tuple[str, dict[str, Any]]] = []
    reads: list[str] = []

    class _CH:
        async def insert(
            self, table: str, rows: list[Any], *, settings: dict[str, Any] | None = None
        ) -> None:
            inserts.append((table, settings))

        async def query_all(self, sql: str) -> list[Any]:
            reads.append(sql)
            return []

    def no_postgres(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("ClickHouse-only opens no Postgres session")

    from server.memory.app import blacklist_guard

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(ch, "get_client", _CH)
    monkeypatch.setattr(blacklist_guard, "get_client", _CH)
    for name in ("transaction", "execute", "fetch", "connection", "listen_session"):
        monkeypatch.setattr(pg, name, no_postgres)
    grant_cache.clear()
    await grant_cache.changed(ORG, ["alice"])
    await grant_cache.poll()
    await blacklist_guard._bump_version("add:x", org=ORG)
    assert inserts == [
        (
            "loom.acl_versions",
            {"async_insert": 0, "wait_for_async_insert": 1, "insert_deduplicate": 0},
        ),
        ("loom.blacklist_version", None),
    ]
    assert reads == [
        "SELECT org, kind, sum(changes) AS n FROM loom.acl_versions GROUP BY org, kind"
    ]
    grant_cache.clear()
