"""The ClickHouse client asks for the filesystem cache on every session — the
setting behind a 20× search-latency swing on Cloud services whose profile
ships it off — and the knob to turn that off exists."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest

import server.core.ch as ch_mod
from server.core import ch_writes
from server.core.cell_ch import WHOLE_SETTINGS
from server.memory.store import refusals
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH


async def test_query_all_keeps_its_statement_settings_through_the_driver(monkeypatch):
    seen = []

    class Driver:
        async def query(self, sql, parameters, settings, **kwargs):
            seen.append((sql, parameters, settings))
            return SimpleNamespace(column_names=["v"], result_rows=[(1,)], summary={})

    async def guarded(*args, **kwargs):
        return None

    client = ch_mod.CHClient()
    monkeypatch.setattr(type(client), "client", property(lambda self: Driver()))
    monkeypatch.setattr(ch_mod, "guard_pending_schema", guarded)
    result = await client.query_all(
        "SELECT {v:UInt8} AS v", params={"v": 1}, settings={"allow_experimental_ai_functions": 1}
    )
    assert result == [{"v": 1}]
    assert seen[0][1] == {"v": 1}
    assert seen[0][2]["allow_experimental_ai_functions"] == 1


@pytest.mark.asyncio
async def test_session_settings_enable_filesystem_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    async def _fake_get_async_client(**kw: Any) -> Any:
        captured.update(kw)

        class _C:
            async def close(self) -> None: ...

        return _C()

    monkeypatch.setattr(ch_mod.clickhouse_connect, "get_async_client", _fake_get_async_client)
    c = ch_mod.CHClient()
    await c.connect()
    assert captured["settings"]["enable_filesystem_cache"] == 1
    # Committed writes are synchronous (the async
    # buffer does not batch at loom's write rates); block dedup stays off.
    assert captured["settings"]["async_insert"] == 0
    assert captured["settings"]["wait_for_async_insert"] == 1
    assert captured["settings"]["insert_deduplicate"] == 0
    # Every session reads and writes UTC, whatever the server's <timezone>.
    assert captured["settings"]["session_timezone"] == "UTC"
    # ...and reads a bare DateTime in the client's zone (UTC), not the host's.
    assert captured["tz_source"] == "server"
    # Text parsed into the JSON type keeps a string that reads as a date as a string.
    assert captured["settings"]["input_format_try_infer_dates"] == 0
    assert captured["settings"]["input_format_try_infer_datetimes"] == 0


@pytest.mark.asyncio
async def test_keepalive_timeout_reaches_the_connector(monkeypatch: pytest.MonkeyPatch) -> None:
    """The pool closes idle connections before the Cloud load
    balancer does; the knob is passed to the async client."""
    captured: dict[str, Any] = {}

    async def _fake_get_async_client(**kw: Any) -> Any:
        captured.update(kw)

        class _C:
            async def close(self) -> None: ...

        return _C()

    monkeypatch.setattr(ch_mod.clickhouse_connect, "get_async_client", _fake_get_async_client)
    monkeypatch.setattr(settings, "ch_keepalive_timeout", 7.5)
    await ch_mod.CHClient().connect()
    assert captured["keepalive_timeout"] == 7.5
    # Streaming reads and heartbeats have connections of their own beside the pool.
    assert (
        captured["connector_limit"]
        == settings.ch_pool_maxsize + ch_mod.STREAM_SLOTS + ch_mod.HEARTBEAT_SLOTS
    )


@pytest.mark.asyncio
async def test_an_unbounded_pool_leaves_the_connector_unbounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    async def _fake_get_async_client(**kw: Any) -> Any:
        captured.update(kw)
        return SimpleNamespace()

    monkeypatch.setattr(ch_mod.clickhouse_connect, "get_async_client", _fake_get_async_client)
    monkeypatch.setattr(settings, "ch_pool_maxsize", 0)
    await ch_mod.CHClient().connect()
    assert captured["connector_limit"] == captured["connector_limit_per_host"] == 0


def test_async_inserts_are_deduplicated_by_token_only() -> None:
    """Fire-and-forget and batched inserts both turn the async dedup switch on
    with the batch's token, so the check is by token, never by content."""
    ff = ch_writes.dedup_settings("t", {"async_insert": 1, "wait_for_async_insert": 0})
    assert ff == {
        "async_insert": 1,
        "wait_for_async_insert": 0,
        "insert_deduplication_token": "t",
        "async_insert_deduplicate": 1,
    }
    batched = ch_writes.dedup_settings("t", {"async_insert": 1, "wait_for_async_insert": 1})
    assert batched["async_insert_deduplicate"] == 1
    assert batched["insert_deduplication_token"] == "t"
    assert "insert_deduplicate" not in batched


def test_batched_inserts_wait_for_their_part_and_read_the_wait_bounds_per_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A batched insert is answered once its part is written, and its wait bounds
    are read at call time (live settings); a minimum above the maximum is capped."""
    monkeypatch.setattr(settings, "ch_batched_inserts", True)
    monkeypatch.setattr(settings, "ch_batched_insert_wait_min_ms", 10)
    monkeypatch.setattr(settings, "ch_batched_insert_wait_max_ms", 50)
    assert ch_writes.batched_insert_settings() == {
        "async_insert": 1,
        "wait_for_async_insert": 1,
        "async_insert_use_adaptive_busy_timeout": 1,
        "async_insert_busy_timeout_min_ms": 10,
        "async_insert_busy_timeout_max_ms": 50,
        "async_insert_max_query_number": 10_000,
    }
    monkeypatch.setattr(settings, "ch_batched_insert_wait_min_ms", 80)
    s = ch_writes.batched_insert_settings()
    assert s["async_insert_busy_timeout_min_ms"] == 50 == s["async_insert_busy_timeout_max_ms"]
    # A retried batch still lands once: the token goes through the async switch.
    token = ch_writes.dedup_settings("t", s)
    assert token["async_insert_deduplicate"] == 1 and token["insert_deduplication_token"] == "t"


def test_background_inserts_take_the_longer_wait_and_ignore_the_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An insert no request waits on waits up to the background bound; with
    `ch_batched_inserts` off a batched insert is sent committed, read per call, and
    `async_insert_settings` keeps its bounds either way."""
    monkeypatch.setattr(settings, "ch_batched_inserts", True)
    monkeypatch.setattr(settings, "ch_batched_insert_wait_min_ms", 10)
    monkeypatch.setattr(settings, "ch_batched_insert_wait_max_ms", 50)
    monkeypatch.setattr(settings, "ch_batched_insert_background_wait_max_ms", 200)
    s = ch_writes.async_insert_settings(background=True)
    assert s["async_insert"] == 1 and s["async_insert_busy_timeout_max_ms"] == 200
    assert s["async_insert_busy_timeout_min_ms"] == 10
    assert ch_writes.batched_insert_settings() == ch_writes.async_insert_settings() != s
    monkeypatch.setattr(settings, "ch_batched_inserts", False)
    committed = {"async_insert": 0, "wait_for_async_insert": 1}
    assert ch_writes.batched_insert_settings() == committed
    assert ch_writes.async_insert_settings(background=True) == s
    assert ch_writes.async_insert_settings()["async_insert_busy_timeout_max_ms"] == 50


VIEW_SETTING = "deduplicate_blocks_in_dependent_materialized_views"


class _Inserts:
    """A client that keeps the table and settings of each insert."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any] | None]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        return []

    async def insert(self, table: str, rows: Any, settings: Any = None, **_: Any) -> None:
        self.sent.append((table, settings))


async def test_memory_insert_sends_the_view_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    """The `loom.memory` insert pins the setting that deduplicates a retried block in
    the tables its views fill, so the server's profile does not decide it. The
    embedding insert, whose table has no view, sends the committed settings alone."""
    from server.memory import store as M

    assert ch_writes.mirrored_insert_settings() == {
        **ch_writes.committed_insert_settings(),
        VIEW_SETTING: 1,
    }
    row = {**dict.fromkeys(M.MEMORY_PERSISTED_COLS), "org": "o", "namespace": "n"}
    row.update(memory_key="k", version=1)
    ch = _Inserts()
    assert await M.insert_memory_versions([row], ch=ch) == 1
    assert ch.sent == [("loom.memory", ch_writes.mirrored_insert_settings())]

    @contextlib.asynccontextmanager
    async def admitted(ch: Any, rows: Any, **_: Any) -> AsyncIterator[Any]:
        yield rows

    # The admission reads the head of each vector; this test is about the send.
    monkeypatch.setattr(refusals, "publication", admitted)
    vector = {"org": "o", "namespace": "n", "memory_key": "k", "scope": "private"}
    ch = _Inserts()
    await M.insert_embedding_rows([vector], ch=ch)
    assert ch.sent == [("loom.memory_embeddings", ch_writes.committed_insert_settings())]
    assert VIEW_SETTING not in ch_writes.committed_insert_settings()


class _Replicas:
    """A ClickHouse whose `system.replicas` row for the table asked about counts `total`
    replicas; None: it holds no row, as for a table that is not replicated."""

    def __init__(self, total: int | None) -> None:
        self.total = total
        self.asked: list[tuple[str, Any]] = []

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        self.asked.append((sql, params))
        return None if self.total is None else {"total_replicas": self.total}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("total", "quorum"),
    [(1, 1), (2, "auto"), (3, "auto"), (None, "auto")],
    ids=["one replica", "two", "three", "no row"],
)
async def test_a_quorum_insert_waits_for_the_one_replica_of_a_table_that_has_one(
    monkeypatch: pytest.MonkeyPatch, total: int | None, quorum: Any
) -> None:
    """Fails when an insert into a table with one replica asks for `insert_quorum = 'auto'`,
    which waits out `insert_quorum_timeout` there and fails, one into a table with several
    asks for less than a majority, or the count is read for another table than the one
    named, outside the configured database or under a profile's read limits."""
    monkeypatch.setattr(settings, "ch_database", "prod")
    ch = _Replicas(total)
    assert await ch_writes.quorum_insert_settings(ch, "loom.storage_authority") == {
        **ch_writes.committed_insert_settings(),
        "insert_quorum": quorum,
        "insert_quorum_parallel": 0,
    }
    assert ch.asked == [
        (
            "SELECT total_replicas FROM system.replicas WHERE database = {d:String} "
            f"AND table = {{t:String}} SETTINGS {WHOLE_SETTINGS}",
            {"d": "prod", "t": "storage_authority"},
        )
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
@pytest.mark.asyncio
async def test_the_replica_count_runs_on_clickhouse() -> None:
    """Fails when ClickHouse refuses the count's statement or its parameters: every quorum
    insert would fail before it is sent. clickhouse-local replicates no table, so it holds
    no row and the quorum is `'auto'`."""
    written = await ch_writes.quorum_insert_settings(LocalCH(), "loom.storage_authority")
    assert written["insert_quorum"] == "auto"
