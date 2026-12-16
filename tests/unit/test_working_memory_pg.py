"""working_memory.* under the Postgres authority: each write is one transaction on the
block's Postgres row, with no lease and no ClickHouse statement, and every read reads
Postgres (server/memory/store/pg_working_memory.py)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi import HTTPException

from server.core import lease_writes, pg
from server.core.errors import ValidationError
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.memory.api.models_working_memory import (
    WorkingMemoryAppendInput,
    WorkingMemoryDeleteInput,
    WorkingMemoryGetInput,
    WorkingMemoryRenderInput,
    WorkingMemoryReplaceInput,
    WorkingMemorySetInput,
)
from server.memory.app import scratchpad
from server.memory.app import working_memory as wm
from server.memory.store import pg_working_memory, refusals, rows

pytestmark = pytest.mark.asyncio

IDENTITY = {
    "org": "o",
    "namespace": "n",
    "agent": "a",
    "user_id": "u",
    "session_id": "s",
    "run_id": "r",
}
KEY = (*IDENTITY.values(), "notes")
AT = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=UTC)


class NoClickHouse:
    """A ClickHouse client that fails on any statement."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a Postgres-mode working-memory call used ClickHouse ({name})")


class Store:
    """Postgres with one table of blocks, by key: each transaction works on a copy that
    its commit keeps. `held` makes the refusal try-lock fail, as while an erasure page
    runs; `fail_at` raises at the statement it names or at COMMIT."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, ...], dict[str, Any]] = {}
        self.statements: list[str] = []
        self.held = False
        self.fail_at = ""

    def _run(self, sql: str) -> None:
        self.statements.append(sql)
        if self.fail_at and self.fail_at in sql:
            raise pg.PostgresUnavailableError("Postgres went away")

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        rows = {k: dict(v) for k, v in self.rows.items()}
        self.statements.append("BEGIN")
        yield _Conn(self, rows)
        self.statements.append("COMMIT")
        if self.fail_at == "COMMIT":
            raise pg.PostgresUnavailableError("the commit's answer was lost", outcome_unknown=True)
        self.rows = rows

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self._run(sql)
        return _Conn(self, self.rows).head(args)

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self._run(sql)
        self.fetched = args
        return [
            {"block_key": k[6], **{c: v[c] for c in ("content", "char_limit", "version")}}
            | {"updated_at": v["updated_at"]}
            for k, v in sorted(self.rows.items())
        ]


class _Conn:
    def __init__(self, store: Store, rows: dict[tuple[str, ...], dict[str, Any]]) -> None:
        self.store = store
        self.rows = rows

    def head(self, key: tuple[Any, ...]) -> dict[str, Any] | None:
        row = self.rows.get(tuple(key[:7]))
        return None if row is None else {"block_key": key[6], **row}

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.store._run(sql)
        assert sql == refusals._TRY_SHARED
        return not self.store.held

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.store._run(sql)
        return self.head(args)

    async def execute(self, sql: str, *args: Any) -> str:
        self.store._run(sql)
        key = tuple(args[:7])
        if sql == pg_working_memory._LOCK:
            placeholder = {
                "content": "",
                "char_limit": 1,
                "version": pg_working_memory._PLACEHOLDER_VERSION,
                "created_at": AT,
                "updated_at": AT,
            }
            self.rows.setdefault(key, placeholder)
        elif sql == pg_working_memory._UPDATE:
            content, char_limit, version = args[7:]
            self.rows[key].update(content=content, char_limit=char_limit, version=version)
        elif sql == pg_working_memory._DELETE:
            del self.rows[key]
        return ""


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Store:
    s = Store()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", s.transaction)
    monkeypatch.setattr(pg, "fetchrow", s.fetchrow)
    monkeypatch.setattr(pg, "fetch", s.fetch)
    monkeypatch.setattr(wm, "get_client", NoClickHouse)

    def no_lease(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres-mode working-memory write took the block's lease")

    monkeypatch.setattr(lease_writes, "fenced_many", no_lease)
    return s


def _input(model: Any, **fields: Any) -> Any:
    return model(**IDENTITY, block_key="notes", **fields)


def _shapes(store: Store) -> list[str]:
    """Each statement by its first words, the refusal locks named."""
    names = {
        refusals._TRY_SHARED: "try refusal locks",
        pg_working_memory._LOCK: "INSERT ... ON CONFLICT DO UPDATE ... WHERE false",
        pg_working_memory._HEAD: "SELECT head",
        pg_working_memory._UPDATE: "UPDATE",
        pg_working_memory._DELETE: "DELETE",
    }
    return [
        names.get(s, s.split()[0])
        for s in store.statements
        if not s.startswith(("SET LOCAL", "SELECT pg_advisory_xact_lock"))
    ]


async def test_set_append_and_replace_are_one_transaction_with_no_lease(store: Store) -> None:
    out = await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="one"))
    write = [
        "BEGIN",
        "try refusal locks",
        "INSERT ... ON CONFLICT DO UPDATE ... WHERE false",
        "SELECT head",
        "UPDATE",
        "COMMIT",
    ]
    assert _shapes(store) == write
    first = out.version
    assert store.rows[KEY]["content"] == "one" and first > 0

    store.statements.clear()
    out = await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="two"))
    assert _shapes(store) == write
    assert store.rows[KEY]["content"] == "one\ntwo" and out.version > first

    store.statements.clear()
    await wm.handle_working_memory_replace(_input(WorkingMemoryReplaceInput, old="one", new="1"))
    assert _shapes(store) == write
    assert store.rows[KEY]["content"] == "1\ntwo"


async def test_a_delete_removes_the_row_and_keeps_no_text(store: Store) -> None:
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="secret"))
    store.statements.clear()
    out = await wm.handle_working_memory_delete(_input(WorkingMemoryDeleteInput))
    assert out.deleted
    assert _shapes(store)[3:5] == ["SELECT head", "DELETE"]
    assert store.rows == {}


async def test_a_delete_of_a_missing_block_rolls_its_placeholder_back(store: Store) -> None:
    out = await wm.handle_working_memory_delete(_input(WorkingMemoryDeleteInput))
    assert not out.deleted
    assert store.rows == {}


async def test_a_replace_of_a_missing_block_is_a_404_that_writes_nothing(store: Store) -> None:
    with pytest.raises(HTTPException) as e:
        await wm.handle_working_memory_replace(_input(WorkingMemoryReplaceInput, old="x"))
    assert e.value.status_code == 404
    assert store.rows == {}


async def test_the_version_is_over_the_head_and_a_new_block_draws_one(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg_working_memory, "next_version", lambda: 100)
    monkeypatch.setattr(rows, "next_version", lambda: 100)
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="a"))
    assert store.rows[KEY]["version"] == 100
    # A head from a clock ahead: the write stamps two above it.
    store.rows[KEY]["version"] = 500
    out = await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="b"))
    assert out.version == 502


async def test_a_held_erasure_lock_refuses_the_write_before_any_row(store: Store) -> None:
    store.held = True
    with pytest.raises(refusals.RefusalLocked):
        await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="x"))
    assert store.rows == {}
    assert pg_working_memory._LOCK not in store.statements


async def test_a_failure_before_the_commit_is_a_plain_503(store: Store) -> None:
    store.fail_at = "UPDATE loom.working_memory"
    with pytest.raises(pg.PostgresUnavailableError) as e:
        await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="x"))
    assert not e.value.extra.get("outcome_unknown")
    assert store.rows == {}


async def test_a_lost_commit_answer_says_to_read_the_block_before_resending(store: Store) -> None:
    store.fail_at = "COMMIT"
    with pytest.raises(pg.PostgresUnavailableError) as e:
        await wm.handle_working_memory_append(_input(WorkingMemoryAppendInput, addition="x"))
    assert e.value.status_code == 503
    assert e.value.extra["outcome_unknown"] is True
    assert "read the block before resending" in e.value.message


async def test_text_postgres_cannot_store_is_a_422(store: Store) -> None:
    with pytest.raises(ValidationError):
        await wm.handle_working_memory_append(
            _input(WorkingMemoryAppendInput, addition="nul \x00 here")
        )
    with pytest.raises(ValidationError):
        await wm.handle_working_memory_set(
            WorkingMemorySetInput(**{**IDENTITY, "user_id": "u\x00"}, block_key="k", content="c")
        )
    # The wire models refuse a lone surrogate; the store refuses one too.
    with pytest.raises(ValidationError):
        await pg_working_memory.write(IDENTITY, "notes", lambda head: ("half \ud800", 10))
    assert store.rows == {}


async def test_get_and_render_read_postgres(store: Store) -> None:
    await wm.handle_working_memory_set(_input(WorkingMemorySetInput, content="hello"))
    store.rows[KEY]["updated_at"] = AT
    got = await wm.handle_working_memory_get(_input(WorkingMemoryGetInput))
    assert got.found and got.content == "hello"
    # The time a ClickHouse read returns: naive UTC to the second.
    assert got.updated_at == datetime(2026, 1, 2, 3, 4, 5)
    store.statements.clear()
    rendered = await wm.handle_working_memory_render(
        WorkingMemoryRenderInput(**IDENTITY, block_keys=["notes"], format="markdown")
    )
    assert rendered.rendered == "## notes\nhello"
    (sql,) = store.statements
    assert "ORDER BY block_key" in sql and "block_key = ANY($7::text[])" in sql
    assert store.fetched == (*IDENTITY.values(), ["notes"], 20)


async def test_a_key_postgres_cannot_store_is_never_read(store: Store) -> None:
    got = await wm.handle_working_memory_get(
        WorkingMemoryGetInput(**{**IDENTITY, "run_id": "r\x00"}, block_key="notes")
    )
    assert not got.found
    assert store.statements == []


async def test_the_run_read_names_the_run_index(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(scratchpad, "request_scope", lambda: WHOLE_NAMESPACE)
    await scratchpad.run_rows(None, "o", "n", "r", limit=5)
    (sql,) = store.statements
    assert "run_id = $3 AND run_id <> '-'" in sql
    assert "ORDER BY updated_at DESC, block_key LIMIT $4" in sql
    assert store.fetched == ("o", "n", "r", 5)


async def test_the_session_read_names_the_user_and_agent_only_when_given(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(scratchpad, "request_scope", lambda: WHOLE_NAMESPACE)
    await scratchpad._session_rows(None, "o", "n", agent="", user_id="", session_id="-", limit=20)
    await scratchpad._session_rows(None, "o", "n", agent="a", user_id="u", session_id="s", limit=20)
    open_axes, named = store.statements
    assert "session_id = $3 AND run_id = '-' ORDER BY" in open_axes
    assert "session_id = $3 AND run_id = '-' AND user_id = $4 AND agent = $5" in named
    assert store.fetched == ("o", "n", "s", "u", "a", 20)


async def test_a_bounded_read_scope_narrows_every_scratchpad_read(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    own = ReadFilters(scope="own_session", user_id="u", session_id="s")
    monkeypatch.setattr(scratchpad, "request_scope", lambda: own)
    await scratchpad.run_rows(None, "o", "n", "r", limit=5)
    run, fetched = store.statements[-1], store.fetched
    await scratchpad._session_rows(None, "o", "n", agent="a", user_id="", session_id="-", limit=20)
    session = store.statements[-1]
    assert "AND user_id = $4 AND session_id = $5 ORDER BY" in run
    assert fetched == ("o", "n", "r", "u", "s", 5)
    assert "AND agent = $4 AND user_id = $5 AND session_id = $6 ORDER BY" in session
    assert store.fetched == ("o", "n", "-", "a", "u", "s", 20)


async def test_an_export_counts_the_blocks_it_leaves_behind_in_postgres(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    asked: list[tuple[Any, ...]] = []

    async def counts(
        table: str, live: str, orgs: list[str], keys: list[str] | None
    ) -> list[dict[str, Any]]:
        asked.append((table, orgs, keys))
        return [{"org": "o", "namespace": "n", "n": 2}] if table == "loom.working_memory" else []

    monkeypatch.setattr(instance_export, "_pg_counts", counts)

    class Counts:
        def __init__(self) -> None:
            self.sql: list[str] = []

        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self.sql.append(sql)
            if "UNION ALL" not in sql:
                return []
            return [
                {"kind": "memories", "org": "o", "namespace": "n", "n": 5},
                {"kind": "tasks", "org": "o", "namespace": "n", "n": 1},
            ]

    ch = Counts()
    left = await instance_export._left_behind(ch, ["o"], {"o": ["n"]})
    assert "loom.working_memory" not in ch.sql[-1]
    assert ("loom.working_memory", ["o"], ["o/n", "o/"]) in asked
    assert [(r["kind"], r["n"]) for r in left["rows"]] == [
        ("memories", 5),
        ("tasks", 1),
        ("working_memory", 2),
    ]
