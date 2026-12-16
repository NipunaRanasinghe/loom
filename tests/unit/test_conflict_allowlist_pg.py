"""The conflict allowlist under the Postgres authority: an allow is one upsert and a remove
one DELETE, each in a transaction under the namespace's refusal locks with no ClickHouse
statement, and every read reads Postgres (server/memory/store/pg_conflict_allowlist.py).
Under ClickHouse-only nothing reaches Postgres."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.memory.api.models_conflicts import ConflictsAllowlistRemoveInput
from server.memory.app import conflicts_ops
from server.memory.store import conflicts, definition_exceptions, pg_conflict_allowlist, refusals
from server.memory.store.refusals import RefusalLocked

pytestmark = pytest.mark.asyncio

AT = datetime(2026, 1, 2, 3, 4, 5, 678901)


class NoClickHouse:
    """A ClickHouse client that fails on any statement."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a Postgres-mode allowlist call used ClickHouse ({name})")


class Store:
    """Postgres behind a recording fake: each statement with its arguments. `held` makes
    the refusal try-lock fail, as while an erasure page runs; `rows` is what a read
    returns."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.held = False
        self.rows: list[dict[str, Any]] = []
        self.deleted = 1

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        self.statements.append(("BEGIN", ()))
        yield self
        self.statements.append(("COMMIT", ()))

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.statements.append((sql, args))
        assert sql == refusals._TRY_SHARED
        return not self.held

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append((sql, args))
        return f"DELETE {self.deleted}" if sql.startswith("DELETE") else "INSERT 0 1"

    async def fetch(self, sql: str, *args: Any) -> list[Any]:
        self.statements.append((sql, args))
        return self.rows

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.statements.append((sql, args))
        return self.rows[0] if self.rows else None

    def sql(self) -> list[str]:
        return [s for s, _ in self.statements]


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> Store:
    s = Store()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", s.transaction)
    monkeypatch.setattr(pg, "fetch", s.fetch)
    monkeypatch.setattr(pg, "fetchrow", s.fetchrow)
    return s


def _pair(**fields: Any) -> dict[str, Any]:
    row = {
        "org": "o",
        "namespace": "n",
        "memory_key_a": "a",
        "memory_key_b": "b",
        "allowed_at": AT,
        "allowed_by": "user:admin",
        "reason": "both hold",
        "tombstoned_at": None,
        "content_sha256_a": "1" * 64,
        "content_sha256_b": "2" * 64,
    }
    return {**row, **fields}


async def test_an_allow_is_one_upsert_under_the_namespaces_refusal_locks(store: Store) -> None:
    await conflicts.allowlist_insert([_pair(), _pair(memory_key_b="c")], ch=NoClickHouse())
    sql = store.sql()
    assert sql[0] == "BEGIN" and sql[-1] == "COMMIT"
    (try_args,) = [a for s, a in store.statements if s == refusals._TRY_SHARED]
    # The namespace's lock, and the erasure lock of no user, which no user erasure takes.
    assert try_args == (
        [refusals._scope("namespace", "o", "n"), refusals._scope("user_erasure", "o", "-")],
    )
    (upsert,) = [(s, a) for s, a in store.statements if s.startswith("INSERT")]
    statement, args = upsert
    assert statement == pg_conflict_allowlist.UPSERT
    assert "WHERE EXCLUDED.allowed_at >= stored.allowed_at" in statement
    assert args[:4] == (["o", "o"], ["n", "n"], ["a", "a"], ["b", "c"])
    # Kept to the second, as ClickHouse's DateTime keeps it.
    assert args[4] == [AT.replace(microsecond=0, tzinfo=UTC)] * 2
    assert args[5:] == (
        ["user:admin"] * 2,
        ["both hold"] * 2,
        ["1" * 64] * 2,
        ["2" * 64] * 2,
        # A row that names no confirmation clears the stored one, as the ClickHouse row's
        # defaults do.
        ["", ""],
        ["", ""],
    )


async def test_a_pair_named_twice_is_written_by_its_last_row(store: Store) -> None:
    await conflicts.allowlist_insert([_pair(reason="first"), _pair(reason="second")])
    (args,) = [a for s, a in store.statements if s.startswith("INSERT")]
    assert args[0] == ["o"] and args[6] == ["second"]


async def test_an_erasure_holding_the_namespace_refuses_the_allow(store: Store) -> None:
    store.held = True
    with pytest.raises(RefusalLocked):
        await conflicts.allowlist_insert([_pair()])
    assert not [s for s in store.sql() if s.startswith("INSERT")]


async def test_text_postgres_cannot_store_is_refused_before_any_statement(store: Store) -> None:
    with pytest.raises(ValidationError, match="reason"):
        await conflicts.allowlist_insert([_pair(reason="a\x00b")])
    with pytest.raises(ValidationError, match="memory key"):
        await conflicts.allowlist_insert([_pair(memory_key_a="k" * 1500, memory_key_b="l" * 1500)])
    assert store.statements == []


async def test_a_remove_deletes_the_pair_with_no_mutation(store: Store) -> None:
    removed = await conflicts.allowlist_remove(
        "o", "n", "a", "b", reason="why", removed_by="me", ch=NoClickHouse()
    )
    assert removed
    sql = store.sql()
    assert sql[0] == "BEGIN" and sql[-1] == "COMMIT"
    assert refusals._TRY_SHARED in sql
    (delete,) = [(s, a) for s, a in store.statements if s.startswith("DELETE")]
    assert delete == (pg_conflict_allowlist.DELETE, ("o", "n", "a", "b"))
    assert not any("ALTER" in s or "tombstoned_at" in s for s in sql)


async def test_the_remove_op_answers_from_the_delete_of_the_canonical_pair(
    store: Store,
) -> None:
    # Fails while the op reads the pair first: two removes at once could both answer true.
    out = await conflicts_ops.handle_conflicts_allowlist_remove(
        ConflictsAllowlistRemoveInput(
            org="o", namespace="n", memory_key_a="b", memory_key_b="a", reason="no longer"
        )
    )
    assert out.removed
    sql = store.sql()
    assert sql[0] == "BEGIN" and sql[-2:] == [pg_conflict_allowlist.DELETE, "COMMIT"]
    assert store.statements[-2][1] == ("o", "n", "a", "b")
    store.deleted = 0
    out = await conflicts_ops.handle_conflicts_allowlist_remove(
        ConflictsAllowlistRemoveInput(org="o", namespace="n", memory_key_a="a", memory_key_b="b")
    )
    assert not out.removed


async def test_the_conflict_checks_peer_read_reads_postgres(store: Store) -> None:
    store.rows = [
        {
            "memory_key_a": "a",
            "memory_key_b": "k",
            "content_sha256_a": "1",
            "content_sha256_b": "2",
        },
        {
            "memory_key_a": "k",
            "memory_key_b": "z",
            "content_sha256_a": "3",
            "content_sha256_b": "4",
        },
    ]
    peers = await conflicts.allowlisted_peers("o", "n", "k", ch=NoClickHouse())
    # The hash kept for the key first, then the one kept for the peer.
    assert peers == {"a": ("2", "1"), "z": ("3", "4")}
    ((sql, args),) = store.statements
    assert "(memory_key_a = $3 OR memory_key_b = $3)" in sql
    assert "confirmed_sha256_a = '' AND confirmed_sha256_b = ''" in sql
    assert args == ("o", "n", "k")


async def test_the_list_pairs_and_dispute_reads_read_postgres(store: Store) -> None:
    allowed = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    store.rows = [
        {
            "memory_key_a": "a",
            "memory_key_b": "b",
            "allowed_at": allowed,
            "allowed_by": "user:admin",
            "reason": "r",
            "bound": True,
            "content_sha256_a": "1",
            "content_sha256_b": "2",
        }
    ]
    listed = await conflicts.allowlist_list("o", "n", limit=5, ch=NoClickHouse())
    # Times as the ClickHouse read returns them: naive UTC.
    assert listed[0]["allowed_at"] == allowed.replace(tzinfo=None)
    held = await conflicts.allowlist_pairs("o", "n", [("a", "b")], ch=NoClickHouse())
    assert held == {("a", "b"): ("1", "2")}
    got = await definition_exceptions.definition_exceptions(
        "o", "n", ["a", "b", "c"], ch=NoClickHouse()
    )
    assert got[0]["allowed_at"] == allowed.replace(tzinfo=None)
    listing, pairs, among = store.statements
    assert "ORDER BY allowed_at DESC" in listing[0] and listing[1] == ("o", "n", 5)
    assert pairs[1] == ("o", "n", ["a"], ["b"])
    assert "memory_key_a = ANY($3::text[]) AND memory_key_b = ANY($3::text[])" in among[0]
    assert among[1] == ("o", "n", ["a", "b", "c"])


async def test_a_key_postgres_cannot_store_reads_as_no_pair(store: Store) -> None:
    assert await conflicts.allowlisted_peers("o", "n", "k\x00") == {}
    assert await conflicts.allowlist_pairs("o", "n", [("a\x00", "b")]) == {}
    assert not await conflicts.allowlist_remove("o", "n", "a\x00", "b", reason="", removed_by="")
    assert store.statements == []


async def test_an_export_counts_the_pairs_it_leaves_behind_in_postgres(store: Store) -> None:
    from server.cli import instance_export

    store.rows = [{"org": "o", "namespace": "n", "n": 3}]

    class Counts:
        def __init__(self) -> None:
            self.sql: list[str] = []

        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            self.sql.append(sql)
            if "UNION ALL" not in sql:
                return []
            return [{"kind": "tasks", "org": "o", "namespace": "n", "n": 1}]

    ch = Counts()
    left = await instance_export._left_behind(ch, ["o"], {"o": ["n"]})
    assert "loom.conflict_allowlist" not in ch.sql[-1]
    # One statement per moved table: the blocks', the pairs' and the shared heads'.
    (blocks, blocks_args), (pairs, pairs_args), (_, heads_args) = store.statements
    assert "FROM loom.working_memory" in blocks and "FROM loom.conflict_allowlist" in pairs
    assert blocks_args == pairs_args == heads_args == (["o"], ["o/n", "o/"])
    assert [(r["kind"], r["n"]) for r in left["rows"]] == [
        ("conflict_allowlist", 3),
        ("shared", 3),
        ("tasks", 1),
        ("working_memory", 3),
    ]


async def test_under_clickhouse_only_no_allowlist_call_reaches_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def no_postgres(*_: Any, **__: Any) -> Any:
        raise AssertionError("a ClickHouse-only allowlist call reached Postgres")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in ("transaction", "fetch", "fetchrow", "execute"):
        monkeypatch.setattr(pg, name, no_postgres)

    class CH:
        def __init__(self) -> None:
            self.sent: list[str] = []
            self.params: list[dict[str, Any]] = []

        async def insert(self, table: str, rows: Any, **_: Any) -> None:
            self.sent.append(f"insert {table}")

        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            self.sent.append(sql)
            self.params.append(params)

        async def query_all(self, sql: str, **_: Any) -> list[Any]:
            self.sent.append(sql)
            return []

        async def query_one(self, sql: str, **_: Any) -> Any:
            self.sent.append(sql)
            return {"1": 1}  # the pair is live

    ch = CH()
    await conflicts.allowlist_insert([_pair()], ch=ch)
    assert await conflicts.allowlist_remove(
        "o", "n", "a", "b", reason="why", removed_by="me", ch=ch
    )
    await conflicts.allowlisted_peers("o", "n", "a", ch=ch)
    await conflicts.allowlist_pairs("o", "n", [("a", "b")], ch=ch)
    await conflicts.allowlist_list("o", "n", ch=ch)
    await definition_exceptions.definition_exceptions("o", "n", ["a", "b"], ch=ch)
    assert ch.sent[0] == "insert loom.conflict_allowlist"
    # The remove reads the live pair, then tombstones it with its note.
    assert "loom.conflict_allowlist FINAL" in ch.sent[1]
    assert "ALTER TABLE loom.conflict_allowlist" in ch.sent[2]
    assert ch.params[0]["note"] == "unallow:why:me"
    assert all("loom.conflict_allowlist FINAL" in s for s in ch.sent[3:])


async def test_under_postgres_curation_tombstone_sends_no_postgres_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The namespace's Postgres pairs are pg_curation.delete's; this step deletes the
    # ClickHouse rows the boot copy kept.
    from server.erasure.store import steps_ledgers

    def no_postgres(*_: Any, **__: Any) -> Any:
        raise AssertionError("curation.tombstone reached Postgres")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    for name in ("transaction", "dedicated", "fetch", "fetchrow", "fetchval", "execute"):
        monkeypatch.setattr(pg, name, no_postgres)

    class CH:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def query_one(self, sql: str, params: Any = None, **_: Any) -> Any:
            return {"n": 1}  # each table holds a row

        async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
            self.sent.append(" ".join(sql.split()))

        async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
            # The mutation's row in system.mutations: done.
            return [{"mutation_id": "m", "is_done": 1, "parts_to_do": 0, "latest_fail_reason": ""}]

    ch = CH()
    assert await steps_ledgers.delete_curation_by_namespace("o", "n", ch=ch) == 3
    assert any(s.startswith("ALTER TABLE loom.conflict_allowlist DELETE") for s in ch.sent)
