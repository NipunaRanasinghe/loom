"""The grants' Postgres head (`server.core.pg_grants`): its schema against the ClickHouse
table it replaces, the values a writer may store, the copy's sanitizing, the statements it
writes, the reads that bind what ClickHouse would lower or a list longer than one ClickHouse
parameter carries, and the ClickHouse-only paths, which send what they always sent."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import pg, pg_grants
from server.core.errors import ValidationError

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "schemas" / "pg_migrations" / "069_namespace_grants.sql"


def _clickhouse_columns() -> list[str]:
    text = (ROOT / "schemas" / "schema.sql").read_text()
    head = "CREATE TABLE IF NOT EXISTS loom.namespace_grants\n(\n"
    body = text.split(head, 1)[1].split("\n)", 1)[0]
    out = []
    for line in body.splitlines():
        m = re.match(r"\s*`(\w+)` ", line)
        assert m, line
        out.append(m.group(1))
    return out


def _postgres_columns() -> list[str]:
    body = MIGRATION.read_text().split("CREATE TABLE IF NOT EXISTS loom.namespace_grants (", 1)
    lines = body[1].split("\n)", 1)[0].splitlines()
    names = [re.match(r" {4}(\w+) ", line) for line in lines]
    return [m.group(1) for m in names if m and m.group(1) != "PRIMARY"]


def test_the_head_has_the_clickhouse_columns_in_its_order() -> None:
    assert _clickhouse_columns() == _postgres_columns() == list(pg_grants.NAMES)


def test_the_head_is_keyed_and_indexed_as_its_readers_read_it() -> None:
    sql = MIGRATION.read_text()
    assert "PRIMARY KEY (org, namespace, subject)" in sql
    assert "ON loom.namespace_grants (lower(subject), org)" in sql
    assert "ON loom.namespace_grants (org, granted_by)" in sql
    assert "ON loom.namespaces (owner_email) WHERE active" in sql


def _row(**over: Any) -> dict[str, Any]:
    return {"org": "acme", "namespace": "ns", "subject": "a@x.io", **over}


def test_a_writer_row_takes_the_clickhouse_defaults_in_whole_seconds() -> None:
    at = datetime(2030, 1, 2, 3, 4, 5, 678_901)
    values = pg_grants.head_values(_row(role="writer", granted_at=at, version=7))
    assert "version" not in values
    assert values["granted_at"] == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert values["status"] == "active"
    assert values["granted_by"] == ""
    assert values["revoked_at"] is None and values["pending_role"] is None


def test_a_writer_row_refuses_what_postgres_cannot_hold() -> None:
    for row in (
        _row(subject="a\x00@x.io"),
        _row(granted_by="\ud800"),
        _row(no_such_column=1),
        {"org": "acme", "namespace": "ns"},
    ):
        with pytest.raises(ValidationError):
            pg_grants.head_values(row)


def test_a_write_replaces_the_row_whole_and_postgres_sets_its_version() -> None:
    sql = pg_grants._UPSERT
    assert "ON CONFLICT (org, namespace, subject) DO UPDATE SET" in sql
    assert "pending_role = EXCLUDED.pending_role" in sql  # a column left out takes its default
    assert "subject = EXCLUDED" not in sql
    assert sql.endswith("version = GREATEST(g.version + 1, EXCLUDED.version) RETURNING subject")
    versioned = pg_grants._UPSERT_VERSIONED
    assert "pending_role = EXCLUDED.pending_role" in versioned
    assert versioned.endswith(
        "version = EXCLUDED.version WHERE g.version < EXCLUDED.version RETURNING subject"
    )


class _Writing:
    """A `grant_cache.writing` transaction: its connection answers each row's upsert with
    the subject when it landed, None when a newer row stood."""

    def __init__(self, stored: dict[str, int]) -> None:
        self.stored = stored  # subject -> version
        self.conn = self
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.changes: list[tuple[str, list[str]]] = []

    async def fetchval(self, sql: str, *args: Any) -> str | None:
        self.sent.append((sql, args))
        subject = args[pg_grants._WRITTEN.index("subject")]
        if sql == pg_grants._UPSERT_VERSIONED and self.stored.get(subject, -1) >= args[-1]:
            return None
        return str(subject)

    def changing(self, org: str, subjects: list[str]) -> None:
        self.changes.append((org, subjects))


async def test_a_versioned_write_keeps_its_version_and_yields_to_a_newer_row() -> None:
    # An import's grant versioned at its read, and a revoke written after that read.
    w = _Writing({"a@x.io": 50, "b@x.io": 5})
    rows = [_row(subject="a@x.io", version=10), _row(subject="b@x.io", version=10)]
    assert await pg_grants.put(w, rows, versioned=True) == 1  # type: ignore[arg-type]
    assert [args[-1] for _, args in w.sent] == [10, 10]
    assert w.changes == [("acme", ["b@x.io"])]  # only the row that landed moves the maps


async def test_a_write_lets_postgres_version_each_row() -> None:
    w = _Writing({"a@x.io": 50})
    assert await pg_grants.put(w, [_row(subject="a@x.io", version=10)]) == 1  # type: ignore[arg-type]
    ((sql, args),) = w.sent
    assert sql == pg_grants._UPSERT and len(args) == len(pg_grants._WRITTEN)


async def test_a_versioned_write_refuses_a_version_postgres_cannot_hold_before_any_row() -> None:
    w = _Writing({})
    rows = [_row(subject="a@x.io", version=1), _row(subject="b@x.io", version=2**63)]
    with pytest.raises(ValidationError, match="version"):
        await pg_grants.put(w, rows, versioned=True)  # type: ignore[arg-type]
    assert w.sent == []


async def test_a_read_naming_text_postgres_cannot_store_matches_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refused(*args: Any) -> Any:
        raise AssertionError("sent to Postgres")

    monkeypatch.setattr(pg, "fetch", refused)
    monkeypatch.setattr(pg, "fetchval", refused)
    assert await pg.fetch_rows("SELECT 1 WHERE $1 = $1", "a\x00") == []
    assert await pg.fetch_rows("SELECT 1 WHERE $1 = ANY($2)", "a", ["b", "\ud800"]) == []
    assert await pg_grants.exists("subject = $1", "\ud800") is False
    assert await pg_grants.count("subject = $1", "a\x00") == 0
    assert await pg_grants.granted_namespaces("acme", ["a\x00"]) == []


async def test_a_read_returns_times_naive_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        at = datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
        return [{"granted_at": at, "revoked_at": None, "subject": "a"}]

    monkeypatch.setattr(pg, "fetch", fetch)
    (row,) = await pg.fetch_rows("SELECT 1")
    assert row == {"granted_at": datetime(2030, 1, 2, 3, 4, 5), "revoked_at": None, "subject": "a"}


class _Conn:
    def __init__(self) -> None:
        self.sent: list[tuple[Any, ...]] = []

    async def fetchval(self, sql: str, *args: Any) -> str:
        self.sent.append(args)
        return str(args[2])


async def test_the_copy_keeps_revoked_rows_and_their_versions_and_skips_what_it_cannot_store(
    caplog: pytest.LogCaptureFixture,
) -> None:
    revoked = _row(role="viewer", revoked_at=datetime(2030, 1, 1), version=5, granted_by="b")
    found = [revoked, _row(subject="c\x00@x.io", version=6), _row(subject="d", granted_by="\x00")]
    conn = _Conn()
    with caplog.at_level(logging.WARNING):
        assert await pg_grants._copy_page(conn, found) == 2
    first, second = conn.sent
    assert first[-1] == 5  # the source's version
    assert first[pg_grants._WRITTEN.index("revoked_at")] == datetime(2030, 1, 1, tzinfo=UTC)
    assert second[pg_grants._WRITTEN.index("granted_by")] == ""
    assert "skips acme/ns/c" in caplog.text
    assert "no issuer" in caplog.text


async def test_the_copy_refuses_a_version_postgres_cannot_hold() -> None:
    with pytest.raises(ValidationError, match="version"):
        await pg_grants._copy_page(_Conn(), [_row(version=2**63)])


class _CH:
    def __init__(self, pages: list[list[dict[str, Any]]]) -> None:
        self.pages = pages
        self.sent: list[str] = []

        self.params: list[dict[str, Any]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.sent.append(sql)
        self.params.append(params)
        return self.pages.pop(0) if self.pages else []


async def test_the_copy_pages_in_key_order_and_leaves_clickhouse_as_it_is() -> None:
    # The page ends on a row the copy skips: its key still goes in the cursor, which jsonb
    # stores, and the next page reads past it.
    ch = _CH([[_row(subject="a"), _row(subject="b\x00")]])
    step = pg_grants.copy_step(ch)
    first = await step.page(None)
    assert isinstance(first.last, str) and "\x00" not in first.last
    assert (await step.page(first.last)).insert is None
    assert ch.params[-1]["sub"] == "b\x00"
    # The rows stay, frozen, for a copy after a Postgres restore to before this one.
    assert step.clear is None
    assert all(sql.startswith("SELECT") for sql in ch.sent)


# -- ClickHouse-only: what it sends, as ever ---------------------------------------------


class _Recorder:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.reads: list[str] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], **kw: Any) -> None:
        self.inserts.append((table, rows))

    async def query_one(self, sql: str, params: dict[str, Any]) -> None:
        self.reads.append(sql)


async def test_clickhouse_only_writes_and_reads_grants_in_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import grant_cache
    from server.identity.store import grants, namespace_census

    async def refused(*args: Any, **kw: Any) -> Any:
        raise AssertionError("a Postgres write under ClickHouse-only")

    async def changed(*args: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg_grants, "write", refused)
    monkeypatch.setattr(grant_cache, "changed", changed)
    ch = _Recorder()
    await grants.insert_rows([_row(role="viewer")], ch=ch)  # type: ignore[arg-type]
    assert ch.inserts == [("loom.namespace_grants", [_row(role="viewer")])]
    await namespace_census.in_use("acme", "ns", [], ch=ch)  # type: ignore[arg-type]
    assert "loom.namespace_grants FINAL" in ch.reads[0]


async def test_postgres_reads_the_live_grant_leg_of_in_use_from_the_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.store import steps_pg
    from server.identity.store import namespace_census

    sent: list[str] = []

    async def fetchrow(sql: str, *args: Any) -> None:
        sent.append(sql)

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    await steps_pg.pg_holds_namespace("acme", "ns")
    await steps_pg.pg_holds_org("acme")
    assert "FROM loom.namespace_grants WHERE org = $1 AND namespace = $2 AND revoked_at" in sent[0]
    assert "FROM loom.namespace_grants WHERE org = $1 LIMIT 1" in sent[1]
    ch = _Recorder()
    await namespace_census.in_use("acme", "ns", [], ch=ch)  # type: ignore[arg-type]
    assert "namespace_grants" not in ch.reads[0]


# -- Postgres-mode reads ------------------------------------------------------------------


class _Fetches:
    """`pg.fetch`, recording each statement and its arguments, answering `rows`."""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or []
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def __call__(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, args))
        return self.rows

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.sent.append((sql, args))
        return 1


async def test_postgres_lowers_a_spelling_as_clickhouse_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ClickHouse's lower() folds ASCII letters alone: Python's lower() would fold 'Å' too."""
    from server.identity.store import grants

    fetch = _Fetches()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    await grants.granted_spelling("acme", "ÅSA@X.IO")
    await grants.stored_spellings("acme", "ns", ["ÅKE@x.io"])
    (spelled_sql, spelled), (stored_sql, stored) = fetch.sent
    assert 'lower(subject) = lower($2::text COLLATE "C")' in spelled_sql
    assert spelled == ("acme", "ÅSA@X.IO")
    assert 'ANY(SELECT lower(s COLLATE "C") FROM unnest($3::text[]) AS s)' in stored_sql
    assert stored == ("acme", "ns", ["ÅKE@x.io"])


async def test_an_unstorable_spelling_leaves_out_nothing_more(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An excluded spelling no row can hold excludes nothing: the read still runs."""
    from server.identity.store import grants

    fetch = _Fetches()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchval", fetch.fetchval)
    assert await grants.held_by_another("acme", "ns", ["Ann@x.io", "a\x00"]) is True
    assert await grants.count_active_admins("acme", "ns", excluding=["\ud800", "Bob"]) == 1
    assert [args[2] for _, args in fetch.sent] == [["ann@x.io"], ["bob"]]


@pytest.mark.claim_cap  # the grant map's own read, not the suite's empty one
async def test_a_one_spelling_subject_reads_its_grant_map_from_postgres_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import ch, grant_cache

    def no_clickhouse() -> Any:
        raise AssertionError("a ClickHouse read for a subject with no ties")

    fetch = _Fetches([{"namespace": "ns", "rank": 2}])
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(ch, "get_client", no_clickhouse)
    for subject in ("agent:bot", "sa:ci", "group:eng", "*"):
        found = await grant_cache._read("acme", subject)
        assert found.ranks == {"ns": 2} and found.held == (subject,)
        assert found.spellings == frozenset([subject])
        assert fetch.sent[-1][1] == ("acme", [subject], [])


class _Spellings:
    """ClickHouse, answering the person map of the spellings each statement binds."""

    def __init__(self) -> None:
        self.bound: list[list[str]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.bound.append(params["spellings"])
        return [{"spelling": s, "person": "person:" + s} for s in params["spellings"]]


async def test_the_people_read_binds_its_spellings_a_chunk_a_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace that thousands were ever granted: no statement's parameter passes the
    field ClickHouse takes (`ch_params`)."""
    from server.core import ch_params
    from server.identity.store import grants

    subjects = [f"user{i:05}@example.com" for i in range(6000)] + ["agent:bot"]
    monkeypatch.setattr(pg, "fetch", _Fetches([{"subject": s} for s in subjects]))
    ch = _Spellings()
    found, persons = await grants._persons("acme", ["ns"], ch)  # type: ignore[arg-type]
    assert len(ch.bound) > 1
    assert all(ch_params.fits(chunk) for chunk in ch.bound)
    assert sorted(s for chunk in ch.bound for s in chunk) == sorted(subjects[:-1])
    assert persons[0] == "person:user00000@example.com" and persons[-1] == "agent:bot"


async def test_the_membership_visits_bind_no_namespace_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.identity.app import namespace_membership

    sent: list[tuple[str, dict[str, Any]]] = []

    class Visits:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            sent.append((sql, params))
            return []

    at = datetime(2030, 1, 1)
    rows = [
        {"namespace": f"ns{i}", "joined_at": at, "granted_by": "b", "subject": "a"}
        for i in range(3)
    ]
    monkeypatch.setattr(pg, "fetch", _Fetches(rows))
    found = await namespace_membership._pg_membership_rows(Visits(), "acme", ["a", "A"])
    ((sql, params),) = sent
    assert params == {"org": "acme", "visitors": ["a", "A"]}
    assert "namespace IN" not in sql
    assert [r["is_new"] for r in found] == [1, 1, 1]


async def test_the_token_list_binds_its_admin_namespaces_a_chunk_a_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A maintainer of many branches: each statement binds what one parameter carries, and
    the newest 200 of all their rows come back once each."""
    from server.core import ch, ch_params
    from server.identity.app import me_service_accounts

    admin_ns = [f"repo-with-a-long-name/branch-{i:05}" for i in range(4000)]
    bound: list[list[str]] = []

    class Tokens:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            assert "arrayJoin({admin_ns:Array(String)})" in sql
            bound.append(params["admin_ns"])
            # The caller's own token comes back from every statement.
            own = {"sa_subject": "sa:own", "created_at": datetime(2030, 1, 1)}
            return [own] + [
                {"sa_subject": "sa:" + ns, "created_at": datetime(2029, 1, 1)}
                for ns in params["admin_ns"][:150]
            ]

    async def granted(org: str, subjects: Any, where: str) -> list[str]:
        return admin_ns

    monkeypatch.setattr(pg_grants, "granted_namespaces", granted)
    monkeypatch.setattr(ch, "get_client", lambda: Tokens())
    rows = await me_service_accounts._listed_by_admin_ns("acme", ["ann@x.io"])
    assert len(bound) > 1 and all(ch_params.fits(chunk) for chunk in bound)
    assert len(rows) == 200 and rows[0]["sa_subject"] == "sa:own"
    assert len({r["sa_subject"] for r in rows}) == 200


class _Mutations:
    """ClickHouse under an erasure step: the count each step sends, and its delete."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, int]:
        self.sent.append((" ".join(sql.split()), params))
        return {"n": 0}


@pytest.mark.parametrize("postgres", [False, True])
async def test_a_user_erasure_deletes_the_frozen_clickhouse_rows_under_postgres(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres the ClickHouse step deletes the rows the head's copy left frozen that
    name the user as subject or issuer, and leaves the head to `pg_grants.revoke`."""
    from server.erasure.store import steps_principals

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(pg, "connection", _no_postgres)
    ch = _Mutations()
    assert await steps_principals.delete_grant_rows_of_user("acme", "u1", ch=ch) == 0  # type: ignore[arg-type]
    ((sql, params),) = ch.sent
    assert params == {"org": "acme", "p": "user:u1"}
    if postgres:
        assert sql.endswith(
            "WHERE org = {org:String} AND (subject = {p:String} OR granted_by = {p:String})"
        )
    else:
        assert sql.endswith("WHERE org = {org:String} AND subject = {p:String}")


def _no_postgres(*a: Any, **k: Any) -> Any:
    raise AssertionError("a ClickHouse step sent Postgres a statement")


class _Deletes:
    """A `grant_cache.writing` transaction under a user erasure: the delete returns two
    rows, and the step's mark is an execute on the same connection."""

    def __init__(self) -> None:
        self.conn = self
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.changes: list[tuple[str, list[str]]] = []

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, str]]:
        self.sent.append((sql, args))
        return [{"namespace": "a"}, {"namespace": "b"}]

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return "UPDATE 1"

    def changing(self, org: str, subjects: list[str]) -> None:
        self.changes.append((org, subjects))


async def test_the_postgres_step_deletes_the_users_head_rows_with_its_mark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The delete moves the org's grants generation and commits the step's mark in its
    transaction, so a restored copy holds both or neither. A user id Postgres cannot store
    holds no row, and nothing is sent."""
    from contextlib import asynccontextmanager

    from server.core import grant_cache
    from server.erasure.store import mutations, steps_pg

    w = _Deletes()
    opened: list[bool] = []

    @asynccontextmanager
    async def writing() -> Any:
        opened.append(True)
        yield w

    monkeypatch.setattr(grant_cache, "writing", writing)
    with mutations.saga_scope("00000000-0000-0000-0000-000000000001"):
        with mutations.step_scope("pg_grants.revoke"):
            assert await steps_pg.delete_pg_grants_by_user("acme", "u1") == 2
    (delete, delete_args), (mark, mark_args) = w.sent
    assert delete.startswith("DELETE FROM loom.namespace_grants WHERE org = $1 AND subject = $2")
    assert delete_args == ("acme", "user:u1")
    assert "UPDATE loom.erasure_ledger SET pg_steps" in mark
    assert mark_args[0] == "acme" and mark_args[2] == "pg_grants.revoke"
    assert w.changes == [("acme", ["user:u1"])]
    assert await steps_pg.delete_pg_grants_by_user("acme", "u\x00") == 0
    assert opened == [True]
