"""The groups' and the collection tree's Postgres heads (`server.core.pg_groups`): their
schema against the ClickHouse tables they replace, the values a writer may store, the
copies' sanitizing and the frozen rows they leave, the per-principal groups cache, the
Postgres-mode writers, which move each generation once, the user erasure's clearing of the
frozen rows, and the ClickHouse-only paths, which send what they always sent."""

from __future__ import annotations

import contextlib
import logging
import re
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import grant_cache, pg, pg_groups
from server.core.errors import ValidationError

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "schemas" / "pg_migrations" / "070_principal_groups_collections.sql"
ORG = "acme"
AT = datetime(2030, 1, 2, 3, 4, 5, 678_901)


def _clickhouse_columns(table: str) -> list[tuple[str, str]]:
    text = (ROOT / "schemas" / "schema.sql").read_text()
    body = text.split(f"CREATE TABLE IF NOT EXISTS {table}\n(\n", 1)[1].split("\n)", 1)[0]
    out = []
    for line in body.splitlines():
        m = re.match(r"\s*`(\w+)` (.+?)(?: DEFAULT .*)?,?$", line)
        assert m, line
        out.append((m.group(1), m.group(2).rstrip(",")))
    return out


def _postgres_columns(table: str) -> list[str]:
    body = MIGRATION.read_text().split(f"CREATE TABLE IF NOT EXISTS {table} (", 1)[1]
    names = [re.match(r" {4}(\w+) ", line) for line in body.split("\n)", 1)[0].splitlines()]
    return [m.group(1) for m in names if m and m.group(1) not in ("PRIMARY", "FOREIGN")]


# The ClickHouse tables' columns with the types the heads store: a changed type changes
# what a head must hold.
GROUP_TYPES = [
    ("org", "LowCardinality(String)"),
    ("group_id", "String"),
    ("display_name", "String"),
    ("external_id", "String"),
    ("members", "Array(String)"),
    ("deleted", "Bool"),
    ("created_at", "DateTime64(3)"),
    ("updated_at", "DateTime64(3)"),
    ("version", "UInt64"),
]
COLLECTION_TYPES = [
    ("org", "LowCardinality(String)"),
    ("namespace", "String"),
    ("parent", "String"),
    ("owner", "String"),
    ("created_at", "DateTime64(3)"),
    ("deleted", "Bool"),
    ("version", "UInt64"),
]


def test_the_heads_have_the_clickhouse_columns_in_their_order() -> None:
    assert _clickhouse_columns("loom.principal_groups") == GROUP_TYPES
    assert [c for c, _ in GROUP_TYPES] == list(pg_groups.GROUP_COLUMNS)
    assert _postgres_columns("loom.principal_groups") == [
        c for c in pg_groups.GROUP_COLUMNS if c != "members"
    ]
    assert _postgres_columns("loom.principal_group_members") == ["org", "group_id", "member"]
    assert _clickhouse_columns("loom.collections") == COLLECTION_TYPES
    assert [c for c, _ in COLLECTION_TYPES] == list(pg_groups.COLLECTION_COLUMNS)
    assert _postgres_columns("loom.collections") == list(pg_groups.COLLECTION_COLUMNS)


def test_the_heads_are_keyed_and_indexed_as_their_readers_read_them() -> None:
    sql = MIGRATION.read_text()
    assert sql.count("PRIMARY KEY (org, group_id)") == 1
    assert "PRIMARY KEY (org, group_id, member)" in sql
    assert "REFERENCES loom.principal_groups ON DELETE CASCADE" in sql
    assert "ON loom.principal_group_members (org, member)" in sql
    assert "PRIMARY KEY (org, namespace)" in sql
    assert "ON loom.collections (org, owner)" in sql
    assert "ON loom.collections (org, parent) WHERE NOT deleted" in sql


def _group(**over: Any) -> dict[str, Any]:
    return {"org": ORG, "group_id": "g1", "display_name": "G", "external_id": "x", **over}


def test_a_group_row_takes_the_defaults_and_its_members_sorted_once() -> None:
    values = pg_groups.group_values(_group(members=["user:b", "user:a", "user:b"], version=9))
    assert values["members"] == ["user:a", "user:b"]
    assert "version" not in values and values["deleted"] is False
    naive = pg_groups.group_values(_group(created_at=AT, updated_at=AT))
    # Cut to the millisecond, as a DateTime64(3) cuts it.
    assert naive["created_at"] == datetime(2030, 1, 2, 3, 4, 5, 678_000, tzinfo=UTC)
    assert naive["updated_at"] == naive["created_at"]


def test_a_tree_row_takes_the_clickhouse_defaults() -> None:
    values = pg_groups.collection_values({"org": ORG, "namespace": "col-a", "version": 3})
    assert values["parent"] == values["owner"] == "" and values["deleted"] is False
    assert "version" not in values


@pytest.mark.parametrize(
    "build, row",
    [
        (pg_groups.group_values, _group(display_name="a\x00")),
        (pg_groups.group_values, _group(members=["user:\ud800"])),
        (pg_groups.group_values, _group(nope=1)),
        (pg_groups.group_values, {"org": ORG}),
        (pg_groups.collection_values, {"org": ORG, "namespace": "col-a", "owner": "\x00"}),
        (pg_groups.collection_values, {"org": ORG}),
    ],
)
def test_a_writer_row_refuses_what_postgres_cannot_hold(build: Any, row: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        build(row)


def test_a_write_replaces_the_row_whole_and_postgres_sets_its_version() -> None:
    for sql, key in (
        (pg_groups._UPSERT_GROUP, "(org, group_id)"),
        (pg_groups._UPSERT_COLLECTION, "(org, namespace)"),
    ):
        assert f"ON CONFLICT {key} DO UPDATE SET" in sql
        assert "org = EXCLUDED" not in sql
        assert sql.endswith(".version + 1, EXCLUDED.version)")
    assert "deleted = EXCLUDED.deleted" in pg_groups._UPSERT_GROUP
    # The members a write keeps are left alone: only the others go, matched by an anti join
    # whichever plan Postgres caches for the statement.
    assert "AND NOT EXISTS (SELECT 1 FROM unnest($3::text[])" in pg_groups._DROP_MEMBERS
    assert "ON CONFLICT DO NOTHING" in pg_groups._ADD_MEMBERS


async def test_a_read_naming_text_postgres_cannot_store_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refused(*args: Any) -> Any:
        raise AssertionError("sent to Postgres")

    for name in ("fetch", "fetchval", "fetchrow"):
        monkeypatch.setattr(pg, name, refused)
    assert await pg_groups.group(ORG, "g\x00") is None
    assert await pg_groups.group_page(ORG, ("display_name", "\ud800"), 10, 0) == (0, [])
    assert await pg_groups.member_groups(ORG, "user:\x00") == []
    assert await pg_groups.children(ORG, "col-a", "\x00") == []
    assert await pg_groups.owned(ORG, "\x00") == []
    assert await pg_groups.remove_member(ORG, "g1", "\x00") == 0
    with pytest.raises(ValueError):
        await pg_groups.group_page(ORG, ("members", "x"), 10, 0)


class _Conn:
    def __init__(self, exists: frozenset[str] = frozenset()) -> None:
        self.exists = exists
        self.rows: list[tuple[Any, ...]] = []
        self.members: list[tuple[Any, ...]] = []

    async def fetchval(self, sql: str, *args: Any) -> str | None:
        self.rows.append(args)
        return None if args[1] in self.exists else str(args[1])

    async def execute(self, sql: str, *args: Any) -> None:
        assert sql == pg_groups._ADD_MEMBERS
        self.members.append(args)


class _CH:
    def __init__(self, pages: list[list[dict[str, Any]]]) -> None:
        self.pages = pages
        self.sent: list[str] = []
        self.params: list[dict[str, Any]] = []

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.sent.append(sql)
        self.params.append(params)
        return self.pages.pop(0) if self.pages else []


async def _copy(make: Any, found: list[dict[str, Any]], conn: _Conn) -> int:
    """One page of the step `make` builds, holding `found`, inserted over `conn`."""
    page = await make(_CH([found])).page(None)
    return int(await page.insert(conn))


async def test_the_group_copy_makes_member_rows_and_skips_what_it_cannot_store(
    caplog: pytest.LogCaptureFixture,
) -> None:
    found = [
        _group(members=["user:b", "user:\x00", "user:a"], version=5, display_name="Fin\x00"),
        _group(group_id="g2", members=[], deleted=True, version=6),
        _group(group_id="g\x00", members=["user:c"], version=7),
        _group(group_id="g3", members=["user:d"], version=8),
    ]
    conn = _Conn(exists=frozenset({"g3"}))
    with caplog.at_level(logging.WARNING):
        assert await _copy(pg_groups.groups_copy_step, found, conn) == 2
    first, deleted, kept = conn.rows
    written = pg_groups._GROUP_WRITTEN
    assert first[-1] == 5 and first[written.index("display_name")] == "Fin"
    assert deleted[written.index("deleted")] is True and deleted[-1] == 6
    assert kept[1] == "g3"
    # A group already copied keeps the members it has; the access a member Postgres
    # cannot store gave is lost.
    assert conn.members == [(ORG, "g1", ["user:a", "user:b"]), (ORG, "g2", [])]
    assert "skips acme/g" in caplog.text
    assert "without text or members" in caplog.text


async def test_the_tree_copy_blanks_an_owner_or_parent_it_cannot_store() -> None:
    row = {"org": ORG, "namespace": "col-a", "parent": "col-\x00", "owner": "user:\ud800"}
    conn = _Conn()
    copied = [{**row, "deleted": False, "version": 4}]
    assert await _copy(pg_groups.collections_copy_step, copied, conn) == 1
    (sent,) = conn.rows
    written = pg_groups._COLLECTION_WRITTEN
    assert sent[written.index("parent")] == sent[written.index("owner")] == ""
    assert sent[-1] == 4


async def test_a_copy_refuses_a_version_postgres_cannot_hold() -> None:
    with pytest.raises(ValidationError, match="principal_groups acme/g1: .*version"):
        await _copy(pg_groups.groups_copy_step, [_group(version=2**63)], _Conn())
    with pytest.raises(ValidationError, match="collections acme/c: .*version"):
        tree = [{"org": ORG, "namespace": "c", "version": 2**63}]
        await _copy(pg_groups.collections_copy_step, tree, _Conn())


@pytest.mark.parametrize(
    "make, row, key",
    [
        (pg_groups.groups_copy_step, _group(group_id="b\x00"), "group_id"),
        (pg_groups.collections_copy_step, {"org": ORG, "namespace": "b\x00"}, "namespace"),
    ],
)
async def test_a_copy_pages_in_key_order_and_leaves_clickhouse_as_it_is(
    make: Any, row: dict[str, Any], key: str
) -> None:
    # The page ends on a row the copy skips: its key still goes in the cursor, which jsonb
    # stores, and the next page reads past it.
    ch = _CH([[row]])
    step = make(ch)
    first = await step.page(None)
    assert isinstance(first.last, str) and "\x00" not in first.last
    assert (await step.page(first.last)).insert is None
    assert ch.params[-1]["last"] == "b\x00"
    assert all(sql.startswith("SELECT * FROM loom.") for sql in ch.sent)
    assert "FINAL" in ch.sent[0] and f"ORDER BY org, {key} " in ch.sent[0]
    # The ClickHouse rows stay, frozen, for a copy after a Postgres restore.
    assert step.clear is None


async def test_a_reconcile_runs_the_three_copies_and_sends_clickhouse_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.cli import restore
    from server.core import mode_steps

    ran: list[tuple[str, Any]] = []

    async def run_once(name: str, step: Any) -> None:
        ran.append((name, step.clear))

    monkeypatch.setattr(mode_steps, "run_once", run_once)
    ch = _CH([])
    await restore._access_heads(ch, [])
    assert ran == [
        ("head_copied:namespace_grants", None),
        ("head_copied:principal_groups", None),
        ("head_copied:collections", None),
    ]
    assert ch.sent == []


def test_the_boot_copies_both_heads_after_the_grants() -> None:
    from server import boot

    names = list(boot.MODE_STEPS)
    grants = names.index(boot.COPY_GRANTS)
    assert names[grants + 1 : grants + 3] == [boot.COPY_GROUPS, boot.COPY_COLLECTIONS]


# -- Postgres: the readers and writers ------------------------------------------------


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    grant_cache.clear()
    yield
    grant_cache.clear()


@pytest.mark.sharing_loads
async def test_postgres_reads_a_principals_groups_once_until_a_group_change(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import sharing

    asked: list[str] = []

    async def member_groups(org: str, member: str) -> list[str]:
        asked.append(member)
        return ["finance"] if member == "user:bob" else []

    async def refused(*args: Any) -> Any:
        raise AssertionError("the org's memberships are not read under Postgres")

    monkeypatch.setattr(pg_groups, "member_groups", member_groups)
    monkeypatch.setattr(sharing, "_load_groups", refused)
    assert await sharing.groups_of(ORG, "user:bob") == ["group:finance"]
    assert await sharing.groups_of(ORG, "user:bob") == ["group:finance"]
    assert await sharing.groups_of(ORG, "user:amy") == []
    assert asked == ["user:bob", "user:amy"]
    grant_cache.invalidate("other", kind=grant_cache.GROUPS)
    await sharing.groups_of(ORG, "user:bob")
    assert asked == ["user:bob", "user:amy"]
    grant_cache.invalidate(ORG, kind=grant_cache.GROUPS)
    await sharing.groups_of(ORG, "user:bob")
    assert asked == ["user:bob", "user:amy", "user:bob"]


@pytest.mark.sharing_loads
async def test_postgres_reads_the_live_groups_with_a_member_and_the_tree_from_the_heads(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import sharing

    async def live(org: str) -> list[str]:
        return ["a", "b"]

    async def tree(org: str) -> list[dict[str, Any]]:
        return [{"namespace": "col-b", "parent": "col-a"}, {"namespace": "col-a", "parent": ""}]

    monkeypatch.setattr(pg_groups, "groups_with_members", live)
    monkeypatch.setattr(pg_groups, "tree_rows", tree)
    assert await sharing.groups_with_members(ORG) == frozenset({"group:a", "group:b"})
    assert (await sharing.tree(ORG)).lineage("col-b") == ["col-b", "col-a"]


class _Writing:
    """`grant_cache.writing` without Postgres: the statements its block sends and the
    changes it records."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []
        self.changes: list[grant_cache._Change] = []
        self.answers: list[Any] = []

    async def execute(self, sql: str, *args: Any) -> None:
        self.sent.append((sql, args))

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        return self.answers.pop(0)

    @asynccontextmanager
    async def writing(self) -> AsyncIterator[grant_cache.Writing]:
        yield grant_cache.Writing(self, self.changes)


@pytest.fixture
def writing(monkeypatch: pytest.MonkeyPatch) -> _Writing:
    fake = _Writing()
    monkeypatch.setattr(grant_cache, "writing", fake.writing)
    return fake


async def test_a_group_write_locks_its_row_then_its_members_and_moves_groups_once(
    writing: _Writing,
) -> None:
    await pg_groups.write_group(_group(members=["user:b", "user:a"], created_at=AT))
    (upsert, _), (drop, dropped), (add, added) = writing.sent
    assert upsert == pg_groups._UPSERT_GROUP
    assert (drop, add) == (pg_groups._DROP_MEMBERS, pg_groups._ADD_MEMBERS)
    assert dropped == added == (ORG, "g1", ["user:a", "user:b"])
    assert [(c.org, c.kind) for c in writing.changes] == [(ORG, grant_cache.GROUPS)]


async def test_a_member_removal_locks_the_group_first_and_moves_groups_only_when_it_lands(
    writing: _Writing,
) -> None:
    writing.answers = [1, "user:u1"]
    assert await pg_groups.remove_member(ORG, "g1", "user:u1") == 1
    sent = [sql for sql, _ in writing.sent]
    assert "FOR UPDATE" in sent[0] and sent[1].startswith("DELETE") and "UPDATE" in sent[2]
    assert len(writing.changes) == 1
    writing.sent.clear()
    writing.changes.clear()
    writing.answers = [1, None]  # not a member: nothing changes
    assert await pg_groups.remove_member(ORG, "g1", "user:u1") == 0
    assert len(writing.sent) == 2 and writing.changes == []


async def test_tree_rows_are_written_in_key_order_moving_each_orgs_collections_once(
    writing: _Writing,
) -> None:
    rows = [{"org": ORG, "namespace": ns} for ns in ("col-b", "col-a")]
    await pg_groups.write_collections([*rows, {"org": "beta", "namespace": "col-c"}])
    assert [args[:2] for _, args in writing.sent] == [
        (ORG, "col-a"),
        (ORG, "col-b"),
        ("beta", "col-c"),
    ]
    assert [(c.org, c.kind) for c in writing.changes] == [
        (ORG, grant_cache.COLLECTIONS),
        ("beta", grant_cache.COLLECTIONS),
    ]


async def test_postgres_writers_move_no_clickhouse_watermark(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each head write moves its generation in its own transaction; a writer that also
    announced would move it twice and write `acl_versions`, which Postgres mode never
    reads."""
    from server.erasure.app import saga_steps
    from server.erasure.store import steps_pg, steps_principals
    from server.identity.app import scim_groups
    from server.identity.store import collections as collections_repo
    from server.observability import audit

    written: list[Any] = []

    async def refused(*args: Any, **kw: Any) -> Any:
        raise AssertionError("a ClickHouse watermark or statement under Postgres")

    async def record(*args: Any, **kw: Any) -> int:
        written.append(args)
        return 1

    async def nothing(*args: Any, **kw: Any) -> None:
        return None

    @asynccontextmanager
    async def claim(*args: Any) -> AsyncIterator[None]:
        yield

    async def frozen(table: str, *args: Any) -> int:
        written.append(table)
        return 1

    monkeypatch.setattr(grant_cache, "changed", refused)
    monkeypatch.setattr(scim_groups, "get_client", refused)
    monkeypatch.setattr(pg_groups, "write_group", record)
    monkeypatch.setattr(pg_groups, "write_collections", record)
    monkeypatch.setattr(pg_groups, "member_groups", lambda org, m: _value(["g1"]))
    monkeypatch.setattr(pg_groups, "remove_member", record)
    monkeypatch.setattr(steps_principals, "_mutate", frozen)
    monkeypatch.setattr(steps_pg, "mark_pg_step", nothing)
    monkeypatch.setattr(saga_steps, "group_change", claim)
    monkeypatch.setattr(audit, "emit", nothing)

    row = scim_groups.group_row(ORG, "g1", display_name="G", external_id="", members=[])
    await scim_groups._write(row, event="scim.group_changed", actor="sa:test")
    await collections_repo.write(collections_repo.collection_row(ORG, "col-a"))
    async with grant_cache.clickhouse_announced(ORG, kind=grant_cache.COLLECTIONS):
        await collections_repo.write_rows([collections_repo.collection_row(ORG, "col-b")])
    # The Postgres step changes the head; the ClickHouse one only the frozen groups, which
    # are not read.
    assert await saga_steps._step_remove_from_pg_groups_by_user(ORG, "u1") == 1
    assert await saga_steps._step_remove_from_groups_by_user(ORG, "u1") == 0
    assert len(written) == 5 and "loom.principal_groups" in written


async def test_a_group_postgres_cannot_store_is_refused_before_its_write_or_audit(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The audit follows a write whose reply may be lost; a refused row never began one."""
    from server.identity.app import scim_groups
    from server.observability import audit

    async def refused(*args: Any, **kw: Any) -> Any:
        raise AssertionError("written or audited")

    monkeypatch.setattr(grant_cache, "writing", refused)
    monkeypatch.setattr(audit, "emit", refused)
    row = scim_groups.group_row(ORG, "g1", display_name="G\x00", external_id="", members=[])
    with pytest.raises(ValidationError, match="display_name"):
        await scim_groups._write(row, event="scim.group_created", actor="sa:test")


@pytest.mark.parametrize("postgres", [True, False])
async def test_a_collection_create_moves_the_collections_mark_once(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres the head's write moves the generation and no version is read first;
    under ClickHouse-only the tree row, above the stored version, then the watermark."""
    from server.core import pg_registry
    from server.identity.api.models_collections import CollectionCreateInput
    from server.identity.app import collections
    from server.identity.store import collections as collections_repo

    steps: list[tuple[str, Any]] = []

    class Inserts:
        async def insert(self, table: str, rows: list[dict[str, Any]], **kw: Any) -> None:
            steps.append((table, rows[0].get("version")))

    async def stored_version(org: str, namespace: str, **kw: Any) -> int:
        assert not postgres, "a ClickHouse version read under Postgres"
        return 7

    async def changed(org: str, subjects: Any = None, *, kind: str) -> None:
        assert not postgres, "a ClickHouse watermark under Postgres"
        steps.append(("changed", kind))

    async def head(rows: list[dict[str, Any]]) -> None:
        steps.append(("head", rows[0]["namespace"]))

    async def registry(rows: list[dict[str, Any]]) -> None:
        steps.append(("registry", rows[0]["namespace"]))

    async def nothing(*args: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(collections, "_copy_parent_rules", nothing)
    monkeypatch.setattr(collections, "insert_admin_grant", nothing)
    monkeypatch.setattr(collections, "get_client", lambda: Inserts())
    monkeypatch.setattr(collections_repo, "stored_version", stored_version)
    monkeypatch.setattr(grant_cache, "changed", changed)
    monkeypatch.setattr(pg_groups, "write_collections", head)
    monkeypatch.setattr(pg_registry, "write", registry)
    monkeypatch.setattr("server.auth.authz.identity_write", lambda _org: contextlib.nullcontext())
    create = CollectionCreateInput(org=ORG, namespace="col-new")
    await collections._write_new(create, "col-new", "user:dana")
    if postgres:
        assert steps == [("head", "col-new"), ("registry", "col-new")]
        return
    (tree, version), mark, (directory, _) = steps
    assert (tree, mark, directory) == (
        "loom.collections",
        ("changed", grant_cache.COLLECTIONS),
        "loom.namespaces",
    )
    assert version > 7


@pytest.mark.parametrize("postgres", [True, False])
async def test_a_user_erasure_clears_the_frozen_clickhouse_rows_under_postgres_alone(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under Postgres the ClickHouse group and tree steps mutate only the rows the heads'
    copies left frozen, under no claim; under ClickHouse-only they read the live groups and
    rewrite the live tree under its claim."""
    from server.erasure.app import saga_steps
    from server.erasure.store import mutations, steps_principals

    sent: list[tuple[str, str, str]] = []
    claims: list[Any] = []
    live: list[str] = []

    async def count_then_mutate(table: str, **kw: Any) -> int:
        assert kw["params"] == {"org": ORG, "p": "user:bob"} and kw["final"] is False
        assert kw["count_where"] == kw["mutation_where"]
        sent.append((table, kw["mutation"], kw["mutation_where"]))
        return 1

    def live_step(name: str, value: Any) -> Any:
        async def step(*args: Any, **kw: Any) -> Any:
            live.append(name)
            return value

        return step

    @asynccontextmanager
    async def claim(*args: Any) -> AsyncIterator[None]:
        claims.append(args)
        yield

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(mutations, "count_then_mutate", count_then_mutate)
    for name, value in (
        ("groups_of_user", []),
        ("collections_created_by", []),
        ("forget_collection_owner_by_user", 0),
    ):
        monkeypatch.setattr(steps_principals, name, live_step(name, value))
    monkeypatch.setattr(saga_steps, "collections_change", claim)
    assert await saga_steps._step_remove_from_groups_by_user(ORG, "bob") == 0
    assert await saga_steps._step_forget_collection_owner_by_user(ORG, "bob") == 0
    if not postgres:
        assert sent == [] and claims == [(ORG,)]
        assert live == [
            "groups_of_user",
            "collections_created_by",
            "forget_collection_owner_by_user",
        ]
        return
    assert claims == [] and live == []
    assert sent == [
        (
            "loom.principal_groups",
            "UPDATE members = arrayFilter(m -> m != {p:String}, members)",
            "org = {org:String} AND has(members, {p:String})",
        ),
        ("loom.collections", "UPDATE owner = ''", "org = {org:String} AND owner = {p:String}"),
    ]


async def _value(value: Any) -> Any:
    return value


async def test_postgres_reads_the_live_tree_and_group_legs_of_in_use_from_the_heads(
    postgres: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.erasure.store import steps_pg
    from server.identity.store import namespace_census

    sent: list[str] = []

    async def fetchrow(sql: str, *args: Any) -> None:
        sent.append(sql)

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    await steps_pg.pg_holds_namespace(ORG, "col-a")
    await steps_pg.pg_holds_org(ORG)
    assert "FROM loom.collections WHERE org = $1 AND namespace = $2 AND NOT deleted" in sent[0]
    for table in ("principal_groups", "collections"):
        assert f"FROM loom.{table} WHERE org = $1 LIMIT 1" in sent[1]
    ch = _Recorder()
    await namespace_census.in_use(ORG, "col-a", [], ch=ch)  # type: ignore[arg-type]
    assert "loom.collections" not in ch.reads[0]


# -- ClickHouse-only: what it sends, as ever ---------------------------------------------


class _Recorder:
    def __init__(self, answer: list[dict[str, Any]] | None = None) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.reads: list[str] = []
        self.answer = answer or []

    async def insert(self, table: str, rows: list[dict[str, Any]], **kw: Any) -> None:
        self.inserts.append((table, rows))

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        self.reads.append(sql)
        return self.answer[0] if self.answer else None

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.reads.append(sql)
        return self.answer


@pytest.fixture
def clickhouse_only(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """ClickHouse-only, with every entry of the heads refusing."""

    def refuse(name: str) -> Any:
        async def refused(*args: Any, **kw: Any) -> Any:
            raise AssertionError(f"pg_groups.{name} under ClickHouse-only")

        return refused

    monkeypatch.setattr(pg, "enabled", lambda: False)
    for name in (
        "group",
        "group_page",
        "member_groups",
        "groups_with_members",
        "write_group",
        "remove_member",
        "collection",
        "children",
        "tree_rows",
        "owned",
        "write_collections",
        "forget_owner",
    ):
        monkeypatch.setattr(pg_groups, name, refuse(name))
    grant_cache.clear()
    yield
    grant_cache.clear()


@pytest.mark.sharing_loads
async def test_clickhouse_only_reads_and_writes_the_tree_in_clickhouse(
    clickhouse_only: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import sharing
    from server.core import ch as ch_module
    from server.identity.store import collections as collections_repo

    ch = _Recorder([{"namespace": "col-a", "parent": ""}])
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    row = collections_repo.collection_row(ORG, "col-a")
    await collections_repo.write(row, ch=ch)  # type: ignore[arg-type]
    assert ch.inserts == [("loom.collections", [row])]
    await collections_repo.fetch(ORG, "col-a", ch=ch)  # type: ignore[arg-type]
    await collections_repo.children(ORG, "col-a", ch=ch)  # type: ignore[arg-type]
    assert (await sharing.tree(ORG)).parent == {"col-a": ""}
    assert all("FROM loom.collections FINAL" in sql for sql in ch.reads)
    assert len(ch.reads) == 3


@pytest.mark.sharing_loads
async def test_clickhouse_only_reads_and_writes_groups_in_clickhouse(
    clickhouse_only: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import sharing
    from server.core import ch as ch_module
    from server.erasure.store import steps_principals
    from server.identity.app import scim_groups
    from server.observability import audit

    ch = _Recorder([{"group_id": "g1", "members": ["user:bob"]}])
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    monkeypatch.setattr(scim_groups, "get_client", lambda: ch)

    async def nothing(*args: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(audit, "emit", nothing)
    assert await sharing.groups_of(ORG, "user:bob") == ["group:g1"]
    assert await sharing.groups_with_members(ORG) == frozenset({"group:g1"})
    found = await steps_principals.groups_of_user(ORG, "bob", ch=ch)  # type: ignore[arg-type]
    assert found == ["g1"]
    await scim_groups.fetch_group(ORG, "g1")
    row = scim_groups.group_row(ORG, "g1", display_name="G", external_id="", members=[])
    await scim_groups._write(row, event="scim.group_changed", actor="sa:test")
    assert [t for t, _ in ch.inserts] == ["loom.principal_groups", "loom.acl_versions"]
    assert all("FROM loom.principal_groups FINAL" in sql for sql in ch.reads)
