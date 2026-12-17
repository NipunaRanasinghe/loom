"""The groups' and the collection tree's Postgres heads (`server.core.pg_groups`), on a
database of the test's own (LOOM_PG_DSN): a group write stores the group whole and its
members as rows, versioned by Postgres above the row it replaces, and moves the org's
groups generation; a principal's groups and the live groups with a member are read from
the member rows; a user erasure takes the user out of their groups and blanks them as a
collection's creator; a tree write moves the collections generation and a delete makes
the children top-level; the in-use reads see a live tree row and an org of groups alone;
the readers use the indexes the migration made; an org deletion's batches take the groups,
their members and the tree; and, with the test ClickHouse (LOOM_CH_*), the boot copies
take every ClickHouse group and tree row, deleted ones too, turn each members array into
rows, skip a member Postgres cannot store and leave the ClickHouse rows frozen, out of
which a user erasure takes the user, so that a copy after a Postgres restore to before
the first brings the user back nowhere."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import ch, grant_cache, mode_steps, pg, pg_groups
from server.core.ch import CHClient
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = "groups-head"
AT = datetime(2030, 5, 6, 7, 8, 9, 123_000)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        grant_cache.clear()
        try:
            yield target
        finally:
            grant_cache.clear()
            await pg.close_pool()


async def _fetch(dsn: str, sql: str, *args: object) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(dsn)
    try:
        return list(await conn.fetch(sql, *args))
    finally:
        await conn.close()


async def _generation(dsn: str, kind: str, org: str = ORG) -> int:
    rows = await _fetch(
        dsn,
        "SELECT generation FROM loom.cache_generations WHERE org = $1 AND kind = $2",
        org,
        kind,
    )
    return int(rows[0]["generation"]) if rows else 0


def _group(**over: Any) -> dict[str, Any]:
    return {
        "org": ORG,
        "group_id": "finance",
        "display_name": "Finance",
        "external_id": "fin",
        "members": ["user:bob", "user:amy"],
        "deleted": False,
        "created_at": AT,
        "updated_at": AT,
        "version": 1,
        **over,
    }


async def _members(dsn: str, group_id: str = "finance") -> list[tuple[str, int]]:
    """Each member row of the group, with the transaction that wrote it."""
    rows = await _fetch(
        dsn,
        "SELECT member, xmin::text::bigint AS tx FROM loom.principal_group_members"
        " WHERE org = $1 AND group_id = $2 ORDER BY member",
        ORG,
        group_id,
    )
    return [(str(r["member"]), int(r["tx"])) for r in rows]


async def test_a_group_write_stores_its_members_as_rows_and_moves_groups(dsn: str) -> None:
    await pg_groups.write_group(_group())
    stored = await pg_groups.group(ORG, "finance")
    assert stored is not None
    for column, value in _group(members=["user:amy", "user:bob"]).items():
        if column != "version":
            assert stored[column] == value, column
    assert stored["version"] > 1  # Postgres's clock, whatever the writer sent
    assert await _generation(dsn, grant_cache.GROUPS) == 1

    # A change writes only the members it changes, and versions the group above itself.
    before = await _members(dsn)
    await pg_groups.write_group(_group(members=["user:bob", "user:cat"], display_name="Fin"))
    after = await _members(dsn)
    assert [m for m, _ in after] == ["user:bob", "user:cat"]
    assert dict(after)["user:bob"] == dict(before)["user:bob"]
    changed = await pg_groups.group(ORG, "finance")
    assert changed is not None and changed["version"] > stored["version"]
    assert changed["display_name"] == "Fin"
    assert await _generation(dsn, grant_cache.GROUPS) == 2


async def test_a_principals_groups_come_from_its_member_rows(dsn: str) -> None:
    from server.auth import sharing

    await pg_groups.write_group(_group())
    await pg_groups.write_group(_group(group_id="audit", members=["user:bob"]))
    await pg_groups.write_group(_group(group_id="empty", members=[]))
    await pg_groups.write_group(_group(group_id="gone", members=[], deleted=True))
    assert await sharing.groups_of(ORG, "user:bob") == ["group:audit", "group:finance"]
    assert await sharing.groups_of(ORG, "user:zed") == []
    assert await sharing.groups_with_members(ORG) == frozenset({"group:audit", "group:finance"})
    total, page = await pg_groups.group_page(ORG, ("external_id", "fin"), 10, 0)
    assert total == 3 and [g["group_id"] for g in page] == ["audit", "empty", "finance"]
    assert (await pg_groups.group_page(ORG, None, 1, 1))[1][0]["group_id"] == "empty"
    assert await pg_groups.group(ORG, "gone") is None


async def test_a_user_erasure_takes_the_user_out_of_groups_and_off_the_tree(dsn: str) -> None:
    """The heads' rows, which the Postgres steps change."""
    from server.erasure.store import steps_pg

    await pg_groups.write_group(_group())
    await pg_groups.write_collections(
        [
            {"org": ORG, "namespace": "col-a", "owner": "user:bob", "created_at": AT},
            {"org": ORG, "namespace": "col-b", "owner": "user:amy", "created_at": AT},
        ]
    )
    before = await pg_groups.group(ORG, "finance")
    assert before is not None
    # A promoted node's check counts the group and the tree row as written after an erasure
    # an hour old: running the steps again would change them.
    steps = {"pg_groups.remove_member", "pg_collections.forget_owner"}
    hour = timedelta(hours=1)
    assert (
        await steps_pg.pg_written_after(ORG, "user_id", "bob", datetime.now(UTC) - hour, steps) == 2
    )
    assert (
        await steps_pg.pg_written_after(ORG, "user_id", "bob", datetime.now(UTC) + hour, steps) == 0
    )
    generation = await _generation(dsn, grant_cache.GROUPS)
    assert await pg_groups.member_groups(ORG, "user:bob") == ["finance"]
    assert await pg_groups.remove_member(ORG, "finance", "user:bob") == 1
    assert await pg_groups.remove_member(ORG, "finance", "user:bob") == 0
    after = await pg_groups.group(ORG, "finance")
    assert after is not None and after["members"] == ["user:amy"]
    assert after["version"] > before["version"]
    assert await _generation(dsn, grant_cache.GROUPS) == generation + 1

    assert await steps_pg.pg_collections_created_by(ORG, "bob") == ["col-a"]
    assert await steps_pg.forget_pg_collection_owner_by_user(ORG, "bob") == 1
    tree = {r["namespace"]: r for r in await pg_groups.children(ORG, "")}
    assert tree["col-a"]["owner"] == "" and tree["col-b"]["owner"] == "user:amy"
    assert await steps_pg.pg_collections_created_by(ORG, "bob") == []


async def test_a_retired_collection_leaves_the_tree_and_its_children_go_to_the_top(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import sharing
    from server.identity.app import collections
    from server.identity.store import collections as collections_repo

    @contextlib.asynccontextmanager
    async def unclaimed(org: str) -> AsyncIterator[None]:
        yield  # the claim's own tests cover it; this one is about the rows

    monkeypatch.setattr(collections, "collections_change", unclaimed)
    await collections_repo.write_rows(
        [
            collections_repo.collection_row(ORG, "col-a", owner="user:amy"),
            collections_repo.collection_row(ORG, "col-b", parent="col-a", owner="user:amy"),
        ]
    )
    assert (await sharing.tree(ORG)).lineage("col-b") == ["col-b", "col-a"]
    generation = await _generation(dsn, grant_cache.COLLECTIONS)
    assert await collections.retire(ORG, "col-a") is True
    assert await collections_repo.fetch(ORG, "col-a") is None
    child = await collections_repo.fetch(ORG, "col-b")
    assert child is not None and child["parent"] == "" and child["owner"] == "user:amy"
    # One transaction: the generation moves once, and this process drops its tree.
    assert await _generation(dsn, grant_cache.COLLECTIONS) == generation + 1
    assert (await sharing.tree(ORG)).parent == {"col-b": ""}


async def test_the_in_use_reads_see_a_live_tree_row_and_an_org_of_groups_alone(
    dsn: str,
) -> None:
    from server.erasure.store import steps_pg

    await pg_groups.write_collections(
        [
            {"org": ORG, "namespace": "col-live"},
            {"org": ORG, "namespace": "col-gone", "deleted": True},
        ]
    )
    assert await steps_pg.pg_holds_namespace(ORG, "col-live")
    assert not await steps_pg.pg_holds_namespace(ORG, "col-gone")
    groups_only = unique_org("groups-org")
    await pg_groups.write_group(_group(org=groups_only, members=[], deleted=True))
    assert await steps_pg.pg_holds_org(groups_only)
    assert not await steps_pg.pg_holds_org(unique_org("groups-none"))


async def _plan(dsn: str, sql: str, *args: object) -> str:
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET enable_seqscan = off")
        return "\n".join(r[0] for r in await conn.fetch("EXPLAIN " + sql, *args))
    finally:
        await conn.close()


async def test_the_member_owner_and_parent_reads_use_their_indexes(dsn: str) -> None:
    members = await _plan(
        dsn,
        "SELECT group_id FROM loom.principal_group_members WHERE org = $1 AND member = $2",
        ORG,
        "user:bob",
    )
    assert "principal_group_members_by_member" in members
    owner = await _plan(
        dsn, "SELECT namespace FROM loom.collections WHERE org = $1 AND owner = $2", ORG, "u"
    )
    assert "collections_by_owner" in owner
    parent = await _plan(
        dsn,
        "SELECT namespace FROM loom.collections WHERE org = $1 AND parent = $2 AND NOT deleted",
        ORG,
        "col-a",
    )
    assert "collections_by_parent" in parent


@pytest.mark.parametrize("mode", ["force_custom_plan", "force_generic_plan"])
async def test_a_member_rewrite_matches_the_kept_members_by_an_anti_join_in_either_plan(
    dsn: str, mode: str
) -> None:
    """A pooled connection's cached statement is planned for its list on its first runs and
    may be planned generically later. Either way each member row is matched by an anti
    join, not against the whole list as a custom plan of `NOT IN` does once the list
    outgrows work_mem: about 150,000 members at 4MB, fewer than 20,000 at the 64kB set
    here."""
    kept = "{" + ",".join(f"user:{i}" for i in range(20_000)) + "}"
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(f"SET plan_cache_mode = {mode}")
        await conn.execute("SET work_mem = '64kB'")
        await conn.execute(
            f"PREPARE drop_members (text, text, text[]) AS {pg_groups._DROP_MEMBERS}"
        )
        rows = await conn.fetch(f"EXPLAIN EXECUTE drop_members ('o', 'g', '{kept}')")
    finally:
        await conn.close()
    plan = "\n".join(r[0] for r in rows)
    assert "Anti Join" in plan and "SubPlan" not in plan, plan


async def test_org_deletion_deletes_the_groups_their_members_and_the_tree(dsn: str) -> None:
    from server.erasure.store import org_scope

    await pg_groups.write_group(_group())
    await pg_groups.write_collections([{"org": ORG, "namespace": "col-a"}])
    names = [b.table for b in org_scope.PG_ORG_BATCHES]
    mine = ("loom.principal_group_members", "loom.principal_groups", "loom.collections")
    assert names.index(mine[0]) < names.index(mine[1])
    for batch in org_scope.PG_ORG_BATCHES:
        if batch.table in mine:
            done = await _fetch(dsn, org_scope._batch_sql(batch, None), ORG, 1000)
            assert done[0]["n"] >= 1, batch.table
    for table in mine:
        assert not await _fetch(dsn, f"SELECT 1 FROM {table} WHERE org = $1", ORG), table


# -- with the test ClickHouse -------------------------------------------------------------


@pytest.fixture
async def client(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[CHClient]:
    conn = CHClient()
    await conn.connect()
    monkeypatch.setattr(ch, "get_client", lambda: conn)
    try:
        yield conn
    finally:
        await conn.disconnect()


async def _clickhouse_count(client: CHClient, table: str, org: str) -> int:
    sql = (
        f"SELECT count() AS n FROM {table} FINAL WHERE org = {{org:String}}"
        " SETTINGS select_sequential_consistency = 1"
    )
    return int((await client.query_one(sql, {"org": org}) or {})["n"])


async def _copy(client: CHClient, org: str) -> None:
    """Both boot copies, under step names of the test's own."""
    await mode_steps.run_once(f"test_copy:groups:{org}", pg_groups.groups_copy_step(client))
    await mode_steps.run_once(f"test_copy:tree:{org}", pg_groups.collections_copy_step(client))


@pytest.mark.usefixtures("ch_target_required")
async def test_the_copies_take_every_row_make_member_rows_and_leave_clickhouse_frozen(
    dsn: str, client: CHClient
) -> None:
    org = unique_org("groups-copy")
    live = _group(org=org, members=["user:bob", "user:a\x00"], version=11)
    deleted = _group(org=org, group_id="gone", members=[], deleted=True, version=12)
    await client.insert("loom.principal_groups", [live, deleted], settings={"async_insert": 0})
    tree = [
        {"org": org, "namespace": "col-a", "parent": "", "owner": "user:bob", "version": 21},
        {"org": org, "namespace": "col-b", "parent": "col-a", "owner": "", "version": 22},
        {
            "org": org,
            "namespace": "col-c",
            "parent": "",
            "owner": "",
            "deleted": True,
            "version": 23,
        },
    ]
    await client.insert(
        "loom.collections",
        [{**r, "created_at": AT, "deleted": r.get("deleted", False)} for r in tree],
        settings={"async_insert": 0},
    )
    await _copy(client, org)

    rows = await pg.fetch_rows("SELECT * FROM loom.principal_groups WHERE org = $1 ORDER BY 2", org)
    heads = {r["group_id"]: r for r in rows}
    assert sorted(heads) == ["finance", "gone"]
    assert heads["finance"]["version"] == 11 and heads["gone"]["deleted"] is True
    assert heads["finance"]["created_at"] == AT
    # The member Postgres cannot store is left out: the access it gave is lost.
    stored = await _fetch(
        dsn, "SELECT member FROM loom.principal_group_members WHERE org = $1", org
    )
    assert [r["member"] for r in stored] == ["user:bob"]
    copied = await pg.fetch_rows("SELECT * FROM loom.collections WHERE org = $1", org)
    by_name = {r["namespace"]: r for r in copied}
    for source in tree:
        head = by_name[source["namespace"]]
        for column in ("parent", "owner", "version"):
            assert head[column] == source[column], column
        assert head["deleted"] is source.get("deleted", False)
        assert head["created_at"] == AT
    # The ClickHouse rows stay, frozen.
    assert await _clickhouse_count(client, "loom.principal_groups", org) == 2
    assert await _clickhouse_count(client, "loom.collections", org) == 3


@pytest.mark.usefixtures("ch_target_required")
async def test_a_copy_after_a_postgres_restore_brings_an_erased_user_back_nowhere(
    dsn: str, client: CHClient
) -> None:
    from server.erasure.store import steps_pg, steps_principals

    org = unique_org("groups-frozen")
    group = _group(org=org, members=["user:bob", "user:amy"])
    await client.insert("loom.principal_groups", [group], settings={"async_insert": 0})
    tree = {"org": org, "namespace": "col-a", "owner": "user:bob", "created_at": AT, "version": 1}
    await client.insert("loom.collections", [tree], settings={"async_insert": 0})
    await _copy(client, org)

    # The erasure takes the user out of the heads and out of the frozen rows.
    assert await steps_principals.remove_from_frozen_groups(org, "bob") == 1
    assert await pg_groups.remove_member(org, "finance", "user:bob") == 1
    assert await steps_principals.forget_frozen_owner(org, "bob") == 1
    assert await steps_pg.forget_pg_collection_owner_by_user(org, "bob") == 1
    frozen = await client.query_one(
        "SELECT members FROM loom.principal_groups FINAL WHERE org = {org:String}"
        " SETTINGS select_sequential_consistency = 1",
        {"org": org},
    )
    assert frozen is not None and frozen["members"] == ["user:amy"]

    # A Postgres restored to before the copies has neither the heads nor their record.
    for table in ("loom.principal_groups", "loom.collections"):
        await _fetch(dsn, f"DELETE FROM {table} WHERE org = $1", org)
    names = [f"test_copy:groups:{org}", f"test_copy:tree:{org}"]
    await _fetch(dsn, "DELETE FROM loom.mode_step_passes WHERE step = ANY($1::text[])", names)
    await _copy(client, org)
    again = await pg_groups.group(org, "finance")
    assert again is not None and again["members"] == ["user:amy"]
    copied = await pg_groups.collection(org, "col-a")
    assert copied is not None and copied["owner"] == ""
