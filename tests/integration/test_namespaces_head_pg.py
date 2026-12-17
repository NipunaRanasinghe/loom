"""The namespace registry's Postgres head (`server.core.pg_registry`), on a database of the
test's own (LOOM_PG_DSN): an explicit write stores the whole row, owes its mirror delivery
and bumps the org's `namespaces` generation; an autoregistration never replaces an
explicit row and bumps nothing; two changes of one row under its lock both survive; the
head's orgs name each org once; the range CHECKs refuse what the mirror's columns cannot
hold; and, with the test ClickHouse (LOOM_CH_*), the boot copy takes each ClickHouse row
into the head and owes the mirror the rows it had to clean, which the sender lands."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import asyncpg
import pytest

from server.core import ch, grant_cache, mode_steps, pg, pg_mirrors, pg_registry
from server.core.ch import CHClient
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = "registry-head"


async def _unsent(org: str, seqs: list[int]) -> None:
    return None


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg_mirrors, "_mirrors", {pg_registry.TABLE: pg_registry.MIRROR})
        # The database has no sender: a write owes its delivery and does not wait for it.
        monkeypatch.setattr(pg_mirrors, "landed", _unsent)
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


async def _generation(dsn: str) -> int:
    rows = await _fetch(
        dsn,
        "SELECT generation FROM loom.cache_generations WHERE org = $1 AND kind = $2",
        ORG,
        grant_cache.NAMESPACES,
    )
    return int(rows[0]["generation"]) if rows else 0


async def test_a_write_stores_the_row_owes_its_delivery_and_moves_the_generation(
    dsn: str,
) -> None:
    created = datetime(2030, 5, 6, 7, 8, 9, tzinfo=UTC)
    row = {
        "org": ORG,
        "namespace": "team",
        "owner_email": "owner@example.com",
        "description": "the team's notes",
        "tags": ["a", "b"],
        "retention_days": 30,
        "evidence_threshold": 3_000_000_000,
        "conflict_threshold": 0.5,
        "user_corrections": None,
        "created_at": created,
    }
    await pg_registry.write([row])
    stored = await pg_registry.row(ORG, "team")
    assert stored is not None
    for column, value in row.items():
        expected = value.replace(tzinfo=None) if isinstance(value, datetime) else value
        assert stored[column] == expected, column
    # Every column the write left out holds its default.
    assert stored["active"] is True and stored["visibility"] == "private"
    owed = await _fetch(
        dsn,
        "SELECT row_key FROM loom.mirror_deliveries WHERE org = $1 AND tbl = $2",
        ORG,
        pg_registry.TABLE,
    )
    assert [list(r["row_key"]) for r in owed] == [["team"]]
    assert await _generation(dsn) == 1


async def test_an_autoregistration_never_replaces_an_explicit_row_and_bumps_nothing(
    dsn: str,
) -> None:
    await pg_registry.write([{"org": ORG, "namespace": "home", "title": "mine"}])
    before = await _generation(dsn)
    late = {
        "org": ORG,
        "namespace": "home",
        "title": "",
        "updated_at": datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC),
    }
    fresh = {**late, "namespace": "new"}
    assert await pg_registry.autoregister([late, fresh]) == ["new"]
    assert (await pg_registry.row(ORG, "home") or {})["title"] == "mine"
    assert await pg_registry.exists(ORG, "new")
    assert await _generation(dsn) == before


async def test_changes_of_one_row_under_its_lock_both_survive(dsn: str) -> None:
    await pg_registry.write([{"org": ORG, "namespace": "shared"}])

    def tag(name: str) -> pg_registry.Change:
        return lambda held: held and {**held, "tags": [*held["tags"], name]}

    await asyncio.gather(*(pg_registry.change(ORG, "shared", tag(f"t{i}")) for i in range(8)))
    stored = await pg_registry.row(ORG, "shared")
    assert stored is not None and sorted(stored["tags"]) == [f"t{i}" for i in range(8)]


async def test_a_rewrite_changes_the_matching_rows_alone_and_owes_their_deliveries(
    dsn: str,
) -> None:
    await pg_registry.write(
        [
            {"org": ORG, "namespace": "mine", "owner_email": "user:ann", "title": "Ann"},
            {"org": ORG, "namespace": "theirs", "owner_email": "user:bob", "title": "Bob"},
        ]
    )
    await _fetch(dsn, "DELETE FROM loom.mirror_deliveries")
    before = await _generation(dsn)
    rewritten = await pg_registry.rewrite(
        ORG, "owner_email = $2", "owner_email = '', title = ''", "user:ann"
    )
    assert rewritten == ["mine"]
    mine, theirs = await pg_registry.row(ORG, "mine"), await pg_registry.row(ORG, "theirs")
    assert mine is not None and (mine["owner_email"], mine["title"]) == ("", "")
    assert theirs is not None and (theirs["owner_email"], theirs["title"]) == ("user:bob", "Bob")
    owed = await _fetch(dsn, "SELECT row_key FROM loom.mirror_deliveries WHERE org = $1", ORG)
    assert [list(r["row_key"]) for r in owed] == [["mine"]]
    assert await _generation(dsn) > before


async def test_the_heads_orgs_name_each_org_once_whatever_its_rows(dsn: str) -> None:
    await pg_registry.write(
        [
            {"org": "b-org", "namespace": "one"},
            {"org": "b-org", "namespace": "two", "active": False},
            {"org": "a-org", "namespace": "one", "active": False},
            {"org": "c-org", "namespace": "one"},
        ]
    )
    assert await pg_registry.orgs() == ["a-org", "b-org", "c-org"]


async def test_the_head_refuses_what_its_mirror_columns_cannot_hold(dsn: str) -> None:
    for column, value in (
        ("evidence_threshold", 2**32),
        ("retention_days", 65_536),
        ("warm_days", -1),
    ):
        with pytest.raises(asyncpg.CheckViolationError):
            await _fetch(
                dsn,
                f"INSERT INTO loom.namespaces (org, namespace, {column}) VALUES ($1, $2, $3)",
                ORG,
                f"bad-{column}",
                value,
            )


@pytest.fixture
async def client(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[CHClient]:
    """The test ClickHouse, its statements under the mirrors' guard, with no mirror
    registered yet (as at the boot copy)."""
    monkeypatch.setattr(pg_mirrors, "_mirrors", {})
    conn = CHClient()
    await conn.connect()
    monkeypatch.setattr(ch, "get_client", lambda: conn)
    monkeypatch.setattr(ch, "_STATEMENT_GUARDS", [pg_mirrors.guard])
    try:
        yield conn
    finally:
        await conn.disconnect()


@pytest.mark.usefixtures("ch_target_required")
async def test_the_copy_takes_each_clickhouse_row_and_owes_the_ones_it_cleaned(
    dsn: str, client: CHClient
) -> None:
    org = unique_org("registry-copy")
    at = datetime(2030, 5, 6, 7, 8, 9)
    plain = {
        "org": org,
        "namespace": "plain",
        "owner_email": "owner@example.com",
        "description": "the team's notes",
        "tags": ["a"],
        "retention_days": 30,
        "evidence_threshold": 4_000_000_000,
        "conflict_threshold": 0.25,
        "classification": "restricted",
        "retention_changed_at": datetime(2030, 5, 6, 7, 8, 9, 123000),
        "created_at": at,
        "updated_at": at,
    }
    # Text Postgres cannot store: the copy cleans it and owes the mirror the clean row.
    dirty = {
        **plain,
        "namespace": "dirty",
        "owner_email": "own\x00er@example.com",
        "description": "bad\x00text",
    }
    await client.insert("loom.namespaces", [plain, dirty], settings={"async_insert": 0})
    sql = "SELECT * FROM loom.namespaces FINAL WHERE org = {org:String} AND namespace = {ns:String}"
    source = await client.query_one(sql, {"org": org, "ns": "plain"})
    pg_registry.register_mirror()
    await mode_steps.run_once(f"test_copy:{org}", pg_registry.copy_step(client))

    head = await pg_registry.row(org, "plain")
    assert source is not None and head is not None
    for column in pg_registry.NAMES:
        assert head[column] == source[column], column

    cleaned = await pg_registry.row(org, "dirty")
    assert cleaned is not None
    assert (cleaned["owner_email"], cleaned["description"]) == ("", "badtext")
    owed = await _fetch(dsn, "SELECT row_key FROM loom.mirror_deliveries WHERE org = $1", org)
    assert [list(r["row_key"]) for r in owed] == [["dirty"]]
    assert (await pg_mirrors.send_pass(pg_registry.TABLE)).landed == 1
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        landed = await client.query_one(sql, {"org": org, "ns": "dirty"})
    assert landed is not None
    assert (landed["owner_email"], landed["description"]) == ("", "badtext")


@pytest.mark.usefixtures("ch_target_required")
async def test_a_patched_read_takes_an_owing_orgs_rows_past_one_form_field(
    dsn: str, client: CHClient
) -> None:
    # Bound as one parameter, these rows pass ClickHouse's 128 KiB form field limit.
    org = unique_org("registry-patch")
    rows = [{"org": org, "namespace": f"ns-{i:05d}", "description": "d" * 80} for i in range(2000)]
    pg_registry.register_mirror()
    await pg_registry.write(rows)  # owed, never sent
    with pg_registry.patching(("org", "namespace", "description")) as registry:
        params: dict[str, object] = {"org": org}
        source = await registry.source(params)
        got = await client.query_one(
            f"SELECT count() AS n, countIf(description != '') AS described FROM {source} "
            "WHERE org = {org:String}",
            params,
        )
    assert sum(1 for k in params if k.startswith(pg_mirrors.PATCH_PARAM)) > 1
    assert got is not None and (got["n"], got["described"]) == (2000, 2000)
