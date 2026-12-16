"""The repository registry's Postgres head (`server.core.pg_code_repos`), on a database of
the test's own (LOOM_PG_DSN): a write stores the whole row and owes its mirror delivery; an
access change keeps every other column, a token a reseal rewrote included; a removal keeps
every column but `active`. With a ClickHouse database of the test's own (LOOM_CH_*), cut
from the test ClickHouse's tables, the boot step copies each row with its token and version,
but those of an org whose deletion has passed its Postgres batches, and swaps in a mirror
without the token, a restricted add answers once the sender landed it, the step run again
over the rebuilt table, as after a Postgres restored to before it, takes the mirror's rows
without a token and logs their keys, `loom reconcile` records the step only over a mirror
without the token, and the name-in-use check refuses before the step and then reads the
head and waits on no delivery of the mirror."""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from server.core import ch, mode_steps, pg, pg_code_repos, pg_mirrors
from server.core.ch import CHClient
from server.erasure.app import ledger_reads
from server.erasure.store import org_deletions, steps_pg
from server.identity.store import namespace_census
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

TABLE = pg_code_repos.TABLE


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg_mirrors, "_mirrors", {TABLE: pg_code_repos.MIRROR})
        monkeypatch.setattr(mode_steps, "_passed", set())
        try:
            yield target
        finally:
            await pg.close_pool()


async def _fetch(dsn: str, sql: str, *args: object) -> list[asyncpg.Record]:
    conn = await asyncpg.connect(dsn)
    try:
        return list(await conn.fetch(sql, *args))
    finally:
        await conn.close()


@pytest.fixture
async def copied(dsn: str) -> str:
    """The head with the boot step recorded as passed, as after a first boot."""
    await _fetch(
        dsn,
        "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now())",
        pg_code_repos.STEP,
    )
    return dsn


def _entry(org: str, namespace: str, **fields: Any) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": namespace,
        "repo": "acme/app",
        "git_remote": "github.com/acme/app",
        "git_branch": "main",
        "path_prefixes": ["src"],
        "exclude": ["vendor"],
        "classification": "standard",
        "join_policy": "approval",
        "github_token_enc": "sealed:one",
        "created_by": "ann",
        "active": True,
        "created_at": datetime(2030, 5, 6, 7, 8, 9, tzinfo=UTC),
        "exclude_generated": True,
        "scip_producer": "scip-python",
        "row_kind": "",
        "git_proxy_identity": "proxy",
        "base_namespace": "code-base",
        "embed_exclude": ["docs"],
        "forge": "github",
        "depends_on": ["acme/lib"],
        "scip_extra_producers": ["scip-go"],
        "scip_ts_projects": ["web"],
        "include_contrib": 3,
        "include_contrib_paths": ["contrib"],
        "ignore_file": None,
        **fields,
    }


def _same(stored: dict[str, Any] | None, written: dict[str, Any], *, but: set[str]) -> None:
    assert stored is not None
    for column, value in written.items():
        if column in but:
            continue
        expected = value.replace(tzinfo=None) if isinstance(value, datetime) else value
        assert stored[column] == expected, column


async def _owed(dsn: str, org: str) -> list[list[str]]:
    rows = await _fetch(
        dsn,
        "SELECT row_key FROM loom.mirror_deliveries WHERE org = $1 AND tbl = $2 ORDER BY seq",
        org,
        TABLE,
    )
    return [list(r["row_key"]) for r in rows]


async def test_a_write_stores_the_whole_row_and_owes_its_delivery(copied: str) -> None:
    org = unique_org("repos-head")
    written = _entry(org, "code-app")
    await pg_code_repos.put(written)
    stored = await pg_code_repos.row(org, "code-app")
    _same(stored, written, but=set())
    assert stored is not None and stored["version"] > 0 and stored["updated_at"] is not None
    assert await _owed(copied, org) == [["code-app"]]

    # A newer whole row replaces it: a column it leaves out takes its default.
    await pg_code_repos.put({"org": org, "namespace": "code-app", "repo": "acme/other"})
    again = await pg_code_repos.row(org, "code-app")
    assert again is not None and again["version"] > stored["version"]
    assert (again["repo"], again["path_prefixes"], again["github_token_enc"]) == (
        "acme/other",
        [],
        "",
    )
    assert await pg_code_repos.is_registered(org, "code-app")


async def test_an_access_change_keeps_every_other_column(copied: str) -> None:
    org = unique_org("repos-access")
    written = _entry(org, "code-app")
    await pg_code_repos.put(written)
    before = await pg_code_repos.row(org, "code-app")
    # A reseal rewrites the sealed token in place after the change read the row.
    await _fetch(
        copied,
        "UPDATE loom.code_repos SET github_token_enc = 'sealed:two' WHERE org = $1",
        org,
    )
    assert await pg_code_repos.change_access(
        org, "code-app", classification="standard", join_policy="open", created_by="bob"
    )
    after = await pg_code_repos.row(org, "code-app")
    _same(after, written, but={"join_policy", "created_by", "github_token_enc"})
    assert after is not None and before is not None
    assert (after["join_policy"], after["created_by"]) == ("open", "bob")
    assert after["github_token_enc"] == "sealed:two"
    assert after["version"] > before["version"]
    assert not await pg_code_repos.change_access(
        org, "code-none", classification="standard", join_policy="open", created_by="bob"
    )


async def test_a_removal_keeps_every_column_but_active(copied: str) -> None:
    org = unique_org("repos-remove")
    written = _entry(org, "code-app")
    await pg_code_repos.put(written)
    assert await pg_code_repos.deactivate(org, "code-app")
    stored = await pg_code_repos.row(org, "code-app")
    _same(stored, written, but={"active"})
    assert stored is not None and stored["active"] is False
    assert not await pg_code_repos.deactivate(org, "code-app")
    assert not await pg_code_repos.is_registered(org, "code-app")
    assert await _owed(copied, org) == [["code-app"], ["code-app"]]


@pytest.fixture
async def client(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[CHClient]:
    """A ClickHouse database of the test's own standing in for the configured schema, with
    a copy of the test ClickHouse's `code_repos` table and its token column, so the step's
    rebuild swaps no table another test reads; no mirror is registered yet (as at the boot
    copy)."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    name = f"loom_it_repos_{uuid.uuid4().hex[:10]}"
    conn = CHClient()
    await conn.connect()
    try:
        await conn.execute(f"CREATE DATABASE {name}")
        await conn.execute(f"CREATE TABLE {name}.code_repos AS loom.code_repos")
        # The table the server's own first boot rebuilt has no token column.
        await conn.execute(
            f"ALTER TABLE {name}.code_repos "
            "ADD COLUMN IF NOT EXISTS github_token_enc String AFTER join_policy"
        )
        # The other tables the name-in-use check reads.
        for table in namespace_census.STATE_TABLES:
            if table != TABLE:
                await conn.execute(f"CREATE TABLE {name}.{table.split('.')[1]} AS {table}")
        monkeypatch.setattr(settings, "ch_database", name)
        monkeypatch.setattr(pg_mirrors, "_mirrors", {})
        monkeypatch.setattr(ch, "get_client", lambda: conn)
        monkeypatch.setattr(ch, "_STATEMENT_GUARDS", [pg_mirrors.guard])
        yield conn
    finally:
        await conn.execute(f"DROP DATABASE IF EXISTS {name} SYNC")
        await conn.disconnect()


async def _columns(client: CHClient) -> set[str]:
    rows = await client.query_all(
        "SELECT name FROM system.columns WHERE database = {db:String} AND table = 'code_repos'",
        params={"db": settings.ch_database},
    )
    return {str(r["name"]) for r in rows}


async def _mirror(client: CHClient, org: str) -> list[dict[str, Any]]:
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        return await client.query_all(
            "SELECT * FROM loom.code_repos FINAL WHERE org = {org:String} ORDER BY namespace",
            params={"org": org},
        )


async def _send(table: str, until: asyncio.Task[Any]) -> None:
    while not until.done():
        await pg_mirrors.send_pass(table)
        await asyncio.sleep(0.05)
    await until


def _step(client: CHClient) -> mode_steps.Step:
    return pg_code_repos.copy_step(client, org_deletions.past_batches)


def _source(org: str, namespace: str, version: int, **fields: Any) -> dict[str, Any]:
    at = datetime(2030, 5, 6, 7, 8, 9)
    return _entry(org, namespace, created_at=at, updated_at=at, version=version, **fields)


async def test_the_step_copies_each_row_and_swaps_in_a_mirror_without_the_token(
    dsn: str, client: CHClient
) -> None:
    org = unique_org("repos-copy")
    deleting = unique_org("repos-deleting")
    version = 1_900_000_000_000_000_000
    await client.insert(
        TABLE,
        [
            _source(org, "code-app", version, repo="acme/older"),
            _source(org, "code-app", version + 1, classification="restricted"),
            _source(org, "code-gone", version, active=False, github_token_enc=""),
            _source(deleting, "code-app", version),
        ],
        settings={"async_insert": 0},
    )
    # A deletion past its Postgres batches would delete no row copied now.
    await _fetch(
        dsn,
        "INSERT INTO loom.org_deletions (org, stop_from, d_s, step) VALUES ($1, now(), 1, $2)",
        deleting,
        org_deletions.ERASE,
    )
    source = await client.query_all(
        "SELECT * FROM loom.code_repos FINAL WHERE org = {org:String} ORDER BY namespace",
        params={"org": org},
    )
    pg_code_repos.register_mirror()
    assert await mode_steps.run_once(pg_code_repos.STEP, _step(client)) == 2
    await mode_steps.require_passed(pg_code_repos.STEP)

    for want in source:
        head = await pg_code_repos.row(org, str(want["namespace"]))
        assert head is not None
        for column in pg_code_repos.NAMES:
            assert head[column] == want[column], (want["namespace"], column)
    assert pg_code_repos.TOKEN not in await _columns(client)
    mirror = await _mirror(client, org)
    assert mirror == [
        {c: v for c, v in want.items() if c != pg_code_repos.TOKEN} for want in source
    ]
    assert await _fetch(dsn, "SELECT 1 FROM loom.mirror_deliveries WHERE tbl = $1", TABLE) == []
    assert await pg_code_repos.row(deleting, "code-app") is None
    assert await _mirror(client, deleting) == []


async def test_a_restricted_add_answers_once_the_sender_landed_it(
    dsn: str, client: CHClient
) -> None:
    org = unique_org("repos-land")
    pg_code_repos.register_mirror()
    await mode_steps.run_once(pg_code_repos.STEP, _step(client))

    written = _entry(org, "code-app", classification="restricted")
    await _send(TABLE, asyncio.create_task(pg_code_repos.put(written)))
    assert await _owed(dsn, org) == []
    (landed,) = await _mirror(client, org)
    _same(landed, written, but={pg_code_repos.TOKEN})
    assert pg_code_repos.TOKEN not in landed

    assert await pg_code_repos.deactivate(org, "code-app")
    while await _owed(dsn, org):
        await pg_mirrors.send_pass(TABLE)
    (removed,) = await _mirror(client, org)
    assert removed["active"] is False and removed["version"] > landed["version"]


async def test_the_step_run_again_over_the_mirror_takes_its_rows_without_a_token(
    dsn: str, client: CHClient, caplog: pytest.LogCaptureFixture
) -> None:
    org = unique_org("repos-again")
    await client.insert(TABLE, [_source(org, "code-app", 7)], settings={"async_insert": 0})
    pg_code_repos.register_mirror()
    await mode_steps.run_once(pg_code_repos.STEP, _step(client))

    # A Postgres restored to before the step passed: an empty head and no record of it.
    await _fetch(dsn, "DELETE FROM loom.code_repos")
    await _fetch(dsn, "DELETE FROM loom.mode_step_passes WHERE step = $1", pg_code_repos.STEP)
    with caplog.at_level(logging.WARNING, logger=pg_code_repos.log.name):
        await mode_steps.run_once(pg_code_repos.STEP, _step(client))

    head = await pg_code_repos.row(org, "code-app")
    assert head is not None and head["github_token_enc"] == ""
    assert head["version"] == 7 and head["repo"] == "acme/app"
    assert any(
        f"{org}/code-app" in r.getMessage() and "enter its token again" in r.getMessage()
        for r in caplog.records
    )
    (mirror,) = await _mirror(client, org)
    assert mirror["version"] == 7 and pg_code_repos.TOKEN not in mirror


async def test_the_name_in_use_check_reads_the_head_and_waits_on_no_delivery(
    dsn: str, client: CHClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("repos-in-use")
    # Before the step has passed the head is empty: the check refuses, sending nothing.
    with pytest.raises(pg.PostgresUnavailableError, match=pg_code_repos.STEP):
        await steps_pg.pg_holds_namespace(org, "code-app")
    await _fetch(
        dsn,
        "INSERT INTO loom.mode_step_passes (step, passed_at) VALUES ($1, now())",
        pg_code_repos.STEP,
    )
    pg_code_repos.register_mirror()
    # A standard add owes its delivery and does not wait for it; no sender runs.
    await pg_code_repos.put(_entry(org, "code-app"))
    await pg_code_repos.put(_entry(org, "code-gone", active=False))
    monkeypatch.setattr(settings, "pg_mirror_wait_s", 0.2)
    assert await steps_pg.pg_holds_namespace(org, "code-app")
    assert not await steps_pg.pg_holds_namespace(org, "code-gone")
    heads = ledger_reads.pg_in_use_heads()
    for namespace in ("code-app", "code-gone", "code-other"):
        assert not await namespace_census.in_use(org, namespace, [], ch=client, heads=heads)
    assert await _owed(dsn, org) == [["code-app"], ["code-gone"]]


async def test_reconcile_records_the_step_only_over_a_mirror_without_the_token(
    dsn: str, client: CHClient
) -> None:
    """After a Postgres restored to before the step passed, `loom reconcile` runs the step
    whole before it reads the registry, which can stop the run: its pass is recorded only
    once the mirror holds no token, so a later boot that finds it passed has nothing left
    to do."""
    from server.cli import restore

    org = unique_org("repos-reconcile")
    await client.insert(TABLE, [_source(org, "code-app", 7)], settings={"async_insert": 0})
    pg_code_repos.register_mirror()
    await restore._code_repos_mirror(client, [])
    assert await mode_steps.open_steps([pg_code_repos.STEP]) == []
    assert pg_code_repos.TOKEN not in await _columns(client)
    head = await pg_code_repos.row(org, "code-app")
    assert head is not None and head["github_token_enc"] == "sealed:one"
