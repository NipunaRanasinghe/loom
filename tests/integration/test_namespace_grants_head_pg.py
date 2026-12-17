"""The grants' Postgres head (`server.core.pg_grants`), on a database of the test's own
(LOOM_PG_DSN): a write stores the whole row, versioned by Postgres above the row it
replaces, and moves the org's grants generation; a versioned write keeps its version and
yields to a newer row; the in-use reads see a live grant, and an org whose only rows are
grants; SCIM's search of every org reads the indexes the migration made; the failover check
counts the grant and registry rows naming a user written after an erasure; and, with the
test ClickHouse (LOOM_CH_*), a user erasure deletes the user's rows with its step's mark,
blanks the rows the user issued and deletes the frozen ClickHouse rows naming the user, a
revoke another process writes is refused here within a second with no ClickHouse statement
on the grants, and the boot copy takes every ClickHouse row, revoked and pending ones too,
skips a subject Postgres cannot store and leaves the ClickHouse rows, which a copy after a
Postgres restore to before it takes again."""

from __future__ import annotations

import asyncio
import contextlib
import multiprocessing as mp
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest

from server.core import ch, grant_cache, mode_steps, pg, pg_grants, pg_listen
from server.core.ch import CHClient
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

ORG = "grants-head"
AT = datetime(2030, 5, 6, 7, 8, 9)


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


async def _generation(dsn: str, org: str = ORG) -> int:
    rows = await _fetch(
        dsn,
        "SELECT generation FROM loom.cache_generations WHERE org = $1 AND kind = $2",
        org,
        grant_cache.GRANTS,
    )
    return int(rows[0]["generation"]) if rows else 0


async def _heads(org: str = ORG) -> dict[tuple[str, str], dict[str, Any]]:
    rows = await pg.fetch_rows("SELECT * FROM loom.namespace_grants WHERE org = $1", org)
    return {(r["namespace"], r["subject"]): r for r in rows}


def _grant(**over: Any) -> dict[str, Any]:
    return {
        "org": ORG,
        "namespace": "team",
        "subject": "Ann@Example.com",
        "role": "writer",
        "granted_at": AT,
        "granted_by": "admin@example.com",
        "revoked_at": None,
        "status": "active",
        "pending_role": "admin",
        "pending_since": AT,
        "version": 1,
        **over,
    }


async def test_a_write_stores_the_row_whole_and_moves_the_grants_generation(dsn: str) -> None:
    before = time.time_ns()
    await pg_grants.write([_grant()])
    stored = (await _heads())[("team", "Ann@Example.com")]
    for column, value in _grant().items():
        if column != "version":
            assert stored[column] == value, column
    # Postgres sets the version, on its clock, whatever the writer sent.
    assert stored["version"] >= before - 10**9
    assert await _generation(dsn) == 1


async def test_a_later_write_replaces_the_row_whole_above_its_version(dsn: str) -> None:
    await pg_grants.write([_grant()])
    first = (await _heads())[("team", "Ann@Example.com")]
    revoke = {k: v for k, v in _grant(revoked_at=AT).items() if k not in ("pending_role",)}
    await pg_grants.write([{**revoke, "version": 0}])
    second = (await _heads())[("team", "Ann@Example.com")]
    assert second["revoked_at"] == AT
    assert second["pending_role"] is None  # left out: the column's default
    assert second["version"] > first["version"]
    assert await _generation(dsn) == 2


async def test_a_versioned_write_keeps_its_version_and_yields_to_a_newer_row(
    dsn: str,
) -> None:
    """An import's grant, versioned below a revoke written after its read, leaves the revoke
    standing, as ClickHouse keeps the higher version."""
    await pg_grants.write([_grant(revoked_at=AT)])
    revoked = (await _heads())[("team", "Ann@Example.com")]
    late = _grant(role="admin", version=revoked["version"] - 1)
    assert await pg_grants.write_versioned([late]) == 0
    assert (await _heads())[("team", "Ann@Example.com")]["revoked_at"] == AT
    assert await _generation(dsn) == 1
    newer = _grant(role="admin", version=revoked["version"] + 5)
    assert await pg_grants.write_versioned([newer, _grant(subject="new@x.io", version=7)]) == 2
    heads = await _heads()
    assert heads[("team", "Ann@Example.com")]["version"] == revoked["version"] + 5
    assert heads[("team", "Ann@Example.com")]["revoked_at"] is None
    assert heads[("team", "new@x.io")]["version"] == 7
    assert await _generation(dsn) == 2


async def test_the_in_use_reads_see_a_live_grant_and_an_org_of_grants_alone(dsn: str) -> None:
    from server.erasure.store import steps_pg

    await pg_grants.write([_grant(namespace="live"), _grant(namespace="gone", revoked_at=AT)])
    assert await steps_pg.pg_holds_namespace(ORG, "live")
    assert not await steps_pg.pg_holds_namespace(ORG, "gone")
    revoked_only = unique_org("grants-org")
    await pg_grants.write([_grant(org=revoked_only, revoked_at=AT)])
    assert await steps_pg.pg_holds_org(revoked_only)
    assert not await steps_pg.pg_holds_org(unique_org("grants-none"))


async def test_scims_search_of_every_org_reads_the_subject_and_owner_indexes(dsn: str) -> None:
    from server.auth import scim

    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET enable_seqscan = off")
        plan = "\n".join(
            r[0] for r in await conn.fetch("EXPLAIN " + scim._PG_ORGS_BEYOND, "a@x.io", ["o"])
        )
    finally:
        await conn.close()
    assert "namespace_grants_by_subject" in plan
    assert "namespaces_owner_active" in plan


# -- with the test ClickHouse -------------------------------------------------------------


async def test_the_failover_check_counts_the_access_rows_written_after_an_erasure(
    dsn: str,
) -> None:
    """The grants naming a user as subject or issuer, the user's personal collection and the
    collections they made are what the access steps, run again on a promoted node, change:
    the reconcile counts those written after the erasure, by a grant's version and a
    registry row's write time, whose whole second counts when `after` names it."""
    from datetime import timedelta

    from server.core.principals import personal_name
    from server.erasure.store import steps_pg

    org = unique_org("grants-later")
    written = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=1)
    await pg_grants.write(
        [
            _grant(org=org, subject="user:u1"),
            _grant(org=org, subject="bob@example.com", granted_by="user:u1"),
            _grant(org=org, subject="carol@example.com"),
        ]
    )
    for namespace, kind, owner in (
        (personal_name(org, "user:u1"), "memory", "user:u1"),
        ("made", "collection", "user:u1"),
        ("theirs", "collection", "user:u2"),
    ):
        await pg.execute(
            "INSERT INTO loom.namespaces (org, namespace, kind, owner_email, updated_at)"
            " VALUES ($1, $2, $3, $4, $5)",
            org,
            namespace,
            kind,
            owner,
            written,
        )
    access = {"pg_grants.revoke", "pg_personal.retire", "pg_collections.forget_owner"}
    hour = timedelta(hours=1)
    assert (
        await steps_pg.pg_written_after(org, "user_id", "u1", datetime.now(UTC) - hour, access) == 4
    )
    assert (
        await steps_pg.pg_written_after(org, "user_id", "u1", datetime.now(UTC) + hour, access) == 0
    )
    registry = access - {"pg_grants.revoke"}
    assert await steps_pg.pg_written_after(org, "user_id", "u1", written, registry) == 2
    second = timedelta(seconds=1)
    assert await steps_pg.pg_written_after(org, "user_id", "u1", written + second, registry) == 0


@pytest.fixture
async def client(dsn: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[CHClient]:
    conn = CHClient()
    await conn.connect()
    monkeypatch.setattr(ch, "get_client", lambda: conn)
    try:
        yield conn
    finally:
        await conn.disconnect()


def _revoke_elsewhere(dsn: str, row: dict[str, Any], out: Any) -> None:
    """Another process's revoke, on its own pool; the wall time its write returned."""
    settings.pg_dsn = dsn
    settings.storage_authority = "postgres"

    async def main() -> None:
        try:
            await pg_grants.write([row])
            out.put(time.time())
        finally:
            await pg.close_pool()

    asyncio.run(main())


async def _grants_statements(client: CHClient, since: datetime) -> list[str]:
    await client.execute("SYSTEM FLUSH LOGS")
    rows = await client.query_all(
        "SELECT query FROM system.query_log WHERE event_time_microseconds >= {since:DateTime64(6)} "
        "AND type = 'QueryStart' AND positionCaseInsensitive(query, 'namespace_grants') > 0 "
        "AND positionCaseInsensitive(query, 'system.query_log') = 0",
        params={"since": since},
    )
    return [str(r["query"]) for r in rows]


async def _clickhouse_grants(client: CHClient, org: str) -> list[dict[str, Any]]:
    return await client.query_all(
        "SELECT subject, granted_by FROM loom.namespace_grants WHERE org = {org:String} "
        "ORDER BY subject SETTINGS select_sequential_consistency = 1",
        params={"org": org},
    )


async def _forget_clickhouse_org(client: CHClient, org: str) -> None:
    await client.execute(
        "DELETE FROM loom.namespace_grants WHERE org = {org:String}",
        params={"org": org},
        settings={"lightweight_deletes_sync": 2},
    )


@pytest.mark.usefixtures("ch_target_required")
async def test_a_revoke_in_another_process_is_refused_here_within_a_second(
    dsn: str, client: CHClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("grants-revoke")
    # Only a notice can move the mark within the window: the poll and the maps wait longer.
    monkeypatch.setattr(settings, "acl_watermark_poll_seconds", 30.0)
    monkeypatch.setattr(settings, "acl_watermark_max_stale_seconds", 600.0)
    monkeypatch.setattr(settings, "grant_cache_ttl_seconds", 600.0)
    # To the microsecond: a test run just before may have written grants in this second.
    since = datetime.now(UTC).replace(tzinfo=None)
    row = _grant(org=org, subject="alice@example.com", pending_role=None, pending_since=None)
    await pg_grants.write([row])
    await pg_listen.poll()
    task = pg_listen.start()
    ctx = mp.get_context("spawn")
    out = ctx.Queue()
    writer = ctx.Process(target=_revoke_elsewhere, args=(dsn, {**row, "revoked_at": AT}, out))
    try:
        assert (await grant_cache.grant_map(org, "alice@example.com")).rank("team")
        writer.start()  # a spawned interpreter imports the server first: seconds
        deadline = time.monotonic() + 60
        while (await grant_cache.grant_map(org, "alice@example.com")).rank("team"):
            assert time.monotonic() < deadline, "the revoke was never heard"
            await asyncio.sleep(0.02)
        refused_at = time.time()
        written_at = await asyncio.to_thread(out.get, True, 30)
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await asyncio.to_thread(writer.join, 30)
    assert refused_at - written_at < 1.0
    assert await _grants_statements(client, since) == []


@pytest.mark.usefixtures("ch_target_required")
async def test_the_copy_takes_every_row_skips_what_it_cannot_store_and_leaves_clickhouse(
    dsn: str, client: CHClient
) -> None:
    org = unique_org("grants-copy")
    live = _grant(org=org, subject="ann@example.com", version=11)
    revoked = _grant(org=org, subject="bob@example.com", revoked_at=AT, version=12)
    pending = _grant(org=org, subject="cat@example.com", status="pending", version=13)
    unstorable = _grant(org=org, subject="dan\x00@example.com", version=14)
    await client.insert(
        "loom.namespace_grants", [live, revoked, pending, unstorable], settings={"async_insert": 0}
    )
    name = f"test_copy:{org}"
    try:
        await mode_steps.run_once(name, pg_grants.copy_step(client))
        await _copied(org, live, revoked, pending)
        assert len(await _clickhouse_grants(client, org)) == 4

        # A Postgres restored to before the copy: no record of it, no head rows. The copy
        # runs again from the rows it left.
        await pg.execute("DELETE FROM loom.namespace_grants WHERE org = $1", org)
        await pg.execute("DELETE FROM loom.mode_step_passes WHERE step = $1", name)
        await mode_steps.run_once(name, pg_grants.copy_step(client))
        await _copied(org, live, revoked, pending)

        # Once passed, a boot copies nothing more.
        await pg.execute("DELETE FROM loom.namespace_grants WHERE org = $1", org)
        await mode_steps.run_once(name, pg_grants.copy_step(client))
        assert await _heads(org) == {}
    finally:
        await _forget_clickhouse_org(client, org)


async def _copied(org: str, *sources: dict[str, Any]) -> None:
    heads = await _heads(org)
    assert sorted(heads) == sorted(("team", source["subject"]) for source in sources)
    for source in sources:
        head = heads[("team", source["subject"])]
        for column in pg_grants.NAMES:
            assert head[column] == source[column], column


# After the revoke above, which checks that no statement on the grants reached ClickHouse.
@pytest.mark.usefixtures("ch_target_required")
async def test_a_user_erasure_deletes_the_users_rows_and_blanks_the_rows_it_issued(
    dsn: str, client: CHClient
) -> None:
    from server.erasure.store import mutations, pg_ledger, steps_pg, steps_principals
    from server.identity.app import grants
    from server.identity.store import grants as grants_repo

    org = unique_org("grants-erasure")
    rows = [
        _grant(org=org, subject="user:u1", revoked_at=AT, pending_role=None),
        _grant(org=org, namespace="other", subject="user:u1", revoked_at=AT, pending_role=None),
        _grant(org=org, subject="bob@example.com", granted_by="user:u1"),
        _grant(org=org, subject="carol@example.com"),
    ]
    # The ClickHouse rows the head was copied from, frozen there.
    await client.insert("loom.namespace_grants", rows, settings={"async_insert": 0})
    try:
        await pg_grants.write(rows)
        before = await _generation(dsn, org)
        issued = await grants_repo.rows_granted_by(org, "user:u1")
        assert [r["subject"] for r in issued] == ["bob@example.com"]
        assert await grants.forget_granter(org, "user:u1") == 1
        # The Postgres step's delete commits the step's mark with it.
        erasure_id = str(uuid.uuid4())
        await pg_ledger.record(
            {
                "org": org,
                "id": erasure_id,
                "scope_type": "user_id",
                "scope_value": "u1",
                "requested_at": datetime.now(UTC),
            }
        )
        with mutations.saga_scope(erasure_id), mutations.step_scope("pg_grants.revoke"):
            assert await steps_pg.delete_pg_grants_by_user(org, "u1") == 2
        assert await pg_ledger.pg_steps(org, erasure_id) == {"pg_grants.revoke"}
        heads = await _heads(org)
        assert sorted(heads) == [("team", "bob@example.com"), ("team", "carol@example.com")]
        assert heads[("team", "bob@example.com")]["granted_by"] == ""
        assert heads[("team", "carol@example.com")]["granted_by"] == "admin@example.com"
        assert await _generation(dsn, org) == before + 2
        # The ClickHouse step leaves no frozen row naming the user, as subject or issuer.
        assert await steps_principals.delete_grant_rows_of_user(org, "u1", ch=client) == 3
        assert await _clickhouse_grants(client, org) == [
            {"subject": "carol@example.com", "granted_by": "admin@example.com"}
        ]
    finally:
        await _forget_clickhouse_org(client, org)
