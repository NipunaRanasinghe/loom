"""Security mirrors under the Postgres authority (`server.core.pg_mirrors`), on a Postgres
database of the test's own (LOOM_PG_DSN) and the test ClickHouse (LOOM_CH_*), with a
test-only mirror table partitioned by org: a head change owed in its transaction holds
that org's reads until the sender lands it and never another org's; a pass over 150 orgs
lands in partition blocks; a row ClickHouse refuses parks, still owed, until released;
one table's owed rows never hold up another's reads; org deletion's count reads past
another org's parked row; and the claim and barrier reads use their indexes."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from typing import Any

import asyncpg
import pytest

from server.core import ch, pg, pg_lease, pg_mirrors
from server.core.ch import CHClient
from server.erasure.store import org_scope
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures("ch_target_required")]

_HEAD = """
CREATE TABLE {head} (
    tenant text NOT NULL, subject text NOT NULL, version bigint NOT NULL,
    active text NOT NULL, PRIMARY KEY (tenant, subject)
)
"""


def _mirror_ddl(table: str) -> str:
    return (
        f"CREATE TABLE {table} (org String, subject String, version UInt64, active UInt8) "
        "ENGINE = ReplacingMergeTree(version) PARTITION BY org ORDER BY (org, subject) "
        "SETTINGS non_replicated_deduplication_window = 1000"
    )


class _World:
    """The test mirrors: each ClickHouse table, the Postgres head it mirrors, and the
    ClickHouse client the guard runs on."""

    def __init__(self, client: CHClient, dsn: str) -> None:
        self.client = client
        self.dsn = dsn
        self.tables: dict[str, str] = {}

    async def add(self, name: str) -> str:
        suffix = uuid.uuid4().hex[:10]
        table, head = f"loom.{name}_{suffix}", f"loom.{name}_head_{suffix}"
        await pg.execute(_HEAD.format(head=head))
        with pg_mirrors.publishing():
            await self.client.execute(_mirror_ddl(table))

        async def read(conn: Any, keys: list[tuple[str, ...]]) -> list[dict[str, Any]]:
            rows = await conn.fetch(
                f"SELECT tenant, subject, version, active FROM {head} "
                "WHERE (tenant, subject) IN (SELECT * FROM unnest($1::text[], $2::text[]))",
                [k[0] for k in keys],
                [k[1] for k in keys],
            )
            # `active` is text so a test can store a value ClickHouse refuses.
            return [
                {
                    "org": r[0],
                    "subject": r[1],
                    "version": r[2],
                    "active": int(r[3]) if r[3].isdigit() else r[3],
                }
                for r in rows
            ]

        pg_mirrors.register(pg_mirrors.Mirror(table, ("subject",), read))
        self.tables[table] = head
        return table

    async def change(self, table: str, org: str, subject: str, active: Any) -> int:
        """Write the head row and owe its mirror row, in one transaction."""
        head = self.tables[table]
        async with pg.transaction() as conn:
            await conn.execute(
                f"INSERT INTO {head} VALUES ($1, $2, 1, $3) ON CONFLICT (tenant, subject) "
                f"DO UPDATE SET version = {head}.version + 1, active = EXCLUDED.active",
                org,
                subject,
                str(active),
            )
            return await pg_mirrors.owe(conn, org, table, [subject])

    async def mirror_rows(self, table: str, org: str) -> list[dict[str, Any]]:
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            return await self.client.query_all(
                f"SELECT subject, version, active FROM {table} FINAL WHERE org = {{org:String}} "
                "ORDER BY subject",
                {"org": org},
            )

    async def owed(self) -> int:
        return int(await pg.fetchval("SELECT count(*) FROM loom.mirror_deliveries") or 0)


@pytest.fixture
async def world(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_World]:
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_mirror_wait_s", 0.5)
        monkeypatch.setattr(settings, "pg_delivery_max_attempts", 2)
        monkeypatch.setattr(pg_mirrors, "_mirrors", {})
        monkeypatch.setattr(pg_mirrors, "_undeclared", pg_mirrors.Counter())
        client = CHClient()
        await client.connect()
        monkeypatch.setattr(ch, "get_client", lambda: client)
        monkeypatch.setattr(ch, "_STATEMENT_GUARDS", [pg_mirrors.guard])
        w = _World(client, dsn)
        try:
            yield w
        finally:
            with pg_mirrors.publishing():
                for table in w.tables:
                    await client.execute(f"DROP TABLE IF EXISTS {table}")
            await client.disconnect()
            await pg.close_pool()


async def _send_all(table: str) -> pg_mirrors.Pass:
    total = pg_mirrors.Pass()
    while True:
        done = await pg_mirrors.send_pass(table)
        if not done.claimed:
            return total
        total.claimed += done.claimed
        total.landed += done.landed
        total.unanswered += done.unanswered
        total.failed += done.failed


async def test_a_head_change_holds_its_org_until_the_sender_lands_it(world: _World) -> None:
    table = await world.add("mirror_it")
    a, b = unique_org("mirror-a"), unique_org("mirror-b")
    seq = await world.change(table, a, "u1", 1)
    await world.change(table, b, "u1", 1)
    with pytest.raises(pg_mirrors.MirrorBehindError):
        await world.mirror_rows(table, a)
    # A writer that waits answers PUBLICATION_PENDING while its row is still owed.
    with pytest.raises(pg_lease.PublicationPending):
        await pg_mirrors.landed(a, [seq])
    await world.change(table, a, "u1", 0)
    assert (await _send_all(table)).landed == 3
    assert await world.owed() == 0
    # The read after the send sees the head's last change, sequentially consistent.
    assert await world.mirror_rows(table, a) == [{"subject": "u1", "version": 2, "active": 0}]
    assert await world.mirror_rows(table, b) == [{"subject": "u1", "version": 1, "active": 1}]
    assert pg_mirrors.undeclared() == {}


async def test_a_write_outside_the_sender_is_refused(world: _World) -> None:
    table = await world.add("mirror_it")
    with pytest.raises(pg_mirrors.MirrorWriteRefused):
        await world.client.insert(table, [{"org": "x", "subject": "u", "version": 1}])
    with pytest.raises(pg_mirrors.MirrorWriteRefused):
        await world.client.execute(f"ALTER TABLE {table} DELETE WHERE org = 'x'")


async def test_a_pass_over_150_orgs_lands_in_partition_blocks(world: _World) -> None:
    table = await world.add("mirror_it")
    orgs = [f"{unique_org('mirror-many')}" for _ in range(150)]
    for org in orgs:
        await world.change(table, org, "u1", 1)
    done = await _send_all(table)
    assert done.landed == 150 and done.failed == 0 and done.unanswered == 0
    assert await world.owed() == 0
    with pg_mirrors.reading(pg_mirrors.orgs(orgs)):
        row = await world.client.query_one(
            f"SELECT count() AS n FROM {table} FINAL WHERE org IN {{orgs:Array(String)}}",
            {"orgs": orgs},
        )
    assert row is not None and row["n"] == 150


async def test_a_refused_row_parks_still_owed_until_released(world: _World) -> None:
    table = await world.add("mirror_it")
    other = await world.add("mirror_it_other")
    a, b = unique_org("mirror-park"), unique_org("mirror-park-b")
    await world.change(table, a, "u1", "not a number")
    await world.change(table, b, "u1", 1)
    for _ in range(2):
        await pg.execute("UPDATE loom.mirror_deliveries SET lease_until = now()")
        await pg_mirrors.send_pass(table)
    parked = await pg.fetchrow(
        "SELECT attempts, lease_until = 'infinity' AS parked, fenced_until IS NOT NULL AS "
        "fenced, last_error FROM loom.mirror_deliveries WHERE org = $1",
        a,
    )
    assert parked is not None and parked["attempts"] == 2 and parked["parked"]
    assert parked["fenced"] and parked["last_error"]
    assert await pg_mirrors.parked_count() == 1
    # The parked row holds its org's reads of its table alone.
    with pytest.raises(pg_mirrors.MirrorBehindError):
        await world.mirror_rows(table, a)
    assert await world.mirror_rows(table, b) == [{"subject": "u1", "version": 1, "active": 1}]
    assert await world.mirror_rows(other, a) == []
    # Org deletion's count of another org reads past it.
    assert await org_scope.count_orgs(table, [b]) == {b: 1}
    # Once the head is fixed, a release makes it due and the next pass lands it.
    await world.change(table, a, "u1", 1)
    assert await pg_mirrors.release_parked(a, dry_run=True) == 1
    assert await pg_mirrors.release_parked(a) == 1
    assert (await _send_all(table)).landed == 2
    assert await world.mirror_rows(table, a) == [{"subject": "u1", "version": 2, "active": 1}]


async def test_a_skip_read_leaves_out_the_owing_org(world: _World) -> None:
    table = await world.add("mirror_it")
    a, b = unique_org("mirror-skip"), unique_org("mirror-skip-b")
    await world.change(table, a, "u1", 1)
    await _send_all(table)
    await world.change(table, b, "u1", 1)  # owed, not sent
    with pg_mirrors.reading(pg_mirrors.skip("org")):
        params: dict[str, Any] = {"orgs": [a, b]}
        term = await pg_mirrors.behind([table], params)
        rows = await world.client.query_all(
            f"SELECT DISTINCT org FROM {table} WHERE org IN {{orgs:Array(String)}}{term}",
            params,
        )
    assert term and params["mirror_behind"] == [b]
    assert rows == [{"org": a}]
    assert pg_mirrors.undeclared() == {}


async def _plan(dsn: str, sql: str, *args: Any) -> str:
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET enable_seqscan = off")
        rows = await conn.fetch("EXPLAIN " + sql, *args)
        return "\n".join(r[0] for r in rows)
    finally:
        await conn.close()


async def test_the_claim_and_the_barrier_read_their_indexes(world: _World) -> None:
    table = await world.add("mirror_it")
    other = await world.add("mirror_it_other")
    # Many orgs' rows in two tables, so the planner weighs the indexes as in a cell.
    await pg.execute(
        "INSERT INTO loom.mirror_deliveries (org, tbl, row_key) "
        "SELECT 'plan-' || (i % 200), CASE WHEN i % 2 = 0 THEN $1 ELSE $2 END, "
        "ARRAY['u' || i] FROM generate_series(1, 4000) AS i",
        table,
        other,
    )
    await pg.execute("ANALYZE loom.mirror_deliveries")
    due = (
        "SELECT org, seq FROM loom.mirror_deliveries WHERE tbl = $1 "
        "AND lease_until <> 'infinity' AND lease_until <= now() ORDER BY lease_until LIMIT 10"
    )
    assert "using mirror_deliveries_due on" in await _plan(world.dsn, due, table)
    owed = await _plan(world.dsn, pg_mirrors._OWED, ["plan-7"], [table], None)
    assert "using mirror_deliveries_owed on" in owed
    cell = await _plan(world.dsn, pg_mirrors._OWED_CELL, [table], None)
    assert "using mirror_deliveries_owed_cell on" in cell
