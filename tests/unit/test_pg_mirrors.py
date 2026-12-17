"""Security mirrors (`server.core.pg_mirrors`) against an in-memory
`loom.mirror_deliveries`: which statements the guard takes for a mirror's, the write guard,
the barrier of each declared scope, the sender's quorum sends, releases, refusals and
parking, the sender leases of the publication lanes, and what stays unchanged in
ClickHouse-only mode."""

from __future__ import annotations

import asyncio
import contextlib
import math
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError

from server.core import ch, leases, pg, pg_lease, pg_mirrors
from server.memory.app import pg_lanes
from server.settings import settings

TABLE = "loom.test_grants"
OTHER = "loom.test_roles"


class _Deliveries:
    """loom.mirror_deliveries as pg_mirrors' statements read and write it, with its own
    clock (`now`, seconds) for `committed_at`, `lease_until` and `fenced_until`."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.rows: dict[tuple[str, int], dict[str, Any]] = {}
        self.seq = 0
        self.reads: list[tuple[str, ...]] = []

    def owe(self, org: str, tbl: str, key: tuple[str, ...]) -> int:
        self.seq += 1
        self.rows[(org, self.seq)] = {
            "org": org,
            "seq": self.seq,
            "tbl": tbl,
            "row_key": list(key),
            "lease_token": 0,
            "lease_until": self.now,
            "fenced_until": None,
            "attempts": 0,
            "last_error": "",
            "committed_at": self.now,
        }
        return self.seq

    def _held(self, orgs: list[str], seqs: list[int], tokens: list[int]) -> list[dict[str, Any]]:
        out = []
        for org, seq, token in zip(orgs, seqs, tokens, strict=True):
            row = self.rows.get((org, seq))
            if row is not None and row["lease_token"] == token:
                out.append(row)
        return out

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
        if sql is pg_mirrors._OWED:
            orgs, tbls, at = args
            at = self.now if at is None else at
            owed = any(
                r["org"] in orgs and r["tbl"] in tbls and r["committed_at"] <= at
                for r in self.rows.values()
            )
            return {"at": at, "owed": owed}
        if sql is pg_mirrors._OWED_CELL:
            tbls, at = args
            at = self.now if at is None else at
            owed = any(r["tbl"] in tbls and r["committed_at"] <= at for r in self.rows.values())
            return {"at": at, "owed": owed}
        if sql is pg_mirrors._BACKLOG:
            tbl, _cap = args
            mine = [r for r in self.rows.values() if r["tbl"] == tbl]
            oldest = min((r["committed_at"] for r in mine), default=None)
            return {
                "owed": sum(r["lease_until"] != math.inf for r in mine),
                "parked": sum(r["lease_until"] == math.inf for r in mine),
                "oldest": None if oldest is None else self.now - oldest,
            }
        raise AssertionError(sql)

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        if sql is pg_mirrors._OWING:
            (tbls,) = args
            return [
                {"org": o}
                for o in sorted({r["org"] for r in self.rows.values() if r["tbl"] in tbls})
            ]
        if sql is pg_mirrors._CLAIM:
            tbl, limit, secs = args
            due = sorted(
                (r for r in self.rows.values() if r["tbl"] == tbl and r["lease_until"] <= self.now),
                key=lambda r: r["lease_until"],
            )[:limit]
            for r in due:
                r["lease_token"] += 1
                r["lease_until"] = self.now + secs
            return [dict(r) for r in due]
        if sql is pg_mirrors._REFUSED:
            orgs, seqs, tokens, error, limit, backoff = args
            out = []
            for r in self._held(orgs, seqs, tokens):
                r["attempts"] += 1
                r["last_error"] = error
                if r["attempts"] >= limit:
                    r["fenced_until"] = max(r["fenced_until"] or 0, r["lease_until"])
                    r["lease_until"] = math.inf
                else:
                    r["lease_until"] = self.now + min(backoff, 2 ** r["attempts"])
                out.append({"parked": r["lease_until"] == math.inf})
            return out
        if sql.startswith("UPDATE loom.mirror_deliveries SET lease_until = now(), attempts"):
            (org,) = args
            out = []
            for r in self.rows.values():
                if r["lease_until"] == math.inf and org in (None, r["org"]):
                    r.update(lease_until=self.now, attempts=0, last_error="")
                    out.append({"?column?": 1})
            return out
        raise AssertionError(sql)

    async def execute(self, sql: str, *args: Any) -> str:
        held = self._held(*args)
        if sql is pg_mirrors._LANDED:
            for r in held:
                del self.rows[(r["org"], r["seq"])]
        elif sql is pg_mirrors._RELEASE:
            for r in held:
                r["fenced_until"] = max(r["fenced_until"] or 0, r["lease_until"])
                r["lease_until"] = self.now
        else:
            raise AssertionError(sql)
        return ""

    async def fetchval(self, sql: str, *args: Any) -> Any:
        if "seq = ANY" in sql:
            org, seqs = args
            return sum((org, s) in self.rows for s in seqs)
        if "($1::text IS NULL OR org = $1)" in sql:
            (org,) = args
            return sum(
                r["lease_until"] == math.inf and org in (None, r["org"]) for r in self.rows.values()
            )
        if "lease_until = 'infinity'" in sql:
            return sum(r["lease_until"] == math.inf for r in self.rows.values())
        raise AssertionError(sql)


class _Inserts:
    """The ClickHouse client's inserts: each recorded, each answered by `answer(rows)`
    (None: landed; an exception: raised); and its read of the table's replicas."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, list[dict[str, Any]], dict[str, Any]]] = []
        self.answer: Any = lambda rows: None
        # What system.replicas answers for the mirror table: its replica count, or an
        # exception to raise.
        self.replicas: Any = 3
        self.replica_reads: list[dict[str, Any]] = []

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any]:
        assert sql is pg_mirrors._REPLICAS
        self.replica_reads.append(params)
        if isinstance(self.replicas, Exception):
            raise self.replicas
        return {"n": self.replicas}

    async def insert(
        self, table: str, rows: list[dict[str, Any]], settings: dict[str, Any] | None = None
    ) -> None:
        self.sent.append((table, [dict(r) for r in rows], dict(settings or {})))
        error = self.answer(rows)
        if error is not None:
            raise error


@pytest.fixture
def heads() -> dict[tuple[str, ...], dict[str, Any]]:
    """The test mirror's Postgres head rows by key `(org, subject)`."""
    return {}


@pytest.fixture
def table(
    monkeypatch: pytest.MonkeyPatch, heads: dict[tuple[str, ...], dict[str, Any]]
) -> _Deliveries:
    rows = _Deliveries()

    @contextlib.asynccontextmanager
    async def durable_transaction() -> AsyncIterator[Any]:
        yield SimpleNamespace()

    async def read(_conn: Any, keys: list[tuple[str, ...]]) -> list[dict[str, Any]]:
        rows.reads.extend(keys)
        return [dict(heads[k]) for k in keys if k in heads]

    async def read_other(_conn: Any, keys: list[tuple[str, ...]]) -> list[dict[str, Any]]:
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetchrow", rows.fetchrow)
    monkeypatch.setattr(pg, "fetch", rows.fetch)
    monkeypatch.setattr(pg, "execute", rows.execute)
    monkeypatch.setattr(pg, "fetchval", rows.fetchval)
    monkeypatch.setattr(pg, "durable_transaction", durable_transaction)
    monkeypatch.setattr(pg_mirrors, "_mirrors", {})
    monkeypatch.setattr(pg_mirrors, "_undeclared", pg_mirrors.Counter())
    monkeypatch.setattr(pg_mirrors, "_left_out", {})
    monkeypatch.setattr(pg_mirrors, "POLL_S", 0.01)
    monkeypatch.setattr(settings, "pg_mirror_wait_s", 0.2)
    monkeypatch.setattr(settings, "ch_database", "loom_cell7")
    pg_mirrors.register(pg_mirrors.Mirror(TABLE, ("subject",), read))
    pg_mirrors.register(pg_mirrors.Mirror(OTHER, ("role",), read_other))
    return rows


@pytest.fixture
def inserts(monkeypatch: pytest.MonkeyPatch) -> _Inserts:
    client = _Inserts()
    monkeypatch.setattr(ch, "get_client", lambda: client)
    monkeypatch.setattr(ch, "write_limit_s", lambda: 30.0)
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 60)
    monkeypatch.setattr(settings, "pg_lease_margin_seconds", 5)
    monkeypatch.setattr(settings, "pg_delivery_max_attempts", 3)
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 500)
    return client


def _head(org: str, subject: str, **extra: Any) -> dict[str, Any]:
    return {"org": org, "subject": subject, "version": 1, **extra}


# -- which statements name a mirror ------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM loom.test_grants FINAL WHERE org = {org:String}",
        "SELECT * FROM `loom`.`test_grants`",
        'SELECT * FROM "loom"."test_grants"',
        "SELECT * FROM loom_cell7.test_grants",
        "SELECT * FROM `loom_cell7`.`test_grants` AS g",
        "SELECT org FROM x JOIN loom . test_grants USING (org)",
        "(SELECT subject FROM loom.test_grants FINAL WHERE org = {org:String})",
        "/* tag */ (SELECT 1 FROM loom.test_grants) UNION ALL (SELECT 2)",
    ],
)
async def test_a_statement_naming_a_mirror_in_any_spelling_is_guarded(
    table: _Deliveries, sql: str
) -> None:
    assert pg_mirrors.named(sql) == [TABLE]
    table.owe("a", TABLE, ("u1",))
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])), pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(sql, None, None)
    with pg_mirrors.reading(pg_mirrors.orgs(["b"])):
        assert await pg_mirrors.guard(sql, None, None) == {"select_sequential_consistency": 1}


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM loom.test_grants_log",
        "SELECT * FROM other.test_grants",
        "SELECT * FROM xloom.test_grants",
        "SELECT g.test_grants FROM loom.memory AS g",
        "SELECT 'test_grants' AS name",
    ],
)
async def test_a_statement_that_names_no_mirror_is_not_guarded(
    table: _Deliveries, sql: str
) -> None:
    assert pg_mirrors.named(sql) == []
    assert await pg_mirrors.guard(sql, None, {"max_threads": 2}) == {"max_threads": 2}


# -- the write guard ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO loom.test_grants (org) VALUES ('a')",
        "/* tag */ INSERT INTO TABLE `loom_cell7`.`test_grants` SELECT * FROM loom.memory",
        "INSERT /* c */ INTO loom.test_grants VALUES ('a')",
        "ALTER TABLE loom.test_grants DELETE WHERE org = 'a'",
        "WITH 1 AS x INSERT INTO loom.test_grants SELECT x",
        "WITH 'insert' AS k SELECT org FROM loom.test_grants WHERE kind = k",
        "# tag\nINSERT INTO loom.test_grants VALUES ('a')",
        "INSERT INTO TABLE FUNCTION remote('h', loom.test_grants) SELECT * FROM loom.memory",
        "DELETE FROM loom.test_grants ON CLUSTER c WHERE org = 'a'",
        "UPDATE loom.test_grants ON CLUSTER default SET active = 0 WHERE org = 'a'",
        "truncate table if exists `loom_cell7`.`test_grants` on cluster c",
        "ALTER TABLE loom_cell7.test_grants ON CLUSTER c UPDATE active = 0 WHERE 1",
        "ALTER TABLE loom.test_grants DROP PARTITION 'a'",
        "ALTER TABLE loom.test_grants CLEAR COLUMN active IN PARTITION 'a'",
        "ALTER TABLE loom.test_grants MODIFY COMMENT 'c', DELETE WHERE org = 'a'",
        "ALTER TABLE loom.test_grants ON CLUSTER c (MODIFY COMMENT 'c'), (DROP PARTITION 'a')",
        "ALTER TABLE loom.test_grants MODIFY COMMENT 'x', /* c */ DELETE WHERE org = 'a'",
        "ALTER TABLE loom.test_grants MODIFY COMMENT 'x', -- c\nDELETE WHERE org = 'a'",
        "ALTER TABLE loom.test_grants MODIFY TTL toDateTime(at) + INTERVAL 1 DAY",
        "ALTER TABLE loom.test_staging MOVE PARTITION 'a' TO TABLE `loom`.`test_grants`",
        "ALTER TABLE loom.test_staging ATTACH PARTITION 'a' FROM loom.test_grants",
        "/* /* */ SELECT 1 */ ALTER TABLE loom.test_grants DELETE WHERE 1",
        "EXCHANGE TABLES loom.test_staging AND loom.test_grants",
        "RENAME TABLE loom.test_grants TO loom.test_old",
        "DROP TABLE IF EXISTS loom.test_grants SYNC",
        "CREATE MATERIALIZED VIEW loom.test_view TO loom.test_grants AS SELECT * FROM loom.memory",
        "CREATE TABLE loom.test_copy ENGINE = Memory AS SELECT * FROM loom.test_grants",
        "OPTIMIZE TABLE loom.test_grants FINAL DEDUPLICATE BY org",
    ],
)
async def test_any_other_statement_naming_a_mirror_raises_outside_publishing(
    table: _Deliveries, sql: str
) -> None:
    """Any statement naming a mirror is refused unless it is a query, an INSERT into
    another table or a statement that touches no rows, so a shape the guard does not
    recognise is refused rather than let through. A WITH clause can lead an INSERT, so a
    statement led by WITH that holds the word INSERT is refused too."""
    with pytest.raises(pg_mirrors.MirrorWriteRefused, match=f"^{TABLE} is a security mirror"):
        await pg_mirrors.guard(sql, None, None)
    with pg_mirrors.publishing():
        assert await pg_mirrors.guard(sql, None, None) is None
    assert table.rows == {}  # a write waits on nothing


async def test_an_insert_through_the_client_into_a_mirror_raises_outside_publishing(
    table: _Deliveries,
) -> None:
    for name in (TABLE, "loom_cell7.test_grants"):
        with pytest.raises(pg_mirrors.MirrorWriteRefused):
            await pg_mirrors.guard("", name, None)
        with pg_mirrors.publishing():
            assert await pg_mirrors.guard("", name, {"a": 1}) == {"a": 1}
    assert await pg_mirrors.guard("", "loom.memory", None) is None


@pytest.mark.parametrize(
    "sql",
    [
        "DESCRIBE TABLE `loom_cell7`.`test_grants`",
        "desc loom.test_grants",
        "SHOW CREATE TABLE loom.test_grants",
        "EXISTS TABLE loom.test_grants",
        "EXPLAIN SELECT * FROM loom.test_grants",
        "CHECK TABLE loom.test_grants",
        "/* tag */ SYSTEM SYNC REPLICA loom.test_grants LIGHTWEIGHT",
        "INSERT INTO loom.test_grants_staging SELECT * FROM loom.memory",
    ],
)
async def test_statements_touching_no_rows_and_writes_to_other_tables_pass_unchanged(
    table: _Deliveries, sql: str
) -> None:
    table.owe("a", TABLE, ("u1",))
    assert await pg_mirrors.guard(sql, None, None) is None


@pytest.mark.parametrize(
    "sql",
    [
        "WITH g AS (SELECT org FROM loom.test_grants) SELECT * FROM g",
        "SELECT org FROM loom.test_grants WHERE kind = 'insert'",
        "SELECT org FROM loom.test_grants -- the rows an insert wrote\nWHERE 1",
        "SELECT count() FROM system.query_log WHERE query_kind = 'Insert'"
        " AND has(tables, 'loom.test_grants')",
        "# tag\nSELECT org FROM loom.test_grants",
        "INSERT INTO loom.memory SELECT * FROM loom.test_grants WHERE org = 'a'",
        "#! tag\nINSERT INTO loom.memory SELECT * FROM loom.test_grants",
        "INSERT INTO TABLE loom.memory WITH g AS (SELECT 1) SELECT * FROM loom.test_grants",
    ],
)
async def test_a_query_or_an_insert_into_another_table_waits_on_the_barrier(
    table: _Deliveries, sql: str
) -> None:
    table.owe("a", TABLE, ("u1",))
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])), pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(sql, None, None)
    with pg_mirrors.reading(pg_mirrors.orgs(["b"])):
        assert await pg_mirrors.guard(sql, None, None) == {"select_sequential_consistency": 1}


# -- the barrier -------------------------------------------------------------------------

READ = "SELECT subject FROM loom.test_grants FINAL WHERE org = {org:String}"


async def test_an_org_read_runs_with_sequential_consistency_when_nothing_is_owed(
    table: _Deliveries,
) -> None:
    table.owe("b", TABLE, ("u1",))  # another org's
    table.owe("a", OTHER, ("r1",))  # another mirror table's
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])):
        got = await pg_mirrors.guard(READ, None, {"max_threads": 2})
    assert got == {"max_threads": 2, "select_sequential_consistency": 1}


async def test_an_org_read_waits_for_its_delivery_to_land(table: _Deliveries) -> None:
    seq = table.owe("a", TABLE, ("u1",))

    async def land() -> None:
        await asyncio.sleep(0.05)
        del table.rows[("a", seq)]

    lander = asyncio.create_task(land())
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])):
        got = await pg_mirrors.guard(READ, None, None)
    await lander
    assert got == {"select_sequential_consistency": 1}


async def test_an_org_read_answers_mirror_behind_past_the_wait(table: _Deliveries) -> None:
    table.owe("a", TABLE, ("u1",))
    with (
        pg_mirrors.reading(pg_mirrors.orgs(["a", "b"])),
        pytest.raises(pg_mirrors.MirrorBehindError) as raised,
    ):
        await pg_mirrors.guard(READ, None, None)
    assert raised.value.status_code == 503 and raised.value.code == "MIRROR_BEHIND"


async def test_a_parked_delivery_is_owed_in_every_scope(table: _Deliveries) -> None:
    seq = table.owe("a", TABLE, ("u1",))
    table.rows[("a", seq)]["lease_until"] = math.inf
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])), pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(READ, None, None)
    with pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(READ, None, None)  # undeclared
    with pg_mirrors.reading(pg_mirrors.skip("org")):
        params: dict[str, Any] = {}
        assert (
            await pg_mirrors.behind([TABLE], params)
            == " AND org NOT IN {mirror_behind:Array(String)}"
        )
        assert params == {"mirror_behind": ["a"]}


async def test_the_barrier_waits_only_for_what_was_committed_before_its_first_read(
    table: _Deliveries,
) -> None:
    first = table.owe("a", TABLE, ("u1",))

    async def churn() -> None:
        # A later commit for the same org lands after the first read: not waited on.
        await asyncio.sleep(0.03)
        table.now += 1
        table.owe("a", TABLE, ("u2",))
        del table.rows[("a", first)]

    task = asyncio.create_task(churn())
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])):
        assert await pg_mirrors.guard(READ, None, None) == {"select_sequential_consistency": 1}
    await task


async def test_a_skip_site_leaves_out_the_owing_orgs_and_never_waits(table: _Deliveries) -> None:
    table.owe("b", TABLE, ("u1",))
    table.owe("c", OTHER, ("r1",))
    sql = "SELECT org, count() FROM loom.test_grants WHERE 1{behind} GROUP BY org"
    with pg_mirrors.reading(pg_mirrors.skip("org")):
        params: dict[str, Any] = {}
        term = await pg_mirrors.behind([TABLE], params)
        got = await pg_mirrors.guard(sql.format(behind=term), None, params)
    assert term == " AND org NOT IN {mirror_behind:Array(String)}"
    assert got == {"mirror_behind": ["b"], "select_sequential_consistency": 1}
    assert pg_mirrors.left_out() == {"tests.unit.test_pg_mirrors." + _this(): 1}
    assert pg_mirrors.undeclared() == {}


def _this() -> str:
    return "test_a_skip_site_leaves_out_the_owing_orgs_and_never_waits"


async def test_a_skip_site_with_nothing_owed_adds_no_term(table: _Deliveries) -> None:
    with pg_mirrors.reading(pg_mirrors.skip("org")):
        params: dict[str, Any] = {}
        assert await pg_mirrors.behind([TABLE], params) == ""
    assert params == {}


async def test_a_patch_site_binds_the_owing_orgs_head_rows(table: _Deliveries) -> None:
    table.owe("b", TABLE, ("u1",))
    asked: list[list[str]] = []

    async def read(orgs: list[str]) -> list[Any]:
        asked.append(orgs)
        return [("b", "u1", 0)]

    with pg_mirrors.reading(pg_mirrors.patch("org", read)):
        params: dict[str, Any] = {}
        term = await pg_mirrors.behind([TABLE], params)
        got = await pg_mirrors.guard(f"SELECT * FROM loom.test_grants WHERE 1{term}", None, params)
    assert asked == [["b"]]
    assert params["mirror_patch"] == [("b", "u1", 0)] and params["mirror_behind"] == ["b"]
    assert got is not None and got["select_sequential_consistency"] == 1


async def test_a_skip_site_that_did_not_cover_a_table_waits_on_it_cell_wide(
    table: _Deliveries,
) -> None:
    table.owe("b", OTHER, ("r1",))
    sql = "SELECT * FROM loom.test_grants JOIN loom.test_roles USING (org)"
    with pg_mirrors.reading(pg_mirrors.skip("org")):
        await pg_mirrors.behind([TABLE], {})
        with pytest.raises(pg_mirrors.MirrorBehindError):
            await pg_mirrors.guard(sql, None, None)


async def test_behind_runs_only_in_a_skip_or_patch_block(table: _Deliveries) -> None:
    with pytest.raises(RuntimeError):
        await pg_mirrors.behind([TABLE], {})
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])), pytest.raises(RuntimeError):
        await pg_mirrors.behind([TABLE], {})


async def test_an_undeclared_read_waits_on_every_org_and_is_counted_by_site(
    table: _Deliveries, caplog: pytest.LogCaptureFixture
) -> None:
    assert await pg_mirrors.guard(READ, None, None) == {"select_sequential_consistency": 1}
    table.owe("z", TABLE, ("u1",))
    with pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(READ, None, None)
    site = "tests.unit.test_pg_mirrors.test_an_undeclared_read_waits_on_every_org_and_is_counted_by_site"
    assert pg_mirrors.undeclared() == {site: 2}
    assert sum("no declared scope" in r.message for r in caplog.records) == 1


async def test_the_copy_reads_its_source_with_no_barrier(table: _Deliveries) -> None:
    table.owe("a", TABLE, ("u1",))
    with pg_mirrors.source_read():
        assert await pg_mirrors.guard(READ, None, None) == {"select_sequential_consistency": 1}
    assert pg_mirrors.undeclared() == {}


async def test_an_org_scope_with_no_org_passes(table: _Deliveries) -> None:
    table.owe("a", TABLE, ("u1",))
    with pg_mirrors.reading(pg_mirrors.orgs([])):
        assert await pg_mirrors.guard(READ, None, None) == {"select_sequential_consistency": 1}


# -- writers that wait -------------------------------------------------------------------


async def test_a_writer_waits_for_its_deliveries_then_answers_publication_pending(
    table: _Deliveries,
) -> None:
    seq = table.owe("a", TABLE, ("u1",))
    with pytest.raises(pg_lease.PublicationPending) as raised:
        await pg_mirrors.landed("a", [seq])
    assert raised.value.extra.get("committed") is True
    del table.rows[("a", seq)]
    await pg_mirrors.landed("a", [seq])
    await pg_mirrors.landed("a", [])


# -- the sender --------------------------------------------------------------------------


async def test_a_pass_sends_the_current_head_rows_in_one_quorum_insert_within_the_lease(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    heads[("a", "u1")] = _head("a", "u1", version=3)
    table.owe("a", TABLE, ("u1",))
    table.owe("a", TABLE, ("u1",))  # two changes of one row send it once
    table.owe("b", OTHER, ("r1",))  # another table's sender claims it
    done = await pg_mirrors.send_pass(TABLE)
    assert done == pg_mirrors.Pass(claimed=2, landed=2)
    ((name, rows, quorum),) = inserts.sent
    assert name == TABLE and rows == [_head("a", "u1", version=3)]
    # A majority of the table's three replicas, read once a pass.
    assert inserts.replica_reads == [{"db": "loom_cell7", "table": "test_grants"}]
    assert quorum["async_insert"] == 0 and quorum["insert_quorum"] == 2
    assert quorum["insert_quorum_parallel"] == 0
    # The claim's lease (60 s) less the margin (5 s), capped by the write limit (30 s).
    assert 29_000 <= quorum["insert_quorum_timeout"] <= 30_000
    assert [r["tbl"] for r in table.rows.values()] == [OTHER]


async def test_a_quorum_timeout_never_outlasts_the_claim(
    table: _Deliveries,
    inserts: _Inserts,
    heads: dict[tuple[str, ...], dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 12)
    heads[("a", "u1")] = _head("a", "u1")
    table.owe("a", TABLE, ("u1",))
    await pg_mirrors.send_pass(TABLE)
    assert 6_000 <= inserts.sent[0][2]["insert_quorum_timeout"] <= 7_000


@pytest.mark.parametrize(("replicas", "quorum"), [(0, None), (1, None), (2, 2), (5, 3)])
async def test_a_send_asks_a_majority_quorum_and_none_of_one_replica(
    table: _Deliveries,
    inserts: _Inserts,
    heads: dict[tuple[str, ...], dict[str, Any]],
    replicas: int,
    quorum: int | None,
) -> None:
    """Not Replicated (no system.replicas row) or one replica: no quorum settings, since a
    quorum insert into one replica can leave its quorum open for good (code 286 after)."""
    inserts.replicas = replicas
    heads[("a", "u1")] = _head("a", "u1")
    table.owe("a", TABLE, ("u1",))
    assert (await pg_mirrors.send_pass(TABLE)).landed == 1
    ((_, _, sent),) = inserts.sent
    assert sent["async_insert"] == 0 and sent.get("insert_quorum") == quorum
    assert ("insert_quorum_timeout" in sent) == (quorum is not None)


async def test_a_pass_that_cannot_read_the_replicas_releases_its_claims_uncounted(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    heads[("a", "u1")] = _head("a", "u1")
    seq = table.owe("a", TABLE, ("u1",))
    inserts.replicas = OperationalError("connection lost")
    assert await pg_mirrors.send_pass(TABLE) == pg_mirrors.Pass(claimed=1, unanswered=1)
    assert inserts.sent == []
    row = table.rows[("a", seq)]
    assert row["attempts"] == 0 and row["lease_until"] == table.now


async def test_a_key_with_no_head_row_sends_nothing_and_deletes_its_delivery(
    table: _Deliveries, inserts: _Inserts, caplog: pytest.LogCaptureFixture
) -> None:
    table.owe("a", TABLE, ("gone",))
    done = await pg_mirrors.send_pass(TABLE)
    assert done == pg_mirrors.Pass(claimed=1, landed=1, gone=1)
    assert inserts.sent == [] and table.rows == {}
    assert any("name no head row" in r.message for r in caplog.records)


async def test_owe_refuses_a_table_not_registered_and_a_key_of_another_length(
    table: _Deliveries,
) -> None:
    conn = SimpleNamespace(fetchval=table.fetchval)
    with pytest.raises(ValueError, match="not a registered mirror"):
        await pg_mirrors.owe(conn, "a", "loom.memory", ["u1"])
    with pytest.raises(ValueError, match="keyed by org and"):
        await pg_mirrors.owe(conn, "a", TABLE, ["ns", "u1"])
    assert table.rows == {}


async def test_a_pass_splits_its_rows_into_blocks_of_at_most_100_partitions(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    for i in range(150):
        org = f"org{i:03}"
        heads[(org, "u1")] = _head(org, "u1")
        table.owe(org, TABLE, ("u1",))
    assert (await pg_mirrors.send_pass(TABLE)).landed == 150
    assert [len({r["org"] for r in rows}) for _, rows, _ in inserts.sent] == [100, 50]
    assert table.rows == {}


@pytest.mark.parametrize(
    "error",
    [
        DatabaseError("Code: 286. DB::Exception: Quorum for previous write is not satisfied"),
        DatabaseError("Code: 319. DB::Exception: Unknown status of insert"),
        TimeoutError(),
        OperationalError("connection lost"),
        pg_lease.PublicationPending(),
    ],
)
async def test_a_send_with_no_outcome_is_released_uncounted_and_fenced(
    table: _Deliveries,
    inserts: _Inserts,
    heads: dict[tuple[str, ...], dict[str, Any]],
    error: Exception,
) -> None:
    heads[("a", "u1")] = _head("a", "u1")
    seq = table.owe("a", TABLE, ("u1",))
    inserts.answer = lambda rows: error
    done = await pg_mirrors.send_pass(TABLE)
    assert done == pg_mirrors.Pass(claimed=1, unanswered=1)
    row = table.rows[("a", seq)]
    assert row["attempts"] == 0 and row["lease_until"] == table.now  # due again, uncounted
    assert row["fenced_until"] == table.now + 60  # the claim's lease end


async def test_a_refused_block_sends_each_row_alone_and_counts_only_the_bad_one(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    for org in ("a", "b", "c"):
        heads[(org, "u1")] = _head(org, "u1")
        table.owe(org, TABLE, ("u1",))
    bad = "Code: 27. DB::Exception: Cannot parse input"
    inserts.answer = lambda rows: DatabaseError(bad) if any(r["org"] == "b" for r in rows) else None
    done = await pg_mirrors.send_pass(TABLE)
    assert done == pg_mirrors.Pass(claimed=3, landed=2, failed=1)
    assert [len(rows) for _, rows, _ in inserts.sent] == [3, 1, 1, 1]
    ((key, row),) = table.rows.items()
    assert key[0] == "b" and row["attempts"] == 1
    assert row["last_error"] == "DatabaseError code 27"  # no row text
    assert row["lease_until"] == table.now + 2  # backed off


async def test_a_row_refused_alone_parks_at_the_limit_and_stays_owed(
    table: _Deliveries,
    inserts: _Inserts,
    heads: dict[tuple[str, ...], dict[str, Any]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    heads[("a", "u1")] = _head("a", "u1")
    seq = table.owe("a", TABLE, ("u1",))
    inserts.answer = lambda rows: DatabaseError("Code: 27. DB::Exception: Cannot parse input")
    for _ in range(3):
        table.rows[("a", seq)]["lease_until"] = table.now
        await pg_mirrors.send_pass(TABLE)
    row = table.rows[("a", seq)]
    assert row["lease_until"] == math.inf and row["attempts"] == 3
    assert row["fenced_until"] is not None
    assert any("parked after 3 refusals" in r.message for r in caplog.records)
    assert await pg_mirrors.send_pass(TABLE) == pg_mirrors.Pass()  # parked: never claimed
    assert await pg_mirrors.parked_count() == 1
    with pg_mirrors.reading(pg_mirrors.orgs(["a"])), pytest.raises(pg_mirrors.MirrorBehindError):
        await pg_mirrors.guard(READ, None, None)
    assert await pg_mirrors.release_parked("b") == 0
    assert await pg_mirrors.release_parked(dry_run=True) == 1
    assert await pg_mirrors.release_parked() == 1
    assert row["lease_until"] == table.now and row["attempts"] == 0
    inserts.answer = lambda rows: None
    assert (await pg_mirrors.send_pass(TABLE)).landed == 1 and table.rows == {}


async def test_a_claim_whose_token_moved_on_settles_nothing(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    heads[("a", "u1")] = _head("a", "u1")
    seq = table.owe("a", TABLE, ("u1",))

    def reclaimed(rows: Any) -> None:
        # Another holder claimed the delivery again while this send ran.
        table.rows[("a", seq)]["lease_token"] += 1

    inserts.answer = reclaimed
    await pg_mirrors.send_pass(TABLE)
    assert ("a", seq) in table.rows


async def test_a_sender_that_lost_its_lease_starts_no_block_and_releases_its_claims(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    heads[("a", "u1")] = _head("a", "u1")
    seq = table.owe("a", TABLE, ("u1",))
    await pg_mirrors.send_pass(TABLE, held=lambda: False)
    assert inserts.sent == []
    assert table.rows[("a", seq)]["lease_until"] == table.now


async def test_a_sender_that_loses_its_lease_while_resending_row_by_row_stops(
    table: _Deliveries, inserts: _Inserts, heads: dict[tuple[str, ...], dict[str, Any]]
) -> None:
    for org in ("a", "b", "c"):
        heads[(org, "u1")] = _head(org, "u1")
        table.owe(org, TABLE, ("u1",))
    lease = {"held": True}

    def answer(rows: Any) -> Any:
        if len(rows) == 1:
            lease["held"] = False  # lost during the first row's send
        return DatabaseError("Code: 27. DB::Exception: Cannot parse input")

    inserts.answer = answer
    done = await pg_mirrors.send_pass(TABLE, held=lambda: lease["held"])
    assert [len(rows) for _, rows, _ in inserts.sent] == [3, 1]
    assert done == pg_mirrors.Pass(claimed=3, failed=1)
    assert sorted(r["attempts"] for r in table.rows.values()) == [0, 0, 1]
    assert all(r["lease_until"] <= table.now + 2 for r in table.rows.values())


async def test_outage_mode_claims_a_tenth_of_the_rows(
    table: _Deliveries,
    inserts: _Inserts,
    heads: dict[tuple[str, ...], dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 20)
    for i in range(5):
        heads[("a", f"u{i}")] = _head("a", f"u{i}")
        table.owe("a", TABLE, (f"u{i}",))
    assert (await pg_mirrors.send_pass(TABLE, outage=True)).claimed == 2


async def test_the_sender_writes_the_mirror_inside_publishing(
    table: _Deliveries,
    heads: dict[tuple[str, ...], dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    inserts: _Inserts,
) -> None:
    """The sender's insert passes the write guard the client runs before it."""

    async def guarded(table_name: str, rows: Any, settings: Any = None) -> None:
        await pg_mirrors.guard("", table_name, settings)

    monkeypatch.setattr(inserts, "insert", guarded)
    heads[("a", "u1")] = _head("a", "u1")
    table.owe("a", TABLE, ("u1",))
    assert (await pg_mirrors.send_pass(TABLE)).landed == 1


async def test_the_backlog_counts_owed_and_parked_rows_of_one_table(table: _Deliveries) -> None:
    table.owe("a", TABLE, ("u1",))
    seq = table.owe("b", TABLE, ("u1",))
    table.rows[("b", seq)]["lease_until"] = math.inf
    table.owe("c", OTHER, ("r1",))
    table.now += 7
    assert await pg_mirrors.backlog(TABLE) == pg_mirrors.Backlog(1, 1, 7.0)
    assert await pg_mirrors.backlog("loom.none") == pg_mirrors.Backlog(0, 0, None)


# -- ClickHouse-only mode and the client's guard list ------------------------------------


async def test_clickhouse_only_registers_no_statement_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server import wiring

    monkeypatch.setattr(ch, "_STATEMENT_GUARDS", [])
    monkeypatch.setattr(pg, "enabled", lambda: False)
    wiring.wire()
    assert ch._STATEMENT_GUARDS == []
    sql = "SELECT * FROM loom.namespaces"
    assert await ch._guard_statement(sql, None, {"a": 1}) == {"a": 1}
    monkeypatch.setattr(pg, "enabled", lambda: True)
    wiring.wire()
    wiring.wire()
    assert ch._STATEMENT_GUARDS == [pg_mirrors.guard]


async def test_a_registered_mirror_is_not_one_without_postgres(
    table: _Deliveries, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert pg_mirrors.mirrored(TABLE) and not pg_mirrors.mirrored("loom.memory")
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert not pg_mirrors.mirrored(TABLE)


class _Sent(Exception):
    """Raised by the fake driver once it has recorded what a statement was sent with."""


async def test_every_client_entry_sends_the_settings_the_guard_returns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, str | None, Any]] = []
    sent: list[dict[str, Any]] = []

    async def guard(sql: str, table: str | None, extra: Any) -> dict[str, Any]:
        seen.append((sql, table, extra))
        return {**(extra or {}), "x": 1}

    async def record(*_: Any, settings: dict[str, Any] | None = None, **__: Any) -> Any:
        sent.append(dict(settings or {}))
        raise _Sent

    async def record_batch(_table: str, _rows: Any, settings: Any, *_: Any) -> None:
        await record(settings=settings)

    async def passthrough(_op: str, fn: Any, **_: Any) -> Any:
        return await fn()

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(ch, "_STATEMENT_GUARDS", [guard])
    client = ch.CHClient.__new__(ch.CHClient)
    driver = SimpleNamespace(query=record, raw_query=record, command=record, raw_stream=record)
    monkeypatch.setattr(client, "_client", driver, raising=False)
    monkeypatch.setattr(client, "_guard_schema", nothing, raising=False)
    monkeypatch.setattr(client, "_with_retry", passthrough, raising=False)
    monkeypatch.setattr(client, "_retry_ladder", passthrough, raising=False)
    monkeypatch.setattr(client, "_ensure_state", lambda: None, raising=False)
    monkeypatch.setattr(client, "_stream_slots", asyncio.Semaphore(1), raising=False)
    monkeypatch.setattr(client, "_generation", 0, raising=False)
    monkeypatch.setattr(client, "_insert_batch", record_batch, raising=False)
    sql = "SELECT 1 FROM loom.test_grants"
    for call in (
        client.query_all(sql),
        client.query_one(sql),
        client.query_columns(sql),
        client.raw_bytes(sql),
        client.execute(sql, settings={"a": 1}),
    ):
        with pytest.raises(_Sent):
            await call
    with pytest.raises(_Sent):
        await client.insert(TABLE, [{"org": "a"}], {"a": 1})
    with pytest.raises(_Sent):
        async with client.raw_stream(sql):
            pass
    assert [t for _, t, _ in seen] == [None] * 5 + [TABLE, None]
    assert seen[4][2] == {"a": 1} and seen[5][2] == {"a": 1}
    assert len(sent) == 7
    assert all(s.get("x") == 1 for s in sent), sent


# -- the publication lanes' sender leases ------------------------------------------------


class _Leases:
    def __init__(self) -> None:
        self.rows: dict[str, Any] = {}

    async def take(self, name: str, *, holder: str, **_: Any) -> Any:
        if name in self.rows:
            return None
        lease = SimpleNamespace(name=name, holder=holder, held=True, lost=False)

        async def release() -> None:
            if self.rows.get(name) is lease:
                del self.rows[name]

        lease.release = release
        self.rows[name] = lease
        return lease

    async def live_rows(self, prefix: str) -> int:
        return sum(name.startswith(prefix) for name in self.rows)

    async def live_named(self, names: Any) -> int:
        return sum(name in self.rows for name in names)


async def test_one_process_sends_each_mirror_table_and_another_takes_over_a_lost_lease(
    table: _Deliveries, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core import pg_profile
    from server.memory.app import pg_delivery
    from server.observability import pg_pipeline

    rows = _Leases()
    passes: list[str] = []

    async def release_shielded(lease: Any) -> None:
        await lease.release()

    async def standbys() -> tuple[str, int]:
        return "FIRST 1 (standby)", 1

    async def lane_pass(*, outage: bool = False, lane: int = 0) -> pg_delivery.LanePass:
        return pg_delivery.LanePass()

    async def send_pass(name: str, **_: Any) -> pg_mirrors.Pass:
        passes.append(name)
        return pg_mirrors.Pass()

    def senders(lanes: pg_lanes.Lanes) -> list[str]:
        return sorted(t.get_name() for t in lanes.tasks if t.get_name().startswith("mirror-"))

    monkeypatch.setattr(leases, "take", rows.take)
    monkeypatch.setattr(leases, "live_rows", rows.live_rows)
    monkeypatch.setattr(leases, "live_named", rows.live_named)
    monkeypatch.setattr(leases, "release_shielded", release_shielded)
    monkeypatch.setattr(pg_pipeline, "_lane_checks", {})
    monkeypatch.setattr(pg_profile, "standby_state", standbys)
    monkeypatch.setattr(pg_delivery, "lane_pass", lane_pass)
    monkeypatch.setattr(pg_mirrors, "_senders", {})
    monkeypatch.setattr(pg_mirrors, "send_pass", send_pass)
    monkeypatch.setattr(settings, "pg_publish_lanes", 1)
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 10)
    a, b = pg_lanes.Lanes("a"), pg_lanes.Lanes("b")
    try:
        await a.balance()
        await b.balance()
        assert sorted(a.senders) == [TABLE, OTHER] and b.senders == {}
        assert {n: r.holder for n, r in rows.rows.items() if n.startswith("mirror_sender/")} == {
            "mirror_sender/" + OTHER: "a",
            "mirror_sender/" + TABLE: "a",
        }
        assert sorted(pg_mirrors.sender_readings()) == [TABLE, OTHER]
        await asyncio.sleep(0.05)
        assert set(passes) == {TABLE, OTHER}
        # a's lease of TABLE expires and b takes it: a's sender of TABLE stops.
        lease = a.senders[TABLE].lease
        del rows.rows["mirror_sender/" + TABLE]
        lease.held, lease.lost = False, True
        await b.balance()
        await a.balance()
        assert sorted(a.senders) == [OTHER] and sorted(b.senders) == [TABLE]
        await asyncio.sleep(0.05)
        assert senders(a) == ["mirror-sender-" + OTHER]
        assert senders(b) == ["mirror-sender-" + TABLE]
    finally:
        await a.stop(timeout_s=1)
        await b.stop(timeout_s=1)
    assert rows.rows == {}  # a stop deletes the sender rows
    assert pg_mirrors.sender_readings() == {}


async def test_run_senders_sends_each_mirror_table_and_takes_no_lane_or_presence(
    table: _Deliveries, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = _Leases()
    passes: list[str] = []

    async def release_shielded(lease: Any) -> None:
        await lease.release()

    async def send_pass(name: str, **_: Any) -> pg_mirrors.Pass:
        passes.append(name)
        return pg_mirrors.Pass()

    monkeypatch.setattr(leases, "take", rows.take)
    monkeypatch.setattr(leases, "release_shielded", release_shielded)
    monkeypatch.setattr(pg_mirrors, "_senders", {})
    monkeypatch.setattr(pg_mirrors, "send_pass", send_pass)
    monkeypatch.setattr(settings, "pg_publish_interval_ms", 10)
    running = asyncio.create_task(pg_lanes.run_senders())
    await asyncio.sleep(0.05)
    assert set(rows.rows) == {"mirror_sender/" + TABLE, "mirror_sender/" + OTHER}
    assert set(passes) == {TABLE, OTHER}
    running.cancel()
    await asyncio.gather(running, return_exceptions=True)
    assert rows.rows == {}  # the cancel releases the sender rows


async def test_a_sender_pass_that_landed_a_full_batch_passes_again_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "pg_delivery_batch_rows", 4)
    lease = SimpleNamespace(held=True)
    answers = iter(
        [
            pg_mirrors.Pass(claimed=4, landed=4),
            pg_mirrors.Pass(claimed=4, unanswered=4),
            pg_mirrors.Pass(claimed=1, landed=1),
        ]
    )

    async def send_pass(name: str, **_: Any) -> pg_mirrors.Pass:
        return next(answers)

    monkeypatch.setattr(pg_mirrors, "send_pass", send_pass)
    assert await pg_lanes._send_pass(TABLE, False, lease) == (False, True)
    assert await pg_lanes._send_pass(TABLE, False, lease) == (True, False)  # outage
    assert await pg_lanes._send_pass(TABLE, True, lease) == (False, False)
