"""The namespace registry's Postgres head (`server.core.pg_registry`): its schema against
the ClickHouse table it mirrors, the values a writer may store, the copy's sanitizing, the
statements it writes, and the per-org snapshots its notices patch by name
(`server.core.registry_snapshots`)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import re
import time
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from clickhouse_connect.driver.binding import format_bind_value

from server.auth.directory import ClassificationUnavailable
from server.core import (
    boot_copies,
    ch_params,
    grant_cache,
    pg,
    pg_mirrors,
    pg_registry,
    registry_snapshots,
)
from server.core.errors import ValidationError
from server.identity.app import namespace_classification

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "schemas" / "pg_migrations" / "089_namespaces.sql"


def _clickhouse_columns() -> list[tuple[str, str]]:
    text = (ROOT / "schemas" / "schema.sql").read_text()
    body = text.split("CREATE TABLE IF NOT EXISTS loom.namespaces\n(\n", 1)[1].split("\n)", 1)[0]
    out = []
    for line in body.splitlines():
        m = re.match(r"\s*`(\w+)` (.+?)(?: DEFAULT .*)?,?$", line)
        assert m, line
        out.append((m.group(1), m.group(2).rstrip(",")))
    return out


def _postgres_columns() -> dict[str, str]:
    body = MIGRATION.read_text().split("CREATE TABLE IF NOT EXISTS loom.namespaces (", 1)[1]
    body = body.split("\n);", 1)[0]
    out: dict[str, str] = {}
    column = ""
    for line in body.splitlines():
        m = re.match(r" {4}(\w+) (.+?),?$", line)
        if m and m.group(1) not in ("PRIMARY", "CONSTRAINT"):
            column = m.group(1)
            out[column] = m.group(2)
        elif line.startswith(" " * 8) and column:  # a column's CHECK on a line of its own
            out[column] += " " + line.strip().rstrip(",")
    return out


def _plain(ch_type: str) -> str:
    return re.sub(r"LowCardinality\((.+)\)", r"\1", ch_type)


def test_the_head_has_the_mirror_columns_in_its_order() -> None:
    mirror = _clickhouse_columns()
    assert [c for c, _ in mirror] == list(_postgres_columns())
    assert [(c, _plain(t)) for c, t in mirror] == [(c, _plain(t)) for c, t in pg_registry.COLUMNS]


def test_each_unsigned_column_holds_its_mirror_range() -> None:
    head = _postgres_columns()
    for column, ch_type in pg_registry.COLUMNS:
        if "UInt" not in ch_type:
            continue
        low, high = pg_registry.RANGES[column]
        assert low == 0, column
        if column == "conversation_logging_set_at":
            assert f"CHECK ({column} >= 0)" in head[column]
        else:
            assert f"CHECK ({column} BETWEEN 0 AND {high})" in head[column], column


def test_the_head_is_keyed_and_indexed_as_its_readers_read_it() -> None:
    sql = MIGRATION.read_text()
    assert "PRIMARY KEY (org, namespace)" in sql
    assert "namespaces_by_name ON loom.namespaces (namespace)" in sql
    assert "WHERE classification = 'restricted' OR join_policy = 'closed'" in sql
    assert "WHERE retention_days > 0 OR warm_days > 0" in sql


def _row(**over: Any) -> dict[str, Any]:
    return {"org": "acme", "namespace": "ns", **over}


def test_a_writer_row_takes_the_mirror_ranges() -> None:
    assert (
        pg_registry.head_values(_row(evidence_threshold=3_000_000_000))["evidence_threshold"]
        == 3_000_000_000
    )
    for column, value in (
        ("evidence_threshold", 2**32),
        ("retention_days", -1),
        ("retention_days", 70_000),
        ("warm_days", 65_536),
    ):
        with pytest.raises(ValidationError):
            pg_registry.head_values(_row(**{column: value}))


def test_a_writer_row_refuses_what_postgres_or_the_mirror_cannot_hold() -> None:
    for row in (
        _row(description="a\x00b"),
        _row(title="\ud800"),
        _row(conflict_threshold=1e39),  # finite, past a real
        _row(no_such_column=1),
        {"org": "acme"},
    ):
        with pytest.raises(ValidationError):
            pg_registry.head_values(row)


def test_a_row_keeps_nan_and_infinities_as_both_stores_do() -> None:
    values = pg_registry.head_values(
        _row(conflict_threshold=float("nan"), daily_cost_cap_usd=float("inf"))
    )
    assert math.isnan(values["conflict_threshold"])
    assert values["daily_cost_cap_usd"] == float("inf")


async def test_the_copy_takes_a_row_with_a_non_finite_float() -> None:
    class Conn:
        def __init__(self) -> None:
            self.inserted: list[tuple[Any, ...]] = []

        async def fetchval(self, sql: str, *args: Any) -> str:
            self.inserted.append(args)
            return "ns"

    conn = Conn()
    source = _row(conflict_threshold=float("nan"), daily_cost_cap_usd=float("-inf"))
    assert await pg_registry._copy_page(conn, [source]) == 1
    (args,) = conn.inserted
    assert math.isnan(args[2]) and args[3] == float("-inf")


class _Source:
    """ClickHouse's loom.namespaces, keyed (org, namespace) and partitioned by org, behind
    the three reads of a `boot_copies.walk` page: the partitions from the cursor's (`k*`)
    with their rows, the probe's `PAGE`th key past the cursor up to the partition `u0`, and
    the rows between the page's bounds. Each read checks that it runs as a source read."""

    def __init__(self, keys: list[tuple[str, str]]) -> None:
        self.keys = sorted(keys)

    def _between(self, params: dict[str, Any]) -> list[tuple[str, str]]:
        after = tuple(params[k] for k in ("k0", "k1") if k in params)
        probe = tuple(params[k] for k in ("p0", "p1") if k in params)
        return [
            k
            for k in self.keys
            if (not after or k[: len(after)] > after)
            and k[0] <= params["u0"]
            and (not probe or k <= probe)
        ]

    @staticmethod
    def _check_source_read() -> None:
        reading = pg_mirrors._reading.get()
        assert reading is not None and reading.scope.kind == "source"

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        self._check_source_read()
        rest = self._between(params)
        if len(rest) < boot_copies.PAGE:
            return None
        org, namespace = rest[boot_copies.PAGE - 1]
        return {"org": org, "namespace": namespace}

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self._check_source_read()
        if "count() AS n" in sql:
            assert sql.startswith("SELECT org, count() AS n FROM loom.namespaces")
            after, mine = params.get("k0"), "k1" in params
            counts: dict[str, int] = {}
            for org, _ in self.keys:
                if after is None or org > after or (mine and org == after):
                    counts[org] = counts.get(org, 0) + 1
            return [{"org": org, "n": n} for org, n in sorted(counts.items())]
        assert sql.startswith(f"SELECT {', '.join(pg_registry.NAMES)} FROM loom.namespaces FINAL")
        return [_row(org=org, namespace=namespace) for org, namespace in self._between(params)]


async def test_the_copy_walks_past_a_page_whose_last_name_holds_a_nul(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The page's last key goes into the step's jsonb record, which refuses a NUL: the
    # cursor is JSON text, which escapes it. Postgres cannot store the name, so its row
    # is left out.
    monkeypatch.setattr(boot_copies, "PAGE", 2)
    step = pg_registry.copy_step(_Source([("o", "a"), ("o", "zz\x00"), ("p", "b")]))

    class Conn:
        def __init__(self) -> None:
            self.copied: list[tuple[Any, ...]] = []

        async def fetchval(self, sql: str, *args: Any) -> str:
            self.copied.append(args)
            return str(args[1])

    conn = Conn()
    cursors: list[Any] = []
    after = None
    while True:
        page = await step.page(after)
        assert page.insert is not None
        await page.insert(conn)
        if page.last is None:
            break
        cursors.append(page.last)
        after = page.last
    assert all("\x00" not in c for c in cursors)
    assert [json.loads(c) for c in cursors] == [["o", "zz\x00"], ["o"]]
    assert conn.copied == [("o", "a"), ("p", "b")]


async def test_a_select_takes_its_order_and_limit_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(sql: str, *args: Any) -> list[Any]:
        seen.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", fetch)
    await pg_registry.select(("org",), "active AND org > $1", "a", order=("org",), limit=5)
    assert seen == [
        (
            "SELECT org FROM loom.namespaces WHERE active AND org > $1 ORDER BY org LIMIT $2",
            ("a", 5),
        )
    ]


class _Owing:
    """A write's transaction, owed seqs and mirror waits, faked: `steps` records each
    wait as `("landed", org, seqs)` beside what a test adds."""

    def __init__(self) -> None:
        self.w = grant_cache.Writing(self, [])
        self.seqs = iter(range(1, 100))
        self.steps: list[Any] = []

    async def execute(self, sql: str, *args: Any) -> None:
        return None

    async def fetchrow(self, sql: str, *args: Any) -> None:
        return None  # no head row yet

    @contextlib.asynccontextmanager
    async def writing(self) -> AsyncIterator[grant_cache.Writing]:
        yield self.w

    async def owe(self, conn: Any, org: str, table: str, key: list[str]) -> int:
        return next(self.seqs)

    async def landed(self, org: str, seqs: list[int]) -> None:
        self.steps.append(("landed", org, list(seqs)))


@pytest.fixture
def owing(monkeypatch: pytest.MonkeyPatch) -> _Owing:
    fake = _Owing()
    monkeypatch.setattr(grant_cache, "writing", fake.writing)
    monkeypatch.setattr(pg_mirrors, "owe", fake.owe)
    monkeypatch.setattr(pg_mirrors, "landed", fake.landed)
    return fake


async def test_a_write_owes_its_rows_and_moves_the_grant_maps_in_its_transaction(
    owing: _Owing,
) -> None:
    await pg_registry.write([_row(), _row(namespace="b")], grants=True)
    assert [(c.kind, c.namespace) for c in owing.w.changes] == [
        (grant_cache.NAMESPACES, "b"),
        (grant_cache.NAMESPACES, "ns"),
        (grant_cache.GRANTS, ""),
    ]
    assert owing.steps == [("landed", "acme", [1, 2])]  # no block: it waits at once


async def test_a_landing_block_waits_once_at_its_end(owing: _Owing) -> None:
    async with pg_registry.landing():
        await pg_registry.write([_row()])
        async with pg_registry.landing():  # an inner block leaves its wait to the outer
            await pg_registry.change("acme", "b", lambda held: {"org": "acme", "namespace": "b"})
        owing.steps.append("last step")
    assert owing.steps == ["last step", ("landed", "acme", [1, 2])]
    async with pg_registry.landing():
        pass  # nothing written: no statement
    assert len(owing.steps) == 2


async def test_a_landing_block_that_raises_waits_on_nothing(owing: _Owing) -> None:
    with pytest.raises(RuntimeError):
        async with pg_registry.landing():
            await pg_registry.write([_row()])
            raise RuntimeError("a later step failed")
    assert owing.steps == []


async def test_an_inner_block_that_raises_waits_on_nothing(owing: _Owing) -> None:
    # A caller that catches the inner failure answers its own error, not a pending wait.
    @pg_registry.landing()
    async def inner() -> None:
        await pg_registry.write([_row()])
        raise RuntimeError("a later step failed")

    async with pg_registry.landing():
        with pytest.raises(RuntimeError):
            await inner()
        await pg_registry.write([_row(namespace="b")])
    assert owing.steps == [("landed", "acme", [2])]


async def test_a_write_after_its_block_ended_waits_itself(owing: _Owing) -> None:
    go = asyncio.Event()

    async def late() -> None:
        await go.wait()
        await pg_registry.write([_row()])

    async with pg_registry.landing():
        task = asyncio.create_task(late())  # the task's context names the block
    go.set()
    await task
    assert owing.steps == [("landed", "acme", [1])]


async def test_an_account_write_waits_after_its_grant(
    owing: _Owing, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A slow sender never stops the owner's grant, nor a caller's later steps.
    from types import SimpleNamespace

    from server.auth import self_signup

    async def grant(org: str, namespace: str, subject: str, **k: Any) -> None:
        owing.steps.append("grant")

    monkeypatch.setattr(self_signup, "pg", SimpleNamespace(enabled=lambda: True))
    monkeypatch.setattr(self_signup, "insert_owner_grant", grant)
    account = {"org": "acme", "subject": "alice", "contact_email": "", "ch": object()}
    await self_signup.provision_account(namespace="alice", index_role="", **account)
    assert owing.steps == ["grant", ("landed", "acme", [1])]
    owing.steps.clear()
    async with pg_registry.landing():
        await self_signup.provision_account(namespace="bob", index_role="", **account)
        owing.steps.append("the caller's step")
    assert owing.steps == ["grant", "the caller's step", ("landed", "acme", [2])]


async def test_a_patch_binds_its_head_rows_a_form_field_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [("acme", f"ns-{i:05d}", "x" * 60) for i in range(3000)]

    async def behind(names: list[str], params: dict[str, Any]) -> str:
        params[pg_mirrors.PATCH_PARAM] = rows
        params[pg_mirrors.BEHIND_PARAM] = ["acme"]
        return " AND org NOT IN {mirror_behind:Array(String)}"

    async def read(orgs: list[str]) -> list[Any]:
        return []

    monkeypatch.setattr(pg_mirrors, "behind", behind)
    patching = pg_registry.Patching(
        ("org", "namespace", "description"), pg_mirrors.patch("org", read)
    )
    params: dict[str, Any] = {}
    sql = await patching.source(params)
    keys = [k for k in params if k.startswith(pg_mirrors.PATCH_PARAM)]
    assert len(keys) > 1 and pg_mirrors.PATCH_PARAM not in params
    assert [r for k in keys for r in params[k]] == rows
    assert all(len(format_bind_value(params[k]).encode()) <= ch_params.FIELD_BYTES for k in keys)
    assert sql.count("arrayJoin(") == len(keys)


def test_a_writer_row_keeps_each_time_at_its_column_precision() -> None:
    at = datetime(2030, 1, 2, 3, 4, 5, 678_901)
    values = pg_registry.head_values(_row(created_at=at, retention_changed_at=at))
    assert values["created_at"] == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert values["retention_changed_at"] == datetime(2030, 1, 2, 3, 4, 5, 678_000, tzinfo=UTC)
    assert pg_registry.as_row(values)["created_at"] == datetime(2030, 1, 2, 3, 4, 5)


def test_the_copy_stores_what_postgres_can_and_says_so() -> None:
    row, changed = pg_registry.sanitized(
        _row(
            owner_email="a\x00@x",
            description="d\x00e\ud800",
            released_aliases=["ok", "b\x00"],
            tags=["t\ud800"],
        )
    )
    assert changed
    assert row["owner_email"] == ""
    assert row["description"] == "de�"
    assert row["released_aliases"] == ["ok"]
    assert row["tags"] == ["t�"]
    assert pg_registry.sanitized(_row(description="plain")) == (_row(description="plain"), False)


def test_a_write_replaces_the_row_whole_and_postgres_sets_its_version() -> None:
    sql = pg_registry._upsert_sql(["org", "namespace", "title"], versioned=False)
    assert "ON CONFLICT (org, namespace) DO UPDATE SET" in sql
    assert "description = EXCLUDED.description" in sql  # a column left out takes its default
    assert "updated_at = GREATEST(n.updated_at + interval '1 second'" in sql
    versioned = pg_registry._upsert_sql(["org", "namespace", "updated_at"], versioned=True)
    assert versioned.rstrip().endswith(
        "WHERE n.updated_at < EXCLUDED.updated_at RETURNING namespace"
    )


async def test_the_restore_rebuild_passes_the_mirror_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Guarded:
        """A ClickHouse client that runs each statement through the real mirror guard."""

        def __init__(self) -> None:
            self.sent: list[str] = []

        async def execute(self, sql: str) -> None:
            await pg_mirrors.guard(sql, None, None)
            self.sent.append(sql)

        async def insert(self, table: str, rows: list[Any], **k: Any) -> None:
            await pg_mirrors.guard("", table, None)
            self.sent.append(f"INSERT {table} {len(rows)}")

    pages = iter([[_row()], []])

    async def fetch(sql: str, *args: Any) -> list[Any]:
        return next(pages)

    async def execute(sql: str, *args: Any) -> None:
        return None

    monkeypatch.setattr(pg_mirrors, "_mirrors", {})
    pg_registry.register_mirror()
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "execute", execute)
    client = Guarded()
    assert await pg_registry.rebuild_mirror(client) == 1
    assert client.sent == [
        "DROP TABLE IF EXISTS loom.namespaces_rebuild SYNC",
        "CREATE TABLE loom.namespaces_rebuild AS loom.namespaces",
        "INSERT loom.namespaces_rebuild 1",
        "EXCHANGE TABLES loom.namespaces AND loom.namespaces_rebuild",
        "DROP TABLE IF EXISTS loom.namespaces_rebuild SYNC",
    ]
    with pytest.raises(pg_mirrors.MirrorWriteRefused):
        await client.execute("CREATE TABLE loom.namespaces_rebuild AS loom.namespaces")


async def test_clickhouse_only_reads_the_table_as_ever(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    params: dict[str, Any] = {}
    with pg_registry.patching(("org", "namespace"), "active") as registry:
        assert await registry.source(params) == "loom.namespaces FINAL"
        assert await registry.source(params, "loom.namespaces") == "loom.namespaces"
    with pg_registry.skipping("n.org") as skipping:
        assert await skipping.term(params) == ""
    assert params == {}


# -- per-org snapshots patched by name ---------------------------------------------------


class _Reads:
    def __init__(self) -> None:
        self.rows = {"a": 1, "b": 2}
        self.whole = 0
        self.some: list[list[str]] = []
        self.fail = False

    async def read_whole(self, org: str) -> dict[str, int]:
        self.whole += 1
        if self.fail:
            raise ConnectionError("down")
        return dict(self.rows)

    async def read_some(self, org: str, names: list[str]) -> dict[str, int]:
        self.some.append(names)
        if self.fail:
            raise ConnectionError("down")
        return {n: self.rows[n] for n in names if n in self.rows}


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> _Reads:
    monkeypatch.setattr(grant_cache, "_namespace_hooks", [])
    monkeypatch.setattr(grant_cache, "_marks", {})
    return _Reads()


async def test_a_named_change_reads_that_row_alone(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    assert (await snapshots.snapshot("acme")).rows == {"a": 1, "b": 2}
    reads.rows = {"a": 1, "c": 3}
    grant_cache._namespace_changed("acme", "b")
    grant_cache._namespace_changed("acme", "c")
    assert (await snapshots.snapshot("acme")).rows == {"a": 1, "c": 3}
    assert reads.whole == 1 and reads.some == [["b", "c"]]


async def test_a_move_that_names_nothing_drops_the_snapshot(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    await snapshots.snapshot("acme")
    grant_cache._namespace_changed("acme", None)
    assert snapshots.kept("acme") is None
    await snapshots.snapshot("acme")
    assert reads.whole == 2


async def test_a_name_heard_during_a_whole_read_stays_pending(reads: _Reads) -> None:
    snapshots: registry_snapshots.OrgSnapshots[int] = registry_snapshots.OrgSnapshots(
        reads.read_whole, reads.read_some, lambda: 600
    )

    async def whole_hearing_b(org: str) -> dict[str, int]:
        snapshots.heard(org, "b")
        return {"a": 1, "b": 2}

    snapshots._whole = whole_hearing_b
    first = await snapshots.snapshot("acme")
    assert reads.some == [["b"]] and first.pending == set()


async def test_a_name_heard_during_its_patch_read_stays_pending(reads: _Reads) -> None:
    snapshots: registry_snapshots.OrgSnapshots[int] = registry_snapshots.OrgSnapshots(
        reads.read_whole, reads.read_some, lambda: 600
    )
    await snapshots.snapshot("acme")
    snapshots.heard("acme", "b")

    async def some_hearing_b(org: str, names: list[str]) -> dict[str, int]:
        snapshots.heard(org, "b")  # b changed again while its row was read
        return {"b": 2}

    snapshots._some = some_hearing_b
    assert (await snapshots.snapshot("acme")).pending == {"b"}
    snapshots._some = reads.read_some
    reads.rows["b"] = 5
    hit = await snapshots.snapshot("acme")
    assert hit.rows["b"] == 5 and hit.pending == set()


async def test_an_older_patch_read_finishing_last_keeps_its_name_pending(reads: _Reads) -> None:
    snapshots: registry_snapshots.OrgSnapshots[int] = registry_snapshots.OrgSnapshots(
        reads.read_whole, reads.read_some, lambda: 600
    )
    await snapshots.snapshot("acme")
    snapshots.heard("acme", "b")
    first_read, older_may_finish = asyncio.Event(), asyncio.Event()

    async def some(org: str, names: list[str]) -> dict[str, int]:
        if not first_read.is_set():  # the older read takes b's first value and waits
            first_read.set()
            row = reads.rows["b"]
            await older_may_finish.wait()
            return {"b": row}
        return {"b": reads.rows["b"]}

    snapshots._some = some
    older = asyncio.create_task(snapshots.snapshot("acme"))
    await first_read.wait()
    reads.rows["b"] = 3
    snapshots.heard("acme", "b")  # b changes again while the older read runs
    newer = await snapshots.snapshot("acme")
    assert newer.rows["b"] == 3 and newer.pending == set()
    older_may_finish.set()
    hit = await older
    assert hit.rows["b"] == 2 and hit.pending == {"b"}
    assert (await snapshots.snapshot("acme")).rows["b"] == 3


async def test_a_failed_patch_leaves_the_name_pending(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    await snapshots.snapshot("acme")
    snapshots.heard("acme", "b")
    reads.fail = True
    with pytest.raises(ConnectionError):
        await snapshots.snapshot("acme")
    kept = snapshots.kept("acme")
    assert kept is not None and kept.pending == {"b"}
    assert kept.may_stand_in("acme", "a", 600)
    assert not kept.may_stand_in("acme", "b", 600)
    assert not kept.may_stand_in("acme", None, 600)


def test_a_snapshot_lives_long_only_under_a_verified_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(registry_snapshots.pg_listen, "listening", lambda: False)
    assert registry_snapshots.listened_lifetime() == registry_snapshots.SHORT_S
    monkeypatch.setattr(registry_snapshots.pg_listen, "listening", lambda: True)
    stale = registry_snapshots.settings.jwt_revocation_max_stale_seconds
    for _ in range(50):
        assert 0.9 * stale <= registry_snapshots.listened_lifetime() <= stale


# -- restricted_set under Postgres -------------------------------------------------------


@pytest.fixture
def head(monkeypatch: pytest.MonkeyPatch, reads: _Reads) -> Iterator[dict[str, Any]]:
    """The head's restricted rows, read through a stub of `pg_registry.select`."""
    state: dict[str, Any] = {"rows": {"secret": ("restricted", "open")}, "fail": False}

    async def select(columns: Any, where: str, org: str, *names: Any) -> list[dict[str, Any]]:
        if state["fail"]:
            raise ConnectionError("postgres is down")
        rows = state["rows"]
        picked = names[0] if names else list(rows)
        return [
            {"namespace": ns, "classification": rows[ns][0], "join_policy": rows[ns][1]}
            for ns in picked
            if ns in rows
        ]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(namespace_classification.pg_registry, "select", select)
    namespace_classification.reset()
    grant_cache.on_namespace(namespace_classification._head.heard)
    yield state
    namespace_classification.reset()


async def test_a_restriction_heard_by_name_is_enforced_at_the_next_use(
    head: dict[str, Any],
) -> None:
    assert await namespace_classification.restricted_set("acme") == frozenset({"secret"})
    head["rows"]["plans"] = ("restricted", "open")
    grant_cache._namespace_changed("acme", "plans")
    assert await namespace_classification.is_restricted("acme", "plans")


async def test_a_failed_read_never_answers_for_a_name_it_heard_of(head: dict[str, Any]) -> None:
    await namespace_classification.restricted_set("acme")
    grant_cache._namespace_changed("acme", "plans")
    head["fail"] = True
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "plans")
    # A name no notice named is answered from the snapshot.
    namespace_classification._head.kept("acme").expires = 0.0
    assert await namespace_classification.is_restricted("acme", "secret")


async def test_a_failed_read_stands_in_only_within_the_stale_bound(
    head: dict[str, Any],
) -> None:
    await namespace_classification.restricted_set("acme")
    kept = namespace_classification._head.kept("acme")
    head["fail"] = True
    kept.expires = 0.0
    stale = registry_snapshots.settings.jwt_revocation_max_stale_seconds
    kept.began = time.monotonic() - stale - 1
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "secret")


async def test_a_failed_read_after_a_move_does_not_stand_in(head: dict[str, Any]) -> None:
    await namespace_classification.restricted_set("acme")
    kept = namespace_classification._head.kept("acme")
    head["fail"] = True
    kept.expires = 0.0
    grant_cache._marks[("acme", grant_cache.NAMESPACES)] = 7
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "secret")
