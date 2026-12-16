"""The first Postgres-mode boot's `shared_unpartition` step on a live ClickHouse
(server/memory/app/shared_boot.py, server/memory/store/pg_shared.py): on a copy of
loom.shared partitioned by (org, namespace) as an older cell created it, with its history
table and view, in a database of the test's own, the rebuild moves every stored row as it is
in pages of a hundred partitions, resumes from its cursor, writes no history row, and
exchanges in a table with no partition key that the history's view follows; a run stopped
after the exchange only drops the twin, and an unpartitioned table is left alone.
In-process; skips without LOOM_CH_HOST."""

from __future__ import annotations

import os
import re
import uuid
from collections.abc import Iterator
from datetime import datetime
from typing import Any

import pytest

from server.core import ch_names, mode_steps
from server.erasure.domain.scopes import Unfinished
from server.memory.app import shared_boot
from server.memory.store import pg_shared
from server.settings import settings
from tests.integration._resources import ch_client_from_env

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not os.environ.get("LOOM_CH_HOST"),
        reason="LOOM_CH_HOST not set — integration tests require a live CH",
    ),
]

PARTITIONS = 300
TABLES = ("shared", "shared_versions", "shared_versions_mv")
WHEN = datetime(2026, 1, 1)


class _Client:
    """The calls the step makes, on a synchronous client of the test's database, each
    statement's `loom.` naming it as the server's client names the configured one."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.statements: list[str] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.statements.append(sql)
        found = self.client.query(ch_names.qualify(sql), parameters=params or {})
        return [dict(zip(found.column_names, row, strict=True)) for row in found.result_rows]

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        rows = await self.query_all(sql, params)
        return rows[0] if rows else None

    async def execute(self, sql: str, params: Any = None, settings: Any = None, **_: Any) -> None:
        self.statements.append(sql)
        self.client.command(ch_names.qualify(sql), parameters=params or {}, settings=settings)


def _created(live: Any, table: str, database: str) -> str:
    """The live statement of loom.<table>, in `database`, partitioned by (org, namespace)
    for loom.shared whatever the store's layout."""
    stmt = live.query(
        "SELECT create_table_query FROM system.tables "
        "WHERE database = currentDatabase() AND name = {t:String}",
        parameters={"t": table},
    ).result_rows[0][0]
    stmt = stmt.replace(f"{live.database}.", f"{database}.")
    if table == "shared" and "PARTITION BY" not in stmt:
        stmt = stmt.replace(" ORDER BY ", " PARTITION BY (org, namespace) ORDER BY ", 1)
    return str(stmt)


@pytest.fixture
def client(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Client]:
    database = f"loomitest_unpart_{uuid.uuid4().hex[:8]}"
    ch_client.command(f"CREATE DATABASE {database}")
    try:
        for table in TABLES:
            ch_client.command(_created(ch_client, table, database))
        monkeypatch.setattr(settings, "ch_database", database)
        scratch = ch_client_from_env(database=database)
        try:
            yield _Client(scratch)
        finally:
            scratch.close()
    finally:
        ch_client.command(f"DROP DATABASE IF EXISTS {database} SYNC")


def _seed(client: _Client) -> None:
    """A row in each of `PARTITIONS` namespaces, then a later version of every third and a
    tombstone of every fifth, in parts of their own."""
    columns = ["org", "namespace", "memory_key", "value", "promoted_from", "tombstoned_at"]

    def rows(step: int, value: str, tombstoned: Any = None) -> list[list[Any]]:
        return [
            ["o", f"ns{i:04d}", "k", value, [f"o/ns{i:04d}/a/u/-/k"], tombstoned]
            for i in range(0, PARTITIONS, step)
        ]

    unbounded = {"max_partitions_per_insert_block": 0}
    for version, batch in enumerate(
        (rows(1, "first"), rows(3, "second"), rows(5, "", WHEN)), start=1
    ):
        client.client.insert(
            f"{settings.ch_database}.shared",
            [[*r, version] for r in batch],
            column_names=[*columns, "version"],
            settings=unbounded,
        )


def _final(client: _Client) -> list[tuple[Any, ...]]:
    return [
        tuple(r)
        for r in client.client.query(
            "SELECT namespace, memory_key, value, tombstoned_at, version "
            "FROM shared FINAL ORDER BY namespace, memory_key"
        ).result_rows
    ]


def _count(client: _Client, table: str) -> int:
    return int(client.client.query(f"SELECT count() FROM {table}").result_rows[0][0])


def _layout(client: _Client) -> tuple[str, list[str]]:
    row = client.client.query(
        "SELECT partition_key, dependencies_table FROM system.tables "
        "WHERE database = currentDatabase() AND name = 'shared'"
    ).result_rows[0]
    return str(row[0]), list(row[1])


async def _pages(step: mode_steps.Step, after: Any = None, *, limit: int = 100) -> Any:
    """Run the step's pages from `after`, at most `limit`; the cursor they end at."""
    for _ in range(limit):
        page = await step.page(after)
        assert page.insert is None  # the rebuild writes nothing to Postgres
        if page.last is None:
            return None
        after = page.last
    return after


async def test_the_rebuild_moves_every_row_unpartitioned_and_the_view_follows(
    client: _Client,
) -> None:
    _seed(client)
    before, history = _final(client), _count(client, "shared_versions")
    step = shared_boot.unpartition_step(client, Unfinished())
    # Stopped after its first page, then resumed from the cursor.
    first = await _pages(step, limit=1)
    assert first is not None
    assert await _pages(step, first) is None
    copies = [s for s in client.statements if s.startswith("INSERT INTO loom.shared_rebuild")]
    assert len(copies) == PARTITIONS // 100
    assert _count(client, "shared_versions") == history  # the copy writes no history
    assert step.clear is not None
    await step.clear()
    partition_key, views = _layout(client)
    assert partition_key == "" and "shared_versions_mv" in views
    # Every key at its last version, tombstones with their rows.
    assert _final(client) == before and len(before) == PARTITIONS
    tables = client.client.query(
        "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"
    ).result_rows
    assert [t[0] for t in tables] == sorted(TABLES)
    # The history's view reads the new table.
    client.client.insert(
        f"{settings.ch_database}.shared",
        [["o", "ns9999", "k", "after", 1]],
        column_names=["org", "namespace", "memory_key", "value", "version"],
    )
    assert _count(client, "shared_versions") == history + 1


async def test_a_run_stopped_after_its_exchange_only_drops_the_twin(client: _Client) -> None:
    _seed(client)
    before = _final(client)
    await pg_shared.unpartition_start(client)
    after = None
    while (after := await pg_shared.unpartition_page(after, ch=client)) is not None:
        pass
    await client.execute("EXCHANGE TABLES loom.shared AND loom.shared_rebuild")
    client.statements.clear()
    step = shared_boot.unpartition_step(client, Unfinished())
    assert await _pages(step) is None
    assert step.clear is not None
    await step.clear()
    assert _final(client) == before and _layout(client)[0] == ""
    assert not any(s.startswith(("INSERT", "EXCHANGE")) for s in client.statements)
    names = client.client.query(
        "SELECT name FROM system.tables WHERE database = currentDatabase()"
    ).result_rows
    assert "shared_rebuild" not in {n[0] for n in names}


async def test_an_unpartitioned_table_is_left_as_it_is(client: _Client) -> None:
    await pg_shared.unpartition(client)
    _seed(client)
    before = _final(client)
    client.statements.clear()
    step = shared_boot.unpartition_step(client, Unfinished())
    assert await _pages(step) is None
    assert step.clear is not None
    await step.clear()
    assert _final(client) == before
    reads = [re.sub(r"\s+", " ", s) for s in client.statements]
    assert all(s.startswith(("SELECT", "DROP TABLE IF EXISTS loom.shared_rebuild")) for s in reads)
    assert not any("INSERT" in s or "EXCHANGE" in s for s in reads)
