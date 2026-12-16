"""Coverage watches under the Postgres authority (`server/code/store/pg_coverage_watches.py`):
the first boot's step copies the undelivered ClickHouse watches of the last 30 days a page
at a time, leaves out an unfinished erasure's scope and what Postgres cannot store, then
empties the table; the org deletion and the classifications reach the Postgres table,
and the code index's purge leaves it to the Postgres step `pg_cell_jobs.delete`. The
ClickHouse authority keeps its statements."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pytest

from server import boot
from server.code.app import watches_boot
from server.code.store import coverage_watches, pg_coverage_watches
from server.core import authority_copy, pg
from server.erasure.app import saga_steps
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import org_scope, steps_memory, steps_pg
from server.workers import registry
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

STEP = "queue_carried:code_coverage_watches"


def _watch(i: int, **fields: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "code-a",
        "commit_sha": f"{i:040x}",
        "inbox": "bot",
        "created_by": "user:alice",
        "created_at": datetime(2026, 1, 1),
        **fields,
    }


def test_the_step_copies_the_undelivered_watches_page_by_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A full page names its last key and the next page starts past it; a short page is
    the last. A watch in an unfinished erasure's scope, or one Postgres cannot store, is
    left out; the clear empties the ClickHouse table. The step asks ClickHouse only for
    the watches made in the last 30 days."""
    rows = [
        _watch(1),
        _watch(2, namespace="code-erased"),
        _watch(3, created_by="x\x00y"),
        _watch(4, org="gone"),
        _watch(5),
    ]
    reads: list[Any] = []
    sinces: list[datetime] = []

    async def undelivered(after: Any, limit: int, *, since: datetime, **_: Any) -> list[Any]:
        reads.append(after)
        sinces.append(since)
        start = 0 if after is None else [r["commit_sha"] for r in rows].index(after[2]) + 1
        return rows[start : start + limit]

    copied: list[dict[str, Any]] = []

    async def copy(conn: Any, page: list[dict[str, Any]]) -> int:
        copied.extend(page)
        return len(page)

    cleared: list[bool] = []

    async def clear(**_: Any) -> None:
        cleared.append(True)

    monkeypatch.setattr(watches_boot, "_PAGE", 3)
    monkeypatch.setattr(coverage_watches, "undelivered_watches", undelivered)
    monkeypatch.setattr(coverage_watches, "clear_watches", clear)
    monkeypatch.setattr(pg_coverage_watches, "copy", copy)
    left_out = Unfinished(orgs=frozenset({"gone"}), namespaces=frozenset({("o", "code-erased")}))
    step = watches_boot.mode_step(object(), left_out)

    async def walk() -> None:
        after = None
        while True:
            page = await step.page(after)
            assert page.insert is not None
            await page.insert(object())
            if page.last is None:
                break
            after = page.last
        assert step.clear is not None
        await step.clear()

    before = datetime.now(UTC).replace(tzinfo=None)
    asyncio.run(walk())
    assert reads == [None, ("o", "code-a", rows[2]["commit_sha"], "bot")]
    assert [r["commit_sha"] for r in copied] == [rows[0]["commit_sha"], rows[4]["commit_sha"]]
    assert cleared == [True]
    assert sinces[0] == sinces[1]
    assert timedelta(days=29) < before - sinces[0] < timedelta(days=31)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_step_reads_only_live_undelivered_watches_and_its_clear_empties_the_table() -> None:
    """Each watch's newest version decides: a delivered, an unwatched or an old watch is
    not read."""

    def insert(i: int, ns: str, delivered: str, deleted: int, version: int, made: str) -> str:
        return (
            "INSERT INTO loom.code_coverage_watches (org, namespace, commit_sha, inbox,"
            " created_by, created_at, delivered_at, is_deleted, version) VALUES"
            f" ('o', '{ns}', '{i:040x}', 'bot', 'user:a', now() {made}, {delivered},"
            f" {deleted}, {version})"
        )

    with TemporaryDirectory(prefix="loom-watches-") as path:

        class _CH:
            async def query_all(self, sql: str, params: Any = None, **_: Any) -> Any:
                return run([], sql, params, path=Path(path))

            async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
                run(
                    [sql.replace("mutations_sync = 0", "mutations_sync = 2")],
                    "SELECT 1",
                    path=Path(path),
                )

        recent = "- INTERVAL 1 DAY"
        run(
            [
                ddl("code_coverage_watches"),
                insert(1, "a", "NULL", 0, 1, recent),
                insert(2, "a", "NULL", 0, 1, recent),
                insert(2, "a", "now()", 0, 2, recent),  # delivered since
                insert(3, "a", "NULL", 0, 1, recent),
                insert(3, "a", "NULL", 1, 2, recent),  # unwatched since
                insert(4, "a", "NULL", 0, 1, "- INTERVAL 40 DAY"),  # past the deadline
                insert(5, "a", "NULL", 0, 1, recent),
                insert(6, "b", "NULL", 0, 1, recent),
            ],
            "SELECT 1",
            path=Path(path),
        )
        ch = _CH()
        since = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=30)
        first = asyncio.run(coverage_watches.undelivered_watches(None, 2, since=since, ch=ch))
        assert [(r["namespace"], r["commit_sha"]) for r in first] == [
            ("a", f"{1:040x}"),
            ("a", f"{5:040x}"),
        ]
        after = [str(first[-1][c]) for c in pg_coverage_watches.KEY]
        rest = asyncio.run(coverage_watches.undelivered_watches(after, 2, since=since, ch=ch))
        assert [(r["namespace"], r["commit_sha"]) for r in rest] == [("b", f"{6:040x}")]
        assert rest[0]["created_by"] == "user:a"
        asyncio.run(coverage_watches.clear_watches(ch=ch))
        left = run([], "SELECT count() AS n FROM loom.code_coverage_watches", path=Path(path))
        assert left == [{"n": 0}]


def test_the_boot_names_the_watches_step(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []

    def mode_step(ch: Any, left_out: Unfinished) -> Any:
        seen.append((ch, left_out))
        return "step"

    monkeypatch.setattr(watches_boot, "mode_step", mode_step)
    ch, left_out = object(), Unfinished()
    assert boot.MODE_STEPS[STEP](ch, left_out) == "step"
    assert seen == [(ch, left_out)]


def test_the_erasure_org_deletion_and_mover_reach_postgres_watches() -> None:
    assert "loom.code_coverage_watches" in steps_pg.PG_NO_MEMORY_CONTENT
    assert "pg:loom.code_coverage_watches" not in steps_pg.PG_CENSUS
    assert authority_copy.TABLE_CLASSES["code_coverage_watches"] == "empty by design"
    assert any(b.table == "loom.code_coverage_watches" for b in org_scope.PG_ORG_BATCHES)
    picks = registry.ORG_PICKS["code_coverage_notify"]
    assert "server.code.store.pg_coverage_watches.pending" in picks.reads


def test_the_code_index_purge_sends_no_postgres_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A ClickHouse step: the namespace's watches are the Postgres step's to delete."""

    async def purge(org: str, namespace: Any, **_: Any) -> int:
        return 7

    async def postgres(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("a Postgres statement in code_index.purge")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(steps_memory, "purge_code_index_by_namespace", purge)
    for name in ("fetch", "fetchval", "fetchrow", "execute"):
        monkeypatch.setattr(pg, name, postgres)

    assert asyncio.run(saga_steps._step_purge_code_index_by_ns("o", ["code-a"])) == 7
