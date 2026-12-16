"""The one-time steps `namespace_calibration_copy` and `embedder_calibration_copy`
(server/memory/app/calibration_boot.py): each walks its ClickHouse table, which is not
partitioned, copies every row into Postgres, an unfinished erasure's namespace included,
leaves out a row whose key Postgres cannot store, and then truncates the ClickHouse table.
The tables are registered for the census, org deletion, the in-use check and the mover."""

from __future__ import annotations

import asyncio
import json
import re
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.core import authority_copy, boot_copies, mode_steps
from server.core.paths import PG_MIGRATIONS_DIR
from server.erasure.domain.scopes import unfinished
from server.erasure.store import org_scope
from server.erasure.store.steps_pg import PG_CENSUS, PG_IN_USE_TABLES, PG_NO_MEMORY_CONTENT
from server.memory.app import calibration_boot
from server.memory.store import pg_calibration
from tests.unit.test_in_use_coverage import PG_EXEMPT

AT = datetime(2026, 1, 2, 3, 4, 5)


def _namespace(**fields: Any) -> dict[str, Any]:
    row = {
        "org": "o",
        "namespace": "n",
        "embedder_model": "m@0123456789abcdef",
        **{name: 0.5 for name in pg_calibration.THRESHOLDS},
        "similar_pairs_n": 12,
        "distractor_pairs_n": 9,
        "calibrated_at": AT,
        "version": 7,
    }
    return {**row, **fields}


def _embedder(**fields: Any) -> dict[str, Any]:
    row = {
        "embedder_model": "m@0123456789abcdef",
        "thresholds_json": '{"noise_floor": 0.2}',
        "calibration_hash": "h",
        "calibrated_by": "replica-1",
        "calibrated_at": AT,
        "version": 7,
    }
    return {**row, **fields}


class Conn:
    def __init__(self, table: str) -> None:
        self.table = table
        self.inserted: list[dict[str, Any]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        assert sql.startswith(f"INSERT INTO {self.table} (")
        assert sql.endswith("ON CONFLICT DO NOTHING")
        columns = sql.split("(", 1)[1].split(")", 1)[0].split(", ")
        rows = [dict(zip(columns, values, strict=True)) for values in zip(*args, strict=True)]
        self.inserted += rows
        return f"INSERT 0 {len(rows)}"


class ClickHouse:
    def __init__(self) -> None:
        self.statements: list[str] = []

    async def execute(self, sql: str, **_: Any) -> None:
        self.statements.append(sql)


def _page(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    rows: list[dict[str, Any]],
    ledger: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """One page of the step `name` over `rows`: the rows it inserts, and the walk's calls."""
    calls: list[dict[str, Any]] = []

    async def walk(*args: Any, **kwargs: Any) -> tuple[list[dict[str, Any]], str | None]:
        calls.append({"args": args, **kwargs})
        return rows, json.dumps(["last"])

    monkeypatch.setattr(boot_copies, "walk", walk)
    step = boot.MODE_STEPS[name](ClickHouse(), unfinished(ledger))
    target = "loom.namespace_calibration" if name == calibration_boot.NAMESPACES else ""
    conn = Conn(target or "loom.embedder_calibration")

    async def run() -> None:
        page = await step.page('["after"]')
        assert page.insert is not None and page.last == json.dumps(["last"])
        assert await page.insert(conn) == len(conn.inserted)

    asyncio.run(run())
    return conn.inserted, calls


def test_the_namespace_copy_walks_every_row_of_its_unpartitioned_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_namespace(), _namespace(namespace="m", conflict_threshold=0.91)]
    inserted, calls = _page(monkeypatch, calibration_boot.NAMESPACES, rows, [])
    (call,) = calls
    _, table, key, columns, after = call["args"]
    assert table == "loom.namespace_calibration_result" and after == '["after"]'
    assert key == ("org", "namespace") and list(columns) == list(pg_calibration.NAMESPACE)
    # Not partitioned, and no tombstones: the walk reads every row.
    assert "partition" not in call and "live" not in call
    first, second = inserted
    assert first == {**_namespace(), "calibrated_at": AT.replace(tzinfo=UTC)}
    assert (second["namespace"], second["conflict_threshold"]) == ("m", 0.91)


def test_the_embedder_copy_walks_the_rows_by_embedding_space(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inserted, calls = _page(monkeypatch, calibration_boot.EMBEDDERS, [_embedder()], [])
    (call,) = calls
    _, table, key, columns, _after = call["args"]
    assert table == "loom.embedder_calibration" and key == ("embedder_model",)
    assert list(columns) == list(pg_calibration.EMBEDDER)
    assert inserted == [{**_embedder(), "calibrated_at": AT.replace(tzinfo=UTC)}]


def test_an_unfinished_erasure_leaves_nothing_out(monkeypatch: pytest.MonkeyPatch) -> None:
    # No erasure deletes a calibration, so its namespace's row is copied, and a ledger scope
    # no build can read stops neither step.
    ledger = [
        {"org": "o", "scope_type": "namespace_list", "scope_value": '["n"]'},
        {"org": "o", "scope_type": "user_id", "scope_value": "u"},
        {"org": "damaged", "scope_type": "namespace_list", "scope_value": "not json"},
    ]
    inserted, _ = _page(monkeypatch, calibration_boot.NAMESPACES, [_namespace()], ledger)
    assert [(r["org"], r["namespace"]) for r in inserted] == [("o", "n")]
    inserted, _ = _page(monkeypatch, calibration_boot.EMBEDDERS, [_embedder()], ledger)
    assert len(inserted) == 1


def test_a_key_postgres_cannot_store_is_left_out_and_its_text_is_mended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _namespace(namespace="nul\x00name"),
        _namespace(namespace="n" * 2600),
        _namespace(namespace="mended", embedder_model="m\x00"),
    ]
    inserted, _ = _page(monkeypatch, calibration_boot.NAMESPACES, rows, [])
    assert [(r["namespace"], r["embedder_model"]) for r in inserted] == [("mended", "m�")]
    rows = [_embedder(embedder_model="\ud800"), _embedder(calibrated_by="a\x00b")]
    inserted, _ = _page(monkeypatch, calibration_boot.EMBEDDERS, rows, [])
    assert [r["calibrated_by"] for r in inserted] == ["a�b"]


@pytest.mark.parametrize(
    "name,table",
    [
        (calibration_boot.NAMESPACES, "loom.namespace_calibration_result"),
        (calibration_boot.EMBEDDERS, "loom.embedder_calibration"),
    ],
)
def test_each_step_truncates_its_clickhouse_table(name: str, table: str) -> None:
    ch = ClickHouse()
    step = boot.MODE_STEPS[name](ch, unfinished([]))
    assert step.clear is not None
    asyncio.run(step.clear())
    assert ch.statements == [f"TRUNCATE TABLE {table}"]


def test_the_boot_runs_the_calibration_copies_after_the_allowlist_copy() -> None:
    assert list(boot.MODE_STEPS) == [
        "working_memory_copy",
        "conflict_allowlist_copy",
        calibration_boot.NAMESPACES,
        calibration_boot.EMBEDDERS,
    ]
    for name in (calibration_boot.NAMESPACES, calibration_boot.EMBEDDERS):
        assert isinstance(boot.MODE_STEPS[name](object(), unfinished([])), mode_steps.Step)


def test_a_page_run_again_inserts_nothing_twice() -> None:
    class Recorder:
        sql = ""

        async def execute(self, sql: str, *args: Any) -> str:
            self.sql = sql
            return "INSERT 0 0"

    for copy, row in (
        (pg_calibration.copy_namespaces, _namespace()),
        (pg_calibration.copy_embedders, _embedder()),
    ):
        conn = Recorder()
        assert asyncio.run(copy(conn, [row])) == 0
        assert conn.sql.endswith("ON CONFLICT DO NOTHING")


def test_the_tables_are_registered_as_content_free_derived_rows() -> None:
    for table in ("loom.namespace_calibration", "loom.embedder_calibration"):
        assert table in PG_NO_MEMORY_CONTENT and f"pg:{table}" not in PG_CENSUS
        assert authority_copy.TABLE_CLASSES[table.removeprefix("loom.")] == "empty by design"
    # A namespace's row is deleted with its org and holds no namespace in use.
    batches = {b.table: b for b in org_scope.PG_ORG_BATCHES}
    assert batches["loom.namespace_calibration"].keys == (("namespace", "text"),)
    assert "loom.namespace_calibration" in PG_EXEMPT
    assert "loom.namespace_calibration" not in PG_IN_USE_TABLES
    # The cluster's rows have no org: deployment-wide, no org batch and no org trigger,
    # which a cell puts on every table with an org column.
    assert "loom.embedder_calibration" not in batches
    assert "loom.embedder_calibration" not in org_scope.PG_ORG_KEPT
    sql = "\n".join(p.read_text() for p in sorted(PG_MIGRATIONS_DIR.glob("*.sql")))
    body = sql.split("TABLE IF NOT EXISTS loom.embedder_calibration (", 1)[1].split(");")[0]
    assert "embedder_model text" in body and not re.search(r"^\s*org\s", body, re.M)
