"""The similarity calibrations under the Postgres authority, against Postgres, on a database
of the test's own (LOOM_PG_DSN): a namespace's row and the cluster's read back field by
field with no ClickHouse statement, a write of a lower version changes nothing, and the boot
copies insert each row once, a page run again included
(server/memory/store/pg_calibration.py, server/memory/app/embedder_calibration.py,
server/memory/app/calibration_boot.py)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import asdict, replace
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import unfinished
from server.memory.app import calibration_boot
from server.memory.app import embedder_calibration as ec
from server.memory.store import calibration, pg_calibration
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

AT = datetime(2026, 1, 2, 3, 4, 5)
MODEL = "stub-embedder-1"


class NoClickHouse:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a Postgres-mode calibration call used ClickHouse ({name})")


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr("server.core.ch.get_client", NoClickHouse)
        monkeypatch.setattr("server.memory.store.calibration._default_client", NoClickHouse)
        monkeypatch.setattr(ec, "_served_model", lambda: MODEL)
        monkeypatch.setattr(settings, "adaptive_thresholds", True)
        ec.clear_ns_overrides()
        try:
            yield target
        finally:
            ec.clear_ns_overrides()
            await pg.close_pool()


def _calibration(gate: float = 0.5) -> ec.CalibrationResult:
    """A calibration whose gates a Postgres `real` holds exactly."""
    gates = {name: gate for name in pg_calibration.THRESHOLDS}
    return ec.CalibrationResult(
        similar_pairs_n=12,
        distractor_pairs_n=9,
        embedder_model=MODEL,
        is_fake=False,
        **gates,
    )


async def _stored(table: str) -> list[dict[str, Any]]:
    return [dict(r) for r in await pg.fetch(f"SELECT * FROM {table}")]


async def _served_noise_floor() -> float:
    served = await ec.get_namespace_calibration("o", "n")
    assert served is not None
    return served.noise_floor


async def test_a_namespace_calibration_reads_back_field_by_field(dsn: str) -> None:
    c = replace(_calibration(), noise_floor=0.25, conflict_threshold=0.875)
    row = ec.namespace_calibration_row("o", "n", c)
    await pg_calibration.upsert_namespace(row)
    (stored,) = await _stored("loom.namespace_calibration")
    assert stored == row
    assert stored["embedder_model"] == ec.shared_key(MODEL)
    served = await ec.get_namespace_calibration("o", "n")
    assert served is not None
    assert (served.noise_floor, served.conflict_threshold) == (0.25, 0.875)
    assert (served.similar_pairs_n, served.distractor_pairs_n) == (12, 9)
    assert await ec.get_namespace_calibration_stored_key("o", "n") == ec.shared_key(MODEL)


async def test_a_lower_version_changes_nothing_and_an_equal_one_replaces(dsn: str) -> None:
    row = ec.namespace_calibration_row("o", "n", _calibration(0.5))
    await pg_calibration.upsert_namespace(row)
    await pg_calibration.upsert_namespace(
        {
            **ec.namespace_calibration_row("o", "n", _calibration(0.25)),
            "version": row["version"] - 1,
        }
    )
    (stored,) = await _stored("loom.namespace_calibration")
    assert stored["noise_floor"] == 0.5
    # ReplacingMergeTree(version) keeps the later insert of a tie.
    tie = {**ec.namespace_calibration_row("o", "n", _calibration(0.75)), "version": row["version"]}
    await pg_calibration.upsert_namespace(tie)
    (stored,) = await _stored("loom.namespace_calibration")
    assert stored["noise_floor"] == 0.75
    # A recalibration draws a later version and replaces the row; the search reads it once
    # the write dropped the cache.
    assert await _served_noise_floor() == 0.75
    await ec.persist_namespace_calibration("o", "n", _calibration(0.125))
    assert await _served_noise_floor() == 0.125


async def test_the_shared_calibration_is_published_and_adopted_through_postgres(
    dsn: str,
) -> None:
    c = _calibration(0.375)
    assert await ec.publish_calibration(c)
    (stored,) = await _stored("loom.embedder_calibration")
    assert stored["embedder_model"] == ec.shared_key(MODEL)
    assert json.loads(stored["thresholds_json"]) == asdict(c)
    assert stored["calibration_hash"] == ec.calibration_hash(c)
    assert stored["calibrated_at"].tzinfo is not None and stored["version"] > 0
    read = await calibration.fetch_global_calibration(ec.shared_key(MODEL))
    assert read is not None and read["thresholds_json"] == stored["thresholds_json"]
    # An older version changes nothing.
    older = {**stored, "thresholds_json": "{}", "version": stored["version"] - 1}
    await pg_calibration.upsert_embedder(older)
    (kept,) = await _stored("loom.embedder_calibration")
    assert kept == stored
    old = ec.get_calibration()
    try:
        ec.set_calibration(None)
        await ec.refresh_shared()
        assert ec.get_calibration() == c and ec.calibration_source() == "shared"
    finally:
        ec.set_calibration(old)


def _copied_namespace() -> dict[str, Any]:
    """A namespace row as the boot reads it from ClickHouse."""
    row = ec.namespace_calibration_row("o", "n", _calibration())
    return {**row, "calibrated_at": AT, "version": 7}


def _copied_embedder(**fields: Any) -> dict[str, Any]:
    row = {
        "embedder_model": "m@0",
        "thresholds_json": "{}",
        "calibration_hash": "h",
        "calibrated_by": "replica-1",
        "calibrated_at": AT,
        "version": 7,
    }
    return {**row, **fields}


async def test_the_boot_copies_insert_each_row_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    namespace = _copied_namespace()
    embedder = _copied_embedder(thresholds_json="a\x00b")
    pages = {
        ("loom.namespace_calibration_result", None): (
            [namespace, {**namespace, "namespace": "m"}],
            json.dumps(["o", "m"]),
        ),
        ("loom.namespace_calibration_result", json.dumps(["o", "m"])): (
            [{**namespace, "org": "p"}],
            None,
        ),
        ("loom.embedder_calibration", None): ([embedder], None),
    }

    async def walk(ch: Any, table: str, key: Any, columns: Any, after: Any, **_: Any) -> Any:
        rows, last = pages[(table, after)]
        return [{c: r[c] for c in columns} for r in rows], last

    monkeypatch.setattr(boot_copies, "walk", walk)
    ch = NoClickHouse()
    steps = {
        calibration_boot.NAMESPACES: calibration_boot.namespaces_step(ch, unfinished([])),
        calibration_boot.EMBEDDERS: calibration_boot.embedders_step(ch, unfinished([])),
    }
    copied = [await mode_steps.run_once(name, step) for name, step in steps.items()]
    assert copied == [3, 1]
    stored = await _stored("loom.namespace_calibration")
    assert sorted((r["org"], r["namespace"]) for r in stored) == [
        ("o", "m"),
        ("o", "n"),
        ("p", "n"),
    ]
    assert next(r for r in stored if r["org"] == "p") == {
        **namespace,
        "org": "p",
        "calibrated_at": AT.replace(tzinfo=UTC),
    }
    (shared,) = await _stored("loom.embedder_calibration")
    assert shared == {**embedder, "thresholds_json": "a�b", "calibrated_at": AT.replace(tzinfo=UTC)}
    # Passed: a second boot copies nothing.
    for name, step in steps.items():
        assert await mode_steps.run_once(name, step) == 0


async def test_a_page_copied_again_inserts_nothing_and_keeps_the_stored_row(dsn: str) -> None:
    # A boot stopped after a page's commit and before the pass copies that page again.
    for table, columns, row, again in (
        (
            "loom.namespace_calibration",
            pg_calibration.NAMESPACE,
            _copied_namespace(),
            {**_copied_namespace(), "noise_floor": 0.25, "version": 8},
        ),
        (
            "loom.embedder_calibration",
            pg_calibration.EMBEDDER,
            _copied_embedder(),
            _copied_embedder(thresholds_json='{"noise_floor": 0.25}', version=8),
        ),
    ):
        async with pg.transaction() as conn:
            assert await pg_calibration.copy(conn, table, columns, [row]) == 1
            assert await pg_calibration.copy(conn, table, columns, [row, again]) == 0
        assert await _stored(table) == [{**row, "calibrated_at": AT.replace(tzinfo=UTC)}]
