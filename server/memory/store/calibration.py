"""loom.embedder_calibration: the cluster-wide similarity calibration, one row
per embedding space, so every replica serves the same gates. `embedder_model`
holds the space's key (`embedder_calibration.shared_key`: the model and the
space's fingerprint).

`thresholds_json` is the CalibrationResult as JSON: a reader takes the fields
it knows and defaults the rest, so builds N-1 and N read each other's rows.

Under the Postgres authority the row is Postgres's (`pg_calibration`), and neither
function sends a ClickHouse statement."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.memory.store import pg_calibration

TABLE = "loom.embedder_calibration"


async def fetch_global_calibration(
    key: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The newest row for the space `key`, or None. Raises on a failed read
    (the table missing included): the caller decides what that means."""
    if pg.enabled():
        return await pg_calibration.embedder_row(key)
    ch = ch or _default_client()
    return await ch.query_one(
        """
        SELECT thresholds_json, calibration_hash, calibrated_by, calibrated_at, version
        FROM loom.embedder_calibration FINAL
        WHERE embedder_model = {m:String}
        LIMIT 1
        """,
        params={"m": key},
    )


async def write_global_calibration(row: dict[str, Any], *, ch: _CHClient | None = None) -> None:
    """Insert one committed version row (embedder_model, thresholds_json,
    calibration_hash, calibrated_by, version)."""
    if pg.enabled():
        await pg_calibration.upsert_embedder({**row, "calibrated_at": datetime.now(UTC)})
        return
    ch = ch or _default_client()
    await ch.insert(TABLE, [row], settings={"async_insert": 0, "wait_for_async_insert": 1})
