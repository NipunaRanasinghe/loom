"""The similarity calibrations. loom.embedder_calibration is the cluster-wide one, one row
per embedding space, so every replica serves the same gates. `embedder_model` holds the
space's key (`embedder_calibration.shared_key`: the model and the space's fingerprint).
loom.namespace_calibration_result holds a namespace's own.

`thresholds_json` is the CalibrationResult as JSON: a reader takes the fields it knows and
defaults the rest, so builds N-1 and N read each other's rows.

Under the Postgres authority the rows are Postgres's (`pg_calibration`), and no function
here sends a ClickHouse statement."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from server.core import pg
from server.core.repo_base import _CHClient, _default_client
from server.memory.store import pg_calibration

TABLE = "loom.embedder_calibration"
NAMESPACE_TABLE = "loom.namespace_calibration_result"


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
    """Write the space's committed row (embedder_model, thresholds_json, calibration_hash,
    calibrated_by, version): a version row in ClickHouse, or under the Postgres authority an
    upsert stamped with calibrated_at that leaves a higher stored version alone."""
    if pg.enabled():
        await pg_calibration.upsert_embedder({**row, "calibrated_at": datetime.now(UTC)})
        return
    ch = ch or _default_client()
    await ch.insert(TABLE, [row], settings={"async_insert": 0, "wait_for_async_insert": 1})


async def fetch_namespace_calibration(org: str, namespace: str) -> dict[str, Any] | None:
    """The namespace's newest row, or None. Raises on a failed read."""
    if pg.enabled():
        return await pg_calibration.namespace_row(org, namespace)
    return await _default_client().query_one(
        """
        SELECT
            embedder_model,
            similar_p10, similar_p25, similar_p50, similar_p75,
            distractor_p50, distractor_p90,
            noise_floor, rerank_skip_above, hyde_fallback_threshold,
            query_rewrite_threshold, abstain_threshold,
            conflict_threshold, duplicate_threshold,
            similar_pairs_n, distractor_pairs_n,
            rule_paraphrase_p10, rule_distractor_p90, instruction_close_threshold
        FROM loom.namespace_calibration_result FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
        LIMIT 1
        """,
        params={"org": org, "ns": namespace},
    )


async def fetch_namespace_model(org: str, namespace: str) -> str | None:
    """`embedder_model` as the namespace's newest row stores it, or None without a row.
    Raises on a failed read."""
    if pg.enabled():
        return await pg_calibration.namespace_model(org, namespace)
    row = await _default_client().query_one(
        """
        SELECT embedder_model
        FROM loom.namespace_calibration_result FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
        LIMIT 1
        """,
        params={"org": org, "ns": namespace},
    )
    return str(row["embedder_model"]) if row is not None else None


async def write_namespace_calibration(row: dict[str, Any]) -> None:
    """Write a namespace's row (`embedder_calibration.namespace_calibration_row`): a version
    row through the client's attributed, retried insert, or under the Postgres authority an
    upsert that leaves a higher stored version alone."""
    if pg.enabled():
        await pg_calibration.upsert_namespace(row)
        return
    await _default_client().insert(NAMESPACE_TABLE, [row])
