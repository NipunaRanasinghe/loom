"""The similarity calibrations under the Postgres authority: `loom.namespace_calibration`, a
namespace's thresholds, and `loom.embedder_calibration`, the cluster's, one row per
embedding space (schemas/pg_migrations/061_calibration.sql). ClickHouse holds none of these
writes.

A write replaces the stored row unless the stored version is higher, the rule of
ReplacingMergeTree(version), whose later insert wins a tie. A read is one statement by
primary key. Neither table holds memory content and no erasure deletes a row, so a write
takes no refusal lock; an org's deletion deletes its namespaces' rows.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from server.core import pg
from server.core.datetimes import as_aware_utc
from server.core.errors import ValidationError

THRESHOLDS = (
    "similar_p10",
    "similar_p25",
    "similar_p50",
    "similar_p75",
    "distractor_p50",
    "distractor_p90",
    "noise_floor",
    "rerank_skip_above",
    "hyde_fallback_threshold",
    "query_rewrite_threshold",
    "abstain_threshold",
    "conflict_threshold",
    "duplicate_threshold",
    "rule_paraphrase_p10",
    "rule_distractor_p90",
    "instruction_close_threshold",
)

# Each table's columns with their Postgres types, its key first.
NAMESPACE_KEY = ("org", "namespace")
NAMESPACE: Mapping[str, str] = {
    "org": "text",
    "namespace": "text",
    "embedder_model": "text",
    **dict.fromkeys(THRESHOLDS, "real"),
    "similar_pairs_n": "integer",
    "distractor_pairs_n": "integer",
    "calibrated_at": "timestamptz",
    "version": "bigint",
}
EMBEDDER_KEY = ("embedder_model",)
EMBEDDER: Mapping[str, str] = {
    "embedder_model": "text",
    "thresholds_json": "text",
    "calibration_hash": "text",
    "calibrated_by": "text",
    "calibrated_at": "timestamptz",
    "version": "bigint",
}


def _names(columns: Mapping[str, str]) -> str:
    return ", ".join(columns)


def _unnest(columns: Mapping[str, str]) -> str:
    arrays = ", ".join(f"${i}::{t}[]" for i, t in enumerate(columns.values(), 1))
    return f"SELECT * FROM unnest({arrays})"


def _replaced(columns: Mapping[str, str], key: Sequence[str]) -> str:
    """Every column but the key replaced, unless the stored version is higher."""
    kept = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key)
    return f"{kept} WHERE EXCLUDED.version >= stored.version"


UPSERT_NAMESPACE = (
    f"INSERT INTO loom.namespace_calibration AS stored ({_names(NAMESPACE)}) "
    f"{_unnest(NAMESPACE)} ON CONFLICT (org, namespace) "
    f"DO UPDATE SET {_replaced(NAMESPACE, NAMESPACE_KEY)}"
)
UPSERT_EMBEDDER = (
    f"INSERT INTO loom.embedder_calibration AS stored ({_names(EMBEDDER)}) "
    f"{_unnest(EMBEDDER)} ON CONFLICT (embedder_model) "
    f"DO UPDATE SET {_replaced(EMBEDDER, EMBEDDER_KEY)}"
)
READ_NAMESPACE = (
    f"SELECT {_names(NAMESPACE)} FROM loom.namespace_calibration WHERE org = $1 AND namespace = $2"
)
READ_NAMESPACE_MODEL = (
    "SELECT embedder_model FROM loom.namespace_calibration WHERE org = $1 AND namespace = $2"
)
READ_EMBEDDER = (
    "SELECT thresholds_json, calibration_hash, calibrated_by, calibrated_at, version "
    "FROM loom.embedder_calibration WHERE embedder_model = $1"
)


def _arrays(rows: Sequence[Mapping[str, Any]], columns: Mapping[str, str]) -> list[list[Any]]:
    """The rows as the arrays `_unnest` reads, a ClickHouse DateTime (naive UTC) made aware."""
    return [
        [as_aware_utc(r[c]) if t == "timestamptz" else r[c] for r in rows]
        for c, t in columns.items()
    ]


def _refuse_unstorable(key: Sequence[str], texts: Sequence[str]) -> None:
    if pg.unstorable_key(key) or pg.unstorable(texts):
        raise ValidationError(
            "the calibration holds a NUL character or a lone surrogate, or a namespace or "
            "embedder model longer than Postgres can index"
        )


async def upsert_namespace(row: Mapping[str, Any]) -> None:
    """Write a namespace's calibration row (`embedder_calibration.namespace_calibration_row`)."""
    _refuse_unstorable([str(row[c]) for c in NAMESPACE_KEY], [str(row["embedder_model"])])
    await pg.execute(UPSERT_NAMESPACE, *_arrays([row], NAMESPACE))


async def namespace_row(org: str, namespace: str) -> dict[str, Any] | None:
    """The namespace's calibration row, or None."""
    if pg.unstorable_key([org, namespace]):
        return None  # no row holds what Postgres cannot store
    row = await pg.fetchrow(READ_NAMESPACE, org, namespace)
    return dict(row) if row is not None else None


async def namespace_model(org: str, namespace: str) -> str | None:
    """`embedder_model` as the namespace's row stores it, or None without a row."""
    if pg.unstorable_key([org, namespace]):
        return None
    row = await pg.fetchrow(READ_NAMESPACE_MODEL, org, namespace)
    return str(row["embedder_model"]) if row is not None else None


async def upsert_embedder(row: Mapping[str, Any]) -> None:
    """Write the calibration of an embedding space (`embedder_model`, `thresholds_json`,
    `calibration_hash`, `calibrated_by`, `calibrated_at`, `version`)."""
    texts = [str(row[c]) for c in ("thresholds_json", "calibration_hash", "calibrated_by")]
    _refuse_unstorable([str(row["embedder_model"])], texts)
    await pg.execute(UPSERT_EMBEDDER, *_arrays([row], EMBEDDER))


async def embedder_row(key: str) -> dict[str, Any] | None:
    """The calibration stored for the embedding space `key`, or None."""
    if pg.unstorable_key([key]):
        return None
    row = await pg.fetchrow(READ_EMBEDDER, key)
    return dict(row) if row is not None else None


async def copy(
    conn: Any, table: str, columns: Mapping[str, str], rows: Sequence[Mapping[str, Any]]
) -> int:
    """Insert copied rows into `table`, whose columns are `columns` (`NAMESPACE` or
    `EMBEDDER`), each kept as it is if its key is already stored; the rows inserted. Every
    key and text is storable."""
    if not rows:
        return 0
    status = await conn.execute(
        f"INSERT INTO {table} ({_names(columns)}) {_unnest(columns)} ON CONFLICT DO NOTHING",
        *_arrays(rows, columns),
    )
    return int(status.split()[-1])
