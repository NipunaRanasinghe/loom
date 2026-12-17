"""`operator_edges.live_between` as real SQL on clickhouse-local over the migration's
table: of a hub key's many live edges it answers exactly the triples asked, whatever the
key ranges hold, and an edge whose newest row is a tombstone is not live."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from server.memory.store import operator_edges
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

# Mid-month: an edge's versions share its partition, which FINAL merges within.
NOW = datetime(2026, 6, 15, 12)


@pytest.fixture
def local(tmp_path: Path) -> KeptCH:
    return KeptCH(tmp_path, ddl("operator_edges"))


def edge(from_key: str, to_key: str, relation: str = "depends_on", **over: Any) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "team",
        "from_key": from_key,
        "to_key": to_key,
        "relation": relation,
        "label": "",
        "explanation": "",
        "evidence": [],
        "confidence": 1.0,
        "weight": 1.0,
        "author": "ana@example.test",
        "run_id": "-",
        "created_at": NOW,
        "tombstoned_at": None,
        "declared_at": NOW,
    } | over


async def test_live_between_finds_a_triple_among_many_edges(local: KeptCH) -> None:
    # A hub with 300 live edges out and in, in the key ranges of the triples asked.
    rows = [edge("hub", f"t{n:03d}") for n in range(150)]
    rows += [edge(f"f{n:03d}", "hub", "supports") for n in range(150)]
    # Edges of another namespace and another relation at the asked keys.
    rows += [edge("hub", "t042", namespace="other"), edge("hub", "t042", "derived_from")]
    await local.insert("loom.operator_edges", rows)
    asked = [
        ("hub", "t042", "depends_on"),
        ("f007", "hub", "supports"),
        ("hub", "t007", "supports"),  # no such edge: its keys are each in a live one
        ("hub", "f007", "depends_on"),
    ]
    got = await operator_edges.live_between("o", "team", asked, ch=local)
    assert sorted((r["from_key"], r["to_key"], r["relation"]) for r in got) == [
        ("f007", "hub", "supports"),
        ("hub", "t042", "depends_on"),
    ]
    # Asking for none runs no statement.
    assert await operator_edges.live_between("o", "team", [], ch=None) == []


async def test_live_between_skips_a_tombstoned_edge(local: KeptCH) -> None:
    await local.insert(
        "loom.operator_edges",
        [
            edge("a", "b"),
            edge("a", "c", created_at=NOW - timedelta(minutes=1)),
            edge("a", "c", created_at=NOW, tombstoned_at=NOW),
            # Removed, then linked again: live.
            edge("a", "d", created_at=NOW - timedelta(minutes=2), tombstoned_at=NOW),
            edge("a", "d", created_at=NOW),
        ],
    )
    asked = [("a", "b", "depends_on"), ("a", "c", "depends_on"), ("a", "d", "depends_on")]
    got = await operator_edges.live_between("o", "team", asked, ch=local)
    assert sorted(r["to_key"] for r in got) == ["b", "d"]
