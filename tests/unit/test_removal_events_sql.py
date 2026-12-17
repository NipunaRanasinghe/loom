"""The removal-events statement on clickhouse-local over `loom.audit_log`: each address's
newest delete or move that counts for its tombstone, a move counted only by its own row,
written where the documents went, which names where they went."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.knowledge.store import deletions
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")


def _row(ts: str, event_type: str, namespace: str, subject: dict[str, Any], actor: str) -> str:
    return (
        "INSERT INTO loom.audit_log (ts, event_type, org, namespace, actor, subject) VALUES "
        f"('{ts}', '{event_type}', 'acme', '{namespace}', '{actor}', '{json.dumps(subject)}')"
    )


_ROWS = [
    ddl("audit_log"),
    _row("2030-01-01 00:00:00", "knowledge.delete", "team", {"source_uri": "d.md"}, "human:ana"),
    # The move's own row, where the documents went: only the one that moved.
    _row(
        "2030-01-01 00:01:00",
        "knowledge.move",
        "col-q3",
        {"from_namespace": "team", "source_uris": ["m.md"]},
        "human:bo",
    ),
    # The transport's row in the source: every document the call asked for.
    _row(
        "2030-01-01 00:01:01",
        "knowledge.move",
        "team",
        {"namespace": "team", "to_namespace": "col-q3", "source_uris": ["m.md", "d.md"]},
        "human:bo",
    ),
    # A move into the namespace.
    _row(
        "2030-01-01 00:02:00",
        "knowledge.move",
        "team",
        {"from_namespace": "other", "source_uris": ["in.md"]},
        "human:bo",
    ),
    # A delete call from a list read before the move: it found the document gone.
    _row("2030-01-01 00:05:00", "knowledge.delete", "team", {"source_uri": "m.md"}, "human:cy"),
]
_T = datetime(2030, 1, 1, tzinfo=UTC)
_MOVED = ("knowledge.move", "human:bo", "col-q3")


def _events(deleted_at: dict[str, datetime]) -> dict[str, tuple[str, str, str]]:
    rows = asyncio.run(deletions.removal_events("acme", "team", deleted_at, ch=LocalCH(*_ROWS)))
    return {r["source_uri"]: (r["event_type"], r["actor"], r["moved_to"]) for r in rows}


def test_a_move_counts_only_by_its_own_row_and_names_where_it_went() -> None:
    """Fails when the transport's row in the source counts as a move: it names every
    document the call asked for, so a document a person deleted reads as moved, and
    `knowledge.restore` refuses it."""
    minute = timedelta(minutes=1)
    assert _events({"d.md": _T, "in.md": _T + 2 * minute, "m.md": _T + minute}) == {
        "d.md": ("knowledge.delete", "human:ana", ""),
        "m.md": _MOVED,
    }


def test_a_later_delete_call_leaves_a_moved_document_moved() -> None:
    """Fails when a delete call that found the document already gone counts: its row is
    newer than the move's, so `knowledge.restore` brings the document back beside the
    moved copy. A move's own row, written once all its documents moved, counts however
    long after the tombstone it lands."""
    assert _events({"m.md": _T + timedelta(minutes=1)}) == {"m.md": _MOVED}
    assert _events({"m.md": _T - timedelta(minutes=3)}) == {"m.md": _MOVED}


def test_a_row_outside_its_tombstones_window_is_not_read() -> None:
    # From before the tombstone: an earlier deletion a restore undid.
    assert _events({"d.md": _T + timedelta(seconds=90), "m.md": _T + timedelta(minutes=1)}) == {
        "m.md": _MOVED
    }
    # A delete's row long after the tombstone: a call that found the document gone.
    assert _events({"d.md": _T - timedelta(minutes=2)}) == {}
