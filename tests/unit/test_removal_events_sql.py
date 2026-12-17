"""The removal-events statement on clickhouse-local over `loom.audit_log`: each address's
newest delete or move since a bound, a move counted only by its own row, written where the
documents went, which names where they went."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server.knowledge.store import deletions
from tests.unit import clickhouse_local
from tests.unit.clickhouse_local import CLICKHOUSE, ddl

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
]


def _events(since: datetime) -> dict[str, tuple[str, str, str]]:
    rows = clickhouse_local.run(
        _ROWS,
        deletions._REMOVAL_EVENTS,
        {"org": "acme", "ns": "team", "since": since, "uris": ["d.md", "in.md", "m.md"], "lim": 3},
    )
    return {r["source_uri"]: (r["event_type"], r["actor"], r["moved_to"]) for r in rows}


def test_a_move_counts_only_by_its_own_row_and_names_where_it_went() -> None:
    """Fails when the transport's row in the source counts as a move: it names every
    document the call asked for, so a document a person deleted reads as moved, and
    `knowledge.restore` refuses it."""
    assert _events(datetime(2029, 12, 31, tzinfo=UTC)) == {
        "d.md": ("knowledge.delete", "human:ana", ""),
        "m.md": ("knowledge.move", "human:bo", "col-q3"),
    }


def test_a_row_before_the_bound_is_not_read() -> None:
    assert _events(datetime(2030, 1, 1, 0, 0, 30, tzinfo=UTC)) == {
        "m.md": ("knowledge.move", "human:bo", "col-q3")
    }
