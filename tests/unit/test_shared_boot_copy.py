"""The first Postgres-mode boot's `shared_copy` step (server/memory/app/shared_boot.py):
which loom.shared rows become heads and what each head holds. The copy's statements run
against Postgres in tests/integration/test_shared_heads_pg.py; the rebuild of loom.shared
against ClickHouse in tests/integration/test_shared_unpartition.py."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pytest

from server.core import boot_copies
from server.core.hashing import served_row_value, sha256_value
from server.erasure.domain.scopes import Unfinished
from server.memory.app import shared_boot
from server.memory.store import pg_shared
from server.memory.store.shared import SHARED_PERSISTED_COLS

WHEN = datetime(2026, 1, 1)


def _row(key: str = "k", *, user: str = "alice", **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(SHARED_PERSISTED_COLS, "")
    row.update(
        org="o",
        namespace="ns",
        memory_key=key,
        value=f"the value of {key}",
        memory_type="fact",
        confidence=0.9,
        promoted_from=[f"o/ns/agent/{user}/-/{key}"],
        promoted_from_candidate_id=None,
        promoted_at=WHEN,
        reversible_until=None,
        superseded_by=None,
        tombstoned_at=None,
        version=7,
    )
    row.update(over)
    return row


class _CH:
    """loom.shared's layout: partitioned by (org, namespace) or by nothing."""

    def __init__(self, partition_key: str = "(org, namespace)") -> None:
        self.partition_key = partition_key

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any]:
        assert "system.tables" in sql
        return {"partition_key": self.partition_key}


class _Copy:
    """A step's pages over a loom.shared that holds `rows`, read in one page."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, rows: Sequence[dict[str, Any]]) -> None:
        self.rows = list(rows)
        self.walks: list[tuple[Any, ...]] = []
        self.copied: list[dict[str, Any]] = []
        self.summaries: dict[tuple[str, str], set[str]] = {}
        self.pg_summaries: dict[tuple[str, str], set[str]] = {}

        async def walk(ch: Any, table: str, key: Any, columns: Any, after: Any, **kw: Any) -> Any:
            self.walks.append((table, tuple(key), after, kw))
            return self.rows, None

        async def copy(_conn: Any, heads: Sequence[dict[str, Any]]) -> int:
            self.copied.extend(heads)
            return len(heads)

        async def pg_entries(org: str, user: str) -> set[str]:
            return self.pg_summaries.get((org, user), set())

        monkeypatch.setattr(boot_copies, "walk", walk)
        monkeypatch.setattr(pg_shared, "copy", copy)
        monkeypatch.setattr(pg_shared, "summary_entries", pg_entries)

    async def ch_entries(self, org: str, user: str) -> set[str]:
        return self.summaries.get((org, user), set())

    async def run(self, unfinished: Unfinished | None = None, ch: Any = None) -> list[str]:
        step = shared_boot.copy_step(ch or _CH(), unfinished or Unfinished(), self.ch_entries)
        assert step.clear is None  # loom.shared stays: it is the heads' projection
        page = await step.page(None)
        assert page.last is None and page.insert is not None
        await page.insert(object())
        return [h["memory_key"] for h in self.copied]


async def test_a_live_row_becomes_a_head_of_its_row_version_and_served_hash(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row()
    copy = _Copy(monkeypatch, [row])
    assert await copy.run() == ["k"]
    (head,) = copy.copied
    assert (head["org"], head["namespace"], head["version"]) == ("o", "ns", 7)
    assert head["content_sha256"] == sha256_value(served_row_value(row))
    assert head["row"] == row
    # Every row, live or tombstoned, in the partitions an older cell created.
    (walk,) = copy.walks
    assert walk[:3] == ("loom.shared", ("org", "namespace", "memory_key"), None)
    assert walk[3] == {"partition": ("org", "namespace")}


async def test_an_unpartitioned_table_is_walked_without_partitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    copy = _Copy(monkeypatch, [_row()])
    await copy.run(ch=_CH(partition_key=""))
    assert copy.walks[0][3] == {"partition": ()}


async def test_a_tombstone_keeps_its_sources_and_version_but_no_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _row(tombstoned_at=WHEN, version=12)
    copy = _Copy(monkeypatch, [row])
    await copy.run()
    (head,) = copy.copied
    assert head["version"] == 12 and head["content_sha256"] == ""
    assert head["row"]["value"] == "" and head["row"]["tombstoned_at"] == WHEN
    # A user erasure finds it by its sources.
    assert head["row"]["promoted_from"] == row["promoted_from"]


async def test_a_text_postgres_cannot_store_is_copied_mended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    copy = _Copy(monkeypatch, [_row(value="a\x00b", rationale="r\x00")])
    await copy.run()
    (head,) = copy.copied
    assert head["row"]["value"] == "a�b" and head["row"]["rationale"] == "r�"
    assert head["content_sha256"] == sha256_value("a�b")


async def test_a_row_whose_key_or_source_postgres_cannot_store_is_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [_row("bad\x00key"), _row("k", promoted_from=["o/ns/agent/al\x00ice/-/k"]), _row("z")]
    copy = _Copy(monkeypatch, rows)
    assert await copy.run() == ["z"]


async def test_the_scopes_of_unfinished_erasures_are_left_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _row("of-bob", user="bob"),
        _row("of-ns2", namespace="ns2"),
        _row("of-org2", org="o2"),
        _row("bobs-summary", user="carol"),
        _row("pg-summary", user="dave"),
        _row("kept", user="alice"),
        _row("bob-elsewhere", user="bob", org="o3"),
    ]
    copy = _Copy(monkeypatch, rows)
    copy.summaries[("o", "bob")] = {"o/ns/agent/carol/-/bobs-summary"}
    copy.pg_summaries[("o", "bob")] = {"o/ns/agent/dave/-/pg-summary"}
    unfinished = Unfinished(
        orgs=frozenset(),
        namespaces=frozenset({("o", "ns2")}),
        users=frozenset({("o", "bob")}),
    )
    assert await copy.run(unfinished) == ["of-org2", "kept", "bob-elsewhere"]


async def test_an_unreadable_erasure_scope_refuses_the_copy_before_its_first_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    copy = _Copy(monkeypatch, [_row()])
    with pytest.raises(RuntimeError, match="shared_copy"):
        await copy.run(Unfinished(orgs=frozenset({"o"})))
    assert copy.walks == [] and copy.copied == []


def test_the_steps_run_after_the_other_copies_and_the_copy_before_the_rebuild() -> None:
    from server import boot

    steps = list(boot.MODE_STEPS)
    assert steps[-2:] == [shared_boot.COPY, shared_boot.UNPARTITION]
