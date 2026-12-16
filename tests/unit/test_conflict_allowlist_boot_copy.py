"""The one-time step `heads_copied:conflict_allowlist`: it walks the live pairs of
ClickHouse's loom.conflict_allowlist, which is not partitioned, and copies them into
Postgres, leaves out the pairs of an unfinished namespace erasure and those whose key
Postgres cannot store, refuses to start while the ledger holds a scope it cannot read, and
keeps the ClickHouse rows (server/memory/app/conflict_allowlist_boot.py)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.core import boot_copies, mode_steps
from server.erasure.domain.scopes import unfinished
from server.memory.app import conflict_allowlist_boot
from server.memory.store import pg_conflict_allowlist

AT = datetime(2026, 1, 2, 3, 4, 5)


def _pair(**fields: Any) -> dict[str, Any]:
    row = {
        "org": "o",
        "namespace": "n",
        "memory_key_a": "a",
        "memory_key_b": "b",
        "allowed_at": AT,
        "allowed_by": "user:admin",
        "reason": "both hold",
        "content_sha256_a": "",
        "content_sha256_b": "",
        "confirmed_sha256_a": "",
        "confirmed_sha256_b": "",
    }
    return {**row, **fields}


class Conn:
    def __init__(self) -> None:
        self.inserted: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        assert sql.startswith("INSERT INTO loom.conflict_allowlist (")
        assert sql.endswith("ON CONFLICT DO NOTHING")
        rows = list(zip(*args, strict=True))
        self.inserted += rows
        return f"INSERT 0 {len(rows)}"


def _page(
    monkeypatch: pytest.MonkeyPatch, rows: list[dict[str, Any]], ledger: list[dict[str, Any]]
) -> tuple[list[tuple[Any, ...]], list[dict[str, Any]]]:
    """One page of the step over `rows`: the rows it inserts, and the walk's calls."""
    calls: list[dict[str, Any]] = []

    async def walk(*args: Any, **kwargs: Any) -> tuple[list[dict[str, Any]], str | None]:
        calls.append({"args": args, **kwargs})
        return rows, json.dumps(["o", "n", "a", "b"])

    monkeypatch.setattr(boot_copies, "walk", walk)
    step = conflict_allowlist_boot.mode_step(object(), unfinished(ledger))
    conn = Conn()

    async def run() -> None:
        page = await step.page('["after"]')
        assert page.insert is not None
        assert page.last == json.dumps(["o", "n", "a", "b"])
        assert await page.insert(conn) == len(conn.inserted)

    asyncio.run(run())
    return conn.inserted, calls


def test_the_step_walks_the_live_pairs_of_an_unpartitioned_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hashes = {"content_sha256_a": "1" * 64, "confirmed_sha256_b": "2" * 64}
    inserted, calls = _page(monkeypatch, [_pair(), _pair(memory_key_b="c", **hashes)], [])
    (call,) = calls
    _, table, key, columns, after = call["args"]
    assert table == "loom.conflict_allowlist" and after == '["after"]'
    assert key == ("org", "namespace", "memory_key_a", "memory_key_b")
    assert "tombstoned_at" not in columns
    assert call["live"] == "tombstoned_at IS NULL"
    # Not partitioned: the walk reads no partition list.
    assert "partition" not in call
    first, second = inserted
    assert first == (
        "o", "n", "a", "b", AT.replace(tzinfo=UTC), "user:admin", "both hold", "", "", "", "",
    )  # fmt: skip
    assert second[3] == "c" and second[7] == "1" * 64 and second[10] == "2" * 64


def test_only_an_unfinished_namespace_erasure_leaves_its_pairs_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ledger = [
        {"org": "o", "scope_type": "namespace_list", "scope_value": '["gone"]'},
        # A pair has no user and no session: neither erasure names one.
        {"org": "o", "scope_type": "user_id", "scope_value": "u"},
        {
            "org": "o",
            "scope_type": "session",
            "scope_value": json.dumps({"namespace": "n", "session_id": "s"}),
        },
        # A session scope the ledger cannot read reaches only rows of a session, and a
        # speaker erasure changes documents and decisions alone.
        {"org": "o", "scope_type": "session", "scope_value": "not json"},
        {"org": "o", "scope_type": "speaker", "scope_value": "{}"},
    ]
    rows = [_pair(memory_key_a="kept"), _pair(namespace="gone"), _pair(org="p", namespace="gone")]
    inserted, _ = _page(monkeypatch, rows, ledger)
    assert [(r[0], r[1], r[2]) for r in inserted] == [("o", "n", "kept"), ("p", "gone", "a")]


def test_a_key_postgres_cannot_store_is_left_out_and_its_text_is_mended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _pair(memory_key_a="nul\x00key"),
        _pair(memory_key_a="k" * 1500, memory_key_b="l" * 1500),
        _pair(memory_key_a="mended", reason="a\x00b", allowed_by="\ud800"),
    ]
    inserted, _ = _page(monkeypatch, rows, [])
    assert [(r[2], r[5], r[6]) for r in inserted] == [("mended", "�", "a�b")]


def test_a_scope_the_ledger_cannot_read_stops_the_step_before_any_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def walk(*_: Any, **__: Any) -> Any:
        raise AssertionError("a page was read")

    monkeypatch.setattr(boot_copies, "walk", walk)
    ledger = [{"org": "damaged", "scope_type": "namespace_list", "scope_value": "not json"}]
    with pytest.raises(RuntimeError, match="damaged"):
        conflict_allowlist_boot.mode_step(object(), unfinished(ledger))


def test_the_step_keeps_the_clickhouse_rows() -> None:
    step = conflict_allowlist_boot.mode_step(object(), unfinished([]))
    assert step.clear is None


def test_the_boot_runs_the_step_after_the_working_memory_copy() -> None:
    steps = list(boot.MODE_STEPS)
    assert steps.index("heads_copied:working_memory") < steps.index(conflict_allowlist_boot.STEP)
    step = boot.MODE_STEPS[conflict_allowlist_boot.STEP](object(), unfinished([]))
    assert isinstance(step, mode_steps.Step)


def test_the_copy_statement_keeps_a_stored_pair() -> None:
    # The page's insert may run again after a stop: a stored pair is kept as it is
    # (tests/integration/test_conflict_allowlist_pg.py runs a page twice).
    class Recorder:
        sql = ""

        async def execute(self, sql: str, *args: Any) -> str:
            self.sql = sql
            return "INSERT 0 0"

    conn = Recorder()
    assert asyncio.run(pg_conflict_allowlist.copy(conn, [_pair()])) == 0
    assert conn.sql.endswith("ON CONFLICT DO NOTHING")
