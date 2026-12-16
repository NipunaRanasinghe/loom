"""The one-time step `working_memory_copy` (server/memory/app/working_memory_boot.py): it
walks the live blocks of ClickHouse's loom.working_memory and copies them into Postgres
with their versions, leaves out the blocks of an unfinished user or namespace erasure and
those whose key Postgres cannot store, refuses to start while the ledger holds a namespace
list it cannot read, and keeps the ClickHouse rows."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from typing import Any

import pytest

from server import boot
from server.core import boot_copies, mode_steps, pg
from server.erasure.domain.scopes import unfinished
from server.memory.app import working_memory_boot
from server.memory.store import pg_working_memory

AT = datetime(2026, 1, 2, 3, 4, 5)


def _block(**fields: Any) -> dict[str, Any]:
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "s",
        "run_id": "-",
        "block_key": "notes",
        "content": "text",
        "char_limit": 4096,
        "created_at": AT,
        "updated_at": AT,
        "version": 7,
    }
    return {**row, **fields}


class Conn:
    def __init__(self) -> None:
        self.inserted: list[tuple[Any, ...]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        assert sql.startswith("INSERT INTO loom.working_memory") and "ON CONFLICT DO NOTHING" in sql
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
        return rows, json.dumps(["o", "n", "a", "u", "s", "-", "notes"])

    monkeypatch.setattr(boot_copies, "walk", walk)
    step = working_memory_boot.mode_step(object(), unfinished(ledger))
    conn = Conn()

    async def run() -> None:
        page = await step.page('["after"]')
        assert page.insert is not None
        assert await page.insert(conn) == len(conn.inserted)

    asyncio.run(run())
    return conn.inserted, calls


def test_the_step_walks_the_live_blocks_and_keeps_each_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inserted, calls = _page(monkeypatch, [_block(), _block(block_key="b", version=9)], [])
    (call,) = calls
    ch, table, key, columns, after = call["args"]
    assert table == "loom.working_memory" and after == '["after"]'
    assert key == pg_working_memory.KEY and "tombstoned_at" not in columns
    assert call["live"] == "tombstoned_at IS NULL"
    assert call["partition"] == ("org", "namespace")
    assert [(r[6], r[-1]) for r in inserted] == [("notes", 7), ("b", 9)]
    created = inserted[0][9]
    assert created.tzinfo is not None and created.replace(tzinfo=None) == AT


def test_an_unfinished_user_or_namespace_erasure_leaves_its_blocks_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ledger = [
        {"org": "o", "scope_type": "user_id", "scope_value": "erased"},
        {"org": "o", "scope_type": "namespace_list", "scope_value": '["gone"]'},
        # A session erasure deletes raw turns alone, never a block.
        {
            "org": "o",
            "scope_type": "session",
            "scope_value": json.dumps({"namespace": "n", "session_id": "s"}),
        },
    ]
    rows = [
        _block(block_key="kept"),
        _block(block_key="user", user_id="erased"),
        _block(block_key="namespace", namespace="gone"),
        _block(block_key="other org", org="p", user_id="erased"),
    ]
    inserted, _ = _page(monkeypatch, rows, ledger)
    assert [r[6] for r in inserted] == ["kept", "other org"]


def test_a_key_postgres_cannot_store_is_left_out_and_its_text_is_mended(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _block(block_key="nul\x00key"),
        _block(run_id="r" * 3000),
        _block(block_key="mended", content="a\x00b", char_limit=0),
        _block(block_key="wide", char_limit=99999),
    ]
    inserted, _ = _page(monkeypatch, rows, [])
    assert [(r[6], r[7], r[8]) for r in inserted] == [
        ("mended", "a�b", 4096),
        ("wide", "text", 16384),
    ]


def test_a_scope_the_ledger_cannot_read_stops_the_step_before_any_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def walk(*_: Any, **__: Any) -> Any:
        raise AssertionError("a page was read")

    monkeypatch.setattr(boot_copies, "walk", walk)
    ledger = [{"org": "damaged", "scope_type": "namespace_list", "scope_value": "not json"}]
    with pytest.raises(RuntimeError, match="damaged"):
        working_memory_boot.mode_step(object(), unfinished(ledger))


def test_a_session_scope_the_ledger_cannot_read_stops_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A session saga deletes raw turns alone, so no session scope reaches a block.
    ledger = [
        {
            "org": "o",
            "scope_type": "session",
            "scope_value": json.dumps({"namespace": "n", "session_id": "-"}),
        }
    ]
    inserted, _ = _page(monkeypatch, [_block(), _block(block_key="b", session_id="-")], ledger)
    assert [r[6] for r in inserted] == ["notes", "b"]


def test_a_block_at_version_0_is_copied_at_1(monkeypatch: pytest.MonkeyPatch) -> None:
    inserted, _ = _page(monkeypatch, [_block(version=0)], [])
    assert [r[-1] for r in inserted] == [1]


def test_the_step_keeps_the_clickhouse_rows() -> None:
    step = working_memory_boot.mode_step(object(), unfinished([]))
    assert step.clear is None


def test_the_boot_names_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    assert "working_memory_copy" in boot.MODE_STEPS
    step = boot.MODE_STEPS["working_memory_copy"](object(), unfinished([]))
    assert isinstance(step, mode_steps.Step)


def test_under_clickhouse_only_the_boot_runs_no_step(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_step(*_: Any, **__: Any) -> Any:
        raise AssertionError("a one-time step ran under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(mode_steps, "open_steps", no_step)
    monkeypatch.setattr(mode_steps, "run_once", no_step)
    asyncio.run(boot.carry_moved_queues(object()))
