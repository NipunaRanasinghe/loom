"""How Postgres plans a statement the server sent, for tests that pin how a read reaches
its rows: the statement is recorded as sent, then prepared again from its arguments and
run under EXPLAIN ANALYZE, with the custom plan or the generic one a cached statement may
move to."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pytest

from server.core import pg

# A statement as the server sent it: its SQL and its arguments.
Statement = tuple[str, tuple[Any, ...]]


def record_statements(conn: Any, monkeypatch: pytest.MonkeyPatch) -> list[Statement]:
    """The statements `pg.fetch` sends from now on, each run on `conn`."""
    sent: list[Statement] = []

    async def _record(sql: str, *args: Any) -> Any:
        sent.append((sql, args))
        return await conn.fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", _record)
    return sent


def _literal(value: str | int | datetime | Sequence[Any]) -> str:
    """`value` as a SQL literal: text, a bigint, a boolean, a timestamptz, or an array of
    text or of bigint."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return f"'{value.isoformat()}'::timestamptz"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if value and isinstance(value[0], int):
        return f"ARRAY[{', '.join(str(v) for v in value)}]::bigint[]"
    return f"ARRAY[{', '.join(_literal(v) for v in value)}]::text[]"


def _type(value: str | int | datetime | Sequence[Any]) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, datetime):
        return "timestamptz"
    if isinstance(value, int):
        return "bigint"
    if isinstance(value, str):
        return "text"
    return "bigint[]" if value and isinstance(value[0], int) else "text[]"


async def plan_nodes(conn: Any, statement: Statement, plan: str) -> list[dict[str, Any]]:
    """Every node of the plan Postgres runs a sent `statement` with under `plan` (a
    `plan_cache_mode`), with its actual rows and loops. Its arguments may be text, a
    bigint, a boolean, a timestamptz, or arrays of text or of bigint."""
    sql, args = statement
    await conn.execute(f"SET plan_cache_mode = {plan}")
    await conn.execute(f"PREPARE q({', '.join(_type(a) for a in args)}) AS {sql}")
    (plan_json,) = await conn.fetchval(
        f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE q({', '.join(_literal(a) for a in args)})"
    )
    await conn.execute("DEALLOCATE q")
    # a generic plan keeps the parameters; a custom one has the values folded in
    assert ("$1" in json.dumps(plan_json)) == (plan == "force_generic_plan")
    nodes, stack = [], [plan_json["Plan"]]
    while stack:
        node = stack.pop()
        nodes.append(node)
        stack.extend(node.get("Plans", []))
    return nodes
