"""Key-range predicates over a table's sort key, written column by column, which the
statements that walk a table one range at a time carry.

ClickHouse does not prune the primary key by a tuple comparison such as
`(namespace, agent, user_id, session_id, memory_key) > {after}`: it reads the whole org.
Each predicate here is written out column by column instead, which the index prunes to
the granules of the range.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any


def _compare_by_column(
    columns: Sequence[str], names: Sequence[str], op: str, types: Sequence[str]
) -> str:
    """`(columns) op (names)` in lexicographic order, column by column: `op` is `>`, `<`
    or `<=`, and only the last column takes its equality."""
    column, name, kind = columns[0], names[0], types[0]
    if len(columns) == 1:
        return f"{column} {op} {{{name}:{kind}}}"
    rest = _compare_by_column(columns[1:], names[1:], op, types[1:])
    return f"({column} {op[0]} {{{name}:{kind}}} OR ({column} = {{{name}:{kind}}} AND {rest}))"


def key_range_where(
    columns: Sequence[str],
    org: str,
    after: Sequence[Any] | None,
    upto: Sequence[Any] | None,
    params: dict[str, Any],
    *,
    alias: str = "",
    types: Sequence[str] | None = None,
) -> str:
    """` AND ...` for the rows of `org` whose key `columns` (the sort key after its org, or
    after columns the caller fixes) are above `after` and up to and including `upto`
    (None: open on that side), its values added to `params`. `types` are the columns'
    ClickHouse types, every one String when omitted: a UUID column compared with its
    String value compares as a UUID, in the key's own order."""
    names = [f"{alias}{c}" for c in columns]
    kinds = list(types) if types is not None else ["String"] * len(columns)
    sql = f" AND {alias}org = {{slice_org:String}}"
    params["slice_org"] = org
    for side, bound, op in (("after", after, ">"), ("upto", upto, "<=")):
        if bound is None:
            continue
        values = [f"slice_{side}_{i}" for i in range(len(names))]
        params.update(zip(values, bound, strict=True))
        sql += f" AND {_compare_by_column(names, values, op, kinds)}"
    return sql


def after_key_sql(columns: Sequence[str], types: Sequence[str]) -> str:
    """SQL: `columns` sort after the cursor bound as {a0}, {a1}, …, column by column so
    the primary index reads it as a range; its values come from `after_key_params`."""
    return _compare_by_column(columns, [f"a{i}" for i in range(len(columns))], ">", types)


def after_key_params(after: Sequence[Any]) -> dict[str, Any]:
    """The values `after_key_sql` binds, from the cursor's key."""
    return {f"a{i}": v for i, v in enumerate(after)}


def upto_key_sql(columns: Sequence[str], types: Sequence[str]) -> str:
    """SQL: `columns` sort at or before the bound {u0}, {u1}, …, column by column so the
    primary index reads it as a range; its values come from `upto_key_params`."""
    return _compare_by_column(columns, [f"u{i}" for i in range(len(columns))], "<=", types)


def upto_key_params(upto: Sequence[Any]) -> dict[str, Any]:
    """The values `upto_key_sql` binds, from the bound's key."""
    return {f"u{i}": v for i, v in enumerate(upto)}
