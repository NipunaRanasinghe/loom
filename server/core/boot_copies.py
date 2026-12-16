"""The ClickHouse reads of a one-time step of the first boot under the Postgres authority
(`server/core/mode_steps.py`): one page of a walk over a table in its sort-key order, for a
table partitioned by the leading columns of its sort key.

A page is three reads. The first lists the partitions from the cursor's on with their
stored rows, which ClickHouse answers from the parts' metadata (the implicit
`_minmax_count_projection`), and the page ends at the first partition by which they hold
`PAGE` rows. The probe then reads the sort key of the `PAGE`th stored row past the cursor up
to that partition, without FINAL, and the page reads the rows past the cursor and at or
below the probe's key, or to the end of that partition with no probe row, with FINAL. So a
page holds at most `PAGE` stored rows, whichever partitions they are in: a partition of one
row shares a page with the ones after it, and a large one takes many pages.

Both bounds are spelled column by column (`a > k0 OR (a = k0 AND b > k1) OR ...`), which
the partition and primary-key analysis read, so each read opens only the parts between its
two bounds; a bound on the whole key tuple prunes nothing. A read in key order with a LIMIT
reads a first block of each part it opens, so a probe bounded below alone would read one of
every later part (before ClickHouse 26.8, which skips the parts the LIMIT does not reach).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

# Stored rows per page, and so keys per page at most.
PAGE = 1000  # not a setting: a one-time copy's page


def _bound(key: Sequence[str], name: str, op: str, *, inclusive: bool) -> str:
    """Rows whose key is `op` the key `{name}0, {name}1, ...`, column by column; with
    `inclusive`, the key itself too."""
    equal = [f"{c} = {{{name}{i}:String}}" for i, c in enumerate(key)]
    terms = [
        " AND ".join([*equal[:i], f"{c} {op} {{{name}{i}:String}}"]) for i, c in enumerate(key)
    ]
    if inclusive:
        terms.append(" AND ".join(equal))
    return "(" + " OR ".join(f"({t})" for t in terms) + ")"


async def walk(
    ch: Any,
    table: str,
    key: Sequence[str],
    columns: Sequence[str],
    after: str | None,
    *,
    partition: Sequence[str],
    live: str = "",
) -> tuple[list[dict[str, Any]], str | None]:
    """The page of `table` past the cursor `after` (None at the start) in the order of its
    sort key `key`, whose columns are Strings, the table partitioned by `key`'s leading
    columns `partition`: the `columns` of its rows read FINAL that match `live`, and the
    cursor of the next page, None once the page was the table's tail. The cursor is JSON
    text, which escapes a NUL in a key: the last key read, or a partition's columns alone
    once its last row was read."""
    cursor = None if after is None else json.loads(after)
    params: dict[str, Any] = {}
    past: list[str] = []
    since = ""
    if cursor is not None:
        params |= {f"k{i}": v for i, v in enumerate(cursor)}
        past.append(_bound(key[: len(cursor)], "k", ">", inclusive=False))
        # The cursor's own partition, unless the cursor names it alone: read to its end.
        rest = len(cursor) > len(partition)
        since = " WHERE " + _bound(partition, "k", ">", inclusive=rest)
    names = ", ".join(partition)
    partitions = await ch.query_all(
        f"SELECT {names}, count() AS n FROM {table}{since} "
        f"GROUP BY {names} ORDER BY {names} LIMIT {PAGE}",
        params=params,
    )
    if not partitions:
        return [], None
    # The page ends at the first partition by which the ones listed hold a page of rows.
    held, end = 0, len(partitions) - 1
    for i, counted in enumerate(partitions):
        held += int(counted["n"])
        if held >= PAGE:
            end = i
            break
    last = partitions[end]
    params |= {f"u{i}": last[c] for i, c in enumerate(partition)}
    bounds = [*past, _bound(partition, "u", "<", inclusive=True)]
    order = ", ".join(key)
    # Read in key order, in blocks of a page: by default each part's first block would be
    # all of its rows up to max_block_size, about 65,000.
    probe = await ch.query_one(
        f"SELECT {order} FROM {table} WHERE {' AND '.join(bounds)} "
        f"ORDER BY {order} LIMIT 1 OFFSET {PAGE - 1} SETTINGS max_block_size = {PAGE}",
        params=params,
    )
    if probe is not None:
        params |= {f"p{i}": probe[c] for i, c in enumerate(key)}
        bounds.append(_bound(key, "p", "<", inclusive=True))
        nxt: list[Any] | None = [probe[c] for c in key]
    elif end < len(partitions) - 1 or len(partitions) == PAGE:
        nxt = [last[c] for c in partition]  # later partitions may follow
    else:
        nxt = None
    where = " AND ".join([*bounds, *([live] if live else [])])
    rows = await ch.query_all(
        f"SELECT {', '.join(columns)} FROM {table} FINAL WHERE {where} ORDER BY {order}",
        params=params,
    )
    return [dict(r) for r in rows], None if nxt is None else json.dumps(nxt)
