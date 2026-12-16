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

A table that is not partitioned takes the last two reads alone: each of its parts spans the
whole key range, so the probe opens each one, and its block size keeps that to about a page
of rows a part.

What every copy does alike is here too: the text Postgres cannot store mended, and the
refusal to start while the erasure ledger holds a scope the copy cannot read.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Sequence
from typing import Any

# Stored rows per page, and so keys per page at most.
PAGE = 1000  # not a setting: a one-time copy's page

# What Postgres cannot store in a text column: a NUL and a lone surrogate.
_UNSTORABLE = re.compile("[\x00\ud800-\udfff]")


def storable_text(text: str) -> str:
    """`text` with U+FFFD for each NUL and lone surrogate."""
    return _UNSTORABLE.sub("\ufffd", text)


def refuse_unreadable(step: str, orgs: Collection[str]) -> None:
    """Refuse the step before its first page while the erasure ledger holds an unfinished
    erasure of `orgs` whose namespace list cannot be read or whose scope type is unknown
    (`Unfinished.orgs`): left out, those orgs' rows would be hidden for good."""
    if orgs:
        raise RuntimeError(
            f"{step}: the erasure ledger holds an unfinished erasure whose namespace list "
            f"cannot be read or whose scope type is unknown, of org(s) {sorted(orgs)!r}; "
            "correct it before this build serves (docs/operations/upgrades.md, the full "
            "stop from 1.4)"
        )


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
    partition: Sequence[str] = (),
    live: str = "",
) -> tuple[list[dict[str, Any]], str | None]:
    """The page of `table` past the cursor `after` (None at the start) in the order of its
    sort key `key`, whose columns are Strings, the table partitioned by `key`'s leading
    columns `partition` or, with none, not partitioned: the `columns` of its rows read
    FINAL that match `live`, and the cursor of the next page, None once the page was the
    table's tail. The cursor is JSON text, which escapes a NUL in a key: the last key read,
    or a partition's columns alone once its last row was read."""
    cursor = None if after is None else json.loads(after)
    params: dict[str, Any] = {}
    bounds: list[str] = []
    if cursor is not None:
        params |= {f"k{i}": v for i, v in enumerate(cursor)}
        bounds.append(_bound(key[: len(cursor)], "k", ">", inclusive=False))
    # The cursor once the page reads to the end of its last partition with more to follow.
    tail: list[Any] | None = None
    if partition:
        last, more = await _last_partition(ch, table, partition, cursor, params)
        if last is None:
            return [], None
        params |= {f"u{i}": last[c] for i, c in enumerate(partition)}
        bounds.append(_bound(partition, "u", "<", inclusive=True))
        if more:
            tail = [last[c] for c in partition]
    order = ", ".join(key)
    where = f" WHERE {' AND '.join(bounds)}" if bounds else ""
    # Read in key order, in blocks of a page: by default each part's first block would be
    # all of its rows up to max_block_size, about 65,000.
    probe = await ch.query_one(
        f"SELECT {order} FROM {table}{where} "
        f"ORDER BY {order} LIMIT 1 OFFSET {PAGE - 1} SETTINGS max_block_size = {PAGE}",
        params=params,
    )
    nxt = tail
    if probe is not None:
        params |= {f"p{i}": probe[c] for i, c in enumerate(key)}
        bounds.append(_bound(key, "p", "<", inclusive=True))
        nxt = [probe[c] for c in key]
    terms = [*bounds, *([live] if live else [])]
    where = f" WHERE {' AND '.join(terms)}" if terms else ""
    rows = await ch.query_all(
        f"SELECT {', '.join(columns)} FROM {table} FINAL{where} ORDER BY {order}",
        params=params,
    )
    return [dict(r) for r in rows], None if nxt is None else json.dumps(nxt)


async def _last_partition(
    ch: Any,
    table: str,
    partition: Sequence[str],
    cursor: list[Any] | None,
    params: dict[str, Any],
) -> tuple[dict[str, Any] | None, bool]:
    """The partition a page ends at, the first from the cursor's by which the partitions
    listed hold a page of rows (None when none is left), and whether later ones may
    follow it."""
    since = ""
    if cursor is not None:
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
        return None, False
    held, end = 0, len(partitions) - 1
    for i, counted in enumerate(partitions):
        held += int(counted["n"])
        if held >= PAGE:
            end = i
            break
    return partitions[end], end < len(partitions) - 1 or len(partitions) == PAGE
