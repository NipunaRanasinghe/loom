"""`boot_copies.walk`, one page of a boot copy's walk over a ClickHouse table partitioned by
the leading columns of its sort key: the partitions from the cursor's with their stored
rows, a probe without FINAL up to the partition by which they hold a page, then a FINAL
page bounded at both ends, every bound column by column and never a tuple comparison
(server/core/boot_copies.py). tests/integration/test_boot_copies_ch.py reads what each
read costs on a live ClickHouse."""

from __future__ import annotations

import json
from typing import Any

import pytest

from server.core import boot_copies

pytestmark = pytest.mark.asyncio

KEY = ("org", "namespace", "block_key")
PARTITION = ("org", "namespace")


class Table:
    """A sorted table of keys behind a recording client. The partition read answers the
    partitions from the cursor's (`k*`) with their keys; the probe the `PAGE`th key past
    the cursor up to the partition `u*`; the page every key between its bounds."""

    def __init__(self, keys: list[tuple[str, ...]]) -> None:
        self.keys = sorted(keys)
        self.reads: list[tuple[str, dict[str, Any]]] = []

    def _key(self, params: dict[str, Any], prefix: str) -> tuple[str, ...] | None:
        n = sum(1 for i in range(len(KEY)) if f"{prefix}{i}" in params)
        return tuple(params[f"{prefix}{i}"] for i in range(n)) or None

    def _between(self, params: dict[str, Any]) -> list[tuple[str, ...]]:
        after, upto, probe = (self._key(params, p) for p in ("k", "u", "p"))
        return [
            k
            for k in self.keys
            if (after is None or k[: len(after)] > after)
            and (upto is None or k[:2] <= upto)
            and (probe is None or k <= probe)
        ]

    async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, Any] | None:
        self.reads.append((sql, params))
        rest = self._between(params)
        if len(rest) < boot_copies.PAGE:
            return None
        return dict(zip(KEY, rest[boot_copies.PAGE - 1], strict=True))

    async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.reads.append((sql, params))
        if "count() AS n" in sql:
            after = self._key(params, "k")
            mine = after is not None and len(after) > len(PARTITION)
            counts: dict[tuple[str, ...], int] = {}
            for k in self.keys:
                if after is None or k[:2] > after[:2] or (mine and k[:2] == after[:2]):
                    counts[k[:2]] = counts.get(k[:2], 0) + 1
            return [{"org": o, "namespace": n, "n": c} for (o, n), c in sorted(counts.items())][
                : boot_copies.PAGE
            ]
        return [dict(zip(KEY, k, strict=True)) for k in self._between(params)]


async def _walk(table: Table) -> list[tuple[str, ...]]:
    seen: list[tuple[str, ...]] = []
    after = None
    while True:
        rows, after = await boot_copies.walk(
            table, "loom.t", KEY, KEY, after, partition=PARTITION, live="live"
        )
        seen += [tuple(r[c] for c in KEY) for r in rows]
        if after is None:
            return seen


UPTO = (
    "((org < {u0:String}) OR (org = {u0:String} AND namespace < {u1:String}) OR "
    "(org = {u0:String} AND namespace = {u1:String}))"
)


async def test_the_first_page_ends_at_the_partition_that_fills_it() -> None:
    keys = [("o", f"n{i // 700}", f"b{i:05d}") for i in range(2500)]
    table = Table(keys)
    rows, after = await boot_copies.walk(
        table, "loom.t", KEY, ("org", "block_key"), None, partition=PARTITION
    )
    (partitions, _), (probe, _), (page, params) = table.reads
    assert partitions == (
        "SELECT org, namespace, count() AS n FROM loom.t "
        "GROUP BY org, namespace ORDER BY org, namespace LIMIT 1000"
    )
    # n0 holds 700 rows, n1 the 1,000th.
    assert probe == (
        f"SELECT org, namespace, block_key FROM loom.t WHERE {UPTO} "
        "ORDER BY org, namespace, block_key LIMIT 1 OFFSET 999 SETTINGS max_block_size = 1000"
    )
    assert page == (
        f"SELECT org, block_key FROM loom.t FINAL WHERE {UPTO} AND ("
        "(org < {p0:String}) OR (org = {p0:String} AND namespace < {p1:String}) OR "
        "(org = {p0:String} AND namespace = {p1:String} AND block_key < {p2:String}) OR "
        "(org = {p0:String} AND namespace = {p1:String} AND block_key = {p2:String})"
        ") ORDER BY org, namespace, block_key"
    )
    assert params == {"u0": "o", "u1": "n1", "p0": "o", "p1": "n1", "p2": "b00999"}
    assert len(rows) == 1000
    assert json.loads(after) == ["o", "n1", "b00999"]


async def test_a_later_page_reads_from_the_cursors_partition() -> None:
    table = Table([("o", "n", f"b{i:05d}") for i in range(2500)] + [("o", "z", "b")])
    rows, _ = await boot_copies.walk(
        table,
        "loom.t",
        KEY,
        KEY,
        json.dumps(["o", "n", "b00999"]),
        partition=PARTITION,
        live="tombstoned_at IS NULL",
    )
    (partitions, _), (probe, _), (page, params) = table.reads
    assert partitions.startswith(
        "SELECT org, namespace, count() AS n FROM loom.t WHERE ("
        "(org > {k0:String}) OR (org = {k0:String} AND namespace > {k1:String}) OR "
        "(org = {k0:String} AND namespace = {k1:String})) GROUP BY"
    )
    past = (
        "((org > {k0:String}) OR (org = {k0:String} AND namespace > {k1:String}) OR "
        "(org = {k0:String} AND namespace = {k1:String} AND block_key > {k2:String}))"
    )
    assert f"WHERE {past} AND {UPTO} ORDER BY" in probe and "FINAL" not in probe
    assert page.startswith(f"SELECT org, namespace, block_key FROM loom.t FINAL WHERE {past} AND")
    assert page.endswith(" AND tombstoned_at IS NULL ORDER BY org, namespace, block_key")
    assert params == {
        "k0": "o",
        "k1": "n",
        "k2": "b00999",
        "u0": "o",
        "u1": "n",
        "p0": "o",
        "p1": "n",
        "p2": "b01999",
    }
    assert [r["block_key"] for r in rows][0::999] == ["b01000", "b01999"]
    for sql, _ in table.reads:  # never a tuple comparison, which prunes nothing
        assert "(org, namespace" not in sql


async def test_a_partitions_tail_ends_its_page_and_the_next_starts_past_it() -> None:
    keys = [("o", "n0", f"b{i:05d}") for i in range(1500)]
    keys += [("o", f"n{i}", "b") for i in range(1, 11)]
    table = Table(keys)
    rows, after = await boot_copies.walk(
        table, "loom.t", KEY, KEY, json.dumps(["o", "n0", "b00999"]), partition=PARTITION
    )
    # n0 alone holds a page: its last 500 rows, then the partition alone as the cursor.
    assert len(rows) == 500 and json.loads(after) == ["o", "n0"]
    page = table.reads[-1][0]
    assert "{p0:String}" not in page

    table.reads.clear()
    rows, after = await boot_copies.walk(table, "loom.t", KEY, KEY, after, partition=PARTITION)
    (partitions, params), *_ = table.reads
    past = "((org > {k0:String}) OR (org = {k0:String} AND namespace > {k1:String}))"
    assert f"FROM loom.t WHERE {past} GROUP BY" in partitions
    assert params == {"k0": "o", "k1": "n0", "u0": "o", "u1": "n9"}
    assert len(rows) == 10 and after is None


async def test_the_tail_ends_the_walk_and_every_key_is_read_once() -> None:
    # Partitions of one row share pages with one of thousands.
    keys = [("a", f"small{i:04d}", "b") for i in range(1500)]
    keys += [("b", "large", f"b{i:05d}") for i in range(3200)]
    keys += [("c", f"small{i:04d}", "b") for i in range(10)]
    table = Table(keys)
    assert await _walk(table) == sorted(keys)
    # Four pages end at a probe, one at the large partition's end, then the tail.
    pages = [sql for sql, _ in table.reads if "FINAL" in sql]
    assert len(pages) == 6
    assert ["{p0:String}" in p for p in pages] == [True] * 4 + [False] * 2


async def test_a_key_with_a_nul_survives_the_json_cursor() -> None:
    keys = [("o", "n", f"b{i:05d}\x00") for i in range(1200)]
    table = Table(keys)
    _, after = await boot_copies.walk(table, "loom.t", KEY, KEY, None, partition=PARTITION)
    assert after is not None and "\x00" not in after
    assert json.loads(after) == ["o", "n", "b00999\x00"]
    assert await _walk(Table(keys)) == sorted(keys)


async def test_an_empty_table_is_one_read() -> None:
    table = Table([])
    assert await boot_copies.walk(table, "loom.t", KEY, KEY, None, partition=PARTITION) == (
        [],
        None,
    )
    assert len(table.reads) == 1


async def test_an_unpartitioned_table_is_walked_by_its_probe_alone() -> None:
    # Fails when the walk of a table with no partition key lists partitions (a scan of
    # every later row on each page) or stops before the last key.
    keys = [("o", f"n{i % 3}", f"b{i:05d}") for i in range(2300)]
    table = Table(keys)
    rows, after = await boot_copies.walk(table, "loom.t", KEY, KEY, None, live="live")
    (probe, _), (page, params) = table.reads
    assert probe == (
        "SELECT org, namespace, block_key FROM loom.t "
        "ORDER BY org, namespace, block_key LIMIT 1 OFFSET 999 SETTINGS max_block_size = 1000"
    )
    assert page.startswith("SELECT org, namespace, block_key FROM loom.t FINAL WHERE ((org <")
    assert page.endswith(" AND live ORDER BY org, namespace, block_key")
    assert set(params) == {"p0", "p1", "p2"}
    assert len(rows) == 1000 and json.loads(after) == list(sorted(keys)[999])

    table.reads.clear()
    _, after = await boot_copies.walk(table, "loom.t", KEY, KEY, after)
    (probe, _), _ = table.reads
    assert probe.startswith("SELECT org, namespace, block_key FROM loom.t WHERE ((org > {k0")
    seen: list[tuple[str, ...]] = []
    after = None
    while True:
        rows, after = await boot_copies.walk(Table(keys), "loom.t", KEY, KEY, after)
        seen += [tuple(r[c] for c in KEY) for r in rows]
        if after is None:
            break
    assert seen == sorted(keys)
    assert await boot_copies.walk(Table([]), "loom.t", KEY, KEY, None) == ([], None)
