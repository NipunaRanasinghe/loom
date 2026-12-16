"""`boot_copies.walk` on a live ClickHouse: on a table of loom.working_memory's shape,
partitioned by (org, namespace), with one namespace of 30,000 blocks, a third of them with
an unmerged later version or tombstone, and 200 namespaces of one block after it, the
partition read comes from the parts' metadata, each probe and page opens only the parts
between its bounds and reads about its own rows, whichever namespace they are in, and the
walk takes every live block once at its last version (server/core/boot_copies.py). A probe
bounded below alone would open the 200 later parts on every page. On a table of
loom.conflict_allowlist's shape, with no partition key, the walk reads no partition list
and each page reads about its own rows. In-process; skips without LOOM_CH_HOST."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any

import pytest

from server.core import boot_copies
from server.core.ch import get_client, query_tag

# What a read opens depends on the release: before 26.8 a read in key order with a LIMIT
# reads the first granule of every part it opens.
pytestmark = [pytest.mark.asyncio, pytest.mark.oldest_clickhouse]

KEY = ("org", "namespace", "agent", "user_id", "session_id", "run_id", "block_key")
LARGE = 30_000
SMALL = 200
# Granules of 1,024 rows, so a page's read is told apart from the table's.
DDL = """
CREATE TABLE {table}
(
    org LowCardinality(String),
    namespace LowCardinality(String),
    agent LowCardinality(String),
    user_id String,
    session_id String,
    run_id String DEFAULT '-',
    block_key String,
    content String,
    tombstoned_at Nullable(DateTime),
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY (org, namespace)
ORDER BY (org, namespace, agent, user_id, session_id, run_id, block_key)
SETTINGS index_granularity = 1024
"""


@pytest.fixture
async def table(ch_client: Any) -> AsyncIterator[str]:
    name = f"loom.it_walk_{uuid.uuid4().hex[:10]}"
    ch_client.command(DDL.format(table=name))
    ch_client.command(f"SYSTEM STOP MERGES {name}")
    try:
        yield name
    finally:
        ch_client.command(f"DROP TABLE IF EXISTS {name} SYNC")


def _seed(ch_client: Any, table: str, org: str) -> set[tuple[str, int]]:
    """The rows, in three inserts so the later versions stay in parts of their own; the
    live blocks' keys and versions."""
    columns = [*KEY, "content", "tombstoned_at", "version"]

    def row(ns: str, key: str, version: int, tombstoned: Any = None) -> list[Any]:
        return [org, ns, "a", "u", "s", "-", key, "x" * 200, tombstoned, version]

    large = [row("large", f"b{i:06d}", 1) for i in range(LARGE)]
    ch_client.insert(table, large, column_names=columns)
    gone = datetime(2026, 1, 1)
    later = [row("large", f"b{i:06d}", 2, None if i % 30 else gone) for i in range(0, LARGE, 3)]
    ch_client.insert(table, later, column_names=columns)
    small = [row(f"small{i:04d}", "b", 1) for i in range(SMALL)]
    # One part per namespace: past the 100 partitions one insert may span by default.
    unbounded = {"max_partitions_per_insert_block": 0}
    ch_client.insert(table, small, column_names=columns, settings=unbounded)
    live = {(f"large/b{i:06d}", 2 if i % 3 == 0 else 1) for i in range(LARGE) if i % 30}
    return live | {(f"small{i:04d}/b", 1) for i in range(SMALL)}


async def test_each_page_reads_its_own_rows_and_the_walk_takes_each_live_block_once(
    ch_client: Any, table: str
) -> None:
    org = f"walk{uuid.uuid4().hex[:8]}"
    live = _seed(ch_client, table, org)
    ch = get_client()
    await ch.connect()
    tag = f"it-walk-{uuid.uuid4().hex[:8]}"
    seen: list[tuple[str, int]] = []
    pages = 0
    try:
        after = None
        while True:
            with query_tag(f"{tag}-{pages:03d}"):
                rows, after = await boot_copies.walk(
                    ch,
                    table,
                    KEY,
                    (*KEY, "version"),
                    after,
                    partition=("org", "namespace"),
                    live="tombstoned_at IS NULL",
                )
            pages += 1
            seen += [(f"{r['namespace']}/{r['block_key']}", int(r["version"])) for r in rows]
            if after is None:
                break
        await ch.execute("SYSTEM FLUSH LOGS query_log")
        logged = await ch.query_all(
            "SELECT query, read_rows, ProfileEvents['SelectedParts'] AS parts "
            "FROM system.query_log "
            "WHERE type = 'QueryFinish' AND startsWith(log_comment, {tag:String}) "
            "ORDER BY event_time_microseconds",
            params={"tag": tag},
        )
    finally:
        await ch.disconnect()

    assert sorted(seen) == sorted(live)
    stored = LARGE + LARGE // 3 + SMALL
    # A page holds 1,000 stored rows, and every version of its last key; the large
    # namespace's tail ends a page of its own.
    assert stored // 1100 < pages <= stored // boot_copies.PAGE + 2
    reads = {
        kind: [r for r in logged if marker(r["query"])]
        for kind, marker in (
            ("partitions", lambda q: "count() AS n" in q),
            ("probes", lambda q: "count() AS n" not in q and " FINAL " not in q),
            ("finals", lambda q: " FINAL " in q),
        )
    }
    assert [len(v) for v in reads.values()] == [pages] * 3
    # The partition read counts the parts' rows from their metadata: a row per part.
    assert max(int(r["read_rows"]) for r in reads["partitions"]) <= SMALL + 2
    # The large namespace's two parts, until the last page takes the 200 small ones.
    for kind in ("probes", "finals"):
        parts = [int(r["parts"]) for r in reads[kind]]
        assert max(parts[:-1]) <= 2 and parts[-1] == SMALL, (kind, parts)
        # Each read adds at most a few granules per part to its page's rows.
        assert max(int(r["read_rows"]) for r in reads[kind]) < stored // 5, kind


# loom.conflict_allowlist's shape: no partition key.
PAIR_KEY = ("org", "namespace", "memory_key_a", "memory_key_b")
PAIRS_DDL = """
CREATE TABLE {table}
(
    org LowCardinality(String),
    namespace LowCardinality(String),
    memory_key_a String,
    memory_key_b String,
    reason String,
    tombstoned_at Nullable(DateTime),
    allowed_at UInt64
)
ENGINE = ReplacingMergeTree(allowed_at)
ORDER BY (org, namespace, memory_key_a, memory_key_b)
SETTINGS index_granularity = 1024
"""


async def test_an_unpartitioned_table_is_walked_a_page_at_a_time(ch_client: Any) -> None:
    # Fails when a page of a table with no partition key reads the rest of the table, or
    # when the walk loses a key: the probe is bounded below alone, and its block size keeps
    # what it reads of each part to about a page.
    table = f"loom.it_walk_pairs_{uuid.uuid4().hex[:10]}"
    ch_client.command(PAIRS_DDL.format(table=table))
    ch_client.command(f"SYSTEM STOP MERGES {table}")
    org = f"walk{uuid.uuid4().hex[:8]}"
    columns = [*PAIR_KEY, "reason", "tombstoned_at", "allowed_at"]

    def row(i: int, version: int, tombstoned: Any = None) -> list[Any]:
        return [org, f"n{i % 40:02d}", f"a{i:06d}", f"b{i:06d}", "x" * 100, tombstoned, version]

    gone = datetime(2026, 1, 1)
    ch_client.insert(table, [row(i, 1) for i in range(LARGE)], column_names=columns)
    later = [row(i, 2, None if i % 30 else gone) for i in range(0, LARGE, 3)]
    ch_client.insert(table, later, column_names=columns)
    live = {(f"a{i:06d}", 2 if i % 3 == 0 else 1) for i in range(LARGE) if i % 30}
    ch = get_client()
    await ch.connect()
    tag = f"it-walk-pairs-{uuid.uuid4().hex[:8]}"
    seen: list[tuple[str, int]] = []
    pages = 0
    try:
        after = None
        while True:
            with query_tag(f"{tag}-{pages:03d}"):
                rows, after = await boot_copies.walk(
                    ch, table, PAIR_KEY, ("memory_key_a", "allowed_at"), after,
                    live="tombstoned_at IS NULL",
                )  # fmt: skip
            pages += 1
            seen += [(r["memory_key_a"], int(r["allowed_at"])) for r in rows]
            if after is None:
                break
        await ch.execute("SYSTEM FLUSH LOGS query_log")
        logged = await ch.query_all(
            "SELECT query, read_rows FROM system.query_log "
            "WHERE type = 'QueryFinish' AND startsWith(log_comment, {tag:String})",
            params={"tag": tag},
        )
    finally:
        await ch.disconnect()
        ch_client.command(f"DROP TABLE IF EXISTS {table} SYNC")

    assert sorted(seen) == sorted(live)
    stored = LARGE + LARGE // 3
    assert stored // 1100 < pages <= stored // boot_copies.PAGE + 1
    assert not [r for r in logged if "count() AS n" in r["query"]]
    assert len(logged) == 2 * pages
    # Each read adds at most a few granules per part to its page's rows.
    assert max(int(r["read_rows"]) for r in logged) < stored // 5
