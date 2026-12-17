"""Blacklist precedence, the cross-replica watermark under ClickHouse-only and the cache
generations under the Postgres authority. CH-free.

When patterns of several scopes match one write, the refusal cites the most
specific one: namespace, then org, then global (oldest first within a scope).
Every add/remove moves the watermark, even two that race, so a replica that
refreshed between them still sees the second. Under Postgres a check compares its
org's and the global `blacklist` generation with the ones its cache entries were read
at, and reads again only the entries behind.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import datetime
from typing import Any

import pytest

import server.memory.app.blacklist_guard as bl
from server.core import grant_cache, pg, pg_generations
from server.memory.app import pg_admission
from server.memory.store import pg_memory
from tests.unit.memory_store import MemoryStore, StoreClient


def _pattern(pid: str, scope: str, *, org: str = "o", ns: str = "ns", minute: int = 0) -> dict:
    return {
        "pattern_id": pid,
        "org": "*" if scope == "global" else org,
        "namespace": ns if scope == "namespace" else "*",
        "pattern": "secret",
        "pattern_type": "substring",
        "scope": scope,
        "reason": f"{scope} reason",
        "created_at": datetime(2026, 1, 1, 0, minute),
        "tombstoned_at": None,
    }


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> MemoryStore:
    s = MemoryStore()
    client = StoreClient(s)
    monkeypatch.setattr(bl, "get_client", lambda: client)
    # The cache is process state: start it empty and dirty, and put it back after.
    for name, value in (
        ("_cache", {}),
        ("_dirty", True),
        ("_cached_version", (-1, -1)),
        ("_covered", {}),
        ("_changed", {}),
        ("_pool_generations", {}),
        ("_installed", -1),
        ("_invalidated", -1),
        ("_last_version_check", 0.0),
        ("_loaded_at", 0.0),
    ):
        monkeypatch.setattr(bl, name, value)
    monkeypatch.setattr(bl.settings, "blacklist_version_check_interval_seconds", 0.0)
    return s


@pytest.mark.parametrize(
    "rows,expected",
    [
        # Inserted oldest-first in the least specific order: global, org, namespace.
        ([("g", "global", 0), ("org", "org", 1), ("n", "namespace", 2)], "n"),
        ([("org", "org", 0), ("g", "global", 1)], "org"),
        ([("g1", "global", 0), ("g2", "global", 1)], "g1"),
        ([("n2", "namespace", 5), ("g", "global", 0), ("n1", "namespace", 1)], "n1"),
    ],
)
async def test_the_most_specific_scope_wins(
    store: MemoryStore, rows: list[tuple[str, str, int]], expected: str
) -> None:
    ordered = sorted(rows, key=lambda r: r[2])  # the statement orders by created_at
    store.blacklist.extend(_pattern(pid, scope, minute=m) for pid, scope, m in ordered)
    hit = await bl.find_match(org="o", namespace="ns", value="a secret value")
    assert hit is not None and hit.pattern_id == expected


async def test_another_namespace_pattern_does_not_apply(store: MemoryStore) -> None:
    store.blacklist.extend(
        [_pattern("other", "namespace", ns="elsewhere"), _pattern("org", "org", minute=1)]
    )
    hit = await bl.find_match(org="o", namespace="ns", value="secret")
    assert hit is not None and hit.pattern_id == "org"


async def test_two_racing_bumps_both_move_the_watermark(store: MemoryStore) -> None:
    await bl._bump_version("add:a")
    await bl.find_match(org="o", namespace="ns", value="x")  # a replica loads here
    assert await bl._is_stale() is False
    cached = bl._cached_version
    await asyncio.gather(bl._bump_version("add:b"), bl._bump_version("remove:c"))
    assert len(set(store.blacklist_versions)) == 3  # no two bumps wrote the same version
    assert await bl._current_version() != cached
    assert await bl._is_stale() is True


async def test_the_watermark_is_read_before_the_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """add/remove writes its row and then bumps. Reading the watermark first
    means a bump the refresh missed leaves the cache behind (the next check
    refreshes); reading it after the rows could cache the new watermark with
    the old rows."""
    order: list[str] = []

    class _CH:
        async def query_one(self, sql: str, *a: Any, **k: Any) -> dict:
            order.append("watermark")
            return {"n": 1, "s": 1}

        async def query_all(self, sql: str, *a: Any, **k: Any) -> list:
            order.append("rows")
            return []

    monkeypatch.setattr(bl, "get_client", lambda: _CH())
    await bl._refresh_cache()
    assert order == ["watermark", "rows"]


@pytest.fixture
def watermark_reads(store: MemoryStore, monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The watermark reads the guard sends, one entry each."""
    reads: list[int] = []
    read = bl._repo.version_watermark

    async def counted(**kwargs: Any) -> tuple[int, int]:
        reads.append(1)
        return await read(**kwargs)

    monkeypatch.setattr(bl._repo, "version_watermark", counted)
    return reads


async def test_under_clickhouse_a_write_reads_the_watermark_once_its_check_is_due(
    store: MemoryStore, watermark_reads: list[int]
) -> None:
    await bl.find_match(org="o", namespace="ns", value="a secret")
    assert watermark_reads == [1]  # a dirty cache: the refresh reads it
    store.blacklist.append(_pattern("n", "namespace"))
    await bl._bump_version("add:n")
    hit = await bl.find_match(org="o", namespace="ns", value="a secret")
    assert hit is not None and hit.pattern_id == "n"
    assert watermark_reads == [1, 1, 1]  # the check found it moved, then the refresh


async def test_under_clickhouse_a_change_this_process_made_reads_every_org_again(
    store: MemoryStore,
) -> None:
    await bl.find_match(org="o", namespace="ns", value="x")
    bl.invalidate_cache("o")
    assert bl._dirty and bl._changed == {}


# ---- the Postgres authority ----------------------------------------------------------


class _Postgres:
    """The Postgres side of the guard: each org's `blacklist` generation ('' for the global
    patterns), every read of them (None for every org's, else the orgs read by key), and
    every pattern read (None for every org's, else the orgs it named)."""

    def __init__(self) -> None:
        self.generations: dict[str, int] = {}
        self.reads: list[list[str] | None] = []
        self.pattern_reads: list[list[str] | None] = []

    async def kind_rows(self, kind: str, orgs: Any = None) -> dict[str, int]:
        assert kind == "blacklist"
        self.reads.append(None if orgs is None else sorted(orgs))
        return {o: g for o, g in self.generations.items() if orgs is None or o in orgs}

    def sent(self) -> tuple[list[Any], list[Any]]:
        """What the guard read since the last call, then forget it."""
        read = (self.reads[:], self.pattern_reads[:])
        self.reads.clear()
        self.pattern_reads.clear()
        return read


@pytest.fixture
def postgres(store: MemoryStore, monkeypatch: pytest.MonkeyPatch) -> Iterator[_Postgres]:
    fake = _Postgres()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_generations, "kind_rows", fake.kind_rows)
    read = bl._repo.active_patterns

    async def patterns(*, orgs: Any = None, ch: Any = None) -> list[dict[str, Any]]:
        fake.pattern_reads.append(None if orgs is None else sorted(orgs))
        return await read(orgs=orgs, ch=ch)

    async def no_watermark(**_: Any) -> Any:
        raise AssertionError("no blacklist_version read under Postgres")

    monkeypatch.setattr(bl._repo, "active_patterns", patterns)
    monkeypatch.setattr(bl._repo, "version_watermark", no_watermark)
    grant_cache.clear()
    yield fake
    grant_cache.clear()


def _listening(**heard: int) -> None:
    """A fresh listener that heard each org's `blacklist` generation (`_` for '')."""
    grant_cache.heard()
    for org, generation in heard.items():
        grant_cache.generation_heard("" if org == "_" else org, "blacklist", generation)


async def _check(org: str = "o", policy: Any = None, value: str = "a secret") -> str | None:
    hit = await bl.find_match(org=org, namespace="ns", value=value, policy=policy)
    return None if hit is None else hit.pattern_id


SEEN = {("o", "*"): 0, ("", "*"): 0}


async def test_under_postgres_a_write_with_policy_generations_reads_no_watermark(
    store: MemoryStore, postgres: _Postgres
) -> None:
    """The first load reads every org's generations, then every pattern row. A write whose
    policy moved past what the cache covers reads its org's two generations by key, and
    reads again only the org whose generation moved."""
    assert await _check(policy=SEEN) is None
    assert postgres.sent() == ([None, ["", "o"]], [None])
    assert await _check(policy=SEEN) is None
    assert postgres.sent() == ([], [])
    store.blacklist.append(_pattern("n", "namespace"))
    postgres.generations["o"] = 1  # another process's add: its row, then its bump
    assert await _check(policy={**SEEN, ("o", "*"): 1}) == "n"
    assert postgres.sent() == ([["", "o"]], [["o"]])
    # A check without generations, in a process whose listener heard the bump, reads nothing.
    _listening(o=1)
    assert await _check() == "n"
    assert postgres.sent() == ([], [])


async def test_a_process_loaded_by_writes_reads_nothing_more_for_a_check(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The load a write ran read every org's generations: a check without generations
    compares them with the listener's, or within the interval with what that load read."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(bl.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(bl.settings, "blacklist_version_check_interval_seconds", 2.0)
    assert await _check(policy=SEEN) is None
    postgres.sent()
    _listening()
    assert await _check() is None
    assert postgres.sent() == ([], [])
    grant_cache.clear()  # no listener: the workers child, the CLI
    clock["t"] += 1.5
    assert await _check() is None
    assert postgres.sent() == ([], [])
    clock["t"] += 1.0
    assert await _check() is None
    assert postgres.sent() == ([None], [])


async def test_a_process_without_a_listener_reads_the_generations_once_an_interval(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = {"t": 1000.0}
    monkeypatch.setattr(bl.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(bl.settings, "blacklist_version_check_interval_seconds", 2.0)
    store.blacklist.append(_pattern("other", "namespace", org="p"))
    assert await _check() is None
    assert postgres.sent() == ([None], [None])
    for _ in range(10):  # 5 s of checks, 0.5 s apart: two reads
        clock["t"] += 0.5
        assert await _check() is None
    assert postgres.sent() == ([None, None], [])
    store.blacklist.append(_pattern("n", "namespace"))
    postgres.generations["o"] = 1
    clock["t"] += 2.0
    assert await _check() == "n"
    assert postgres.sent() == ([None], [["o"]])


async def test_a_whole_load_reads_the_generations_before_its_rows(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    order: list[str] = []
    rows, kinds = bl._repo.active_patterns, pg_generations.kind_rows

    async def _rows(**kwargs: Any) -> Any:
        order.append("rows")
        return await rows(**kwargs)

    async def _kinds(*args: Any) -> Any:
        order.append("generations")
        return await kinds(*args)

    monkeypatch.setattr(bl._repo, "active_patterns", _rows)
    monkeypatch.setattr(pg_generations, "kind_rows", _kinds)
    await bl._refresh_cache()
    assert order == ["generations", "rows"]


async def test_a_failed_generation_read_fails_the_check(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No fallback to the ClickHouse watermark: the check answers 503 as any failed
    Postgres statement does."""
    await _check()

    async def down(*_: Any) -> Any:
        raise pg.PostgresUnavailableError("down")

    monkeypatch.setattr(pg_generations, "kind_rows", down)
    with pytest.raises(pg.PostgresUnavailableError):
        await _check()


@pytest.fixture
async def two_orgs(store: MemoryStore, postgres: _Postgres) -> _Postgres:
    """A cache loaded with patterns of orgs 'o' and 'p' and a global one, and a listener
    that heard their generations."""
    store.blacklist.extend(
        [
            _pattern("g", "global", minute=0),
            _pattern("o-org", "org", minute=1),
            _pattern("p-org", "org", org="p", minute=2),
        ]
    )
    _listening()
    await _check()
    postgres.sent()
    return postgres


async def test_a_change_of_another_org_reads_nothing(
    store: MemoryStore, two_orgs: _Postgres
) -> None:
    store.blacklist.append(_pattern("p-ns", "namespace", org="p", minute=3))
    two_orgs.generations["p"] = 1
    _listening(p=1)
    assert await _check() == "o-org"
    assert two_orgs.sent() == ([], [])
    assert await _check("p") == "p-ns"
    assert two_orgs.sent() == ([], [["p"]])
    assert await _check("p") == "p-ns"
    assert two_orgs.sent() == ([], [])


async def test_a_global_change_reads_the_global_patterns_alone(
    store: MemoryStore, two_orgs: _Postgres
) -> None:
    store.blacklist[0]["tombstoned_at"] = datetime(2026, 1, 2)  # 'g' removed
    store.blacklist.append(_pattern("g2", "global", minute=4))
    _listening(_=1)
    assert await _check("q") == "g2"
    assert two_orgs.sent() == ([], [["*"]])
    assert await _check("p") == "p-org"
    assert await _check("q") == "g2"
    assert two_orgs.sent() == ([], [])


@pytest.mark.parametrize("reloaded", ["o", "*"])
@pytest.mark.parametrize(
    "rows,expected",
    [
        ([("g", "global", 0), ("org", "org", 1), ("n", "namespace", 2)], "n"),
        ([("org", "org", 0), ("g", "global", 1)], "org"),
        ([("g1", "global", 0), ("g2", "global", 1)], "g1"),
        ([("n2", "namespace", 5), ("g", "global", 0), ("n1", "namespace", 1)], "n1"),
    ],
)
async def test_the_most_specific_scope_wins_after_one_entry_is_read_again(
    store: MemoryStore,
    postgres: _Postgres,
    rows: list[tuple[str, str, int]],
    expected: str,
    reloaded: str,
) -> None:
    ordered = sorted(rows, key=lambda r: r[2])
    store.blacklist.extend(_pattern(pid, scope, minute=m) for pid, scope, m in ordered)
    _listening()
    assert await _check() == expected
    _listening(**{"o" if reloaded == "o" else "_": 1})
    assert await _check() == expected
    assert postgres.sent() == ([None], [None, [reloaded]])


async def test_a_check_reads_only_its_org_and_the_global_patterns(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.blacklist.extend(
        _pattern(f"x{i}", "namespace", org=f"other-{i}", ns="ns") for i in range(1_000)
    )
    store.blacklist.append(_pattern("g", "global"))
    _listening()
    await _check()
    examined: list[str] = []
    applies = bl._applies_to

    def counted(p: bl.BlacklistPattern, org: str, namespace: str) -> bool:
        examined.append(p.pattern_id)
        return applies(p, org, namespace)

    monkeypatch.setattr(bl, "_applies_to", counted)
    assert await _check() == "g"
    assert examined == ["g"]


async def test_a_whole_load_that_started_first_keeps_a_newer_org_entry(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each entry has the ticket of the refresh that read it: a whole load whose rows were
    read before an org's reload installs every other org and leaves that one; an org
    reload that started before a whole load leaves what the whole load installed."""
    store.blacklist.extend([_pattern("o1", "org"), _pattern("p1", "org", org="p")])
    rows = bl._repo.active_patterns
    hold, holding = asyncio.Event(), asyncio.Event()

    async def held(**kwargs: Any) -> Any:
        read = await rows(**kwargs)  # the rows as they were when the read started
        holding.set()
        await hold.wait()
        return read

    monkeypatch.setattr(bl._repo, "active_patterns", held)
    whole = asyncio.create_task(bl._refresh_cache())
    await holding.wait()
    monkeypatch.setattr(bl._repo, "active_patterns", rows)
    store.blacklist.extend([_pattern("o2", "namespace"), _pattern("p2", "namespace", org="p")])
    await bl._refresh_orgs({"o": 1})
    hold.set()
    await whole
    assert [p.pattern_id for p in bl._entry("o").patterns] == ["o2", "o1"]
    assert [p.pattern_id for p in bl._entry("p").patterns] == ["p1"]

    hold, holding = asyncio.Event(), asyncio.Event()
    monkeypatch.setattr(bl._repo, "active_patterns", held)
    org_reload = asyncio.create_task(bl._refresh_orgs({"p": 2}))
    await holding.wait()
    monkeypatch.setattr(bl._repo, "active_patterns", rows)
    store.blacklist.append(_pattern("p3", "namespace", org="p", minute=5))
    await bl._refresh_cache()
    hold.set()
    await org_reload
    assert [p.pattern_id for p in bl._entry("p").patterns] == ["p2", "p3", "p1"]


async def test_a_later_ticket_never_installs_rows_older_than_an_earlier_seed(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two loads of one process: A waits for its generations, B reads 4 and its rows; then
    an add commits at 5, and A reads 5 and the rows with it. B's rows, older than A's seed,
    must not replace A's entry, or a write the generation read finds covered at 5 would be
    checked against the patterns from before it. Each load takes its ticket after its
    generations, so B's is the earlier one."""
    postgres.generations["o"] = 4
    kinds, rows = postgres.kind_rows, bl._repo.active_patterns
    release_a, a_waiting = asyncio.Event(), asyncio.Event()
    release_b, b_read = asyncio.Event(), asyncio.Event()

    async def generations(kind: str, orgs: Any = None) -> Any:
        if not a_waiting.is_set():
            a_waiting.set()
            await release_a.wait()
        return await kinds(kind, orgs)

    async def patterns(**kwargs: Any) -> Any:
        read = await rows(**kwargs)
        if not b_read.is_set():
            b_read.set()
            await release_b.wait()
        return read

    monkeypatch.setattr(pg_generations, "kind_rows", generations)
    monkeypatch.setattr(bl._repo, "active_patterns", patterns)
    a = asyncio.create_task(bl._refresh_cache())
    await a_waiting.wait()
    b = asyncio.create_task(bl._refresh_cache())
    await b_read.wait()
    store.blacklist.append(_pattern("x", "namespace"))
    postgres.generations["o"] = 5
    release_a.set()
    await a
    monkeypatch.setattr(pg_generations, "kind_rows", kinds)
    assert await _check(policy={**SEEN, ("o", "*"): 7}) == "x"  # covered at 5: no reload
    release_b.set()
    await b
    assert await _check(policy={**SEEN, ("o", "*"): 7}) == "x"


async def test_this_process_s_change_reads_its_org_again_alone(
    store: MemoryStore, two_orgs: _Postgres
) -> None:
    store.blacklist.append(_pattern("o-ns", "namespace", minute=3))
    bl.invalidate_cache("o")  # blacklist.add here: the row, then this, then the bump
    assert not bl._dirty
    assert await _check("p") == "p-org"
    assert two_orgs.sent() == ([], [])
    assert await _check() == "o-ns"
    assert two_orgs.sent() == ([], [["o"]])
    assert await _check() == "o-ns"
    assert two_orgs.sent() == ([], [])


async def test_a_write_whose_policy_did_not_move_reads_this_process_s_change(
    store: MemoryStore, postgres: _Postgres
) -> None:
    assert await _check(policy=SEEN) is None
    postgres.sent()
    store.blacklist.append(_pattern("n", "namespace"))
    bl.invalidate_cache("o")
    assert await _check(policy=SEEN) == "n"
    assert postgres.sent() == ([["", "o"]], [["o"]])


async def test_a_reload_that_started_before_this_process_s_change_leaves_it_to_read_again(
    store: MemoryStore, two_orgs: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = bl._repo.active_patterns
    reading = asyncio.Event()

    async def slow(**kwargs: Any) -> Any:
        read = await rows(**kwargs)
        reading.set()
        await asyncio.sleep(0.05)
        return read

    async def add_while_reading() -> None:
        await reading.wait()
        store.blacklist.append(_pattern("o-ns", "namespace", minute=3))
        bl.invalidate_cache("o")

    monkeypatch.setattr(bl._repo, "active_patterns", slow)
    await asyncio.gather(bl._refresh_orgs({"o": 0}), add_while_reading())
    monkeypatch.setattr(bl._repo, "active_patterns", rows)
    assert bl._due({"o": 0}) == {"o": 0}
    assert await _check() == "o-ns"


async def test_a_write_reads_its_org_s_generations_by_key_and_never_the_listener_s(
    store: MemoryStore, postgres: _Postgres
) -> None:
    """From a cache loaded at no generation: one keyed read the first time a policy is
    above what the cache covers, a grant change included, and a reload only of the entry
    whose generation moved."""
    await bl._refresh_cache()
    postgres.sent()
    policy = {("o", "*"): 0, ("", "*"): 3}
    assert await _check(policy=policy) is None
    assert postgres.sent() == ([["", "o"]], [])
    assert await _check(policy=policy) is None
    assert postgres.sent() == ([], [])
    policy[("o", "*")] = 1  # a grant change
    assert await _check(policy=policy) is None
    assert postgres.sent() == ([["", "o"]], [])
    store.blacklist.append(_pattern("n", "namespace"))
    postgres.generations["o"] = 1
    policy[("o", "*")] = 2
    assert await _check(policy=policy) == "n"
    assert postgres.sent() == ([["", "o"]], [["o"]])
    store.blacklist.append(_pattern("g", "global", ns="*"))
    postgres.generations[""] = 1
    policy[("", "*")] = 4
    assert await _check("p", policy={("p", "*"): 0, ("", "*"): 4}) == "g"
    assert postgres.sent() == ([["", "p"]], [["*"]])
    # A notice ahead of the pool: the write trusts what it read by key.
    _listening(o=9)
    policy[("o", "*")] = 3
    assert await _check(policy=policy) == "n"
    assert postgres.sent() == ([["", "o"]], [])


async def test_a_write_at_a_dirty_cache_loads_every_org(
    store: MemoryStore, postgres: _Postgres
) -> None:
    store.blacklist.append(_pattern("n", "namespace"))
    postgres.generations["o"] = 1
    assert await _check(policy=SEEN) == "n"
    # The whole load it shared may have read before the write's capture: it still reads its
    # org's generations by key.
    assert postgres.sent() == ([None, ["", "o"]], [None])


async def test_checks_at_a_dirty_cache_share_one_whole_load(
    store: MemoryStore, postgres: _Postgres
) -> None:
    _listening()
    await asyncio.gather(*(_check() for _ in range(5)), *(_check(policy=SEEN) for _ in range(5)))
    reads, patterns = postgres.sent()
    assert patterns == [None] and reads.count(None) == 1


async def test_checks_of_one_moved_org_share_one_reload(
    store: MemoryStore, two_orgs: _Postgres
) -> None:
    _listening(o=1)
    await asyncio.gather(*(_check() for _ in range(5)))
    assert two_orgs.sent() == ([], [["o"]])


async def test_checks_past_the_interval_share_one_generation_read(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """In a process without a fresh listener, checks that arrive while the pool read of the
    generations is in flight wait for it instead of sending their own."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(bl.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(bl.settings, "blacklist_version_check_interval_seconds", 2.0)
    assert await _check() is None
    postgres.sent()
    kinds = pg_generations.kind_rows

    async def slow(*args: Any) -> Any:
        await asyncio.sleep(0)  # in flight while the other checks arrive
        return await kinds(*args)

    monkeypatch.setattr(pg_generations, "kind_rows", slow)
    clock["t"] += 2.0
    await asyncio.gather(*(_check() for _ in range(10)))
    assert postgres.sent() == ([None], [])


async def test_the_reads_checks_share_run_outside_the_first_check_s_blocks(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A whole load, an org reload and the pool read of the generations answer every check
    that joins them, so none runs in the `stops_when_cut()` block of the check that started
    it."""
    from server.core import ch

    cut: list[bool] = []
    rows, kinds = bl._repo.active_patterns, pg_generations.kind_rows

    async def _rows(**kwargs: Any) -> Any:
        cut.append(ch._stops_when_cut_var.get())
        return await rows(**kwargs)

    async def _kinds(*args: Any) -> Any:
        cut.append(ch._stops_when_cut_var.get())
        return await kinds(*args)

    monkeypatch.setattr(bl._repo, "active_patterns", _rows)
    monkeypatch.setattr(pg_generations, "kind_rows", _kinds)
    _listening()
    with ch.stops_when_cut():
        await _check()  # a whole load: the generations, then the rows
        _listening(o=1)
        await _check()  # a reload of 'o'
        grant_cache.clear()
        await _check()  # no listener: the pool read
    assert postgres.sent() == ([None, None], [None, ["o"]])
    assert cut == [False] * 4


@pytest.mark.parametrize("listener", ["fresh", "none"])
async def test_under_postgres_the_ttl_bounds_a_change_whose_generation_did_not_move(
    store: MemoryStore, postgres: _Postgres, monkeypatch: pytest.MonkeyPatch, listener: str
) -> None:
    """A pattern whose bump failed after its row was written moves no generation: every
    check reads it once the cache's TTL passed, and none reads the watermark."""
    if listener == "fresh":
        _listening()
    assert await _check(policy=SEEN) is None
    store.blacklist.append(_pattern("n", "namespace"))
    assert await _check(policy=SEEN) is None
    assert await _check() is None
    monkeypatch.setattr(
        bl, "_loaded_at", bl._loaded_at - bl.settings.blacklist_cache_ttl_seconds - 1
    )
    assert await _check() == "n"
    assert await _check(policy=SEEN) == "n"


async def test_a_moved_policy_restarts_the_write_and_leaves_the_patterns_cached(
    store: MemoryStore, postgres: _Postgres
) -> None:
    """A commit that found its policy moved starts the write over; its next pass captures
    the moved policy, and with only a grant moved its check reads the generations by key
    and no pattern."""
    assert await _check(policy=SEEN) is None
    postgres.sent()
    cache, installed = dict(bl._cache), bl._installed
    with pytest.raises(pg_memory.HeadMoved):
        pg_admission.restart_on_policy({("o", "*"): 1})
    assert not bl._dirty and bl._changed == {}
    assert (bl._cache, bl._installed) == (cache, installed)
    assert await _check(policy={**SEEN, ("o", "*"): 1}) is None
    assert postgres.sent() == ([["", "o"]], [])
