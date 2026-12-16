"""Revocation delta reads under the Postgres authority (`server/auth/revocation.py` over
`server/auth/pg_revocation.py`'s `full_read` and `delta`): a refresh applies only the rows
written since the last seq it read, in place; a full read runs at boot, every
`jwt_revocation_full_read_seconds` and whenever the delta cannot be trusted (the counter
fell back, another row holds a seq the snapshot read, a row it kept left its seq before the
sweep could delete it with its key not written again, or every row it kept left), and keeps
this process's writes made while it is in flight. The store here is a fake that hands out
seqs as `loom.revocation_seq` does; tests/integration/test_revocation_deltas_pg.py runs the
same on a real Postgres. Under ClickHouse-only every refresh still reads in full."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.auth import pg_revocation, revocation
from server.auth.revocation import CUTOFF_PREFIX, SCIM_PREFIX, Revocation
from server.core import pg
from server.settings import settings
from tests.unit.clock_fake import ManualClock

NEVER = datetime(2105, 12, 31, tzinfo=UTC).timestamp()


class _Store:
    """`loom.revoked_tokens` and the owed revocations of `loom.oauth_state`, one row per
    (table, key), each write taking the next value of the counter as its seq."""

    def __init__(self) -> None:
        self.counter = 0
        self.rows: dict[tuple[str, str], Revocation] = {}
        self.written: list[Revocation] = []  # every write, for a failover to roll back
        self.full_reads = 0
        self.deltas = 0
        # Awaited by a full read once it has read its rows, and by a delta before it reads.
        self.hold_full: asyncio.Event | None = None
        self.hold_delta: asyncio.Event | None = None
        self.full_read_paused = asyncio.Event()
        self.delta_held = asyncio.Event()

    def write(
        self, key: str, cutoff: int | None = None, expires: float = NEVER, *, owed: bool = False
    ) -> Revocation:
        self.counter += 1
        table = "oauth_state" if owed else "revoked_tokens"
        old = self.rows.get((table, key))
        version = 0 if owed else max(time.time_ns(), old.version + 1 if old else 0)
        if not owed:  # an expiry already past is stored as the write's time
            expires = max(expires, time.time())
        row = Revocation(table, key, cutoff, expires, version, self.counter)
        self.rows[(table, key)] = row
        self.written.append(row)
        return row

    def copy(self, key: str) -> None:
        """A row the upgrade's boot copied: seq 0."""
        self.rows[("revoked_tokens", key)] = Revocation("revoked_tokens", key, None, NEVER, 1, 0)

    def lose_after(self, seq: int) -> None:
        """A failover that lost every commit after `seq`: a key written again since holds
        its earlier row again."""
        self.written = [r for r in self.written if r.seq <= seq]
        self.rows = {k: r for k, r in self.rows.items() if r.seq <= seq}
        for row in self.written:  # in seq order, so each key ends at its last kept write
            self.rows[(row.table, row.key)] = row
        self.counter = seq

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(pg_revocation, "full_read", self.full_read)
        monkeypatch.setattr(pg_revocation, "delta", self.delta)
        monkeypatch.setattr(pg_revocation, "write", self.write_row)

    async def full_read(
        self, apply: Callable[[Revocation], None], count: int
    ) -> tuple[int, list[Revocation]]:
        self.full_reads += 1
        seq, rows = self.counter, list(self.rows.values())  # its snapshot
        for row in rows:
            if row.expires > time.time():
                apply(row)
        if self.hold_full is not None:
            self.full_read_paused.set()
            await self.hold_full.wait()
        top = sorted((r for r in rows if r.seq > 0), key=lambda r: r.seq)
        return seq, top[-count:]

    async def delta(self, after: int, limit: int) -> tuple[int, list[Revocation]]:
        if self.hold_delta is not None:
            self.delta_held.set()
            await self.hold_delta.wait()
        self.deltas += 1
        rows = sorted((r for r in self.rows.values() if r.seq >= after), key=lambda r: r.seq)
        return self.counter, rows[:limit]

    async def write_row(self, key: str, **row: Any) -> dict[str, Any]:
        """`pg_revocation.write`: the row as stored, as the revocation module reads it."""
        cutoff = row["issued_before"]
        stored = self.write(key, None if cutoff is None else int(cutoff.timestamp()))
        return {
            "jti": key,
            "revoked_at": datetime.now(UTC).replace(tzinfo=None),
            "expires_at": row["expires_at"],
            "reason": row["reason"],
            "revoked_by": row["revoked_by"],
            "issued_before": cutoff,
            "version": stored.version,
        }


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch) -> _Store:
    """The Postgres authority, a fake store, and a process that has not read it yet."""
    monkeypatch.setattr(settings, "storage_authority", "postgres")

    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a ClickHouse statement under the Postgres authority")

    monkeypatch.setattr("server.core.ch.get_client", refuse)
    for name, empty in (
        ("_revoked_jtis", frozenset()),
        ("_revoked_folded", frozenset()),
        ("_revoked_before", {}),
        ("_cut_off", {}),
        ("_pg", revocation._Snapshot()),
        ("_loaded", False),
        ("_loaded_at", 0.0),
    ):
        monkeypatch.setattr(revocation, name, empty)

    @contextlib.asynccontextmanager
    async def unserialized(subject: str) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(revocation, "subject_change", unserialized)
    fake = _Store()
    fake.install(monkeypatch)
    return fake


@contextlib.contextmanager
def another_process() -> Iterator[None]:
    """The block runs as another process: its own snapshot, put back after."""
    names = ("_revoked_jtis", "_revoked_folded", "_revoked_before", "_cut_off", "_pg")
    names += ("_loaded", "_loaded_at")
    saved = {name: getattr(revocation, name) for name in names}
    revocation._install(revocation._Snapshot())
    revocation._loaded = False
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(revocation, name, value)


# -- deltas --------------------------------------------------------------------------------


async def test_another_processs_revocation_cutoff_and_owed_revocation_reach_its_next_delta(
    store: _Store,
) -> None:
    store.write("tok-0")
    await revocation.refresh()
    assert store.full_reads == 1 and revocation.is_revoked("tok-0")
    at = int(time.time())
    store.write("tok-1")
    store.write(CUTOFF_PREFIX + "carol", at)
    store.write("fam-1", owed=True)
    await revocation.refresh()
    assert store.full_reads == 1
    assert revocation.is_revoked("tok-1") and revocation.is_revoked("fam-1")
    assert revocation.is_revoked("carol", issued_at=at - 1)
    assert not revocation.is_revoked("carol", issued_at=at)


async def test_a_steady_refresh_reads_once_and_applies_nothing(store: _Store) -> None:
    store.write("tok-0")
    await revocation.refresh()
    deltas, held = store.deltas, revocation._pg
    for _ in range(3):
        await revocation.refresh()
    assert store.deltas == deltas + 3 and store.full_reads == 1
    assert revocation._pg is held and revocation._pg.seq == 1


async def test_a_lapsing_key_leaves_the_snapshot_at_its_expiry_with_no_read(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = ManualClock(t=time.time())
    monkeypatch.setattr(revocation.time, "time", clock.time)
    store.write("tok-0")
    store.write("tok-1", expires=clock.t + 60)
    await revocation.refresh()
    assert revocation.is_revoked("tok-1")

    async def down(*_: Any) -> Any:
        raise ConnectionError("Postgres went away")

    monkeypatch.setattr(pg_revocation, "delta", down)
    clock.advance(60)
    await revocation.refresh()
    assert not revocation.is_revoked("tok-1") and revocation.is_revoked("tok-0")


async def test_a_delta_row_below_a_version_written_here_is_skipped(store: _Store) -> None:
    store.write("tok-0")
    await revocation.refresh()
    # A delta in flight brings bob's earlier row, a cutoff, after this process wrote him
    # outright.
    earlier = store.write("bob", int(time.time()))
    revocation.remember_row(
        {
            "jti": "bob",
            "issued_before": None,
            "expires_at": datetime(2105, 12, 31),
            "version": earlier.version + 1,
        }
    )
    await revocation.refresh()
    assert revocation.is_revoked("bob") and store.full_reads == 1


async def test_spellings_stay_revoked_while_one_outright_key_folds_to_them(store: _Store) -> None:
    store.write("Bob")
    store.write("bob")
    await revocation.refresh()
    store.write("Bob", int(time.time()))  # narrowed to a cutoff
    await revocation.refresh()
    assert revocation.revoked_outright_any_case("BOB")
    store.write("bob", int(time.time()))
    await revocation.refresh()
    assert not revocation.revoked_outright_any_case("BOB")


async def test_a_burst_is_read_in_pages(store: _Store) -> None:
    store.write("tok-0")
    await revocation.refresh()
    for n in range(25_000):
        store.write(f"burst-{n}")
    deltas = store.deltas
    await revocation.refresh()
    assert store.deltas - deltas == 3 and store.full_reads == 1
    assert all(revocation.is_revoked(f"burst-{n}") for n in range(25_000))
    assert revocation._pg.seq == 25_001


async def test_a_copied_row_is_in_every_processs_snapshot_after_boot(store: _Store) -> None:
    store.copy("copied")
    await revocation.refresh()
    assert revocation.is_revoked("copied")
    with another_process():
        await revocation.refresh()
        assert revocation.is_revoked("copied")
    # A copied row holds no seq: with none written since, a refresh only reads the counter.
    deltas = store.deltas
    await revocation.refresh()
    assert store.full_reads == 2 and store.deltas == deltas + 1
    assert revocation.is_revoked("copied")


# -- full reads ----------------------------------------------------------------------------


async def test_a_counter_below_the_last_seq_read_makes_a_full_read(store: _Store) -> None:
    for n in range(3):
        store.write(f"tok-{n}")
    await revocation.refresh()
    store.lose_after(1)
    await revocation.refresh()
    assert store.full_reads == 2
    assert revocation.is_revoked("tok-0") and not revocation.is_revoked("tok-2")


@pytest.mark.parametrize("retry", [False, True])
async def test_a_failover_that_lost_commits_is_found_once_new_writes_take_their_seqs(
    store: _Store, retry: bool
) -> None:
    for n in range(5):
        store.write(f"tok-{n}")
    await revocation.refresh()  # applied through L = 5
    store.lose_after(2)  # S = 2
    store.write("new-3")
    store.write("new-4")
    # The seq this process last read, taken by another write, or by a retry of the lost
    # write of the same key, at a later version.
    store.write("tok-4" if retry else "new-5")
    assert store.counter == revocation._pg.seq
    await revocation.refresh()
    assert store.full_reads == 2
    assert revocation.is_revoked("new-3") and revocation.is_revoked("new-4")
    assert not revocation.is_revoked("tok-3")


async def test_a_failover_whose_new_writes_left_the_lost_seqs_makes_a_full_read(
    store: _Store,
) -> None:
    for n in range(5):
        store.write(f"tok-{n}")
    await revocation.refresh()
    store.lose_after(2)
    # Each write that took a lost seq is written again, so every row up to the last seq this
    # process read is one it read; the lost rows it kept are neither there nor read.
    for n in range(3):
        store.write(f"new-{n}")
    for n in range(3):
        store.write(f"new-{n}", int(time.time()))
    await revocation.refresh()
    assert store.full_reads == 2
    assert not revocation.is_revoked("tok-3") and revocation.is_revoked("new-0", issued_at=0)


@pytest.mark.parametrize("how", ["written again", "swept", "swept owed"])
async def test_the_newest_row_leaving_its_seq_costs_no_caught_up_process_a_full_read(
    store: _Store, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    clock = ManualClock(t=time.time())
    monkeypatch.setattr(revocation.time, "time", clock.time)
    store.write("tok-0")
    owed = how == "swept owed"
    key = "fam-1" if owed else SCIM_PREFIX + "bob"
    newest = store.write(key, expires=clock.t + 60, owed=owed)
    await revocation.refresh()
    with another_process():
        await revocation.refresh()  # both hold the same last rows
        other = revocation._pg
    if how == "written again":
        store.write(key, int(clock.t))  # reactivated: narrowed to a cutoff
    else:
        # The sweep deletes a revocation ten days past its expiry, an owed one past it.
        clock.advance(61 + (0 if owed else pg_revocation.KEPT_DAYS * 86_400))
        del store.rows[(newest.table, key)]
    await revocation.refresh()
    assert not revocation.is_revoked(key, issued_at=int(clock.t))
    with another_process():
        revocation._install(other)
        revocation._loaded = True
        await revocation.refresh()
        assert not revocation.is_revoked(key, issued_at=int(clock.t))
    assert store.full_reads == 2  # each process's boot


@pytest.mark.parametrize("lapse", [60, -11 * 86_400], ids=["soon", "past-the-retention"])
async def test_a_lost_revocation_that_lapsed_since_makes_a_full_read(
    store: _Store, monkeypatch: pytest.MonkeyPatch, lapse: int
) -> None:
    clock = ManualClock(t=time.time())
    monkeypatch.setattr(revocation.time, "time", clock.time)
    store.write("tok", expires=clock.t + 30 * 86_400)  # below the rows the process keeps
    for n in range(revocation._KEPT):
        store.write(f"tok-{n}")
    await revocation.refresh()
    # Lifted soon, or at once by an expiry given further back than the sweep keeps a row.
    shorter = store.write("tok", expires=clock.t + lapse)
    await revocation.refresh()
    store.lose_after(shorter.seq - 1)  # a failover: tok holds its 30-day revocation again
    clock.advance(61)  # the lost one lapsed, so the snapshot drops tok
    store.write(SCIM_PREFIX + "bob")  # deactivated, taking the lost seq,
    store.write(SCIM_PREFIX + "bob", int(clock.t))  # then reactivated past it
    await revocation.refresh()
    assert store.full_reads == 2 and revocation.is_revoked("tok")


async def test_one_key_written_again_and_again_costs_no_full_read(store: _Store) -> None:
    store.write("tok-0")
    await revocation.refresh()
    for _ in range(revocation._KEPT + 2):
        store.write(CUTOFF_PREFIX + "carol", int(time.time()))
        await revocation.refresh()
    assert store.full_reads == 1 and revocation._pg.seq == revocation._KEPT + 3


async def test_a_process_booted_after_one_key_was_written_again_and_again_keeps_its_deltas(
    store: _Store,
) -> None:
    store.write("tok-0")
    for _ in range(revocation._KEPT + 4):
        store.write(CUTOFF_PREFIX + "carol", int(time.time()))
    await revocation.refresh()
    assert [row.key for row in revocation._pg.kept] == ["tok-0", CUTOFF_PREFIX + "carol"]
    store.write(CUTOFF_PREFIX + "carol", int(time.time()))
    await revocation.refresh()
    assert store.full_reads == 1 and revocation.is_revoked("carol", issued_at=0)


async def test_every_kept_row_leaving_between_two_reads_makes_a_full_read(
    store: _Store,
) -> None:
    for n in range(3):
        store.write(f"tok-{n}")
    await revocation.refresh()
    at = int(time.time())
    for n in range(3):
        store.write(f"tok-{n}", at)
    await revocation.refresh()
    assert store.full_reads == 2
    assert not any(revocation.is_revoked(f"tok-{n}", issued_at=at) for n in range(3))


async def test_a_write_here_during_a_full_read_holds_through_the_install(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.write("tok-0")
    await revocation.refresh()
    monkeypatch.setattr(settings, "jwt_revocation_full_read_seconds", 1e-9)  # due at once
    store.hold_full = asyncio.Event()
    deltas = store.deltas
    read = asyncio.create_task(revocation.refresh())
    await store.full_read_paused.wait()  # its snapshot taken
    await revocation.revoke("tok-late", reason="leaked", revoked_by="cli")
    assert revocation.is_revoked("tok-late")
    store.hold_delta = asyncio.Event()
    store.hold_full.set()
    await store.delta_held.wait()
    # Installed, before the delta from its seq has read the write.
    assert revocation._queued is None and revocation._pg.seq == 1
    assert store.deltas == deltas and revocation.is_revoked("tok-late")
    store.hold_delta.set()
    await read
    assert store.deltas == deltas + 1 and store.full_reads == 2 and revocation._pg.seq == 2


async def test_the_hourly_full_read_drops_a_key_no_row_holds(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    store.write("lost")
    for n in range(revocation._KEPT):
        store.write(f"tok-{n}")
    clock = ManualClock(t=time.monotonic())
    monkeypatch.setattr(revocation.time, "monotonic", clock.monotonic)
    await revocation.refresh()
    del store.rows[("revoked_tokens", "lost")]  # below the rows kept: no delta sees it go
    clock.advance(3599)
    await revocation.refresh()
    assert revocation.is_revoked("lost") and store.full_reads == 1
    clock.advance(1)  # jwt_revocation_full_read_seconds since the boot's
    await revocation.refresh()
    assert store.full_reads == 2 and not revocation.is_revoked("lost")
    assert revocation.is_revoked("tok-0")


async def test_an_outage_past_the_max_stale_refuses_every_bearer_and_recovers(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import jwt

    store.write("tok-0")
    await revocation.refresh()
    claims = {"jti": "j", "sub": "s", "iat": int(time.time())}
    jwt._check_not_revoked(claims)

    async def down(*_: Any) -> Any:
        raise ConnectionError("Postgres went away")

    with monkeypatch.context() as outage:
        outage.setattr(pg_revocation, "delta", down)
        await revocation.refresh()
        jwt._check_not_revoked(claims)
        monkeypatch.setattr(revocation, "_loaded_at", time.monotonic() - 10_000)
        await revocation.refresh()
        with pytest.raises(jwt.RevocationUnavailable):
            jwt._check_not_revoked(claims)
    await revocation.refresh()
    jwt._check_not_revoked(claims)
    assert store.full_reads == 1


# -- ClickHouse-only -----------------------------------------------------------------------


async def test_clickhouse_only_reads_in_full_and_keeps_its_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(revocation, "_recent", [])
    held = revocation._pg
    sent: list[str] = []

    class _Client:
        async def query_all(self, sql: str, **_: Any) -> list[dict[str, Any]]:
            sent.append(sql)
            return [{"jti": SCIM_PREFIX + "bob", "issued_before": None, "version": 2}]

    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres statement under ClickHouse-only")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "connection"):
        monkeypatch.setattr(pg, name, refuse)
    monkeypatch.setattr("server.core.ch.get_client", lambda: _Client())
    await revocation.refresh()
    await revocation.refresh()
    assert len(sent) == 2 and "FROM loom.revoked_tokens FINAL" in sent[0]
    assert revocation._revoked_jtis == frozenset({SCIM_PREFIX + "bob"})
    assert isinstance(revocation._revoked_jtis, frozenset) and revocation._pg is held
    revocation.revoked_here("fam-1")
    assert revocation._recent and revocation._pg is held
