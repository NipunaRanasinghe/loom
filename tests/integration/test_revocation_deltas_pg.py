"""Revocation delta reads under the Postgres authority, on a real Postgres (LOOM_PG_DSN),
each test in a database of its own (`server/auth/revocation.py` over
`server/auth/pg_revocation.py`): a writer holds the revocation counter until it commits, so
seqs commit in order and a rolled-back seq is handed out again; another process's
revocations, cutoffs and owed revocations reach a process at its next delta; a steady
refresh is one statement on the two seq indexes that returns only the rows the process keeps
to check it by; a burst is read in pages; a failover that lost commits makes a full read,
and the newest revocation written again does not, even in a process that booted after one
key took most seqs; and a row the upgrade copied (seq 0) is in the snapshot after boot."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.auth import oauth_store, pg_revocation, revocation
from server.core import pg
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

# A revocation that takes the next seq in its writer's transaction, as every write does.
_TAKE = (
    pg_revocation.NEXT_SEQ + "INSERT INTO loom.revoked_tokens "
    "(kind, key, folded, expires_at, version, seq) "
    "VALUES ('subject_or_jti', $1, lower($1), '2105-12-31', 1, (SELECT seq FROM s)) RETURNING seq"
)
_STATE = ("_revoked_jtis", "_revoked_folded", "_revoked_before", "_cut_off", "_pg", "_loaded")


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's pool on a migrated database of the test's own, a connection to it, and a
    process that has not read the revocations yet, put back afterwards."""
    import asyncpg

    for name in _STATE:
        monkeypatch.setattr(revocation, name, getattr(revocation, name))
    revocation._install(revocation._Snapshot())
    revocation._loaded = False

    @contextlib.asynccontextmanager
    async def unserialized(subject: str) -> AsyncIterator[None]:
        yield

    monkeypatch.setattr(revocation, "subject_change", unserialized)
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> dict[str, int]:
    """How many full reads and delta pages this test's refreshes made."""
    counts = {"full": 0, "delta": 0}
    full_read, delta = pg_revocation.full_read, pg_revocation.delta

    async def counted_full_read(*args: Any) -> Any:
        counts["full"] += 1
        return await full_read(*args)

    async def counted_delta(*args: Any) -> Any:
        counts["delta"] += 1
        return await delta(*args)

    monkeypatch.setattr(pg_revocation, "full_read", counted_full_read)
    monkeypatch.setattr(pg_revocation, "delta", counted_delta)
    return counts


@contextlib.contextmanager
def another_process() -> Iterator[None]:
    """The block runs as another process that has not read the revocations yet; this one's
    snapshot is left as it was."""
    saved = {name: getattr(revocation, name) for name in _STATE}
    revocation._install(revocation._Snapshot())
    revocation._loaded = False
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(revocation, name, value)


async def _waiting_on_a_lock(admin: Any, pid: int) -> bool:
    return bool(
        await admin.fetchval(
            "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = $1", pid
        )
    )


async def test_seqs_commit_in_order_and_a_rolled_back_seq_is_handed_out_again(
    admin: Any, reads: dict[str, int]
) -> None:
    import asyncpg

    u = uuid.uuid4().hex[:8]
    await revocation.revoke(f"first-{u}", reason="", revoked_by="cli")
    await revocation.refresh()
    first, second = [await asyncpg.connect(settings.pg_dsn) for _ in range(2)]
    try:
        writing = first.transaction()
        await writing.start()
        asked = await first.fetchval(_TAKE, f"a-{u}")
        later = asyncio.create_task(second.fetchval(_TAKE, f"b-{u}"))
        pid = second.get_server_pid()
        for _ in range(100):
            if await _waiting_on_a_lock(admin, pid):
                break
            await asyncio.sleep(0.05)
        assert await _waiting_on_a_lock(admin, pid) and not later.done()
        await revocation.refresh()  # neither is visible yet: nothing past the first
        assert not revocation.is_revoked(f"a-{u}") and revocation._pg.seq == 1
        await writing.commit()
        assert await later == asked + 1
        await revocation.refresh()
        assert revocation.is_revoked(f"a-{u}") and revocation.is_revoked(f"b-{u}")
        assert revocation._pg.seq == asked + 1
        # A rolled-back writer's seq is the next writer's: no gap.
        undone = first.transaction()
        await undone.start()
        assert await first.fetchval(_TAKE, f"gone-{u}") == asked + 2
        await undone.rollback()
        await revocation.revoke(f"next-{u}", reason="", revoked_by="cli")
        assert await admin.fetchval("SELECT seq FROM loom.revocation_seq") == asked + 2
    finally:
        await first.close()
        await second.close()
    with another_process():
        await revocation.refresh()
        assert revocation.is_revoked(f"next-{u}") and not revocation.is_revoked(f"gone-{u}")
    assert reads["full"] == 2


async def test_another_processs_revocations_reach_its_next_delta(
    admin: Any, reads: dict[str, int]
) -> None:
    u = uuid.uuid4().hex[:8]
    at = datetime.now(UTC).replace(microsecond=0)
    await revocation.revoke(f"first-{u}", reason="", revoked_by="cli")
    await revocation.refresh()
    with another_process():
        await revocation.revoke(f"tok-{u}", reason="leaked", revoked_by="cli")
        await revocation.cut_off(f"cut-{u}\ud800", issued_before=at, reason="", revoked_by="")
        await revocation.record_cutoff(
            revocation.org_admin_key("acme", f"adm-{u}"),
            issued_before=at,
            reason="",
            revoked_by="",
        )
        await oauth_store.ClickHouseStore().owe_revocation(f"fam-{u}", "replay")
    assert not revocation.is_revoked(f"tok-{u}")
    await revocation.refresh()
    assert reads == {"full": 1, "delta": 2}
    iat = int(at.timestamp())
    assert revocation.is_revoked(f"tok-{u}") and revocation.is_revoked(f"fam-{u}")
    assert revocation.is_revoked(f"cut-{u}\ud800", issued_at=iat - 1)
    assert not revocation.is_revoked(f"cut-{u}\ud800", issued_at=iat)
    org_admin = revocation.org_admin_key("acme", f"adm-{u}")
    assert revocation.is_revoked(org_admin, issued_at=iat - 1)
    assert revocation._pg.seq == 5


async def _seed(admin: Any, n: int, *, owed: int = 0, grants: int = 0) -> None:
    """`n` revocations, `owed` owed ones and `grants` refresh grants, the revocations taking
    the next seqs in one statement, as `n` writes in a row would."""
    await admin.execute(
        "WITH s AS (INSERT INTO loom.revocation_seq AS c (seq) VALUES ($1) "
        "ON CONFLICT (one) DO UPDATE SET seq = c.seq + $1 RETURNING c.seq) "
        "INSERT INTO loom.revoked_tokens (kind, key, folded, expires_at, version, seq) "
        "SELECT 'subject_or_jti', 'seeded-' || g, 'seeded-' || g, '2105-12-31', 1, "
        "(SELECT seq FROM s) - $1 + g "
        "FROM generate_series(1, $1) g",
        n,
    )
    await admin.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, expires_at) "
        "SELECT '', 'revocation_owed', 'owed-' || g, 4000000000 FROM generate_series(1, $1) g",
        owed,
    )
    await admin.execute(
        "INSERT INTO loom.oauth_state (org, record_type, id, expires_at, seq) "
        "SELECT 'acme', 'session_refresh', 'grant-' || g, 4000000000, g "
        "FROM generate_series(1, $1) g",
        grants,
    )
    await admin.execute("ANALYZE loom.revoked_tokens; ANALYZE loom.oauth_state")


async def test_a_steady_refresh_is_one_statement_on_both_seq_indexes(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _seed(admin, 20_000, owed=5_000, grants=20_000)
    await revocation.refresh()
    sent: list[tuple[str, tuple[Any, ...]]] = []
    fetch = pg.fetch

    async def recorded(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", recorded)
    await revocation.refresh()
    (sql, args), *rest = sent
    first = 20_000 - revocation._KEPT + 1
    assert rest == [] and args == (first, 10_000)
    rows = await admin.fetch(sql, *args)
    # the rows it keeps alone
    assert [r["key"] for r in rows] == [f"seeded-{n}" for n in range(first, 20_001)]
    plan = "\n".join(r[0] for r in await admin.fetch("EXPLAIN " + sql, *args))
    assert "Index Scan using revoked_tokens_seq" in plan, plan
    assert "oauth_state_owed_seq" in plan, plan
    # The counter's one row is read whole; neither table is.
    assert "Seq Scan on revoked_tokens" not in plan and "Seq Scan on oauth_state" not in plan


async def test_a_burst_is_read_in_pages(admin: Any, reads: dict[str, int]) -> None:
    await revocation.revoke("first", reason="", revoked_by="cli")
    await revocation.refresh()
    deltas = reads["delta"]
    await _seed(admin, 25_000)
    await revocation.refresh()
    assert reads["delta"] - deltas == 3 and reads["full"] == 1
    assert all(revocation.is_revoked(f"seeded-{n}") for n in range(1, 25_001))
    assert revocation._pg.seq == 25_001


async def test_a_failover_that_lost_commits_makes_a_full_read(
    admin: Any, reads: dict[str, int]
) -> None:
    for n in range(5):
        await revocation.revoke(f"tok-{n}", reason="", revoked_by="cli")
    await revocation.refresh()  # applied through seq 5
    # The new primary lacks the commits after seq 2.
    await admin.execute("DELETE FROM loom.revoked_tokens WHERE seq > 2")
    await admin.execute("UPDATE loom.revocation_seq SET seq = 2")
    with another_process():
        for n in range(3):
            await revocation.revoke(f"new-{n}", reason="", revoked_by="cli")
    await revocation.refresh()
    assert reads["full"] == 2
    assert all(revocation.is_revoked(f"new-{n}") for n in range(3))
    assert not revocation.is_revoked("tok-3") and not revocation.is_revoked("tok-4")


async def test_a_lost_revocation_lifted_by_a_past_expiry_makes_a_full_read(
    admin: Any, reads: dict[str, int]
) -> None:
    await revocation.revoke("tok", expires_at=datetime.now(UTC) + timedelta(days=30))
    for n in range(revocation._KEPT):  # tok below the rows the process keeps
        await revocation.revoke(f"tok-{n}")
    await revocation.refresh()
    held = await admin.fetchrow(
        "SELECT expires_at, version, seq FROM loom.revoked_tokens WHERE key = 'tok'"
    )
    # An expiry further back than the sweep keeps a row is stored as the write's time.
    lifted = await revocation.revoke("tok", expires_at=datetime.now(UTC) - timedelta(days=11))
    assert lifted["expires_at"] > datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    await revocation.refresh()
    assert not revocation.is_revoked("tok")
    # The new primary lacks the lift, and the writes since leave its seq.
    await admin.execute(
        "UPDATE loom.revoked_tokens SET expires_at = $1, version = $2, seq = $3 WHERE key = 'tok'",
        *held,
    )
    await admin.execute("UPDATE loom.revocation_seq SET seq = seq - 1")
    with another_process():
        await revocation.revoke("bob")
        await revocation.revoke("bob")
    await revocation.refresh()
    assert reads["full"] == 2 and revocation.is_revoked("tok")


async def test_the_newest_revocation_written_again_costs_no_full_read(
    admin: Any, reads: dict[str, int]
) -> None:
    await revocation.revoke("first", reason="", revoked_by="cli")
    await revocation.revoke("tok", reason="", revoked_by="cli")
    await revocation.refresh()
    with another_process():
        await revocation.revoke("tok", reason="again", revoked_by="cli")  # leaves seq 2
    await revocation.refresh()
    assert reads["full"] == 1 and revocation._pg.seq == 3 and revocation.is_revoked("tok")


async def test_a_process_booted_after_one_key_was_written_again_and_again_keeps_its_deltas(
    admin: Any, reads: dict[str, int]
) -> None:
    await revocation.revoke("first", reason="", revoked_by="cli")
    for _ in range(20):
        await revocation.revoke("tok", reason="", revoked_by="cli")
    await revocation.refresh()
    # The last row of each key, not the rows at the last seqs, which hold "tok" alone.
    assert [(row.key, row.seq) for row in revocation._pg.kept] == [("first", 1), ("tok", 21)]
    with another_process():
        await revocation.revoke("tok", reason="again", revoked_by="cli")  # leaves seq 21
    await revocation.refresh()
    assert reads["full"] == 1 and revocation._pg.seq == 22 and revocation.is_revoked("tok")


async def test_a_copied_row_is_in_the_snapshot_after_boot(
    admin: Any, reads: dict[str, int]
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    page = [
        {
            "jti": "copied\x00",
            "revoked_at": now,
            "expires_at": datetime(2105, 12, 31),
            "reason": "",
            "revoked_by": "",
            "issued_before": None,
            "version": 3,
        }
    ]
    async with pg.connection() as conn:
        await pg_revocation.copy_rows(conn, page)
    assert await admin.fetchval("SELECT seq FROM loom.revoked_tokens") == 0
    await revocation.refresh()
    assert revocation.is_revoked("copied\x00")
    with another_process():
        await revocation.revoke("later", reason="", revoked_by="cli")
    await revocation.refresh()  # the counter moved past a seq no row held: a full read
    await revocation.refresh()
    assert revocation.is_revoked("copied\x00") and revocation.is_revoked("later")
    assert reads["full"] == 2
