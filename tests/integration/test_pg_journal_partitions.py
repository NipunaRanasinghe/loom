"""The memory journal's partition worker on a Postgres database of the test's own
(LOOM_PG_DSN; server/memory/workers/pg_journal_partitions.py): the partitions 48 hours ahead
with the journal's keys and settings, a partition added beside an open write, one refused
while the journal's lock is held and added by the next pass, a table left out of the journal
attached again, the partitions past the horizon dropped beside an open read with each
namespace's floor raised, a delivery's row carried forward before its partition is dropped,
a marked revision and a row delivered late carried forward, each beside a redaction or a
purge of it, the late row also beside an org's deletion and with its stamp, an org
deletion's batch read on from its cursor in key order, the boot's pointing of an older
build's delivery beside a redaction, the lost-version rule across a key's memories, a
reconcile that cannot count a write a drop took, a pending detach finished before an older
partition's, and two passes at once."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any

import pytest

from server.core import pg, settings_overrides
from server.erasure.store import org_scope
from server.memory.store import pg_journal
from server.memory.workers import pg_journal_partitions
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    import asyncpg

    async with own_database(journal=False) as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "cell", "")
        # An hour of horizon: a partition two hours old is past it. The pass drops only
        # once the process adopted the deployment's overrides, as a server's does at boot.
        monkeypatch.setattr(pg_journal_partitions, "keep", lambda: timedelta(hours=1))
        monkeypatch.setattr(settings_overrides, "adopted", lambda: True)
        c = await asyncpg.connect(target)
        try:
            yield c
        finally:
            await c.close()
            await pg.close_pool()


async def _partitions(conn: Any) -> dict[str, list[str]]:
    rows = await conn.fetch(
        "SELECT c.relname, coalesce(c.reloptions, '{}') AS options FROM pg_inherits i "
        "JOIN pg_class c ON c.oid = i.inhrelid "
        "WHERE i.inhparent = 'loom.memory_journal'::regclass"
    )
    return {r["relname"]: list(r["options"]) for r in rows}


async def _row(conn: Any, committed_at: str, seq: int = 1) -> None:
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        f"payload) VALUES ('o', 'n', {seq}, " + committed_at + ", 'u', 'a', '-', 'k', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}')"
    )


async def _floor(conn: Any) -> int | None:
    return await conn.fetchval(
        "SELECT through_seq FROM loom.memory_journal_floor WHERE org = 'o' AND namespace = 'n'"
    )


async def _past(conn: Any, hours_ago: int) -> tuple[str, datetime]:
    """A partition of the hour `hours_ago` hours before now: its name and a time in it."""
    hour = (await conn.fetchval("SELECT now()") - timedelta(hours=hours_ago)).replace(
        minute=0, second=0, microsecond=0
    )
    name = pg_journal.partition_name(hour)
    await conn.execute(
        f"CREATE TABLE loom.{name} PARTITION OF loom.memory_journal "
        f"FOR VALUES FROM ('{hour.isoformat()}') TO ('{(hour + timedelta(hours=1)).isoformat()}')"
    )
    return name, hour + timedelta(minutes=30)


async def test_a_pass_keeps_48_hours_ahead_and_drops_the_partitions_past_the_horizon(
    conn: Any,
) -> None:
    empty, _ = await _past(conn, 72)
    written, at = await _past(conn, 71)
    await _row(conn, f"'{at.isoformat()}'", seq=7)
    last_hour, _ = await _past(conn, 1)  # inside the horizon: kept
    assert await pg_journal_partitions.run_pass() == {"added": 49, "dropped": 2, "refused": 0}
    now = await conn.fetchval("SELECT now()")
    found = await _partitions(conn)
    wanted = {pg_journal.partition_name(h) for h in pg_journal.hours_ahead(now)}
    assert set(found) == wanted | {last_hour}
    for name in (empty, written):
        assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None
    # The journal may lack every seq the dropped partition held.
    assert await _floor(conn) == 7
    for name in wanted:
        assert found[name] == ["autovacuum_vacuum_insert_threshold=-1"], name
    # The journal's keys reach each partition with the attach.
    first = pg_journal.partition_name(now)
    indexes = await conn.fetch(
        "SELECT pg_get_indexdef(indexrelid) AS d FROM pg_index WHERE indrelid = $1::regclass",
        f"loom.{first}",
    )
    columns = sorted(d["d"].split(" USING btree ")[1] for d in indexes)
    assert columns == [
        "(delivered_at) WHERE (delivered_at IS NOT NULL)",
        "(org, memory_id)",
        "(org, namespace, seq, committed_at)",
        "(org, user_id)",
    ]
    await _row(conn, "now()")
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 1
    # Caught up: the next pass adds and drops nothing.
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 0}
    assert set(await _partitions(conn)) == wanted | {last_hour}


async def test_a_reconcile_cannot_count_a_write_whose_partition_dropped(conn: Any) -> None:
    """The journal is the only dated record of a memory write. Once a write committed after
    an erasure leaves with its partition, the floor's commit time tells the reconcile that
    the journal dropped one: in its namespace's scope, and in every user's of its org, since
    the floor keeps no user."""
    from server.erasure.store import steps_pg

    count, steps = steps_pg.pg_written_after, {"pg_memory.delete"}
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    _, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=4)
    cut = at - timedelta(minutes=10)
    # A floor migration 067 started dates no write.
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) VALUES ('o', 'n', 2)"
    )
    assert await count("o", "user_id", "u", cut, steps) == 1
    assert (await pg_journal_partitions.run_pass())["dropped"] == 1
    assert await _floor(conn) == 4
    assert await count("o", "user_id", "u", cut, steps) is None
    assert await count("o", "user_id", "v", cut, steps) is None
    assert await count("o", "namespace", ["n"], cut, steps) is None
    # Another namespace, a cut at the write, or no memory step: nothing dropped to count.
    assert await count("o", "namespace", ["m"], cut, steps) == 0
    assert await count("o", "user_id", "u", at, steps) == 0
    assert await count("o", "user_id", "u", cut, {"pg_knowledge.delete"}) == 0


async def test_a_row_a_delivery_points_at_is_carried_forward_before_its_partition_drops(
    conn: Any,
) -> None:
    """A delivery still owed when its commit's partition passes the horizon points at a
    copy of its row in the current hour, and the partition is dropped."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=4)
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    before = await conn.fetchrow("SELECT * FROM loom.memory_journal WHERE seq = 4")
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    pointed = await conn.fetchval(
        "SELECT committed_at FROM loom.memory_deliveries WHERE (org, namespace, seq) = "
        "('o', 'n', 4)"
    )
    now = await conn.fetchval("SELECT now()")
    assert now - pointed < timedelta(minutes=5)
    after = await conn.fetchrow(
        "SELECT * FROM loom.memory_journal WHERE (org, namespace, seq, committed_at) = "
        "('o', 'n', 4, $1)",
        pointed,
    )
    assert after is not None
    assert {k: v for k, v in after.items() if k != "committed_at"} == {
        k: v for k, v in before.items() if k != "committed_at"
    }
    assert await _floor(conn) == 4


async def test_a_marked_revision_the_partition_alone_holds_is_carried_forward(
    conn: Any,
) -> None:
    """An unconfirmed marker outlasting its delivery keeps its revision in the journal: the
    drop copies the partition's newest row of the marked seq into the current hour, once,
    and leaves a marked seq a later hour already holds and an unmarked one."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    for seq in (4, 5, 6):
        await _row(conn, f"'{at.isoformat()}'", seq=seq)
    await _row(conn, f"'{(at + timedelta(minutes=5)).isoformat()}'", seq=4)
    await _row(conn, "now()", seq=5)  # a copy in a later hour
    for seq in (4, 5):
        await conn.execute(
            "INSERT INTO loom.memory_unconfirmed (org, namespace, tbl, witness, version, seq) "
            """VALUES ('o', 'n', 'memory', '["a", "u", "-", "k"]', 1, $1)""",
            seq,
        )
    newest = await conn.fetchval(
        "SELECT memory_id FROM loom.memory_journal WHERE seq = 4 ORDER BY committed_at DESC"
    )
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    left = await conn.fetch("SELECT seq, memory_id FROM loom.memory_journal ORDER BY seq")
    assert [(r["seq"], r["memory_id"]) for r in left if r["seq"] == 4] == [(4, newest)]
    assert [r["seq"] for r in left] == [4, 5]
    assert await _floor(conn) == 6


async def test_a_carry_forward_behind_a_redaction_copies_the_row_it_scrubbed(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction holds an owed delivery's lock while it scrubs the delivery's journal
    row. The carry-forward waits for that lock, then copies the row as the redaction left
    it: the delivery points at a scrubbed copy, never at one holding the old text."""
    import asyncpg

    monkeypatch.setattr(pg_journal, "LOCK_TIMEOUT", "10s")
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    _, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=4)
    await conn.execute(
        """UPDATE loom.memory_journal SET payload = '{"row": {"value": "the secret"}}'"""
    )
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', "
        "gen_random_uuid(), 1, '', 't', 'asserted', '{}', '{}')"
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    redaction = await asyncpg.connect(settings.pg_dsn)
    try:
        scrub = redaction.transaction()
        await scrub.start()
        await redaction.execute(
            "SELECT 1 FROM loom.memory_deliveries WHERE (org, namespace, seq) = ('o', 'n', 4) "
            "FOR UPDATE"
        )
        await redaction.execute(
            """UPDATE loom.memory_journal SET payload = '{"row": {"value": "[redacted]"}}' """
            "WHERE seq = 4"
        )
        drop = asyncio.create_task(pg_journal_partitions.run_pass())
        while not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF d%')"
        ):
            assert not drop.done(), drop.result()
            await asyncio.sleep(0.01)
        await scrub.commit()
        assert (await drop)["dropped"] == 1
    finally:
        await redaction.close()
    copies = await conn.fetch(
        "SELECT j.payload->'row'->>'value' AS value FROM loom.memory_journal j "
        "JOIN loom.memory_deliveries d ON (d.org, d.namespace, d.seq, d.committed_at) "
        "= (j.org, j.namespace, j.seq, j.committed_at)"
    )
    assert [c["value"] for c in copies] == ["[redacted]"]


async def test_a_redaction_behind_a_carry_forward_fences_the_delivery_it_moved(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction of a row waits for the lock of its owed delivery while a carry-forward
    points that delivery at a copy of the row. Once the carry-forward commits, the
    redaction still finds the delivery by its seq: it fences it, so a send of the old text
    in flight is waited out, and scrubs the copy too."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE
    from server.memory.store import pg_memory

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    hour = (at - timedelta(minutes=30), at + timedelta(minutes=30))
    memory_id = uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) VALUES ('o', 'n', 4, $1, 'u', 'a', '-', 'k', $2, 1, '', 't', 'asserted', "
        """'{"row": {"value": "the secret", "memory_type": "semantic"}}')""",
        at,
        memory_id,
    )
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', $1, 1, "
        "'', 't', 'asserted', '{}', '{}')",
        memory_id,
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until, "
        "committed_at) VALUES ('o', 'n', 4, 1, now() + interval '1 hour', $1)",
        at,
    )
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        moving = carry.transaction()
        await moving.start()
        await carry.execute(pg_journal._LOCK_POINTING, *hour)
        await carry.execute(pg_journal._carry_forward(name), *hour)
        redacting = asyncio.create_task(
            pg_memory.redact(
                ("o", "n", "a", "u", "-", "k"),
                str(memory_id),
                1,
                when=datetime(2030, 1, 1),
                reason_blob="",
                head=None,
                delivered=[],
                profiles=[],
            )
        )
        while not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF d%')"
        ):
            assert not redacting.done(), redacting.result()
            await asyncio.sleep(0.01)
        await moving.commit()
        leases, _ = await redacting
    finally:
        await carry.close()
    assert len(leases) == 1 and leases[0] > 0
    assert await conn.fetchval("SELECT lease_token FROM loom.memory_deliveries") == 2
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE] * 2


async def _secret(conn: Any, at: datetime, delivered_at: datetime | None = None) -> uuid.UUID:
    """A revision's journal row at `at` holding a secret, stamped `delivered_at`: its
    memory's id."""
    memory_id = uuid.uuid4()
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload, delivered_at) VALUES ('o', 'n', 4, $1, 'u', 'a', '-', 'k', $2, 1, '', 't', "
        """'asserted', '{"row": {"value": "the secret", "memory_type": "semantic"}}', $3)""",
        at,
        memory_id,
        delivered_at,
    )
    return memory_id


async def _late_secret(conn: Any, at: datetime) -> uuid.UUID:
    """`_secret` stamped delivered late ten minutes ago: the late carry copies it."""
    now = await conn.fetchval("SELECT now()")
    return await _secret(conn, at, now - timedelta(minutes=10))


async def _marked_secret(conn: Any, at: datetime) -> uuid.UUID:
    """`_secret` with an unconfirmed marker: the carry-forward copies it."""
    memory_id = await _secret(conn, at)
    await conn.execute(
        "INSERT INTO loom.memory_unconfirmed (org, namespace, tbl, witness, version, seq) "
        """VALUES ('o', 'n', 'memory', '["a", "u", "-", "k"]', 1, 4)"""
    )
    return memory_id


def _redact(memory_id: uuid.UUID) -> Any:
    from server.memory.store import pg_memory

    return pg_memory.redact(
        ("o", "n", "a", "u", "-", "k"),
        str(memory_id),
        1,
        when=datetime(2030, 1, 1),
        reason_blob="",
        head=None,
        delivered=[],
        profiles=[],
    )


async def _waits(conn: Any, task: Any, query: str = "%", at_least: int = 1) -> None:
    """Until `at_least` sessions running a statement like `query` wait for a lock."""
    while (
        await conn.fetchval(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND wait_event_type = 'Lock' AND query LIKE $1",
            query,
        )
        < at_least
    ):
        assert not task.done(), task.result()
        await asyncio.sleep(0.01)


async def test_a_marked_revision_is_carried_forward_as_a_redaction_under_way_left_it(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction that has scrubbed a marked revision with no delivery left, and not yet
    committed, holds its marker: the drop's carry-forward waits for it and copies the
    scrubbed row, so no copy of the old text outlives the partition."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE

    monkeypatch.setattr(pg_journal, "LOCK_TIMEOUT", "10s")
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    memory_id = await _marked_secret(conn, at)
    # A staged vector of the version, which the redaction deletes after it scrubs the
    # journal: held here, it keeps the redaction open past its scrub.
    await conn.execute(
        "INSERT INTO loom.memory_vector_stage (org, namespace, agent, memory_id, version, "
        "content_sha256, embedding_model, embedding, key_embedding) "
        "VALUES ('o', 'n', 'a', $1, 1, '', 'm', '', '')",
        memory_id,
    )
    stage = await asyncpg.connect(settings.pg_dsn)
    try:
        held = stage.transaction()
        await held.start()
        await stage.execute("SELECT 1 FROM loom.memory_vector_stage FOR UPDATE")
        redacting = asyncio.create_task(_redact(memory_id))
        await _waits(conn, redacting, "%memory_vector_stage%")
        drop = asyncio.create_task(pg_journal_partitions.run_pass())
        await _waits(conn, drop, at_least=2)
        await held.rollback()
        await redacting
        assert (await drop)["dropped"] == 1
    finally:
        await stage.close()
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE]


async def test_the_boots_pointing_behind_a_redaction_copies_the_revision_it_scrubbed(
    conn: Any,
) -> None:
    """A redaction holds the lock of a delivery an older build wrote (no `committed_at`)
    while it scrubs the delivery's revision. The boot's pointing waits for that lock, then
    copies the revision as the redaction left it: the delivery points at a scrubbed copy."""
    import asyncpg

    from server.memory.store import pg_memory

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', "
        """gen_random_uuid(), 1, '', 't', 'asserted', '{"value": "the secret"}', '{}')"""
    )
    await conn.execute(
        "INSERT INTO loom.memory_deliveries (org, namespace, seq, targets, lease_until) "
        "VALUES ('o', 'n', 4, 1, now() + interval '1 hour')"
    )
    redaction = await asyncpg.connect(settings.pg_dsn)
    try:
        scrub = redaction.transaction()
        await scrub.start()
        await redaction.execute(
            "SELECT 1 FROM loom.memory_deliveries WHERE (org, namespace, seq) = ('o', 'n', 4) "
            "FOR UPDATE"
        )
        await redaction.execute(
            """UPDATE loom.memory_revisions SET row = '{"value": "[redacted]"}' WHERE seq = 4"""
        )
        pointing = asyncio.create_task(pg_memory.point_old_deliveries())
        await _waits(conn, pointing)
        await scrub.commit()
        assert await pointing == 1
    finally:
        await redaction.close()
    copies = await conn.fetch(
        "SELECT j.payload->'row'->>'value' AS value FROM loom.memory_journal j "
        "JOIN loom.memory_deliveries d ON (d.org, d.namespace, d.seq, d.committed_at) "
        "= (j.org, j.namespace, j.seq, j.committed_at)"
    )
    assert [c["value"] for c in copies] == ["[redacted]"]


async def test_a_redaction_behind_a_marked_revisions_carry_forward_scrubs_the_copy(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction of a marked revision with no delivery left waits for the marker a
    carry-forward holds, then scrubs the row and its copy."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    hour = (at - timedelta(minutes=30), at + timedelta(minutes=30))
    memory_id = await _marked_secret(conn, at)
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        moving = carry.transaction()
        await moving.start()
        await carry.execute(pg_journal._LOCK_POINTING, *hour)
        await carry.execute(pg_journal._lock_marked(name))
        await carry.execute(pg_journal._carry_forward(name), *hour)
        redacting = asyncio.create_task(_redact(memory_id))
        await _waits(conn, redacting, "%memory_unconfirmed%FOR UPDATE OF u%")
        await moving.commit()
        await redacting
    finally:
        await carry.close()
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE] * 2


def _purge(memory_id: uuid.UUID) -> Any:
    from server.memory.store import pg_memory

    return pg_memory.delete_pg_memory_keys(
        "o", [("n", str(memory_id))], rows=[{"org": "o", "namespace": "n", "user_id": "u"}]
    )


async def _revision(conn: Any, memory_id: uuid.UUID) -> None:
    await conn.execute(
        "INSERT INTO loom.memory_revisions (org, namespace, seq, user_id, memory_id, version, "
        "content_sha256, actor, source_class, row, audit) VALUES ('o', 'n', 4, 'u', $1, 1, "
        "'', 't', 'asserted', '{}', '{}')",
        memory_id,
    )


async def test_a_purge_behind_a_marked_revisions_carry_forward_deletes_the_copy(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deletion of a memory (the decision purge, whose statements an erasure page
    shares) waits for the marker a carry-forward of its marked revision holds, then deletes
    the row and its copy with the marker."""
    import asyncpg

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    hour = (at - timedelta(minutes=30), at + timedelta(minutes=30))
    memory_id = await _marked_secret(conn, at)
    await _revision(conn, memory_id)
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        moving = carry.transaction()
        await moving.start()
        await carry.execute(pg_journal._LOCK_POINTING, *hour)
        await carry.execute(pg_journal._lock_marked(name))
        await carry.execute(pg_journal._carry_forward(name), *hour)
        purging = asyncio.create_task(_purge(memory_id))
        await _waits(conn, purging, "%memory_unconfirmed%FOR UPDATE OF u%")
        await moving.commit()
        await purging
    finally:
        await carry.close()
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 0
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_unconfirmed") == 0


async def _carry_late(carry: Any, name: str) -> None:
    """The late carry's statements, as the drop runs them, in a transaction left open."""
    end = pg_journal.hour_of(name) + timedelta(hours=1)
    await carry.execute("BEGIN")
    await carry.execute(pg_journal._lock_late(name), timedelta(hours=1), end)
    await carry.execute(pg_journal._carry_late(name), timedelta(hours=1), end)


async def test_a_late_row_is_carried_forward_as_a_redaction_under_way_left_it(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction that has scrubbed a row delivered late, with no delivery or marker left,
    and not yet committed, holds the row: the drop's late carry waits for it and copies the
    scrubbed row, so no copy of the old text outlives the partition."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE

    monkeypatch.setattr(pg_journal, "LOCK_TIMEOUT", "10s")
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    memory_id = await _late_secret(conn, at)
    # Held, the staged vector keeps the redaction open past its journal scrub.
    await conn.execute(
        "INSERT INTO loom.memory_vector_stage (org, namespace, agent, memory_id, version, "
        "content_sha256, embedding_model, embedding, key_embedding) "
        "VALUES ('o', 'n', 'a', $1, 1, '', 'm', '', '')",
        memory_id,
    )
    stage = await asyncpg.connect(settings.pg_dsn)
    try:
        held = stage.transaction()
        await held.start()
        await stage.execute("SELECT 1 FROM loom.memory_vector_stage FOR UPDATE")
        redacting = asyncio.create_task(_redact(memory_id))
        await _waits(conn, redacting, "%memory_vector_stage%")
        drop = asyncio.create_task(pg_journal_partitions.run_pass())
        await _waits(conn, drop, at_least=2)
        await held.rollback()
        await redacting
        assert (await drop)["dropped"] == 1
    finally:
        await stage.close()
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE]


async def test_a_redaction_behind_a_late_carry_scrubs_the_copy(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction of a row delivered late waits for the row a late carry holds, then scrubs
    the row and its copy."""
    import asyncpg

    from server.memory.domain.redaction_lineage import REDACTED_VALUE

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    memory_id = await _late_secret(conn, at)
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        await _carry_late(carry, name)
        redacting = asyncio.create_task(_redact(memory_id))
        await _waits(conn, redacting, "%delivered_at IS NOT NULL%FOR UPDATE%")
        await carry.execute("COMMIT")
        await redacting
    finally:
        await carry.close()
    rows = await conn.fetch(
        "SELECT payload->'row'->>'value' AS value FROM loom.memory_journal WHERE seq = 4"
    )
    assert [r["value"] for r in rows] == [REDACTED_VALUE] * 2


async def test_a_late_row_a_purge_under_way_locked_is_not_carried_forward(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deletion of a memory (the decision purge, whose statements an erasure page shares)
    that has locked a row delivered late to delete it, and not yet committed, holds the row:
    the drop's late carry waits for it and finds nothing to copy."""
    import asyncpg

    monkeypatch.setattr(pg_journal, "LOCK_TIMEOUT", "10s")
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    memory_id = await _late_secret(conn, at)
    await _revision(conn, memory_id)
    # Held, the usage counter keeps the purge open past its lock on the late row, before
    # it deletes the deliveries and then the journal rows.
    await conn.execute(
        "INSERT INTO loom.memory_usage_counters (org, namespace, memory_id, evidence_count, "
        "recall_count) VALUES ('o', 'n', $1, 0, 0)",
        memory_id,
    )
    counter = await asyncpg.connect(settings.pg_dsn)
    try:
        held = counter.transaction()
        await held.start()
        await counter.execute("SELECT 1 FROM loom.memory_usage_counters FOR UPDATE")
        purging = asyncio.create_task(_purge(memory_id))
        await _waits(conn, purging, "%memory_usage_counters%")
        drop = asyncio.create_task(pg_journal_partitions.run_pass())
        await _waits(conn, drop, at_least=2)
        await held.rollback()
        await purging
        assert (await drop)["dropped"] == 1
    finally:
        await counter.close()
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 0


async def test_a_purge_behind_a_late_carry_deletes_the_copy(
    conn: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deletion of a memory waits for the row delivered late that a late carry holds, then
    deletes the row and its copy."""
    import asyncpg

    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 10_000)
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    memory_id = await _late_secret(conn, at)
    await _revision(conn, memory_id)
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        await _carry_late(carry, name)
        purging = asyncio.create_task(_purge(memory_id))
        await _waits(conn, purging, "%delivered_at IS NOT NULL%FOR UPDATE%")
        await carry.execute("COMMIT")
        await purging
    finally:
        await carry.close()
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal") == 0


async def _walk_journal(org: str, limit: int) -> None:
    """An org deletion's walk of the journal, one transaction a batch, as the job runs it."""
    [batch] = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.memory_journal"]
    after = None
    while True:
        async with pg.transaction() as c:
            n, _, after = await org_scope.delete_pg_batch(c, org, batch, after, limit)
        if n < limit or after is None:
            return


@pytest.mark.parametrize("limit", [1, 2])
async def test_an_org_deletion_behind_a_late_carry_deletes_the_copy(conn: Any, limit: int) -> None:
    """An org deletion's journal batch waits for the row delivered late that a late carry
    holds, then deletes the row and its copy, which sorts between the row and the next seq:
    a batch of two deletes the copy with the row, a batch of one in the next batch. No copy
    lands behind the walk, so its count finds no journal row and the org needs no second
    round."""
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    await _late_secret(conn, at)
    await _row(conn, "now()", seq=5)
    carry = await asyncpg.connect(settings.pg_dsn)
    try:
        await _carry_late(carry, name)
        walking = asyncio.create_task(_walk_journal("o", limit))
        await _waits(conn, walking, "%loom.memory_journal%")
        await carry.execute("COMMIT")
        await walking
    finally:
        await carry.close()
    assert "pg:loom.memory_journal" not in await org_scope.pg_counts("o")


async def test_an_org_deletions_journal_batch_reads_on_from_its_cursor(conn: Any) -> None:
    """Postgres estimates a row comparison by its first column alone: past a cursor of
    literals in the org's only namespace it would expect no row and sort every row of the
    org left, on each batch. The journal batch's lock, and its delete's pick of the keys,
    read the partitions' primary keys from the cursor on, merged, whatever is left of the
    org."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    await conn.execute(
        "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, agent, "
        "session_id, memory_key, memory_id, version, content_sha256, actor, source_class, "
        "payload) SELECT 'o', 'n', s, now(), 'u', 'a', '-', 'k', gen_random_uuid(), 1, '', "
        "'t', 'asserted', '{}' FROM generate_series(1, 20000) s"
    )
    await conn.execute("ANALYZE loom.memory_journal")
    at = await conn.fetchval("SELECT min(committed_at)::text FROM loom.memory_journal")
    [batch] = [b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.memory_journal"]
    plans: list[str] = []

    class _Explain:
        async def execute(self, sql: str, *args: Any) -> None:
            rows = await conn.fetch(f"EXPLAIN {sql}", *args)
            plans.append("\n".join(r[0] for r in rows))

        async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any]:
            await self.execute(sql, *args)
            return {"n": 0, "left_s": None, "last": None}

    await org_scope.delete_pg_batch(_Explain(), "o", batch, ["n", "10000", at], 100)
    assert len(plans) == 2
    for plan in plans:
        assert "Merge Append" in plan, plan
        conds = [line for line in plan.splitlines() if "Index Cond" in line]
        assert any("ROW(namespace, seq, committed_at) > ROW(" in c for c in conds), plan


async def test_a_version_the_journal_lacks_is_dropped_only_below_the_floors_revisions(
    conn: Any,
) -> None:
    """Of a key's versions ClickHouse holds, one the journal lacks is one a drop took when
    it is at or below the key's head and below the memory's lowest revision under the key
    above the namespace's floor: history lists it and a rollback serves ClickHouse's row.
    One above either is a commit a failover lost: neither lists or serves it."""
    from server.memory.store import pg_memory

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    memory_id = uuid.uuid4()
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"from ClickHouse"',
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
        "memory_id": str(memory_id),
    }
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) VALUES ('o', 'n', 20)"
    )
    # The journal holds version 3 (above the floor) and 5, the head; 1 left with a drop.
    for seq, version in ((30, 3), (50, 5)):
        stored = {**row, "version": version, "value": '"from the journal"'}
        await conn.execute(
            "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, "
            "agent, session_id, memory_key, memory_id, version, content_sha256, actor, "
            "source_class, payload) VALUES ('o', 'n', $1, now(), 'u', 'a', '-', 'k', $2, $3, "
            "'', 't', 'asserted', $4::jsonb)",
            seq,
            memory_id,
            version,
            json.dumps({"row": pg_memory.slim_row(pg_memory.encode_row(stored))}, default=str),
        )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', 'n', 'a', 'u', '-', 'k', $1, 5, 50, '', '{}')",
        memory_id,
    )
    versions = [(str(memory_id), "a", "u", "-", v) for v in (1, 3, 4, 5, 6)]
    held = await pg_memory.held_revisions("o", "n", "k", versions)
    assert held == {(str(memory_id), 1), (str(memory_id), 3), (str(memory_id), 5)}

    read = [pg_memory._hydrate({**row, "version": v}) for v in (1, 3, 4)]
    served = await pg_memory.revisions_at("o", "n", read)
    assert sorted(served) == [(str(memory_id), 1), (str(memory_id), 3)]
    assert served[(str(memory_id), 1)].value == "from ClickHouse"
    assert served[(str(memory_id), 3)].value == "from the journal"


async def test_a_lost_version_of_a_key_written_over_a_deleted_memory_leaves_its_history(
    conn: Any,
) -> None:
    """A key's versions rise across its memories: memory A's revisions above the floor prove
    that B's version 3, committed after them and missing from the journal, is a commit a
    failover lost, though B has no revision in the journal, so the history page, which lists
    A's versions too, leaves it out. A rollback reads one version a key, so each version it
    reads is judged by its own memory's revisions alone, also beside one of A's: with none
    of B's above the floor, it serves ClickHouse's row as one a drop took."""
    from server.memory.store import pg_memory

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    a, b, c = (uuid.uuid4() for _ in range(3))
    row = {
        "org": "o",
        "namespace": "n",
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "semantic",
        "value": '"from ClickHouse"',
        "confidence": 1.0,
        "pinned": False,
        "created_at": datetime(2026, 1, 1),
    }
    await conn.execute(
        "INSERT INTO loom.memory_journal_floor (org, namespace, through_seq) VALUES ('o', 'n', 20)"
    )
    # A's version 1 and its delete, version 2, then C's version 5, the head.
    for seq, memory_id, version in ((30, a, 1), (31, a, 2), (50, c, 5)):
        stored = {**row, "memory_id": str(memory_id), "version": version}
        await conn.execute(
            "INSERT INTO loom.memory_journal (org, namespace, seq, committed_at, user_id, "
            "agent, session_id, memory_key, memory_id, version, content_sha256, actor, "
            "source_class, payload) VALUES ('o', 'n', $1, now(), 'u', 'a', '-', 'k', $2, $3, "
            "'', 't', 'asserted', $4::jsonb)",
            seq,
            memory_id,
            version,
            json.dumps({"row": pg_memory.slim_row(pg_memory.encode_row(stored))}, default=str),
        )
    await conn.execute(
        "INSERT INTO loom.memory_current (org, namespace, agent, user_id, session_id, "
        "memory_key, memory_id, version, seq, content_sha256, row) "
        "VALUES ('o', 'n', 'a', 'u', '-', 'k', $1, 5, 50, '', '{}')",
        c,
    )
    page = [(str(m), "a", "u", "-", v) for m, v in ((c, 5), (b, 3), (a, 2), (a, 1))]
    held = await pg_memory.held_revisions("o", "n", "k", page)
    assert held == {(str(a), 1), (str(a), 2), (str(c), 5)}

    read = [
        pg_memory._hydrate({**row, "memory_id": str(m), "version": v}) for m, v in ((a, 1), (b, 3))
    ]
    served = await pg_memory.revisions_at("o", "n", read)
    assert set(served) == {(str(a), 1), (str(b), 3)}
    assert served[(str(b), 3)].value == "from ClickHouse"


async def test_a_row_delivered_late_within_the_horizon_is_carried_forward_with_its_stamp(
    conn: Any,
) -> None:
    """A republication after a ClickHouse restore finds a row delivered late by its stamp:
    the drop of its commit's hour copies it into the current hour, stamp kept, while the
    stamp is within the horizon, and leaves a row stamped before it. The floor then holds
    the horizon's start at the drop, later than the dropped hour's end, as the latest
    commit time the journal may lack: a republication from before the row it left is not
    covered."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    old, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=5)
    await _row(conn, f"'{at.isoformat()}'", seq=6)
    for seq, ago in ((5, "10 minutes"), (6, "2 hours")):
        await conn.execute(
            f"UPDATE loom.memory_journal SET delivered_at = now() - interval '{ago}' "
            "WHERE seq = $1",
            seq,
        )
    stamped = await conn.fetchval("SELECT delivered_at FROM loom.memory_journal WHERE seq = 5")
    left = await conn.fetchval("SELECT delivered_at FROM loom.memory_journal WHERE seq = 6")
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{old}") is None
    rows = await conn.fetch("SELECT seq, committed_at, delivered_at FROM loom.memory_journal")
    assert [(r["seq"], r["delivered_at"]) for r in rows] == [(5, stamped)]
    now = await conn.fetchval("SELECT now()")
    assert now - rows[0]["committed_at"] < timedelta(minutes=5)
    lacks = await pg_journal.lacks_through()
    assert lacks is not None
    assert at.replace(minute=0) + timedelta(hours=1) < left < lacks <= now - timedelta(hours=1)
    assert await _floor(conn) == 6


async def test_the_late_carry_copies_a_row_once(conn: Any) -> None:
    """A pass that keeps the partition attached runs the late carry again: a row copied
    into a later hour is not copied twice."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    name, at = await _past(conn, 3)
    await _row(conn, f"'{at.isoformat()}'", seq=5)
    await conn.execute("UPDATE loom.memory_journal SET delivered_at = now() WHERE seq = 5")
    end = pg_journal.hour_of(name) + timedelta(hours=1)
    for _ in range(2):
        await conn.execute(pg_journal._carry_late(name), timedelta(hours=1), end)
    # The row and its one copy.
    assert await conn.fetchval("SELECT count(*) FROM loom.memory_journal WHERE seq = 5") == 2


async def test_a_table_left_out_of_the_journal_is_attached_again(conn: Any) -> None:
    """An hour ahead whose table was detached gets it back; a past one is dropped."""
    assert (await pg_journal_partitions.run_pass())["added"] == 49
    now = await conn.fetchval("SELECT now()")
    ahead = pg_journal.partition_name(now + timedelta(hours=5))
    written, at = await _past(conn, 30)
    await _row(conn, f"'{at.isoformat()}'")
    for name in (ahead, written):
        await conn.execute(f"ALTER TABLE loom.memory_journal DETACH PARTITION loom.{name}")
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 1, "refused": 0}
    assert ahead in await _partitions(conn)
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{written}") is None
    assert await _floor(conn) == 1


async def test_a_detach_waits_out_an_open_read_and_the_next_pass_drops_it(conn: Any) -> None:
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    empty, _ = await _past(conn, 3)
    reader = await asyncpg.connect(settings.pg_dsn)
    try:
        # A read of the journal began before the detach: its wait times out after its
        # first transaction, which leaves the detach pending.
        tx = reader.transaction()
        await tx.start()
        await reader.fetchval("SELECT count(*) FROM loom.memory_journal")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        pending = await conn.fetchval(
            "SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = $1::regclass",
            f"loom.{empty}",
        )
        assert pending is True
        await tx.rollback()
    finally:
        await reader.close()
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 1, "refused": 0}
    assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{empty}") is None


async def test_a_pending_detach_is_finished_before_an_older_partition_is_detached(
    conn: Any,
) -> None:
    """Postgres keeps one detach pending per table: an older partition attached while a
    newer one is pending waits for that one to finish rather than failing every pass."""
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    newer, _ = await _past(conn, 4)
    reader = await asyncpg.connect(settings.pg_dsn)
    try:
        # A snapshot older than the detach, as a long erasure holds.
        tx = reader.transaction(isolation="repeatable_read")
        await tx.start()
        await reader.fetchval("SELECT count(*) FROM loom.memory_journal")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        # Attached beside the open snapshot, which a CREATE TABLE ... PARTITION OF waits on.
        hour = pg_journal.hour_of(newer) - timedelta(hours=1)
        older = pg_journal.partition_name(hour)
        await conn.execute(
            f"CREATE TABLE loom.{older} (LIKE loom.memory_journal INCLUDING DEFAULTS)"
        )
        await conn.execute(
            f"ALTER TABLE loom.memory_journal ATTACH PARTITION loom.{older} FOR VALUES "
            f"FROM ('{hour.isoformat()}') TO ('{(hour + timedelta(hours=1)).isoformat()}')"
        )
        # The pending detach cannot finish while the snapshot is open, and the older
        # partition stays attached behind it.
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        assert older in await _partitions(conn)
        await tx.rollback()
    finally:
        await reader.close()
    assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 2, "refused": 0}
    for name in (older, newer):
        assert await conn.fetchval("SELECT to_regclass($1)", f"loom.{name}") is None


async def test_a_partition_is_added_beside_an_open_write_and_waits_out_a_held_lock(
    conn: Any,
) -> None:
    import asyncpg

    assert (await pg_journal_partitions.run_pass())["added"] == 49
    now = await conn.fetchval("SELECT now()")
    last = pg_journal.partition_name(pg_journal.hours_ahead(now)[-1])
    await conn.execute(f"DROP TABLE loom.{last}")
    writer = await asyncpg.connect(settings.pg_dsn)
    try:
        # A write of the journal in flight: the attach does not wait for it.
        tx = writer.transaction()
        await tx.start()
        await _row(writer, "now()")
        started = time.monotonic()
        assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
        assert time.monotonic() - started < 5
        await tx.rollback()
        await conn.execute(f"DROP TABLE loom.{last}")
        # A lock the attach conflicts with, held: refused, then added once it is gone.
        tx = writer.transaction()
        await tx.start()
        await writer.execute("LOCK TABLE loom.memory_journal IN SHARE UPDATE EXCLUSIVE MODE")
        assert await pg_journal_partitions.run_pass() == {"added": 0, "dropped": 0, "refused": 1}
        await tx.rollback()
    finally:
        await writer.close()
    assert last not in await _partitions(conn)
    assert await pg_journal_partitions.run_pass() == {"added": 1, "dropped": 0, "refused": 0}
    assert last in await _partitions(conn)


async def test_two_passes_at_once_leave_each_partition_once(conn: Any) -> None:
    """A lease handover can run two passes at once: neither fails, and the partitions are
    the ones a single pass makes."""
    empty = [(await _past(conn, hours))[0] for hours in (5, 4, 3)]
    await asyncio.gather(*(pg_journal_partitions.run_pass() for _ in range(2)))
    # What one pass refused while the other held the lock, the next pass takes.
    await pg_journal_partitions.run_pass()
    now = await conn.fetchval("SELECT now()")
    found = await _partitions(conn)
    assert len(found) == 49
    assert set(found) >= {pg_journal.partition_name(h) for h in pg_journal.hours_ahead(now)[:-1]}
    assert not set(empty) & set(found)
