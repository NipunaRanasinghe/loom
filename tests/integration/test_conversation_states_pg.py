"""The conversation message heads on a Postgres database of their own beside the test
ClickHouse (server/knowledge/store/pg_conversation_states.py, published by
server/knowledge/app/state_publish.py): the first of two savers takes an unowned message,
a tombstone refuses a save before and after its landing deleted its head, an unfinished
erasure that took a key refuses its save, tombstones skip saved and tombstoned messages, a
release supersedes the saved version, a landing deletes the unclaimed tombstone heads it
sent and keeps a claimed one, a send that fails leaves its job to the delivery pass, the
user erasure records what it takes and keeps a released head with a release that names no
user, the session erasure fences its jobs once its heads are gone, the retention walk
deletes what governs nothing, the restores, and a head's size."""

from __future__ import annotations

import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import ch, pg, pg_lease
from server.core.datetimes import to_naive_utc
from server.erasure.store import mutations, steps_ledgers, steps_pg
from server.knowledge.app import state_publish, state_restore, state_retention
from server.knowledge.store import pg_conversation_states as states
from server.settings import settings
from server.workers import pass_context
from server.workers import pg_publish_jobs as loop
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NS = "n"


@pytest.fixture
async def stores(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(loop, "_partitions", {})
        monkeypatch.setattr(loop, "_after", {})
        client = ch.get_client()
        await client.connect()
        try:
            yield dsn
        finally:
            await client.disconnect()
            await pg.close_pool()


def _now() -> datetime:
    return datetime.now(UTC)


async def _save(org: str, key: states.Key, user: str, *, ts: datetime | None = None) -> bool:
    claimed = await states.claim_saved(org, NS, key, ts=ts or _now(), user_id=user, at=_now())
    if claimed is None:
        return False
    await state_publish.send([claimed.job])
    return True


async def _compact(
    org: str, keys: Sequence[states.Key], *, summary: str = "s1", held: bool = True
) -> list[states.Head]:
    async with pg.transaction() as conn:
        heads = await states.upsert_tombstones(
            conn, org, NS, [(*k, _now()) for k in keys], at=_now(), summary_msg_id=summary
        )
        sent = await states.publish(conn, org, NS, heads, held=held)
    await state_publish.send(sent)
    return heads


async def _release(org: str, key: states.Key, user: str) -> states.Head:
    """A removing unsave by `user`: the head it leaves, sent once committed."""
    async with pg.transaction() as conn:
        head = await states.release_saved(conn, org, NS, key, user_id=user)
        assert head is not None
        held = await states.publish(conn, org, NS, [head], held=True)
    await state_publish.send(held)
    return head


async def _head(org: str, key: states.Key) -> states.Head | None:
    return (await states.read_by_keys([(org, NS, key)])).get((org, NS, key))


def _only(monkeypatch: pytest.MonkeyPatch, org: str) -> None:
    """A restore goes through the test's org alone: other tests share the ClickHouse."""

    async def orgs(_ch: Any) -> list[str]:
        return [org]

    monkeypatch.setattr(state_restore, "_orgs", orgs)


def _served(ch_client: Any, org: str) -> dict[str, tuple[Any, ...]]:
    rows = ch_client.query(
        "SELECT msg_id, user_id, is_saved, tombstoned_at IS NOT NULL FROM "
        "loom.conversation_states FINAL WHERE org = {org:String} "
        "SETTINGS do_not_merge_across_partitions_select_final = 0",
        parameters={"org": org},
    ).result_rows
    return {r[0]: tuple(r[1:]) for r in rows}


async def test_the_first_of_two_savers_takes_an_unowned_message(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("states")
    key = ("t", "a", "m1")
    took = await asyncio.gather(_save(org, key, "u"), _save(org, key, "v"))
    assert sorted(took) == [False, True]
    winner = "u" if took[0] else "v"
    head = await _head(org, key)
    assert head is not None and (head.user_id, head.is_saved) == (winner, True)
    assert _served(ch_client, org) == {"m1": (winner, True, False)}
    # The saver's next save keeps it; the other user's finds it owned.
    assert await _save(org, key, winner)
    assert not await _save(org, key, "v" if winner == "u" else "u")


async def test_a_tombstone_refuses_a_save_before_and_after_its_landing(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("states")
    key = ("t", "a", "m1")
    async with pg.transaction() as conn:
        [head] = await states.upsert_tombstones(conn, org, NS, [(*key, _now())], at=_now())
        [job] = await states.publish(conn, org, NS, [head], held=True)
    assert not await _save(org, key, "u")  # the head holds the tombstone
    await state_publish.send([job])
    # The landing deleted the head: ClickHouse alone holds the tombstone.
    assert await _head(org, key) is None
    assert _served(ch_client, org) == {"m1": ("-", False, True)}
    assert not await _save(org, key, "u")
    assert await _head(org, key) is None


async def test_an_unfinished_erasure_that_took_a_key_refuses_its_save(stores: str) -> None:
    org = unique_org("states")
    key = ("t", "a", "m1")
    assert await _save(org, key, "u")
    erasure = uuid.uuid4()
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'user_id', 'u', now())",
        org,
        erasure,
    )
    with mutations.saga_scope(str(erasure)):
        assert await steps_pg.delete_pg_conversation_states_by_user(org, "u") == 1
        erased = await steps_pg.erased_messages(org)
    assert erased == steps_pg.ErasedMessages([(NS, *key)], [])
    assert not await _save(org, key, "u")
    await pg.execute(
        "UPDATE loom.erasure_ledger SET completed_at = now() WHERE org = $1 AND id = $2",
        org,
        erasure,
    )
    assert await _save(org, key, "u")
    # The erasure's evidence goes with its ledger row.
    await pg.execute("DELETE FROM loom.erasure_ledger WHERE org = $1", org)
    assert await pg.fetchval("SELECT count(*) FROM loom.erased_messages WHERE org = $1", org) == 0


async def test_tombstones_skip_saved_and_tombstoned_messages_and_keep_the_newer_ts(
    stores: str,
) -> None:
    org = unique_org("states")
    saved, k2, k3 = ("t", "a", "m1"), ("t", "a", "m2"), ("t", "a", "m3")
    assert await _save(org, saved, "u")
    early, late = _now() - timedelta(hours=1), _now()
    async with pg.transaction() as conn:
        await conn.execute("SET LOCAL TimeZone = 'Pacific/Kiritimati'")
        heads = await states.upsert_tombstones(
            conn,
            org,
            NS,
            [(*saved, late), (*k2, early), (*k2, late), (*k3, early)],
            at=late,
            summary_msg_id="s1",
        )
        again = await states.upsert_tombstones(conn, org, NS, [(*k2, late)], at=late)
    assert [h.key for h in heads] == [k2, k3] and again == []
    by_key = {h.key: h for h in heads}
    assert by_key[k2].ts == late and by_key[k3].ts == early
    assert {h.summary_msg_id for h in heads} == {"s1"}
    # The version is the commit's clock in microseconds whatever the session's time zone.
    assert abs(by_key[k2].version - time.time() * 1_000_000) < 60_000_000
    first = by_key[k2].version
    async with pg.transaction() as conn:
        await conn.execute(
            "UPDATE loom.conversation_states SET tombstoned_at = NULL WHERE org = $1", org
        )
        [moved] = await states.upsert_tombstones(conn, org, NS, [(*k2, late)], at=late)
    assert moved.version > first


async def test_a_release_supersedes_the_saved_version(stores: str, ch_client: Any) -> None:
    org = unique_org("states")
    key = ("t", "a", "m1")
    assert await _save(org, key, "u")
    async with pg.transaction() as conn:
        head = await states.release_saved(conn, org, NS, key, user_id="u")
        assert head is not None
        held = await states.publish(conn, org, NS, [head], held=True)
    assert [j.payload["users"] for j in held] == [{"u": {}}]
    await state_publish.send(held)
    stored = await _head(org, key)
    assert stored is not None
    assert (stored.user_id, stored.is_saved, stored.released, stored.released_by) == (
        "-",
        False,
        True,
        "u",
    )
    assert stored.released_ts == stored.ts
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    # A later save clears the release.
    assert await _save(org, key, "v")
    stored = await _head(org, key)
    assert stored is not None
    assert (stored.user_id, stored.released, stored.released_by, stored.released_ts) == (
        "v",
        False,
        None,
        None,
    )


async def test_a_landing_deletes_unclaimed_tombstone_heads_and_keeps_a_claimed_one(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("states")
    claimed = ("t", "a", "kept")
    assert await _save(org, claimed, "u")
    async with pg.transaction() as conn:
        assert await states.clear_saved(conn, org, NS, claimed, user_id="u") is not None
    turns = [("t", "a", f"m{i:04d}") for i in range(1000)]
    heads = await _compact(org, [*turns, claimed])
    assert len(heads) == 1001
    left = await pg.fetch(
        "SELECT msg_id, user_id FROM loom.conversation_states WHERE org = $1", org
    )
    assert [(r["msg_id"], r["user_id"]) for r in left] == [("kept", "u")]
    served = _served(ch_client, org)
    assert len(served) == 1001 and served["kept"] == ("u", False, True)
    states_due = await pg.fetchval(
        "SELECT count(*) FROM loom.jobs WHERE org = $1 AND state IN ('ready', 'running')", org
    )
    assert states_due == 0
    assert await states.marked_within(org, [NS], 60)


async def test_a_send_that_fails_leaves_its_job_to_the_delivery_pass(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    key = ("t", "a", "m1")
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 1)
    insert = loop.insert

    async def refused(table: str, rows: list[dict[str, Any]]) -> None:
        raise ch.LateSendError("late")

    monkeypatch.setattr(loop, "insert", refused)
    with pytest.raises(pg_lease.PublicationPending):
        await _compact(org, [key])
    head = await _head(org, key)
    assert head is not None and head.tombstoned_at is not None
    assert await states.publication_pending(org, NS, [key])
    monkeypatch.setattr(loop, "insert", insert)
    # The held job is due once its lease ends; the delivery pass claims it with its own.
    await asyncio.sleep(1.2)
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 30)
    publisher = state_publish.PUBLISHER
    await loop.run([publisher], until=loop.budget_end())
    assert await _head(org, key) is None
    assert not await states.publication_pending(org, NS, [key])
    assert _served(ch_client, org) == {"m1": ("-", False, True)}


async def test_a_user_erasure_takes_what_its_user_saved_and_released(
    stores: str, ch_client: Any
) -> None:
    org = unique_org("states")
    saved, released, held, landed, other = (
        ("t", "a", m) for m in ("saved", "rel", "held", "landed", "other")
    )
    for key in (saved, released, held, landed):
        assert await _save(org, key, "u")
    assert await _save(org, other, "v")
    releases = {}
    for key in (released, held, landed):
        releases[(NS, *key)] = (await _release(org, key, "u")).ts
    # A compaction tombstones `held` and raises its ts; its publication waits for the
    # delivery pass.
    [tomb] = await _compact(org, [held], held=False)
    assert tomb.saver == "-"
    assert tomb.released_ts is not None
    assert tomb.released_ts == releases[(NS, *held)]
    assert tomb.ts > tomb.released_ts
    # Another's lands on `landed`, whose head keeps its release.
    await _compact(org, [landed], summary="s2")
    stays = await _head(org, landed)
    assert stays is not None and stays.tombstoned_at is not None and stays.released_by == "u"
    erasure = uuid.uuid4()
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'user_id', 'u', now())",
        org,
        erasure,
    )
    with mutations.saga_scope(str(erasure)):
        await steps_pg.delete_pg_conversation_states_by_user(org, "u")
        erased = await steps_pg.erased_messages(org)
    assert erased.saved == [(NS, *saved)]
    # Each up to its release, not to the rows the compaction read since.
    assert dict(erased.released) == {k: to_naive_utc(ts) for k, ts in releases.items()}
    rows = await pg.fetch(
        "SELECT msg_id, user_id, released, released_by FROM loom.conversation_states "
        "WHERE org = $1 ORDER BY msg_id",
        org,
    )
    # Each released head stays, with a release that names no user.
    assert [tuple(r) for r in rows] == [
        ("held", "-", True, None),
        ("landed", "-", True, None),
        ("other", "v", False, None),
        ("rel", "-", True, None),
    ]
    kept = await _head(org, held)
    assert kept is not None and kept.released_ts is None
    residue = await steps_pg.pg_residue(org, "user_id", "u")
    assert residue["pg:loom.conversation_states"] == 0
    # The tombstone lands, and its landing keeps the head, as it keeps any released one.
    await loop.run([state_publish.PUBLISHER], until=loop.budget_end())
    landed_head = await _head(org, held)
    assert landed_head is not None and landed_head.released
    assert landed_head.released_by is None
    assert _served(ch_client, org)["held"] == ("-", False, True)


async def test_a_session_erasure_fences_its_jobs_with_no_head_a_completion_waits_on(
    stores: str,
) -> None:
    """A completion locks its jobs, then its heads (`delete_landed`): the session erasure
    has deleted the thread's heads before its fence waits on a job, so the two do not
    deadlock."""
    org = unique_org("states")
    key = ("t", "a", "m1")
    [head] = await _compact(org, [key], held=False)  # pending: a head and a ready job
    job = await pg.fetchval(
        "SELECT id FROM loom.jobs WHERE org = $1 AND kind = $2", org, state_publish.KIND
    )
    lock = "SELECT 1 FROM loom.jobs WHERE org = $1 AND id = $2 FOR UPDATE"
    async with pg.transaction() as completion:
        await completion.execute(lock, org, job)
        erasing = asyncio.create_task(
            steps_pg.delete_pg_conversation_states_by_session(org, NS, "t")
        )
        pid = await completion.fetchval("SELECT pg_backend_pid()")
        for _ in range(200):  # until the erasure's fence waits on the job
            if await pg.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
            ):
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("the erasure does not wait on the job's lock")
        await completion.execute("SET LOCAL lock_timeout = '5s'")
        assert await states.delete_landed(completion, [(org, NS, *key, head.version)]) == 0
    assert await erasing == 2  # the head and the cancelled job
    assert await _head(org, key) is None
    assert await pg.fetchval("SELECT count(*) FROM loom.jobs WHERE org = $1", org) == 0


async def test_the_retention_walk_deletes_what_governs_nothing(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    monkeypatch.setattr(settings, "retention_conversations_days", 30)
    monkeypatch.setattr(state_retention, "_round", None)
    old, new = ("t", "a", "old"), ("t", "a", "new")
    assert await _save(org, old, "u", ts=_now() - timedelta(days=40))
    assert await _save(org, new, "u")
    pass_context.begin("knowledge_pg_retention_sweep")
    await state_retention.walk(ch.get_client(), batch=10, until=float("inf"))
    assert await _head(org, old) is None and await _head(org, new) is not None
    assert set(_served(ch_client, org)) == {"new"}


async def test_a_postgres_restore_writes_the_newer_projection_versions_back(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    _only(monkeypatch, org)
    saved, gone, released = ("t", "a", "saved"), ("t", "a", "gone"), ("t", "a", "rel")
    since = _now()
    assert await _save(org, released, "u")
    release = await _release(org, released, "u")
    assert await _save(org, saved, "u")
    await _compact(org, [gone, released])
    tomb = await _head(org, released)  # the landing kept it
    assert tomb is not None and tomb.tombstoned_at is not None
    # Postgres restored to before the save and the compaction: the save's head lost, the
    # tombstone's head back as it was, unsaved, and the released head back untombstoned.
    head = await _head(org, saved)
    assert head is not None
    await pg.execute("DELETE FROM loom.conversation_states WHERE org = $1", org)
    await pg.execute(
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, ts, "
        "version) VALUES ($1, $2, 't', 'a', 'gone', now(), 1)",
        org,
        NS,
    )
    await pg.execute(
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
        "released, released_by, released_ts, ts, version) "
        "VALUES ($1, $2, 't', 'a', 'rel', true, 'u', $3, $3, $4)",
        org,
        NS,
        release.ts,
        release.version,
    )
    done = await state_restore.reconcile(ch.get_client(), "postgres", since - timedelta(minutes=2))
    assert done.written >= 2 and done.deleted >= 1
    restored = await _head(org, saved)
    assert restored is not None
    assert (restored.user_id, restored.is_saved, restored.version) == ("u", True, head.version)
    assert await _head(org, gone) is None
    assert _served(ch_client, org)["gone"] == ("-", False, True)
    # The released head takes the tombstone and keeps its release, as the landing left it.
    back = await _head(org, released)
    assert back is not None and back.tombstoned_at is not None
    assert (back.user_id, back.is_saved, back.summary_msg_id, back.version) == (
        "-",
        False,
        tomb.summary_msg_id,
        tomb.version,
    )
    assert (back.released, back.released_by, back.released_ts) == (True, "u", release.ts)


async def test_a_saved_head_with_uuid_sized_keys_takes_at_most_700_bytes(stores: str) -> None:
    """With its primary key, the saver index and the age index: about 660 bytes measured
    for keys the size of a session id and a message id."""
    org = unique_org("states")
    n = 20_000
    await pg.execute(
        "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
        "user_id, is_saved, saved_at, ts, version) SELECT $1, 'default', "
        "'thread-' || (i / 20)::text || '-0123456789abcdef', 'claude-code', "
        "'msg-' || i::text || '-0123456789abcdef', 'user-' || (i % 50)::text, true, now(), "
        "now(), i FROM generate_series(1, $2) AS i",
        org,
        n,
    )
    await pg.execute("VACUUM ANALYZE loom.conversation_states")
    size = await pg.fetchval("SELECT pg_total_relation_size('loom.conversation_states')")
    assert size / n <= 700, size / n


def _turn(
    ch_client: Any, org: str, msg_id: str, *, role: str = "user", ns: str = NS, **kw: Any
) -> None:
    row = {"metadata": "{}", "user_id": "-", "ts": datetime.now(UTC).replace(tzinfo=None), **kw}
    ch_client.command(
        "INSERT INTO loom.conversations (org, namespace, agent, thread_id, msg_id, role, "
        "content, user_id, metadata, ts) VALUES ({org:String}, {ns:String}, 'a', 't', "
        "{mid:String}, {role:String}, 'text', {uid:String}, {meta:String}, "
        "{ts:DateTime64(3, 'UTC')})",
        parameters={
            "org": org,
            "ns": ns,
            "mid": msg_id,
            "role": role,
            "uid": row["user_id"],
            "meta": row["metadata"],
            "ts": row["ts"],
        },
    )


async def test_a_clickhouse_restore_takes_back_a_compaction_whose_summary_it_lost(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    _only(monkeypatch, org)
    since = _now() - timedelta(minutes=2)
    claimed, unclaimed = ("t", "a", "kept"), ("t", "a", "m1")
    for msg_id in ("kept", "m1"):
        _turn(ch_client, org, msg_id)
    assert await _save(org, claimed, "u")
    async with pg.transaction() as conn:
        assert await states.clear_saved(conn, org, NS, claimed, user_id="u") is not None
    # The compaction's summary row is not in the restored loom.conversations.
    await _compact(org, [claimed, unclaimed], summary="compact-lost")
    assert _served(ch_client, org) == {"kept": ("u", False, True), "m1": ("-", False, True)}
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert done.undone == 2
    head = await _head(org, claimed)
    assert head is not None and head.tombstoned_at is None and head.user_id == "u"
    assert await _head(org, unclaimed) is None
    assert _served(ch_client, org) == {"kept": ("u", False, False)}


async def test_a_clickhouse_restore_tombstones_again_the_turns_of_a_summary_it_kept(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    _only(monkeypatch, org)
    for msg_id in ("m1", "m2", "m3", "m4", "m5"):
        _turn(ch_client, org, msg_id)
    _turn(ch_client, org, "q1", ns="quiet")
    # Compaction skips a saved turn; the save's landing marks the namespace.
    for msg_id in ("m2", "m4", "m5"):
        assert await _save(org, ("t", "a", msg_id), "u")
    since = _now() - timedelta(minutes=2)
    _turn(
        ch_client,
        org,
        "compact-kept",
        role="system",
        metadata='{"compacted_from": ["m1", "m2", "m4", "m5"]}',
    )
    # A skipped turn unsaved later reads live: its head keeps the claim, or the release of a
    # removing unsave, whose turn keeps the row another writer appended since.
    async with pg.transaction() as conn:
        cleared = await states.clear_saved(conn, org, NS, ("t", "a", "m4"), user_id="u")
        assert cleared is not None
        held = await states.publish(conn, org, NS, [cleared], held=True)
    await state_publish.send(held)
    released = await _release(org, ("t", "a", "m5"), "u")
    _turn(ch_client, org, "m5", user_id="w", ts=to_naive_utc(released.ts + timedelta(seconds=1)))
    # A compaction long before the point whose tombstone, retried, landed after it: the
    # restore lost the tombstone, and the namespace's mark is from after the point.
    _turn(
        ch_client,
        org,
        "compact-late",
        role="system",
        metadata='{"compacted_from": ["m3"], "compacted_at": "2020-01-01T00:00:00"}',
    )
    # Nothing landed in `quiet` since the point: its summaries are not read.
    _turn(
        ch_client,
        org,
        "compact-quiet",
        role="system",
        ns="quiet",
        metadata='{"compacted_from": ["q1"]}',
    )
    await pg.execute(
        "INSERT INTO loom.conversation_marks (org, namespace, written_at) "
        "VALUES ($1, 'quiet', now() - interval '1 day')",
        org,
    )
    monkeypatch.setattr(settings, "pg_publish_insert_rows", 1)  # a page a namespace and a turn
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert done.tombstoned == 2
    served = _served(ch_client, org)
    assert served["m1"] == ("-", False, True) and served["m3"] == ("-", False, True)
    assert served["m2"] == ("u", True, False)
    assert served["m4"] == ("u", False, False)
    assert served["m5"] == ("-", False, False)
    assert "q1" not in served
    assert await _head(org, ("t", "a", "m1")) is None  # landed, so deleted
    unsaved = await _head(org, ("t", "a", "m4"))
    assert unsaved is not None and unsaved.tombstoned_at is None
    kept = await _head(org, ("t", "a", "m5"))
    assert kept is not None and kept.tombstoned_at is None and kept.released_by == "u"
    again = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert again.tombstoned == 0


async def test_a_clickhouse_restore_cut_before_its_heads_retires_the_embeddings_when_run_again(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reconcile tombstones a turn's embedding before its head: a later run skips a turn
    whose head is written, so a run cut between the two would leave the embedding live."""
    org = unique_org("states")
    _only(monkeypatch, org)
    since = _now() - timedelta(minutes=2)
    _turn(ch_client, org, "m1")
    _turn(ch_client, org, "compact-1", role="system", metadata='{"compacted_from": ["m1"]}')
    await pg.execute(
        "INSERT INTO loom.conversation_marks (org, namespace, written_at) VALUES ($1, $2, now())",
        org,
        NS,
    )
    retired: list[list[str]] = []
    tombstone_embeddings = state_restore.conversation_store.tombstone_embeddings

    async def cut(*a: Any, **k: Any) -> None:
        raise ConnectionError("cut")

    async def counted(*a: Any, msg_ids: list[str], **k: Any) -> None:
        retired.append(msg_ids)
        await tombstone_embeddings(*a, msg_ids=msg_ids, **k)

    monkeypatch.setattr(state_restore.conversation_store, "tombstone_embeddings", cut)
    with pytest.raises(ConnectionError):
        await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert await _head(org, ("t", "a", "m1")) is None
    monkeypatch.setattr(state_restore.conversation_store, "tombstone_embeddings", counted)
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert done.tombstoned == 1 and retired == [["m1"]]
    assert _served(ch_client, org) == {"m1": ("-", False, True)}


async def test_a_failover_counts_the_heads_written_after_an_erasure(stores: str) -> None:
    """A head its user saved or released after the erasure completed is a write the replay
    would delete: the reconcile refuses on it (`replay.later_writes`)."""
    org = unique_org("states")
    after = _now() - timedelta(seconds=1)
    assert await _save(org, ("t", "a", "m1"), "u")
    assert await _save(org, ("t", "a", "m2"), "u")
    await _release(org, ("t", "a", "m2"), "u")
    assert await _save(org, ("t", "a", "m3"), "v")
    steps = {"pg_conversation_states.delete"}
    assert await steps_pg.pg_written_after(org, "user_id", "u", after, steps) == 2
    assert await steps_pg.pg_written_after(org, "namespace", [NS], after, steps) == 3
    assert await steps_pg.pg_session_written_after(org, NS, "t", after, steps) == 3
    later = _now() + timedelta(seconds=1)
    assert await steps_pg.pg_written_after(org, "user_id", "u", later, steps) == 0
    assert await steps_pg.pg_session_written_after(org, NS, "t", later, steps) == 0


@pytest.mark.parametrize("later", ["none", "landed", "pending"])
async def test_a_clickhouse_restore_leaves_a_skipped_turn_whose_releaser_was_erased(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch, later: str
) -> None:
    """The releaser's erasure keeps the head with a release that names no user, so the turn
    another writer appended to since keeps its head through a later compaction, landed or
    pending, whose summary the restore lost. The restore leaves the turn live, as
    ClickHouse-only does."""
    org = unique_org("states")
    _only(monkeypatch, org)
    key = ("t", "a", "m1")
    _turn(ch_client, org, "m1")
    assert await _save(org, key, "u")
    since = _now() - timedelta(minutes=2)
    _turn(ch_client, org, "compact-1", role="system", metadata='{"compacted_from": ["m1"]}')
    released = await _release(org, key, "u")
    _turn(ch_client, org, "m1", user_id="w", ts=to_naive_utc(released.ts + timedelta(seconds=1)))
    erasure = uuid.uuid4()
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'user_id', 'u', now())",
        org,
        erasure,
    )
    with mutations.saga_scope(str(erasure)):
        assert await steps_pg.delete_pg_conversation_states_by_user(org, "u") == 1
        await steps_ledgers.delete_conversations_by_user(org, "u")
    kept = await _head(org, key)
    assert kept is not None and kept.tombstoned_at is None
    assert (kept.user_id, kept.released, kept.released_by, kept.released_ts) == (
        "-",
        True,
        None,
        None,
    )
    residue = await steps_pg.pg_residue(org, "user_id", "u")
    assert residue["pg:loom.conversation_states"] == 0
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    if later != "none":
        # The still-live turn is compacted again; the restore lost this summary's row.
        await _compact(org, [key], summary="compact-2", held=later == "landed")
        again = await _head(org, key)
        assert again is not None and again.tombstoned_at is not None
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert (done.undone, done.tombstoned, done.released) == (int(later != "none"), 0, 0)
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    after = await _head(org, key)
    assert after is not None and after.tombstoned_at is None
    assert after.released and after.released_by is None
    left = ch_client.query(
        "SELECT user_id FROM loom.conversations WHERE org = {org:String} AND msg_id = 'm1'",
        parameters={"org": org},
    ).result_rows
    assert [r[0] for r in left] == ["w"]


@pytest.mark.parametrize(
    ("compacted", "restored"), [("after", "saved"), ("before", "saved"), ("before", "none")]
)
async def test_a_clickhouse_restore_after_a_postgres_restore_leaves_a_skipped_turn(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch, compacted: str, restored: str
) -> None:
    """A Postgres restore to the save or to before it writes the head back with a release
    that names no user, from the release's version or from a later tombstone that holds the
    release, once a merge left only that version. So the turn another writer appended to
    since keeps its head through a later compaction, landed after or before the Postgres
    restore, whose summary a ClickHouse restore lost, and that restore leaves the turn live,
    as ClickHouse-only does."""
    org = unique_org("states")
    _only(monkeypatch, org)
    key = ("t", "a", "m1")
    _turn(ch_client, org, "m1")
    assert await _save(org, key, "u")
    saved = await _head(org, key)
    assert saved is not None
    since = _now() - timedelta(minutes=2)
    _turn(ch_client, org, "compact-1", role="system", metadata='{"compacted_from": ["m1"]}')
    released = await _release(org, key, "u")
    _turn(ch_client, org, "m1", user_id="w", ts=to_naive_utc(released.ts + timedelta(seconds=1)))
    if compacted == "before":
        await _compact(org, [key], summary="compact-2")
    # A merge keeps only the key's latest projection version.
    latest = await _head(org, key)
    assert latest is not None
    ch_client.command(
        "DELETE FROM loom.conversation_states WHERE org = {org:String} AND version < {v:UInt64}",
        parameters={"org": org, "v": latest.version},
    )
    # Postgres restored to the save, the head back as saved by u at the saved version, or to
    # before it, with no head.
    await pg.execute("DELETE FROM loom.conversation_states WHERE org = $1", org)
    if restored == "saved":
        await pg.execute(
            "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
            "user_id, is_saved, saved_at, ts, version) "
            "VALUES ($1, $2, 't', 'a', 'm1', 'u', true, $3, $4, $5)",
            org,
            NS,
            saved.saved_at,
            saved.ts,
            saved.version,
        )
    done = await state_restore.reconcile(ch.get_client(), "postgres", since)
    assert (done.written, done.deleted) == (1, 0)
    back = await _head(org, key)
    assert back is not None and (back.tombstoned_at is not None) == (compacted == "before")
    assert (back.user_id, back.is_saved, back.released, back.released_by, back.released_ts) == (
        "-",
        False,
        True,
        None,
        None,
    )
    if compacted == "after":
        await _compact(org, [key], summary="compact-2")
    kept = await _head(org, key)  # the landing kept it
    assert kept is not None and kept.tombstoned_at is not None
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert (done.undone, done.tombstoned, done.released) == (1, 0, 0)
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    after = await _head(org, key)
    assert after is not None and after.tombstoned_at is None
    assert after.released and after.released_by is None


async def test_a_clickhouse_restore_leaves_a_skipped_turn_the_saver_dash_unsaved(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The saver '-' names nobody, so its flag-clearing unsave keeps a release that names no
    user: a later compaction's landing keeps the head, and a ClickHouse restore that lost
    that compaction's summary leaves the turn the earlier summary skipped live."""
    org = unique_org("states")
    _only(monkeypatch, org)
    key = ("t", "a", "m1")
    _turn(ch_client, org, "m1")
    assert await _save(org, key, "-")
    since = _now() - timedelta(minutes=2)
    _turn(ch_client, org, "compact-1", role="system", metadata='{"compacted_from": ["m1"]}')
    async with pg.transaction() as conn:
        cleared = await states.clear_saved(conn, org, NS, key, user_id="-")
        assert cleared is not None
        held = await states.publish(conn, org, NS, [cleared], held=True)
    await state_publish.send(held)
    assert (cleared.user_id, cleared.released, cleared.released_by) == ("-", True, None)
    await _compact(org, [key], summary="compact-2")
    kept = await _head(org, key)  # the landing kept it
    assert kept is not None and kept.tombstoned_at is not None
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert (done.undone, done.tombstoned, done.released) == (1, 0, 0)
    assert _served(ch_client, org) == {"m1": ("-", False, False)}


@pytest.mark.parametrize("tombstone", ["undo", "summary-lost", "summary-kept"])
async def test_a_clickhouse_restore_runs_a_removing_unsave_after_the_point_again(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch, tombstone: str
) -> None:
    """The release outlasts a later tombstone: an undo's still pending, a landed
    compaction's whose summary the restore lost (taken back, the head kept), and a landed
    compaction's whose summary it kept."""
    org = unique_org("states")
    _only(monkeypatch, org)
    since = _now() - timedelta(minutes=2)
    key = ("t", "a", "m1")
    assert await _save(org, key, "u")
    head = await _release(org, key, "u")
    later = head.ts + timedelta(seconds=2)
    # The restored turns predate the unsave or share its ts, the bound it deleted up to;
    # turns other writers appended later stay.
    _turn(ch_client, org, "m1", ts=to_naive_utc(head.ts - timedelta(seconds=1)))
    _turn(ch_client, org, "m1", ts=to_naive_utc(head.ts))
    _turn(ch_client, org, "m1", user_id="w", ts=to_naive_utc(head.ts + timedelta(seconds=1)))
    _turn(ch_client, org, "m1", ts=to_naive_utc(later))
    summary = "" if tombstone == "undo" else f"compact-{tombstone}"
    if tombstone == "summary-kept":
        _turn(ch_client, org, summary, role="system", metadata='{"compacted_from": ["m1"]}')
    # The tombstone of the later turn raises the head's ts past the release's; an undo's
    # publication is still pending, a compaction's lands.
    async with pg.transaction() as conn:
        [tomb] = await states.upsert_tombstones(
            conn, org, NS, [(*key, later)], at=_now(), summary_msg_id=summary
        )
        held = await states.publish(conn, org, NS, [tomb], held=tombstone != "undo")
    await state_publish.send(held)
    assert tomb.ts == later and tomb.released_ts == head.ts
    stays = await _head(org, key)
    assert stays is not None and stays.released_by == "u"
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert done.released == 1
    assert done.undone == (1 if tombstone == "summary-lost" else 0)
    left = ch_client.query(
        "SELECT user_id FROM loom.conversations WHERE org = {org:String} AND msg_id = 'm1' "
        "ORDER BY ts",
        parameters={"org": org},
    ).result_rows
    assert [r[0] for r in left] == ["w", "-"]
    after = await _head(org, key)
    assert after is not None and (after.released_by, after.released_ts) == ("u", head.ts)
    assert (after.tombstoned_at is None) == (tombstone == "summary-lost")
