"""The conversation message heads on a Postgres database of their own beside the test
ClickHouse (server/knowledge/store/pg_conversation_states.py, published by
server/knowledge/app/state_publish.py): the first of two savers takes an unowned message,
a tombstone refuses a save before and after its landing deleted its head, an unfinished
erasure that took a key refuses its save, tombstones skip saved and tombstoned messages, a
release supersedes the saved version, a landing deletes the unclaimed tombstone heads it
sent and keeps a claimed one, a send that fails leaves its job to the delivery pass, the
user erasure records what it takes, deletes a released head whose tombstone landed and
clears the release of the others, the session erasure fences its jobs once its heads are
gone, the retention walk deletes what governs nothing, the restores, a head's size, the
reads and the SQL view that leave compacted turns out, a turn saved after its window was
read, a save refused while a tombstone's publication is pending, and an undo of an import
that pages to its end."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.cli.sql_access import _login_check
from server.core import ch, pg, pg_lease
from server.core.datetimes import to_naive_utc
from server.core.schema import mode_views
from server.erasure.store import mutations, steps_ledgers, steps_pg
from server.insights.app import sql_access
from server.insights.domain.sql_surface import Scope
from server.knowledge.api.models_conversations import (
    ConversationSaveMessageInput,
    ConversationUndoImportInput,
)
from server.knowledge.app import (
    conversation_undo,
    conversations,
    state_publish,
    state_restore,
    state_retention,
    state_tombstones,
)
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_conversation_states as states
from server.knowledge.store import session_lexical
from server.settings import settings
from server.workers import pass_context
from server.workers import pg_publish_jobs as loop
from tests.integration._pg_database import own_database
from tests.integration._resources import ch_client_from_env, unique_org
from tests.unit.session_reach_fakes import everyone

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
    assert (stored.user_id, stored.is_saved, stored.released_by) == ("-", False, "u")
    assert stored.released_ts == stored.ts
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    # A later save clears the release.
    assert await _save(org, key, "v")
    stored = await _head(org, key)
    assert stored is not None
    assert (stored.user_id, stored.released_by, stored.released_ts) == ("v", "", None)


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
        "SELECT msg_id, user_id, released_by FROM loom.conversation_states WHERE org = $1 "
        "ORDER BY msg_id",
        org,
    )
    # `landed`'s tombstone is in the projection, so its head goes; `held`'s is not, and
    # `released`'s head, which no tombstone holds, stays for retention.
    assert [tuple(r) for r in rows] == [("held", "-", ""), ("other", "v", ""), ("rel", "-", "")]
    kept = await _head(org, held)
    assert kept is not None and kept.released_ts is None
    residue = await steps_pg.pg_residue(org, "user_id", "u")
    assert residue["pg:loom.conversation_states"] == 0
    # The tombstone lands, and its landing deletes the head.
    await loop.run([state_publish.PUBLISHER], until=loop.budget_end())
    assert await _head(org, held) is None
    assert _served(ch_client, org)["held"] == ("-", False, True)


async def test_a_user_erasure_reads_a_publication_a_completion_ended_while_it_waited(
    stores: str,
) -> None:
    """A completion ends its job, then locks the released tombstone head it sent, which
    `delete_landed` keeps. The erasure's page waits for that lock before it reads the job,
    so it sees the tombstone landed and deletes the head: had it read the job before the
    wait, it would only clear the release, and nothing would delete the head."""
    org = unique_org("states")
    key = ("t", "a", "m1")
    assert await _save(org, key, "u")
    await _release(org, key, "u")
    [tomb] = await _compact(org, [key], held=False)  # a tombstone and a ready job
    async with pg.transaction() as completion:
        await completion.execute(
            "UPDATE loom.jobs SET state = 'done' WHERE org = $1 AND kind = $2",
            org,
            state_publish.KIND,
        )
        assert await states.delete_landed(completion, [(org, NS, *key, tomb.version)]) == 0
        erasing = asyncio.create_task(steps_pg.delete_pg_conversation_states_by_user(org, "u"))
        pid = await completion.fetchval("SELECT pg_backend_pid()")
        for _ in range(200):  # until the erasure's page waits on the head
            if await pg.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))", pid
            ):
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("the erasure does not wait on the head's lock")
    assert await erasing == 1
    assert await _head(org, key) is None


async def test_a_user_erasure_deletes_a_landed_tombstone_whose_release_was_never_sent(
    stores: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The release's own job, still pending, names its releaser, while the tombstoned head
    names nobody, so that job will send nothing: it does not keep the head."""
    org = unique_org("states")
    key = ("t", "a", "m1")
    assert await _save(org, key, "u")
    insert = loop.insert

    async def refused(table: str, rows: list[dict[str, Any]]) -> None:
        raise ch.LateSendError("late")

    monkeypatch.setattr(loop, "insert", refused)
    with pytest.raises(pg_lease.PublicationPending):
        await _release(org, key, "u")
    monkeypatch.setattr(loop, "insert", insert)
    await _compact(org, [key])
    head = await _head(org, key)
    assert head is not None and head.tombstoned_at is not None and head.released_by == "u"
    assert await steps_pg.delete_pg_conversation_states_by_user(org, "u") == 1
    assert await _head(org, key) is None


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
        "released_by, released_ts, ts, version) VALUES ($1, $2, 't', 'a', 'rel', 'u', $3, $3, $4)",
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
    assert (back.released_by, back.released_ts) == ("u", release.ts)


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


async def test_a_clickhouse_restore_leaves_a_skipped_turn_whose_releaser_was_erased(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The releaser's erasure clears the release of a head no tombstone holds and keeps the
    head, so the turn another writer appended to since keeps a head and a later ClickHouse
    restore leaves it live, as ClickHouse-only does."""
    org = unique_org("states")
    _only(monkeypatch, org)
    key = ("t", "a", "m1")
    _turn(ch_client, org, "m1")
    assert await _save(org, key, "u")
    since = _now() - timedelta(minutes=2)
    _turn(ch_client, org, "compact-x", role="system", metadata='{"compacted_from": ["m1"]}')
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
    assert (kept.user_id, kept.released_by, kept.released_ts) == ("-", "", None)
    residue = await steps_pg.pg_residue(org, "user_id", "u")
    assert residue["pg:loom.conversation_states"] == 0
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert (done.tombstoned, done.released) == (0, 0)
    assert _served(ch_client, org) == {"m1": ("-", False, False)}
    left = ch_client.query(
        "SELECT user_id FROM loom.conversations WHERE org = {org:String} AND msg_id = 'm1'",
        parameters={"org": org},
    ).result_rows
    assert [r[0] for r in left] == ["w"]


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
    # The restored turn predates the unsave; turns other writers appended later stay.
    _turn(ch_client, org, "m1", ts=to_naive_utc(head.ts - timedelta(seconds=1)))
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


async def _embedding(org: str, msg_id: str, *, user_id: str, saved: bool) -> None:
    """A failed embed's row (no vector), which the client pads to the coded width."""
    row = {
        "org": org,
        "namespace": NS,
        "agent": "a",
        "thread_id": "t",
        "msg_id": msg_id,
        "role": "user",
        "content_excerpt": "text",
        "embedding_model": "model",
        "embedding": [],
        "user_id": user_id,
        "is_saved": saved,
        "saved_at": _now().replace(tzinfo=None) if saved else None,
        "ts": _now().replace(tzinfo=None),
    }
    await ch.get_client().insert("loom.conversation_embeddings", [row])


async def test_a_clickhouse_restore_writes_the_later_saved_state_onto_the_embeddings(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("states")
    _only(monkeypatch, org)
    since = _now() - timedelta(minutes=2)
    # The rows as the restore left them, from before the saves and unsaves below: "taken"
    # is v's, and v then saves and releases it and u claims it.
    rows = (("saved", "-", False), ("kept", "u", True), ("gone", "u", True), ("taken", "v", True))
    for msg_id, user_id, saved in rows:
        _turn(ch_client, org, msg_id, user_id=user_id)
        await _embedding(org, msg_id, user_id=user_id, saved=saved)
    for msg_id in ("saved", "kept", "gone"):
        assert await _save(org, ("t", "a", msg_id), "u")
    assert await _save(org, ("t", "a", "taken"), "v")
    async with pg.transaction() as conn:
        assert await states.clear_saved(conn, org, NS, ("t", "a", "kept"), user_id="u")
        assert await states.release_saved(conn, org, NS, ("t", "a", "gone"), user_id="u")
        assert await states.release_saved(conn, org, NS, ("t", "a", "taken"), user_id="v")
    assert await _save(org, ("t", "a", "taken"), "u")
    done = await state_restore.reconcile(ch.get_client(), "clickhouse", since)
    assert (done.resaved, done.released) == (3, 1)
    served = ch_client.query(
        "SELECT msg_id, user_id, is_saved, saved_at IS NOT NULL, tombstoned_at IS NOT NULL "
        "FROM loom.conversation_embeddings FINAL WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    assert {r[0]: tuple(r[1:]) for r in served} == {
        "saved": ("u", True, True, False),
        "kept": ("u", False, False, False),
        "gone": ("u", False, False, True),
        "taken": ("u", True, True, False),
    }


# --- tombstones: compaction and undo --------------------------------------------------------

WRITER = "human:a@x.io"
BATCH = "imp_0123456789abcdef"
_COLUMNS = (
    "org, namespace, agent, thread_id, msg_id, role, content, user_id, metadata, writer, ts, "
    "tombstoned_at"
).split(", ")


def _rows(ch_client: Any, rows: list[dict[str, Any]]) -> None:
    """Turns of the thread `t` of agent `a` unless a row says otherwise."""
    defaults = {
        "namespace": NS,
        "agent": "a",
        "thread_id": "t",
        "role": "user",
        "user_id": "-",
        "metadata": "{}",
        "writer": WRITER,
        "tombstoned_at": None,
    }
    data = [{**defaults, "content": f"turn {r['msg_id']}", **r} for r in rows]
    ch_client.insert(
        "loom.conversations", [[r[c] for c in _COLUMNS] for r in data], column_names=_COLUMNS
    )


async def test_compacted_turns_leave_the_thread_the_search_and_the_sql_view(
    stores: str, ch_client: Any
) -> None:
    """A compaction's heads, a key Postgres cannot store among them, leave the thread's
    reads, a session search and the SQL view; another agent's copy of a compacted turn
    stays, a turn ClickHouse stamped stays out, and a SQL user reads its grant alone."""
    org = unique_org("states")
    t0 = _now() - timedelta(minutes=10)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(4)]
        + [
            {"org": org, "agent": "b", "msg_id": "m0", "ts": t0},
            {"org": org, "msg_id": "stamped", "ts": t0 + timedelta(seconds=5), "tombstoned_at": t0},
            {"org": org, "msg_id": "nul\x00id", "ts": t0 + timedelta(seconds=6)},
            {"org": org, "namespace": "other", "msg_id": "m9", "ts": t0},
        ],
    )
    compacted = [
        ("t", "a", "m0", t0),
        ("t", "a", "m1", t0 + timedelta(seconds=1)),
        ("t", "a", "nul\x00id", t0 + timedelta(seconds=6)),
    ]
    taken, pending = await state_tombstones.tombstone(
        org, NS, compacted, at=_now(), summary_msg_id="s1"
    )
    assert taken == {r[:3] for r in compacted} and pending is None
    assert await _head(org, ("t", "a", "m0")) is None  # landed, so deleted
    await state_tombstones.replayed(org, NS, [r[:3] for r in compacted])

    reach = everyone(NS)
    thread = await conversation_repo.list_thread(org, NS, "a", "t", reach=reach)
    assert [r.msg_id for r in thread] == ["m2", "m3"]
    assert await conversation_repo.count_thread_msgs(org, NS, "a", "t", reach=reach) == 2
    live = await conversation_repo.live_messages(org, NS, "a", "t")
    assert [r["msg_id"] for r in live] == ["m2", "m3"]
    every_agent = await conversation_repo.list_thread(org, NS, None, "t", reach=reach)
    assert sorted(r.msg_id for r in every_agent) == ["m0", "m2", "m3"]
    found, short = await session_lexical.rank_live_conversations(
        session_lexical.TurnFilter(org, [NS], reach, thread_id="t"),
        None,
        window=10,
        order="recent",
        cap=100,
    )
    assert sorted(r["msg_id"] for r in found) == ["m0", "m2", "m3"] and not short

    assert mode_views.stale(ch_client) == []  # the run that migrated it put the variant in
    user = "it_states_sql_" + uuid.uuid4().hex[:12]
    client = ch.get_client()
    granted = await sql_access.grant(user, Scope(org, (NS,)), login_check=_login_check, ch=client)
    try:
        reader = ch_client_from_env(username=user, password=granted.password)
        try:
            seen = reader.query(
                "SELECT agent, msg_id FROM loom.sql_v1_conversations ORDER BY msg_id, agent"
            ).result_rows
        finally:
            reader.close()
    finally:
        await sql_access.revoke(user, ch=client)
    assert seen == [("b", "m0"), ("a", "m2"), ("a", "m3")]


async def test_a_turn_saved_after_the_window_was_read_is_not_tombstoned(
    stores: str, ch_client: Any
) -> None:
    """A save that lands while the summary is written flags the turn's rows: the
    tombstone, under the saved-message lock, leaves it in the thread and the saved list."""
    org = unique_org("states")
    t0 = _now() - timedelta(minutes=10)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(4)],
    )
    window = await conversation_repo.live_messages(org, NS, "a", "t")
    await conversation_repo.mark_message_saved(
        "loom.conversations", org, NS, "a", "t", "m1", user_id="u"
    )
    read = [("t", "a", str(r["msg_id"]), r["ts"]) for r in window[:2]]
    async with conversation_repo.saved_message_write_lock(org, NS, "t"):
        taken, pending = await state_tombstones.tombstone(
            org, NS, read, at=_now(), summary_msg_id="s1"
        )
    assert taken == {("t", "a", "m0")} and pending is None
    thread = await conversation_repo.list_thread(org, NS, "a", "t", reach=everyone(NS))
    assert [r.msg_id for r in thread] == ["m1", "m2", "m3"]
    assert await _head(org, ("t", "a", "m1")) is None


async def test_a_save_while_a_tombstone_publication_is_pending_is_refused(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tombstone whose send failed is in its head alone until the delivery pass lands it:
    a save of the turn meanwhile is refused as deleted and flags no row, and once delivered
    the turn is out of the thread and saved by nobody."""
    org = unique_org("states")
    t0 = _now() - timedelta(minutes=10)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(3)],
    )
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 1)
    insert = loop.insert

    async def refused(table: str, rows: list[dict[str, Any]]) -> None:
        raise ch.LateSendError("late")

    monkeypatch.setattr(loop, "insert", refused)
    async with conversation_repo.saved_message_write_lock(org, NS, "t"):
        taken, pending = await state_tombstones.tombstone(
            org, NS, [("t", "a", "m0", t0)], at=_now(), summary_msg_id="s1"
        )
    assert taken == {("t", "a", "m0")} and pending is not None
    save = ConversationSaveMessageInput(
        org=org,
        namespace=NS,
        agent="a",
        conversation_id="t",
        message_id="m0",
        role="user",
        content="turn m0",
        user_id="u",
    )
    out = await conversations.handle_conversation_save_message(save)
    assert (out.indexed, out.reason) == (False, "deleted")

    monkeypatch.setattr(loop, "insert", insert)
    await asyncio.sleep(1.2)  # the held job's lease ends
    monkeypatch.setattr(settings, "pg_delivery_lease_seconds", 30)
    await loop.run([state_publish.PUBLISHER], until=loop.budget_end())
    thread = await conversation_repo.list_thread(org, NS, "a", "t", reach=everyone(NS))
    assert [r.msg_id for r in thread] == ["m1", "m2"]
    stored = await conversation_repo.message_state(org, NS, "a", "t", "m0", user_id="u")
    assert stored is not None and stored.tombstoned and stored.unsaved == 1
    assert await conversation_repo.saved_turns(org, NS, [("t", "a", "m0")]) == set()
    out = await conversations.handle_conversation_save_message(save)
    assert (out.indexed, out.reason) == (False, "deleted")


async def test_an_undo_of_a_large_import_pages_to_its_end(
    stores: str, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each call tombstones a page of heads and reads the next through the projection; a
    turn saved since the import, which a save still flags on its rows, is never read,
    counted or removed."""
    org = unique_org("states")
    meta = json.dumps({"import_batch": BATCH})
    t0 = _now() - timedelta(minutes=10)
    _rows(
        ch_client,
        [
            {
                "org": org,
                "agent": "cli",
                "thread_id": f"t{i:02d}",
                "msg_id": f"m{j}",
                "metadata": meta,
                "ts": t0 + timedelta(seconds=j),
            }
            for i in range(25)
            for j in range(2)
        ],
    )
    await conversation_repo.mark_message_saved(
        "loom.conversations", org, NS, "cli", "t00", "m0", user_id=WRITER
    )

    async def writers(org_: str, me: str) -> tuple[str, ...]:
        return (WRITER,)

    monkeypatch.setattr(conversation_undo, "session_owner", lambda: WRITER)
    monkeypatch.setattr(conversation_undo, "my_writer_list", writers)
    calls = []
    for _ in range(6):
        out = await conversation_undo.handle_conversation_undo_import(
            ConversationUndoImportInput(org=org, namespace=NS, batch_id=BATCH)
        )
        calls.append((out.turns_removed, out.threads, out.more))
        if not out.more:
            break
    assert calls == [(19, 10, True), (20, 10, True), (10, 5, False)]
    left = await conversation_repo.list_thread(org, NS, None, "t00", reach=everyone(NS))
    assert [r.msg_id for r in left] == ["m0"]
    assert await conversation_repo.list_thread(org, NS, None, "t24", reach=everyone(NS)) == []
