"""Saved conversation messages under the Postgres authority, on a Postgres database of its
own beside the test ClickHouse (server/knowledge/app/state_saves.py,
server/knowledge/app/saved_boot.py, server/knowledge/domain/turn_saves.py): a save shows at
once in the saved listing, the thread and the user's reads while the rows keep what their
writer wrote; an unsave hides it at once; an undo page leaves a saved turn out; the export
carries the saver; and the first boot copies the rows' saved state into heads, a key
Postgres cannot store and an unfinished erasure's scope included."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import ch, pg
from server.erasure.store import exports
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.knowledge.app import saved_boot, state_saves
from server.knowledge.store import conversation_batches as batches
from server.knowledge.store import conversations as conversation_repo
from server.knowledge.store import pg_conversation_states as states
from server.knowledge.store import session_lexical
from server.settings import settings
from server.workers import pg_publish_jobs as loop
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org
from tests.unit.session_reach_fakes import everyone

pytestmark = pytest.mark.asyncio

NS = "n"
WRITER = "human:a@x.io"
BATCH = "imp_0123456789abcdef"
_COLUMNS = (
    "org, namespace, agent, thread_id, msg_id, role, content, user_id, metadata, writer, ts, "
    "is_saved, saved_at"
).split(", ")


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


def _rows(ch_client: Any, rows: list[dict[str, Any]]) -> None:
    """Turns of the thread `t` of agent `a` by nobody ('-') unless a row says otherwise."""
    defaults = {
        "namespace": NS,
        "agent": "a",
        "thread_id": "t",
        "role": "user",
        "user_id": "-",
        "metadata": "{}",
        "writer": WRITER,
        "is_saved": False,
        "saved_at": None,
    }
    data = [{**defaults, "content": f"turn {r['msg_id']}", **r} for r in rows]
    ch_client.insert(
        "loom.conversations", [[r[c] for c in _COLUMNS] for r in data], column_names=_COLUMNS
    )


async def _save(org: str, msg_id: str, user: str, *, thread: str = "t") -> None:
    held = await state_saves.claim(org, NS, (thread, "a", msg_id), ts=_now(), user_id=user)
    assert held is not None
    assert await state_saves.send(held) is None


def _own(user: str) -> ReadFilters:
    return ReadFilters(scope="own_user", user_id=user, session_id=None)


async def test_a_save_shows_at_once_and_an_unsave_hides_it(stores: str, ch_client: Any) -> None:
    """A '-' turn U saves is U's in the listing, the thread and the point reads, while its
    row keeps '-' and no flag; a flag-clearing unsave keeps it U's, and a removing one
    deletes the rows and leaves it nobody's."""
    org = unique_org("saves")
    t0 = _now() - timedelta(minutes=5)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(3)],
    )
    await _save(org, "m1", "u")

    listed = await conversation_repo.list_saved_messages(
        org, NS, "a", scope=_own("u"), user_id="u", listed=100
    )
    assert [(r["thread_id"], r["msg_id"], r["content"]) for r in listed] == [("t", "m1", "turn m1")]
    assert listed[0]["saved_at"] is not None
    assert (
        await conversation_repo.list_saved_messages(
            org, NS, "a", scope=WHOLE_NAMESPACE, user_id="v", listed=100
        )
        == []
    )
    assert await conversation_repo.saved_message_ids(
        org, NS, "a", "t", ["m0", "m1"], scope=WHOLE_NAMESPACE, user_id="u"
    ) == {"m1"}
    thread = await conversation_repo.list_thread(org, NS, "a", "t", reach=everyone(NS))
    assert [(r.msg_id, r.user_id) for r in thread] == [("m0", "-"), ("m1", "u"), ("m2", "-")]
    stored = await conversation_repo.message_state(org, NS, "a", "t", "m1", user_id="u")
    assert stored is not None and stored.unsaved == 0 and stored.owners == ("-", "u")
    assert await conversation_repo.saved_message_owner(org, NS, "a", "t", "m1") == "u"
    raw = ch_client.query(
        "SELECT user_id, is_saved FROM loom.conversations WHERE org = {o:String} AND msg_id = 'm1'",
        parameters={"o": org},
    ).result_rows
    assert raw == [("-", False)]

    # A flag-clearing unsave: unsaved, still U's.
    held = await state_saves.unsave(org, NS, ("t", "a", "m1"), user_id="u", remove=False)
    assert await state_saves.send(held) is None
    assert (
        await conversation_repo.list_saved_messages(
            org, NS, "a", scope=WHOLE_NAMESPACE, user_id="u", listed=100
        )
        == []
    )
    thread = await conversation_repo.list_thread(org, NS, "a", "t", reach=everyone(NS))
    assert [r.user_id for r in thread if r.msg_id == "m1"] == ["u"]

    # Saved again, then a removing unsave: the rows go and the head names nobody.
    await _save(org, "m1", "u")
    await conversation_repo.unsave_message(
        "loom.conversations", org, NS, "a", "t", "m1", user_id="u", remove=True, when=_now()
    )
    held = await state_saves.unsave(org, NS, ("t", "a", "m1"), user_id="u", remove=True)
    assert await state_saves.send(held) is None
    assert await conversation_repo.message_state(org, NS, "a", "t", "m1", user_id="u") is None
    assert await conversation_repo.saved_message_owner(org, NS, "a", "t", "m1") is None
    assert (
        await conversation_repo.list_saved_messages(
            org, NS, "a", scope=WHOLE_NAMESPACE, user_id="u", listed=100
        )
        == []
    )


async def test_the_savers_reads_find_a_saved_turn_of_nobody(stores: str, ch_client: Any) -> None:
    """Session search by user, under an own_user token and saved-only, the live turns
    compaction reads, and the user export all find a '-' turn U saved as U's."""
    org = unique_org("saves")
    t0 = _now() - timedelta(minutes=5)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(3)],
    )
    await _save(org, "m2", "u")
    reach = everyone(NS)

    def search(**kw: Any) -> session_lexical.TurnFilter:
        return session_lexical.TurnFilter(org, [NS], reach, **kw)

    async def found(f: session_lexical.TurnFilter) -> list[str]:
        rows = await session_lexical.rank_conversations(f, None, window=10, order="recent")
        return sorted(r["msg_id"] for r in rows)

    assert await found(search(user_id="u")) == ["m2"]
    assert await found(search(scope=_own("u"))) == ["m2"]
    assert await found(search(saved_only=True)) == ["m2"]
    assert await found(search(user_id="v")) == []

    live = await conversation_repo.live_messages(org, NS, "a", "t")
    assert [(r["msg_id"], r["user_id"], bool(r["is_saved"])) for r in live] == [
        ("m0", "-", False),
        ("m1", "-", False),
        ("m2", "u", True),
    ]
    rows, _ = await exports.export_conversations(
        org,
        "user_id",
        "u",
        include_tombstoned=False,
        limit=10,
        max_bytes=10_000,
        as_of=_now(),
    )
    assert [(r["msg_id"], r["user_id"], bool(r["is_saved"])) for r in rows] == [("m2", "u", True)]
    assert rows[0]["saved_at"] is not None


async def test_an_undo_page_leaves_a_saved_turn_out(stores: str, ch_client: Any) -> None:
    """A turn of the batch saved under the Postgres authority is not on the undo's page,
    so a page full of them cannot come back on every call."""
    org = unique_org("saves")
    meta = json.dumps({"import_batch": BATCH})
    t0 = _now() - timedelta(minutes=5)
    _rows(
        ch_client,
        [
            {"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i), "metadata": meta}
            for i in range(4)
        ],
    )
    await _save(org, "m0", "u")
    await _save(org, "m1", "v")
    page = await batches.batch_page(org, NS, [WRITER], BATCH, turns=10)
    assert [r["msg_id"] for r in page] == ["m2", "m3"]


async def test_the_first_boot_copies_the_rows_saved_state(stores: str, ch_client: Any) -> None:
    """The copy writes one head per saved message at its rows' newest ts, sends its
    projection rows and marks its namespace; a key Postgres cannot store gets its
    projection row alone and still lists; an unfinished erasure's user is left out; a
    second run copies nothing, and a run cut off after its send goes on from its walk."""
    org = unique_org("saves")
    t0 = _now() - timedelta(minutes=5)
    t0 = t0.replace(microsecond=t0.microsecond // 1000 * 1000)  # the rows' milliseconds
    saved = {"is_saved": True, "saved_at": t0}
    _rows(
        ch_client,
        [
            {"org": org, "msg_id": "m0", "ts": t0, "user_id": "u", **saved},
            # a second row of the saved message, written later
            {"org": org, "msg_id": "m0", "ts": t0 + timedelta(seconds=9), "user_id": "u", **saved},
            {"org": org, "msg_id": "m1", "ts": t0, "user_id": "-"},
            {"org": org, "msg_id": "nul\x00id", "ts": t0, "user_id": "u", **saved},
            {"org": org, "thread_id": "t2", "msg_id": "m5", "ts": t0, "user_id": "w", **saved},
        ],
    )
    erasure = uuid.uuid4()
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at) "
        "VALUES ($1, $2, 'user_id', 'w', now())",
        org,
        erasure,
    )
    copied = await saved_boot.copy_at_boot(ch.get_client())
    assert copied.unstorable >= 1 and copied.left_out >= 1

    head = (await states.read_by_keys([(org, NS, ("t", "a", "m0"))]))[(org, NS, ("t", "a", "m0"))]
    assert (head.user_id, head.is_saved) == ("u", True)
    assert head.ts == t0 + timedelta(seconds=9)
    assert await states.read_by_keys([(org, NS, ("t2", "a", "m5"))]) == {}
    assert await states.marked_within(org, [NS], 60)
    listed = await conversation_repo.list_saved_messages(
        org, NS, "a", scope=WHOLE_NAMESPACE, user_id="u", listed=100
    )
    assert sorted(r["msg_id"] for r in listed) == ["m0", "nul\x00id"]
    assert await states.copy_ended()
    assert (await saved_boot.copy_at_boot(ch.get_client())).pages == 0

    # A copy cut off between its send and its commit reads the page again from its walk.
    await pg.execute(
        "UPDATE loom.saved_states_backfill SET copied_through = NULL, walk_org = '', "
        "walk_namespace = '', walk_thread = ''"
    )
    await saved_boot.copy_at_boot(ch.get_client())
    again = (await states.read_by_keys([(org, NS, ("t", "a", "m0"))]))[(org, NS, ("t", "a", "m0"))]
    assert again == head


async def test_a_hand_off_writes_the_savers_state_onto_the_embedding(
    stores: str, ch_client: Any
) -> None:
    """Agent a's copy of a '-' turn is compacted, and its embedding passes to agent b's
    copy, which U saved: the version row carries U and the saved flag, so U's saved search
    and erasure find it."""
    org = unique_org("saves")
    t0 = _now() - timedelta(minutes=5)
    t0 = t0.replace(microsecond=t0.microsecond // 1000 * 1000)
    _rows(ch_client, [{"org": org, "msg_id": "m0", "ts": t0, "content": "hello there"}])
    _rows(
        ch_client, [{"org": org, "agent": "b", "msg_id": "m0", "ts": t0, "content": "hello there"}]
    )
    row = {
        "org": org,
        "namespace": NS,
        "agent": "a",
        "thread_id": "t",
        "msg_id": "m0",
        "role": "user",
        "content_excerpt": "hello there",
        "embedding_model": "model",
        "embedding": [],
        "user_id": "-",
        "is_saved": False,
        "saved_at": None,
        "ts": t0.replace(tzinfo=None),
    }
    await ch.get_client().insert("loom.conversation_embeddings", [row])
    held = await state_saves.claim(org, NS, ("t", "b", "m0"), ts=t0, user_id="u")
    assert held is not None and await state_saves.send(held) is None

    from server.knowledge.app import state_tombstones

    taken, pending = await state_tombstones.tombstone(org, NS, [("t", "a", "m0", t0)], at=_now())
    assert taken == {("t", "a", "m0")} and pending is None
    await conversation_repo.tombstone_embeddings(org, NS, "a", "t", msg_ids=["m0"], when=_now())

    handed = ch_client.query(
        "SELECT agent, user_id, is_saved, tombstoned_at IS NULL FROM "
        "loom.conversation_embeddings FINAL WHERE org = {o:String}",
        parameters={"o": org},
    ).result_rows
    assert handed == [("b", "u", True, True)]


async def test_a_threads_turns_name_their_saver(stores: str, ch_client: Any) -> None:
    """The titler's opening turns and its author check take a saved '-' turn as its
    saver's."""
    from server.knowledge.store import thread_turns

    org = unique_org("saves")
    t0 = _now() - timedelta(minutes=5)
    _rows(
        ch_client,
        [{"org": org, "msg_id": f"m{i}", "ts": t0 + timedelta(seconds=i)} for i in range(2)],
    )
    await _save(org, "m0", "u")
    turns = await thread_turns.opening_turns(org, NS, "t", limit=4)
    assert [t["user_id"] for t in turns] == ["u", "-"]
    assert await thread_turns.has_live_turn(org, NS, "t", user_id="u")
    assert not await thread_turns.has_live_turn(org, NS, "t", user_id="v")
