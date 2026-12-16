"""A conversation message's saved state under the Postgres authority: a save claims the
message's head and an unsave clears or releases it, each published before it answers, and
no statement rewrites the rows' saved state (docs/architecture/storage-layout.md,
"Conversation state")."""

from __future__ import annotations

import ast
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.core.pg_lease import PublicationPending
from server.knowledge.app import conversations as app
from server.knowledge.app import saved_boot, state_publish, state_saves
from server.knowledge.store import conversations as repo
from server.knowledge.store import pg_conversation_states
from server.knowledge.store.pg_conversation_states import Head, unheadable
from tests.unit.ch_fake import RecordingCH
from tests.unit.session_reach_fakes import everyone
from tests.unit.test_conversation_live_reads import Recorder
from tests.unit.test_conversation_saved_messages import (
    _embedding,
    _save_input,
    _Store,
    _stored,
    _stub_unsave,
    _unsave_input,
)

ROOT = Path(__file__).resolve().parents[2]
AT = datetime(2026, 5, 1, 12, 0, tzinfo=UTC)
KEY = ("c-1", "client", "m-1")


@pytest.fixture(autouse=True)
def _leases_and_reach(monkeypatch: pytest.MonkeyPatch) -> None:
    from tests.unit.claims_fake import held_leases
    from tests.unit.session_reach_fakes import every_session

    held_leases(monkeypatch)
    monkeypatch.setattr(app, "session_reach", every_session)


class _Heads:
    """state_saves and the replay probe under the Postgres authority: what each was given.
    `refuse` makes a claim refused, `late` a send answer PUBLICATION_PENDING, `replay` the
    probe find a publication not landed."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.claims: list[tuple[Any, ...]] = []
        self.unsaves: list[tuple[Any, ...]] = []
        self.sent: list[Any] = []
        self.probed: list[Any] = []
        self.refuse = self.late = self.replay = False

        async def claim(org, namespace, key, *, ts, user_id):
            self.claims.append((org, namespace, key, ts, user_id))
            return None if self.refuse else ["job"]

        async def unsave(org, namespace, key, *, user_id, remove):
            self.unsaves.append((org, namespace, key, user_id, remove))
            return ["job"]

        async def send(held):
            self.sent.append(list(held))
            if self.late:
                raise PublicationPending

        async def replayed(org, namespace, keys):
            self.probed.append(list(keys))
            if self.replay:
                raise PublicationPending

        monkeypatch.setattr(pg, "enabled", lambda: True)
        monkeypatch.setattr(state_saves, "claim", claim)
        monkeypatch.setattr(state_saves, "unsave", unsave)
        monkeypatch.setattr(state_publish, "send", send)
        monkeypatch.setattr(state_publish, "replayed", replayed)


@pytest.fixture
def heads(monkeypatch: pytest.MonkeyPatch) -> _Heads:
    return _Heads(monkeypatch)


# --- save ---------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_save_claims_the_head_and_flags_no_row(monkeypatch, heads) -> None:
    store = _Store(
        monkeypatch,
        [_stored(owners=("-",), unsaved=1), _stored(owners=("-", "u-1"), unsaved=0)],
        _embedding(current=1, unsaved=1),
    )

    out = await app.handle_conversation_save_message(_save_input())

    assert out.indexed is True and out.reason == ""
    assert [c[2:] for c in heads.claims] == [(KEY, _stored().ts, "u-1")]
    assert heads.sent == [["job"]]
    # the embedding takes its version row; the transcript rows keep what they hold
    assert store.marked == [("loom.conversation_embeddings", "u-1")]
    assert heads.probed == [[KEY]]


@pytest.mark.asyncio
async def test_a_saved_turn_written_by_the_save_carries_no_flag(monkeypatch, heads) -> None:
    """A turn the transcript does not hold is written with its saver as its user, and the
    head holds the saved state."""
    store = _Store(
        monkeypatch,
        [None, _stored(owners=("u-1",), unsaved=1), _stored(owners=("u-1",), unsaved=0)],
        _embedding(current=0),
    )

    await app.handle_conversation_save_message(_save_input())

    [(row, _)] = store.appends
    assert row.user_id == "u-1" and row.is_saved is False and row.saved_at is None
    assert len(heads.claims) == 1 and store.embeddings[0]["is_saved"] is True


@pytest.mark.asyncio
async def test_a_late_save_publication_answers_pending_after_the_embedding(
    monkeypatch, heads
) -> None:
    """A send that did not land answers PUBLICATION_PENDING once the embedding row is
    written, so the saved search finds the message once its head lands, with no retry."""
    heads.late = True
    store = _Store(
        monkeypatch,
        [_stored(unsaved=1), _stored(owners=("-", "u-1"), unsaved=0)],
        _embedding(current=0),
    )

    with pytest.raises(PublicationPending):
        await app.handle_conversation_save_message(_save_input())

    assert len(store.embeddings) == 1 and store.embeddings[0]["user_id"] == "u-1"


@pytest.mark.asyncio
async def test_a_save_replay_answers_pending_until_its_publication_lands(
    monkeypatch, heads
) -> None:
    heads.replay = True
    store = _Store(monkeypatch, [_stored(owners=("u-1",), unsaved=0)], _embedding())

    with pytest.raises(PublicationPending):
        await app.handle_conversation_save_message(_save_input())
    assert heads.claims == [] and store.marked == []

    heads.replay = False
    out = await app.handle_conversation_save_message(_save_input())
    assert out.indexed is True and out.reason == "duplicate"


@pytest.mark.asyncio
async def test_a_claim_the_head_refuses_answers_as_another_users_turn(monkeypatch, heads) -> None:
    """Refused for a tombstone in ClickHouse alone, or an erasure still running: answered as
    ClickHouse-only answers a turn another user claimed, with nothing more written."""
    heads.refuse = True
    store = _Store(monkeypatch, [_stored(unsaved=1)], _embedding(current=1, unsaved=1))

    out = await app.handle_conversation_save_message(_save_input())

    assert out.indexed is False and out.reason == "owner_mismatch"
    assert store.marked == [] and heads.sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field", ["conversation_id", "agent", "message_id", "user_id"], ids=lambda f: f
)
async def test_a_save_of_a_key_postgres_cannot_store_answers_422(
    monkeypatch, heads, field: str
) -> None:
    store = _Store(monkeypatch, [_stored(unsaved=1)], _embedding())
    data = _save_input().model_dump()
    data[field] = "a\x00b"

    with pytest.raises(ValidationError) as refused:
        await app.handle_conversation_save_message(type(_save_input())(**data))

    assert refused.value.extra["field"] == field
    assert store.appends == [] and store.marked == [] and heads.claims == []


# Three ids of 256 four-byte characters, the longest the wire takes: with the org, the
# namespace and the agent they pass the index entry Postgres takes.
LONG = "\U0001f600" * 256


@pytest.mark.asyncio
async def test_a_save_of_a_key_too_long_for_postgres_answers_422(monkeypatch, heads) -> None:
    store = _Store(monkeypatch, [_stored(unsaved=1)], _embedding())
    data = {**_save_input().model_dump(), "conversation_id": LONG, "message_id": LONG}

    with pytest.raises(ValidationError) as refused:
        await app.handle_conversation_save_message(type(_save_input())(**{**data, "user_id": LONG}))

    assert refused.value.extra["field"] == "message_id"
    assert store.appends == [] and store.marked == [] and heads.claims == []


# --- unsave -------------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("recording", [False, True], ids=["removing", "clearing"])
async def test_an_unsave_writes_the_head_after_the_rows(monkeypatch, heads, recording) -> None:
    calls = _stub_unsave(monkeypatch, owner="u-1", recording=recording)

    out = await app.handle_conversation_unsave_message(_unsave_input())

    assert out.found is True and out.removed is (not recording)
    # the embedding first, then the transcript rows, then the head
    assert [c["table"] for c in calls] == ["loom.conversation_embeddings", "loom.conversations"]
    assert heads.unsaves == [("o", "n", ("c-1", "chat-bot", "m-1"), "u-1", not recording)]
    assert heads.sent == [["job"]]


@pytest.mark.asyncio
async def test_a_late_unsave_publication_answers_pending_after_its_writes(
    monkeypatch, heads
) -> None:
    heads.late = True
    calls = _stub_unsave(monkeypatch, owner="u-1", recording=False)

    with pytest.raises(PublicationPending):
        await app.handle_conversation_unsave_message(_unsave_input())
    assert len(calls) == 2 and len(heads.unsaves) == 1


@pytest.mark.asyncio
async def test_an_unsave_replay_answers_pending_until_its_publication_lands(
    monkeypatch, heads
) -> None:
    """The replay reads the head its first run released (no saver) and the embedding it
    unsaved: without the probe it would answer found=false at once."""
    heads.replay = True
    _stub_unsave(monkeypatch, owner=None, recording=False)

    with pytest.raises(PublicationPending):
        await app.handle_conversation_unsave_message(_unsave_input())

    heads.replay = False
    out = await app.handle_conversation_unsave_message(_unsave_input())
    assert out.found is False


@pytest.mark.asyncio
async def test_an_unsave_of_a_key_postgres_cannot_store_answers_422(monkeypatch, heads) -> None:
    calls = _stub_unsave(monkeypatch, owner="u-1", recording=False)
    data = _unsave_input().model_dump()
    data["message_id"] = "m\x00"

    with pytest.raises(ValidationError) as refused:
        await app.handle_conversation_unsave_message(type(_unsave_input())(**data))
    assert refused.value.extra["field"] == "message_id" and calls == [] and heads.unsaves == []


@pytest.mark.asyncio
async def test_an_unsave_of_a_key_too_long_for_postgres_answers_422(monkeypatch, heads) -> None:
    calls = _stub_unsave(monkeypatch, owner="u-1", recording=False)
    data = _unsave_input().model_dump()
    data.update(conversation_id=LONG, message_id=LONG, user_id=LONG)

    with pytest.raises(ValidationError) as refused:
        await app.handle_conversation_unsave_message(type(_unsave_input())(**data))
    assert refused.value.extra["field"] == "message_id" and calls == [] and heads.unsaves == []


def test_a_key_or_saver_postgres_cannot_store_has_no_head() -> None:
    assert not unheadable("o", "n", KEY, "u-1")
    assert unheadable("o", "n", KEY, "u\x00")
    assert unheadable("o", "n", ("c-1", "client", "m\x00"), "u-1")
    assert unheadable("o", "n", ("c-1", "client", "m" * 2600), "u-1")


# --- the boot copy ------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_clickhouse_only_boot_copies_nothing(monkeypatch) -> None:
    async def sent(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a statement was sent")

    monkeypatch.setattr(pg_conversation_states, "copy_ended", sent)
    ch = RecordingCH()
    assert await saved_boot.copy_at_boot(ch) == saved_boot.Copied()
    assert ch.statements() == []


@pytest.mark.asyncio
async def test_saved_rows_past_the_boot_budget_refuse_the_boot_naming_the_command(
    monkeypatch,
) -> None:
    async def not_ended() -> bool:
        return False

    async def walked(*_a: Any, **_k: Any) -> saved_boot.Copied:
        raise AssertionError("walked")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_conversation_states, "copy_ended", not_ended)
    monkeypatch.setattr(saved_boot, "walk", walked)
    many = saved_boot.SAVED_BOOT_COPY_MAX_ROWS + 1
    ch = RecordingCH().on("SELECT count() AS n", [{"n": many}])
    with pytest.raises(saved_boot.SavedCopyTooLarge, match="loom knowledge copy-saved"):
        await saved_boot.copy_at_boot(ch)


def test_the_copy_saved_command_refuses_under_clickhouse_only(capsys) -> None:
    from server.cli.knowledge import _cmd_copy_saved

    assert _cmd_copy_saved(None) == 2  # type: ignore[arg-type]
    assert "ClickHouse-only" in capsys.readouterr().err


# --- the point reads ----------------------------------------------------------------------


def _head(*, user_id: str = "u-1", saved: bool = True, gone: bool = False) -> Head:
    return Head(
        org="o",
        namespace="n",
        thread_id="t",
        agent="a",
        msg_id="m",
        user_id=user_id,
        is_saved=saved,
        saved_at=AT if saved else None,
        tombstoned_at=AT if gone else None,
        summary_msg_id="",
        released_by="",
        released_ts=None,
        ts=AT,
        version=1,
    )


@pytest.mark.parametrize(
    ("head", "caller", "unsaved"),
    [
        (_head(), "u-1", 0),
        (_head(), "u-2", 1),
        (_head(saved=False), "u-1", 1),
        (None, "u-1", 1),
    ],
    ids=["caller-saved", "another-user", "claim-cleared", "no-head"],
)
def test_the_head_decides_a_messages_saved_state(head, caller: str, unsaved: int) -> None:
    """The rows' own flags never read 0 under the Postgres authority, where a save leaves
    them as written: the head decides, and its saver is an owner and the message's user."""
    rows = _stored(owners=("-",), unsaved=1)
    folded = repo._with_head(rows, head, caller)
    assert folded.unsaved == unsaved
    if head is None:
        assert folded == rows.model_copy(update={"saved_at": None})
        return
    assert folded.owners == ("-", "u-1") and folded.user_id == "u-1"
    assert folded.saved_at == (AT.replace(tzinfo=None) if head.is_saved else None)


def test_a_tombstone_head_on_its_way_reads_as_tombstoned() -> None:
    folded = repo._with_head(_stored(), _head(user_id="-", saved=False, gone=True), "u-1")
    assert folded.tombstoned is True


@pytest.mark.asyncio
async def test_point_reads_skip_a_key_postgres_cannot_store(monkeypatch) -> None:
    """Such a key has no head, so no read of one is sent."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert await repo.saved_message_owner("o", "n", "a", "t", "m\x00") is None


# --- statements ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_thread_shows_each_messages_saver(monkeypatch) -> None:
    """conversation.get and conversation.list show a saved '-' turn's saver as its user, as
    ClickHouse-only shows the row the save rewrote."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = Recorder()
    await repo.list_thread("o", "ns", None, "t", reach=everyone("ns"), ch=ch)
    [sql] = ch.sql
    user = "if(states.state_user NOT IN ('-', ''), states.state_user, c.user_id)"
    assert f"SELECT c.* REPLACE ({user} AS user_id) FROM (" in sql
    assert "FROM loom.conversation_states WHERE org = {org:String}" in sql


# --- the Postgres-mode mutation inventory --------------------------------------------------

# A ClickHouse UPDATE whose table is a conversation table or a variable.
_UPDATE = re.compile(
    r"ALTER\s+TABLE\s+(?:loom\.conversation(?:s|_embeddings)\b|\{+table\}+)\s+UPDATE\b"
    r"|\bUPDATE\s+(?:loom\.conversation(?:s|_embeddings)\b|\{+table\}+)\s+SET\b"
    r"|mutation=f?\"UPDATE\b"
)
# Each function that sends one, and why under the Postgres authority it rewrites no state
# column of a loom.conversations row (tombstoned_at, is_saved, saved_at, user_id) and no
# loom.conversation_embeddings row.
UPDATES = {
    "server/knowledge/store/conversations.py:mark_message_saved": (
        "an embedding row takes a version row; a turn's rows are refused"
    ),
    "server/knowledge/store/conversations.py:unsave_message": (
        "an embedding row takes a version row; a turn's rows take a lightweight DELETE"
    ),
    "server/knowledge/store/conversations.py:tombstone_messages": (
        "ClickHouse-only: compaction writes tombstone heads"
    ),
    "server/knowledge/store/conversation_batches.py:<module>": (
        "ClickHouse-only: the undo writes tombstone heads"
    ),
    # Exempt: they rewrite loom.conversations' retention stamps by range, in that mode
    # alone, and the stamps hold no state.
    "server/erasure/workers/retention_backfill.py:backfill_step": "the retention stamps",
    "server/erasure/workers/retention_restamp.py:_submit": "the retention stamps",
    "server/erasure/store/retention_restamp.py:lightweight_update": "the retention stamps",
    # Other tables.
    "server/erasure/store/mutations.py:tombstone_scoped": "loom.memory",
    "server/erasure/store/steps_living_documents.py:scrub_document_people": "loom.documents",
    "server/erasure/store/steps_memory.py:supersede_replaced_by_user": "loom.documents",
    "server/erasure/store/steps_memory.py:erase_blobs_by_user": "loom.documents",
    "server/erasure/store/steps_memory.py:stamp_blobs_erased": "loom.documents",
    "server/memory/store/lifecycle.py:_tombstone_where": "the memory tables",
    "server/cli/secrets.py:reseal_postgres": "Postgres tables",
}


def _update_senders() -> set[str]:
    found = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        if not _UPDATE.search(text):
            continue
        name = str(path.relative_to(ROOT))
        lines = text.splitlines(keepends=True)
        rest = set(range(len(lines)))
        for node in ast.parse(text).body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                body = range(node.lineno - 1, node.end_lineno or node.lineno)
                rest -= set(body)
                if _UPDATE.search("".join(lines[i] for i in body)):
                    found.add(f"{name}:{node.name}")
        if _UPDATE.search("".join(lines[i] for i in sorted(rest))):
            found.add(f"{name}:<module>")
    return found


def test_every_update_that_can_reach_a_conversation_table_is_classified() -> None:
    assert _update_senders() == set(UPDATES)


_STATE_MUTATION = re.compile(
    r"ALTER\s+TABLE\s+(?:loom\.conversations|loom\.conversation_embeddings)\b[^;]*?\bUPDATE\b"
)


@pytest.mark.asyncio
@pytest.mark.parametrize("table", repo.SAVED_MESSAGE_TABLES)
async def test_no_save_or_unsave_mutates_a_conversation_row(monkeypatch, table: str) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = Recorder()
    args = ("o", "n", "a", "t", "m")
    if table == "loom.conversation_embeddings":
        await repo.mark_message_saved(table, *args, user_id="u", ch=ch)
    else:
        # a save claims the turn's head instead (`state_saves.claim`)
        with pytest.raises(ValueError):
            await repo.mark_message_saved(table, *args, user_id="u", ch=ch)
    for remove in (False, True):
        await repo.unsave_message(table, *args, user_id="u", remove=remove, when=AT, ch=ch)
    assert ch.sql and not [s for s in ch.sql if _STATE_MUTATION.search(s)]
    if table == "loom.conversations":
        # the removing unsave deletes the rows the claim covered
        [delete] = ch.sql
        assert "DELETE FROM loom.conversations" in delete
        assert "user_id IN ('-', '', {uid:String})" in delete
