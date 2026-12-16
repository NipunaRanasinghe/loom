"""The explicit-save chat path stays independent of transcript logging."""

from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.knowledge.api.models_conversations import (
    ConversationAppendInput,
    ConversationListSavedMessagesInput,
    ConversationSavedStatusInput,
    ConversationSaveMessageInput,
    ConversationSearchSavedMessagesInput,
    ConversationUnsaveMessageInput,
)
from server.knowledge.store.conversations import StoredEmbedding, StoredMessage
from server.observability.budget_shape import current_budget_shape, note_budget_shape
from tests.unit._fake_credentials import OPENAI_KEY


@pytest.fixture(autouse=True)
def _saved_write_leases(monkeypatch):
    from tests.unit.claims_fake import held_leases

    held_leases(monkeypatch)


@pytest.fixture(autouse=True)
def _every_session(monkeypatch):
    """These tests are not about session reach: the caller reads every session."""
    from server.knowledge.app import conversations as app
    from tests.unit.session_reach_fakes import every_session

    monkeypatch.setattr(app, "session_reach", every_session)


_TS = datetime(2026, 1, 1)


def _save_input() -> ConversationSaveMessageInput:
    return ConversationSaveMessageInput(
        org="o",
        namespace="n",
        agent="client",
        conversation_id="c-1",
        message_id="m-1",
        role="assistant",
        content="A saved answer",
        user_id="u-1",
    )


def _stored(
    *,
    owners: tuple[str, ...] = ("-",),
    tombstoned: bool = False,
    unsaved: int = 1,
    role: str = "assistant",
) -> StoredMessage:
    return StoredMessage(
        role=role,
        content="A logged answer",
        run_id="run-7",
        ts=_TS,
        owners=owners,
        tombstoned=tombstoned,
        unsaved=unsaved,
    )


_MINE = _stored(owners=("u-1",), unsaved=0)


def _embedding(current: int = 1, unsaved: int = 0, foreign: int = 0) -> StoredEmbedding:
    return StoredEmbedding(current=current, unsaved=unsaved, foreign=foreign)


class _Store:
    """Scripted repo answers plus a record of every write the handler made.

    `states` answers message_state in order, the last answer repeating."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        states: list[StoredMessage | None],
        embedding: StoredEmbedding,
    ) -> None:
        from server.knowledge.app import conversations
        from server.knowledge.store import conversations as conversation_repo

        self.states = list(states)
        self.marked: list[tuple[str, str]] = []
        self.embeddings: list[dict[str, Any]] = []
        self.appends: list[tuple[Any, bool]] = []
        self.embed_error = ""

        async def message_state(*_a: object, **_kw: object) -> StoredMessage | None:
            return self.states.pop(0) if len(self.states) > 1 else self.states[0]

        async def embedding_state(*_a: object, **_kw: object) -> StoredEmbedding:
            return embedding

        async def mark(table: str, *_a: object, user_id: str, **_kw: object) -> None:
            self.marked.append((table, user_id))

        async def insert_embedding(row: dict[str, Any], **_kw: object) -> None:
            self.embeddings.append(row)

        async def embed_turn(content: str, **_kw: object) -> Any:
            if self.embed_error:
                return conversations.EmbeddedTurn(content, [], 0, "fake", self.embed_error)
            return conversations.EmbeddedTurn(content, [0.1, 0.2, 0.3], 3, "fake", "")

        async def recheck(*_a: object, **_kw: object) -> None:
            return None

        async def append(msg: Any, *, once_per_identity: bool = False, **_kw: object) -> None:
            self.appends.append((msg, once_per_identity))

        monkeypatch.setattr(conversation_repo, "message_state", message_state)
        monkeypatch.setattr(conversation_repo, "embedding_state", embedding_state)
        monkeypatch.setattr(conversation_repo, "mark_message_saved", mark)
        monkeypatch.setattr(conversation_repo, "insert_embedding", insert_embedding)
        monkeypatch.setattr(conversation_repo, "tombstone_embedding_if_message_gone", recheck)
        monkeypatch.setattr(conversation_repo, "append", append)
        monkeypatch.setattr(conversations, "_embed_turn", embed_turn)
        monkeypatch.setattr(
            conversations, "get_embedder", lambda: SimpleNamespace(model_name="fake")
        )


@pytest.mark.asyncio
async def test_save_message_bypasses_namespace_transcript_logging(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new turn is written saved, with no read of the logging switch (the store
    stub has none to answer)."""
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [None, _MINE], _embedding(current=0))
    note_budget_shape("")
    out = await conversations.handle_conversation_save_message(_save_input())
    assert current_budget_shape() == ""  # one write: the base budget

    ((msg, once_per_identity),) = store.appends
    assert once_per_identity is True
    assert (msg.thread_id, msg.msg_id, msg.user_id, msg.is_saved) == ("c-1", "m-1", "u-1", True)
    # The run id is the caller's, never a marker: saving is the is_saved flag.
    assert msg.run_id == "-"
    ((row,),) = [store.embeddings]
    assert (row["is_saved"], row["user_id"]) == (True, "u-1")
    assert out.indexed is True
    assert out.reason == ""
    assert store.marked == []


@pytest.mark.asyncio
async def test_a_save_whose_block_was_dropped_writes_the_turn_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A block of an erased turn still in the deduplication window drops the
    identity-keyed write; the re-read finds nothing and the turn is written plainly."""
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [None, None, _MINE], _embedding(current=0))
    note_budget_shape("")
    out = await conversations.handle_conversation_save_message(_save_input())

    assert [once for _, once in store.appends] == [True, False]
    assert out.indexed is True
    assert current_budget_shape() == "rewrite"  # + the rewritten row's wait


@pytest.mark.parametrize("stored_owner", ["-", "u-1"])
@pytest.mark.asyncio
async def test_save_flags_a_logged_transcript_turn_in_place(
    monkeypatch: pytest.MonkeyPatch, stored_owner: str
) -> None:
    from server.knowledge.app import conversations

    store = _Store(
        monkeypatch, [_stored(owners=(stored_owner,)), _MINE], _embedding(current=1, unsaved=1)
    )
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is True
    assert out.reason == ""
    assert store.appends == []
    assert store.marked == [
        ("loom.conversations", "u-1"),
        ("loom.conversation_embeddings", "u-1"),
    ]


@pytest.mark.parametrize(
    ("stored", "reason"),
    [
        (_stored(owners=("u-2",)), "owner_mismatch"),
        (_stored(owners=("-", "u-2")), "owner_mismatch"),
        (_stored(owners=("u-1",), tombstoned=True), "deleted"),
        (_stored(role="system"), "unsupported_role"),
        (_stored(role="tool"), "unsupported_role"),
        # An already-saved turn is judged the same way.
        (_stored(owners=("u-2",), unsaved=0), "owner_mismatch"),
        (_stored(owners=("u-1",), tombstoned=True, unsaved=0), "deleted"),
        (_stored(owners=("u-1",), unsaved=0, role="system"), "unsupported_role"),
    ],
)
@pytest.mark.asyncio
async def test_save_refuses_a_turn_it_must_not_claim(
    monkeypatch: pytest.MonkeyPatch, stored: StoredMessage, reason: str
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [stored], _embedding(current=1, unsaved=1))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is False
    assert out.reason == reason
    assert store.marked == []
    assert store.appends == []
    assert store.embeddings == []


@pytest.mark.parametrize("postgres", [True, False])
@pytest.mark.asyncio
async def test_a_tombstone_still_in_its_head_refuses_the_save_under_postgres(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """Under the Postgres authority a compaction's tombstone whose publication has not
    landed is in its head alone, and the projection still reads the turn live: the save's
    read of the message takes the head's tombstone, so its own check refuses it as deleted.
    ClickHouse-only reads no head."""
    from server.core import pg
    from server.knowledge.app import conversations
    from server.knowledge.store import pg_conversation_states as states
    from tests.unit.test_conversation_live_reads import Recorder

    asked: list[Any] = []
    head = states.Head(
        org="o",
        namespace="n",
        thread_id="c-1",
        agent="client",
        msg_id="m-1",
        user_id="-",
        is_saved=False,
        saved_at=None,
        tombstoned_at=_TS,
        summary_msg_id="s1",
        released_by="",
        released_ts=None,
        ts=_TS,
        version=1,
    )

    async def read_by_keys(keys: Any, **_kw: object) -> dict[Any, states.Head]:
        asked.extend(keys)
        return {(head.org, head.namespace, head.key): head}

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(states, "read_by_keys", read_by_keys)
    row = {
        "n": 1,
        "role": "user",
        "content": "hello",
        "last_user_id": "-",
        "run_id": "",
        "writer": "w",
        "last_ts": _TS,
        "last_saved_at": None,
        "owners": ["-"],
        "tombstoned": False,
        "unsaved": 1,
    }
    ch = Recorder({"count() AS n": [row]})
    from server.knowledge.store import conversations as conversation_repo

    stored = await conversation_repo.message_state(
        "o", "n", "client", "c-1", "m-1", user_id="u-1", ch=ch
    )

    assert stored is not None
    if postgres:
        assert asked == [("o", "n", ("c-1", "client", "m-1"))]
        assert conversations._save_refusal(stored, "u-1") == "deleted"
    else:
        assert asked == [] and conversations._save_refusal(stored, "u-1") is None


@pytest.mark.asyncio
async def test_a_save_that_loses_the_claim_leaves_the_embedding_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Another user's save claimed the unowned turn first: the claim matched
    nothing, the re-read shows their ownership, and the embedding is not touched."""
    from server.knowledge.app import conversations

    store = _Store(
        monkeypatch,
        [_stored(owners=("-",)), _stored(owners=("u-2",), unsaved=1)],
        _embedding(current=1, unsaved=1),
    )
    out = await conversations.handle_conversation_save_message(_save_input())

    assert (out.indexed, out.reason) == (False, "owner_mismatch")
    assert store.marked == [("loom.conversations", "u-1")]
    assert store.embeddings == []


@pytest.mark.asyncio
async def test_an_embedding_another_user_owns_is_not_taken_over(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [_MINE], _embedding(current=1, unsaved=1, foreign=1))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert (out.indexed, out.reason) == (False, "owner_mismatch")
    assert store.marked == []
    assert store.embeddings == []


@pytest.mark.asyncio
async def test_resaving_a_complete_save_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [_MINE], _embedding(current=1))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is True
    assert out.reason == "duplicate"
    assert store.marked == []
    assert store.embeddings == []


@pytest.mark.asyncio
async def test_retry_after_an_interrupted_save_writes_the_missing_embedding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [_MINE], _embedding(current=0))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is True
    assert out.reason == ""
    ((row,),) = [store.embeddings]
    # Embedded from the stored turn, keeping its run id and ts.
    assert row["content_excerpt"] == "A logged answer"
    assert (row["run_id"], row["ts"]) == ("run-7", _TS)
    assert row["is_saved"] is True
    assert store.marked == []


@pytest.mark.asyncio
async def test_a_failed_embed_is_reported_and_retried_on_the_next_save(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A save during an embedder outage stores the turn saved with a placeholder
    and says so; `embedding_state` counts no placeholder as a vector, so saving
    again embeds the turn."""
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [None, _MINE], _embedding(current=0))
    store.embed_error = "RuntimeError: embedder down"
    out = await conversations.handle_conversation_save_message(_save_input())

    assert (out.indexed, out.reason) == (False, "embed_failed")
    [placeholder] = store.embeddings
    assert (placeholder["embedding_dim"], placeholder["is_saved"]) == (0, True)

    store.embed_error = ""
    again = await conversations.handle_conversation_save_message(_save_input())
    assert (again.indexed, again.reason) == (True, "")
    assert store.embeddings[-1]["embedding_dim"] == 3


@pytest.mark.asyncio
async def test_retry_after_the_first_mutation_flags_the_embedding_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [_MINE], _embedding(current=1, unsaved=1))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is True
    assert out.reason == ""
    assert store.marked == [("loom.conversation_embeddings", "u-1")]


@pytest.mark.asyncio
async def test_a_turn_another_writer_landed_first_is_judged_on_its_stored_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [None, _stored(owners=("u-2",))], _embedding(current=1))
    out = await conversations.handle_conversation_save_message(_save_input())

    assert out.indexed is False
    assert out.reason == "owner_mismatch"
    assert store.marked == []


@pytest.mark.asyncio
async def test_a_transcript_embedding_landing_after_a_save_is_flagged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    marked: list[tuple[str, str]] = []
    inserted: list[dict[str, Any]] = []

    async def logging_on(*_a: object, **_kw: object) -> bool:
        return True

    written = False

    async def exists(*_a: object, **_kw: object) -> bool:
        return written

    async def record(*_a: object, **_kw: object) -> None:
        nonlocal written
        written = True

    async def noop(*_a: object, **_kw: object) -> None:
        return None

    async def insert_embedding(row: dict[str, Any], **_kw: object) -> None:
        inserted.append(row)

    async def saved_owner(*_a: object, **_kw: object) -> str | None:
        return "u-1"

    async def mark(table: str, *_a: object, user_id: str, **_kw: object) -> None:
        marked.append((table, user_id))

    async def embed_turn(content: str, **_kw: object) -> Any:
        return conversations.EmbeddedTurn(content, [0.1, 0.2, 0.3], 3, "fake", "")

    monkeypatch.setattr(conversation_repo, "namespace_logging_enabled", logging_on)
    monkeypatch.setattr(conversation_repo, "message_exists", exists)
    monkeypatch.setattr(conversation_repo, "append", record)
    monkeypatch.setattr(conversation_repo, "insert_embedding", insert_embedding)
    monkeypatch.setattr(conversation_repo, "saved_message_owner", saved_owner)
    monkeypatch.setattr(conversation_repo, "mark_message_saved", mark)
    monkeypatch.setattr(conversation_repo, "tombstone_embedding_if_message_gone", noop)
    monkeypatch.setattr(conversations, "_embed_turn", embed_turn)

    await conversations.handle_conversation_append(
        ConversationAppendInput(
            org="o",
            namespace="n",
            agent="client",
            thread_id="c-1",
            msg_id="m-1",
            role="assistant",
            content="A logged answer",
        )
    )

    assert inserted[0]["is_saved"] is False
    assert marked == [("loom.conversation_embeddings", "u-1")]


@pytest.mark.asyncio
async def test_saved_message_search_has_a_user_and_selection_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Session search over the saved turns of one user in one namespace; its hits keep
    the saved-message shape."""
    from server.knowledge.app import conversations, session_search
    from server.knowledge.domain.session_refs import SessionHit

    captured: list[Any] = []

    async def fake_search(q: Any) -> Any:
        captured.append(q)
        hit = SessionHit(
            namespace="n",
            session_id="c-1",
            msg_id="m-1",
            content_hash=1,
            said="assistant",
            ts=_TS,
            writer="",
            source="conversation",
            match="both",
            excerpt="…the saved answer…",
        )
        return session_search.SessionPage(hits=[hit])

    monkeypatch.setattr(session_search, "search", fake_search)
    out = await conversations.handle_conversation_search_saved_messages(
        ConversationSearchSavedMessagesInput(
            org="o", namespace="n", agent="client", user_id="u-1", query="saved answer"
        )
    )
    [q] = captured
    assert (q.saved_only, q.user_id, q.namespaces, q.agent) == (True, "u-1", ["n"], "client")
    assert (q.run_id, q.thread_id, q.mine, q.mode) == (None, None, False, "hybrid")
    assert q.scope.narrowed is False
    [hit] = out.hits
    assert (hit.conversation_id, hit.message_id, hit.role) == ("c-1", "m-1", "assistant")
    assert hit.content_excerpt == "…the saved answer…"


@pytest.mark.asyncio
async def test_the_saved_message_cuts_follow_a_live_excerpt_length(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saved listing's excerpt reads conversation_search_excerpt_chars per call."""
    from server.knowledge.app import conversations
    from server.knowledge.domain.conversations import LISTED_MARGIN_CHARS
    from server.knowledge.store import conversations as conversation_repo
    from server.settings import settings

    listed: list[object] = []

    async def fake_list(*_a: object, **kw: object) -> list[dict[str, object]]:
        listed.append(kw["listed"])
        return [
            {
                "thread_id": "c-1",
                "msg_id": "m-1",
                "role": "user",
                "content": "x" * 50,
                "saved_at": _TS,
            }
        ]

    monkeypatch.setattr(settings, "conversation_search_excerpt_chars", 12)
    monkeypatch.setattr(conversation_repo, "list_saved_messages", fake_list)
    out = await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(org="o", namespace="n", agent="client", user_id="u-1")
    )
    assert [r.content_excerpt for r in out.rows] == ["x" * 12 + "…"]
    assert listed == [12 + LISTED_MARGIN_CHARS]


def test_saved_message_ops_are_registered_with_their_roles() -> None:
    from server.operations.base import Role
    from server.operations.registry import OPERATIONS_BY_NAME

    save = OPERATIONS_BY_NAME["conversation.save_message"]
    search = OPERATIONS_BY_NAME["conversation.search_saved_messages"]
    assert save.required_role is Role.WRITER
    assert save.idempotent is True
    assert search.required_role is Role.VIEWER


@pytest.mark.asyncio
async def test_a_new_turn_that_reads_as_a_credential_is_refused_and_not_written(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations

    store = _Store(monkeypatch, [None], _embedding(current=0))
    out = await conversations.handle_conversation_save_message(
        _save_input().model_copy(update={"content": f"my key is {OPENAI_KEY}"})
    )
    assert (out.indexed, out.reason) == (False, "high_sensitivity")
    assert store.appends == [] and store.embeddings == [] and store.marked == []


@pytest.mark.asyncio
async def test_a_stored_turn_that_reads_as_a_credential_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The stored text wins over the request's: a logged turn holding a key is never
    embedded, so the saved search could never find it."""
    from server.knowledge.app import conversations

    stored = StoredMessage(
        role="assistant",
        content=f"use {OPENAI_KEY}",
        run_id="run-7",
        ts=_TS,
        owners=("-",),
        tombstoned=False,
        unsaved=1,
    )
    store = _Store(monkeypatch, [stored], _embedding(current=0))
    out = await conversations.handle_conversation_save_message(_save_input())
    assert (out.indexed, out.reason) == (False, "high_sensitivity")
    assert store.marked == [] and store.embeddings == []


@pytest.mark.asyncio
async def test_a_session_bounded_token_cannot_search_saved_messages() -> None:
    """Conversation rows carry no session_id: an own_session scope has nothing to
    filter on, so the search is refused rather than widened to the user."""
    from server.core.errors import AuthInsufficientError
    from server.identity.domain.read_scope import ReadFilters, read_filters_bound
    from server.knowledge.app import conversations

    scope = ReadFilters(scope="own_session", user_id="u-1", session_id="s-1")
    with read_filters_bound(None, scope), pytest.raises(AuthInsufficientError):
        await conversations.handle_conversation_search_saved_messages(
            ConversationSearchSavedMessagesInput(
                org="o", namespace="n", agent="chat-bot", user_id="u-1", query="q"
            )
        )


def _unsave_input(user_id: str = "u-1") -> ConversationUnsaveMessageInput:
    return ConversationUnsaveMessageInput(
        org="o",
        namespace="n",
        agent="chat-bot",
        conversation_id="c-1",
        message_id="m-1",
        user_id=user_id,
    )


def _stub_unsave(
    monkeypatch: pytest.MonkeyPatch, *, owner: str | None, recording: bool
) -> list[dict[str, object]]:
    from server.knowledge.store import conversations as conversation_repo

    calls: list[dict[str, object]] = []

    async def fake_owner(*_a: object, **_kw: object) -> str | None:
        return owner

    async def fake_logging(*_a: object, **_kw: object) -> bool:
        return recording

    async def fake_unsave(table: str, *_a: object, **kw: object) -> None:
        calls.append({"table": table, **kw})

    monkeypatch.setattr(conversation_repo, "saved_message_owner", fake_owner)
    monkeypatch.setattr(conversation_repo, "namespace_logging_enabled", fake_logging)
    monkeypatch.setattr(conversation_repo, "unsave_message", fake_unsave)
    return calls


@pytest.mark.parametrize("owner", [None, "u-2"])
@pytest.mark.asyncio
async def test_unsave_reports_not_found_for_a_message_this_user_never_saved(
    monkeypatch: pytest.MonkeyPatch, owner: str | None
) -> None:
    """Another user's saved message reads as not found, never as theirs."""
    from server.knowledge.app import conversations

    calls = _stub_unsave(monkeypatch, owner=owner, recording=False)
    out = await conversations.handle_conversation_unsave_message(_unsave_input())

    assert out.found is False
    assert out.removed is False
    assert calls == []


@pytest.mark.parametrize(("recording", "removed"), [(False, True), (True, False)])
@pytest.mark.asyncio
async def test_unsave_removes_the_turn_only_where_transcripts_are_not_recorded(
    monkeypatch: pytest.MonkeyPatch, recording: bool, removed: bool
) -> None:
    from server.knowledge.app import conversations

    calls = _stub_unsave(monkeypatch, owner="u-1", recording=recording)
    out = await conversations.handle_conversation_unsave_message(_unsave_input())

    assert out.found is True
    assert out.removed is removed
    assert {c["table"] for c in calls} == {"loom.conversations", "loom.conversation_embeddings"}
    assert all(c["remove"] is removed and c["user_id"] == "u-1" for c in calls)


def test_unsave_is_registered_as_an_idempotent_write() -> None:
    from server.operations.base import Role
    from server.operations.registry import OPERATIONS_BY_NAME

    op = OPERATIONS_BY_NAME["conversation.unsave_message"]
    assert op.required_role is Role.WRITER
    assert op.idempotent is True


@pytest.mark.asyncio
async def test_the_saved_list_cursor_carries_the_conversation_and_the_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A message id is unique only within its conversation, so the page key
    names both; the next page starts strictly after the last row."""
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    seen: list[object] = []
    at = datetime(2026, 1, 1, 12, 0, 0)

    async def fake_list(*_a: object, **kw: object) -> list[dict[str, object]]:
        seen.append(kw["before"])
        return [
            {"thread_id": "c-1", "msg_id": "m-2", "role": "user", "content": "b", "saved_at": at},
            {"thread_id": "c-1", "msg_id": "m-1", "role": "user", "content": "a", "saved_at": at},
        ]

    monkeypatch.setattr(conversation_repo, "list_saved_messages", fake_list)
    first = await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(
            org="o", namespace="n", agent="chat-bot", user_id="u-1", limit=1
        )
    )
    assert [r.message_id for r in first.rows] == ["m-2"]
    assert first.next_cursor is not None

    await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(
            org="o", namespace="n", agent="chat-bot", user_id="u-1", cursor=first.next_cursor
        )
    )
    assert seen == [None, (at, "c-1", "m-2")]


@pytest.mark.asyncio
async def test_the_saved_list_serializes_only_the_fields_asked_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    at = datetime(2026, 1, 1, 12, 0, 0)

    async def fake_list(*_a: object, **_kw: object) -> list[dict[str, object]]:
        return [
            {"thread_id": "c-1", "msg_id": "m-1", "role": "user", "content": "a", "saved_at": at}
        ]

    monkeypatch.setattr(conversation_repo, "list_saved_messages", fake_list)
    out = await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(
            org="o", namespace="n", agent="client", user_id="u-1", fields=["role"]
        )
    )
    assert out.model_dump()["rows"] == [
        {"conversation_id": "c-1", "message_id": "m-1", "role": "user"}
    ]


@pytest.mark.asyncio
async def test_saved_status_answers_in_the_order_asked_without_repeats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    async def fake_ids(*_a: object, **_kw: object) -> set[str]:
        return {"m-1", "m-3"}

    monkeypatch.setattr(conversation_repo, "saved_message_ids", fake_ids)
    out = await conversations.handle_conversation_saved_status(
        ConversationSavedStatusInput(
            org="o",
            namespace="n",
            agent="chat-bot",
            user_id="u-1",
            conversation_id="c-1",
            message_ids=["m-3", "m-2", "m-1", "m-3"],
        )
    )
    assert out.saved == ["m-3", "m-1"]


@pytest.mark.asyncio
async def test_the_saved_list_shows_no_text_of_a_message_that_reads_as_a_credential(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.app import conversations
    from server.knowledge.store import conversations as conversation_repo

    at = datetime(2026, 1, 1, 12, 0, 0)

    async def fake_list(*_a: object, **_kw: object) -> list[dict[str, object]]:
        return [
            {
                "thread_id": "c-1",
                "msg_id": "m-k",
                "role": "user",
                "content": OPENAI_KEY,
                "saved_at": at,
            },
            {"thread_id": "c-1", "msg_id": "m-1", "role": "user", "content": "a", "saved_at": at},
        ]

    monkeypatch.setattr(conversation_repo, "list_saved_messages", fake_list)
    out = await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(org="o", namespace="n", agent="client", user_id="u-1")
    )
    assert [(r.message_id, r.content_excerpt) for r in out.rows] == [("m-k", ""), ("m-1", "a")]


@pytest.mark.asyncio
async def test_the_saved_list_checks_past_an_excerpt_longer_than_the_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The prefix the listing reads follows conversation_search_excerpt_chars: a long
    excerpt still ends in '…', and a key crossing the 1,500-character cut is caught whole."""
    from server.knowledge.app import conversations
    from server.knowledge.domain.conversations import LISTED_MARGIN_CHARS
    from server.knowledge.store import conversations as conversation_repo
    from server.settings import settings

    monkeypatch.setattr(settings, "conversation_search_excerpt_chars", 1500)
    at = datetime(2026, 1, 1, 12, 0, 0)
    messages = {"m-long": "a" * 3000, "m-key": "a" * 1480 + f" {OPENAI_KEY} " + "a" * 2000}
    asked: list[object] = []

    async def fake_list(*_a: object, listed: int, **_kw: object) -> list[dict[str, object]]:
        asked.append(listed)
        return [
            {
                "thread_id": "c-1",
                "msg_id": mid,
                "role": "user",
                "content": text[:listed],
                "saved_at": at,
            }
            for mid, text in messages.items()
        ]

    monkeypatch.setattr(conversation_repo, "list_saved_messages", fake_list)
    out = await conversations.handle_conversation_list_saved_messages(
        ConversationListSavedMessagesInput(org="o", namespace="n", agent="client", user_id="u-1")
    )
    assert asked == [1500 + LISTED_MARGIN_CHARS]
    assert [(r.message_id, r.content_excerpt) for r in out.rows] == [
        ("m-long", "a" * 1500 + "…"),
        ("m-key", ""),
    ]
