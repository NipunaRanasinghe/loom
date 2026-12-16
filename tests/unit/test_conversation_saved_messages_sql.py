"""Saved-message writes against production ClickHouse statements. Under the Postgres
authority a save or an unsave of an embedding row inserts a version row of it instead of
a mutation; both modes leave the same row, and a user erasure leaves no version of it. A
restore writes a head's saved state onto the row whoever owns it."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.core import pg
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl, run

pytestmark = pytest.mark.skipif(not CLICKHOUSE, reason="clickhouse binary not installed")

EMBEDDINGS = "loom.conversation_embeddings"
WHEN = datetime(2025, 1, 1, 0, 1, tzinfo=UTC)


class _MutationClient:
    def __init__(self) -> None:
        self.statements: list[str] = []
        self.params: dict[str, Any] = {}

    async def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        self.statements.append(sql)
        self.params.update(params or {})

    async def query_all(self, *_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return []


@pytest.fixture(params=[False, True], ids=["clickhouse", "postgres"])
def heads(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> bool:
    monkeypatch.setattr(pg, "enabled", lambda: request.param)
    return bool(request.param)


_COLUMNS = (
    "org,namespace,agent,thread_id,msg_id,role,content_excerpt,embedding_model,"
    "embedding_dim,embedding,user_id,is_saved,ts"
)


def _version(agent: str, user: str, saved: bool, second: int, msg_id: str = "m") -> str:
    """One version of the turn's embedding row, inserted in its own part."""
    return (
        f"INSERT INTO loom.conversation_embeddings ({_COLUMNS}) SELECT "
        f"'o','n','{agent}','c','{msg_id}','assistant','shared','model',3072,"
        f"arrayResize([toFloat32(1)],3072),'{user}',{str(saved).lower()},"
        f"toDateTime64('2025-01-01 00:00:0{second}',3,'UTC')"
    )


# The tables, with merges off so every version stays in its own part until FINAL folds it.
_SETUP = [
    "SET enable_quantized_codec=1",
    ddl("conversations"),
    ddl("conversation_embeddings"),
    ddl("conversation_states"),
    "ALTER TABLE loom.conversation_embeddings MODIFY SETTING "
    "max_bytes_to_merge_at_max_space_in_pool=1, max_bytes_to_merge_at_min_space_in_pool=1",
]
_FINAL = (
    "SELECT agent, user_id, is_saved, saved_at IS NOT NULL AS dated, "
    "tombstoned_at IS NOT NULL AS tombstoned, toString(ts) AS ts "
    "FROM loom.conversation_embeddings FINAL"
)


def _mutates(statements: list[str]) -> bool:
    return any(f"ALTER TABLE {EMBEDDINGS}" in " ".join(s.split()) for s in statements)


async def _save(agent: str, user: str) -> _MutationClient:
    from server.knowledge.store.conversations import mark_message_saved

    ch = _MutationClient()
    await mark_message_saved(EMBEDDINGS, "o", "n", agent, "c", "m", user_id=user, ch=ch)
    return ch


async def _unsave(agent: str, user: str, *, remove: bool) -> _MutationClient:
    from server.knowledge.store.conversations import unsave_message

    ch = _MutationClient()
    await unsave_message(
        EMBEDDINGS, "o", "n", agent, "c", "m", user_id=user, remove=remove, when=WHEN, ch=ch
    )
    return ch


@pytest.mark.parametrize("resave", [False, True])
async def test_unsave_does_not_reveal_an_older_embedding_version(heads: bool, resave: bool) -> None:
    ch = await _unsave("b", "user-b", remove=True)
    assert _mutates(ch.statements) is not heads
    setup = [
        *_SETUP,
        "INSERT INTO loom.conversations "
        "(org,namespace,agent,thread_id,msg_id,role,content,user_id,is_saved) "
        "VALUES ('o','n','b','c','m','assistant','shared','user-b',true)",
        _version("a", "user-a", False, 1),
        _version("b", "user-b", True, 2),
        *ch.statements,
    ]
    if resave:
        setup.append(_version("b", "user-b", True, 3))
    rows = run(
        setup,
        "SELECT agent, user_id, is_saved FROM loom.conversation_embeddings FINAL "
        "WHERE tombstoned_at IS NULL",
        ch.params,
    )
    assert rows == ([{"agent": "b", "user_id": "user-b", "is_saved": True}] if resave else [])


async def test_a_save_claims_the_rows_latest_version_at_its_ts(heads: bool) -> None:
    ch = await _save("a", "u")
    assert _mutates(ch.statements) is not heads
    rows = run([*_SETUP, _version("a", "-", False, 1), *ch.statements], _FINAL, ch.params)
    assert rows == [
        {
            "agent": "a",
            "user_id": "u",
            "is_saved": True,
            "dated": 1,
            "tombstoned": 0,
            "ts": "2025-01-01 00:00:01.000",
        }
    ]


async def test_a_save_leaves_a_row_another_user_owns(heads: bool) -> None:
    ch = await _save("a", "u")
    rows = run([*_SETUP, _version("a", "v", True, 1), *ch.statements], _FINAL, ch.params)
    assert [(r["user_id"], r["is_saved"]) for r in rows] == [("v", True)]


@pytest.mark.parametrize("handed", [False, True])
async def test_a_flag_clearing_unsave_clears_only_its_own_agents_row(
    heads: bool, handed: bool
) -> None:
    """The embeddings key has no agent: a row handed to agent b's copy of the turn, at the
    same ts, is b's, and agent a's unsave leaves it saved."""
    ch = await _unsave("a", "u", remove=False)
    assert _mutates(ch.statements) is not heads
    setup = [*_SETUP, _version("a", "u", True, 1)]
    if handed:
        setup.append(_version("b", "u", True, 1))
    rows = run([*setup, *ch.statements], _FINAL, ch.params)
    assert [(r["agent"], r["user_id"], r["is_saved"], r["dated"]) for r in rows] == [
        ("b", "u", True, 1) if handed else ("a", "u", False, 0)
    ]


async def test_a_removing_unsave_tombstones_and_clears_the_row(heads: bool) -> None:
    ch = await _unsave("a", "u", remove=True)
    assert _mutates(ch.statements) is not heads
    rows = run([*_SETUP, _version("a", "u", True, 1), *ch.statements], _FINAL, ch.params)
    assert [(r["user_id"], r["is_saved"], r["dated"], r["tombstoned"]) for r in rows] == [
        ("u", False, 0, 1)
    ]


@pytest.mark.parametrize("removed", [False, True], ids=["saved", "removed"])
async def test_a_user_erasure_leaves_no_version_of_a_turn_the_user_saved(
    heads: bool, removed: bool, tmp_path: Path
) -> None:
    """A turn appended unowned and saved by u, then removed by u's unsave or not: under
    the Postgres authority the older unowned version would serve again once u's versions
    went, so the erasure takes the key whole. u's own turn goes with the by-user delete,
    and another user's turn stays."""
    from server.erasure.store import steps_ledgers
    from server.knowledge.store.conversations import mark_message_saved, unsave_message

    ch = KeptCH(
        tmp_path,
        *_SETUP,
        ddl("conversation_threads"),
        _version("a", "-", False, 1),
        _version("a", "u", False, 1, msg_id="own"),
        _version("a", "v", True, 1, msg_id="other"),
    )
    await mark_message_saved(EMBEDDINGS, "o", "n", "a", "c", "m", user_id="u", ch=ch)
    if removed:
        await unsave_message(
            EMBEDDINGS, "o", "n", "a", "c", "m", user_id="u", remove=True, when=WHEN, ch=ch
        )
    # A mutation rewrote the unowned version; a version row leaves it, merges off.
    unowned = await ch.query_all(
        "SELECT count() AS n FROM loom.conversation_embeddings WHERE user_id = '-'"
    )
    assert unowned[0]["n"] == int(heads)
    await steps_ledgers.delete_conversations_by_user("o", "u", ch=ch)
    rows = await ch.query_all("SELECT msg_id, user_id FROM loom.conversation_embeddings")
    assert [(r["msg_id"], r["user_id"]) for r in rows] == [("other", "v")]


def test_the_user_erasure_key_read_finds_only_a_turn_saved_from_unowned() -> None:
    """The key read finds the turn u saved from unowned. It leaves out the turns whose every
    version names u, which the by-user delete takes whole, and a turn whose latest version
    names v."""
    from server.erasure.store.steps_ledgers import _USER_KEYS_WITH_OLDER_OWNER

    setup = [
        *_SETUP,
        _version("a", "-", False, 1, msg_id="saved"),
        _version("a", "u", True, 2, msg_id="saved"),
        _version("a", "u", False, 1, msg_id="own"),
        _version("a", "u", True, 1, msg_id="own-saved"),
        _version("a", "u", True, 2, msg_id="own-saved"),
        _version("a", "u", True, 1, msg_id="taken"),
        _version("a", "v", True, 2, msg_id="taken"),
    ]
    rows = run(setup, _USER_KEYS_WITH_OLDER_OWNER, {"org": "o", "uid": "u"})
    assert [r["msg_id"] for r in rows] == ["saved"]


@pytest.mark.parametrize("saved", [False, True], ids=["kept claim", "saved"])
async def test_a_restore_writes_the_heads_saved_state_onto_a_row_another_user_owns(
    saved: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a ClickHouse restore the head decides: its saver, flag and saved_at replace
    those of the restored row, which v saved before the point."""
    from server.knowledge.store.conversations import write_saved_embeddings

    monkeypatch.setattr(pg, "enabled", lambda: True)
    ch = _MutationClient()
    await write_saved_embeddings(
        "o",
        "n",
        "a",
        "c",
        "m",
        user_id="u",
        is_saved=saved,
        saved_at=WHEN.replace(tzinfo=None) if saved else None,
        ch=ch,
    )
    rows = run([*_SETUP, _version("a", "v", True, 1), *ch.statements], _FINAL, ch.params)
    assert [(r["user_id"], r["is_saved"], r["dated"]) for r in rows] == [("u", saved, int(saved))]


# The ClickHouse-only statements of a save and of both unsaves of an embedding row, as
# they were before the Postgres authority wrote version rows: byte for byte.
CLICKHOUSE_ONLY = {
    "save": "f8f430dd745d6c10",
    "clear": "645fa66b985bec0e",
    "remove": "416b2a58c69aad3c",
}


async def _statements(name: str) -> list[str]:
    if name == "save":
        return (await _save("a", "u")).statements
    return (await _unsave("a", "u", remove=name == "remove")).statements


@pytest.mark.parametrize("name", sorted(CLICKHOUSE_ONLY))
async def test_clickhouse_only_sends_what_it_sent(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    sent = await _statements(name)
    digest = hashlib.sha256("\x00".join(sent).encode()).hexdigest()[:16]
    assert digest == CLICKHOUSE_ONLY[name]
