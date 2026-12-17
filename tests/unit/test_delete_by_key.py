"""A delete names a key, not the identity that wrote it — the
handler looks namespace-wide after an exact-identity miss and says `found:
false` when nothing is live; loom_search re-seeds onto the caller's own
namespace, not the first alphabetically."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from types import SimpleNamespace
from typing import Any

import pytest

import server.memory.app.handlers as hm
from server.identity.app.caller_home import home_namespace
from server.memory import store as memory_repo
from server.memory.app import restore as _restore_mod
from server.memory.app import stack as _stack_mod
from server.memory.store import key_write_lock


def test_home_namespace_prefers_the_callers_own() -> None:
    mine = ["core-tracker", "team-alerts", "jdoe"]
    assert home_namespace(mine, "jdoe") == "jdoe"
    assert home_namespace(mine, "jdoe@example.com") == "jdoe"
    assert home_namespace(mine, "JDoe") == "jdoe"
    assert home_namespace(mine, "someone-else") == "core-tracker", (
        "no own namespace: the first of the list"
    )
    assert home_namespace(mine, "someone-else", "team-alerts") == "team-alerts", (
        "rev 1: a saved default in the list is kept"
    )
    assert home_namespace(mine, "someone-else", "code-x") == "core-tracker", (
        "a saved default outside the list is not"
    )
    assert home_namespace(mine, "jdoe", "core-tracker") == "jdoe", (
        "the caller's own namespace beats the saved default"
    )
    assert home_namespace([], "jdoe") == ""


class _CH:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.read_head = lambda: None

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.inserts.append((table, rows))

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        if params and "keys" in params:
            head = self.read_head()
            if head is not None and memory_repo.identity_key(head) in params["keys"]:
                return [memory_repo.build_memory_version_row(head)]
        return []

    async def query_one(self, sql: str, params: Any = None) -> Any:
        return None


def _row(agent: str, session_id: str) -> Any:
    return memory_repo.MemoryRow(
        org="clickhouse",
        namespace="jdoe",
        agent=agent,
        user_id="-",
        session_id=session_id,
        memory_key="user_home_location",
        memory_id="33333333-3333-3333-3333-333333333333",
        memory_type="semantic",
        value='"x"',
        run_id="-",
        source_class="extracted",
        tags=[],
        entities=[],
        version=1,
        confidence=1.0,
        pinned=False,
        expires_at=None,
        created_at=datetime(2026, 1, 1),
    )


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    state: dict[str, Any] = {
        "lookups": [],
        "row": _row("claude-code", "sess-65187490"),
        "ch": _CH(),
    }

    state["ch"].read_head = lambda: state["row"]

    async def _get_by_key(identity: Any, key: str, **kw: Any) -> Any:
        state["lookups"].append((identity.agent, identity.user_id, identity.session_id, key))
        if identity.agent == "*":
            return state["row"]
        return None  # the caller's own identity never wrote this key

    @asynccontextmanager
    async def _no_lease(*_key: str) -> AsyncIterator[None]:
        yield

    async def _no_later_write(*_a: Any, **_k: Any) -> dict[Any, Any]:
        return {}

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    monkeypatch.setattr(key_write_lock.key_write_locks, "hold", _no_lease)
    # memory.delete_version's re-read after its tombstone: no write landed in between.
    monkeypatch.setattr(memory_repo, "versions_above", _no_later_write)

    async def _record_check(check: dict[str, Any], **kw: Any) -> None:
        state.setdefault("checks", []).append({**check, **kw})

    monkeypatch.setattr(memory_repo, "record_delete_check", _record_check)

    async def _no_check(*_a: Any, **_k: Any) -> None:
        return None  # no delete of this version recorded a check

    monkeypatch.setattr(memory_repo, "find_delete_check", _no_check)
    monkeypatch.setattr(hm, "get_client", lambda: state["ch"])
    monkeypatch.setattr(_stack_mod, "get_client", lambda: state["ch"])
    monkeypatch.setattr(_restore_mod, "get_client", lambda: state["ch"])
    monkeypatch.setattr("server.memory.app.write.get_client", hm.get_client)
    monkeypatch.setattr("server.memory.app.update.get_client", hm.get_client)
    monkeypatch.setattr(hm._lock, "assert_unlocked", lambda *a, **k: None)
    return state


def test_delete_looks_namespace_wide_after_an_exact_miss_and_tombstones_the_rows_identity(
    world,
) -> None:
    from server.memory.api.models_crud import MemoryDeleteInput

    async def _run() -> Any:
        return await hm.handle_memory_delete(
            MemoryDeleteInput(
                org="clickhouse",
                namespace="jdoe",
                agent="claude-desktop",
                memory_key="user_home_location",
            )
        )

    out = asyncio.run(_run())
    assert out.tombstoned is True and out.found is True
    assert world["lookups"][0][0] == "claude-desktop" and world["lookups"][1][0] == "*"
    refused, fingerprints = world["ch"].inserts[0]
    assert refused == "loom.memory_refusals" and fingerprints
    assert all(len(row["digest"]) == 64 for row in fingerprints)
    table, rows = next(item for item in world["ch"].inserts if item[0] == "loom.memory")
    assert table == "loom.memory"
    assert rows[0]["agent"] == "claude-code" and rows[0]["session_id"] == "sess-65187490"


@pytest.mark.parametrize(("wrote", "shape"), [(True, "webhook"), (False, "")])
def test_a_delete_is_held_to_the_webhook_budget_only_when_it_wrote_outbox_rows(
    world, monkeypatch: pytest.MonkeyPatch, wrote: bool, shape: str
) -> None:
    from server.memory.api.models_crud import MemoryDeleteInput
    from server.observability.budget_shape import current_budget_shape

    async def _announce(changes: Any) -> bool:
        return wrote

    monkeypatch.setattr(hm.webhooks, "announce", _announce)

    async def _run() -> str:
        await hm.handle_memory_delete(
            MemoryDeleteInput(
                org="clickhouse",
                namespace="jdoe",
                agent="claude-desktop",
                memory_key="user_home_location",
            )
        )
        return current_budget_shape()

    assert asyncio.run(_run()) == shape


def test_delete_says_when_no_live_row_exists_anywhere(world, monkeypatch) -> None:
    from server.memory.api.models_crud import MemoryDeleteInput

    world["row"] = None

    async def _run() -> Any:
        return await hm.handle_memory_delete(
            MemoryDeleteInput(
                org="clickhouse",
                namespace="jdoe",
                agent="claude-desktop",
                memory_key="never_written",
            )
        )

    out = asyncio.run(_run())
    assert out.tombstoned is False and out.found is False
    assert world["ch"].inserts == []


def _delete_at(version: int | str, agent: str = "claude-code") -> Any:
    from server.memory.api.models_crud import MemoryDeleteVersionInput

    return asyncio.run(
        hm.handle_memory_delete_version(
            MemoryDeleteVersionInput(
                org="clickhouse",
                namespace="jdoe",
                agent=agent,
                session_id="sess-65187490",
                memory_key="user_home_location",
                version=version,
            )
        )
    )


def test_a_versioned_delete_never_falls_back_to_another_agents_row(world) -> None:
    out = _delete_at(1, agent="claude-desktop")
    assert out.tombstoned is False and out.found is False
    assert [lk[0] for lk in world["lookups"]] == ["claude-desktop"]
    assert world["ch"].inserts == []


def test_a_versioned_delete_keeps_a_row_replaced_since_the_read(world, monkeypatch) -> None:
    async def _get_by_key(identity: Any, key: str, **kw: Any) -> Any:
        return world["row"]

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    out = _delete_at(world["row"].version + 1)
    assert out.tombstoned is False and out.reason == "version_changed"
    assert world["ch"].inserts == []
    assert _delete_at(world["row"].version).tombstoned is True


def test_get_looks_namespace_wide_after_an_exact_miss_for_the_same_user(world) -> None:
    """memory.get has the delete's fallback — the caller's own identity
    first, then the namespace-wide `*` form; the wide row is accepted only
    when it belongs to the caller's user."""
    from server.memory.api.models_crud import MemoryGetInput

    world["row"] = SimpleNamespace(
        **{**vars(world["row"]), "memory_key": "coffee_type", "value": '"espresso"'}
    )
    mine = memory_repo.Identity(
        org="clickhouse", namespace="jdoe", agent="claude-code", user_id="-", session_id="-"
    )
    inp = MemoryGetInput(
        org="clickhouse", namespace="jdoe", agent="claude-code", memory_key="coffee_type"
    )
    row = asyncio.run(hm._point_lookup(mine, inp, usage=True))
    assert row is not None and row.value == '"espresso"'
    assert [lk[0] for lk in world["lookups"]] == ["claude-code", "*"]
    world["lookups"].clear()
    wide = memory_repo.Identity(
        org="clickhouse", namespace="jdoe", agent="*", user_id="-", session_id="-"
    )
    assert asyncio.run(hm._point_lookup(wide, inp, usage=True)) is not None
    assert [lk[0] for lk in world["lookups"]] == ["*"], (
        "the wide form is not retried against itself"
    )
    # Another user's row under the same key is not served (per-user isolation).
    bob = memory_repo.Identity(
        org="clickhouse", namespace="jdoe", agent="claude-code", user_id="bob", session_id="-"
    )
    bob_inp = MemoryGetInput(
        org="clickhouse",
        namespace="jdoe",
        agent="claude-code",
        user_id="bob",
        memory_key="coffee_type",
    )
    assert asyncio.run(hm._point_lookup(bob, bob_inp, usage=True)) is None


def test_delete_does_not_tombstone_another_users_row(world) -> None:
    """The wide by-key lookup can hand the delete another user's row; it is
    refused as not found, and nothing is inserted."""
    from server.memory.api.models_crud import MemoryDeleteInput

    async def _run() -> Any:
        return await hm.handle_memory_delete(
            MemoryDeleteInput(
                org="clickhouse",
                namespace="jdoe",
                agent="claude-desktop",
                user_id="bob",
                memory_key="user_home_location",
            )
        )

    out = asyncio.run(_run())
    assert out.tombstoned is False and out.found is False
    assert world["ch"].inserts == []


def test_a_versioned_delete_needs_a_concrete_agent(world) -> None:
    from server.core.errors import ValidationError

    with pytest.raises(ValidationError, match="concrete agent"):
        _delete_at(1, agent="*")
    assert world["ch"].inserts == []


def test_a_versioned_delete_takes_the_version_as_a_decimal_string() -> None:
    # A nanosecond version is above 2^53: a JavaScript caller sends it as a string.
    import pydantic

    from server.memory.api.models_crud import MemoryDeleteVersionInput

    ident = {"org": "o", "namespace": "n", "agent": "a", "memory_key": "k"}
    big = 1_760_000_000_000_000_001
    assert MemoryDeleteVersionInput(**ident, version=str(big)).version == big
    # Anything a UInt64 cannot hold, or digits outside ASCII, is refused before a read.
    for bad in ("latest", -1, 2**64, str(2**64), "١٢٣"):
        with pytest.raises(pydantic.ValidationError, match="version number"):
            MemoryDeleteVersionInput(**ident, version=bad)


def test_a_redact_takes_a_decimal_version_back_exactly() -> None:
    import pydantic

    from server.memory.api.models_crud import MemoryRedactInput

    big = 1_760_000_000_000_000_001
    assert MemoryRedactInput(org="o", memory_id="m", version=str(big)).version == big
    with pytest.raises(pydantic.ValidationError, match="version number"):
        MemoryRedactInput(org="o", memory_id="m", version="latest")


def test_a_versioned_delete_tombstones_the_version_it_read(world, monkeypatch) -> None:
    async def _get_by_key(identity: Any, key: str, **kw: Any) -> Any:
        return world["row"]

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    out = _delete_at(world["row"].version)
    assert out.tombstoned is True and out.version > world["row"].version
    memory_rows = [r for t, rows in world["ch"].inserts if t == "loom.memory" for r in rows]
    assert [(r["version"], r["tombstoned_at"] is not None) for r in memory_rows] == [
        (out.version, True)
    ]


def test_a_versioned_delete_checks_and_tombstones_under_the_key_lock(world, monkeypatch) -> None:
    async def _get_by_key(identity: Any, key: str, **kw: Any) -> Any:
        return world["row"]

    held: list[tuple[str, ...]] = []

    @asynccontextmanager
    async def _hold(*key: str):
        held.append(key)
        yield
        # the tombstone landed inside the lease
        assert world["ch"].inserts

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    monkeypatch.setattr(key_write_lock.key_write_locks, "hold", _hold)
    assert _delete_at(world["row"].version).tombstoned is True
    assert held == [
        ("clickhouse", "jdoe", "claude-code", "-", "sess-65187490", "user_home_location")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_name", ["namespace", "own_session"])
async def test_wildcard_deletion_keeps_the_requested_user_and_session_ceiling(
    world, monkeypatch, scope_name
):
    from server.identity.domain.read_scope import ReadFilters
    from server.memory.api.models_crud import MemoryDeleteInput

    world["row"] = world["row"].model_copy(update={"user_id": "alice"})
    scopes = []
    original = memory_repo.get_by_key

    async def read(identity, key, **kwargs):
        scopes.append(kwargs["scope"])
        return await original(identity, key, **kwargs)

    scope = ReadFilters(
        scope_name,
        "alice" if scope_name == "own_session" else None,
        "sess-65187490" if scope_name == "own_session" else None,
    )
    monkeypatch.setattr(hm, "request_scope", lambda: scope)
    monkeypatch.setattr(memory_repo, "get_by_key", read)
    out = await hm.handle_memory_delete(
        MemoryDeleteInput(
            org="clickhouse",
            namespace="jdoe",
            agent="*",
            user_id="alice",
            memory_key="user_home_location",
        )
    )
    assert out.tombstoned
    assert scopes == [
        ReadFilters(
            "own_session" if scope_name == "own_session" else "own_user", "alice", scope.session_id
        )
    ]


@pytest.mark.asyncio
async def test_a_pinned_user_cannot_wildcard_delete_a_different_users_row(world, monkeypatch):
    from server.identity.domain.read_scope import ReadFilters
    from server.memory.api.models_crud import MemoryDeleteInput

    monkeypatch.setattr(hm, "request_scope", lambda: ReadFilters("own_user", "bob", None))
    out = await hm.handle_memory_delete(
        MemoryDeleteInput(
            org="clickhouse",
            namespace="jdoe",
            agent="*",
            user_id="alice",
            memory_key="user_home_location",
        )
    )
    assert not out.found and not out.tombstoned
    assert world["lookups"] == [] and world["ch"].inserts == []


def _held(agent: str, user_id: str, version: int) -> Any:
    """A live row of `coffee_type` under (agent, user_id)."""
    return SimpleNamespace(
        **{
            **vars(_row(agent, "-")),
            "memory_key": "coffee_type",
            "user_id": user_id,
            "version": version,
            "value": f'"{user_id}"',
        }
    )


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch, world: dict[str, Any]) -> list[Any]:
    """The live rows of `coffee_type`, read as the store reads them: a named agent reads
    its exact identity; `*` reads the newest row inside the scope the read passes."""
    rows: list[Any] = []

    async def _get_by_key(identity: Any, key: str, *, scope: Any, **kw: Any) -> Any:
        world["lookups"].append((identity.agent, identity.user_id, identity.session_id, key))
        if identity.agent != "*":
            mine = (identity.agent, identity.user_id, identity.session_id)
            exact = [r for r in rows if (r.agent, r.user_id, r.session_id) == mine]
            return exact[0] if exact else None
        seen = [r for r in rows if not scope.narrowed or r.user_id == scope.user_id]
        return max(seen, key=lambda r: r.version) if seen else None

    monkeypatch.setattr(memory_repo, "get_by_key", _get_by_key)
    return rows


def _get(**identity: str) -> Any:
    from server.memory.api.models_crud import MemoryGetInput

    return asyncio.run(
        hm.handle_memory_get(
            MemoryGetInput(org="clickhouse", namespace="jdoe", memory_key="coffee_type", **identity)
        )
    )


def test_get_serves_the_users_own_row_when_another_users_row_is_newer(held) -> None:
    """The fallback across agents reads the caller's user's rows: another user's newer row
    of the key does not hide the caller's own."""
    held.extend([_held("claude-code", "-", 1), _held("claude-desktop", "alice", 2)])
    out = _get(agent="some-agent")
    assert (out.found, out.agent, out.user_id) == (True, "claude-code", "-")


def test_get_without_a_user_names_the_user_that_holds_the_key(held) -> None:
    """A get that names no user misses a key held only under a user; the answer says
    which user holds it and how to read it, and a get that named a user is told nothing
    of another user's row."""
    held.append(_held("claude-desktop", "alice", 2))
    out = _get(agent="some-agent")
    assert out.found is False
    assert out.next == (
        "No row of this key without a user_id; it is live under user_id 'alice'. Send "
        "that user_id to read it."
    )
    assert out.model_dump()["next"] == out.next
    named = _get(agent="some-agent", user_id="bob")
    assert (named.found, named.next) == (False, "")
    assert "next" not in named.model_dump()
    assert _get(agent="some-agent", user_id="alice").found is True


def test_a_get_under_every_agent_that_misses_reads_the_key_once(held, world) -> None:
    """A get under `*` already read the key across users: its miss asks nothing again."""
    out = _get(agent="*")
    assert (out.found, out.next) == (False, "")
    assert world["lookups"] == [("*", "-", "-", "coffee_type")]


def test_get_names_no_agent_and_reads_the_users_row_under_any_agent(held) -> None:
    """`agent` is optional on memory.get: a get that names none reads the user's row
    under any agent."""
    held.append(_held("claude-code", "-", 1))
    out = _get()
    assert (out.found, out.agent) == (True, "claude-code")


def _delete(**identity: str) -> Any:
    from server.memory.api.models_crud import MemoryDeleteInput

    return asyncio.run(
        hm.handle_memory_delete(
            MemoryDeleteInput(
                org="clickhouse",
                namespace="jdoe",
                agent="some-agent",
                memory_key="coffee_type",
                **identity,
            )
        )
    )


def test_delete_of_a_missing_key_says_why_nothing_was_deleted(held, world) -> None:
    out = _delete()
    assert (out.tombstoned, out.found) == (False, False)
    assert out.next == (
        "Nothing deleted. No live row of this key without a user_id, under any agent or "
        "session (deleted already, or never written)."
    )
    held.append(_held("claude-desktop", "alice", 2))
    out = _delete()
    assert (out.tombstoned, out.found) == (False, False)
    assert out.next == (
        "Nothing deleted. No row of this key without a user_id; it is live under user_id 'alice'."
    )
    # A delete that named a user is told nothing of another user's row.
    out = _delete(user_id="bob")
    assert out.next == (
        "Nothing deleted. No live row of this key for user_id 'bob', under any agent or "
        "session (deleted already, or never written)."
    )
    assert world["ch"].inserts == []
