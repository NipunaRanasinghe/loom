"""A user erasure's ClickHouse steps over the shared copies under the Postgres authority
(server/erasure/store/steps_memory.py): beside the copies `promoted_from` names, they delete
what the saga's Postgres pages listed in `erasure_ledger.shared_erased` — each removed
head's rows and vectors at or below its version, and every row and history row holding a
listed summary's entry — and under ClickHouse alone they send what they always did. The
Postgres pages run in tests/integration/test_shared_heads_pg.py."""

from __future__ import annotations

from typing import Any

import pytest
from clickhouse_connect.driver.binding import format_bind_value

from server.core import pg
from server.core.ch_params import FIELD_BYTES
from server.erasure.store import mutations, pg_ledger, steps_memory
from server.erasure.store.scope_reads import SummaryRows

SAGA = "00000000-0000-0000-0000-000000000001"
SUMMARY = "o/n/agent/alice/-/digest"
LISTED_SUMMARY = "o/n/agent/digest-user/-/summary"


class _CH:
    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        return []


@pytest.fixture
def deleted(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, dict[str, Any]]]:
    """Each delete a step sends, as (table, scope, params), with one summary of the user's
    in ClickHouse."""
    sent: list[tuple[str, str, dict[str, Any]]] = []

    async def delete_scoped(table: str, *, scope_where: str, params: Any, **_: Any) -> int:
        sent.append((table, scope_where, dict(params)))
        return 1

    async def summaries(org: str, user_id: str, *, ch: Any) -> SummaryRows:
        return SummaryRows(keys=[], identities=[], ids=[], sources=[SUMMARY])

    monkeypatch.setattr(steps_memory, "delete_scoped", delete_scoped)
    monkeypatch.setattr(steps_memory, "user_summary_rows", summaries)
    return sent


def _postgres(monkeypatch: pytest.MonkeyPatch, *, saga: str = SAGA) -> list[str]:
    """Under Postgres in saga `saga`, whose pages removed `k` (v5) and `j` (v3) of `n`,
    `k` again at v4 by an earlier page, and `x` (v2) of `m`, and deleted one summary."""
    read: list[str] = []

    async def shared_erased(org: str, erasure_id: str) -> tuple[list[Any], list[str]]:
        read.append(erasure_id)
        return [("n", "k", 5), ("n", "j", 3), ("m", "x", 2), ("n", "k", 4)], [LISTED_SUMMARY]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(mutations, "current_saga", lambda: (saga, "shared.tombstone"))
    monkeypatch.setattr(pg_ledger, "shared_erased", shared_erased)
    return read


def _listed(sent: list[tuple[str, str, dict[str, Any]]], table: str) -> list[tuple[str, Any]]:
    return [(s, p) for t, s, p in sent if t == table and "transform(memory_key" in s]


async def test_the_copies_step_deletes_each_listed_head_at_or_below_its_version(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _postgres(monkeypatch)
    await steps_memory.delete_shared_by_user("o", "alice", ch=_CH())
    shared = _listed(deleted, "loom.shared")
    # One statement a namespace, each key at its newest listed version.
    assert [(p["ns"], p["keys"], p["versions"]) for _, p in shared] == [
        ("m", ["x"], [2]),
        ("n", ["j", "k"], [3, 5]),
    ]
    assert all("version <= transform(" in s for s, _ in shared)
    vectors = _listed(deleted, "loom.memory_embeddings")
    assert [p["ns"] for _, p in vectors] == ["m", "n"]
    assert all(s.startswith("scope = 'shared' AND ") for s, _ in vectors)
    # The rows holding a summary's entry: ClickHouse's summaries and the listed one.
    by_source = [p for t, s, p in deleted if t == "loom.shared" and "transform" not in s]
    assert by_source and all(p["sources"] == sorted([SUMMARY, LISTED_SUMMARY]) for p in by_source)


async def test_the_history_step_reaches_the_listed_heads_through_their_entries(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A listed head was reached through a source of the user or a listed summary's entry,
    so its history row holds one: the step's `promoted_from` match takes it, and the key's
    history from other sources stays."""
    _postgres(monkeypatch)
    await steps_memory.delete_shared_versions_by_user("o", "alice", ch=_CH())
    assert _listed(deleted, "loom.shared_versions") == []
    history = [p for t, _, p in deleted if t == "loom.shared_versions"]
    assert history and all(p["sources"] == sorted([SUMMARY, LISTED_SUMMARY]) for p in history)


async def test_many_long_listed_keys_go_in_statements_each_within_one_bound_field(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """ClickHouse refuses a bound field past `http_max_field_value_size`: thousands of long
    keys of one namespace go in several statements, each key once, with its version."""
    removed = [("n", f"key-{i:05}-" + "x" * 30, i) for i in range(4000)]

    async def shared_erased(org: str, erasure_id: str) -> tuple[list[Any], list[str]]:
        return removed, []

    _postgres(monkeypatch)
    monkeypatch.setattr(pg_ledger, "shared_erased", shared_erased)
    await steps_memory.delete_shared_by_user("o", "alice", ch=_CH())
    shared = [p for _, p in _listed(deleted, "loom.shared")]
    assert len(shared) > 1
    for p in shared:
        for values in (p["keys"], p["versions"]):
            assert len(format_bind_value(values).encode()) <= FIELD_BYTES
    pins = {k: v for p in shared for k, v in zip(p["keys"], p["versions"], strict=True)}
    assert pins == {k: v for _, k, v in removed}
    assert sum(len(p["keys"]) for p in shared) == len(removed)


async def test_a_re_verify_bounded_in_time_deletes_no_listed_key(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import UTC, datetime

    _postgres(monkeypatch)
    when = datetime(2026, 1, 1, tzinfo=UTC)
    await steps_memory.delete_shared_by_user("o", "alice", tombstoned_by=when, ch=_CH())
    await steps_memory.delete_shared_versions_by_user("o", "alice", before=when, ch=_CH())
    assert not any("transform(memory_key" in s for _, s, _ in deleted)


async def test_outside_a_saga_nothing_is_listed(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    read = _postgres(monkeypatch, saga="")
    await steps_memory.delete_shared_by_user("o", "alice", ch=_CH())
    assert read == [] and not any("transform(memory_key" in s for _, s, _ in deleted)


async def test_under_clickhouse_alone_the_steps_send_what_they_always_did(
    deleted: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def never(*a: Any) -> Any:
        raise AssertionError("no Postgres ledger under ClickHouse alone")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(mutations, "current_saga", lambda: (SAGA, "shared.tombstone"))
    monkeypatch.setattr(pg_ledger, "shared_erased", never)
    await steps_memory.delete_shared_by_user("o", "alice", ch=_CH())
    await steps_memory.delete_shared_versions_by_user("o", "alice", ch=_CH())
    assert [t for t, _, _ in deleted] == ["loom.shared", "loom.shared_versions"]
    assert all(p["sources"] == [SUMMARY] for _, _, p in deleted)
