"""The conflict allowlist under the Postgres authority, against Postgres, on a database of
the test's own (LOOM_PG_DSN): an allow reads back field by field and clears the next
conflict check on any replica, the later of two allows wins as
ReplacingMergeTree(allowed_at) decides, a remove deletes the pair, an erasure page refuses
the namespace's allows and deletes its pairs in pages, and the boot copy inserts each pair
once, a page copied again inserting nothing (server/memory/store/pg_conflict_allowlist.py,
server/erasure/store/steps_pg.py, server/memory/app/conflict_allowlist_boot.py)."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import boot_copies, mode_steps, pg
from server.core.hashing import sha256_value_json
from server.erasure.domain.scopes import unfinished
from server.erasure.store import steps_pg
from server.erasure.store.consent import current_policy
from server.memory.app import conflict_allowlist_boot
from server.memory.app import conflicts as conflicts_app
from server.memory.domain.fact_scope import EVERYWHERE_KEY
from server.memory.store import conflicts, definition_exceptions, pg_conflict_allowlist
from server.memory.store.refusals import RefusalLocked
from server.settings import settings
from tests.integration._pg_database import own_database

pytestmark = pytest.mark.asyncio

AT = datetime(2026, 1, 2, 3, 4, 5)


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


class NoClickHouse:
    """A ClickHouse client that fails on any statement."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a Postgres-mode check used ClickHouse ({name})")


def _pair(**fields: Any) -> dict[str, Any]:
    row = {
        "org": "o",
        "namespace": "n",
        "memory_key_a": "a",
        "memory_key_b": "b",
        "allowed_at": AT,
        "allowed_by": "user:admin",
        "reason": "both hold",
        "tombstoned_at": None,
        "content_sha256_a": "1" * 64,
        "content_sha256_b": "2" * 64,
    }
    return {**row, **fields}


async def _stored() -> list[dict[str, Any]]:
    rows = await pg.fetch(
        "SELECT * FROM loom.conflict_allowlist ORDER BY org, namespace, memory_key_a, memory_key_b"
    )
    return [dict(r) for r in rows]


async def test_an_allow_reads_back_field_by_field_and_the_check_reads_it_at_once(
    dsn: str,
) -> None:
    await conflicts.allowlist_insert([_pair(allowed_at=AT.replace(microsecond=678901))])
    (row,) = await _stored()
    assert row == {
        "org": "o",
        "namespace": "n",
        "memory_key_a": "a",
        "memory_key_b": "b",
        "allowed_at": AT.replace(tzinfo=UTC),
        "allowed_by": "user:admin",
        "reason": "both hold",
        "content_sha256_a": "1" * 64,
        "content_sha256_b": "2" * 64,
        "confirmed_sha256_a": "",
        "confirmed_sha256_b": "",
    }
    assert await conflicts.allowlisted_peers("o", "n", "b") == {"a": ("2" * 64, "1" * 64)}
    assert await conflicts.allowlisted_peers("o", "n", "a") == {"b": ("1" * 64, "2" * 64)}
    assert await conflicts.allowlist_pairs("o", "n", [("a", "b"), ("a", "c")]) == {
        ("a", "b"): ("1" * 64, "2" * 64)
    }
    (listed,) = await conflicts.allowlist_list("o", "n")
    assert (listed["allowed_at"], listed["bound"]) == (AT, True)
    (dispute,) = await definition_exceptions.definition_exceptions("o", "n", ["a", "b", "c"])
    assert dispute["memory_key_a"] == "a" and dispute["allowed_at"] == AT


async def test_an_allowed_pair_clears_the_next_check_on_any_replica(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The check reads the pair from Postgres at each write, with no cache: a replica
    # that never served the allow judges the next write with it.
    lisbon, porto = '"Lisbon"', '"Porto"'
    peer = {
        "memory_id": "00000001-1111-1111-1111-111111111111",
        "memory_key": "a",
        "value": lisbon,
        "pinned": 0,
        "agent": "ag",
        "user_id": "u",
        "session_id": "s",
        "run_id": "-",
        "dist": 0.05,
        "scope_tags": [],
        "valid_at": None,
    }
    monkeypatch.setattr(conflicts_app, "get_client", NoClickHouse)

    async def check() -> str:
        result = await conflicts_app.check_on_commit(
            write_scope=EVERYWHERE_KEY,
            org="o",
            namespace="n",
            agent="a",
            memory_type="semantic",
            memory_key="b",
            new_value=porto,
            new_embedding=[0.1, 0.2],
            new_user_id="-",
            candidate_rows=[peer],
            resolved_threshold=0.85,
            resolved_duplicate_threshold=0.97,
            resolved_policy="auto_reinforce",
        )
        return result.verdict

    assert await check() == "conflict"
    hashes = {
        "content_sha256_a": sha256_value_json(lisbon),
        "content_sha256_b": sha256_value_json(porto),
    }
    await conflicts.allowlist_insert([_pair(**hashes)])
    await pg.close_pool()  # the next check on a pool of its own, as on another replica
    assert await check() == "clear"
    # The pair the write prefetches with the namespace's settings is Postgres's too.
    assert await conflicts_app._allowlisted_keys("o", "n", "b") == {
        "a": (hashes["content_sha256_b"], hashes["content_sha256_a"])
    }


async def test_the_peer_read_uses_an_index_for_each_side(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails without the index on the second key: the read would scan the namespace's pairs.
    async with pg.transaction() as conn:
        await conn.execute(
            "INSERT INTO loom.conflict_allowlist (org, namespace, memory_key_a, memory_key_b, "
            "allowed_at) SELECT 'o', 'n', 'k' || i, 'k' || (i + 1), now() "
            "FROM generate_series(1, 20000) AS i"
        )
        await conn.execute("ANALYZE loom.conflict_allowlist")
    reads: list[tuple[str, tuple[Any, ...]]] = []
    fetch = pg.fetch

    async def recorded(sql: str, *args: Any) -> list[Any]:
        reads.append((sql, args))
        return await fetch(sql, *args)

    monkeypatch.setattr(pg, "fetch", recorded)
    assert set(await conflicts.allowlisted_peers("o", "n", "k500")) == {"k499", "k501"}
    monkeypatch.setattr(pg, "fetch", fetch)
    ((sql, args),) = reads
    plan = "\n".join(r[0] for r in await pg.fetch(f"EXPLAIN {sql}", *args))
    assert "conflict_allowlist_pkey" in plan and "conflict_allowlist_by_key_b" in plan


async def test_the_later_allow_wins_and_an_earlier_one_changes_nothing(dsn: str) -> None:
    await conflicts.allowlist_insert([_pair(reason="first")])
    # One second, as ClickHouse's DateTime keeps it: the later statement wins the tie.
    await conflicts.allowlist_insert([_pair(reason="second", allowed_at=AT.replace(microsecond=9))])
    await conflicts.allowlist_insert([_pair(reason="older", allowed_at=AT - timedelta(seconds=1))])
    (row,) = await _stored()
    assert row["reason"] == "second"
    # A confirmation replaces the allow whole, its content hashes cleared.
    confirmed = {"content_sha256_a": "", "content_sha256_b": "", "confirmed_sha256_a": "3" * 64}
    await conflicts.allowlist_insert([_pair(allowed_at=AT + timedelta(seconds=1), **confirmed)])
    (row,) = await _stored()
    assert (row["content_sha256_a"], row["confirmed_sha256_a"]) == ("", "3" * 64)
    assert await conflicts.allowlisted_peers("o", "n", "a") == {}
    assert await conflicts.allowlist_list("o", "n") == []


async def test_a_removed_pair_leaves_no_row_and_a_new_allow_inserts_one(dsn: str) -> None:
    await conflicts.allowlist_insert([_pair()])
    assert await conflicts.allowlist_remove("o", "n", "a", "b", reason="why", removed_by="me")
    assert await _stored() == []
    assert not await conflicts.allowlist_remove("o", "n", "a", "b", reason="", removed_by="")
    await conflicts.allowlist_insert([_pair(reason="again", allowed_at=AT - timedelta(days=1))])
    (row,) = await _stored()
    assert row["reason"] == "again"


async def test_an_erasure_page_refuses_the_namespaces_allows(dsn: str) -> None:
    async with pg.dedicated() as conn, conn.transaction():
        await current_policy().lock_erasure(conn, "o")
        await current_policy().lock_namespaces(conn, "o", ["n"])
        with pytest.raises(RefusalLocked):
            await conflicts.allowlist_insert([_pair()])
        with pytest.raises(RefusalLocked):
            await conflicts.allowlist_remove("o", "n", "a", "b", reason="", removed_by="")
        # Another namespace's allow goes on.
        await conflicts.allowlist_insert([_pair(namespace="m")])
    assert [r["namespace"] for r in await _stored()] == ["m"]


async def test_the_namespace_erasure_deletes_its_pairs_in_pages(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    await conflicts.allowlist_insert(
        [_pair(namespace=ns, memory_key_b=f"b{i}") for ns in ("n", "m", "kept") for i in range(3)]
    )
    assert await steps_pg.delete_pg_curation_by_namespace("o", ["n", "m"]) == 6
    assert {r["namespace"] for r in await _stored()} == {"kept"}
    residue = await steps_pg.pg_residue("o", "namespace", ["n", "m"])
    assert residue["pg:loom.conflict_allowlist"] == 0 and not any(residue.values())
    assert (await steps_pg.pg_residue("o", "namespace", "kept"))["pg:loom.conflict_allowlist"] == 3
    assert await steps_pg.pg_holds_namespace("o", "kept")
    assert not await steps_pg.pg_holds_namespace("o", "n")


async def test_the_boot_copy_inserts_each_live_pair_once(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages = {
        None: (
            [_pair(), _pair(memory_key_b="c", reason="a\x00b")],
            json.dumps(["o", "n", "a", "c"]),
        ),
        json.dumps(["o", "n", "a", "c"]): ([_pair(memory_key_a="z")], None),
    }

    async def walk(ch: Any, table: str, key: Any, columns: Any, after: Any, **_: Any) -> Any:
        rows, last = pages[after]
        return [{c: r.get(c, "") for c in columns} for r in rows], last

    monkeypatch.setattr(boot_copies, "walk", walk)
    step = conflict_allowlist_boot.mode_step(object(), unfinished([]))
    assert await mode_steps.run_once(conflict_allowlist_boot.STEP, step) == 3
    stored = await _stored()
    assert [(r["memory_key_a"], r["memory_key_b"], r["reason"]) for r in stored] == [
        ("a", "b", "both hold"),
        ("a", "c", "a�b"),
        ("z", "b", "both hold"),
    ]
    assert stored[0]["allowed_at"] == AT.replace(tzinfo=UTC)
    # Passed: a second boot copies nothing.
    assert await mode_steps.run_once(conflict_allowlist_boot.STEP, step) == 0


async def test_a_page_copied_again_inserts_nothing_and_keeps_the_stored_pair(dsn: str) -> None:
    # A boot stopped after a page's insert committed but before its key did copies the
    # page again.
    page = [{**_pair(), "confirmed_sha256_a": "", "confirmed_sha256_b": ""}]
    async with pg.transaction() as conn:
        assert await pg_conflict_allowlist.copy(conn, page) == 1
    await conflicts.allowlist_insert([_pair(reason="since", allowed_at=AT + timedelta(days=1))])
    async with pg.transaction() as conn:
        assert await pg_conflict_allowlist.copy(conn, page) == 0
    (row,) = await _stored()
    assert row["reason"] == "since"
