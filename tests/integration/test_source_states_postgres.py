"""A document source's sync state in Postgres mode, on a live ClickHouse and a Postgres
database of the test's own: the statements of server/core/pg_cursors.py, the knowledge
store's reads and writes through them, the boot copy of 1.4-shaped ClickHouse rows, the
namespace erasure and the org deletion's batches
(docs/architecture/rolling-upgrades.md, "Document source sync state in Postgres"). Skips
without LOOM_CH_HOST or LOOM_PG_DSN."""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import pg, pg_cursors
from server.core.ch import get_client
from server.erasure.store import org_scope, steps_pg
from server.knowledge.app import source_states_boot
from server.knowledge.domain.sources import SYNC_STATE_CONSUMER, SYNC_STATE_COPY
from server.knowledge.store import sources as store
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

SID = str(uuid.uuid4())
OTHER = str(uuid.uuid4())
C = SYNC_STATE_CONSUMER


@pytest.fixture
async def conn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """This process in Postgres mode on a database of the test's own, the copy ended; a
    connection to that database."""
    import asyncpg

    if not os.environ.get("LOOM_CH_HOST"):
        pytest.skip("LOOM_CH_HOST not set")
    async with own_database() as dsn:
        await pg.close_pool()
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg_cursors, "_done", set())
        db = await asyncpg.connect(dsn)
        await db.execute(
            "INSERT INTO loom.cursors (org, consumer, namespace, scope, value) "
            "VALUES ('', $1, '', '', 'done')",
            SYNC_STATE_COPY,
        )
        await get_client().connect()
        try:
            yield db
        finally:
            await get_client().disconnect()
            await pg.close_pool()
            await db.close()


def _detail(documents: int) -> dict[str, Any]:
    return {
        "status": "ok",
        "last_synced_at": "2026-11-01T10:00:00+00:00",
        "verified_gap_s": 120,
        "checks_held": {"gdrive://file/000000": "suite"},
        "mined": {f"gdrive://file/{i:06d}": f"rev-{i}" for i in range(documents)},
        "worker_copies": {f"digest-{i}": {"copied_at": "2026-11-01T09:00:00Z"} for i in range(3)},
    }


async def test_a_state_round_trips_with_its_maps_and_its_source(conn: Any) -> None:
    org = unique_org("sync-state")
    odd = "a\x00b\udc80"
    detail = {**_detail(10), "error": odd, "file_waits": {f"slack://{odd}": ["r", 1, "x"]}}
    await store.write_state(org, "docs", "drive", source_id=SID, state_value="s1", detail=detail)
    state = await store.read_states(org, "docs", {"drive": SID}, maps=True)
    assert json.loads(state["drive"]["detail"]) == detail
    assert state["drive"]["state_value"] == "s1"
    # Heads alone, and the named entries alone.
    heads = await store.read_states_of(org, {("docs", "drive"): SID})
    assert "mined" not in json.loads(heads[("docs", "drive")]["detail"])
    named = await store.read_states(
        org, "docs", {"drive": SID}, entries={"drive": {"worker_copies": ["digest-2"]}}
    )
    assert list(json.loads(named["drive"]["detail"])["worker_copies"]) == ["digest-2"]
    # Another source of the name reads none of it.
    assert await store.read_states(org, "docs", {"drive": OTHER}, maps=True) == {}
    row = await conn.fetchrow(
        "SELECT status, last_synced_at, verified_gap_s, source_id FROM loom.cursors "
        "WHERE org = $1 AND consumer = $2 AND namespace = 'docs' AND scope = 'drive'",
        org,
        C,
    )
    assert dict(row) == {
        "status": "ok",
        "last_synced_at": datetime(2026, 11, 1, 10, tzinfo=UTC),
        "verified_gap_s": 120,
        "source_id": SID,
    }


async def _wal(conn: Any) -> int:
    return int(await conn.fetchval("SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn"))


async def test_a_put_writes_only_the_entries_that_changed(conn: Any) -> None:
    org = unique_org("sync-state-wal")
    detail = _detail(5000)
    await store.write_state(org, "docs", "drive", source_id=SID, state_value="", detail=detail)
    await store.write_state(org, "docs", "drive", source_id=SID, state_value="", detail=detail)
    await conn.execute("CHECKPOINT")

    async def versions() -> dict[str, tuple[str, str]]:
        # A written row has a new xmin; a locked one an xmax.
        rows = await conn.fetch(
            "SELECT entry, xmin::text AS xmin, xmax::text AS xmax FROM loom.cursor_entries "
            "WHERE org = $1",
            org,
        )
        return {r["entry"]: (r["xmin"], r["xmax"]) for r in rows}

    before, at = await versions(), await _wal(conn)
    detail["mined"]["gdrive://file/000007"] = "rev-new"
    await store.write_state(org, "docs", "drive", source_id=SID, state_value="", detail=detail)
    written = await _wal(conn) - at
    after = await versions()
    changed = store.member_entry("gdrive://file/000007")
    assert after.keys() == before.keys()
    assert [entry for entry in after if after[entry] != before[entry]] == [changed]
    # The head and one entry, with their page images after the checkpoint: no lock record
    # or page image for each of the 5,000 entries sent.
    assert written < 64 * 1024, written
    toast = await conn.fetchval(
        "SELECT reltoastrelid::regclass::text FROM pg_class WHERE oid = 'loom.cursors'::regclass"
    )
    assert int(await conn.fetchval(f"SELECT count(*) FROM {toast}")) == 0
    del detail["mined"]["gdrive://file/000008"]
    await store.write_state(org, "docs", "drive", source_id=SID, state_value="", detail=detail)
    gone = store.member_entry("gdrive://file/000008")
    assert await versions() == {e: v for e, v in after.items() if e != gone}


async def test_the_admin_reads_answer_by_the_registry_keys(conn: Any) -> None:
    org = unique_org("sync-state-admin")
    for name, status, synced, gap in (
        ("a", "failed", "2026-11-02T00:00:00+00:00", 10),
        ("b", "auth_failed", "", 500),
        ("c", "ok", "2026-11-03T00:00:00+00:00", 900),
        ("d", "provider_removed", "2026-11-04T00:00:00+00:00", 0),
    ):
        detail = {"status": status, "last_synced_at": synced, "verified_gap_s": gap}
        await store.write_state(org, "docs", name, source_id=SID, state_value="", detail=detail)
    keys = [("docs", n, SID) for n in "abcd"]
    passed = ("", "ok", "provider_removed")
    assert await pg_cursors.failing(C, org, keys, passed=passed, limit=5) == (
        2,
        [("docs", "a", "failed"), ("docs", "b", "auth_failed")],
    )
    assert (await pg_cursors.failing(C, org, keys, passed=("", "ok"), limit=5))[0] == 3
    four = [(org, ns, n, s) for ns, n, s in keys]
    assert await pg_cursors.gap_above(C, four, 100, limit=1) == (2, [(org, "docs", "b", 500)])


async def test_the_copy_carries_a_clickhouse_row_and_leaves_it(conn: Any) -> None:
    org = unique_org("sync-state-copy")
    ch = get_client()
    await conn.execute("DELETE FROM loom.cursors WHERE org = '' AND consumer = $1", SYNC_STATE_COPY)
    pg_cursors._done.clear()
    text = (
        '{"status": "ok", "error": "a\\u0000b\\udc80", '
        '"mined": {"gdrive://a\\u0000": "r1", "gdrive://b": "r2"}}'
    )
    written = datetime.now(UTC).replace(microsecond=0, tzinfo=None)
    await ch.insert(
        "loom.code_index_state",
        [
            {
                "org": org,
                "namespace": "docs",
                "state_key": "knowledge_source:drive",
                "state_value": "2026-10-01T00:00:00Z",
                "detail": text,
                "updated_at": written,
            }
        ],
    )
    await ch.insert(
        "loom.knowledge_sources",
        [
            {
                "org": org,
                "namespace": "docs",
                "name": "drive",
                "source_id": SID,
                "kind": "gdrive",
                "active": True,
                "created_at": written - timedelta(days=1),
                "updated_at": written,
            }
        ],
    )
    await source_states_boot.copy_at_boot(ch)
    state = await store.read_states(org, "docs", {"drive": SID}, maps=True)
    assert json.loads(state["drive"]["detail"]) == json.loads(text)
    assert state["drive"]["state_value"] == "2026-10-01T00:00:00Z"
    kept = await ch.query_all(
        "SELECT count() AS n FROM loom.code_index_state FINAL "
        "WHERE org = {org:String} AND state_key = 'knowledge_source:drive'",
        params={"org": org},
    )
    assert int(kept[0]["n"]) == 1
    # A Postgres restore to before the copy: the next copy carries the row again.
    await conn.execute("DELETE FROM loom.cursor_entries WHERE org = $1", org)
    await conn.execute("DELETE FROM loom.cursors WHERE org IN ($1, '')", org)
    pg_cursors._done.clear()
    await source_states_boot.copy_at_boot(ch)
    again = await store.read_states(org, "docs", {"drive": SID}, maps=True)
    assert json.loads(again["drive"]["detail"]) == json.loads(text)


async def test_a_restore_to_before_the_copy_copies_again_and_asks_full_listings(
    conn: Any,
) -> None:
    """Postgres put back to before the copies ended: they run again, and a source whose
    1.4 row ClickHouse wrote past the point gets a full request; one written before the
    point gets none."""
    from server.knowledge.app import restore_reconcile, sources_boot

    org = unique_org("sync-state-restore")
    ch = get_client()
    point = datetime.now(UTC).replace(microsecond=0, tzinfo=None) - timedelta(hours=1)
    before = point - timedelta(days=2)
    ids = {"drive": str(uuid.uuid4()), "wiki": str(uuid.uuid4())}
    await ch.insert(
        "loom.knowledge_sources",
        [
            {
                "org": org,
                "namespace": "docs",
                "name": name,
                "source_id": source_id,
                "kind": "gdrive",
                "active": True,
                "created_at": before - timedelta(days=1),
                "updated_at": before,
            }
            for name, source_id in ids.items()
        ],
    )
    await ch.insert(
        "loom.code_index_state",
        [
            {
                "org": org,
                "namespace": "docs",
                "state_key": f"knowledge_source:{name}",
                "state_value": "2026-10-01T00:00:00Z",
                "detail": '{"status": "ok"}',
                "updated_at": written,
            }
            for name, written in (("drive", point + timedelta(minutes=5)), ("wiki", before))
        ],
    )
    await conn.execute("DELETE FROM loom.cursors WHERE org = '' AND consumer = $1", SYNC_STATE_COPY)
    pg_cursors._done.clear()
    assert await source_states_boot.copy_at_boot(ch) >= 2
    # The registry is a Postgres table too, copied again before the reconcile reads it.
    assert await sources_boot.copy_after_restore(ch) >= 2
    changed = await store.sources_changed_since(point.replace(tzinfo=UTC), ch=ch)
    assert [s.name for s in changed if s.org == org] == ["drive"]
    await restore_reconcile.request_full_listings(point.replace(tzinfo=UTC), apply=True, ch=ch)
    states = await store.read_states(org, "docs", ids, maps=True)
    asked = {name: json.loads(state["detail"]) for name, state in states.items()}
    assert asked["drive"]["full"] is True and asked["drive"]["requested_at"]
    assert asked["wiki"] == {"status": "ok"}


async def test_the_namespace_erasure_and_the_org_deletion_remove_both_tables(conn: Any) -> None:
    org = unique_org("sync-state-erase")
    for ns in ("docs", "loom-mirror-docs", "kept"):
        await store.write_state(org, ns, "drive", source_id=SID, state_value="", detail=_detail(3))
    await steps_pg.delete_pg_knowledge_by_namespace(org, ["docs", "loom-mirror-docs"])

    async def rows(table: str) -> set[str]:
        found = await conn.fetch(f"SELECT DISTINCT namespace FROM {table} WHERE org = $1", org)
        return {r["namespace"] for r in found}

    assert await rows("loom.cursors") == {"kept"}
    assert await rows("loom.cursor_entries") == {"kept"}
    batches = [b for b in org_scope.PG_ORG_BATCHES if b.table.startswith("loom.cursor")]
    async with conn.transaction():
        for batch in batches:
            await org_scope.delete_pg_batch(conn, org, batch, None, 10_000)
    assert await rows("loom.cursors") == set() and await rows("loom.cursor_entries") == set()
    record = await conn.fetchval(
        "SELECT value FROM loom.cursors WHERE org = '' AND consumer = $1", SYNC_STATE_COPY
    )
    assert record == pg_cursors.DONE
