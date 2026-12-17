"""The document-source registry, its push setup and the mirrors under the Postgres
authority, against Postgres on a database of the test's own (LOOM_PG_DSN) and the
ClickHouse the run names: a source written reads back field for field from Postgres and
lands nothing in ClickHouse; an add over an active source answers SOURCE_EXISTS from its
upsert, also when two race; text Postgres cannot store is refused; every store function
runs its Postgres statement; the first boot's steps copy each key's newest row in pages,
leaving what Postgres cannot store and every ClickHouse row in place; and the erasure's
Postgres steps retire, delete and forget the rows while its ClickHouse leg retires the
frozen ones (server/knowledge/store/pg_sources.py, server/knowledge/app/sources_boot.py)."""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.core import mode_steps, pg
from server.core.errors import ValidationError
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import steps_pg
from server.knowledge.app import sources_boot
from server.knowledge.domain.source_push import PushRegistration
from server.knowledge.domain.sources import SYNC_STATE_CONSUMER, SYNC_STATE_COPY, KnowledgeSource
from server.knowledge.store import mirrors, pg_sources, registry_copies, source_push, sources
from server.settings import settings
from tests.integration._pg_database import own_database
from tests.integration._resources import unique_org
from tests.unit import test_knowledge_sources_ch_path as ch_path

pytestmark = pytest.mark.asyncio

NS = "team"
T0 = datetime(2026, 1, 1, 12, 0, 0)
TABLES = ("loom.knowledge_sources", "loom.knowledge_source_push", "loom.knowledge_mirrors")
SOURCE_ID = "00000000-0000-4000-8000-0000000000a1"
OTHER_ID = "00000000-0000-4000-8000-0000000000b2"


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def ch(dsn: str) -> AsyncIterator[Any]:
    from server.core.ch import get_client

    client = get_client()
    await client.connect()
    try:
        yield client
    finally:
        await client.disconnect()


def _source(org: str, **changes: Any) -> KnowledgeSource:
    src = KnowledgeSource(
        org=org,
        namespace=NS,
        name="docs",
        kind="gdrive",
        source_id=SOURCE_ID,
        items=[{"type": "folder", "id": "f1"}],
        credential_enc="sealed-credential",
        created_by="ana",
        created_at=T0,
    )
    return dataclasses.replace(src, **changes)


async def _ch_count(ch: Any, table: str, org: str) -> int:
    """The org's keys in `table`, each its newest row."""
    row = await ch.query_one(
        f"SELECT count() AS n FROM {table} FINAL WHERE org = {{org:String}}", params={"org": org}
    )
    return int(row["n"])


async def test_a_source_reads_back_field_for_field_from_postgres(ch: Any) -> None:
    org = unique_org("sources-pg")
    src = _source(org, owner_subject="ana", connection_id="c-1", crawl_customer_id="cust")
    await sources.insert_source(src, ch=ch)
    # What the written row decodes to on either store.
    stored = sources._source(sources._row(src, sources._raw_columns(src)))

    got = await sources.latest_source(org, NS, "docs", ch=ch)
    assert got is not None
    # The write stamps its own time and version.
    for field in dataclasses.fields(KnowledgeSource):
        if field.name not in ("updated_at", "version"):
            assert getattr(got, field.name) == getattr(stored, field.name), field.name
    assert got.version > 0
    assert await sources.get_source(org, NS, "docs", ch=ch) == got
    assert [s.name for s in await sources.list_sources(org, NS, ch=ch)] == ["docs"]
    assert await sources.active_count(org, NS, ch=ch) == 1
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 0


async def test_an_add_over_an_active_source_answers_source_exists(ch: Any) -> None:
    org = unique_org("sources-pg")
    await sources.insert_source(_source(org), ch=ch)

    with pytest.raises(ValidationError) as refused:
        await sources.insert_source(_source(org, source_id=OTHER_ID), ch=ch)
    assert refused.value.to_detail()["code"] == "SOURCE_EXISTS"

    # Retired, the name takes a new source.
    await sources.insert_source(_source(org, active=False, credential_enc=""), ch=ch)
    await sources.insert_source(_source(org, source_id=OTHER_ID, name="docs"), ch=ch)
    got = await sources.get_source(org, NS, "docs", ch=ch)
    assert got is not None and got.source_id == OTHER_ID


async def test_two_adds_racing_on_one_name_land_one_source(ch: Any) -> None:
    org = unique_org("sources-pg")
    results = await asyncio.gather(
        sources.insert_source(_source(org), ch=ch),
        sources.insert_source(_source(org, source_id=OTHER_ID), ch=ch),
        return_exceptions=True,
    )
    refused = [r for r in results if isinstance(r, ValidationError)]
    assert len(refused) == 1 and results.count(None) == 1
    count = await pg.fetchval("SELECT count(*) FROM loom.knowledge_sources WHERE org = $1", org)
    assert count == 1


async def test_text_postgres_cannot_store_is_refused(ch: Any) -> None:
    org = unique_org("sources-pg")
    with pytest.raises(ValidationError):
        await sources.insert_source(_source(org, name="a\x00b"), ch=ch)
    assert await sources.get_source(org, NS, "a\x00b", ch=ch) is None
    assert await sources.list_sources(org, "a\ud800", ch=ch) == []


async def test_push_setup_and_mirrors_round_trip(ch: Any) -> None:
    org = unique_org("sources-pg")
    reg = PushRegistration(org, NS, "docs", SOURCE_ID, "gdrive", "g1", "fp", secret_enc="s")
    await source_push.put(reg, ch=ch)
    got = await source_push.get(org, NS, SOURCE_ID, ch=ch)
    assert got is not None
    for field in ("org", "namespace", "name", "source_id", "provider", "generation"):
        assert getattr(got, field) == getattr(reg, field), field
    assert got.secret_enc == "s" and got.actor == ""

    mirror = "acl-" + "1" * 24
    await mirrors.add_mirror(org, NS, mirror, ch=ch)
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {mirror: NS}
    await mirrors.forget_mirrors(org, {mirror: NS}, ch=ch)
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {}
    assert await mirrors.mirrors_of(org, [NS], ch=ch) == {mirror: NS}
    for table in TABLES:
        assert await _ch_count(ch, table, org) == 0


async def _copied_sync_rows() -> None:
    """The sync rows' copy has ended, as a serving process finds it."""
    await pg.execute(
        "INSERT INTO loom.cursors (org, consumer, namespace, scope, value) "
        "VALUES ('', $1, '', '', 'done') ON CONFLICT DO NOTHING",
        SYNC_STATE_COPY,
    )


async def test_every_store_function_runs_its_postgres_statement(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The calls the ClickHouse path pins, run against Postgres and this ClickHouse for an
    org of the test's own: each statement parses and runs."""
    org = unique_org("sources-pg")
    monkeypatch.setattr(ch_path, "ORG", org)
    monkeypatch.setattr(ch_path, "SOURCE", dataclasses.replace(ch_path.SOURCE, org=org))
    monkeypatch.setattr(ch_path, "PUSH", dataclasses.replace(ch_path.PUSH, org=org))
    await _copied_sync_rows()
    for label, call in ch_path.CALLS.items():
        if label.startswith("reseal_"):
            continue  # a dry run's scan reads every org's rows; the reseal test covers it
        await call(ch)


async def test_the_first_boot_copies_each_key_s_newest_row(
    ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("sources-pg")
    base = {
        "org": org,
        "namespace": NS,
        "kind": "gdrive",
        "config_json": '{"folder_ids": ["f1"]}',
        "credential_enc": "",
        "active": True,
        "created_at": T0,
        "updated_at": T0,
    }
    await ch.insert(
        "loom.knowledge_sources",
        [
            {**base, "name": "a", "source_id": SOURCE_ID, "credential_enc": "old", "version": 1},
            {**base, "name": "a", "source_id": SOURCE_ID, "credential_enc": "new", "version": 2},
            {**base, "name": "b", "source_id": OTHER_ID, "active": False, "version": 1},
            {**base, "name": "c\x00", "source_id": SOURCE_ID[:-1] + "9", "version": 1},
        ],
        settings={"async_insert": 0},
    )
    push = {
        "org": org,
        "namespace": NS,
        "name": "a",
        "source_id": SOURCE_ID,
        "provider": "gdrive",
        "generation": "g",
        "fingerprint": "f",
    }
    await ch.insert(
        "loom.knowledge_source_push",
        [{**push, "status": "pending", "version": 1}, {**push, "status": "active", "version": 2}],
        settings={"async_insert": 0},
    )
    # A mirror's version is its write time in nanoseconds, which the copy keeps.
    written = T0.replace(tzinfo=UTC)
    mirror = {"org": org, "namespace": NS, "version": int(written.timestamp()) * 10**9}
    await ch.insert(
        "loom.knowledge_mirrors",
        [
            {**mirror, "mirror": "acl-" + "2" * 24, "deleted": False},
            {**mirror, "mirror": "acl-" + "3" * 24, "deleted": True},
        ],
        settings={"async_insert": 0},
    )

    # One page a key from just before the org: the walk resumes from each page's cursor.
    page = await registry_copies.page(registry_copies.SOURCES, (org, "", ""), 1, ch=ch)
    assert [(r["name"], r["credential_enc"]) for r in page.rows] == [("a", "new")]
    assert page.last == (org, NS, "a")
    page = await registry_copies.page(registry_copies.SOURCES, page.last, 2, ch=ch)
    assert [r["name"] for r in page.rows] == ["b", "c\x00"]

    monkeypatch.setattr(sources_boot, "_PAGE", 2)
    for name, make in (
        ("heads_copied:knowledge_sources", sources_boot.sources_step),
        ("heads_copied:knowledge_source_push", sources_boot.push_step),
        ("heads_copied:knowledge_mirrors", sources_boot.mirrors_step),
    ):
        await mode_steps.run_once(name, make(ch, Unfinished()))
        assert await mode_steps.open_steps([name]) == []

    rows = await pg.fetch(
        "SELECT name, source_id::text AS source_id, credential_enc, active, version, "
        "created_at FROM loom.knowledge_sources WHERE org = $1 ORDER BY name",
        org,
    )
    assert [tuple(r.values()) for r in rows] == [
        ("a", SOURCE_ID, "new", True, 2, T0.replace(tzinfo=UTC)),
        ("b", OTHER_ID, "", False, 1, T0.replace(tzinfo=UTC)),
    ]
    status = await pg.fetchval(
        "SELECT status FROM loom.knowledge_source_push WHERE org = $1 AND source_id = $2",
        org,
        SOURCE_ID,
    )
    assert status == "active"
    assert await mirrors.mirrors_of(org, [NS], ch=ch) == {
        "acl-" + "2" * 24: NS,
        "acl-" + "3" * 24: NS,
    }
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {"acl-" + "2" * 24: NS}
    copied_at = await pg.fetchval(
        "SELECT written_at FROM loom.knowledge_mirrors WHERE org = $1 AND mirror = $2",
        org,
        "acl-" + "2" * 24,
    )
    assert copied_at == written
    # Every ClickHouse row stays where the copy found it.
    assert await _ch_count(ch, "loom.knowledge_sources", org) == 3
    assert await _ch_count(ch, "loom.knowledge_source_push", org) == 1
    assert await _ch_count(ch, "loom.knowledge_mirrors", org) == 2


async def test_the_erasure_retires_deletes_and_forgets_the_rows(ch: Any) -> None:
    org = unique_org("sources-pg")
    crawl = _source(org, name="crawl", source_id=OTHER_ID)
    await sources.insert_source(_source(org, secret_enc="secret"), ch=ch)
    await pg_sources.upsert(
        sources._row(crawl, sources._raw_columns(crawl))
        | {"credential_mode": "crawl", "approval_enc": "approved", "registrant_subject": "ana"}
    )
    await source_push.put(
        PushRegistration(org, NS, "docs", SOURCE_ID, "gdrive", "g", "f", secret_enc="s"), ch=ch
    )
    await mirrors.add_mirror(org, NS, "acl-" + "4" * 24, ch=ch)
    await ch.insert(
        "loom.knowledge_sources",
        [sources._row(_source(org, name="frozen"), sources._raw_columns(_source(org)))],
        settings={"async_insert": 0},
    )
    assert await steps_pg.pg_holds_namespace(org, NS)

    since = datetime.now(UTC) - timedelta(minutes=1)
    steps = {"pg_knowledge_sources.retire", "pg_source_push.delete", "pg_knowledge_mirrors.forget"}
    assert await steps_pg.pg_written_after(org, "namespace", [NS], since, steps) == 4

    assert await steps_pg.retire_pg_sources_by_namespace(org, NS) == 2
    assert await steps_pg.delete_pg_source_push_by_namespace(org, NS) == 1
    assert await steps_pg.forget_pg_knowledge_mirrors_by_namespace(org, [NS]) == 1
    assert await sources.retire_frozen(org, [NS], ch=ch) == 1

    rows = await pg.fetch(
        "SELECT name, active, credential_enc, secret_enc, approval_enc, registrant_subject "
        "FROM loom.knowledge_sources WHERE org = $1 ORDER BY name",
        org,
    )
    assert [tuple(r.values()) for r in rows] == [
        ("crawl", False, "", "", "", ""),
        ("docs", False, "", "", "", ""),
    ]
    assert await source_push.get(org, NS, SOURCE_ID, ch=ch) is None
    assert await mirrors.mirrors_of(org, [NS], live_only=True, ch=ch) == {}
    assert not await steps_pg.pg_holds_namespace(org, NS)
    residue = await steps_pg.pg_residue(org, "namespace", NS)
    assert residue["pg:loom.knowledge_source_push"] == 0
    frozen = await ch.query_one(
        "SELECT active, credential_enc FROM loom.knowledge_sources FINAL "
        "WHERE org = {org:String} AND name = 'frozen'",
        params={"org": org},
    )
    assert frozen == {"active": False, "credential_enc": ""}
    # The steps' own writes are no later write: a replay would change nothing.
    assert await steps_pg.pg_written_after(org, "namespace", [NS], since, steps) == 0
    assert await steps_pg.retire_pg_sources_by_namespace(org, NS) == 0


async def test_the_admin_reads_join_the_registry_and_the_sync_heads(ch: Any) -> None:
    org = unique_org("sources-pg")
    await sources.insert_source(_source(org), ch=ch)
    await sources.insert_source(_source(org, name="quiet", source_id=OTHER_ID), ch=ch)
    await _copied_sync_rows()
    await pg.execute(
        "INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, status, "
        "last_synced_at) VALUES ($1, $2, $3, 'docs', $4, 'failed', now()), "
        "($1, $2, $3, 'quiet', $5, 'ok', now())",
        org,
        SYNC_STATE_CONSUMER,
        NS,
        SOURCE_ID,
        OTHER_ID,
    )
    failing, found = await sources.failing_sources(org, sample=3, scope="", scope_params={}, ch=ch)
    assert (failing, found) == (1, [{"namespace": NS, "name": "docs", "status": "failed"}])


def _id(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


async def _heads(org: str, rows: list[tuple[str, str, str, datetime | None, int | None]]) -> None:
    """Sync heads (name, source id, status, last synced, verified gap) in `NS`."""
    for name, source_id, status, synced, gap in rows:
        await pg.execute(
            "INSERT INTO loom.cursors (org, consumer, namespace, scope, source_id, status, "
            "last_synced_at, verified_gap_s) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            org,
            SYNC_STATE_CONSUMER,
            NS,
            name,
            source_id,
            status,
            synced,
            gap,
        )


async def test_the_failing_sources_count_and_order_the_failed_heads_of_live_sources(
    ch: Any,
) -> None:
    """A head counts when its source id is the registry row's and its status is not a
    passed one; the sample takes the latest failures first, a head never synced last, and
    the count is of all of them."""
    org = unique_org("sources-pg")
    at = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    heads = [
        ("a", "failed", at + timedelta(days=1)),
        ("b", "ok", at + timedelta(days=2)),
        ("c", "", at + timedelta(days=2)),
        ("d", "provider_removed", at + timedelta(days=2)),
        ("e", "auth_failed", at + timedelta(days=3)),
        ("f", "failed", None),
        ("g", "failed", at + timedelta(days=4)),
    ]
    for n, (name, _, _) in enumerate(heads, start=1):
        await sources.insert_source(_source(org, name=name, source_id=_id(n)), ch=ch)
    await _copied_sync_rows()
    # "g"'s head was written for an earlier registration of the name.
    await _heads(
        org,
        [
            (name, _id(99) if name == "g" else _id(n), status, synced, None)
            for n, (name, status, synced) in enumerate(heads, start=1)
        ],
    )

    def failing(n: int) -> Any:
        return sources.failing_sources(org, sample=n, scope="", scope_params={}, ch=ch)

    assert await failing(2) == (
        3,
        [
            {"namespace": NS, "name": "e", "status": "auth_failed"},
            {"namespace": NS, "name": "a", "status": "failed"},
        ],
    )
    count, sample = await failing(5)
    assert count == 3 and [row["name"] for row in sample] == ["e", "a", "f"]


async def test_the_gap_sweep_counts_the_live_assignments_above_the_bound(ch: Any) -> None:
    """A head counts when its gap is above the bound and its source id is the active
    assignment's; the rows come in org, namespace and name order, `limit` of them."""
    org = unique_org("sources-pg")
    gaps = {"a": 50, "b": 10, "c": 99, "d": 70}
    for n, name in enumerate(gaps, start=1):
        src = _source(org, name=name, source_id=_id(n), credential_enc="")
        await pg_sources.upsert(
            sources._row(src, sources._raw_columns(src))
            | {"credential_mode": "worker", "worker_subject": "w"}
        )
    await _copied_sync_rows()
    # "c"'s head was written for an earlier registration of the name.
    await _heads(
        org,
        [
            (name, _id(99) if name == "c" else _id(n), "ok", None, gap)
            for n, (name, gap) in enumerate(gaps.items(), start=1)
        ],
    )

    assert await sources.sources_with_gap_above(20, limit=1, ch=ch) == (
        2,
        [sources.GapSource(org, NS, "a", 50)],
    )
    found, rows = await sources.sources_with_gap_above(20, limit=5, ch=ch)
    assert found == 2 and [row.name for row in rows] == ["a", "d"]
    found, rows = await sources.sources_with_gap_above(70, limit=5, ch=ch)
    assert found == 0 and rows == []
