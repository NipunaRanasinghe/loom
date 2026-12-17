"""The document-source registry, its push setup and the mirrors under the Postgres
authority (`server/knowledge/store/pg_sources.py`, `pg_source_push.py`,
`pg_knowledge_mirrors.py`): every read and write of theirs is a Postgres statement and no
ClickHouse statement names the three tables but the legs that reach the rows the first
boot left there; an add over an active source answers SOURCE_EXISTS from its upsert;
text Postgres cannot store is refused before any statement; the first boot copies each
table once; and the erasure retires, deletes and forgets the Postgres rows in
Postgres-only steps. The ClickHouse authority's statements are pinned in
tests/unit/test_knowledge_sources_ch_path.py, and the statements run on Postgres in
tests/integration/test_knowledge_sources_pg.py."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server import boot
from server.cli import instance_export, secrets
from server.core import authority_copy, mode_steps, pg, pg_cursors
from server.core import ch as ch_client
from server.core.errors import ValidationError
from server.erasure.app import saga_steps
from server.erasure.app.saga_steps import NAMESPACE_STEPS, PG_ONLY_STEPS
from server.erasure.domain.scopes import Unfinished
from server.erasure.store import census, mutations, org_scope, steps_pg
from server.identity.store import namespace_census
from server.knowledge.app import sources_boot
from server.knowledge.domain.sources import SYNC_STATE_COPY
from server.knowledge.store import (
    pg_knowledge_mirrors,
    pg_source_push,
    pg_sources,
    registry_copies,
    sources,
)
from tests.unit import test_knowledge_sources_ch_path as ch_path
from tests.unit.ch_fake import RecordingCH

ORG, NS = "acme", "team"
TABLES = ("loom.knowledge_sources", "loom.knowledge_source_push", "loom.knowledge_mirrors")
MIRROR = "acl-" + "0" * 24
# The calls with nothing to read in Postgres: the in-use probe's ClickHouse tables, and the
# sources changed since a restore point when ClickHouse wrote no sync row since.
NO_POSTGRES_READ = {"namespace_in_use", "sources_changed_since"}
# The calls that also list, delete, count or reseal the rows the first boot left in
# ClickHouse: an owner's deletion and a restore's cleanup reach every one of them.
FROZEN_LEGS = {
    "connected_owner_namespaces",
    "worker_owner_namespaces",
    "worker_owner_namespaces_before",
    "worker_owner_sources",
    "worker_restore_inventory",
    "worker_account_sources",
    "worker_history_owners",
    "worker_history_owners_org",
    "connected_history",
    "connected_history_owner",
    "erase_connected_owner",
    "erase_worker_owner",
    "erase_worker_accounts",
    "connected_source_residue",
    "worker_source_residue",
    "worker_account_residue",
    "connected_restore_residue",
    "reseal_credentials",
    "reseal_push",
}


class FakePG:
    """Postgres's statement functions, each statement recorded with its arguments and
    answered by the first route whose text it contains."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, tuple[Any, ...]]] = []
        self.routes: list[tuple[str, Any]] = []

    def on(self, fragment: str, answer: Any) -> FakePG:
        self.routes.append((fragment, answer))
        return self

    def _answer(self, kind: str, sql: str, args: tuple[Any, ...], default: Any) -> Any:
        self.calls.append((kind, sql, args))
        for fragment, answer in self.routes:
            if fragment in sql:
                return answer
        return default

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(pg, "enabled", lambda: True)

        def make(kind: str, default: Any) -> Any:
            async def call(sql: str, *args: Any, **_: Any) -> Any:
                return self._answer(kind, sql, args, default)

            return call

        monkeypatch.setattr(pg, "fetch", make("fetch", []))
        monkeypatch.setattr(pg, "fetchrow", make("fetchrow", None))
        monkeypatch.setattr(pg, "fetchval", make("fetchval", 0))
        monkeypatch.setattr(pg, "execute", make("execute", "UPDATE 0"))

        fake = self

        class _Conn:
            async def fetch(self, sql: str, *args: Any) -> Any:
                return fake._answer("fetch", sql, args, [])

            async def fetchval(self, sql: str, *args: Any) -> Any:
                return fake._answer("fetchval", sql, args, 0)

            async def execute(self, sql: str, *args: Any) -> Any:
                return fake._answer("execute", sql, args, "UPDATE 0")

            def transaction(self) -> Any:
                return contextlib.nullcontext()

        @contextlib.asynccontextmanager
        async def session(*_: Any, **__: Any) -> AsyncIterator[_Conn]:
            yield _Conn()

        monkeypatch.setattr(pg, "transaction", session)
        monkeypatch.setattr(pg, "dedicated", session)


@pytest.fixture
def fake_pg(monkeypatch: pytest.MonkeyPatch) -> FakePG:
    fake = FakePG()
    fake.install(monkeypatch)
    monkeypatch.setattr(sources, "naive_utc_now_seconds", lambda: ch_path.AT)
    # The sync rows' copy has ended, as a serving process finds it.
    monkeypatch.setattr(pg_cursors, "_done", {SYNC_STATE_COPY})
    return fake


@pytest.mark.copy_stamps
def test_every_read_and_write_is_a_postgres_statement(fake_pg: FakePG) -> None:
    """Each call the ClickHouse path pins sends Postgres a statement and no ClickHouse
    statement on the three tables, but the legs that count or reseal the frozen rows."""
    fake_pg.on("RETURNING 1", 1)
    for label, call in ch_path.CALLS.items():
        # The export's left-behind counts are sorted by kind and scope.
        counted = {"kind": "documents", "org": ORG, "namespace": NS, "n": 0}
        ch = RecordingCH(strict=False).on("count() AS n", [counted])
        before = len(fake_pg.calls)
        asyncio.run(call(ch))
        assert len(fake_pg.calls) > before or label in NO_POSTGRES_READ, label
        named = [s.sql for s in ch.calls if any(t in s.sql for t in TABLES)]
        if label in FROZEN_LEGS:
            assert named, label
        else:
            assert named == [], label


def test_the_admin_reads_are_one_postgres_join(fake_pg: FakePG) -> None:
    """The failing sources and the gap sweep read the registry and its sync rows in one
    statement each; the failing sources read only the inactive namespaces in ClickHouse."""
    ch = RecordingCH(strict=False)
    asyncio.run(sources.failing_sources(ORG, sample=3, scope="", scope_params={}, ch=ch))
    asyncio.run(sources.sources_with_gap_above(5, limit=3, ch=ch))

    joins = [sql for _, sql, _ in fake_pg.calls]
    assert len(joins) == 2
    assert all("loom.knowledge_sources" in sql and "loom.cursors" in sql for sql in joins)
    assert [s.sql for s in ch.calls if "loom.namespaces" not in s.sql] == []


def test_an_add_over_an_active_source_answers_source_exists(fake_pg: FakePG) -> None:
    """The upsert replaces a row only while it is inactive or has the same source id, so
    the second of two adds racing on one name finds no row written."""
    fake_pg.on("RETURNING 1", None)
    with pytest.raises(ValidationError) as refused:
        asyncio.run(sources.insert_source(ch_path.SOURCE))
    assert refused.value.to_detail()["code"] == "SOURCE_EXISTS"
    (_, sql, args) = fake_pg.calls[-1]
    assert "WHERE NOT s.active OR s.source_id = EXCLUDED.source_id" in sql
    assert args[-1] == pg_sources.org_cursor(ORG)

    fake_pg.routes.clear()
    fake_pg.on("RETURNING 1", 1)
    asyncio.run(sources.insert_source(ch_path.SOURCE))


def test_text_postgres_cannot_store_is_refused_before_any_statement(fake_pg: FakePG) -> None:
    unstorable = dataclasses.replace(ch_path.SOURCE, name="a\x00b")
    with pytest.raises(ValidationError):
        asyncio.run(sources.insert_source(unstorable))
    with pytest.raises(ValidationError):
        asyncio.run(pg_knowledge_mirrors.write(ORG, {"acl-1": "a\ud800"}, deleted=False))
    assert asyncio.run(sources.get_source(ORG, NS, "a\x00b")) is None
    assert asyncio.run(sources.list_sources(ORG, "a\x00b")) == []
    assert fake_pg.calls == []


def test_the_org_cursor_is_clickhouse_s_hex_of_the_org_s_sha256() -> None:
    assert pg_sources.org_cursor("acme") == hashlib.sha256(b"acme").hexdigest().upper()


def test_the_first_boot_copies_the_three_tables_last() -> None:
    # `loom reconcile` runs the same steps again after a Postgres restore.
    assert (
        list(boot.MODE_STEPS)[-3:]
        == list(sources_boot.STEPS)
        == [
            "heads_copied:knowledge_sources",
            "heads_copied:knowledge_source_push",
            "heads_copied:knowledge_mirrors",
        ]
    )


def _run(step: mode_steps.Step) -> tuple[list[Any], Any]:
    async def go() -> tuple[list[Any], Any]:
        inserted: list[Any] = []
        after: Any = None
        while True:
            page = await step.page(after)
            if page.insert is not None:
                inserted.append(await page.insert(object()))
            if page.last is None:
                return inserted, after
            after = page.last

    return asyncio.run(go())


def test_the_copy_walks_from_its_cursor_and_leaves_what_postgres_cannot_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    at = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)
    version = int(at.timestamp()) * 10**9 + 123456789
    good = {"org": ORG, "namespace": NS, "mirror": "acl-1", "deleted": False, "version": version}
    bad = {"org": ORG, "namespace": "a\x00b", "mirror": "acl-2", "deleted": True, "version": 1}
    pages = {
        ("", "", ""): registry_copies.CopyPage([good], (ORG, NS, "acl-1")),
        (ORG, NS, "acl-1"): registry_copies.CopyPage([bad], None),
    }
    read: list[Any] = []

    async def page(table: Any, after: Any, limit: int, *, ch: Any) -> Any:
        read.append((table.name, after, limit))
        return pages[after]

    copied: list[Any] = []

    async def copy(conn: Any, rows: list[Any]) -> int:
        copied.extend(rows)
        return len(rows)

    monkeypatch.setattr(registry_copies, "page", page)
    monkeypatch.setattr(pg_knowledge_mirrors, "copy", copy)

    inserted, last = _run(sources_boot.mirrors_step(object(), Unfinished()))

    # The row keeps its ClickHouse version's time, to the microsecond.
    assert copied == [(ORG, NS, "acl-1", False, at)]
    assert inserted == [1, 0]
    assert json.loads(last) == [ORG, NS, "acl-1"]
    assert [(name, after) for name, after, _ in read] == [
        ("loom.knowledge_mirrors", ("", "", "")),
        ("loom.knowledge_mirrors", (ORG, NS, "acl-1")),
    ]


def test_the_registry_and_push_copies_keep_each_row_s_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    at = datetime(2026, 1, 2, tzinfo=UTC)
    source = {c: "" for c in pg_sources.COLUMNS} | {
        "org": ORG,
        "namespace": NS,
        "name": "docs",
        "active": True,
        "pending_delete": False,
        "created_at": at,
        "updated_at": at,
        "version": 7,
    }
    push = {c: "x" for c in pg_source_push.COLUMNS} | {"source_class": "derived", "updated_at": at}

    async def page(table: Any, after: Any, limit: int, *, ch: Any) -> Any:
        row = source if table is registry_copies.SOURCES else push
        return registry_copies.CopyPage([row], None)

    copied: dict[str, Any] = {}

    async def copy_sources(conn: Any, rows: list[Any]) -> int:
        copied["sources"] = rows
        return len(rows)

    async def copy_push(conn: Any, rows: list[Any]) -> int:
        copied["push"] = rows
        return len(rows)

    monkeypatch.setattr(registry_copies, "page", page)
    monkeypatch.setattr(pg_sources, "copy", copy_sources)
    monkeypatch.setattr(pg_source_push, "copy", copy_push)

    _run(sources_boot.sources_step(object(), Unfinished()))
    _run(sources_boot.push_step(object(), Unfinished()))

    assert copied == {"sources": [source], "push": [(push, at)]}


def test_the_erasure_s_postgres_steps_run_beside_the_clickhouse_ones() -> None:
    names = [name for name, _ in NAMESPACE_STEPS]
    assert {"pg_knowledge_sources.retire", "pg_source_push.delete"} <= PG_ONLY_STEPS
    assert "pg_knowledge_mirrors.forget" in PG_ONLY_STEPS
    assert names.index("pg_knowledge_sources.retire") + 1 == names.index("knowledge_sources.retire")
    assert names.index("knowledge_sources.retire") < names.index("knowledge_source_push.delete")
    assert names.index("pg_source_push.delete") == names.index("knowledge_source_push.delete") + 1
    assert names.index("pg_knowledge_mirrors.forget") == names.index("knowledge_mirrors.forget") + 1

    assert steps_pg.PG_CENSUS["pg:loom.knowledge_source_push"] == "pg_source_push.delete"
    assert "pg:loom.knowledge_source_push" in steps_pg.PG_NAMESPACE_ONLY
    assert {"loom.knowledge_sources", "loom.knowledge_mirrors"} <= set(
        steps_pg.PG_NO_MEMORY_CONTENT
    )
    assert steps_pg.PG_IN_USE_TABLES["loom.knowledge_sources"] == " AND active"
    assert steps_pg.PG_IN_USE_TABLES["loom.knowledge_source_push"] == ""
    assert steps_pg.PG_IN_USE_TABLES["loom.knowledge_mirrors"] == " AND NOT deleted"
    for table in TABLES:
        assert table.removeprefix("loom.") in authority_copy.TABLE_CLASSES
        assert table in {b.table for b in org_scope.PG_ORG_BATCHES}


def test_the_clickhouse_steps_reach_only_the_frozen_rows_under_postgres(
    monkeypatch: pytest.MonkeyPatch, fake_pg: FakePG
) -> None:
    """Under the Postgres authority `knowledge_sources.retire` and `knowledge_mirrors.forget`
    write ClickHouse alone, so a ClickHouse restore's replay of them leaves the Postgres
    rows written after the erasure as they are."""
    called: list[Any] = []

    async def retire_frozen(org: str, names: list[str]) -> int:
        called.append(("retire_frozen", org, names))
        return 1

    async def forget_frozen(org: str, names: list[str]) -> int:
        called.append(("forget_frozen", org, names))
        return 1

    async def refuse(*_: Any, **__: Any) -> int:
        raise AssertionError("the ClickHouse step reached the Postgres rows")

    monkeypatch.setattr(saga_steps, "retire_frozen_sources", retire_frozen)
    monkeypatch.setattr(saga_steps, "retire_sources_of", refuse)
    monkeypatch.setattr(saga_steps.knowledge_mirrors, "forget_frozen", forget_frozen)
    monkeypatch.setattr(saga_steps.knowledge_mirrors, "forget_mirrors", refuse)

    asyncio.run(saga_steps._step_retire_knowledge_sources_by_ns(ORG, NS))
    asyncio.run(saga_steps._step_forget_mirrors_by_ns(ORG, [NS, MIRROR]))

    assert called == [("retire_frozen", ORG, [NS]), ("forget_frozen", ORG, [NS])]
    assert fake_pg.calls == []


@pytest.mark.source_controls  # the real deletes, not the unit stubs
def test_the_clickhouse_retire_step_deletes_the_controls_and_rules_under_postgres(
    monkeypatch: pytest.MonkeyPatch, fake_pg: FakePG
) -> None:
    """A ClickHouse restore's replay runs `knowledge_sources.retire` alone, so its Postgres
    leg deletes every table the census lists under it, the exclusion rules too."""
    ch = RecordingCH(strict=False)
    monkeypatch.setattr(ch_client, "get_client", lambda: ch)

    asyncio.run(saga_steps._step_retire_knowledge_sources_by_ns(ORG, NS))

    deleted = {
        table
        for table in census.STEP_ONLY_TABLES["knowledge_sources.retire"]
        if ch.statements(f"DELETE FROM {table} ")
    }
    assert deleted == {
        "loom.knowledge_source_controls",
        "loom.knowledge_source_changes",
        "loom.knowledge_source_kept_items",
        "loom.knowledge_source_rules",
    }
    assert fake_pg.calls == []


def test_the_frozen_rows_are_retired_in_clickhouse_alone(fake_pg: FakePG) -> None:
    row = {
        "org": ORG,
        "namespace": NS,
        "name": "docs",
        "source_id": ch_path.SOURCE.source_id,
        "kind": "gdrive",
        "config_json": '{"folder_ids": ["f1"]}',
        "credential_enc": "sealed",
        "active": True,
        "pending_delete": False,
        "created_at": ch_path.AT,
    }
    ch = RecordingCH(strict=False).on("FROM loom.knowledge_sources FINAL", [row])

    assert asyncio.run(sources.retire_frozen(ORG, [NS], ch=ch)) == 1

    (written,) = ch.inserted("loom.knowledge_sources")
    assert written["active"] is False and written["credential_enc"] == ""
    assert written["source_id"] == ch_path.SOURCE.source_id
    assert fake_pg.calls == []


def test_the_postgres_steps_mark_themselves_and_replay_counts_their_later_writes(
    fake_pg: FakePG, monkeypatch: pytest.MonkeyPatch
) -> None:
    @contextlib.asynccontextmanager
    async def fence(*_: Any, **__: Any) -> AsyncIterator[Any]:
        yield lambda _uncertain: None

    monkeypatch.setattr(steps_pg.lease_writes, "fenced", fence)
    monkeypatch.setattr(
        mutations, "current_saga", lambda: ("00000000-0000-4000-8000-000000000009", "step")
    )
    fake_pg.on("UPDATE loom.knowledge_sources", "UPDATE 2")
    fake_pg.on("DELETE FROM loom.knowledge_source_push", "DELETE 1")
    fake_pg.on("UPDATE loom.knowledge_mirrors", "UPDATE 1")

    assert asyncio.run(steps_pg.retire_pg_sources_by_namespace(ORG, NS)) == 2
    assert asyncio.run(steps_pg.delete_pg_source_push_by_namespace(ORG, NS)) == 1
    assert asyncio.run(steps_pg.forget_pg_knowledge_mirrors_by_namespace(ORG, [NS])) == 1
    marks = [sql for _, sql, _ in fake_pg.calls if "erasure_ledger" in sql]
    assert len(marks) == 3

    fake_pg.calls.clear()
    steps = {"pg_knowledge_sources.retire", "pg_source_push.delete", "pg_knowledge_mirrors.forget"}
    asyncio.run(
        steps_pg.pg_written_after(ORG, "namespace", [NS], datetime(2026, 1, 1, tzinfo=UTC), steps)
    )
    (count,) = [sql for _, sql, _ in fake_pg.calls]
    # A source retired or a mirror forgotten since is no write a replay would undo.
    for table, at, changed in (
        ("loom.knowledge_sources", "updated_at", f" AND {steps_pg._UNRETIRED}"),
        ("loom.knowledge_source_push", "updated_at", ""),
        ("loom.knowledge_mirrors", "written_at", " AND NOT deleted"),
    ):
        where = f"WHERE org = $1 AND namespace = ANY($2::text[]) AND {at} > $3{changed})"
        assert f"FROM {table} t {where}" in count


def test_the_in_use_check_reads_the_three_tables_in_postgres(fake_pg: FakePG) -> None:
    ch = RecordingCH(strict=False)
    asyncio.run(namespace_census.in_use(ORG, NS, ["loom.knowledge_source_push", "loom.x"], ch=ch))
    (probe,) = [s.sql for s in ch.calls]
    assert "loom.x" in probe and not any(t in probe for t in TABLES)


def test_the_residue_counts_add_the_postgres_rows_to_the_frozen_ones(fake_pg: FakePG) -> None:
    fake_pg.on("count(*) FROM loom.knowledge_sources", 2)
    ch = RecordingCH().on("count() AS n", [{"n": 1}])
    assert asyncio.run(census.connected_source_residue(ORG, NS, "sub", "gdrive", ch=ch)) == 3
    assert asyncio.run(census.worker_source_residue(ORG, "sub", before=5, ch=ch)) == 3
    assert asyncio.run(census.worker_account_residue(ORG, ["c1"], ch=ch)) == 3
    (_, sql, args) = fake_pg.calls[1]
    assert "floor(extract(epoch FROM created_at)) < $3" in sql and args == (ORG, "sub", 5)


def test_the_listings_join_the_frozen_rows_to_the_postgres_ones(fake_pg: FakePG) -> None:
    """The copy kept each name's newest row alone, so the frozen ClickHouse rows may name
    an owner, a binding or an account Postgres no longer holds: each listing an owner's
    deletion or a restore's cleanup reads takes both stores' rows, each once."""
    row = {
        "org": ORG,
        "namespace": NS,
        "name": "docs",
        "source_id": ch_path.SOURCE.source_id,
        "source_kind": "gdrive",
        "owner_subject": "sub",
        "connection_id": "c1",
    }
    fake_pg.on("WHERE credential_mode = 'connected'", [row])
    fake_pg.on(
        "GROUP BY org, connection_id", [{"org": ORG, "connection_id": "c1", "unreadable": 1}]
    )
    fake_pg.on("SELECT DISTINCT org, owner_subject", [{"org": ORG, "owner_subject": "b"}])
    fake_pg.on("SELECT DISTINCT namespace", [{"namespace": NS}])
    ch = (
        RecordingCH()
        .on("connection_id FROM loom.knowledge_sources", [row, {**row, "name": "old"}])
        .on(
            "GROUP BY org, connection_id",
            [
                {"org": ORG, "connection_id": "c1", "unreadable": 1},
                {"org": ORG, "connection_id": "c2", "unreadable": 0},
            ],
        )
        .on("SELECT DISTINCT org, owner_subject", [{"org": ORG, "owner_subject": "a"}])
        .on("SELECT DISTINCT namespace", [{"namespace": "old"}, {"namespace": NS}])
    )

    history = asyncio.run(sources.connected_history(ch=ch))
    assert [s.name for s in history] == ["docs", "old"]
    # A row both stores hold counts in each.
    assert asyncio.run(sources.worker_restore_inventory(ch=ch)) == [(ORG, "c1", 2), (ORG, "c2", 0)]
    assert asyncio.run(sources.worker_history_owners(ch=ch)) == [(ORG, "a"), (ORG, "b")]
    assert asyncio.run(sources.worker_owner_namespaces(ORG, "sub", before=None, ch=ch)) == [
        "old",
        NS,
    ]
    assert asyncio.run(sources.connected_owner_namespaces(ORG, "sub", "gdrive", ch=ch)) == [
        "old",
        NS,
    ]


def test_an_owner_s_deletion_reaches_a_frozen_row_postgres_does_not_tie_to_them(
    fake_pg: FakePG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Postgres holds the owner's worker rows in one namespace, and ClickHouse a frozen row
    of theirs in another, an older binding the copy did not keep: both namespaces are
    deleted under their leases, so the residue, which counts the frozen rows, ends at 0
    and the deletion ends instead of asking for a retry it can never clear."""
    from server.knowledge.app import connected_accounts
    from server.knowledge.app import sources as source_ops

    fake_pg.on("SELECT DISTINCT namespace", [{"namespace": NS}])
    ch = RecordingCH()

    def frozen_left(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        erased = {s.params["ns"] for s in ch.calls if s.kind == "execute"}
        return [{"n": 0 if "old" in erased else 1}]

    (
        ch.on("SELECT DISTINCT namespace", [{"namespace": "old"}])
        .on("SELECT DISTINCT name", [{"name": "docs", "source_id": ch_path.SOURCE.source_id}])
        .on("count() AS n", frozen_left)
        .install(monkeypatch)
    )
    leased: list[str] = []
    queued: list[str] = []

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str) -> AsyncIterator[None]:
        leased.append(namespace)
        yield

    async def queue(src: Any) -> bool:
        queued.append(src.namespace)
        return True

    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "_queue_retirement", queue)

    asyncio.run(connected_accounts.erase_worker_sources(ORG, "sub", None))

    assert leased == queued == ["old", NS]
    assert [s.params["ns"] for s in ch.calls if s.kind == "execute"] == ["old", NS]
    assert [args[2] for _, sql, args in fake_pg.calls if sql.startswith("DELETE")] == ["old", NS]


def test_an_export_reads_the_registry_in_postgres(
    fake_pg: FakePG, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def tags(orgs: list[str]) -> list[str]:
        return [f"{ORG}/{NS}/source:docs"]

    async def to_register(orgs: list[str], keys: Any) -> list[dict[str, Any]]:
        return [{"org": ORG, "namespace": NS, "name": "docs", "kind": "gdrive", "keys": keys}]

    monkeypatch.setattr(pg_sources, "resynced_tags", tags)
    monkeypatch.setattr(pg_sources, "to_register", to_register)
    ch = RecordingCH(strict=False)

    found = asyncio.run(instance_export._left_behind(ch, [ORG], {ORG: [NS]}))

    assert found["knowledge_sources"] == [
        {
            "org": ORG,
            "namespace": NS,
            "name": "docs",
            "kind": "gdrive",
            "keys": [f"{ORG}/{NS}", f"{ORG}/"],
        }
    ]
    assert not any("knowledge_sources" in s.sql for s in ch.calls)
    (legs,) = [s for s in ch.calls if "documents_of_sources" in s.sql]
    assert "{resynced:Array(String)}" in legs.sql
    assert legs.params["resynced"] == [f"{ORG}/{NS}/source:docs"]


def test_the_reseal_writes_postgres_and_the_frozen_rows(
    fake_pg: FakePG, monkeypatch: pytest.MonkeyPatch
) -> None:
    reached: list[Any] = []

    async def column(table: str, keys: Any, col: str, purpose: str, *, dry_run: bool) -> Any:
        reached.append(("postgres", table, keys, col))
        return 2, ["acme/team/docs"]

    async def frozen(table: str, col: str, purpose: str, *, dry_run: bool, ch: Any) -> Any:
        reached.append(("clickhouse", table, col))
        return 1, ["acme/team/old"]

    monkeypatch.setattr(secrets, "_reseal_pg_column", column)
    monkeypatch.setattr(secrets, "_reseal_clickhouse", frozen)

    found = asyncio.run(
        secrets._reseal_registry(
            "loom.knowledge_sources",
            "secret_enc",
            "knowledge_sources.secret",
            dry_run=True,
            ch=None,
        )
    )

    assert found == (3, ["acme/team/docs"])
    assert reached == [
        ("postgres", "loom.knowledge_sources", ("org", "namespace", "name"), "secret_enc"),
        ("clickhouse", "loom.knowledge_sources", "secret_enc"),
    ]
