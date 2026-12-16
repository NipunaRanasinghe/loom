"""Exercise worker source history on ClickHouse without a live worker or credentials."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from server.core.ch import CHClient, get_client, set_query_tag
from server.core.errors import OverloadedError
from server.erasure.app.connected_accounts import require_sources_erased
from server.erasure.store import census
from server.knowledge.app import connected_accounts
from server.knowledge.app import sources as sources_app
from server.knowledge.app.connected_accounts import account_lease
from server.knowledge.app.sources import sources_lease
from server.knowledge.domain.sources import mirror_synced, retired, served
from server.knowledge.store import source_access, sources
from tests.integration._resources import remove_worker_sources, unique_org, worker_history_orgs

pytestmark = pytest.mark.usefixtures("ch_target_required")
NAMESPACE = "selected"
OWNER = "fixture-owner"
RAW_CONFIG = ' {"unknown": '
RAW_ITEMS = '[{"selected": 1}, '
RAW_OPTIONS = '{"addresses": ["https://docs.example.test/"]'


@dataclass
class Registry:
    ch: CHClient
    org: str
    owned: list[tuple[str, str, str, str]] = field(default_factory=list)

    @asynccontextmanager
    async def locked(self, kind: str, namespace: str = NAMESPACE) -> AsyncIterator[None]:
        async with account_lease(self.org, OWNER, kind, ch=self.ch):
            async with sources_lease(self.org, namespace, ch=self.ch):
                yield

    async def seed(
        self,
        name: str,
        *,
        worker: bool,
        namespace: str = NAMESPACE,
        connection_id: str | None = None,
        legacy_only: bool = False,
        active: bool = False,
        shared: bool = False,
        sealed: bool = False,
        crawl: bool = False,
        owner: str = OWNER,
        created_at: datetime | None = None,
    ) -> tuple[str, str, str]:
        source_id = str(uuid4())
        connection = UUID(connection_id) if connection_id else uuid4()
        kind = f"mcp:{connection.hex}" if worker else "notion"
        self.owned.append((namespace, name, source_id, kind))
        mode = "worker" if worker and not legacy_only else "connected"
        row = {
            "org": self.org,
            "namespace": namespace,
            "name": name,
            "source_id": source_id,
            "kind": "mcp" if legacy_only else "",
            "source_kind": "mcp" if worker and not legacy_only else "notion",
            "credential_mode": "shared" if shared else mode,
            "owner_subject": owner,
            "connection_id": str(connection) if worker else f"{connection.hex}/0{uuid4().hex[1:]}",
            "access": "mirrored",
            "config_json": RAW_CONFIG if worker else "{}",
            "items_json": RAW_ITEMS if worker else "[]",
            "created_by": OWNER,
            "active": active,
            "pending_delete": False,
        }
        if created_at is not None:
            row["created_at"] = created_at
        if sealed:
            row |= {"credential_enc": "sealed-credential", "secret_enc": "sealed-secret"}
        if crawl:
            row |= {
                "credential_mode": "crawl",
                "options_json": RAW_OPTIONS,
                "approval_enc": "sealed-approval",
                "registrant_subject": OWNER,
            }
        async with self.locked(kind, namespace):
            await self.ch.insert("loom.knowledge_sources", [row])
        return source_id, kind, row["connection_id"]

    async def raw(self, name: str, namespace: str = NAMESPACE) -> dict[str, Any] | None:
        return await self.ch.query_one(
            "SELECT * FROM loom.knowledge_sources FINAL WHERE org = {org:String} "
            "AND namespace = {namespace:String} AND name = {name:String} LIMIT 1",
            params={"org": self.org, "namespace": namespace, "name": name},
        )

    async def cleanup(self) -> None:
        failures: list[Exception] = []
        for namespace, name, source_id, kind in self.owned:
            try:
                async with self.locked(kind, namespace):
                    await self.ch.execute(
                        "DELETE FROM loom.knowledge_sources WHERE org = {org:String} "
                        "AND namespace = {namespace:String} AND name = {name:String} "
                        "AND source_id = {source_id:UUID}",
                        params={
                            "org": self.org,
                            "namespace": namespace,
                            "name": name,
                            "source_id": source_id,
                        },
                        settings={"lightweight_deletes_sync": 2},
                    )
            except Exception as error:  # noqa: BLE001 — attempt cleanup for every owned identity
                failures.append(error)
        if failures:
            raise ExceptionGroup("Worker history fixture cleanup failed", failures)


@pytest.fixture
async def registry() -> AsyncIterator[Registry]:
    # The shared client, which the app paths under test (namespace retirement) use.
    ch = get_client()
    await ch.connect()
    state = Registry(ch, unique_org("mcp-worker-source-history"))
    try:
        yield state
    finally:
        try:
            set_query_tag("test.mcp-worker-source-history.cleanup")
            await state.cleanup()
        finally:
            await ch.disconnect()


def _unchanged(before: dict[str, Any], after: dict[str, Any], *changed: str) -> bool:
    """Every column but the named ones and the write's own version and time is kept."""
    skip = {*changed, "version", "updated_at"}
    return {k: v for k, v in after.items() if k not in skip} == {
        k: v for k, v in before.items() if k not in skip
    }


@pytest.mark.parametrize("crawl", [False, True])
async def test_namespace_retirement_clears_only_what_a_retired_worker_row_drops(
    registry: Registry, crawl: bool
) -> None:
    set_query_tag("test.mcp-worker-source-history.retire")
    namespace = "retiring-crawl" if crawl else "retiring"
    await registry.seed(
        "target", worker=True, namespace=namespace, active=True, sealed=True, crawl=crawl
    )

    before = await registry.raw("target", namespace)
    async with sources_lease(registry.org, namespace, ch=registry.ch):
        assert await sources_app.deactivate_namespace_sources(registry.org, namespace) == ["target"]
    raw = await registry.raw("target", namespace)
    assert before is not None and raw is not None
    assert not raw["active"] and not raw["credential_enc"] and not raw["secret_enc"]
    cleared = ["active", "credential_enc", "secret_enc"]
    if crawl:
        # A crawl row's selected addresses, approval and registrant go too.
        assert (raw["options_json"], raw["approval_enc"], raw["registrant_subject"]) == (
            "{}",
            "",
            "",
        )
        cleared += ["options_json", "approval_enc", "registrant_subject"]
    assert _unchanged(before, raw, *cleared)


async def test_the_native_connected_inventory_leaves_out_a_legacy_marked_worker_row(
    registry: Registry,
) -> None:
    set_query_tag("test.mcp-worker-source-history.inventory")
    # A connected row whose only worker marker is the legacy kind column.
    await registry.seed("legacy-worker", worker=True, legacy_only=True)
    await registry.seed("native-neighbor", worker=False)
    found = await sources.connected_sources(registry.org, OWNER, ch=registry.ch)
    assert [source.name for source in found] == ["native-neighbor"]


async def test_worker_source_payload_survives_native_owner_erasure(registry: Registry) -> None:
    set_query_tag("test.mcp-worker-source-history")
    source_id, slot, _ = await registry.seed("target", worker=True)
    await registry.seed("native-neighbor", worker=False)

    async with registry.locked(slot):
        source = await sources.latest_source(registry.org, NAMESPACE, "target", ch=registry.ch)
        assert source is not None and source.source_id == source_id
        assert not served(source) and not mirror_synced(source)
        before = await registry.raw("target")
        await sources.insert_source(source, ch=registry.ch)
        raw = await registry.raw("target")
        assert before is not None and raw is not None
        assert (raw["config_json"], raw["items_json"]) == (RAW_CONFIG, RAW_ITEMS)
        assert not raw["credential_enc"] and not raw["secret_enc"] and not raw["active"]
        assert _unchanged(before, raw)

    native = (registry.org, NAMESPACE, OWNER, "notion")
    # The real driver answers the UUID column with uuid.UUID; restore needs strings.
    [history] = await sources.connected_history(
        owner=(registry.org, OWNER, "notion"), ch=registry.ch
    )
    assert isinstance(history.source_id, str)
    async with registry.locked("notion"):
        with pytest.raises(OverloadedError, match="cleanup is incomplete"):
            await require_sources_erased(*native, ch=registry.ch)
        await sources.erase_connected_owner(*native, ch=registry.ch)
        await require_sources_erased(*native, ch=registry.ch)
    assert await registry.raw("native-neighbor") is None
    assert await registry.raw("target") == raw


async def test_native_owner_erasure_leaves_damaged_worker_history(registry: Registry) -> None:
    set_query_tag("test.mcp-worker-source-history.damaged")
    _, _, connection = await registry.seed("clean", worker=True)
    clean = await registry.raw("clean")
    damaged = "damaged-only"
    await registry.seed(
        "legacy-marker",
        worker=True,
        namespace=damaged,
        connection_id=connection,
        legacy_only=True,
    )
    before = await registry.raw("legacy-marker", damaged)
    assert before is not None
    async with registry.locked("notion", damaged):
        native = (registry.org, damaged, OWNER, "notion")
        assert (
            await sources.connected_owner_namespaces(registry.org, OWNER, "notion", ch=registry.ch)
            == []
        )
        await sources.erase_connected_owner(*native, ch=registry.ch)
        await require_sources_erased(*native, ch=registry.ch)
    assert await registry.raw("legacy-marker", damaged) == before
    assert await registry.raw("clean") == clean


async def test_native_mirror_inventory_excludes_legacy_worker_history(registry: Registry) -> None:
    set_query_tag("test.mcp-worker-source-history.native-mirrors")
    await registry.seed("damaged", worker=True, legacy_only=True, active=True, shared=True)
    native_id, _, _ = await registry.seed("native", worker=False, active=True, shared=True)
    assert await source_access.active_sources(registry.org, [NAMESPACE], ch=registry.ch) == [
        {
            "namespace": NAMESPACE,
            "name": "native",
            "credential_mode": "shared",
            "source_id": native_id,
            "owner_subject": OWNER,
        }
    ]


async def test_worker_history_is_found_by_owner_in_any_namespace(registry: Registry) -> None:
    set_query_tag("test.mcp-worker-source-history.owners")
    await registry.seed("elsewhere", worker=True, namespace="other-namespace")
    await registry.seed("ownerless", worker=True, owner="")
    await registry.seed("native", worker=False, owner="native-owner")
    org = registry.org
    assert await sources.worker_history_owners(org=org, ch=registry.ch) == [(org, OWNER)]


async def test_the_suite_removes_every_worker_marked_row_of_an_org_and_no_native_one(
    registry: Registry, ch_client: Any
) -> None:
    """What `worker_source_org` runs when a test ends. A delete that missed a marker, a
    namespace or an ownerless row would leave history that `loom reconcile` refuses;
    one that took the native row would delete what the test did not write for a worker."""
    set_query_tag("test.mcp-worker-source-history.suite-removal")
    await registry.seed("worker", worker=True)
    await registry.seed("legacy", worker=True, legacy_only=True, namespace="other-namespace")
    await registry.seed("ownerless", worker=True, owner="")
    await registry.seed("native", worker=False)
    org = registry.org
    assert worker_history_orgs(ch_client, [org]) == {org: 3}
    assert org in worker_history_orgs(ch_client)

    remove_worker_sources(ch_client, [org])
    assert worker_history_orgs(ch_client, [org]) == {}
    assert org not in worker_history_orgs(ch_client)
    assert await registry.raw("worker") is None
    assert await registry.raw("native") is not None


async def test_owner_erasure_deletes_every_worker_row_of_the_owner(registry: Registry) -> None:
    set_query_tag("test.mcp-worker-source-history.owner-erasure")
    await registry.seed("active", worker=True, active=True, sealed=True)
    await registry.seed("retired", worker=True, namespace="other-namespace")
    await registry.seed("legacy", worker=True, namespace="legacy-space", legacy_only=True)
    await registry.seed("someone-else", worker=True, owner="someone-else")
    await registry.seed("native", worker=False)
    # An inactive version written over an active one: both raw versions must go.
    async with sources_lease(registry.org, NAMESPACE, ch=registry.ch):
        current = await sources.latest_source(registry.org, NAMESPACE, "active", ch=registry.ch)
        assert current is not None
        await sources.insert_source(retired(current, False), ch=registry.ch)
    native = await registry.raw("native")
    org = registry.org
    assert await sources.worker_owner_namespaces(org, OWNER, before=None, ch=registry.ch) == [
        "legacy-space",
        "other-namespace",
        NAMESPACE,
    ]

    await connected_accounts.erase_worker_sources(org, OWNER, None)
    assert await census.worker_source_residue(org, OWNER, before=None, ch=registry.ch) == 0
    for name, namespace in (
        ("active", NAMESPACE),
        ("retired", "other-namespace"),
        ("legacy", "legacy-space"),
    ):
        assert await registry.raw(name, namespace) is None
    assert await registry.raw("someone-else") is not None
    assert await registry.raw("native") == native


async def test_owner_erasure_keeps_a_worker_source_registered_since_the_cutoff(
    registry: Registry,
) -> None:
    set_query_tag("test.mcp-worker-source-history.cutoff")
    cutoff = datetime(2026, 6, 1, tzinfo=UTC)
    await registry.seed("before", worker=True, created_at=datetime(2026, 5, 31, tzinfo=UTC))
    await registry.seed("since", worker=True, created_at=cutoff)
    before = int(cutoff.timestamp())
    org = registry.org
    assert await census.worker_source_residue(org, OWNER, before=before, ch=registry.ch) == 1

    await connected_accounts.erase_worker_sources(org, OWNER, before)
    assert await registry.raw("before") is None
    assert await registry.raw("since") is not None
    assert await census.worker_source_residue(org, OWNER, before=None, ch=registry.ch) == 1
