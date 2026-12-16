"""The worker-source step of a restore: a registration whose account is gone is removed
again, a deleted owner's Postgres worker rows are deleted again, an assignment is left
as restored, and a worker row nothing can verify refuses."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import NAMESPACE_URL, UUID, uuid5

import pytest

from server.auth import aliases, revocation, scim
from server.core import ch as ch_module
from server.core import pg
from server.core.errors import OverloadedError
from server.erasure.app import connected_accounts as erasure_accounts
from server.erasure.store import census
from server.knowledge.app import connected_accounts as accounts
from server.knowledge.app import mcp_worker_credentials, mirrors, worker_restore
from server.knowledge.app import sources as source_ops
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.sources import MIRRORED_ACCESS, KnowledgeSource
from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts
from server.knowledge.store import source_retirements
from server.knowledge.store import sources as source_store
from server.settings import settings
from tests.unit import clickhouse_local

if TYPE_CHECKING:
    from server.erasure.app.replay import Restored

pytestmark = pytest.mark.asyncio

ORG, TEAM = "tenant", "team"
GONE = "8f14e45f-ceea-467f-a0e6-2b1f3c9d0a11"
KEPT = "1c9d0a11-ceea-467f-a0e6-2b1f8f14e45f"
ZERO = "00000000-0000-0000-0000-000000000000"


def _registration(name: str, namespace: str = TEAM) -> KnowledgeSource:
    return KnowledgeSource(
        org=ORG,
        namespace=namespace,
        name=name,
        kind="mcp",
        source_id=str(uuid5(NAMESPACE_URL, name)),
        access=MIRRORED_ACCESS,
        credential_mode="worker",
        active=False,
    )


class _World:
    """Stand-ins for the registry statements, the account table, the lease and the
    retirement queue. `registry` maps an account to the registrations bound to it; an
    assignment is in no statement's answer, as the store leaves it out."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.registry = {GONE: [_registration("handbook")], KEPT: [_registration("wiki")]}
        self.accounts = {UUID(KEPT)}  # the account rows Postgres holds, active or revoked
        self.unverifiable = 0
        self.live_workers = 0
        self.stuck = False  # the delete leaves its rows
        self.held: tuple[str, str] | None = None
        self.calls: list[tuple[Any, ...]] = []
        self.lines: list[str] = []
        monkeypatch.setattr(ch_module, "get_client", lambda: self)
        monkeypatch.setattr(source_store, "worker_restore_inventory", self.inventory)
        monkeypatch.setattr(source_store, "worker_account_sources", self.sources)
        monkeypatch.setattr(source_store, "erase_worker_accounts", self.erase)
        monkeypatch.setattr(worker_accounts, "absent_accounts", self.absent)
        monkeypatch.setattr(erasure_accounts, "worker_account_residue", self.residue)
        monkeypatch.setattr(source_ops, "sources_lease", self.lease)
        monkeypatch.setattr(source_ops, "_queue_retirement", self.queue)

    async def query_one(self, sql: str, params: Any = None) -> dict[str, int]:
        assert "FROM loom.worker_status" in sql
        return {"n": self.live_workers}

    async def execute(self, *a: Any, **k: Any) -> None:
        raise AssertionError("a registry write outside the store's delete")

    insert = execute

    async def inventory(self, *, ch: Any) -> list[tuple[str, str, int]]:
        rows = [(ORG, connection, 0) for connection in sorted(self.registry)]
        return rows + ([(ORG, "", self.unverifiable)] if self.unverifiable else [])

    async def absent(self, org: str, connections: list[UUID]) -> list[str]:
        assert org == ORG
        return [str(c) for c in connections if c not in self.accounts]

    async def sources(self, org: str, connections: list[str], *, ch: Any) -> list[KnowledgeSource]:
        self.calls.append(("list", org, tuple(connections)))
        return [s for c in connections for s in self.registry.get(c, [])]

    @asynccontextmanager
    async def lease(self, org: str, namespace: str) -> AsyncIterator[None]:
        self.held = org, namespace
        try:
            yield
        finally:
            self.held = None

    async def queue(self, source: KnowledgeSource) -> bool:
        assert self.held == (source.org, source.namespace)
        self.calls.append(("queue", source.name))
        return True

    async def erase(self, org: str, namespace: str, connections: list[str], *, ch: Any) -> None:
        assert self.held == (org, namespace)
        self.calls.append(("delete", org, namespace, tuple(connections)))
        if not self.stuck:
            for connection in connections:
                self.registry.pop(connection, None)

    async def residue(self, org: str, connections: list[str], *, ch: Any) -> int:
        self.calls.append(("count", org, tuple(connections)))
        return sum(len(self.registry.get(c, [])) for c in connections)

    async def run(self, restored: Restored | None, *, apply: bool) -> None:
        await worker_restore.restore_all(restored, apply=apply, ch=self, say=self.lines.append)


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


async def test_a_clickhouse_restore_removes_only_the_registration_whose_account_is_gone(
    world: _World,
) -> None:
    """A step that removed by owner, or every worker row, would take the registration
    whose account Postgres still holds."""
    await world.run("clickhouse", apply=False)
    assert world.lines == [
        "worker sources whose owner's account is gone, to remove: 1 in 1 namespaces"
    ]
    assert world.calls == [("list", ORG, (GONE,))] and set(world.registry) == {GONE, KEPT}

    world.calls.clear()
    world.lines.clear()
    await world.run("clickhouse", apply=True)
    assert world.calls == [
        ("list", ORG, (GONE,)),
        ("queue", "handbook"),
        ("delete", ORG, TEAM, (GONE,)),
        ("count", ORG, (GONE,)),
    ]
    assert set(world.registry) == {KEPT}
    assert world.lines == [
        f"worker sources removed: 1 in org {ORG}, namespace {TEAM}",
        "worker sources whose owner's account is gone, removed: 1 in 1 namespaces",
    ]
    # No line names an owner, a source or a connection.
    assert not any(word in " ".join(world.lines) for word in ("handbook", GONE))

    world.calls.clear()
    world.lines.clear()
    await world.run("clickhouse", apply=True)
    assert world.calls == [] and world.lines[-1].endswith("removed: 0 in 0 namespaces")


async def test_a_row_left_after_the_delete_fails_as_retryable_and_a_second_run_completes(
    world: _World,
) -> None:
    world.stuck = True
    with pytest.raises(OverloadedError, match="worker-source cleanup is incomplete; retry"):
        await world.run("clickhouse", apply=True)
    assert set(world.registry) == {GONE, KEPT}

    world.stuck = False
    await world.run("clickhouse", apply=True)
    assert set(world.registry) == {KEPT}


async def test_a_registration_whose_account_exists_is_kept(world: _World) -> None:
    """Postgres answers a revoked account as it answers an active one: the row exists."""
    world.accounts.add(UUID(GONE))
    await world.run("clickhouse", apply=True)
    assert world.calls == [] and set(world.registry) == {GONE, KEPT}
    assert world.lines == [
        "worker sources whose owner's account is gone, removed: 0 in 0 namespaces"
    ]


async def test_a_worker_row_no_account_can_vouch_for_refuses_before_any_write(
    world: _World,
) -> None:
    world.unverifiable = 3
    with pytest.raises(
        RestoreRefused, match="3 source worker rows name no owner or no worker account"
    ):
        await worker_restore.check("clickhouse", world)
    with pytest.raises(RestoreRefused, match="3 source worker rows"):
        await world.run("clickhouse", apply=True)
    assert world.calls == []


@pytest.mark.parametrize("apply", [False, True])
@pytest.mark.parametrize("authority", [False, True])
async def test_without_a_second_store_a_registration_refuses_and_assignments_pass(
    world: _World, monkeypatch: pytest.MonkeyPatch, apply: bool, authority: bool
) -> None:
    """Nothing in a cleanup with one store says whether a registration's owner was
    deleted; an assignment names no owner and is in no statement's answer."""
    monkeypatch.setattr(pg, "enabled", lambda: authority)
    with pytest.raises(RestoreRefused, match="name an owner") as refused:
        await world.run(None, apply=apply)
    assert ("loom reconcile" in str(refused.value)) is authority
    assert world.calls == [] and set(world.registry) == {GONE, KEPT}

    world.registry.clear()  # assignments only
    await world.run(None, apply=apply)
    assert world.calls == [] and world.lines == []


@pytest.mark.parametrize("restored", ["clickhouse", "postgres", None])
async def test_a_recent_worker_pass_refuses_the_step(
    world: _World, restored: Restored | None
) -> None:
    """The step takes no live override: the reconcile's `--allow-live` skips only its own
    check."""
    world.live_workers = 1
    with pytest.raises(RestoreRefused, match="a worker reported a recent pass"):
        await world.run(restored, apply=True)
    assert world.calls == [] and world.lines == []


async def test_another_client_than_the_configured_one_refuses(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ch_module, "get_client", lambda: object())
    with pytest.raises(RestoreRefused, match="worker_restore_target_mismatch"):
        await world.run("clickhouse", apply=True)


class _Directory:
    """Stand-ins for the restored Postgres worker rows, the directory's deleted users,
    the verified spellings and the revocations."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.identities = [
            (ORG, "outright"),
            (ORG, "cutoff"),
            (ORG, "spelled"),
            (ORG, "deactivated"),
            (ORG, "unrevoked"),
        ]
        self.spellings = {"spelled": ["spelled", "spelled@example.test"]}
        self.deleted = {"outright", "cutoff", "spelled@example.test", "unrevoked"}
        self.cutoffs: dict[str, int | None] = {
            "outright": None,
            "cutoff": 700,
            "spelled@example.test": None,
            "deactivated": None,
        }
        self.erased: list[tuple[str, str, int | None]] = []
        self.sources_erased: list[tuple[str, str, int | None]] = []
        monkeypatch.setattr(worker_accounts, "owner_identities", self.owners)
        monkeypatch.setattr(worker_accounts, "erase_subject", self.erase)
        monkeypatch.setattr(accounts, "_erase_worker_sources", self.erase_sources)
        monkeypatch.setattr(aliases, "verified_spellings", self.verified)
        monkeypatch.setattr(scim, "deleted_subjects", self.named)
        monkeypatch.setattr(revocation, "cutoffs", self.revoked)
        monkeypatch.setattr(mcp_worker_credentials, "revoke_for_owner", self.forbidden)

    async def owners(self) -> list[tuple[str, str]]:
        return self.identities

    async def verified(self, org: str, subject: str) -> list[str]:
        assert org == ORG
        return self.spellings.get(subject, [subject])

    async def named(self, subjects: list[str]) -> set[str]:
        return self.deleted.intersection(subjects)

    async def revoked(self, spellings: list[str]) -> dict[str, int | None]:
        return {s: self.cutoffs[s] for s in spellings if s in self.cutoffs}

    async def erase(self, org: str, subject: str, *, before: int | None = None) -> int:
        self.erased.append((org, subject, before))
        return 4

    async def erase_sources(self, org: str, subject: str, before: int | None) -> None:
        self.sources_erased.append((org, subject, before))

    async def forbidden(self, *a: Any, **k: Any) -> Any:
        raise AssertionError("a replay asked a worker to delete a token")


async def test_a_postgres_restore_deletes_again_the_rows_of_deleted_revoked_owners(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """By the cutoff rule of the deletion: outright gives no bound, a cutoff its time. An
    owner the directory only deactivated and one with no revocation keep every row, and
    an owner reached through a verified spelling is found."""
    directory = _Directory(monkeypatch)
    await world.run("postgres", apply=False)
    assert world.lines == ["worker rows of deleted owners, to delete again: 3 owners"]
    assert directory.erased == directory.sources_erased == []

    world.lines.clear()
    await world.run("postgres", apply=True)
    assert directory.erased == [
        (ORG, "outright", None),
        (ORG, "cutoff", 700),
        (ORG, "spelled", None),
    ]
    assert world.lines == ["worker rows of deleted owners, deleted again: 12 of 3 owners"]
    # The registry is a Postgres table, so the owners' worker sources came back too.
    assert directory.sources_erased == directory.erased


async def test_more_owners_than_the_scan_bound_refuse_a_postgres_restore(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def past_the_bound() -> list[tuple[str, str]]:
        raise worker_accounts.OwnerBound("source_worker_owner_bound")

    monkeypatch.setattr(worker_accounts, "owner_identities", past_the_bound)
    with pytest.raises(RestoreRefused, match="LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT"):
        await worker_restore.check("postgres", world)


# name, kind, source_kind, credential_mode, owner_subject, connection_id
_REGISTRY = [
    ("assigned", "", "mcp", "worker", "", "host-ref-1"),
    ("assigned-retired", "", "mcp", "worker", "", ""),
    ("registered", "", "mcp", "worker", "owner-a", GONE),
    ("registered", "", "mcp", "worker", "owner-a", GONE),  # a second raw version
    ("second", "", "mcp", "worker", "owner-a", KEPT),
    ("one-marker-with-owner", "mcp", "folder", "connected", "owner-a", "abcd/0123"),
    ("one-marker-no-owner", "mcp", "folder", "shared", "", ""),
    ("zero-account", "", "mcp", "worker", "owner-b", ZERO),
    ("native", "", "folder", "connected", "owner-a", "abcd/0456"),
    ("upper-case", "", "mcp", "worker", "owner-c", "2B1F3C9D-CEEA-467F-A0E6-8F14E45F0A11"),
    ("dashless", "", "mcp", "worker", "owner-c", "3c9d0a112b1f467fa0e6ceea8f14e45f"),
]


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_statements_classify_and_remove_real_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On the production tables: the inventory leaves the assignments and the native row
    out and marks every connection id but a canonical UUID; the listing and the delete,
    given one account, touch that registration's rows only; and the listed registration
    is queued for retirement under its namespace's mirror."""
    ch: Any = clickhouse_local.KeptCH(
        tmp_path,
        clickhouse_local.ddl("knowledge_sources"),
        clickhouse_local.ddl("code_index_state"),
    )
    for n, (name, kind, source_kind, mode, owner, connection) in enumerate(_REGISTRY):
        # One insert a row: two versions of one key in one block would collapse.
        await ch.insert(
            "loom.knowledge_sources",
            [
                {
                    "org": ORG,
                    "namespace": TEAM,
                    "name": name,
                    "source_id": str(uuid5(NAMESPACE_URL, name)),
                    "kind": kind,
                    "source_kind": source_kind,
                    "credential_mode": mode,
                    "owner_subject": owner,
                    "connection_id": connection,
                    "version": n + 1,
                }
            ],
        )

    async def names() -> list[str]:
        rows = await ch.query_all("SELECT name FROM loom.knowledge_sources ORDER BY version")
        return [row["name"] for row in rows]

    inventory = await source_store.worker_restore_inventory(ch=ch)
    assert {(connection, bool(bad)) for _, connection, bad in inventory} == {
        (GONE, False),
        (KEPT, False),
        ("", True),
        (ZERO, True),
        ("abcd/0123", True),
        ("2B1F3C9D-CEEA-467F-A0E6-8F14E45F0A11", True),
        ("3c9d0a112b1f467fa0e6ceea8f14e45f", True),
    }
    assert {org for org, _, _ in inventory} == {ORG}

    listed = await source_store.worker_account_sources(ORG, [GONE], ch=ch)
    assert [(s.namespace, s.name) for s in listed] == [(TEAM, "registered")]
    # Both raw versions, or one once a merge replaced the older.
    assert await census.worker_account_residue(ORG, [GONE], ch=ch) in (1, 2)

    # The queue itself, as the step calls it: a listed registration names no owner and
    # no worker subject, so its entry is filed under the mirror and reads back as the
    # retirement worker reads it. A namespace with no mirror holds no copy to queue.
    mirror = "acl-" + "0a" * 12

    async def live_mirror(org: str, namespace: str) -> str:
        return mirror if (org, namespace) == (ORG, TEAM) else ""

    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    monkeypatch.setattr(mirrors, "live_mirror", live_mirror)
    assert not await source_ops._queue_retirement(_registration("elsewhere", "no-mirror"))
    assert await source_ops._queue_retirement(listed[0])
    (queued,) = await ch.query_all("SELECT * FROM loom.code_index_state")
    assert queued["state_value"] == "pending"
    entry = source_retirements.from_row(queued)
    assert (entry.org, entry.namespace, entry.name, entry.home) == (ORG, TEAM, "registered", mirror)
    assert (entry.source_id, entry.kind) == (str(uuid5(NAMESPACE_URL, "registered")), "mcp")
    assert entry.reason == source_retirements.REMOVED and not entry.assigned
    assert await source_retirements.pending(entry, ch=ch)

    before = await names()
    await source_store.erase_worker_accounts("another-org", TEAM, [GONE], ch=ch)
    await source_store.erase_worker_accounts(ORG, "another-namespace", [GONE], ch=ch)
    assert await names() == before
    await source_store.erase_worker_accounts(ORG, TEAM, [GONE], ch=ch)
    assert await names() == [name for name in before if name != "registered"]
    assert await census.worker_account_residue(ORG, [GONE], ch=ch) == 0


async def test_the_scan_bound_refuses_the_inventory_rather_than_truncating(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.unit.ch_fake import RecordingCH

    monkeypatch.setattr(settings, "knowledge_connected_registry_scan_limit", 1)
    rows = [{"org": ORG, "connection_id": c, "unreadable": 0} for c in (GONE, KEPT)]
    ch = RecordingCH().on("GROUP BY org, connection_id", rows)
    with pytest.raises(RestoreRefused, match="LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT"):
        await source_store.worker_restore_inventory(ch=ch)
    assert ch.calls[0].params == {"limit": 2}
