"""Canonical-owner persistence, cleanup, own-list and configured lifecycle bounds."""

from __future__ import annotations

import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import account_lifecycle
from server.auth.context import current_auth_var
from server.core.errors import BackendUnavailableError, ValidationError
from server.core.secrets_at_rest import unseal
from server.erasure.store import census
from server.knowledge.api.models_connections import ConnectionListInput
from server.knowledge.app import connected_accounts as accounts
from server.knowledge.app.connections import handle_connection_list
from server.knowledge.domain.connected_accounts import CREDENTIAL_PURPOSE, ConnectedAccount
from server.knowledge.store import connected_accounts as store
from tests.unit.test_connected_account_callbacks import (
    _auth,
    _World,
)
from tests.unit.test_connected_account_callbacks import (
    world as world,
)


@pytest.fixture(autouse=True)
def _no_worker_account(monkeypatch: pytest.MonkeyPatch) -> None:
    """The account store an owner erasure asks the workers about holds no row."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def none(*args: object, **kwargs: object) -> list[Any]:
        return []

    monkeypatch.setattr(worker_accounts, "accounts_of_owner", none)


@pytest.fixture(autouse=True)
def _no_worker_source_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests cover the Postgres worker rows; the erasure of the worker rows in the
    source registry is covered in test_connected_account_cleanup."""

    async def owners(*args: object, **kwargs: object) -> list[tuple[str, str]]:
        return []

    async def no_rows(*args: object, **kwargs: object) -> None:
        return None

    monkeypatch.setattr(accounts.source_store, "worker_history_owners", owners)
    monkeypatch.setattr(accounts, "erase_worker_sources", no_rows)


class _Rows:
    def __init__(self) -> None:
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []
        self.queries: list[tuple[str, dict[str, Any]]] = []
        self.rows: list[dict[str, Any]] = []

    async def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        self.inserted.append((table, rows))

    async def execute(self, sql: str, *, params: dict[str, Any], **_kw: Any) -> None:
        self.queries.append((sql, params))

    async def query_all(self, sql: str, *, params: dict[str, Any]) -> list[dict[str, Any]]:
        self.queries.append((sql, params))
        return self.rows

    async def query_one(self, sql: str, *, params: dict[str, Any]) -> dict[str, int]:
        self.queries.append((sql, params))
        return {"n": 0}


async def test_connected_account_row_builder_preserves_every_field_and_monotonic_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _Rows()
    account = ConnectedAccount(
        "team",
        "canonical",
        "gdrive",
        "connection",
        account_id="provider-id",
        workspace_id="workspace",
        account_email_enc="sealed-email",
        credential_enc="sealed-refresh",
        scopes=("read",),
        active=True,
        refresh_id="reserved",
        version=40,
    )

    async def version(ch: Any, table: str, key: dict[str, str]) -> int:
        assert ch is rows and table == "loom.connected_accounts"
        assert key == {"org": "team", "subject": "canonical", "kind": "gdrive"}
        return 41

    monkeypatch.setattr(store, "next_version", version)
    await store.put(account, ch=rows)
    expected = asdict(account)
    expected.update(scopes=["read"], version=41)
    assert rows.inserted == [("loom.connected_accounts", [expected])]


async def test_canonical_owner_cleanup_step_matches_exact_store_and_census_axes() -> None:
    rows = _Rows()
    assert census.CANONICAL_OWNER_TABLES == {"loom.connected_accounts": "connected_accounts.erase"}
    await store.erase("team", ["canonical"], kind="gdrive", ch=rows)
    sql, params = rows.queries.pop()
    assert sql == (
        "DELETE FROM loom.connected_accounts WHERE org = {org:String} "
        "AND subject IN {subjects:Array(String)} AND kind = {kind:String}"
    )
    assert params == {"org": "team", "subjects": ["canonical"], "kind": "gdrive"}
    assert await census.connected_account_residue("team", "canonical", "gdrive", ch=rows) == 0
    sql, params = rows.queries.pop()
    assert "org = {org:String}" in sql and "subject = {subject:String}" in sql
    assert "kind = {kind:String}" in sql and "FINAL" not in sql
    assert params == {"org": "team", "subject": "canonical", "kind": "gdrive"}


def test_source_worker_owner_tables_are_classified_with_their_owner_deletion() -> None:
    from server.erasure.store import steps_pg
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    owned = set(worker_accounts.SUBJECT_TABLES)
    # Counted in the namespace scope only: a user scope's `user_id` never names an owner.
    assert {"pg:" + t for t in owned} <= steps_pg.PG_NAMESPACE_ONLY
    assert not steps_pg.PG_NAMESPACE_ONLY & set(steps_pg.pg_census("user_id"))


@pytest.mark.parametrize("erase_owner", [True, False])
async def test_owner_deletion_erases_the_subjects_source_worker_rows(
    monkeypatch: pytest.MonkeyPatch, erase_owner: bool
) -> None:
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    looked: list[tuple[list[str], str | None]] = []
    erased: list[tuple[str, str]] = []

    async def owned(subjects: list[str], *, org: str | None = None) -> list[ConnectedAccount]:
        return []

    async def owners(subjects: list[str], *, org: str | None = None) -> list[tuple[str, str]]:
        looked.append((subjects, org))
        return [("team", "person"), ("other", "person")]

    async def owner_identities(*, org: str | None = None) -> list[tuple[str, str]]:
        return []

    async def verified_spellings(org: str, subject: str) -> list[str]:
        return [subject]

    async def outright(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return dict.fromkeys(spellings)

    async def erase_subject(org: str, subject: str, *, before: int | None = None) -> int:
        assert before is None
        erased.append((org, subject))
        return 1

    monkeypatch.setattr(store, "owned", owned)
    monkeypatch.setattr(store, "owner_identities", owner_identities)
    monkeypatch.setattr(worker_accounts, "owners", owners)
    monkeypatch.setattr(worker_accounts, "owner_identities", owner_identities)
    monkeypatch.setattr(accounts.aliases, "verified_spellings", verified_spellings)
    monkeypatch.setattr(accounts.revocation, "cutoffs", outright)
    monkeypatch.setattr(worker_accounts, "erase_subject", erase_subject)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: True)
    await accounts.stop_subjects(
        ["person", "person@example.com"], erase_owner=erase_owner, respect_cutoff=True
    )
    if erase_owner:
        assert looked == [(["person", "person@example.com"], None)]
        assert erased == [("other", "person"), ("team", "person")]
    else:
        assert looked == [] and erased == []


async def test_a_failed_worker_erasure_still_stops_and_revokes_every_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    account = ConnectedAccount(org="team", subject="person", kind="gdrive", connection_id="c")
    done: list[str] = []

    async def owned(subjects: list[str], *, org: str | None = None) -> list[ConnectedAccount]:
        return [account]

    async def get(*args: object) -> ConnectedAccount:
        return account

    @asynccontextmanager
    async def account_lease(*args: object) -> AsyncIterator[None]:
        yield

    async def stop_locked(current: ConnectedAccount) -> ConnectedAccount:
        done.append("stopped")
        return current

    async def erase_locked(current: ConnectedAccount, *, keep_marker: bool) -> None:
        done.append("erased")

    async def revoke(current: ConnectedAccount, **kwargs: object) -> None:
        done.append("revoked")

    async def no_owners(*args: object, **kwargs: object) -> list[tuple[str, str]]:
        return []

    async def erase_subject(org: str, subject: str, *, before: int | None = None) -> int:
        raise RuntimeError("postgres unavailable")

    monkeypatch.setattr(store, "owned", owned)
    monkeypatch.setattr(store, "owner_identities", no_owners)
    monkeypatch.setattr(store, "get", get)
    monkeypatch.setattr(accounts, "account_lease", account_lease)
    monkeypatch.setattr(accounts, "_stop_locked", stop_locked)
    monkeypatch.setattr(accounts, "_erase_locked", erase_locked)
    monkeypatch.setattr(accounts, "_revoke", revoke)
    monkeypatch.setattr(accounts, "unseal", lambda *args, **kwargs: "credential")

    async def verified_spellings(org: str, subject: str) -> list[str]:
        return [subject]

    async def outright(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return dict.fromkeys(spellings)

    monkeypatch.setattr(worker_accounts, "owners", no_owners)
    monkeypatch.setattr(worker_accounts, "owner_identities", no_owners)
    monkeypatch.setattr(accounts.aliases, "verified_spellings", verified_spellings)
    monkeypatch.setattr(accounts.revocation, "cutoffs", outright)
    monkeypatch.setattr(worker_accounts, "erase_subject", erase_subject)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: True)
    with pytest.raises(RuntimeError, match="postgres unavailable"):
        await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)
    # Every account is stopped and revoked first, and the native erasure still runs after
    # the worker rows' failure, which is the error raised.
    assert done == ["stopped", "revoked", "erased"]


@pytest.mark.parametrize(
    ("cutoffs", "before"),
    [
        ({}, "kept"),
        ({"person": 100, "person@example.com": 300}, 300),
        ({"person": None}, None),
        ({"person": None, "person@example.com": 300}, None),
    ],
)
async def test_owner_deletion_keeps_worker_rows_written_after_the_cutoff(
    monkeypatch: pytest.MonkeyPatch, cutoffs: dict[str, int | None], before: object
) -> None:
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    erased: list[tuple[str, int | None]] = []

    async def nothing(*args: object, **kwargs: object) -> list:
        return []

    async def owners(subjects: list[str], *, org: str | None = None) -> list[tuple[str, str]]:
        return [("team", "person")]

    async def owner_identities(*, org: str | None = None) -> list[tuple[str, str]]:
        return [("team", "person"), ("team", "handle"), ("other", "stranger")]

    async def verified_spellings(org: str, subject: str) -> list[str]:
        # The handle is tied to a deleted spelling in its own org; the stranger is not.
        return [subject] if subject == "stranger" else [subject, "person@example.com"]

    async def read_cutoffs(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return cutoffs

    async def erase_subject(org: str, subject: str, *, before: int | None = None) -> int:
        erased.append((subject, before))
        return 1

    monkeypatch.setattr(store, "owned", nothing)
    monkeypatch.setattr(store, "owner_identities", nothing)
    monkeypatch.setattr(worker_accounts, "owners", owners)
    monkeypatch.setattr(worker_accounts, "owner_identities", owner_identities)
    monkeypatch.setattr(accounts.aliases, "verified_spellings", verified_spellings)
    monkeypatch.setattr(accounts.revocation, "cutoffs", read_cutoffs)
    monkeypatch.setattr(worker_accounts, "erase_subject", erase_subject)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: True)
    await accounts.stop_subjects(
        ["person", "person@example.com"], erase_owner=True, respect_cutoff=True
    )
    assert erased == ([] if before == "kept" else [("handle", before), ("person", before)])


async def test_owner_deletion_reads_an_alias_tied_owners_spellings_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    reads: list[tuple[str, str]] = []

    async def nothing(*args: object, **kwargs: object) -> list:
        return []

    async def identities(*, org: str | None = None) -> list[tuple[str, str]]:
        return [("team", "handle")]

    async def verified_spellings(org: str, subject: str) -> list[str]:
        reads.append((org, subject))
        return [subject, "person@example.com"]

    async def outright(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return dict.fromkeys(spellings)

    async def erase_subject(org: str, subject: str, *, before: int | None = None) -> int:
        return 1

    # The tied owner is in both registries; its connected account is gone already.
    monkeypatch.setattr(store, "owned", nothing)
    monkeypatch.setattr(store, "owner_identities", identities)
    monkeypatch.setattr(worker_accounts, "owners", nothing)
    monkeypatch.setattr(worker_accounts, "owner_identities", identities)
    monkeypatch.setattr(accounts.aliases, "verified_spellings", verified_spellings)
    monkeypatch.setattr(accounts.revocation, "cutoffs", outright)
    monkeypatch.setattr(worker_accounts, "erase_subject", erase_subject)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: True)
    await accounts.stop_subjects(["person@example.com"], erase_owner=True, respect_cutoff=True)
    assert reads == [("team", "handle")]


async def test_owner_scan_refuses_truncation_and_reseal_page_uses_configured_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _Rows()
    monkeypatch.setattr(accounts.settings, "knowledge_connected_registry_scan_limit", 1)
    rows.rows = [{}, {}]
    with pytest.raises(RuntimeError, match="owner_bound"):
        await store.owned(["canonical"], org="team", ch=rows)
    assert rows.queries[-1][1] == {"subjects": ["canonical"], "org": "team", "limit": 2}
    rows.rows = []
    monkeypatch.setattr(accounts.settings, "knowledge_connected_registry_page_size", 3)
    assert await store.page(("team", "canonical", "gdrive"), ch=rows) == []
    assert rows.queries[-1][1]["limit"] == 3


async def test_account_lease_forwards_configured_ttl_and_wait_and_stop_bound(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    held = []
    timeouts = []
    lease = accounts.leases.cluster_lease
    timeout = accounts.asyncio.timeout

    @asynccontextmanager
    async def tracked_lease(key: str, **kw: Any):
        held.append((key, kw))
        async with lease(key, **kw):
            yield

    def tracked_timeout(seconds: float):
        timeouts.append(seconds)
        return timeout(seconds)

    monkeypatch.setattr(accounts.settings, "knowledge_connected_lease_ttl_s", 41.0)
    monkeypatch.setattr(accounts.settings, "knowledge_connected_lease_wait_s", 1.25)
    monkeypatch.setattr(accounts.settings, "knowledge_connected_stop_timeout_s", 7.0)
    monkeypatch.setattr(accounts.leases, "cluster_lease", tracked_lease)
    monkeypatch.setattr(accounts, "asyncio", SimpleNamespace(timeout=tracked_timeout))
    await accounts.disconnect("team", "person", "gdrive")
    assert timeouts == [7.0]
    assert len(held) == 1 and held[0][0].startswith("connected-account:")
    assert held[0][1]["ttl_s"] == 41.0 and held[0][1]["wait_s"] == 1.25
    assert not world.requests
    assert set(world.rows) == {("team", "person", "gdrive")}
    ended = world.rows[("team", "person", "gdrive")]
    assert asdict(ended) == {
        "org": "team",
        "subject": "person",
        "kind": "gdrive",
        "connection_id": ended.connection_id,
        "account_id": "",
        "workspace_id": "",
        "account_email_enc": "",
        "credential_enc": "",
        "scopes": (),
        "active": False,
        "refresh_id": "",
        "connected_at": None,
        "disconnected_at": ended.disconnected_at,
        "version": ended.version,
    }
    assert ended.disconnected_at is not None and ended.version > 0
    prefix, generation = ended.connection_id.split("/")
    assert len(prefix) == len(generation) == 32 and generation.startswith("0")
    assert set(prefix + generation) <= set("0123456789abcdef")
    assert world.keeper == {
        "connected-account-generation:" + prefix: (ended.connection_id, accounts._FENCE_EXPIRY)
    }


async def test_provider_revoke_uses_its_own_bound_after_local_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured = []

    async def revoke(token: str, **kw: Any):
        captured.append((token, kw))

    monkeypatch.setattr(accounts.settings, "knowledge_connected_revoke_timeout_s", 2.5)
    monkeypatch.setattr(accounts, "client", lambda _kind: SimpleNamespace(revoke=revoke))
    before = time.monotonic()
    await accounts._revoke(
        ConnectedAccount("team", "person", "gdrive", "stopped"), credential="old"
    )
    after = time.monotonic()
    assert len(captured) == 1 and captured[0][0] == "old"
    assert captured[0][1]["refresh"] is True
    assert before + 2.5 <= captured[0][1]["deadline"] <= after + 2.5


async def test_connection_list_uses_own_subject_and_hides_a_stopped_generation(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _url, state, binding = await accounts.start(_auth(), "gdrive")
    await accounts.callback("gdrive", state, binding, "older-code")
    account = world.account()

    async def owned(subjects: list[str], *, org: str):
        assert subjects == ["person"] and org == "team"
        return [account]

    monkeypatch.setattr(store, "owned", owned)
    token = current_auth_var.set(_auth())
    try:
        result = await handle_connection_list(ConnectionListInput(org="team"))
        entry = next(x for x in result.connections if x.kind == "gdrive")
        assert entry.connected and entry.account_email == "display@example.com"
        with pytest.raises(ValidationError):
            await handle_connection_list(ConnectionListInput(org="other"))
        world.keeper[accounts._fence_key(account.connection_id)] = (
            "stopped",
            int(time.time()) + 60,
        )
        result = await handle_connection_list(ConnectionListInput(org="team"))
        entry = next(x for x in result.connections if x.kind == "gdrive")
        assert not entry.connected and entry.account_email is None and entry.scopes == []
    finally:
        current_auth_var.reset(token)
    assert unseal(CREDENTIAL_PURPOSE, account.credential_enc)


async def test_uncomposed_auth_retirement_refuses_instead_of_skipping_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(account_lifecycle, "_stopper", None)
    with pytest.raises(BackendUnavailableError):
        await account_lifecycle.stop_connections(["person"], erase_owner=True)


async def test_http_composition_binds_real_revocation_cleanup_before_serving(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fastapi import FastAPI

    from server.knowledge.app import connection_routes

    scans = []

    async def identities(*, org=None):
        scans.append(org)
        return []

    monkeypatch.setattr(account_lifecycle, "_stopper", None)

    async def owned(subjects, *, org=None):
        assert subjects == ["person"] and org is None
        return []

    monkeypatch.setattr(store, "owner_identities", identities)
    monkeypatch.setattr(store, "owned", owned)
    connection_routes.attach(FastAPI())
    assert account_lifecycle._stopper is accounts.stop_subjects
    await account_lifecycle.stop_connections(["person"], respect_cutoff=True)
    assert scans == [None] and not world.requests


async def test_owner_deletion_reads_no_worker_owner_without_the_postgres_authority(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def nothing(*args: object, **kwargs: object) -> list:
        return []

    async def unexpected(*args: object, **kwargs: object) -> list:
        raise AssertionError("worker owners read without the Postgres authority")

    monkeypatch.setattr(store, "owned", nothing)
    monkeypatch.setattr(store, "owner_identities", nothing)
    monkeypatch.setattr(worker_accounts, "owners", unexpected)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: False)
    await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)


async def test_the_owner_erasure_has_a_window_of_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Each step takes most of one window, so the two fit only in a window each.
    import asyncio

    erased: list[bool] = []

    async def slow_owned(*args: Any, **kwargs: Any) -> list[Any]:
        await asyncio.sleep(0.2)
        return []

    async def slow_erasure(*args: Any) -> None:
        await asyncio.sleep(0.2)
        erased.append(True)

    monkeypatch.setattr(accounts.settings, "knowledge_connected_stop_timeout_s", 0.3)
    monkeypatch.setattr(accounts.store, "owned", slow_owned)
    monkeypatch.setattr(accounts, "_erase_worker_owners", slow_erasure)
    await accounts.stop_subjects(["owner"], revoke=False, erase_owner=True)
    assert erased == [True]


async def test_a_hanging_owner_erasure_ends_in_its_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    async def none(*args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def hanging(*args: Any) -> None:
        await asyncio.Event().wait()

    monkeypatch.setattr(accounts.settings, "knowledge_connected_stop_timeout_s", 0.1)
    monkeypatch.setattr(accounts.store, "owned", none)
    monkeypatch.setattr(accounts, "_erase_worker_owners", hanging)
    async with asyncio.timeout(2):
        with pytest.raises(TimeoutError):
            await accounts.stop_subjects(["owner"], revoke=False, erase_owner=True)


async def test_a_failed_worker_row_erasure_is_answered_over_a_native_refusal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A retryable worker-row failure must not turn into the native erasure's refusal.
    ran: list[str] = []

    async def owned(subjects: list[str], *, org: str | None = None) -> list[ConnectedAccount]:
        return []

    async def failing(*args: object) -> None:
        raise RuntimeError("postgres unavailable")

    async def held(*args: object) -> None:
        ran.append("native")
        raise ValidationError("the account changed")

    monkeypatch.setattr(store, "owned", owned)
    monkeypatch.setattr(accounts, "_erase_worker_owners", failing)
    monkeypatch.setattr(accounts, "_erase_stopped_owners", held)
    with pytest.raises(RuntimeError, match="postgres unavailable"):
        await accounts.stop_subjects(["person"], revoke=False, erase_owner=True)
    assert ran == ["native"]


def _one_worker_owner(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Under the Postgres authority, `person` of `team` revoked outright and owning
    worker rows only. The deletes that follow the worker pass, in the order they ran."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    order: list[tuple[str, str]] = []

    async def nothing(*args: object, **kwargs: object) -> list:
        return []

    async def owners(subjects: list[str], *, org: str | None = None) -> list[tuple[str, str]]:
        return [("team", "person")]

    async def verified_spellings(org: str, subject: str) -> list[str]:
        return [subject]

    async def outright(spellings: list[str], **kwargs: object) -> dict[str, int | None]:
        return dict.fromkeys(spellings)

    async def erase_subject(org: str, subject: str, *, before: int | None = None) -> int:
        order.append(("postgres", subject))
        return 1

    async def erase_sources(org: str, owner: str, before: int | None) -> None:
        order.append(("registry", owner))

    monkeypatch.setattr(store, "owned", nothing)
    monkeypatch.setattr(store, "owner_identities", nothing)
    monkeypatch.setattr(worker_accounts, "owners", owners)
    monkeypatch.setattr(worker_accounts, "owner_identities", nothing)
    monkeypatch.setattr(accounts.aliases, "verified_spellings", verified_spellings)
    monkeypatch.setattr(accounts.revocation, "cutoffs", outright)
    monkeypatch.setattr(worker_accounts, "erase_subject", erase_subject)
    monkeypatch.setattr(accounts, "erase_worker_sources", erase_sources)
    monkeypatch.setattr(accounts.pg, "enabled", lambda: True)
    return order


@pytest.mark.parametrize("unconfirmed", [False, True])
async def test_an_owners_postgres_worker_rows_go_before_its_worker_sources(
    monkeypatch: pytest.MonkeyPatch, unconfirmed: bool
) -> None:
    import asyncio

    from server.core.errors import OverloadedError
    from server.knowledge.app import mcp_worker_credentials as credentials

    order = _one_worker_owner(monkeypatch)
    windows: list[float] = []

    async def revoke_for_owner(org: str, subject: str, *, before: int | None, until: float) -> int:
        order.append(("workers", subject))
        windows.append(until - asyncio.get_running_loop().time())
        if unconfirmed:
            raise OverloadedError("worker-credential cleanup is incomplete; retry", retry_after_s=1)
        return 1

    monkeypatch.setattr(credentials, "revoke_for_owner", revoke_for_owner)
    window = accounts.settings.knowledge_connected_stop_timeout_s
    if unconfirmed:
        # A token a worker has not confirmed deleted: the rows that name it stay.
        with pytest.raises(OverloadedError):
            await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)
        assert order == [("workers", "person")]
        return
    await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)
    assert order == [("workers", "person"), ("postgres", "person"), ("registry", "person")]
    # The pass is handed the end of the owner erasure's window.
    assert len(windows) == 1 and window - 5 < windows[0] <= window


async def test_an_owner_whose_worker_does_not_answer_fails_as_retryable_inside_the_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owner pass stops asking before its window ends, halfway through one shorter
    than two seconds: a worker that does not answer ends it with the retryable error,
    not with the window's `TimeoutError`, and the owner's rows stay."""
    import asyncio
    from types import SimpleNamespace
    from uuid import uuid4

    from server.core.errors import OverloadedError
    from server.knowledge.app import mcp_worker_credentials as credentials
    from server.knowledge.store.pg_mcp_worker_enrollment import AccountKey

    order = _one_worker_owner(monkeypatch)
    worker = uuid4()
    owned = [(AccountKey("team", "A", "person", worker, "a" * 64, uuid4()), 1) for _ in range(2)]
    left: list[float] = []

    async def accounts_of_owner(
        org: str, subject: str, *, before: int | None, after: object
    ) -> list[tuple[AccountKey, int]]:
        return owned if after is None else []

    async def silent(routes: object, account: AccountKey, generation: int, *, until: float) -> str:
        # As `revoke_at_worker` answers for a worker that says nothing: `pending` at `until`.
        wait = until - asyncio.get_running_loop().time()
        left.append(wait)
        await asyncio.sleep(max(0.0, wait))
        return "pending"

    async def delete_accounts(org: str, ids: tuple[object, ...], *, before: object) -> int:
        return len(ids)

    profile = SimpleNamespace(person_authorization=True)
    routes = SimpleNamespace(profile=lambda *args: profile)
    monkeypatch.setattr(credentials, "current_routes", lambda: routes)
    monkeypatch.setattr(credentials, "revoke_at_worker", silent)
    monkeypatch.setattr(credentials.enrollment, "accounts_of_owner", accounts_of_owner)
    monkeypatch.setattr(credentials.enrollment, "delete_accounts", delete_accounts)
    monkeypatch.setattr(accounts.settings, "knowledge_connected_stop_timeout_s", 1.2)
    with pytest.raises(OverloadedError, match="worker-credential cleanup is incomplete; retry"):
        await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)
    # The first ask had the first half of the window; the second came after the bound.
    assert len(left) == 2 and 0 < left[0] <= 0.6 and left[1] <= 0
    assert order == []


async def test_an_owner_whose_worker_confirms_is_erased_in_a_window_shorter_than_the_margin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A window shorter than the pass's margin is asked for its first half: a worker
    that confirms lets the owner's deletion complete."""
    import asyncio
    from types import SimpleNamespace
    from uuid import uuid4

    from server.knowledge.app import mcp_worker_credentials as credentials
    from server.knowledge.store.pg_mcp_worker_enrollment import AccountKey

    order = _one_worker_owner(monkeypatch)
    account = AccountKey("team", "A", "person", uuid4(), "a" * 64, uuid4())
    left: list[float] = []
    deleted: list[object] = []

    async def accounts_of_owner(
        org: str, subject: str, *, before: int | None, after: object
    ) -> list[tuple[AccountKey, int]]:
        return [(account, 1)] if after is None else []

    async def confirming(
        routes: object, account: AccountKey, generation: int, *, until: float
    ) -> str:
        # As `revoke_at_worker` answers: `pending` without a call once `until` has passed.
        left.append(until - asyncio.get_running_loop().time())
        return "deleted" if left[-1] > 0 else "pending"

    async def delete_accounts(org: str, ids: tuple[object, ...], *, before: object) -> int:
        deleted.extend(ids)
        return len(ids)

    profile = SimpleNamespace(person_authorization=True)
    routes = SimpleNamespace(profile=lambda *args: profile)
    monkeypatch.setattr(credentials, "current_routes", lambda: routes)
    monkeypatch.setattr(credentials, "revoke_at_worker", confirming)
    monkeypatch.setattr(credentials.enrollment, "accounts_of_owner", accounts_of_owner)
    monkeypatch.setattr(credentials.enrollment, "delete_accounts", delete_accounts)
    monkeypatch.setattr(accounts.settings, "knowledge_connected_stop_timeout_s", 0.5)
    await accounts.stop_subjects(["person"], erase_owner=True, respect_cutoff=True)
    assert len(left) == 1 and 0 < left[0] <= 0.25
    assert deleted == [account.connection_id]
    assert order == [("postgres", "person"), ("registry", "person")]
