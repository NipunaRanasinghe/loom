"""Owner claims and self-service org sign-up (docs/architecture/cells.md, "Owner claims" and
"Self-service sign-up"): the claim org.create answers and its replay, the landing that
writes nothing, the redeem that spends the claim at the router before any cell write, the
identity each sign-in method gives the owner, the org_admin role at sign-in and refresh,
and the sign-up's link, limits and mailbox key. The router's statements run against a real
Postgres in tests/integration/test_org_directory_pg.py."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from server.auth import attempts, login, org_claims, revocation, tenancy
from server.auth.jwt import TokenError, mint_token, verify_token
from server.core import cell, leases, org_admins, org_names, pg, rmt_carry
from server.core.errors import (
    BackendUnavailableError,
    NotFoundError,
    OrgExistsError,
    OrgRegistryUnavailableError,
    OverloadedError,
    OwnerClaimSpentError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api import ops_org
from server.identity.api.models_org import OrgCreateInput, OrgListInput, OrgUpdateInput
from server.identity.app import mail, org_admin_changes, org_signup
from server.identity.app import orgs as handlers
from server.operations.base import Role
from server.settings import settings
from tests.unit.claims_fake import memory_claims
from tests.unit.principals import acting_as, principal
from tests.unit.revocation_fakes import revocation_read

ADMIN = principal(Role.PLATFORM_ADMIN)


class _Directory:
    """The router's org directory routes for the first cell, eu-1, on dicts, and the cell's
    synced copy of each row."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.calls: list[str] = []
        self.bodies: list[dict[str, Any]] = []
        self.now = datetime.now(UTC)
        # Where the router places a create, and that cell's host (a router answers one).
        self.place_on = ("eu-1", "")

    def _answer(self, row: dict[str, Any]) -> dict[str, Any]:
        out = dict(row)
        for k in ("owner_claim_expires_at", "claimed_at"):
            out[k] = row[k].isoformat() if row[k] else None
        for k in ("request_hash", "owner_claim_sha256"):
            out[k] = row[k].hex() if row[k] else None
        return out

    async def ask(self, org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        route = path.rsplit("/orgs", 1)[1]
        self.calls.append(route)
        body = kw.get("json") or {}
        self.bodies.append(body)
        if route == "/create":
            return self._create(body)
        if route == "/get":
            row = self.rows.get(kw["params"]["name"])
            if row is None:
                raise NotFoundError("no org")
            return self._answer(row)
        if route == "/update":
            return self._update(body)
        if route == "/claimed":
            return self._claimed(body)
        if route == "":
            return {"orgs": [], "params": kw["params"]}
        raise AssertionError(route)

    def _create(self, body: dict[str, Any]) -> dict[str, Any]:
        digest = org_names.request_hash(
            body["name"], body["display_name"], body["origin"], body["nonce"]
        )
        row = self.rows.get(body["name"])
        if row is not None:
            if row["request_hash"] != digest:
                raise OrgExistsError("exists", body["name"])
            return self._answer(row)
        self.rows[body["name"]] = row = {
            "org": body["name"],
            "state": "active",
            "display_name": body["display_name"],
            "legacy_name": False,
            "origin": body["origin"],
            "version": 1,
            "cell": self.place_on[0],
            **({"host": self.place_on[1]} if self.place_on[1] else {}),
            "created_at": self.now.isoformat(),
            "updated_at": self.now.isoformat(),
            "request_hash": digest,
            "owner_claim_sha256": bytes.fromhex(body["owner_claim_sha256"]),
            "owner_claim_expires_at": self.now + timedelta(seconds=body["owner_claim_ttl_s"]),
            "owner_claim_version": 1,
            "claimed_at": None,
        }
        return self._answer(row)

    def _update(self, body: dict[str, Any]) -> dict[str, Any]:
        row = self.rows[body["name"]]
        if row["version"] != body["version"]:
            raise PreconditionFailedError("stale", reason="version")
        if "owner_claim_sha256" in body:
            assert body["owner_claim_version"] == row["owner_claim_version"] + 1
            row["owner_claim_sha256"] = bytes.fromhex(body["owner_claim_sha256"])
            row["owner_claim_version"] = body["owner_claim_version"]
            row["owner_claim_expires_at"] = self.now + timedelta(seconds=body["owner_claim_ttl_s"])
            row["claimed_at"] = None
        if "display_name" in body:
            row["display_name"] = body["display_name"]
        row["version"] += 1
        return self._answer(row)

    def _claimed(self, body: dict[str, Any]) -> dict[str, Any]:
        row = self.rows[body["org"]]
        live = (
            row["claimed_at"] is None
            and row["owner_claim_version"] == body["owner_claim_version"]
            and row["owner_claim_sha256"] == bytes.fromhex(body["owner_claim_sha256"])
            and row["owner_claim_expires_at"] > datetime.now(UTC)
        )
        if not live:
            raise OwnerClaimSpentError("spent, expired or reissued")
        row.update(claimed_at=self.now, owner_claim_sha256=None, owner_claim_expires_at=None)
        row["version"] += 1
        return self._answer(row)

    async def claimable(self, org: str) -> org_admins.Claimable | None:
        """The cell's copy, as the sync worker applied it."""
        row = self.rows.get(org)
        if row is None:
            return None
        return org_admins.Claimable(
            org=org,
            display_name=row["display_name"],
            origin=row["origin"],
            claim_hash=row["owner_claim_sha256"],
            expires_at=row["owner_claim_expires_at"],
            claim_version=row["owner_claim_version"],
            claimed_at=row["claimed_at"],
            now=datetime.now(UTC),
        )


class _Cell:
    """The cell's writes: org admin rows and provisioned accounts."""

    def __init__(self) -> None:
        self.admins: dict[tuple[str, str], bool] = {}
        self.revoked_at: dict[tuple[str, str], datetime] = {}
        self.accounts: list[dict[str, Any]] = []
        self.events: list[tuple[str, dict[str, Any]]] = []
        self.fail_account = False
        self.fail_revoke = False
        self.refuse_lease = False  # grant refused before it writes
        self.fail_grant: Exception | None = None  # raised by grant after its row landed
        self.revokes = 0

    async def grant(self, org: str, subject: str) -> None:
        if self.refuse_lease:
            raise org_admins.LeaseRefused("another change of org 'acme' is running")
        self.admins[(org, subject)] = True
        self.revoked_at.pop((org, subject), None)
        if self.fail_grant is not None:
            raise self.fail_grant

    async def revoke(self, org: str, subject: str, *, keep_one: bool = False) -> datetime | None:
        self.revokes += 1
        if self.fail_revoke:
            raise RuntimeError("the store is away")
        if (org, subject) not in self.admins:
            return None
        if keep_one and await self.admins_of(org) == {subject}:
            raise org_admins.last_admin(org, subject)
        self.admins[(org, subject)] = False
        return self.revoked_at.setdefault((org, subject), datetime.now(UTC))

    async def is_admin(self, org: str, subject: str) -> bool:
        return self.admins.get((org, subject), False)

    async def admins_of(self, org: str) -> set[str]:
        return {s for (o, s), live in self.admins.items() if o == org and live}

    async def provision(self, **kw: Any) -> None:
        if self.fail_account:
            raise RuntimeError("ClickHouse is away")
        self.accounts.append(kw)


@pytest.fixture
def directory(monkeypatch: pytest.MonkeyPatch) -> _Directory:
    fake = _Directory()
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "public_base_url", "https://loom.example")
    monkeypatch.setattr(settings, "jwt_secret", "s" * 40)
    monkeypatch.setattr(cell, "is_first", lambda: True)
    monkeypatch.setattr(tenancy, "ask_router", fake.ask)
    monkeypatch.setattr(org_admins, "claimable", fake.claimable)

    async def _held(org: str, principal: Any) -> None:
        return None

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    return fake


@pytest.fixture
def cell_writes(monkeypatch: pytest.MonkeyPatch) -> _Cell:
    from server.auth import self_signup
    from server.observability import audit

    fake = _Cell()
    for name in ("grant", "revoke", "is_admin"):
        monkeypatch.setattr(org_admins, name, getattr(fake, name))
    monkeypatch.setattr(org_admins, "admins", fake.admins_of)
    monkeypatch.setattr(self_signup, "provision_account", fake.provision)

    async def _emit(event_type: str, **kw: Any) -> str:
        fake.events.append((event_type, kw))
        return ""

    monkeypatch.setattr(audit, "emit", _emit)
    return fake


# -- the claim org.create answers -------------------------------------------------------------


def test_org_create_and_update_keep_their_answers_out_of_every_diagnostic() -> None:
    declared = {op.name: op for op in ops_org.OPERATIONS}
    assert declared["org.create"].retains_no_payload
    assert declared["org.update"].retains_no_payload


async def test_a_create_answers_a_claim_and_its_replay_the_same_one(directory: _Directory) -> None:
    with acting_as(ADMIN):
        made = await handlers.handle_create(OrgCreateInput(name="acme", display_name="Acme"))
        again = await handlers.handle_create(OrgCreateInput(name="acme", display_name="Acme"))
    assert made.owner_claim and again.owner_claim == made.owner_claim
    assert made.claim_url == "https://loom.example/org/claim"
    # The directory holds only a hash of the claim, which covers no email.
    row = directory.rows["acme"]
    assert row["owner_claim_sha256"] == org_admins.stored_hash(made.owner_claim, "acme")
    assert made.owner_claim not in str(row)


async def test_a_replay_answers_no_claim_once_claimed_or_expired(directory: _Directory) -> None:
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        directory.rows["acme"]["owner_claim_expires_at"] = datetime.now(UTC) - timedelta(1)
        assert (await handlers.handle_create(OrgCreateInput(name="acme"))).owner_claim == ""
        directory.rows["acme"].update(
            claimed_at=datetime.now(UTC), owner_claim_expires_at=datetime.now(UTC) + timedelta(1)
        )
        assert (await handlers.handle_create(OrgCreateInput(name="acme"))).owner_claim == ""


async def test_a_replay_after_a_root_secret_rotation_reissues_the_claim(
    directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    with acting_as(ADMIN):
        old = (await handlers.handle_create(OrgCreateInput(name="acme"))).owner_claim
        monkeypatch.setattr(settings, "jwt_secret", "t" * 40)
        new = await handlers.handle_create(OrgCreateInput(name="acme"))
    assert new.owner_claim and new.owner_claim != old
    assert new.owner_claim_version == 2
    found = await directory.claimable("acme")
    assert found is not None and found.admits(new.owner_claim)
    assert not found.admits(old)


async def test_a_sign_up_replay_never_reissues_nor_answers_a_reissued_claim(
    directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def replay() -> tuple[dict[str, Any], str]:
        return await org_claims.create(
            "acme", "Acme", "self_service", "sign-up", email="ann@x.com", nonce="n1"
        )

    await replay()
    # A rotated root secret: the replay answers no claim and leaves the row.
    monkeypatch.setattr(settings, "jwt_secret", "t" * 40)
    row, claim = await replay()
    assert claim == "" and row["owner_claim_version"] == 1
    # A platform admin's reissue binds no email; the link's replay neither answers nor
    # replaces it.
    _row, reissued = await org_claims.reissue("acme", row["version"], "admin")
    row, claim = await replay()
    assert claim == "" and row["owner_claim_version"] == 2
    found = await directory.claimable("acme")
    assert found is not None and not found.binds_email and found.admits(reissued)


async def test_an_org_with_no_claim_gets_one_only_by_reissue(directory: _Directory) -> None:
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        # As an org created before owner claims: claim version 0, no hash.
        directory.rows["acme"].update(
            owner_claim_version=0, owner_claim_sha256=None, owner_claim_expires_at=None
        )
        assert (await handlers.handle_create(OrgCreateInput(name="acme"))).owner_claim == ""
        version = directory.rows["acme"]["version"]
        reissued = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=version, reissue_owner_claim=True)
        )
    assert reissued.owner_claim and reissued.owner_claim_version == 1
    found = await directory.claimable("acme")
    assert found is not None and found.admits(reissued.owner_claim)


async def test_a_created_or_reissued_claim_lives_org_owner_claim_ttl_hours(
    directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "org_owner_claim_ttl_hours", 5)
    row, _ = await org_claims.create("acme", "Acme", "admin", "admin")
    assert row["owner_claim_expires_at"] == (directory.now + timedelta(hours=5)).isoformat()
    monkeypatch.setattr(settings, "org_owner_claim_ttl_hours", 7)
    row, _ = await org_claims.reissue("acme", row["version"], "admin")
    assert row["owner_claim_expires_at"] == (directory.now + timedelta(hours=7)).isoformat()


async def test_an_update_makes_exactly_one_change(directory: _Directory) -> None:
    from server.core.errors import ValidationError

    with acting_as(ADMIN), pytest.raises(ValidationError, match="one change"):
        await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, display_name="A", reissue_owner_claim=True)
        )


async def test_unclaimed_before_is_sent_as_a_time_with_its_zone(directory: _Directory) -> None:
    from server.core.errors import ValidationError

    at = "2026-01-02T03:04:05+00:00"
    with acting_as(ADMIN):
        await handlers.handle_list(OrgListInput(unclaimed_before=at))
        with pytest.raises(ValidationError):
            await handlers.handle_list(OrgListInput(unclaimed_before="2026-01-02T03:04:05"))
    assert directory.calls == [""]


# -- the landing ------------------------------------------------------------------------------


def _client() -> TestClient:
    app = FastAPI()
    org_claims.attach(app)
    org_signup.attach(app)
    return TestClient(app)


@pytest.fixture
def no_failed_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _blocked(self: Any, key: str) -> bool:
        return False

    async def _record(self: Any, key: str) -> None:
        return None

    monkeypatch.setattr(attempts.Attempts, "blocked", _blocked)
    monkeypatch.setattr(attempts.Attempts, "record", _record)


async def _made(directory: _Directory, **claim_for: str) -> str:
    origin = "self_service" if claim_for else "admin"
    _row, claim = await org_claims.create("acme", "Acme", origin, "actor", **claim_for)
    return claim


def test_the_landing_checks_the_claim_and_writes_nothing(
    directory: _Directory, no_failed_counts: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    claim = asyncio.run(_made(directory))

    async def _no_write(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("the landing writes nothing")

    monkeypatch.setattr(pg, "execute", _no_write)
    monkeypatch.setattr(pg, "fetchval", _no_write)
    client = _client()
    page = client.post("/org/claim", data={"org": "acme", "claim": claim})
    assert page.status_code == 200 and "Acme" in page.text
    assert "frame-ancestors 'none'" in page.headers["content-security-policy"]
    assert "set-cookie" not in page.headers
    assert client.post("/org/claim", data={"org": "acme", "claim": "0" * 64}).status_code == 404
    # A claim is posted, never put in a link.
    assert client.get("/org/claim", params={"claim": claim}).status_code == 400
    assert client.get("/org/claim").status_code == 200


def test_a_self_service_claim_admits_only_the_email_it_was_made_for(
    directory: _Directory, no_failed_counts: None
) -> None:
    claim = asyncio.run(_made(directory, email="Ann@x.com", nonce="n1"))
    client = _client()
    form = {"org": "acme", "claim": claim}
    assert client.post("/org/claim", data={**form, "email": "ann@x.com"}).status_code == 200
    assert client.post("/org/claim", data={**form, "email": "bob@x.com"}).status_code == 404


def test_a_reissued_sign_up_claim_passes_the_landing_with_the_email_posted(
    directory: _Directory, no_failed_counts: None
) -> None:
    asyncio.run(_made(directory, email="ann@x.com", nonce="n1"))
    _row, reissued = asyncio.run(org_claims.reissue("acme", 1, "admin"))
    # The sign-up page's own form posts the email beside the claim.
    form = {"org": "acme", "claim": reissued, "email": "ann@x.com"}
    page = _client().post("/org/claim", data=form)
    assert page.status_code == 200 and 'name="email" value=""' in page.text


async def test_a_claim_for_an_org_another_cell_holds_spends_nothing(
    directory: _Directory, cell_writes: _Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import WrongCellError

    claim = await _made(directory)
    found = await directory.claimable("acme")

    async def _elsewhere(org: str, principal: Any) -> None:
        raise WrongCellError(org, cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _elsewhere)
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 409
    assert "/claimed" not in directory.calls
    assert cell_writes.admins == {} and cell_writes.accounts == []


# -- the redeem -------------------------------------------------------------------------------


def _password_form(claim: str, namespace: str = "ann") -> dict[str, str]:
    return {
        "org": "acme",
        "claim": claim,
        "namespace": namespace,
        "password": "a long password 1",
        "contact_email": "ann@x.com",
    }


class _Names:
    """The accounts the redeem's checks read, and the sign-up claims held while they run."""

    def __init__(self) -> None:
        self.taken: set[tuple[str, str]] = set()
        self.empowered: set[tuple[str, str]] = set()
        self.emails: set[tuple[str, str]] = set()
        self.held: list[tuple[str, str, str]] = []
        self.checked_under: list[list[tuple[str, str, str]]] = []

    @contextlib.asynccontextmanager
    async def claims(self, org: str, namespace: str, email: str) -> AsyncIterator[None]:
        self.held.append((org, namespace, email))
        try:
            yield
        finally:
            self.held.remove((org, namespace, email))

    async def exists(self, org: str, namespace: str) -> bool:
        self.checked_under.append(list(self.held))
        return (org, namespace) in self.taken

    async def holds(self, org: str, namespace: str) -> bool:
        return (org, namespace) in self.taken

    async def refuse_empowered(self, ch: Any, org: str, namespace: str) -> None:
        from server.auth.self_signup import _name_claimed

        if (org, namespace) in self.empowered:
            raise _name_claimed(namespace)

    async def email_in_use(self, ch: Any, org: str, email: str) -> bool:
        return (org, email) in self.emails


@pytest.fixture
def names(monkeypatch: pytest.MonkeyPatch) -> _Names:
    from server.auth import jit, self_signup

    fake = _Names()
    monkeypatch.setattr(self_signup, "refuse_empowered", fake.refuse_empowered)
    monkeypatch.setattr(self_signup, "signup_claims", fake.claims)
    monkeypatch.setattr(self_signup, "email_in_use", fake.email_in_use)
    monkeypatch.setattr(org_claims, "_account_exists", fake.exists)
    monkeypatch.setattr(jit, "holds_state", fake.holds)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    return fake


@pytest.fixture
def password_redeem(monkeypatch: pytest.MonkeyPatch, names: _Names) -> None:
    monkeypatch.setattr(settings, "oauth_login_provider", "password")

    async def _hash(password: str) -> str:
        return "argon2:" + hashlib.sha256(password.encode()).hexdigest()

    monkeypatch.setattr("server.auth.passwords.hash_password_off_loop", _hash)


def test_a_password_redeem_spends_the_claim_first_and_makes_an_org_admin(
    directory: _Directory, cell_writes: _Cell, no_failed_counts: None, password_redeem: None
) -> None:
    claim = asyncio.run(_made(directory))
    page = _client().post("/org/claim/redeem", data=_password_form(claim))
    assert page.status_code == 200, page.text
    assert directory.calls[-1] == "/claimed"
    assert cell_writes.admins == {("acme", "ann"): True}
    [account] = cell_writes.accounts
    assert (account["org"], account["subject"], account["contact_email"]) == (
        "acme",
        "ann",
        "ann@x.com",
    )
    assert account["password_hash"].startswith("argon2:")
    # Spent: a second redeem is refused and writes nothing.
    again = _client().post("/org/claim/redeem", data=_password_form(claim, "bob"))
    assert again.status_code == 404
    assert len(cell_writes.accounts) == 1 and ("acme", "bob") not in cell_writes.admins


async def test_two_concurrent_redeems_of_one_claim_make_one_org_admin(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    assert found is not None
    pages = await asyncio.gather(
        org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h"),
        org_claims._redeem(found, claim, "", "bob", "bob@x.com", "h"),
    )
    assert sorted(p.status_code for p in pages) == [200, 409]
    assert len([k for k, live in cell_writes.admins.items() if live]) == 1
    assert len(cell_writes.accounts) == 1


async def test_a_spent_claim_at_the_router_writes_nothing_on_the_cell(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    directory.rows["acme"]["owner_claim_version"] = 2  # reissued since the landing read
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 409
    assert cell_writes.admins == {} and cell_writes.accounts == []


async def test_under_personal_a_redeem_whose_owner_row_the_router_refuses_spends_nothing(
    directory: _Directory, cell_writes: _Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import identity_index

    claim = await _made(directory)
    found = await directory.claimable("acme")
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")
    monkeypatch.setattr(identity_index.cell_router, "unset", lambda: [])
    asked = len(directory.calls)
    monkeypatch.setattr(
        identity_index, "_ask", AsyncMock(side_effect=BackendUnavailableError("away"))
    )
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 503 and b"Nothing was spent" in page.body
    # The owner's row goes before the spend: the claim is not spent, so it still works.
    assert directory.calls[asked:] == []
    assert cell_writes.accounts == [] and cell_writes.admins == {}


async def test_an_account_write_failing_after_the_spend_answers_503_naming_reissue(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.fail_account = True
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 503 and b"reissue" in page.body
    # No admin row is left live for a subject with no account.
    assert cell_writes.accounts == [] and cell_writes.admins == {("acme", "ann"): False}
    # The reissued claim's redeem under the same name makes the account.
    version = directory.rows["acme"]["version"]
    _row, again = await org_claims.reissue("acme", version, "actor")
    cell_writes.fail_account = False
    found = await directory.claimable("acme")
    page = await org_claims._redeem(found, again, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 200 and cell_writes.accounts[0]["subject"] == "ann"
    assert cell_writes.admins == {("acme", "ann"): True}


async def test_a_revoke_that_fails_after_a_failed_account_write_names_the_live_row(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.fail_account = cell_writes.fail_revoke = True
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 503 and b"reissue" in page.body
    assert cell_writes.admins == {("acme", "ann"): True}  # left live
    [(event, kw)] = cell_writes.events
    assert event == "auth.org_owner_ungrant_failed"
    assert kw["subject"] == {"org": "acme", "namespace": "ann"} and kw["org"] == "acme"


async def test_a_revoke_that_succeeds_after_a_failed_account_write_names_nothing(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.fail_account = True
    await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert cell_writes.admins == {("acme", "ann"): False} and cell_writes.events == []


async def test_a_grant_refused_its_lease_revokes_nothing_and_names_no_row(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.refuse_lease = True
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 503 and b"reissue" in page.body
    assert cell_writes.admins == {} and cell_writes.accounts == []
    assert cell_writes.revokes == 0 and cell_writes.events == []


@pytest.mark.parametrize("revoke_fails", [False, True])
async def test_a_grant_that_raised_after_its_row_landed_is_revoked(
    directory: _Directory, cell_writes: _Cell, revoke_fails: bool
) -> None:
    """A Postgres commit whose standby wait was cancelled, or a ClickHouse insert that lost
    its reply: the row landed though the grant raised."""
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.fail_grant = RuntimeError("the commit's standby wait was cancelled")
    cell_writes.fail_revoke = revoke_fails
    page = await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    assert page.status_code == 503 and b"reissue" in page.body
    assert cell_writes.revokes == 1 and cell_writes.accounts == []
    assert cell_writes.admins == {("acme", "ann"): revoke_fails}
    named = [kw["subject"] for event, kw in cell_writes.events]
    assert named == ([{"org": "acme", "namespace": "ann"}] if revoke_fails else [])


def test_a_password_redeem_checks_the_name_and_email_under_the_sign_up_claims(
    directory: _Directory,
    cell_writes: _Cell,
    no_failed_counts: None,
    password_redeem: None,
    names: _Names,
) -> None:
    claim = asyncio.run(_made(directory))
    names.taken.add(("acme", "ann"))
    page = _client().post("/org/claim/redeem", data=_password_form(claim))
    assert page.status_code == 409 and "taken" in page.text
    assert names.checked_under == [[("acme", "ann", "ann@x.com")]]
    names.taken.clear()
    names.emails.add(("acme", "ann@x.com"))
    page = _client().post("/org/claim/redeem", data=_password_form(claim))
    assert page.status_code == 409 and "email" in page.text
    # Refused before the spend: the claim still works.
    assert "/claimed" not in directory.calls and cell_writes.admins == {}


def test_a_password_redeem_under_sso_answers_password_login_sso(
    directory: _Directory,
    cell_writes: _Cell,
    no_failed_counts: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "oauth_login_provider", "oidc")
    claim = asyncio.run(_made(directory))
    page = _client().post("/org/claim/redeem", data=_password_form(claim))
    assert page.status_code == 404 and page.json()["detail"]["code"] == "PASSWORD_LOGIN_SSO"
    assert "/claimed" not in directory.calls and cell_writes.accounts == []


class _Accounts:
    """The registry rows an IdP redeem and JIT read, and the revocations and SCIM refusals
    a sign-in checks."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.linked: set[tuple[str, str]] = set()
        self.revoked: set[str] = set()
        self.scim_refused: set[str] = set()

    def add(
        self,
        org: str,
        namespace: str,
        email: str,
        *,
        active: bool = True,
        password: bool = False,
        owner: str = "",
    ) -> None:
        self.rows.append(
            {
                "org": org,
                "namespace": namespace,
                "owner": owner or namespace,
                "contact_email": email,
                "active": active,
                "sso": not password,
                "tags": [],
            }
        )

    def _reached(self, email: str) -> list[dict[str, Any]]:
        return [
            r
            for r in self.rows
            if r["contact_email"] == email.strip().lower()
            and r["active"]
            and (r["sso"] or (r["org"], r["namespace"]) in self.linked)
        ]

    async def resolve(
        self, email: str, *, org: str = "", platform_org: str = ""
    ) -> login.Identity | None:
        within = org or platform_org
        rows = [r for r in self._reached(email) if not within or r["org"] == within]
        if not rows or len({r["org"] for r in rows}) > 1 or len({r["owner"] for r in rows}) > 1:
            return None
        return rows[0]["owner"], rows[0]["org"], sorted(r["namespace"] for r in rows), ["writer"]

    async def reaching(
        self, email: str, *, org: str = "", platform_org: str = ""
    ) -> list[tuple[str, str]]:
        within = org or platform_org
        return [
            (r["org"], r["namespace"])
            for r in self._reached(email)
            if not within or r["org"] == within
        ]

    async def registry_row(self, org: str, namespace: str) -> dict[str, Any] | None:
        for r in self.rows:
            if (r["org"], r["namespace"]) == (org, namespace):
                return {k: r[k] for k in ("active", "contact_email", "sso")}
        return None

    async def naming(self, org: str, ident: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self.rows if r["org"] == org and r["contact_email"] == ident]

    async def subjects_revoked(self, subjects: list[str], *, issued_at: int) -> bool:
        return bool(self.revoked & set(subjects))

    async def refuses_subject(self, subject: str, **_k: Any) -> bool:
        return subject in self.scim_refused


@pytest.fixture
def identities(monkeypatch: pytest.MonkeyPatch, names: _Names, cell_writes: _Cell) -> _Accounts:
    from server.auth import jit, oidc, revocation, scim, self_signup, sso_links

    fake = _Accounts()

    async def _provision(**kw: Any) -> None:
        await cell_writes.provision(**kw)
        fake.add(
            kw["org"], kw["namespace"], kw["contact_email"], password=bool(kw["password_hash"])
        )

    async def _revoke(token: str, **kw: Any) -> None:
        return None

    monkeypatch.setattr(self_signup, "provision_account", _provision)
    monkeypatch.setattr(login, "resolve_identity_for_email", fake.resolve)
    monkeypatch.setattr(sso_links, "reaching", fake.reaching)
    monkeypatch.setattr(jit, "registry_row", fake.registry_row)
    monkeypatch.setattr(jit, "accounts_naming", fake.naming)
    monkeypatch.setattr(revocation, "subjects_revoked", fake.subjects_revoked)
    monkeypatch.setattr(scim, "refuses_subject", fake.refuses_subject)
    monkeypatch.setattr(oidc, "revoke", _revoke)
    return fake


def _base(email: str = "owner@x.com") -> str:
    from server.auth.jit import account_name

    return account_name(email)


async def _idp_redeem(directory: _Directory, email: str = "Owner@x.com") -> Any:
    pending = {"org": "acme", "claim": await _made(directory), "claim_email": ""}
    return await org_claims.finish_oidc(pending, email, "")


async def test_an_idp_redeem_makes_a_new_email_an_sso_account_and_its_org_admin(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts
) -> None:
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["org"] == "acme" and account["contact_email"] == "owner@x.com"
    assert account["password_hash"] == "" and account["subject"] == _base()
    assert cell_writes.admins == {("acme", _base()): True}


@pytest.mark.parametrize(
    "reach", ["other_org", "linked_password", "two_owners", "two_accounts", "other_subject"]
)
async def test_an_idp_redeem_refuses_an_email_reaching_another_account_and_spends_nothing(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, reach: str
) -> None:
    email = "owner@x.com"
    if reach == "other_org":
        identities.add("dev", "u-owner", email)
    if reach in ("linked_password", "two_owners"):
        identities.add("acme", "owner", email, password=True)
        identities.linked.add(("acme", "owner"))
    if reach == "two_owners":
        identities.add("acme", _base(), email)
    if reach == "two_accounts":
        # One owner, so the email resolves to the account named after it: only the reach
        # tells there are two.
        identities.add("acme", _base(), email)
        identities.add("acme", f"{_base()}-2", email, owner=_base())
    if reach == "other_subject":
        # The email's sign-in signs in as "someone", not as the account's name.
        identities.add("acme", _base(), email, owner="someone")
    page = await _idp_redeem(directory)
    assert page.status_code == 409 and b"already has a Loom account" in page.body
    assert "/claimed" not in directory.calls
    assert cell_writes.accounts == [] and cell_writes.admins == {}


@pytest.mark.parametrize("suffix", ["-2", "-0a1b2c3d"])
async def test_an_idp_redeem_binds_the_emails_one_sso_account_in_the_org(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, suffix: str
) -> None:
    # JIT made the person's account under a later name: a stray admin row held the first
    # one, which a platform admin has since removed.
    mine = _base() + suffix
    cell_writes.admins[("acme", _base())] = False
    identities.add("acme", mine, "owner@x.com")
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    assert "/claimed" in directory.calls and cell_writes.accounts == []
    assert cell_writes.admins[("acme", mine)] is True
    assert cell_writes.admins[("acme", _base())] is False
    [(event, kw)] = cell_writes.events
    assert event == "auth.org_owner_claimed" and kw["subject"]["namespace"] == mine


async def test_an_idp_bind_whose_grant_fails_says_the_claim_is_spent_and_revokes_nothing(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    revoked: list[tuple[str, str]] = []

    async def _grant(org: str, subject: str) -> None:
        raise RuntimeError("Postgres is away")

    async def _revoke(org: str, subject: str, **kw: Any) -> None:
        revoked.append((org, subject))

    monkeypatch.setattr(org_admins, "grant", _grant)
    monkeypatch.setattr(org_admins, "revoke", _revoke)
    identities.add("acme", _base(), "owner@x.com")
    page = await _idp_redeem(directory)
    assert page.status_code == 503 and b"not made the org's admin" in page.body
    assert "/claimed" in directory.calls
    assert revoked == [] and cell_writes.events == []


@pytest.mark.parametrize("why", ["revoked", "scim"])
async def test_an_idp_redeem_refuses_an_sso_account_that_cannot_sign_in(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, why: str
) -> None:
    identities.add("acme", _base(), "owner@x.com")
    (identities.revoked if why == "revoked" else identities.scim_refused).add(_base())
    page = await _idp_redeem(directory)
    assert page.status_code == 403 and b"Nothing was spent" in page.body
    assert "/claimed" not in directory.calls and cell_writes.admins == {}


async def test_an_idp_redeem_walks_past_a_name_holding_a_live_admin_row(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts
) -> None:
    # A redeem whose account write and revoke both failed left this row, with no account.
    cell_writes.admins[("acme", _base())] = True
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["subject"] == f"{_base()}-2"
    assert cell_writes.admins[("acme", f"{_base()}-2")] is True


async def test_an_idp_redeem_walks_past_an_inactive_account_of_the_email(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts
) -> None:
    # Deleted, its contact kept, not revoked: JIT walks past its name, and so does the redeem.
    identities.add("acme", _base(), "owner@x.com", active=False)
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["subject"] == f"{_base()}-2"
    assert cell_writes.admins == {("acme", f"{_base()}-2"): True}


@pytest.mark.parametrize("account", ["password", "revoked"])
async def test_an_idp_redeem_refuses_where_jit_would_not_make_an_account(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, account: str
) -> None:
    if account == "password":
        identities.add("acme", "owner", "owner@x.com", password=True)
    else:
        identities.add("acme", _base(), "owner@x.com", active=False)
        identities.revoked.add(_base())
    page = await _idp_redeem(directory)
    assert page.status_code == 409 and b"already had an account in this org" in page.body
    assert "/claimed" not in directory.calls
    assert cell_writes.accounts == [] and cell_writes.admins == {}


async def test_an_idp_redeem_racing_a_jit_sign_in_spends_nothing_and_its_retry_binds(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import jit

    walk = jit.free_name

    async def _jit_lands_after_the_walk(org: str, ident: str, base: str) -> Any:
        found, name = await walk(org, ident, base)
        identities.add(org, f"{base}-0a1b2c3d", ident)  # a random name, not the walked one
        return found, name

    monkeypatch.setattr(jit, "free_name", _jit_lands_after_the_walk)
    pending = {"org": "acme", "claim": await _made(directory), "claim_email": ""}
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 503 and b"Nothing was spent" in page.body
    assert "/claimed" not in directory.calls and cell_writes.accounts == []
    monkeypatch.setattr(jit, "free_name", walk)
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 200 and cell_writes.accounts == []
    assert cell_writes.admins == {("acme", f"{_base()}-0a1b2c3d"): True}


@pytest.mark.parametrize("after", ["reach", "accounts"])
async def test_an_idp_redeem_a_jit_sign_in_overtakes_spends_nothing_and_its_retry_binds(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    monkeypatch: pytest.MonkeyPatch,
    after: str,
) -> None:
    from server.auth import jit, sso_links

    module, name = (sso_links, "reaching") if after == "reach" else (jit, "accounts_naming")
    read = getattr(module, name)

    async def _jit_lands_after_the_read(*args: Any, **kw: Any) -> Any:
        found = await read(*args, **kw)
        if not identities.rows:
            identities.add("acme", _base(), "owner@x.com")
        return found

    monkeypatch.setattr(module, name, _jit_lands_after_the_read)
    pending = {"org": "acme", "claim": await _made(directory), "claim_email": ""}
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 503 and b"Nothing was spent" in page.body
    assert "/claimed" not in directory.calls and cell_writes.accounts == []
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 200 and cell_writes.accounts == []
    assert cell_writes.admins == {("acme", _base()): True}


async def test_an_idp_redeem_with_no_free_name_spends_nothing(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import jit

    monkeypatch.setattr(jit, "_JIT_RANDOM_TRIES", 0)
    for n in ["", *(f"-{i}" for i in range(2, jit._JIT_SUFFIX_TRIES + 2))]:
        identities.add("acme", _base() + n, "someone@x.com")
    page = await _idp_redeem(directory)
    assert page.status_code == 409 and b"No account name is free" in page.body
    assert b"Nothing was spent" in page.body
    assert "/claimed" not in directory.calls and cell_writes.accounts == []


async def test_an_idp_redeem_walks_past_a_name_holding_data_with_no_account(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, names: _Names
) -> None:
    names.taken.add(("acme", _base()))
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["subject"] == f"{_base()}-2"
    assert cell_writes.admins == {("acme", f"{_base()}-2"): True}


async def test_an_idp_redeem_takes_a_name_a_sign_up_refuses_as_jit_does(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts, names: _Names
) -> None:
    # A grant to the email's future SSO subject, made before it ever signed in: JIT
    # takes the name with it, and so does the redeem, at the walk and under the claims.
    names.empowered.add(("acme", _base()))
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["subject"] == _base()
    assert cell_writes.admins == {("acme", _base()): True}


@pytest.mark.parametrize("taken_by", ["data", "admin_row"])
async def test_an_idp_redeem_whose_name_is_taken_after_the_walk_spends_nothing(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    names: _Names,
    monkeypatch: pytest.MonkeyPatch,
    taken_by: str,
) -> None:
    from server.auth import jit

    walk = jit.free_name

    async def _taken_after_the_walk(org: str, ident: str, base: str) -> Any:
        found, name = await walk(org, ident, base)
        if taken_by == "data":
            names.taken.add((org, name))
        else:
            cell_writes.admins[(org, name)] = True
        return found, name

    monkeypatch.setattr(jit, "free_name", _taken_after_the_walk)
    pending = {"org": "acme", "claim": await _made(directory), "claim_email": ""}
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 503 and b"Nothing was spent" in page.body
    assert "/claimed" not in directory.calls and cell_writes.accounts == []
    monkeypatch.setattr(jit, "free_name", walk)
    page = await org_claims.finish_oidc(pending, "owner@x.com", "")
    assert page.status_code == 200, page.body
    [account] = cell_writes.accounts
    assert account["subject"] == f"{_base()}-2"


@pytest.mark.parametrize("first", ["jit", "redeem"])
async def test_jit_and_an_idp_redeem_pass_a_name_holding_data_alike(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    names: _Names,
    monkeypatch: pytest.MonkeyPatch,
    first: str,
) -> None:
    # The email's first name holds data with no account: whichever runs first, the
    # person's account is the next name, and the redeem makes it the org admin.
    from server.auth import jit

    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_org", "acme")
    monkeypatch.setattr(settings, "oidc_jit_email_domains", "")
    memory_claims(monkeypatch)  # the email's claim
    names.taken.add(("acme", _base()))
    if first == "jit":
        identity = await jit.jit_provision_for_email("owner@x.com")
        assert identity is not None and identity[0] == f"{_base()}-2"
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    if first == "redeem":
        identity = await jit.jit_provision_for_email("owner@x.com")
        assert identity is not None and identity[0] == f"{_base()}-2"
    [account] = cell_writes.accounts
    assert account["subject"] == f"{_base()}-2"
    assert cell_writes.admins == {("acme", f"{_base()}-2"): True}


async def test_an_idp_redeem_walk_reads_the_registry_and_asks_holds_state_once(
    directory: _Directory,
    identities: _Accounts,
    names: _Names,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The walk reads the name's registry row once and asks `jit.holds_state` once; only
    # the check under the sign-up claims reads the name again.
    from server.auth import jit

    read: list[tuple[str, str]] = []
    asked: list[tuple[str, str]] = []

    async def registry_row(org: str, namespace: str) -> dict[str, Any] | None:
        read.append((org, namespace))
        return await identities.registry_row(org, namespace)

    async def holds(org: str, namespace: str) -> bool:
        asked.append((org, namespace))
        return await names.holds(org, namespace)

    monkeypatch.setattr(jit, "registry_row", registry_row)
    monkeypatch.setattr(jit, "holds_state", holds)
    page = await _idp_redeem(directory)
    assert page.status_code == 200, page.body
    assert read == [("acme", _base())]
    assert asked == [("acme", _base())]
    assert names.checked_under == [[("acme", _base(), "owner@x.com")]]


async def test_jit_never_takes_a_name_holding_a_live_admin_row(
    directory: _Directory,
    cell_writes: _Cell,
    identities: _Accounts,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import jit

    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_org", "acme")
    monkeypatch.setattr(settings, "oidc_jit_email_domains", "")
    memory_claims(monkeypatch)  # the email's claim
    base = _base("ann@x.com")
    assert await jit.free_name("acme", "ann@x.com", base) == (jit.Name.FREE, base)
    # A redeem under the email's name whose account write and revoke both failed.
    claim = await _made(directory)
    found = await directory.claimable("acme")
    cell_writes.fail_account = cell_writes.fail_revoke = True
    await org_claims._redeem(found, claim, "", base, "ann@x.com", "")  # type: ignore[arg-type]
    cell_writes.fail_account = cell_writes.fail_revoke = False
    assert cell_writes.admins == {("acme", base): True}
    assert await jit.free_name("acme", "ann@x.com", base) == (jit.Name.FREE, f"{base}-2")
    identity = await jit.jit_provision_for_email("ann@x.com")
    assert identity is not None and identity[0] == f"{base}-2"
    signed_in = await login._org_admin(identity[0], "acme")
    assert signed_in is False and cell_writes.admins[("acme", base)] is True
    # A revoked row frees the name.
    await cell_writes.revoke("acme", base)
    assert await jit.free_name("acme", "ann@x.com", base) == (jit.Name.FREE, base)


async def test_jit_hands_out_no_name_whose_admin_row_it_cannot_read(
    identities: _Accounts, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import jit

    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_org", "acme")
    monkeypatch.setattr(settings, "oidc_jit_email_domains", "")
    memory_claims(monkeypatch)

    async def _unreadable(org: str, subject: str) -> bool:
        raise RuntimeError("the store is away")

    monkeypatch.setattr(org_admins, "is_admin", _unreadable)
    with pytest.raises(login.SignInUnavailable):
        await jit.jit_provision_for_email("ann@x.com")
    assert identities.rows == []


async def test_an_idp_redeem_of_a_self_service_claim_needs_its_email(
    directory: _Directory, cell_writes: _Cell, identities: _Accounts
) -> None:
    claim = await _made(directory, email="ann@x.com", nonce="n1")
    pending = {"org": "acme", "claim": claim, "claim_email": "ann@x.com"}
    page = await org_claims.finish_oidc(pending, "bob@x.com", "")
    assert page.status_code == 403 and cell_writes.accounts == []
    assert (await org_claims.finish_oidc(pending, "ANN@x.com", "")).status_code == 200


# -- the role at sign-in and refresh ----------------------------------------------------------


class _Revocations:
    """loom.revoked_tokens as the subject revocation path writes and reads it."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        return revocation_read(self.rows, sql, params)

    async def insert(self, table: str, rows: list[dict[str, Any]], *_a: Any, **_k: Any) -> None:
        assert table == "loom.revoked_tokens"
        self.rows += [dict(r) for r in rows]


@pytest.fixture
def revocations(monkeypatch: pytest.MonkeyPatch) -> _Revocations:
    store = _Revocations()
    monkeypatch.setattr("server.core.ch.get_client", lambda: store)
    memory_claims(monkeypatch)  # the cutoff's lease
    return store


async def test_removing_an_org_admin_ends_the_tokens_its_role_was_signed_into(
    directory: _Directory,
    cell_writes: _Cell,
    revocations: _Revocations,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cell, "gate_reason", lambda: "")  # the cell has read its rows
    from_now_on = revocation.from_now_on()
    monkeypatch.setattr(revocation, "from_now_on", lambda: from_now_on)  # the clock held
    await cell_writes.grant("acme", "ann")
    before = int(time.time()) - 60
    signed_in = mint_token("ann", "acme", ["ann"], ["org_admin"], issued_at=before)
    # Another org's account of the same name is another person's.
    elsewhere = mint_token("ann", "globex", ["ann"], ["org_admin"], issued_at=before)
    as_writer = mint_token("ann", "acme", ["ann"], ["writer"], issued_at=before)
    agent = mint_token("agent-1", "acme", ["ann"], ["org_admin"], issued_at=before, creator="ann")
    assert verify_token(signed_in).has_role(Role.ORG_ADMIN)
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, remove_org_admin="ann"))
        # A repeat answers the same, and at the same clock writes no second cutoff.
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, remove_org_admin="ann"))
        with pytest.raises(NotFoundError):
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, remove_org_admin="bob")
            )
    for token in (signed_in, agent):
        with pytest.raises(TokenError, match="org_admin role in its org was removed"):
            verify_token(token)
    assert verify_token(elsewhere).has_role(Role.ORG_ADMIN)
    assert verify_token(as_writer).has_role(Role.WRITER)
    later = mint_token("ann", "acme", ["ann"], ["org_admin"], issued_at=int(time.time()) + 10)
    assert verify_token(later).has_role(Role.ORG_ADMIN)  # a token minted after the removal
    assert len(revocations.rows) == 1


async def test_a_repeated_removal_moves_the_cutoff_later_never_earlier(
    directory: _Directory,
    cell_writes: _Cell,
    revocations: _Revocations,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retry's revoke answers the stored revocation time, but its cutoff comes from its
    own clock, after the first revoke was seen."""
    now = datetime.now(UTC)
    await cell_writes.grant("acme", "ann")
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        for at in (now, now + timedelta(seconds=30), now):
            cutoff = revocation.past_every_token_before(at)
            monkeypatch.setattr(revocation, "from_now_on", lambda cutoff=cutoff: cutoff)
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, remove_org_admin="ann")
            )
    cutoffs = [r["issued_before"] for r in revocations.rows]
    assert len(cutoffs) == 2 and cutoffs[1] - cutoffs[0] == timedelta(seconds=30)


@pytest.fixture
def accounts(monkeypatch: pytest.MonkeyPatch) -> set[tuple[str, str]]:
    """The (org, subject) pairs holding an account: ann and bob of acme."""
    from server.identity.store import namespaces as namespaces_repo

    held = {("acme", "ann"), ("acme", "bob")}

    async def _holds(org: str, subject: str, **_: Any) -> bool:
        return (org, subject) in held

    monkeypatch.setattr(namespaces_repo, "holds_account", _holds)
    return held


async def test_a_platform_admin_makes_an_account_of_the_org_an_org_admin(
    directory: _Directory, cell_writes: _Cell, accounts: set[tuple[str, str]]
) -> None:
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, add_org_admin="bob"))
        # A name with no account would keep the next sign-up from taking it: refused.
        with pytest.raises(NotFoundError, match="holds no account"):
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, add_org_admin="nobody")
            )
        with pytest.raises(ValidationError, match="one change"):
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, add_org_admin="ann", remove_org_admin="bob")
            )
    assert cell_writes.admins == {("acme", "bob"): True}
    granted = [kw for e, kw in cell_writes.events if e == "org_admin.granted"]
    assert [(kw["org"], kw["namespace"], kw["subject"]) for kw in granted] == [
        ("acme", "-", {"subject": "bob"})
    ]
    assert granted[0]["actor"].endswith(ADMIN.subject)


def _org_admin(org: str = "acme", **fields: Any) -> Any:
    import dataclasses

    auth = principal(
        Role.ORG_ADMIN, org=org, namespaces=("ann",), subject="ann", service_account=False
    )
    return dataclasses.replace(auth, **fields)


async def test_an_org_admin_adds_and_removes_the_org_admins_of_its_own_org(
    directory: _Directory,
    cell_writes: _Cell,
    revocations: _Revocations,
    accounts: set[tuple[str, str]],
) -> None:
    from server.identity.api.models_org_admins import OrgAdminChangeInput
    from server.identity.app import org_admin_changes as changes

    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
    await cell_writes.grant("acme", "ann")
    with acting_as(_org_admin()):
        added = await changes.handle_add(OrgAdminChangeInput(org="acme", subject="bob"))
        assert added.is_org_admin and cell_writes.admins[("acme", "bob")]
        removed = await changes.handle_remove(OrgAdminChangeInput(org="acme", subject="bob"))
        assert not removed.is_org_admin and not cell_writes.admins[("acme", "bob")]
        assert len(revocations.rows) == 1  # bob's org_admin tokens end
        with pytest.raises(NotFoundError, match="holds no account"):
            await changes.handle_add(OrgAdminChangeInput(org="acme", subject="nobody"))
        # The org's last org admin stays: nothing is revoked, no token ends.
        with pytest.raises(PreconditionFailedError) as last:
            await changes.handle_remove(OrgAdminChangeInput(org="acme", subject="ann"))
    assert last.value.extra["reason"] == "last_org_admin"
    assert cell_writes.admins[("acme", "ann")] and len(revocations.rows) == 1
    # A platform admin, as the org ops let it, removes the last one with org.update.
    with acting_as(ADMIN):
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, remove_org_admin="ann"))
    assert not cell_writes.admins[("acme", "ann")]


@pytest.mark.parametrize(
    "caller",
    ["another org", "every org", "third-party session", "scoped", "namespace admin"],
)
async def test_only_an_org_admin_of_the_org_signed_in_itself_changes_its_org_admins(
    directory: _Directory, cell_writes: _Cell, accounts: set[tuple[str, str]], caller: str
) -> None:
    from server.core.errors import AuthInsufficientError
    from server.identity.api.models_org_admins import OrgAdminChangeInput
    from server.identity.app import org_admin_changes as changes

    auth = {
        "another org": _org_admin(org="globex"),
        "every org": _org_admin(org="*"),
        "third-party session": _org_admin(session_id="client-session"),
        "scoped": _org_admin(ns_roles=(("ann", "admin"),)),
        "namespace admin": _org_admin(roles=(Role.ADMIN,)),
    }[caller]
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
    with acting_as(auth):
        for handle in (changes.handle_add, changes.handle_remove):
            with pytest.raises(AuthInsufficientError):
                await handle(OrgAdminChangeInput(org="acme", subject="bob"))
    assert cell_writes.admins == {}
    # A platform admin changes them in any org.
    with acting_as(ADMIN):
        await changes.handle_add(OrgAdminChangeInput(org="acme", subject="bob"))
    assert cell_writes.admins == {("acme", "bob"): True}


async def test_an_org_on_another_cell_has_its_org_admins_changed_there(
    directory: _Directory, cell_writes: _Cell, accounts: set[tuple[str, str]]
) -> None:
    from server.identity.api.models_org_admins import OrgAdminChangeInput
    from server.identity.app import org_admin_changes as changes

    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
    directory.rows["acme"]["cell"] = "c2"
    for auth in (ADMIN, _org_admin()):
        with acting_as(auth), pytest.raises(PreconditionFailedError) as refused:
            await changes.handle_add(OrgAdminChangeInput(org="acme", subject="bob"))
        assert refused.value.extra["reason"] == "cell"
    assert cell_writes.admins == {}


async def test_a_postgres_deployment_with_no_router_keeps_no_org_admins_to_change(
    directory: _Directory, cell_writes: _Cell, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.identity.api.models_org_admins import OrgAdminChangeInput
    from server.identity.app import org_admin_changes as changes

    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(pg, "enabled", lambda: True)
    with acting_as(_org_admin()), pytest.raises(OrgRegistryUnavailableError):
        await changes.handle_add(OrgAdminChangeInput(org="acme", subject="bob"))
    assert cell_writes.admins == {}


async def test_an_org_admin_row_gives_org_admin_until_it_is_revoked(
    directory: _Directory,
    cell_writes: _Cell,
    revocations: _Revocations,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _widen(subject: str, org: str, namespaces: list[str]) -> list[str]:
        return namespaces

    monkeypatch.setattr(login, "widen_with_restricted_grants", _widen)
    await cell_writes.grant("acme", "ann")
    signed_in = await login._with_restricted_grants(("ann", "acme", ["ann"], ["writer"]))
    assert signed_in[3] == ["org_admin"]
    # A platform admin keeps platform_admin.
    kept = await login._with_restricted_grants(("ann", "acme", ["ann"], ["platform_admin"]))
    assert kept[3] == ["platform_admin"]

    class _CH:
        async def query_one(self, *_a: Any, **_k: Any) -> dict[str, Any]:
            return {"accounts": 1, "verified_email": ""}

    monkeypatch.setattr(login, "get_client", lambda: _CH())
    assert await login.refreshed_roles("ann", "acme", ["org_admin"]) == ["org_admin"]
    assert (await login.roles_at_issue("ann", "acme", ["org_admin"]))[0] == ["org_admin"]
    first = await login._with_restricted_grants(("ann", "acme", ["ann"], ["writer"]))
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        await handlers.handle_update(OrgUpdateInput(name="acme", version=1, remove_org_admin="ann"))
    assert first[3] == ["org_admin"]
    # A refresh keeps the role its grant carried, and its mint reads the row again.
    assert await login.refreshed_roles("ann", "acme", ["org_admin"]) == ["org_admin"]
    assert (await login.roles_at_issue("ann", "acme", ["org_admin"]))[0] == ["writer"]
    # A refresh never promotes.
    await cell_writes.grant("acme", "ann")
    assert await login.refreshed_roles("ann", "acme", ["writer"]) == ["writer"]
    assert (await login.roles_at_issue("ann", "acme", ["writer"]))[0] == ["writer"]


async def test_a_reissued_claim_on_a_claimed_org_adds_a_second_org_admin(
    directory: _Directory, cell_writes: _Cell
) -> None:
    claim = await _made(directory)
    found = await directory.claimable("acme")
    await org_claims._redeem(found, claim, "", "ann", "ann@x.com", "h")  # type: ignore[arg-type]
    _row, again = await org_claims.reissue("acme", directory.rows["acme"]["version"], "actor")
    found = await directory.claimable("acme")
    await org_claims._redeem(found, again, "", "bob", "bob@x.com", "h")  # type: ignore[arg-type]
    assert cell_writes.admins == {("acme", "ann"): True, ("acme", "bob"): True}


CELL_2 = ("eu-2", "eu-2.loom.example")
CELL_2_CLAIM_URL = "https://eu-2.loom.example/org/claim"


async def test_a_create_placed_on_a_later_cell_answers_that_cells_claim_url(
    directory: _Directory,
) -> None:
    directory.place_on = CELL_2
    with acting_as(ADMIN):
        made = await handlers.handle_create(OrgCreateInput(name="acme"))
        again = await handlers.handle_create(OrgCreateInput(name="acme"))
    assert made.cell == "eu-2" and made.claim_url == CELL_2_CLAIM_URL
    assert again.owner_claim == made.owner_claim and again.claim_url == CELL_2_CLAIM_URL
    # Every create of this build lets the router place it on any cell.
    assert [b["any_cell"] for b in directory.bodies if "display_name" in b] == [True, True]


async def test_the_first_cell_reissues_the_claim_of_an_org_on_a_later_cell(
    directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory.place_on = CELL_2
    with acting_as(ADMIN):
        made = await handlers.handle_create(OrgCreateInput(name="acme"))
        reissued = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, reissue_owner_claim=True)
        )
        renamed = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=2, display_name="Acme")
        )
    assert reissued.owner_claim_version == 2 and reissued.claim_url == CELL_2_CLAIM_URL
    assert renamed.claim_url == CELL_2_CLAIM_URL
    # Cell 2's landing compares the hash of its synced copy: the first cell's claim passes.
    found = await directory.claimable("acme")
    assert found is not None and found.admits(reissued.owner_claim)
    assert not found.admits(made.owner_claim)
    # A replay after a rotation of the first cell's root secret reissues it too.
    directory.rows["acme"].update(owner_claim_version=1, claimed_at=None)
    directory.rows["acme"]["owner_claim_sha256"] = org_admins.stored_hash(made.owner_claim, "acme")
    monkeypatch.setattr(settings, "jwt_secret", "t" * 40)
    with acting_as(ADMIN):
        replayed = await handlers.handle_create(OrgCreateInput(name="acme"))
    assert replayed.owner_claim_version == 2 and replayed.claim_url == CELL_2_CLAIM_URL
    found = await directory.claimable("acme")
    assert found is not None and found.admits(replayed.owner_claim)


async def test_remove_org_admin_of_an_org_on_a_later_cell_names_that_cell_and_its_host(
    directory: _Directory,
    cell_writes: _Cell,
    revocations: _Revocations,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    directory.place_on = CELL_2
    await cell_writes.grant("acme", "ann")
    with acting_as(ADMIN):
        await handlers.handle_create(OrgCreateInput(name="acme"))
        with pytest.raises(PreconditionFailedError, match="'eu-2'.* at eu-2.loom.example"):
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, remove_org_admin="ann")
            )
    assert cell_writes.admins == {("acme", "ann"): True}
    # Cell 2 serves it to its own platform admin, at the org's version.
    monkeypatch.setattr(settings, "cell", "eu-2")
    monkeypatch.setattr(cell, "is_first", lambda: False)
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    with acting_as(ADMIN):
        removed = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, remove_org_admin="ann")
        )
        # Every other org op stays the first cell's.
        with pytest.raises(OrgRegistryUnavailableError):
            await handlers.handle_update(
                OrgUpdateInput(name="acme", version=1, reissue_owner_claim=True)
            )
    assert removed.cell == "eu-2" and cell_writes.admins == {("acme", "ann"): False}


def test_a_cell_of_the_build_before_reads_a_row_carrying_host_unchanged() -> None:
    from server.identity.store import org_replica

    at = datetime.now(UTC).isoformat()
    row = {
        "org": "acme",
        "state": "active",
        "display_name": "Acme",
        "legacy_name": False,
        "origin": "admin",
        "version": 1,
        "owner_claim_version": 0,
        "cell": "eu-2",
        "created_at": at,
        "updated_at": at,
        "owner_claim_expires_at": None,
        "claimed_at": None,
        "request_hash": None,
        "owner_claim_sha256": None,
    }
    with_host = {**row, "host": "eu-2.loom.example"}
    assert handlers._org(with_host) == handlers._org(row)
    assert org_replica.stored(with_host) == org_replica.stored(row)


# -- self-service sign-up ---------------------------------------------------------------------


def test_the_sign_up_settings_default_off_and_postgres_boot_needs_a_router(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert type(settings).model_fields["self_signup_new_org"].default is False
    monkeypatch.setattr(settings, "self_signup_new_org", True)
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    assert "LOOM_SELF_SIGNUP_NEW_ORG" in cell.settings_problem()
    # With no router under the ClickHouse authority the deployment keeps its own directory.
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    assert cell.settings_problem() == ""


def test_an_sso_deployment_with_org_sign_up_on_passes_the_bind_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "oauth_login_provider", "oidc")
    monkeypatch.setattr(settings, "self_signup", "off")
    monkeypatch.setattr(settings, "self_signup_new_org", True)
    assert not settings.signup_open_without_trust_network()
    monkeypatch.setattr(settings, "oauth_login_provider", "password")
    monkeypatch.setattr(settings, "self_signup", "open")
    monkeypatch.setattr(settings, "identity_provider", "")
    assert settings.signup_open_without_trust_network()


def test_the_mailbox_key_folds_tags_case_and_ignored_dots() -> None:
    key = org_signup.mailbox_key
    assert key("Ann+1@x.com") == key("ann+2@X.com") == "ann@x.com"
    assert key("A.n.n+work@googlemail.com") == key("ann@gmail.com") == "ann@gmail.com"
    assert key("a.nn@x.com") != key("ann@x.com")  # x.com does not ignore dots
    # A fact about those providers, pinned.
    assert org_signup.DOT_BLIND_DOMAINS == {"gmail.com": "gmail.com", "googlemail.com": "gmail.com"}


def test_an_attempt_key_is_stored_only_as_an_hmac(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "jwt_secret", "s" * 40)
    digest = attempts._digest("ann@x.com")
    assert "ann" not in digest and digest != hashlib.sha256(b"ann@x.com").hexdigest()


def test_the_request_hash_covers_name_display_name_origin_and_nonce_not_the_email() -> None:
    one = org_names.request_hash("acme", "Acme", "self_service", "n1")
    assert one != org_names.request_hash("acme", "Acme", "self_service", "n2")
    # The admin create's hash is unchanged by the optional fourth field.
    assert org_names.request_hash("acme", "Acme", "admin") == org_names.request_hash(
        "acme", "Acme", "admin", ""
    )


class _Attempts:
    """loom.auth_attempts on a list, in either store: every (kind, key digest)'s count,
    the windows ignored."""

    def __init__(self) -> None:
        self.rows: list[tuple[str, str]] = []

    async def tallies(self, gates: list[Any], *, released: bool) -> dict[tuple[str, str], int]:
        windows = {g.window_s for g, _ in gates}
        if len(windows) != 1:
            raise ValueError("limits counted together share one window")
        return {pair: self.rows.count(pair) for pair in set(self.rows)}

    async def insert(self, kinds_keys: list[tuple[str, str]], _at: Any) -> None:
        self.rows += [(kind, attempts._digest(key)) for kind, key in kinds_keys]

    async def insert_digests(self, pairs: list[tuple[str, str]], at: Any = None) -> datetime:
        """The Postgres store's insert: the pairs come digested."""
        self.rows += list(pairs)
        return datetime.now(UTC)

    def of(self, kind: str) -> int:
        return sum(1 for k, _ in self.rows if k == kind)


@pytest.fixture
def signup(
    directory: _Directory, monkeypatch: pytest.MonkeyPatch
) -> tuple[_Attempts, list[str], list[int]]:
    from server.observability import metrics

    counted = _Attempts()
    monkeypatch.setattr(attempts, "_tallies", counted.tallies)
    monkeypatch.setattr(attempts, "_insert", counted.insert)
    monkeypatch.setattr(attempts.pg_attempts, "insert", counted.insert_digests)

    async def _admit_new(*_a: Any) -> bool:
        return True  # the process's new-key budget is not what these tests count

    monkeypatch.setattr(attempts, "admit_new", _admit_new)
    monkeypatch.setattr(attempts, "_at", lambda: None)
    monkeypatch.setattr(attempts, "_known_over", attempts.TtlCache(1.0, name="t", maxsize=10))
    monkeypatch.setattr(settings, "self_signup_new_org", True)
    monkeypatch.setattr(settings, "self_signup", "off")
    monkeypatch.setattr(settings, "oauth_login_provider", "password")
    monkeypatch.setattr(settings, "smtp_url", "smtp://mail.example")
    monkeypatch.setattr(settings, "mail_from", "loom@example.com")
    monkeypatch.setattr(settings, "org_default_max_memories", 1000)
    monkeypatch.setattr(settings, "org_default_max_documents", 100)
    sent: list[str] = []

    async def _send(to: str, *, org: str, url: str) -> bool:
        sent.append(url)
        return True

    monkeypatch.setattr(mail, "send_org_signup", _send)
    created: list[int] = []
    monkeypatch.setattr(metrics, "record_org_signup", lambda: created.append(1))
    real_ask = directory.ask

    async def _ask(org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        if path.endswith("/placement"):
            return {"cell": "eu-1" if kw["params"]["org"] in directory.rows else None}
        return await real_ask(org, what, method, path, **kw)

    monkeypatch.setattr(tenancy, "ask_router", _ask)
    return counted, sent, created


def _token(url: str) -> str:
    return parse_qs(urlsplit(url).query)["token"][0]


def test_with_org_sign_up_off_its_routes_answer_404(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "self_signup_new_org", False)
    client = _client()
    body = {"org": "acme", "email": "ann@x.com"}
    assert client.post("/v1/auth/org-signup", json=body).json()["detail"]["code"] == (
        "ORG_SIGNUP_DISABLED"
    )
    assert client.get("/org/signup/verify?token=x").status_code == 404


def test_without_mail_a_sign_up_answers_503(signup: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "smtp_url", "")
    r = _client().post("/v1/auth/org-signup", json={"org": "acme", "email": "ann@x.com"})
    assert r.status_code == 503 and r.json()["detail"]["code"] == "MAIL_UNAVAILABLE"


def test_on_the_first_cell_a_sign_up_needs_both_default_limits(
    directory: _Directory, signup: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cell runs under the Postgres authority and holds every org it signs up to the
    default limits, so both must be set; turning one to 0 at runtime closes the link send
    and the verified POST at once."""
    _counted, sent, _created = signup
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    client = _client()
    r = client.post("/v1/auth/org-signup", json={"org": "acme", "email": "ann@x.com"})
    assert r.status_code == 202
    monkeypatch.setattr(settings, "org_default_max_documents", 0)
    again = client.post("/v1/auth/org-signup", json={"org": "beta", "email": "ann@x.com"})
    assert again.status_code == 503
    detail = again.json()["detail"]
    assert detail["code"] == "ORG_SIGNUP_NEEDS_QUOTA"
    assert "LOOM_ORG_DEFAULT_MAX_MEMORIES" in detail["message"]
    assert "LOOM_ORG_DEFAULT_MAX_DOCUMENTS" in detail["message"]
    verified = client.post("/org/signup/verify", data={"token": _token(sent[0])})
    assert verified.status_code == 503 and directory.rows == {}


def test_a_verified_link_creates_the_org_once_and_its_replay_counts_nothing(
    directory: _Directory, signup: Any
) -> None:
    counted, sent, created = signup
    client = _client()
    r = client.post("/v1/auth/org-signup", json={"org": "acme", "email": "Ann@x.com"})
    assert r.status_code == 202 and directory.rows == {}  # nothing before the link's POST
    assert "@x.com" not in unquote(sent[0])  # sealed: a URL log holds no email
    token = _token(sent[0])
    assert client.get("/org/signup/verify", params={"token": token}).status_code == 200
    assert directory.rows == {}  # the GET writes nothing
    first = client.post("/org/signup/verify", data={"token": token})
    assert first.status_code == 200 and directory.rows["acme"]["origin"] == "self_service"
    counts = list(counted.rows)
    second = client.post("/org/signup/verify", data={"token": token})
    claim = first.text.split("<code>")[1].split("</code>")[0]
    # Only the POST that created the org shows the claim: a log reader's replay gets none.
    assert second.status_code == 200 and claim not in second.text
    assert counted.rows == counts and created == [1]
    # No directory column holds the email or an unkeyed hash of it, and each write names
    # the sign-up as its actor, never the person: the router audits the actor.
    row = directory.rows["acme"]
    assert all("ann" not in value.lower() for value in row.values() if isinstance(value, str))
    assert hashlib.sha256(b"ann@x.com").digest() not in row.values()
    assert {b["actor"] for b in directory.bodies if "actor" in b} == {org_signup._ACTOR}
    found = asyncio.run(directory.claimable("acme"))
    assert found is not None and found.admits(claim, "ann@x.com")
    # A platform admin's reissue survives a replay of the link.
    asyncio.run(org_claims.reissue("acme", directory.rows["acme"]["version"], "admin"))
    assert client.post("/org/signup/verify", data={"token": token}).status_code == 200
    assert directory.rows["acme"]["owner_claim_version"] == 2


def test_a_sign_up_placed_on_a_later_cell_links_to_that_cells_claim_form(
    directory: _Directory, signup: Any
) -> None:
    directory.place_on = CELL_2
    token = org_signup.link_token("acme", "Acme", "ann@x.com")
    page = _client().post("/org/signup/verify", data={"token": token})
    claim = page.text.split("<code>")[1].split("</code>")[0]
    # A form posting across sites is refused there: the page links to cell 2's form, which
    # takes the claim and posts to its own host, and carries no claim in the link.
    assert page.status_code == 200 and f'href="{CELL_2_CLAIM_URL}"' in page.text
    assert "<form" not in page.text and "ann@x.com" in page.text
    found = asyncio.run(directory.claimable("acme"))
    assert found is not None and found.admits(claim, "ann@x.com")


def test_a_second_link_for_one_name_answers_org_exists(directory: _Directory, signup: Any) -> None:
    _counted, sent, _created = signup
    client = _client()
    for email in ("ann@x.com", "bob@y.com"):
        client.post("/v1/auth/org-signup", json={"org": "acme", "email": email})
    assert client.post("/org/signup/verify", data={"token": _token(sent[0])}).status_code == 200
    assert client.post("/org/signup/verify", data={"token": _token(sent[1])}).status_code == 409
    # A name already placed is refused before any mail.
    r = client.post("/v1/auth/org-signup", json={"org": "acme", "email": "cy@z.com"})
    assert r.json()["detail"]["code"] == "ORG_EXISTS" and len(sent) == 2


def test_the_sixth_org_for_one_mailbox_answers_429_and_leaves_the_link_usable(
    directory: _Directory, signup: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    counted, _sent, _created = signup
    client = _client()
    for n in range(5):
        token = org_signup.link_token(f"org-{n}", f"org-{n}", f"ann+{n}@x.com")
        assert client.post("/org/signup/verify", data={"token": token}).status_code == 200
    token = org_signup.link_token("org-5", "org-5", "a.n.n+5@x.com".replace(".", "", 2))
    assert client.post("/org/signup/verify", data={"token": token}).status_code == 429
    assert "org-5" not in directory.rows
    # Refused at the first count: nothing recorded under the daily limits for it.
    assert counted.of("signup.org.identity") == 5
    monkeypatch.setattr(settings, "self_signup_orgs_per_identity", 0)
    assert client.post("/org/signup/verify", data={"token": token}).status_code == 200


def test_the_domain_limit_skips_shared_mail_domains(
    directory: _Directory, signup: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "self_signup_orgs_per_domain", 2)
    client = _client()
    for n, domain in enumerate(["corp.com", "corp.com", "corp.com"]):
        token = org_signup.link_token(f"c-{n}", f"c-{n}", f"p{n}@{domain}")
        status = client.post("/org/signup/verify", data={"token": token}).status_code
        assert status == (200 if n < 2 else 429)
    for n in range(3):
        token = org_signup.link_token(f"g-{n}", f"g-{n}", f"p{n}@gmail.com")
        assert client.post("/org/signup/verify", data={"token": token}).status_code == 200
    # A domain the list names, in any case and spacing, is passed over too.
    monkeypatch.setattr(settings, "self_signup_shared_email_domains", "gmail.com, Corp.com")
    token = org_signup.link_token("c-3", "c-3", "p3@corp.com")
    assert client.post("/org/signup/verify", data={"token": token}).status_code == 200


def test_under_sso_a_verified_link_for_an_email_with_an_account_creates_no_org(
    directory: _Directory, signup: Any, identities: _Accounts, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "oauth_login_provider", "oidc")
    identities.add("dev", "u-ann", "ann@x.com")
    token = org_signup.link_token("acme", "acme", "ann@x.com")
    page = _client().post("/org/signup/verify", data={"token": token})
    assert page.status_code == 409 and directory.rows == {}


def test_a_link_that_does_not_open_or_is_past_its_expiry_creates_nothing(
    directory: _Directory, signup: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    token = org_signup.link_token("acme", "acme", "ann@x.com")
    middle = len(token) // 2
    forged = token[:middle] + ("A" if token[middle] != "A" else "B") + token[middle + 1 :]
    client = _client()
    assert client.post("/org/signup/verify", data={"token": forged}).status_code == 400
    monkeypatch.setattr(org_signup.time, "time", lambda: 10**12)
    assert client.post("/org/signup/verify", data={"token": token}).status_code == 400
    assert directory.rows == {}


# -- the router's routes ------------------------------------------------------------------------


def _routes() -> TestClient:
    from starlette.applications import Starlette
    from starlette.routing import Route

    from server.router.org_routes import OrgRoutes

    # Each body here is refused before the cell's credential is read.
    routes = OrgRoutes(None, lambda _cell: "")  # type: ignore[arg-type]
    at = "/cells/v1/cells/{cell}/orgs"
    return TestClient(
        Starlette(
            routes=[
                Route(f"{at}/create", routes.create, methods=["POST"]),
                Route(f"{at}/update", routes.update, methods=["POST"]),
            ]
        )
    )


def test_the_router_refuses_a_bad_nonce_and_names_a_bad_display_names_reason() -> None:
    client = _routes()
    body = {"name": "acme", "display_name": "Acme", "origin": "admin", "actor": "a"}
    r = client.post("/cells/v1/cells/eu-1/orgs/create", json={**body, "nonce": "n" * 65})
    assert r.status_code == 400 and "nonce" in r.json()["error"]
    r = client.post("/cells/v1/cells/eu-1/orgs/create", json={**body, "nonce": None})
    assert r.status_code == 400
    update = {"name": "acme", "version": 1, "actor": "a", "display_name": 7}
    r = client.post("/cells/v1/cells/eu-1/orgs/update", json=update)
    assert r.status_code == 400 and "display_name is text" in r.json()["error"]


def test_the_router_takes_every_create_a_first_cell_sends_and_any_cell_beside_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from starlette.applications import Starlette
    from starlette.routing import Route

    from server.router import orgs
    from server.router.org_routes import OrgRoutes

    class _Router:
        async def authenticated(self, request: Any, name: str) -> str:
            return "presented"

    seen: list[bool] = []

    async def _create(cell: str, presented: str, **kw: Any) -> dict[str, Any]:
        seen.append(kw["any_cell"])
        return {"org": kw["name"]}

    monkeypatch.setattr(orgs, "create", _create)
    routes = OrgRoutes(_Router(), lambda _cell: "")  # type: ignore[arg-type]
    at = "/cells/v1/cells/{cell}/orgs/create"
    client = TestClient(Starlette(routes=[Route(at, routes.create, methods=["POST"])]))
    url = "/cells/v1/cells/eu-1/orgs/create"
    before = {"name": "acme", "display_name": "Acme", "origin": "admin", "actor": "a"}
    claimed = {**before, "nonce": "", "owner_claim_sha256": "00" * 32, "owner_claim_ttl_s": 60}
    for body in (before, claimed, {**claimed, "any_cell": True}, {**claimed, "any_cell": False}):
        assert client.post(url, json=body).status_code == 200, body
    # A first cell of the build before sends no any_cell: its creates stay on the first cell.
    assert seen == [False, False, True, False]
    assert client.post(url, json={**claimed, "any_cell": "yes"}).status_code == 400
    assert client.post(url, json={**claimed, "host": "eu-2.example"}).status_code == 400
    assert len(seen) == 4


def test_the_router_takes_a_carry_with_or_without_the_claim_columns() -> None:
    from server.router import org_routes

    before = {
        "org": "acme",
        "version": 3,
        "display_name": "Acme",
        "legacy_name": False,
        "origin": "admin",
    }
    # A cell of the build before owner claims posts no claim column.
    assert org_routes._carried(dict(before)) == before
    claim = {
        "owner_claim_sha256": None,
        "owner_claim_expires_at": None,
        "owner_claim_version": 1,
        "claimed_at": datetime.now(UTC).isoformat(),
    }
    assert org_routes._carried({**before, **claim}) == {**before, **claim}
    # Some claim columns but not all is malformed.
    assert org_routes._carried({**before, "owner_claim_version": 1}) is None


# -- with no router -------------------------------------------------------------------------


async def test_with_no_router_under_clickhouse_the_org_ops_and_claims_stay_local(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ClickHouse-only default serves the org ops, the claim landing and the org sign-up
    from its own directory (tests/integration/test_org_owner_claims_ch.py runs it on a real
    ClickHouse) and never calls a router; a Postgres deployment with no router refuses."""
    from server.auth import local_orgs

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "jwt_secret", "s" * 40)

    async def _no_router(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("no router to call")

    monkeypatch.setattr(tenancy, "ask_router", _no_router)
    created: list[tuple[str, str]] = []
    rows: dict[str, dict[str, Any]] = {}

    async def _create(name: str, shown: str, origin: str, actor: str, **kw: Any) -> Any:
        created.append((name, origin))
        now = datetime.now(UTC)
        rows[name] = local_orgs.answer(
            {
                "org": name,
                "display_name": shown,
                "origin": origin,
                "request_hash": "00",
                "owner_claim_sha256": kw["claim_hash"].hex(),
                "owner_claim_expires_at": now + timedelta(hours=1),
                "owner_claim_version": 1,
                "claimed_at": None,
                "created_at": now,
                "updated_at": now,
                "version": 1,
                "state": "active",
                "suspended_at": None,
                "deleting_at": None,
                "deleted_at": None,
            }
        )
        return rows[name]

    async def _get(org: str) -> dict[str, Any]:
        if org not in rows:
            raise NotFoundError(f"the org directory has no org {org!r}")
        return rows[org]

    async def _update(name: str, version: int, actor: str, **kw: Any) -> dict[str, Any]:
        row = {**rows[name], "version": version + 1}
        if kw["display_name"] is not None:
            row["display_name"] = kw["display_name"]
        if kw["claim"] is not None:
            row["owner_claim_sha256"] = kw["claim"][0].hex()
            row["owner_claim_version"] = kw["claim"][1]
        rows[name] = row
        return row

    monkeypatch.setattr(local_orgs, "create", _create)
    monkeypatch.setattr(local_orgs, "get", _get)
    monkeypatch.setattr(local_orgs, "update", _update)
    monkeypatch.setattr(settings, "public_base_url", "https://loom.example/")
    with acting_as(ADMIN):
        made = await handlers.handle_create(OrgCreateInput(name="acme"))
        reissued = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=1, reissue_owner_claim=True)
        )
        renamed = await handlers.handle_update(
            OrgUpdateInput(name="acme", version=2, display_name="Acme")
        )
    assert created == [("acme", "admin")] and made.owner_claim and made.cell == ""
    assert reissued.owner_claim and reissued.owner_claim_version == 2
    assert renamed.version == 3 and renamed.display_name == "Acme"
    # A local row carries no host: every claim URL is the deployment's own.
    for answered in (made, reissued, renamed):
        assert answered.claim_url == "https://loom.example/org/claim"

    async def _claimable(org: str) -> None:
        return None

    monkeypatch.setattr(local_orgs, "claimable", _claimable)
    no_failed = attempts.Attempts.blocked

    async def _never(self: Any, key: str) -> bool:
        return False

    async def _record(self: Any, key: str) -> None:
        return None

    monkeypatch.setattr(attempts.Attempts, "blocked", _never)
    monkeypatch.setattr(attempts.Attempts, "record", _record)
    landing = _client().post("/org/claim", data={"org": "acme", "claim": made.owner_claim})
    assert landing.status_code == 404 and "does not match an org here" in landing.text
    monkeypatch.setattr(attempts.Attempts, "blocked", no_failed)
    monkeypatch.setattr(settings, "self_signup_new_org", True)
    monkeypatch.setattr(settings, "smtp_url", "")
    # No memories or documents limit holds here, so none needs to be set.
    monkeypatch.setattr(settings, "org_default_max_memories", 0)
    monkeypatch.setattr(settings, "org_default_max_documents", 0)
    signup = _client().post("/v1/auth/org-signup", json={"org": "acme", "email": "a@x.com"})
    assert signup.json()["detail"]["code"] == "MAIL_UNAVAILABLE"  # served, not 404
    # A verified link's page carries the claim in a form posting to this host's landing.
    monkeypatch.setattr(settings, "smtp_url", "smtp://mail.example")
    monkeypatch.setattr(settings, "mail_from", "loom@example.com")

    async def _admitted(email: str, address: str) -> None:
        return None

    monkeypatch.setattr(org_signup, "_admitted", _admitted)
    token = org_signup.link_token("beta", "Beta", "ann@x.com")
    page = _client().post("/org/signup/verify", data={"token": token})
    assert page.status_code == 200 and created[-1] == ("beta", "self_service")
    assert '<form method="post" action="/org/claim">' in page.text
    assert "Claim it now" in page.text and "href=" not in page.text
    monkeypatch.setattr(settings, "smtp_url", "")
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    signup = _client().post("/v1/auth/org-signup", json={"org": "acme", "email": "a@x.com"})
    assert signup.json()["detail"]["code"] == "ORG_SIGNUP_DISABLED"
    with acting_as(ADMIN), pytest.raises(OrgRegistryUnavailableError):
        await handlers.handle_create(OrgCreateInput(name="acme"))


async def test_with_no_router_under_clickhouse_a_cross_site_claim_post_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The landing's form posts to its own host on every process; the web gate refuses a
    cross-site post to it before the route runs, so no directory is read."""
    from server.auth import local_orgs
    from server.main import attach_browser_middleware

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    monkeypatch.setattr(settings, "public_base_url", "https://loom.example")
    monkeypatch.setattr(settings, "cors_origins", "")

    async def _no_directory(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("no directory read")

    monkeypatch.setattr(local_orgs, "claimable", _no_directory)
    monkeypatch.setattr(tenancy, "ask_router", _no_directory)
    app = FastAPI()
    attach_browser_middleware(app)
    org_claims.attach(app)
    client = TestClient(app, base_url="https://loom.example")
    form = {"org": "acme", "claim": "c"}
    for headers in (
        {"Origin": "null", "Sec-Fetch-Site": "cross-site"},
        {"Origin": "https://evil.example"},
        {"Sec-Fetch-Site": "same-site"},
    ):
        r = client.post("/org/claim", data=form, headers=headers)
        assert r.status_code == 403, headers
        assert r.json()["detail"]["code"] == "CROSS_SITE_REQUEST"


@pytest.mark.parametrize("first", [True, False, None])
def test_a_cell_refuses_a_cross_site_claim_post_whichever_cell_it_is(
    monkeypatch: pytest.MonkeyPatch, first: bool | None
) -> None:
    from starlette.requests import Request

    from server.main import web_refusal

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(settings, "cell", "eu-2")
    monkeypatch.setattr(settings, "public_base_url", "https://eu-2.loom.example")
    monkeypatch.setattr(settings, "cors_origins", "")
    monkeypatch.setattr(cell, "is_first", lambda: first)
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/org/claim",
        "headers": [(b"origin", b"null"), (b"sec-fetch-site", b"cross-site")],
    }
    refused = web_refusal(Request(scope))
    assert refused is not None and refused.status_code == 403


class _AdminTable:
    """ClickHouse's `loom.org_admins`: every insert kept, FINAL answering the row of the
    highest version, and the leases held at each insert."""

    def __init__(self, claims: Any) -> None:
        self.claims = claims
        self.rows: list[dict[str, Any]] = []
        self.held_at_insert: list[set[str]] = []
        self.sequential_reads: list[bool] = []
        self.settled: list[tuple[str, bool]] = []  # each lease taken, with settle_writes
        self.after_insert: Exception | None = None
        self.unanswered = False  # each insert is sent and the server's answer never comes

    async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        from server.core.ch import sequential_reads_active

        assert "loom.org_admins FINAL" in sql and params is not None
        self.sequential_reads.append(sequential_reads_active())
        key = (params["org"], params["subject"])
        mine = [r for r in self.rows if (r["org"], r["subject"]) == key]
        return max(mine, key=lambda r: r["version"], default=None)

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        from server.core.ch import sequential_reads_active

        assert "loom.org_admins FINAL" in sql and "revoked_at IS NULL" in sql and params
        self.sequential_reads.append(sequential_reads_active())
        heads: dict[str, dict[str, Any]] = {}
        for r in self.rows:
            if r["org"] == params["org"] and r["version"] >= heads.get(r["subject"], r)["version"]:
                heads[r["subject"]] = r
        return [r for r in heads.values() if r["revoked_at"] is None]

    async def insert(self, table: str, rows: list[dict[str, Any]], *_a: Any, **_k: Any) -> None:
        assert table == "loom.org_admins"
        self.held_at_insert.append(set(self.claims.held))
        self.rows += [dict(r) for r in rows]
        if self.unanswered:
            rmt_carry.note_send("org-admins-insert")
        if self.after_insert is not None:
            raise self.after_insert


@pytest.fixture
def admin_table(monkeypatch: pytest.MonkeyPatch) -> _AdminTable:
    """No router under the ClickHouse authority, its admin rows in `_AdminTable` and its
    leases in memory."""
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    claims = memory_claims(monkeypatch)
    table = _AdminTable(claims)
    monkeypatch.setattr(org_admins, "get_client", lambda: table)
    holding = leases.holding

    def _holding(name: str, **kw: Any) -> Any:
        table.settled.append((name, kw.get("settle_writes", False)))
        return holding(name, **kw)

    monkeypatch.setattr(leases, "holding", _holding)
    assert org_admins.local()
    return table


async def test_with_no_router_each_admin_write_is_the_rows_next_version_under_the_orgs_lease(
    admin_table: _AdminTable,
) -> None:
    """The row with the larger version wins: a revoke is the later write whatever the
    clocks say."""
    await org_admins.grant("acme", "ann")
    # A grant the build before wrote at its clock, on a replica 10 s ahead.
    ahead = time.time_ns() + 10**10
    admin_table.rows.append({**admin_table.rows[0], "version": ahead})
    assert await org_admins.revoke("acme", "ann") is not None
    assert [r["version"] for r in admin_table.rows] == [1, ahead, ahead + 1]
    assert not await login._org_admin("ann", "acme")
    assert admin_table.held_at_insert == [{"org-directory:acme"}] * 2
    assert admin_table.settled == [("org-directory:acme", True)] * 2
    # Each write read the row as of every write that landed, and so did sign-in.
    assert admin_table.sequential_reads == [True, True, True]
    # A subject that never held a row: nothing to revoke, nothing written.
    assert await org_admins.revoke("acme", "bob") is None and len(admin_table.rows) == 3


async def test_with_no_router_a_removal_keeping_one_refuses_the_last_live_row_under_the_lease(
    admin_table: _AdminTable,
) -> None:
    await org_admins.grant("acme", "ann")
    await org_admins.grant("acme", "bob")
    assert await org_admins.admins("acme") == {"ann", "bob"}
    assert await org_admins.revoke("acme", "ann", keep_one=True) is not None
    with pytest.raises(PreconditionFailedError) as last:
        await org_admins.revoke("acme", "bob", keep_one=True)
    assert last.value.extra["reason"] == "last_org_admin" and len(admin_table.rows) == 3
    assert await org_admins.admins("acme") == {"bob"}
    # Read under the lease the revoke holds, as of every write that landed.
    assert admin_table.held_at_insert[-1] == {"org-directory:acme"}
    assert all(admin_table.sequential_reads)
    # Without keep_one, the org's last row is revoked.
    assert await org_admins.revoke("acme", "bob") is not None
    assert await org_admins.admins("acme") == set()


async def test_with_no_router_an_admin_write_that_has_not_the_lease_writes_nothing(
    admin_table: _AdminTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(org_admins, "LEASE_WAIT_S", 0.0)
    admin_table.claims.held.add("org-directory:acme")  # an org.update holding it
    with pytest.raises(org_admins.LeaseRefused) as busy:
        await org_admins.grant("acme", "ann")
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 1
    with pytest.raises(org_admins.LeaseRefused):
        await org_admins.revoke("acme", "ann")
    admin_table.claims.held.clear()

    async def _unanswered(name: str, **_: Any) -> Any:
        raise leases.LeaseUnavailable("the lease store did not answer", operation=name)

    real_take = leases.take
    monkeypatch.setattr(leases, "take", _unanswered)
    with pytest.raises(org_admins.LeaseRefused):
        await org_admins.grant("acme", "ann")
    assert admin_table.rows == []
    # Raised once the insert was sent, the row may have landed: not a refusal.
    monkeypatch.setattr(leases, "take", real_take)
    admin_table.after_insert = leases.ClaimExpired("cut off", operation="org-directory:acme")
    with pytest.raises(leases.ClaimExpired):
        await org_admins.grant("acme", "ann")
    assert len(admin_table.rows) == 1


@pytest.mark.parametrize(
    "cut_off",
    [ConnectionError("the reply was lost"), leases.ClaimExpired("cut off", operation="acme")],
)
async def test_with_no_router_a_grant_cut_off_in_flight_keeps_the_lease_and_names_its_row(
    admin_table: _AdminTable, monkeypatch: pytest.MonkeyPatch, cut_off: Exception
) -> None:
    """The insert may still land until the lease's TTL, so the redeem's revoke is refused,
    the row stays live and the event names it; JIT passes its name, and once the TTL ran
    out `remove_org_admin` revokes it."""
    from server.auth import jit
    from server.observability import audit

    events: list[tuple[str, dict[str, Any]]] = []
    cutoffs: list[tuple[str, str]] = []

    async def _spent(*_a: Any) -> None:
        return None

    async def _emit(event_type: str, **kw: Any) -> str:
        events.append((event_type, kw))
        return ""

    async def _cutoff(org: str, subject: str, actor: str) -> None:
        cutoffs.append((org, subject))

    async def _no_row(*_a: Any) -> None:
        return None

    async def _holds_nothing(*_a: Any) -> bool:
        return False

    monkeypatch.setattr(org_claims, "_spend", _spent)
    monkeypatch.setattr(audit, "emit", _emit)
    monkeypatch.setattr(org_admins, "LEASE_WAIT_S", 0.0)
    admin_table.unanswered, admin_table.after_insert = True, cut_off
    found: Any = SimpleNamespace(org="acme")
    page = await org_claims._redeem(found, "claim", "", "ann", "ann@x.com", "h")
    assert page.status_code == 503 and b"reissue" in page.body
    assert admin_table.claims.held == {"org-directory:acme"}  # until its TTL
    assert await org_admins.is_admin("acme", "ann")
    assert [(e, kw["subject"]) for e, kw in events] == [
        ("auth.org_owner_ungrant_failed", {"org": "acme", "namespace": "ann"})
    ]
    monkeypatch.setattr(jit, "registry_row", _no_row)
    monkeypatch.setattr(jit, "holds_state", _holds_nothing)
    assert await jit.free_name("acme", "ann@x.com", "ann") == (jit.Name.FREE, "ann-2")

    monkeypatch.setattr(org_admin_changes, "end_tokens", _cutoff)
    with pytest.raises(org_admins.LeaseRefused) as refused:
        await org_admin_changes.remove("acme", "ann", "root", keep_one=False)
    assert refused.value.status_code == 503 and cutoffs == [("acme", "ann")]
    admin_table.claims.held.clear()  # the TTL ran out
    admin_table.unanswered, admin_table.after_insert = False, None
    await org_admin_changes.remove("acme", "ann", "root", keep_one=False)
    assert not await org_admins.is_admin("acme", "ann") and len(cutoffs) == 2


async def test_with_no_router_the_org_directory_takes_the_lease_the_admin_rows_take(
    admin_table: _AdminTable, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.auth import local_orgs

    class _NoRow:
        async def query_one(self, *_a: Any, **_k: Any) -> None:
            return None

    monkeypatch.setattr(local_orgs, "get_client", lambda: _NoRow())
    async with local_orgs._changing("acme") as row:
        assert row is None and admin_table.claims.held == {org_admins.lease_name("acme")}
    monkeypatch.setattr(org_admins, "LEASE_WAIT_S", 0.0)
    admin_table.claims.held.add(org_admins.lease_name("acme"))
    with pytest.raises(OverloadedError):
        async with local_orgs._changing("acme"):
            pass


async def test_on_a_cell_an_admin_write_is_one_postgres_statement_and_takes_no_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "cell", "eu-1")
    sent: list[str] = []

    async def _execute(sql: str, *args: Any) -> None:
        sent.append(sql)

    async def _fetchval(sql: str, *args: Any) -> datetime:
        sent.append(sql)
        return datetime.now(UTC)

    def _none(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("no lease and no ClickHouse statement on a cell")

    monkeypatch.setattr(pg, "execute", _execute)
    monkeypatch.setattr(pg, "fetchval", _fetchval)
    monkeypatch.setattr(leases, "holding", _none)
    monkeypatch.setattr(org_admins, "get_client", _none)
    await org_admins.grant("acme", "ann")
    assert await org_admins.revoke("acme", "ann") is not None
    assert [s.split()[0] for s in sent] == ["INSERT", "UPDATE"]
