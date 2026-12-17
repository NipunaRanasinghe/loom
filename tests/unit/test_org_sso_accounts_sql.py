"""An org's own sign-in connection reaches only its org's accounts, and the deployment's IdP
reads past what a connection wrote (`sso_links.scope`), on clickhouse-local against the
real tables. Org acme's connection asserts addresses at beta's domain: beta has an SSO
account, a linked password account, an unfinished JIT account and an unlinked password
account for them, and acme holds an account its connection provisioned and a link its
connection made."""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any

import pytest

from server.auth import grant_claims, jit, login, sso_links
from server.core import grant_cache, pg, pg_mirrors
from server.settings import settings
from tests.unit import org_connection_fake
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

ACME_ISSUER = "https://idp.acme.example"


def _account(org: str, namespace: str, email: str, password_hash: str = "", tags: str = "") -> str:
    return (
        "INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email,"
        " password_hash, active, tags, created_at, updated_at) VALUES"
        f" ('{org}', '{namespace}', '{namespace}', '{email}', '{password_hash}', 1, [{tags}],"
        " now(), now())"
    )


def _link(email: str, org: str, namespace: str, issuer: str = "") -> str:
    return (
        "INSERT INTO loom.sso_links (email, org, namespace, linked, linked_by, linked_at,"
        f" version, issuer) VALUES ('{email}', '{org}', '{namespace}', 1, 'self', now(), 1,"
        f" '{issuer}')"
    )


SETUP = (
    ddl("namespaces"),
    ddl("sso_links"),
    ddl("namespace_grants"),
    ddl("acl_versions"),
    # beta's own people.
    _account("beta", "u-sso", "sso@b.example"),
    _account("beta", "linked", "linked@b.example", "argon2-hash"),
    _link("linked@b.example", "beta", "linked"),
    _account("beta", "u-unfinished", "unfinished@b.example", tags=f"'{jit.JIT_TAG}'"),
    _account("beta", "victim", "victim@b.example", "argon2-hash"),
    _account("beta", "u-other", "other@b.example"),
    # What acme's connection wrote for beta's addresses: an account it provisioned, and a
    # link of an acme password account.
    _account("acme", "u-victim", "victim@b.example", tags=f"'{jit.JIT_TAG}', 'org-sso'"),
    _account("acme", "carol", "other@b.example", "argon2-hash"),
    _link("other@b.example", "acme", "carol", ACME_ISSUER),
    # An SSO account the deployment's IdP made in acme before acme had a connection.
    _account("acme", "u-dave", "dave@a.example"),
)


@pytest.fixture
def ch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> KeptCH:
    kept = KeptCH(tmp_path, *SETUP)
    for module in ("server.core.ch", "server.auth.login", "server.auth.sso_links"):
        monkeypatch.setattr(f"{module}.get_client", lambda: kept)
    monkeypatch.setattr(jit, "get_client", lambda: kept)
    monkeypatch.setattr(pg, "enabled", lambda: True)

    async def nothing_owed(names: Any, params: Any) -> str:
        return ""  # no org owes the registry's mirror a row: each statement reads it whole

    monkeypatch.setattr(pg_mirrors, "behind", nothing_owed)
    monkeypatch.setattr(settings, "oidc_issuer", "https://idp.deployment.example")
    monkeypatch.setattr(settings, "platform_admins", "victim@b.example,sso@b.example")

    async def as_read(identity: Any) -> Any:  # the grants it widens with are not read here
        return identity

    monkeypatch.setattr(login, "_with_restricted_grants", as_read)
    org_connection_fake.serve(
        monkeypatch, org_connection_fake.connection("acme", issuer=ACME_ISSUER)
    )
    return kept


@pytest.fixture
def finished(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, str]]:
    """The owner grants `finish_unfinished_account` writes."""
    written: list[tuple[str, str, str]] = []

    async def insert_owner_grant(org: str, namespace: str, owner: str) -> None:
        written.append((org, namespace, owner))

    monkeypatch.setattr("server.auth.self_signup.insert_owner_grant", insert_owner_grant)
    return written


@pytest.mark.asyncio
async def test_a_connection_reaches_only_its_orgs_accounts(
    ch: KeptCH, finished: list[tuple[str, str, str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    for email in ("sso@b.example", "linked@b.example", "unfinished@b.example"):
        assert await login.resolve_identity_for_email(email, org="acme") is None
        assert await sso_links.reaching(email, org="acme") == []
    assert await sso_links.unlinked_accounts("victim@b.example", org="acme") == []
    await jit.finish_unfinished_account("unfinished@b.example", org="acme")
    assert finished == []
    # Within acme it reaches what acme holds, with no platform role from the address.
    assert await login.resolve_identity_for_email("victim@b.example", org="acme") == (
        "u-victim",
        "acme",
        ["u-victim"],
        ["writer"],
    )
    assert await sso_links.reaching("other@b.example", org="acme") == [("acme", "carol")]
    # The deployment's IdP, with JIT into beta, finishes beta's account.
    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_org", "beta")
    await jit.finish_unfinished_account("unfinished@b.example")
    assert finished == [("beta", "u-unfinished", "u-unfinished")]


@pytest.mark.asyncio
@pytest.mark.parametrize("acme_serves", [True, False])  # False: disabled or deleted since
async def test_the_deployments_idp_reads_past_what_a_connection_wrote(
    ch: KeptCH, monkeypatch: pytest.MonkeyPatch, acme_serves: bool
) -> None:
    if not acme_serves:
        org_connection_fake.serve(monkeypatch)
    # beta's people sign in to beta's accounts, with no ambiguity from acme's rows.
    sso = await login.resolve_identity_for_email("sso@b.example")
    assert sso == ("u-sso", "beta", ["u-sso"], ["platform_admin"])
    other = await login.resolve_identity_for_email("other@b.example")
    assert other is not None and other[:3] == ("u-other", "beta", ["u-other"])
    assert await sso_links.reaching("other@b.example") == [("beta", "u-other")]
    # acme's provisioned account never captures victim's sign-in: beta's password account
    # is offered for a link instead.
    assert await login.resolve_identity_for_email("victim@b.example") is None
    assert await sso_links.reaching("victim@b.example") == []
    unlinked = await sso_links.unlinked_accounts("victim@b.example")
    assert [(a["org"], a["namespace"]) for a in unlinked] == [("beta", "victim")]
    # frank's beta account has a password and no link: only acme's link names the address.
    ch.create(
        _account("beta", "frank", "frank@b.example", "argon2-hash"),
        _account("acme", "frank", "frank@b.example", "argon2-hash"),
        _link("frank@b.example", "acme", "frank", ACME_ISSUER),
    )
    emails = ["victim@b.example", "other@b.example", "sso@b.example", "frank@b.example"]
    assert await sso_links.reached_by_sso(emails) == {"other@b.example", "sso@b.example"}
    # Every row of an org whose connection serves is out of the deployment IdP's view.
    dave = await login.resolve_identity_for_email("dave@a.example")
    assert (dave is None) == acme_serves


@pytest.mark.asyncio
async def test_a_link_a_connection_makes_carries_its_issuer(
    ch: KeptCH, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch.create(_account("acme", "eve", "eve@b.example", "argon2-hash"))
    monkeypatch.setattr(grant_claims, "account_change", lambda *_a, **_k: contextlib.nullcontext())

    async def no_generation_bump(*_a: Any) -> None:  # no Postgres here
        pass

    monkeypatch.setattr(grant_cache, "_changed_in_postgres", no_generation_bump)
    linked = await sso_links.link_live(
        "eve@b.example", [("acme", "eve"), ("beta", "victim")], "self", issuer=ACME_ISSUER
    )
    assert linked == [("acme", "eve")]  # beta's account does not name the address
    (row,) = await ch.query_all(
        "SELECT org, namespace, linked, issuer FROM loom.sso_links FINAL"
        " WHERE email = 'eve@b.example'"
    )
    assert row == {"org": "acme", "namespace": "eve", "linked": 1, "issuer": ACME_ISSUER}
    assert await sso_links.reaching("eve@b.example", org="acme") == [("acme", "eve")]
    org_connection_fake.serve(monkeypatch)  # disabled: still the connection's alone
    assert await sso_links.reaching("eve@b.example") == []
    assert await login.resolve_identity_for_email("eve@b.example") is None
