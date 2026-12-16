"""A cell's side of the router's email-to-org index (server/auth/identity_index.py) and
what `oidc_jit_org_mode=personal` changes in JIT provisioning: a platform sign-in
provisions only in the org it names, and only on an admission."""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
from collections.abc import AsyncIterator, Iterator
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.auth import identity_index, jit, login, oidc, self_signup, tenancy
from server.core import org_admins, org_names, org_registry, pg_registry, shielded
from server.core.errors import BackendUnavailableError
from server.identity.workers import identity_index_reconcile
from server.observability import metrics
from server.settings import settings
from server.workers import pass_context
from tests.unit.claims_fake import memory_claims
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl


@pytest.fixture
def router(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, dict[str, Any]]]:
    """A cell with a router, which answers every identity route and records it."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(identity_index.cell_router, "unset", lambda: [])
    posted: list[tuple[str, dict[str, Any]]] = []

    async def ask(org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        posted.append((path.rsplit("/", 1)[1], kw["json"]))
        return {"admissions": [], "orgs": [], "domain": None}

    monkeypatch.setattr(tenancy, "ask_router", ask)
    return posted


def _router_away(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        tenancy, "ask_router", AsyncMock(side_effect=BackendUnavailableError("away"))
    )


async def test_off_a_cell_with_a_router_nothing_is_posted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(tenancy, "ask_router", AsyncMock(side_effect=AssertionError))
    await identity_index.account_added("a@x.com", "acme", role="member", verified=True)
    await identity_index.invited("a@x.com", "acme")
    await identity_index.removed("a@x.com", "acme")
    await identity_index.account_gone("a@x.com", "acme")
    async with identity_index.bounded():  # adds no bound either
        pass


async def test_an_account_add_posts_its_row_as_the_router_keys_the_address(
    router: list[tuple[str, dict[str, Any]]],
) -> None:
    await identity_index.account_added(" \uff21@x.com", "acme", role="owner", verified=True)
    await shielded.drain()
    assert router == [
        ("add", {"rows": [{"email": "a@x.com", "org": "acme", "role": "owner", "verified": True}]})
    ]
    await identity_index.account_added("", "acme", role="member", verified=False)
    await shielded.drain()
    assert len(router) == 1  # an agent's row names no email


async def test_under_fixed_no_write_waits_for_the_router(
    monkeypatch: pytest.MonkeyPatch, router: list[tuple[str, dict[str, Any]]]
) -> None:
    answer = asyncio.Event()

    async def slow(*_a: Any, **kw: Any) -> dict[str, Any]:
        await answer.wait()
        router.append(("add", kw["json"]))
        return {}

    monkeypatch.setattr(tenancy, "ask_router", slow)
    async with identity_index.bounded():  # adds no bound under `fixed`
        await identity_index.account_added("a@x.com", "acme", role="member", verified=True)
    assert router == []  # the write goes on while the post waits
    answer.set()
    assert await shielded.drain() == []
    assert [path for path, _ in router] == ["add"]


async def test_the_index_asks_the_router_quietly(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import httpx

    monkeypatch.setattr(tenancy.cell_router, "unset", lambda: [])
    monkeypatch.setattr(tenancy.cell_router, "router_url", lambda: "http://router.test")
    transport = httpx.MockTransport(lambda _: httpx.Response(503))
    async with httpx.AsyncClient(transport=transport) as refusing:
        with pytest.raises(BackendUnavailableError):
            await tenancy.ask_router("acme", "index add", "POST", "/x", client=refusing, quiet=True)
        assert caplog.records == []  # the index logs its own failures, once a minute
        with pytest.raises(BackendUnavailableError):
            await tenancy.ask_router("acme", "placement", "POST", "/x", client=refusing)
        assert "router answered 503" in caplog.text


@pytest.mark.usefixtures("router")
async def test_under_fixed_a_failed_post_is_counted_and_left_to_the_reconcile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    skipped = []
    monkeypatch.setattr(metrics, "record_identity_index_skip", lambda: skipped.append(1))
    _router_away(monkeypatch)
    await identity_index.account_added("a@x.com", "acme", role="member", verified=True)
    await identity_index.invited("a@x.com", "acme")
    await identity_index.removed("a@x.com", "acme")
    assert await shielded.drain() == []
    assert skipped == [1, 1, 1]


@pytest.mark.usefixtures("router")
async def test_under_personal_a_failed_account_add_fails_the_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")
    _router_away(monkeypatch)
    with pytest.raises(BackendUnavailableError):
        await identity_index.account_added("a@x.com", "acme", role="member", verified=True)
    # A grant's or a removal's post follows a write already stored: best effort still.
    await identity_index.invited("a@x.com", "acme")
    await identity_index.removed("a@x.com", "acme")


async def test_an_account_gone_keeps_the_row_another_account_still_names(
    monkeypatch: pytest.MonkeyPatch, router: list[tuple[str, dict[str, Any]]]
) -> None:
    named = {"still": True}

    async def still(org: str, email: str) -> bool:
        return named["still"]

    monkeypatch.setattr(identity_index, "named", still)
    await identity_index.account_gone("a@x.com", "acme")
    await shielded.drain()
    assert router == []
    named["still"] = False
    await identity_index.account_gone("a@x.com", "acme")
    await shielded.drain()
    assert router == [("remove", {"email": "a@x.com", "org": "acme"})]


async def test_an_account_gone_removes_a_personal_orgs_owner_row(
    monkeypatch: pytest.MonkeyPatch, router: list[tuple[str, dict[str, Any]]]
) -> None:
    """A released or deleted owner's row goes like any other: the next holder of the
    address is not admitted to the org that still holds the owner's data."""
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")
    monkeypatch.setattr(identity_index, "named", AsyncMock(return_value=False))
    monkeypatch.setattr(identity_index, "admissions", AsyncMock(return_value=["owner"]))
    await identity_index.account_gone("a@x.com", "u-abcdefghijkl")
    await shielded.drain()
    assert router == [("remove", {"email": "a@x.com", "org": "u-abcdefghijkl"})]


async def test_a_reactivated_account_posts_a_member_row_verified_when_linked(
    monkeypatch: pytest.MonkeyPatch, router: list[tuple[str, dict[str, Any]]]
) -> None:
    from server.auth import sso_links

    monkeypatch.setattr(sso_links, "linked", AsyncMock(return_value=[("acme", "bob")]))
    row = {"namespace": "bob", "contact_email": "Bob@x.com", "password_hash": "hash"}
    await identity_index.account_reactivated(row, "acme")
    monkeypatch.setattr(sso_links, "linked", AsyncMock(return_value=[("acme", "other")]))
    await identity_index.account_reactivated(row, "acme")
    monkeypatch.setattr(sso_links, "linked", AsyncMock(side_effect=AssertionError))
    await identity_index.account_reactivated({**row, "password_hash": ""}, "acme")
    await identity_index.account_reactivated({**row, "contact_email": ""}, "acme")
    await shielded.drain()
    assert [rows["rows"][0]["verified"] for _, rows in router] == [True, False, True]


async def test_a_reactivation_off_a_cell_reads_and_posts_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import sso_links

    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(sso_links, "linked", AsyncMock(side_effect=AssertionError))
    monkeypatch.setattr(tenancy, "ask_router", AsyncMock(side_effect=AssertionError))
    row = {"namespace": "bob", "contact_email": "bob@x.com", "password_hash": "hash"}
    await identity_index.account_reactivated(row, "acme")


async def test_an_unlink_lowers_the_row_while_an_account_names_the_email(
    monkeypatch: pytest.MonkeyPatch, router: list[tuple[str, dict[str, Any]]]
) -> None:
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")  # posts in order
    monkeypatch.setattr(identity_index, "named", AsyncMock(return_value=True))
    await identity_index.unlinked("A@x.com", "acme")
    row = {"email": "a@x.com", "org": "acme", "role": "member", "verified": False}
    assert router == [("remove", {"email": "a@x.com", "org": "acme"}), ("add", {"rows": [row]})]


# ── boot and names ────────────────────────────────────────────────────────
def test_personal_needs_a_router_the_registry_and_the_identity_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(settings, "cell_router_url", "")
    monkeypatch.setattr(settings, "org_registry_required", False)
    monkeypatch.setattr(settings, "oauth_login_provider", "password")
    with pytest.raises(RuntimeError, match="LOOM_CELL, LOOM_CELL_ROUTER_URL"):
        oidc.validate_config()
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "fixed")
    oidc.validate_config()


def test_no_chosen_name_takes_the_personal_prefix() -> None:
    assert "prefix of personal orgs" in org_names.chosen_refusal("u-team", frozenset())
    assert org_names.chosen_refusal("team-u", frozenset()) == ""
    # A name placed before the rule keeps its org host.
    assert org_names.refusal("u-team", frozenset()) == ""


# ── JIT under `personal` ──────────────────────────────────────────────────
@pytest.fixture
def personal_jit(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """`personal`, the deployment IdP's JIT off (it is not read), no account of the email,
    and every name free. `seen` records the account written, the admin rows granted and
    revoked, and the index rows removed."""
    memory_claims(monkeypatch)
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "personal")
    monkeypatch.setattr(settings, "oidc_jit_provision", False)
    monkeypatch.setattr(settings, "oidc_jit_email_domains", "example.org")  # not read here
    seen: dict[str, Any] = {"account": {}, "granted": [], "revoked": [], "removed": []}

    async def provision(**kw: Any) -> pg_registry.Written:
        seen["account"] = kw
        return pg_registry.Written()

    async def resolve(email: str, **kw: Any) -> login.Identity | None:
        seen["resolved_in"] = kw.get("platform_org")
        return ("bob", kw.get("platform_org", ""), ["bob"], ["writer"]) if seen["account"] else None

    async def grant(org: str, subject: str) -> None:
        seen["granted"].append((org, subject))

    async def revoke(org: str, subject: str) -> None:
        seen["revoked"].append((org, subject))

    async def removed(email: str, org: str) -> None:
        seen["removed"].append((email, org))

    monkeypatch.setattr(self_signup, "provision_account", provision)
    monkeypatch.setattr(login, "resolve_identity_for_email", resolve)
    monkeypatch.setattr(jit, "accounts_naming", AsyncMock(return_value=[]))
    monkeypatch.setattr(jit, "registry_row", AsyncMock(return_value=None))
    monkeypatch.setattr(jit, "holds_state", AsyncMock(return_value=False))
    monkeypatch.setattr(org_admins, "is_admin", AsyncMock(return_value=False))
    monkeypatch.setattr(org_admins, "grant", grant)
    monkeypatch.setattr(org_admins, "revoke", revoke)
    monkeypatch.setattr(tenancy, "ensure_held", AsyncMock())
    monkeypatch.setattr(identity_index, "removed", removed)
    return seen


def _admits(
    monkeypatch: pytest.MonkeyPatch,
    *,
    owner: bool,
    held: bool,
    granted: bool,
    domain: bool = False,
) -> None:
    """The router's `check` answers owner or not, and domain or not; the org's
    loom.namespaces holds a row or not; a live grant of the org is stored under the email
    or not."""
    known = [a for a, on in (("owner", owner), ("domain", domain)) if on]
    monkeypatch.setattr(identity_index, "admissions", AsyncMock(return_value=known))
    monkeypatch.setattr(identity_index, "holds_registry_rows", AsyncMock(return_value=held))

    class Client:
        async def query_one(self, sql: str, params: dict[str, Any]) -> dict[str, int] | None:
            assert "namespace_grants" in sql
            return {"x": 1} if granted else None

    monkeypatch.setattr(jit, "get_client", Client)


async def test_a_personal_orgs_owner_gets_its_first_account_and_admin_row(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    _admits(monkeypatch, owner=True, held=False, granted=False)
    out = await jit.jit_provision_for_email("Bob@Acme.com", platform_org="u-abcdefghijkl")
    account = personal_jit["account"]
    assert out is not None and out[1] == "u-abcdefghijkl"
    assert account["org"] == "u-abcdefghijkl" and account["index_role"] == "owner"
    assert account["contact_email"] == "bob@acme.com" and account["tags"] == [jit.JIT_TAG]
    assert personal_jit["granted"] == [("u-abcdefghijkl", account["namespace"])]
    assert personal_jit["resolved_in"] == "u-abcdefghijkl"


async def test_a_personal_orgs_owner_passes_a_name_that_holds_state(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    """The owner may take a name its own admin row names, but not one holding state with no
    account: a grant on it, a webhook or an open erasure would come with the name."""
    _admits(monkeypatch, owner=True, held=False, granted=False)
    base = jit.account_name("bob@acme.com")

    async def holds_state(org: str, namespace: str) -> bool:
        return namespace == base

    monkeypatch.setattr(jit, "holds_state", holds_state)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="u-abcdefghijkl")
    assert personal_jit["account"]["namespace"] == f"{base}-2"
    assert personal_jit["granted"] == [("u-abcdefghijkl", f"{base}-2")]


async def test_an_owner_row_admits_nobody_into_an_org_that_holds_an_account_row(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    """A stale owner row (its remove failed) never makes a later holder of the address an
    account in an org that holds an account row, active, released or deleted; the refusal
    removes it."""
    _admits(monkeypatch, owner=True, held=True, granted=False)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="u-abcdefghijkl") is None
    assert personal_jit["account"] == {} and personal_jit["granted"] == []
    assert personal_jit["removed"] == [("bob@acme.com", "u-abcdefghijkl")]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_a_released_accounts_row_keeps_its_org_held(monkeypatch: pytest.MonkeyPatch) -> None:
    """A release clears the row's owner and email and keeps it, inactive: the org it is in
    is past its first account."""
    released = (
        "INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email, active,"
        " created_at, updated_at) VALUES ('u-abcdefghijkl', 'alice', '', '', 0, now(), now())"
    )
    client = LocalCH(ddl("namespaces"), released)
    monkeypatch.setattr("server.core.ch.get_client", lambda: client)
    assert await identity_index.holds_registry_rows("u-abcdefghijkl")
    assert not await identity_index.holds_registry_rows("u-mnopqrstuvwx")


async def test_an_org_connection_provisions_under_personal_without_index_admission(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    from tests.unit.org_connection_fake import connection

    monkeypatch.setattr(identity_index, "admissions", AsyncMock(side_effect=AssertionError))
    made = connection("acme", email_domains=("acme.com",))
    out = await jit.jit_provision_for_email("Bob@Acme.com", connection=made)
    assert out is not None and personal_jit["account"]["org"] == "acme"
    assert personal_jit["account"]["index_role"] == "member"
    assert personal_jit["removed"] == [] and personal_jit["granted"] == []


async def test_an_invitation_admits_a_member_with_no_admin_row(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    _admits(monkeypatch, owner=True, held=True, granted=True)  # the org holds an account
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="acme") is not None
    assert personal_jit["account"]["index_role"] == "member"
    assert personal_jit["granted"] == []
    identity_index.admissions.assert_not_awaited()  # type: ignore[attr-defined]


async def test_a_domain_join_admits_a_member_with_no_admin_row(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    """The org verified the email's domain and the ID token's hd is that domain: an account
    with its own namespace's owner grant and no grant of the org's, nor its admin row."""
    _admits(monkeypatch, owner=False, held=True, granted=False, domain=True)
    out = await jit.jit_provision_for_email("bob@acme.com", platform_org="corp", hd="ACME.com")
    assert out is not None and personal_jit["account"]["org"] == "corp"
    assert personal_jit["account"]["index_role"] == "member" and personal_jit["granted"] == []
    identity_index.admissions.assert_awaited_once_with("bob@acme.com", "corp")  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("authority", "hd"), [("hd", ""), ("hd", "other.example"), ("off", "acme.com")]
)
async def test_a_domain_admits_nobody_the_idp_is_not_trusted_for(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any], authority: str, hd: str
) -> None:
    """A consumer account made under a work address has no hd: it does not join, and an
    org past its first account is not even asked about at the router."""
    monkeypatch.setattr(settings, "oidc_domain_authority", authority)
    _admits(monkeypatch, owner=False, held=True, granted=False, domain=True)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="corp", hd=hd) is None
    assert personal_jit["account"] == {}
    assert personal_jit["removed"] == [("bob@acme.com", "corp")]
    identity_index.admissions.assert_not_awaited()  # type: ignore[attr-defined]


async def test_under_issuer_a_domain_admits_an_email_with_no_hd(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    monkeypatch.setattr(settings, "oidc_domain_authority", "issuer")
    _admits(monkeypatch, owner=False, held=True, granted=False, domain=True)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="corp") is not None
    assert personal_jit["account"]["index_role"] == "member"


async def test_an_owner_row_of_an_org_past_its_first_account_admits_only_by_domain(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    """The router answers both: the cell takes the one that holds, a member's."""
    _admits(monkeypatch, owner=True, held=True, granted=False, domain=True)
    out = await jit.jit_provision_for_email("bob@acme.com", platform_org="corp", hd="acme.com")
    assert out is not None and personal_jit["account"]["index_role"] == "member"
    assert personal_jit["granted"] == []


async def test_a_sign_in_hands_its_hd_to_jit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sign-in's record and a declined link carry the hd the IdP vouched for to the
    account's admission (a chooser's record: test_platform_signin)."""
    from server.auth import oauth, scim, sso_links

    made = AsyncMock(return_value=None)
    monkeypatch.setattr(jit, "jit_provision_for_email", made)
    monkeypatch.setattr(jit, "finish_unfinished_account", AsyncMock())
    monkeypatch.setattr(login, "resolve_identity_for_email", AsyncMock(return_value=None))
    monkeypatch.setattr(scim, "refuses_subject", AsyncMock(return_value=False))
    monkeypatch.setattr(sso_links, "reaching", AsyncMock(return_value=False))
    monkeypatch.setattr(sso_links, "unlinked_accounts", AsyncMock(return_value=[]))
    pending = {"kind": "dashboard", "org": "corp", "hd": "acme.com"}
    assert await oauth._account_for("bob@acme.com", pending, "up") is None
    assert made.await_args.kwargs == {"connection": None, "platform_org": "corp", "hd": "acme.com"}
    declined = [{"org": "other", "namespace": "bob"}]
    monkeypatch.setattr(sso_links, "unlinked_accounts", AsyncMock(return_value=declined))
    monkeypatch.setattr(oauth.audit, "emit", AsyncMock())
    monkeypatch.setattr(oauth, "signin_denied", AsyncMock())
    monkeypatch.setattr(oauth, "revoke_at", AsyncMock())
    r = await oauth._declined_password_account("bob@acme.com", pending, "up")
    assert r.status_code == 403
    assert made.await_args.kwargs["hd"] == "acme.com"


def test_the_callback_notes_the_hd_only_for_the_deployments_idp() -> None:
    from server.auth import oauth
    from tests.unit.org_connection_fake import connection

    pending: dict[str, Any] = {"kind": "dashboard"}
    oauth._note_vouched(pending, None, {"hd": "acme.com"})
    assert pending["hd"] == "acme.com"
    oauth._note_vouched(pending := {"kind": "dashboard"}, None, {"hd": ["acme.com"]})
    assert pending["hd"] == ""
    oauth._note_vouched(pending := {"kind": "dashboard"}, connection("acme"), {"hd": "acme.com"})
    assert "hd" not in pending


async def test_a_member_row_alone_admits_nobody_and_its_row_is_removed(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    _admits(monkeypatch, owner=False, held=True, granted=False)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="acme") is None
    assert personal_jit["account"] == {}
    assert personal_jit["removed"] == [("bob@acme.com", "acme")]


@pytest.mark.parametrize("landed", [False, True])
async def test_an_owners_failed_account_write_keeps_its_admin_row_for_the_next_sign_in(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any], landed: bool
) -> None:
    """The owner's account write raised, and its row did not land or landed after the
    sign-in gave up on it (an insert cut off on the client can still commit): the admin row
    stays and the sign-in fails with the write's error. The next sign-in finds the account
    that landed or makes it under the same name, since a live admin row does not stop an
    account that becomes the org's admin anyway from taking its name. Either way the org's
    one admin row names the owner's account."""
    _admits(monkeypatch, owner=True, held=False, granted=False)
    record_account = self_signup.provision_account
    write_failed = BackendUnavailableError("the account write")
    rows: dict[str, dict[str, Any]] = {}
    late: dict[str, dict[str, Any]] = {}

    async def provision(**kw: Any) -> pg_registry.Written:
        if landed:
            await record_account(**kw)
            late[kw["namespace"]] = {"active": 1, "sso": 1, "contact_email": kw["contact_email"]}
        raise write_failed

    async def accounts_naming(org: str, ident: str) -> list[dict[str, Any]]:
        return list(rows.values())

    async def registry_row(org: str, namespace: str) -> dict[str, Any] | None:
        return rows.get(namespace)

    async def is_admin(org: str, subject: str) -> bool:
        return (org, subject) in personal_jit["granted"]

    monkeypatch.setattr(self_signup, "provision_account", provision)
    monkeypatch.setattr(jit, "accounts_naming", accounts_naming)
    monkeypatch.setattr(jit, "registry_row", registry_row)
    monkeypatch.setattr(org_admins, "is_admin", is_admin)
    with pytest.raises(login.SignInUnavailable) as failed:
        await jit.jit_provision_for_email("bob@acme.com", platform_org="u-abcdefghijkl")
    assert failed.value.__cause__ is write_failed
    [kept] = personal_jit["granted"]
    assert personal_jit["revoked"] == []

    # The row that landed late commits, and the next sign-in's account write works.
    rows.update(late)
    monkeypatch.setattr(self_signup, "provision_account", record_account)
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="u-abcdefghijkl")
    assert personal_jit["account"]["namespace"] == kept[1]
    assert set(personal_jit["granted"]) == {kept} and personal_jit["revoked"] == []


async def test_under_fixed_an_org_hosts_sign_in_makes_an_account_only_in_the_jit_org(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    monkeypatch.setattr(settings, "oidc_jit_org_mode", "fixed")
    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_email_domains", "")
    monkeypatch.setattr(settings, "oidc_jit_org", "pub")
    monkeypatch.setattr(identity_index, "admissions", AsyncMock(side_effect=AssertionError))
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="acme") is None
    assert personal_jit["account"] == {}  # nothing written in pub for acme's host
    await jit.finish_unfinished_account("bob@acme.com", platform_org="acme")
    jit.accounts_naming.assert_not_awaited()  # type: ignore[attr-defined]
    assert await jit.jit_provision_for_email("bob@acme.com", platform_org="pub") is not None
    assert personal_jit["account"]["org"] == "pub"
    assert personal_jit["resolved_in"] == "pub"


async def test_under_personal_nothing_is_placed_in_the_jit_org(
    monkeypatch: pytest.MonkeyPatch, personal_jit: dict[str, Any]
) -> None:
    monkeypatch.setattr(settings, "oidc_jit_provision", True)
    monkeypatch.setattr(settings, "oidc_jit_org", "acme")
    assert await jit.jit_provision_for_email("bob@acme.com") is None
    assert personal_jit["account"] == {}
    await jit.finish_unfinished_account("bob@acme.com")  # reads nothing either
    jit.accounts_naming.assert_not_awaited()  # type: ignore[attr-defined]


# ── the reconcile ─────────────────────────────────────────────────────────
def test_a_reconcile_page_goes_in_posts_the_router_takes() -> None:
    from server.identity.app import identity_reindex
    from server.router.limits import MAX_BODY_BYTES

    email = "firstname.lastname@research.example-university.ac.uk"
    page = [
        {"email": email, "org": "example-university-research", "role": "member", "verified": True}
    ] * identity_reindex.PAGE
    posts = list(identity_reindex._posts(page))
    assert len(posts) > 1 and sum(map(len, posts)) == len(page)
    for post in posts:
        body = json.dumps({"rows": post, "t0": "2026-01-01T00:00:00+00:00"}, separators=(",", ":"))
        assert len(body.encode()) < MAX_BODY_BYTES


@pytest.fixture
def cell_orgs(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A cell holding orgs a to e, each reconciled unless `failing` names it."""
    from server.identity.app import identity_reindex

    held: dict[str, Any] = {"failing": set(), "done": []}

    async def orgs(after: str = "") -> AsyncIterator[str]:
        for org in "abcde":
            if org > after:
                yield org

    async def reconcile(org: str, client: Any = None) -> int:
        if org in held["failing"]:
            raise RuntimeError(f"{org} failed")  # not a LoomServerError: still caught
        held["done"].append(org)
        return 0

    monkeypatch.setattr(identity_reindex, "cell_orgs", orgs)
    monkeypatch.setattr(identity_reindex, "reconcile_org", reconcile)
    monkeypatch.setattr(tenancy, "router_client", lambda: contextlib.nullcontext())
    monkeypatch.setattr(org_registry, "takes_work", lambda org, refused: True)
    monkeypatch.setattr(org_registry, "gate_shut", lambda: False)
    return held


async def _round(cursor: str, until: float = math.inf) -> tuple[pass_context.PassContext, Any]:
    ctx = pass_context.begin(identity_index_reconcile.WORKER, resume_cursor=cursor)
    return ctx, await identity_index_reconcile._round([], until)


async def test_a_reconcile_round_goes_on_where_the_last_pass_stopped(
    cell_orgs: dict[str, Any],
) -> None:
    cell_orgs["failing"] = {"c", "d", "e"}
    ctx, counts = await _round("")
    assert counts == (2, 3) and cell_orgs["done"] == ["a", "b"]
    # Three failing in a row (the router away) end the pass, which retries from the first.
    assert json.loads(ctx.cursor) == {"after": "b"} and not ctx.skip_partial_retry
    cell_orgs["failing"] = set()
    ctx, counts = await _round(ctx.cursor)
    assert counts == (3, 0) and cell_orgs["done"] == ["a", "b", "c", "d", "e"]
    assert json.loads(ctx.cursor) == {"after": ""}  # the round is done: the next starts over


async def test_a_reconcile_pass_stops_at_its_budget_and_skips_a_lone_failure(
    cell_orgs: dict[str, Any],
) -> None:
    from server.workers import registry, supervisor

    spec = registry.worker_spec(identity_index_reconcile.WORKER)
    ctx, counts = await _round(json.dumps({"after": "b"}), until=0.0)
    assert counts == (0, 0) and ctx.behind and ctx.cursor == ""  # the cursor holds
    behind_s = settings.identity_index_reconcile_behind_interval_seconds
    assert supervisor.next_interval_seconds(spec, ctx) == behind_s  # goes on soon
    cell_orgs["failing"] = {"b"}
    ctx, counts = await _round("")
    assert counts == (4, 1) and cell_orgs["done"] == ["a", "c", "d", "e"]
    # The failed org waits for the next round, which comes a day on, not sooner.
    assert json.loads(ctx.cursor) == {"after": ""} and ctx.skip_partial_retry
    assert supervisor.next_interval_seconds(spec, ctx) == 86400


@pytest.mark.parametrize("held", [False, True])
async def test_a_reconcile_keeps_an_owner_row_only_while_the_registry_holds_no_row(
    monkeypatch: pytest.MonkeyPatch, held: bool
) -> None:
    """An org whose only account was released or deleted holds its row, inactive: no
    active account is read, yet the owner row goes."""
    from server.identity.app import identity_reindex

    async def no_rows(sql: str, org: str, key: str) -> AsyncIterator[list[dict[str, Any]]]:
        return
        yield

    finish = AsyncMock(return_value=0)
    monkeypatch.setattr(identity_index, "reconcile_begin", AsyncMock(return_value="t0"))
    monkeypatch.setattr(identity_index, "reconcile_finish", finish)
    monkeypatch.setattr(identity_index, "holds_registry_rows", AsyncMock(return_value=held))
    monkeypatch.setattr(org_admins, "cell_admins", AsyncMock(return_value=set()))
    monkeypatch.setattr(identity_reindex, "_pages", no_rows)
    await identity_reindex.reconcile_org("u-abcdefghijkl")
    assert finish.await_args is not None
    assert finish.await_args.kwargs["keep_owner"] is not held


async def test_a_router_with_no_lookup_key_leaves_a_reconcile_nothing_to_do(
    cell_orgs: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.identity.app import identity_reindex

    warned = AsyncMock()
    monkeypatch.setattr(identity_index_reconcile.log, "warning", warned)
    off = tenancy.IdentityIndexOff("the router holds no identity lookup key")
    monkeypatch.setattr(identity_reindex, "reconcile_org", AsyncMock(side_effect=off))
    ctx, counts = await _round(json.dumps({"after": "b"}))
    assert counts == (0, 0) and ctx.count == 0 and not ctx.behind
    assert ctx.cursor == "" and not warned.called  # quiet, and the next pass a day on


def test_the_router_answers_a_missing_lookup_key_with_its_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.router import directory, identity, orgs

    monkeypatch.setattr(settings, "router_identity_lookup_keys", "")
    monkeypatch.setattr(directory, "session", AssertionError)  # refused before any read
    with pytest.raises(orgs.OrgRefused) as refused:
        asyncio.run(identity.reconcile_begin("eu-2", "presented", "acme"))
    assert (refused.value.status, refused.value.code) == (503, "IDENTITY_INDEX_OFF")
    answer = {"error": refused.value.reason, "code": refused.value.code}
    with pytest.raises(tenancy.IdentityIndexOff):
        tenancy._raise_router_refusal("acme", 503, answer, None)


@pytest.fixture
def register(monkeypatch: pytest.MonkeyPatch) -> Iterator[dict[str, Any]]:
    """`namespace.register` over a stored account of bob@acme.com, admin bob, in a cell
    with a router: its index calls and its insert, in order, in `events`."""
    from server.auth import authz
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.identity.app import namespace
    from server.operations.base import Role

    events: list[str] = []
    stored = {"active": 1, "contact_email": "bob@acme.com", "password_hash": ""}
    stored |= {"owner_email": "bob", "kind": "user", "conversation_logging_enabled": False}

    class Client:
        async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
            return stored

        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            return []

        async def insert(self, table: str, rows: list[Any], settings: Any = None) -> None:
            events.append(f"insert {table}")

    @contextlib.asynccontextmanager
    async def bounded() -> AsyncIterator[None]:
        events.append("bound")
        yield
        events.append("unbound")

    async def added(email: str, org: str, **_: Any) -> None:
        events.append(f"added {email}")

    async def gone(email: str, org: str) -> None:
        events.append(f"gone {email}")

    monkeypatch.setattr(namespace, "get_client", Client)
    monkeypatch.setattr(namespace, "resolve_subject", lambda: "bob")
    monkeypatch.setattr(authz, "grant_role_for", AsyncMock(return_value=Role.ADMIN))
    monkeypatch.setattr(identity_index, "on", lambda: True)
    monkeypatch.setattr(identity_index, "bounded", bounded)
    monkeypatch.setattr(identity_index, "account_added", added)
    monkeypatch.setattr(identity_index, "account_gone", gone)
    auth = AuthInfo(
        subject="bob",
        org="acme",
        namespaces=("bob",),
        roles=(Role.ADMIN,),
        is_service_account=False,
    )
    set_current_auth(auth)
    yield {"events": events, "stored": stored}
    set_current_auth(None)


async def _register(active: bool) -> None:
    from server.identity.api.models import NamespaceRegisterInput
    from server.identity.app import namespace

    inp = NamespaceRegisterInput(org="acme", namespace="bob", owner_email="bob", active=active)
    await namespace.handle_namespace_register(inp)


async def test_a_register_that_reactivates_an_account_posts_its_row_before_the_write(
    register: dict[str, Any],
) -> None:
    register["stored"]["active"] = 0
    await _register(active=True)
    rows = [e for e in register["events"] if not e.startswith("insert loom.namespace_")]
    assert rows[:4] == ["bound", "added bob@acme.com", "insert loom.namespaces", "unbound"]
    assert not any(e.startswith("gone") for e in register["events"])


async def test_a_register_that_deactivates_an_account_removes_its_row_after_the_write(
    register: dict[str, Any],
) -> None:
    await _register(active=False)
    rows = [e for e in register["events"] if not e.startswith("insert loom.namespace_")]
    assert rows[:2] == ["insert loom.namespaces", "gone bob@acme.com"]
    assert "bound" not in rows and not any(e.startswith("added") for e in rows)
    register["events"].clear()
    register["stored"]["active"] = 0
    await _register(active=False)  # already inactive: no flip, no call
    assert not any(e.startswith(("added", "gone")) for e in register["events"])
