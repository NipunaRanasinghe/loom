"""Verified mail domains (docs/architecture/cells.md, "Platform sign-in"): one spelling of a
domain, the TXT challenge an org's admin publishes and its DNS lookup, org.domain.add /
verify / list / remove, the router's checks of a claim's body, and when a first platform
sign-in may join a domain's org (`oidc_domain_authority`)."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock

import dns.message
import dns.name
import dns.rdataclass
import dns.rdatatype
import dns.resolver
import dns.rrset
import pytest

from server.auth import identity_index, tenancy
from server.core import hosts, mail_domains
from server.core.errors import (
    BackendUnavailableError,
    DomainClaimedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_org_domains import (
    OrgDomainAddInput,
    OrgDomainListInput,
    OrgDomainRemoveInput,
    OrgDomainVerifyInput,
)
from server.identity.app import org_domains
from server.router import identity_routes
from server.settings import settings
from tests.unit.principals import acting_as, principal


@pytest.fixture(autouse=True)
def _platform_admin():
    """These ops change how the org's people sign in: a platform admin calls them here
    (`org_admin.own_authority`)."""
    with acting_as(principal("PLATFORM_ADMIN", service_account=False)):
        yield


# ── one spelling of a domain ──────────────────────────────────────────────
@pytest.mark.parametrize(
    ("value", "domain"),
    [
        ("example.com", "example.com"),
        (" Example.COM. ", "example.com"),
        ("ｅxample.com", "example.com"),  # a fullwidth letter, NFKC's
        ("bücher.de", "xn--bcher-kva.de"),
        ("xn--bcher-kva.de", "xn--bcher-kva.de"),
        ("localhost", ""),  # one label
        ("example.com..", ""),  # one trailing dot is dropped, not two
        ("a_b.example.com", ""),
        ("-a.example.com", ""),
        ("exa mple.com", ""),
        ("", ""),
        (("a" * 63 + ".") * 4 + "com", ""),  # past 253
    ],
)
def test_a_domain_has_one_spelling(value: str, domain: str) -> None:
    assert mail_domains.normalized(value) == domain


def test_an_emails_domain_and_an_hd_claim_are_spelled_alike() -> None:
    assert mail_domains.of_email("Bob@Bücher.DE") == "xn--bcher-kva.de"
    assert mail_domains.of_email("no-at-sign") == ""
    assert mail_domains.of_email("@example.com") == ""
    assert mail_domains.normalized(None) == ""


def test_public_mail_domains_are_built_in_and_added_live(monkeypatch: pytest.MonkeyPatch) -> None:
    assert mail_domains.public("gmail.com")
    assert not mail_domains.public("corp.example")
    monkeypatch.setattr(settings, "platform_public_email_domains", " Corp.Example. ,mail.test")
    assert mail_domains.public("corp.example") and mail_domains.public("mail.test")


# ── the challenge ─────────────────────────────────────────────────────────
def test_the_challenge_names_the_org_and_the_domain_under_the_root_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    value = org_domains.challenge("acme", "acme.com")
    assert value.startswith("loom-challenge=") and value == value.lower()
    assert value == org_domains.challenge("acme", "acme.com")
    assert value != org_domains.challenge("beta", "acme.com")
    # Length-prefixed: moving a character between the two changes the value.
    assert org_domains.challenge("ab", "c.com") != org_domains.challenge("a", "bc.com")
    monkeypatch.setattr(settings, "jwt_secret", "another-root-secret-of-enough-length-0123456789")
    assert org_domains.challenge("acme", "acme.com") != value


# ── the TXT lookup ───────────────────────────────────────────────────────
NAME = "_loom-challenge.acme.com"


def _answer(*records: str) -> dns.resolver.Answer:
    """A nameserver's answer to a TXT query of NAME, holding `records` (none: no answer)."""
    qname = dns.name.from_text(NAME)
    response = dns.message.make_response(dns.message.make_query(qname, "TXT"))
    if records:
        txt = dns.rrset.from_text(qname, 300, "IN", "TXT", *records)
        held = response.find_rrset(response.answer, qname, txt.rdclass, txt.rdtype, create=True)
        held.update(txt)
    return dns.resolver.Answer(qname, dns.rdatatype.TXT, dns.rdataclass.IN, response)


@pytest.fixture
def resolver(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    fake = AsyncMock()
    monkeypatch.setattr(hosts, "_async_resolver", lambda: fake)
    return fake


async def test_a_txt_lookup_joins_each_records_strings(resolver: AsyncMock) -> None:
    resolver.resolve.return_value = _answer('"loom-challenge=" "abc"', '"v=spf1 -all"')
    assert sorted(await hosts.txt_records(NAME, timeout_s=2.0)) == [
        "loom-challenge=abc",
        "v=spf1 -all",
    ]
    resolver.resolve.assert_awaited_once_with(NAME, "TXT", lifetime=2.0, raise_on_no_answer=False)
    # A record's bytes are UTF-8 (a typographic quote), or not (one invalid byte).
    resolver.resolve.return_value = _answer('"\\226\\128\\156x"', '"\\255"')
    assert sorted(await hosts.txt_records(NAME, timeout_s=2.0)) == ["\u201cx", "\ufffd"]


async def test_a_name_with_no_txt_record_has_none(resolver: AsyncMock) -> None:
    resolver.resolve.return_value = _answer()
    assert await hosts.txt_records(NAME, timeout_s=2.0) == []
    resolver.resolve.side_effect = dns.resolver.NXDOMAIN()
    assert await hosts.txt_records(NAME, timeout_s=2.0) == []


@pytest.mark.parametrize(
    "error",
    [dns.resolver.LifetimeTimeout(timeout=2.0, errors={}), dns.resolver.NoNameservers()],
)
async def test_a_lookup_no_nameserver_answers_raises_one_error(
    resolver: AsyncMock, error: Exception
) -> None:
    resolver.resolve.side_effect = error
    with pytest.raises(hosts.DnsError, match=NAME):
        await hosts.txt_records(NAME, timeout_s=2.0)


# ── the ops ──────────────────────────────────────────────────────────────
@pytest.fixture
def cell(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A cell with a router, whose identity routes are recorded; `claimed_by` is the org
    the router holds each domain for, and `dns` the TXT records each name serves."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(identity_index.cell_router, "unset", lambda: [])
    state: dict[str, Any] = {"posted": [], "claimed_by": {}, "dns": {}}

    async def ask(org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
        route, body = path.rsplit("/", 1)[1], kw["json"]
        state["posted"].append((route, body))
        if route == "domain_claim":
            holder = state["claimed_by"].setdefault(body["domain"], body["org"])
            if holder != body["org"]:
                tenancy._raise_router_refusal(
                    org, 409, {"code": "DOMAIN_CLAIMED", "error": "another org"}, None
                )
            return {"verified_at": "2030-01-01T00:00:00+00:00"}
        if route == "domains":
            held_by = sorted(d for d, o in state["claimed_by"].items() if o == body["org"])
            return {
                "domains": [
                    {"domain": d, "verified_at": "2030-01-01T00:00:00+00:00"} for d in held_by
                ]
            }
        held = state["claimed_by"].get(body["domain"]) == body["org"]
        if held:
            del state["claimed_by"][body["domain"]]
        return {"released": held}

    async def txt(name: str, *, timeout_s: float) -> list[str]:
        assert timeout_s == org_domains.DNS_TIMEOUT_S
        return list(state["dns"].get(name, []))

    monkeypatch.setattr(tenancy, "ask_router", ask)
    monkeypatch.setattr(hosts, "txt_records", txt)
    return state


async def test_add_answers_the_record_to_publish_and_stores_nothing(cell: dict[str, Any]) -> None:
    out = await org_domains.handle_add(OrgDomainAddInput(org="acme", domain="Acme.COM."))
    assert out.domain == "acme.com" and out.txt_name == "_loom-challenge.acme.com"
    assert out.txt_value == org_domains.challenge("acme", "acme.com")
    assert cell["posted"] == []


async def test_verify_claims_the_domain_only_when_the_record_matches(cell: dict[str, Any]) -> None:
    verify = OrgDomainVerifyInput(org="acme", domain="acme.com")
    with pytest.raises(PreconditionFailedError, match="no TXT record"):
        await org_domains.handle_verify(verify)
    # Another org's value, published at the same name, proves nothing for acme.
    cell["dns"]["_loom-challenge.acme.com"] = [
        "v=spf1 -all",
        org_domains.challenge("beta", "acme.com"),
    ]
    with pytest.raises(PreconditionFailedError):
        await org_domains.handle_verify(verify)
    assert cell["posted"] == []
    # A record with non-ASCII text (typographic quotes, bytes not UTF-8) matches nothing.
    value = org_domains.challenge("acme", "acme.com")
    cell["dns"]["_loom-challenge.acme.com"] += [f"\u201c{value}\u201d", "\ufffd"]
    with pytest.raises(PreconditionFailedError, match="no TXT record"):
        await org_domains.handle_verify(verify)
    assert cell["posted"] == []
    cell["dns"]["_loom-challenge.acme.com"].append(f" {value} ")
    out = await org_domains.handle_verify(OrgDomainVerifyInput(org="acme", domain="ACME.com."))
    assert out.domain == "acme.com" and out.verified_at.startswith("2030")
    assert cell["posted"] == [("domain_claim", {"org": "acme", "domain": "acme.com"})]


async def test_a_second_orgs_verify_answers_domain_claimed(cell: dict[str, Any]) -> None:
    cell["claimed_by"]["acme.com"] = "acme"
    cell["dns"]["_loom-challenge.acme.com"] = [org_domains.challenge("beta", "acme.com")]
    with pytest.raises(DomainClaimedError) as claimed:
        await org_domains.handle_verify(OrgDomainVerifyInput(org="beta", domain="acme.com"))
    assert claimed.value.status_code == 409 and claimed.value.code == "DOMAIN_CLAIMED"
    assert cell["claimed_by"] == {"acme.com": "acme"}


async def test_a_dns_lookup_that_fails_is_one_to_retry(
    cell: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hosts, "txt_records", AsyncMock(side_effect=hosts.DnsError("timed out")))
    with pytest.raises(BackendUnavailableError):
        await org_domains.handle_verify(OrgDomainVerifyInput(org="acme", domain="acme.com"))
    assert cell["posted"] == []


@pytest.mark.parametrize("domain", ["gmail.com", "GMail.com.", "corp.example", "localhost"])
async def test_public_and_malformed_domains_are_refused(
    cell: dict[str, Any], monkeypatch: pytest.MonkeyPatch, domain: str
) -> None:
    monkeypatch.setattr(settings, "platform_public_email_domains", "corp.example")
    cell["dns"][f"_loom-challenge.{mail_domains.normalized(domain)}"] = [
        org_domains.challenge("acme", mail_domains.normalized(domain))
    ]
    with pytest.raises(ValidationError):
        await org_domains.handle_add(OrgDomainAddInput(org="acme", domain=domain))
    with pytest.raises(ValidationError):
        await org_domains.handle_verify(OrgDomainVerifyInput(org="acme", domain=domain))
    assert cell["posted"] == []


async def test_list_answers_only_the_orgs_own_domains(cell: dict[str, Any]) -> None:
    cell["claimed_by"].update({"acme.com": "acme", "acme.de": "acme", "beta.com": "beta"})
    out = await org_domains.handle_list(OrgDomainListInput(org="acme"))
    assert [d.domain for d in out.domains] == ["acme.com", "acme.de"]
    assert out.domains[0].verified_at.startswith("2030")
    assert cell["posted"] == [("domains", {"org": "acme"})]
    assert (await org_domains.handle_list(OrgDomainListInput(org="gamma"))).domains == []


async def test_remove_releases_the_orgs_claim_and_nothing_else(cell: dict[str, Any]) -> None:
    cell["claimed_by"]["acme.com"] = "acme"
    out = await org_domains.handle_remove(OrgDomainRemoveInput(org="beta", domain="acme.com"))
    assert out.removed is False and cell["claimed_by"] == {"acme.com": "acme"}
    out = await org_domains.handle_remove(OrgDomainRemoveInput(org="acme", domain="Acme.com"))
    assert out.removed is True and cell["claimed_by"] == {}


async def test_without_a_router_the_ops_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ClickHouse-only deployment, or one cell with no router, holds no claims."""
    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(tenancy, "ask_router", AsyncMock(side_effect=AssertionError))
    monkeypatch.setattr(hosts, "txt_records", AsyncMock(side_effect=AssertionError))
    for handle, model in (
        (org_domains.handle_add, OrgDomainAddInput),
        (org_domains.handle_verify, OrgDomainVerifyInput),
        (org_domains.handle_remove, OrgDomainRemoveInput),
    ):
        with pytest.raises(PreconditionFailedError, match="router"):
            await handle(model(org="acme", domain="acme.com"))
    with pytest.raises(PreconditionFailedError, match="router"):
        await org_domains.handle_list(OrgDomainListInput(org="acme"))


# ── the router's checks of a claim's body ─────────────────────────────────
def test_the_router_takes_only_a_normalized_domain_no_public_provider_serves() -> None:
    assert callable(identity_routes.PATHS["domain_claim"]({"org": "acme", "domain": "acme.com"}))
    for body in (
        {"org": "acme", "domain": "Acme.com"},
        {"org": "acme", "domain": "acme.com."},
        {"org": "acme", "domain": "gmail.com"},
        {"org": "acme", "domain": "acme.com", "extra": 1},
        {"org": "", "domain": "acme.com"},
        {"org": "acme", "domain": 7},
    ):
        assert isinstance(identity_routes.PATHS["domain_claim"](body), str), body
    assert callable(identity_routes.PATHS["domain_release"]({"org": "a", "domain": "gmail.com"}))
    assert isinstance(identity_routes.PATHS["domain_release"]({"org": "a", "domain": "x"}), str)
    assert callable(identity_routes.PATHS["domains"]({"org": "acme"}))
    for body in ({}, {"org": ""}, {"org": "acme", "domain": "acme.com"}):
        assert isinstance(identity_routes.PATHS["domains"](body), str), body


# ── who may join a domain's org ───────────────────────────────────────────
@pytest.mark.parametrize(
    ("authority", "email", "hd", "joins"),
    [
        ("hd", "bob@acme.com", "acme.com", True),
        ("hd", "bob@Acme.COM", "ACME.com.", True),
        # A consumer account made under a work address carries no hd.
        ("hd", "bob@acme.com", "", False),
        ("hd", "bob@acme.com", "other.com", False),
        ("hd", "bob@sub.acme.com", "acme.com", False),
        ("issuer", "bob@acme.com", "", True),
        ("off", "bob@acme.com", "acme.com", False),
        ("issuer", "bob@gmail.com", "gmail.com", False),  # never a public domain
    ],
)
def test_the_domain_authority_decides_who_joins(
    monkeypatch: pytest.MonkeyPatch, authority: str, email: str, hd: str, joins: bool
) -> None:
    monkeypatch.setattr(settings, "oidc_domain_authority", authority)
    assert identity_index.joins_by_domain(email, hd) is joins
