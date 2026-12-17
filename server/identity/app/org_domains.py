"""org.domain.add / org.domain.verify / org.domain.list / org.domain.remove handlers: an
org's admin proves the org holds a mail domain (docs/architecture/cells.md, "Platform
sign-in").

add answers a TXT record to publish at `_loom-challenge.<domain>`, whose value is an HMAC
of the org and the domain under a key of the root secret, so nothing is stored until
verify recomputes it and finds it published; verify then records the claim at the router,
one org a domain. A root-secret rotation or a move of the org to another cell changes the
value: add again before verify. A verified domain is not checked again; list answers the
org's domains, and remove releases one, and no account goes with it. Public mail domains
(`mail_domains.public`) are refused. The ops need a cell with a router, which holds the
claims (409 elsewhere).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import logging

from server.auth import identity_index
from server.core import hosts, mail_domains
from server.core.errors import BackendUnavailableError, PreconditionFailedError, ValidationError
from server.identity.api.models_org_domains import (
    OrgDomain,
    OrgDomainAddInput,
    OrgDomainAddOutput,
    OrgDomainListInput,
    OrgDomainListOutput,
    OrgDomainRemoveInput,
    OrgDomainRemoveOutput,
    OrgDomainVerifyInput,
    OrgDomainVerifyOutput,
)
from server.identity.app.org_admin import one_org, own_authority
from server.settings import settings

log = logging.getLogger(__name__)

TXT_PREFIX = "_loom-challenge."
VALUE_PREFIX = "loom-challenge="
DNS_TIMEOUT_S = 5.0  # not a setting: one TXT query an admin waits for
_KEY_LABEL = b"loom.org_domains.challenge"


def _fields(*parts: bytes) -> bytes:
    return b"".join(len(p).to_bytes(4, "big") + p for p in parts)


def challenge(org: str, domain: str) -> str:
    """The TXT value that proves `org` holds `domain`."""
    key = hmac.new(settings.jwt_secret.encode(), _KEY_LABEL, hashlib.sha256).digest()
    mac = hmac.new(key, _fields(org.encode(), domain.encode()), hashlib.sha256).digest()
    return VALUE_PREFIX + base64.b32encode(mac).decode().rstrip("=").lower()


def _require_router() -> None:
    if not identity_index.on():
        raise PreconditionFailedError(
            "verified domains need a deployment of cells with a router "
            "(LOOM_CELL, LOOM_CELL_ROUTER_URL)"
        )


def _domain(value: str) -> str:
    domain = mail_domains.normalized(value)
    if not domain:
        raise ValidationError(f"{value!r} is not a domain name of two labels or more")
    return domain


def _claimable(value: str) -> str:
    domain = _domain(value)
    if mail_domains.public(domain):
        raise ValidationError(f"{domain} is a public mail domain, which no org may verify")
    return domain


async def handle_add(input: OrgDomainAddInput) -> OrgDomainAddOutput:
    one_org(input.org)
    own_authority(input.org)
    _require_router()
    domain = _claimable(input.domain)
    return OrgDomainAddOutput(
        org=input.org,
        domain=domain,
        txt_name=TXT_PREFIX + domain,
        txt_value=challenge(input.org, domain),
    )


async def handle_verify(input: OrgDomainVerifyInput) -> OrgDomainVerifyOutput:
    one_org(input.org)
    own_authority(input.org)
    _require_router()
    domain = _claimable(input.domain)
    try:
        published = await hosts.txt_records(TXT_PREFIX + domain, timeout_s=DNS_TIMEOUT_S)
    except hosts.DnsError as e:  # a lookup the admin retries
        log.info("org.domain.verify: the TXT lookup of %s failed: %r", domain, e.__cause__ or e)
        raise BackendUnavailableError(
            f"the TXT record at {TXT_PREFIX}{domain} could not be read; try again",
            operation="org.domain.verify",
        ) from e
    # As bytes: compare_digest refuses a str holding anything but ASCII, which a record may.
    expected = challenge(input.org, domain).encode()
    if not any(hmac.compare_digest(v.strip().encode(), expected) for v in published):
        raise PreconditionFailedError(
            f"no TXT record at {TXT_PREFIX}{domain} holds the value org.domain.add answered; "
            "publish it, wait for DNS to serve it, and verify again"
        )
    verified_at = await identity_index.domain_claim(input.org, domain)
    return OrgDomainVerifyOutput(org=input.org, domain=domain, verified_at=verified_at)


async def handle_list(input: OrgDomainListInput) -> OrgDomainListOutput:
    one_org(input.org)
    _require_router()
    held = await identity_index.domains(input.org)
    return OrgDomainListOutput(org=input.org, domains=[OrgDomain.model_validate(d) for d in held])


async def handle_remove(input: OrgDomainRemoveInput) -> OrgDomainRemoveOutput:
    one_org(input.org)
    own_authority(input.org)
    _require_router()
    domain = _domain(input.domain)
    removed = await identity_index.domain_release(input.org, domain)
    return OrgDomainRemoveOutput(org=input.org, domain=domain, removed=removed)
