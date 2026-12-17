"""org.issuers.set / org.issuers.get / org.issuers.delete handlers: an org's admin registers
the org's own end-user token issuers (`server.auth.org_issuers`).

The ops answer 409 on a ClickHouse-only deployment, which has no table: its end-user
issuers are the deployment's (`LOOM_JWT_END_USER_ISSUERS_JSON`). The set refuses an issuer
the deployment already accepts tokens of (Loom's own, a federated or a platform end-user
issuer), so one `iss` never names two key sets, a `jwks_url` that is not https at a public
host, and a new issuer past `MAX_PER_ORG`. A change keeps every field it leaves out.
"""

from __future__ import annotations

from server.auth import org_issuers
from server.core import pg
from server.core.errors import NotFoundError, PreconditionFailedError
from server.identity.api.models_org_issuers import (
    OrgIssuer,
    OrgIssuersDeleteInput,
    OrgIssuersDeleteOutput,
    OrgIssuersGetInput,
    OrgIssuersOutput,
    OrgIssuersSetInput,
)
from server.identity.app.org_admin import one_org, own_authority
from server.settings import settings


def _require_postgres() -> None:
    if not pg.enabled():  # no table: ClickHouse alone has the deployment's issuers only
        raise PreconditionFailedError(org_issuers.NEEDS_POSTGRES)


async def _output(org: str) -> OrgIssuersOutput:
    return OrgIssuersOutput(
        org=org,
        issuers=[
            OrgIssuer(
                issuer=i.issuer,
                jwks_url=i.jwks_url,
                audiences=list(i.audiences),
                enabled=i.enabled,
                version=i.version,
            )
            for i in await org_issuers.rows(org)
        ],
        takes_effect_within_s=settings.org_identity_cache_s,
    )


async def _refuse(issuer: str, jwks_url: str | None) -> None:
    if org_issuers.deployment_accepts(issuer):
        raise PreconditionFailedError(
            "the deployment already accepts tokens of this issuer; an org registers its own"
        )
    if jwks_url is None:
        return
    from server.core import webhooks

    refusal, *_ = await webhooks.pinned_target(jwks_url, schemes=("https",))
    if refusal:
        raise PreconditionFailedError(f"the jwks_url is refused: {refusal}")


async def handle_set(input: OrgIssuersSetInput) -> OrgIssuersOutput:
    one_org(input.org)
    own_authority(input.org)
    _require_postgres()
    await _refuse(input.issuer, input.jwks_url)
    audiences = None if input.audiences is None else sorted(set(input.audiences))
    try:
        written = await org_issuers.write(
            input.org,
            input.issuer,
            jwks_url=input.jwks_url,
            audiences=audiences,
            enabled=input.enabled,
        )
    except org_issuers.TooMany:
        raise PreconditionFailedError(
            f"the org has {org_issuers.MAX_PER_ORG} token issuers, the most it may have; "
            "delete one first"
        ) from None
    if written is None:
        raise NotFoundError(
            f"the org has no issuer {input.issuer!r}; jwks_url is required to create one"
        )
    return await _output(input.org)


async def handle_get(input: OrgIssuersGetInput) -> OrgIssuersOutput:
    one_org(input.org)
    _require_postgres()
    return await _output(input.org)


async def handle_delete(input: OrgIssuersDeleteInput) -> OrgIssuersDeleteOutput:
    one_org(input.org)
    own_authority(input.org)
    _require_postgres()
    return OrgIssuersDeleteOutput(
        deleted=await org_issuers.delete(input.org, input.issuer),
        takes_effect_within_s=settings.org_identity_cache_s,
    )
