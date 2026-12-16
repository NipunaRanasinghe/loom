"""Password-based sign-in: verify email-or-namespace + password, mint a JWT
with the user's full namespace set.

The namespace set is the namespaces the person owns (by
contact email) plus every *restricted* namespace they hold an active direct
grant on. A restricted namespace is read only by a token
that names it, and the live grant is re-checked on every call, so naming
it here removes the "sign in with a different token" dead end for the
maintainers and approved readers of a restricted repository without
widening anything a revoked grant would still have to close. Standard
namespaces are not added: they authorize through the grant already, and a
name on a 365-day token would outlive the grant.

A soft-deleted restricted namespace is named only to its admins (a live direct
admin grant), who decide whether it comes back: every op that brings one back asks
the gate at admin, which still needs the token's own role there. The name follows
the grant alone, as for an active one: a token minted later with re-read roles
(an OAuth refresh) keeps its names, as a role change alone never changes them. No
fan-out, default or dashboard listing takes in a soft-deleted namespace
(`namespace_kinds.deleted`), so the name serves only calls that address it."""

from __future__ import annotations

import asyncio
import functools
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from server.auth import attempts, org_host
from server.auth.attempts import Attempts, address_key, client_address
from server.auth.claim_codes import UNCLAIMED_SQL
from server.auth.jwt import mint_token
from server.auth.passwords import hash_password, verify_password_off_loop
from server.core import pg_mirrors, pg_registry
from server.core.ch import get_client, own_write_reads

log = logging.getLogger(__name__)
router = APIRouter()

_JWT_TTL_SECONDS = 365 * 86400


# Credentials are `repr=False`: a model that reaches a log line or a
# traceback shows every field but these.
class LoginInput(BaseModel):
    # email or namespace name — looked up in that order
    identifier: Annotated[str, Field(min_length=1, max_length=320)]
    password: Annotated[str, Field(min_length=1, max_length=256, repr=False)]
    # The org whose account signs in; empty: the org host's, else LOOM_SELF_SIGNUP_ORG.
    # Ignored on an org host, which names its own.
    org: Annotated[str, Field(max_length=2048)] = ""


class LoginOutput(BaseModel):
    token: str = Field(repr=False)
    subject: str
    org: str
    namespaces: list[str]
    expires_at: datetime


# A signed-in person: (subject, org, namespaces, roles).
Identity = tuple[str, str, list[str], list[str]]

# Generic auth-failure message — never leak whether the account exists. It names the
# org field always, so it never says whether the account is in another org.
BAD_CREDENTIALS = (
    "Invalid email or password. An account of another org signs in with its org named, "
    "or on its org's host."
)
_BAD_CREDS = {"code": "AUTH_INVALID", "message": BAD_CREDENTIALS}
# Why a password is refused for an org that signs in through its own identity provider.
ORG_SSO_ONLY = "this org signs in through its identity provider; use its org host"

# Failed sign-ins per identifier (guessing one account's password) and per
# client address (spraying many accounts), per 15 minutes. Each attempt is
# recorded and recounted before its password is checked, so a concurrent burst
# reaches the check at most `limit` times.
_by_identifier = Attempts("login.identifier", 10, 900)
_by_address = Attempts("login.address", 50, 900)


class LoginThrottled(Exception):
    """Too many failed sign-ins for this identifier or address; retry later."""

    retry_after_s = 900
    message = "Too many failed sign-ins; try again later."


class LoginBusy(LoginThrottled):
    """This process is checking as many sign-ins as it takes at once; retry shortly."""

    retry_after_s = 1
    message = "Too many sign-ins at once; try again in a second."


class SignInUnavailable(Exception):
    """A sign-in could not read or write what it needs; retry later."""


@functools.cache
def _unknown_account_hash() -> str:
    """A real argon2id hash of a random secret, verified against when no
    account matches, so an unknown identifier costs one full hash like a
    wrong password does. A malformed placeholder would be rejected in
    microseconds, which tells an attacker which accounts exist."""
    return hash_password(secrets.token_urlsafe(24))


async def verify_as_unknown(password: str) -> None:
    """One full hash against no account, so a miss costs what a wrong password does."""
    await verify_password_off_loop(await asyncio.to_thread(_unknown_account_hash), password)


def password_org(named: str = "") -> str:
    """The org a password sign-in reads accounts in: the org host's, else the one the
    request names, else LOOM_SELF_SIGNUP_ORG. Never every org."""
    from server.settings import settings

    return org_host.current() or named.strip() or settings.self_signup_org


async def resolve_user_credentials(
    identifier: str, password: str, *, address: str = "", org: str = ""
) -> Identity | None:
    """Verify (email-or-namespace + password) → (subject, org, namespaces, roles).

    Shared by /v1/auth/login and the OAuth /authorize endpoint so the two can't
    drift on identity / namespace-set / admin-role resolution. Returns None on
    bad credentials (caller picks the error shape); raises LoginThrottled past
    the failure limit for the identifier or `address`. Always runs one
    password hash so response timing doesn't leak account existence. Only the
    accounts of one org are candidates (`password_org` of `org`).
    """
    ident = identifier.strip().lower()
    in_org = password_org(org)
    return await throttled(ident, address, lambda: _check_credentials(ident, password, in_org))


async def throttled[T](
    ident: str, address: str, check: Callable[[], Awaitable[T | None]]
) -> T | None:
    """Run `check` of a secret for `ident` under the sign-in limits: it counts
    as a failure unless it answers something. Raises LoginThrottled past the
    limit for `ident` or `address`, LoginBusy when no check slot frees."""
    by_address = [(_by_address, address_key(address))] if address else []
    gates = [(_by_identifier, ident), *by_address]
    try:
        async with attempts.slot():
            admitted = await attempts.admit(gates)
            if admitted is None:
                raise LoginThrottled
            try:
                resolved = await check()
            except BaseException:
                # A check that crashed (a ClickHouse timeout) judged nothing.
                await _release_quietly(admitted)
                raise
            if resolved is not None:
                await attempts.release(admitted)
            return resolved
    except attempts.Busy as e:
        raise LoginBusy from e


async def _release_quietly(admitted: attempts.Admission) -> None:
    try:
        await attempts.release(admitted)
    except Exception as e:  # noqa: BLE001 — the check's own error is the one to raise
        log.warning("login: could not release a crashed attempt: %s", e)


async def _check_credentials(ident: str, password: str, org: str) -> Identity | None:
    if not ident:
        # Agent accounts name no email: a blank identifier would test the
        # password against every one of them. Timed as an unknown account.
        await verify_as_unknown(password)
        return None
    ch = get_client()
    # An unclaimed agent's claim code is no password: it only claims
    # (`server.identity.app.agent_claim`), and its row is timed as unknown here.
    # Email first (one email may own several namespaces → mint with all of them).
    # Both reads name the org, so another org's row is never read, nor picked when the same
    # password verifies it; the name fallback is then a primary-key read.
    params = {"ident": ident, "org": org}
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows = await ch.query_all(
            """
            SELECT namespace, owner_email, org, password_hash, contact_email
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND contact_email = {ident:String} AND active = 1
              AND password_hash != '' AND NOT {unclaimed}
            """.replace("{unclaimed}", UNCLAIMED_SQL),
            params=params,
        )
    if not rows:  # fallback: identifier is a namespace name
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await ch.query_all(
                """
                SELECT namespace, owner_email, org, password_hash, contact_email
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND namespace = {ident:String} AND active = 1
                  AND password_hash != '' AND NOT {unclaimed}
                """.replace("{unclaimed}", UNCLAIMED_SQL),
                params=params,
            )
    if not rows:
        await verify_as_unknown(password)
        return None
    # The password proves one credential, not every row that shares the
    # email or name: sign in as the row it verifies, and mint only the
    # namespaces behind that same stored hash in that same org. Another
    # password row for the address (a sign-up race, another org) stays out.
    primary = None
    for r in rows:
        if await verify_password_off_loop(r["password_hash"], password):
            primary = r
            break
    if primary is None:
        return None
    same_credential = [
        r
        for r in rows
        if r is not primary
        and r["org"] == primary["org"]
        and r["password_hash"] == primary["password_hash"]
    ]
    return await _with_restricted_grants(_identity_from_rows([primary, *same_credential]))


async def _with_restricted_grants(
    identity: Identity,
) -> Identity:
    """Add the restricted namespaces the person holds a grant on to a resolved
    identity (password and OIDC share it so the two never drift on the
    namespace set)."""
    subject, org, namespaces, roles = identity
    namespaces = await widen_with_restricted_grants(subject, org, namespaces)
    if roles == ["writer"] and await _org_admin(subject, org):
        roles = ["org_admin"]
    return subject, org, namespaces, roles


async def roles_at_issue(
    subject: str,
    org: str,
    roles: list[str],
    *,
    read_must_answer: bool = False,
    from_connection: bool = False,
) -> tuple[list[str], int]:
    """`roles` as a token issued now may carry them, and that issue time: org_admin only
    when the org admin row, read after the time was taken, is live. For a mint whose roles
    an earlier request read. A removal the read misses landed after the issue time, so its
    cutoff ends the token. A failed read answers writer, or with `read_must_answer` raises:
    a mint that saves its roles for later refreshes must not save a demotion. A session of
    an org sign-in connection (`from_connection`) holds org_admin through the connection's
    admin group, which its sign-in and each refresh read, so its roles stand."""
    issued_at = int(time.time())
    if "org_admin" in roles and not from_connection:
        read = _holds_org_admin if read_must_answer else _org_admin
        roles = ["org_admin"] if await read(subject, org) else ["writer"]
    return roles, issued_at


async def _holds_org_admin(subject: str, org: str) -> bool:
    """Whether `subject` holds a live org admin row of `org` (an owner claim it redeemed,
    docs/architecture/cells.md "Owner claims"), read as of every removal that returned.
    A failed read raises."""
    from server.core import org_admins

    with own_write_reads():
        return await org_admins.is_admin(org, subject)


async def _org_admin(subject: str, org: str) -> bool:
    """`_holds_org_admin`, with a failed read answering no: the sign-in goes on with writer,
    the lesser role."""
    try:
        return await _holds_org_admin(subject, org)
    except Exception:  # noqa: BLE001 — a sign-in never fails on this read; writer is the lesser role
        log.warning("login: org admin read failed for %r in %r; signing in as writer", subject, org)
        return False


async def widen_with_restricted_grants(subject: str, org: str, namespaces: list[str]) -> list[str]:
    """`namespaces` (the person's own, first — their order is
    the read priority) followed by every restricted namespace in `org` the
    subject holds a live direct grant on: a live namespace at any role, a soft-deleted
    one at admin; sorted, deduplicated.
    Only restricted rows are added — see the module docstring. A failed read
    leaves the set as it was: a login must never fail on this lookup, and
    the owned namespaces alone are the safe fallback."""
    ch = get_client()
    try:
        from server.auth.aliases import subject_aliases
        from server.core.grant_sql import LIVE_GRANT

        subjects = [s.lower() for s in await subject_aliases(org, subject, ch=ch)]
        # LIVE_GRANT's columns are the grant row's: the namespaces side
        # selects none of them.
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await ch.query_all(
                """
                SELECT g.namespace AS namespace
                FROM (SELECT * FROM loom.namespace_grants FINAL) AS g
                INNER JOIN (SELECT org, namespace, classification, active
                            FROM loom.namespaces FINAL) AS n
                    ON n.org = g.org AND n.namespace = g.namespace
                WHERE g.org = {org:String}
                  AND lower(g.subject) IN {subs:Array(String)}
                  AND {live}
                  AND toString(n.classification) = 'restricted'
                  AND (ifNull(n.active, true) = true OR g.role = 'admin')
                ORDER BY g.namespace
                """.replace("{live}", LIVE_GRANT),
                params={"org": org, "subs": subjects},
            )
    except Exception:
        log.warning(
            "login: restricted-grant lookup failed for %r in %r; token names owned namespaces only",
            subject,
            org,
            exc_info=True,
        )
        return list(namespaces)
    own = list(namespaces)
    seen = set(own)
    extra = sorted({str(r.get("namespace") or "") for r in rows if r.get("namespace")} - seen)
    return own + extra


def _identity_from_rows(rows: list[dict[str, Any]], *, verified_email: str = "") -> Identity:
    """Map matched loom.namespaces rows → (subject, org, namespaces, roles).

    Shared by password login and OIDC so the two can't drift on identity /
    namespace-set / admin-role resolution. `verified_email` is the address an
    identity provider vouched for; password login has none.
    """
    primary = rows[0]
    subject = primary["owner_email"]
    namespaces = sorted({r["namespace"] for r in rows})
    return (
        subject,
        primary["org"],
        namespaces,
        platform_roles(subject, verified_email=verified_email),
    )


def platform_roles(subject: str, *, verified_email: str = "") -> list[str]:
    """`["platform_admin"]` when LOOM_PLATFORM_ADMINS names this principal,
    else `["writer"]`.

    An email entry matches only an email an identity provider verified:
    self-signup never verifies `contact_email`, so matching it would let anyone
    who types an operator's address first become platform admin. A handle entry
    (no `@`) matches the login subject, which first-claim signup binds to one
    account.
    """
    from server.settings import settings

    admins = settings.platform_admins_set
    handle = subject.strip().lower()
    email = verified_email.strip().lower()
    if ("@" not in handle and handle in admins) or (email and email in admins):
        return ["platform_admin"]
    return ["writer"]


async def refreshed_roles(subject: str, org: str, roles: list[str]) -> list[str] | None:
    """The roles an OAuth refresh may carry now, or None when the subject has
    no active account left in `org` (deactivated, claim-released) — the refresh
    chain ends there. Re-derived from LOOM_PLATFORM_ADMINS, so removing a host demotes
    their next refresh; org_admin is kept as the grant carried it, and the mint reads
    its row (`roles_at_issue`). A refresh never promotes. An account's stored
    email counts only when it is verified (`VERIFIED_EMAIL_SQL`), as at sign-in
    (`platform_roles`)."""
    from server.core.grant_sql import VERIFIED_EMAIL_SQL

    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await get_client().query_one(
            """
            SELECT count() AS accounts,
                   -- an owner's other rows (a personal namespace) name no email
                   anyIf(contact_email, contact_email != '' AND {verified}) AS verified_email
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND owner_email = {sub:String} AND active = 1
            """.replace("{verified}", VERIFIED_EMAIL_SQL),
            params={"org": org, "sub": subject},
        )
    row = row or {}  # typed optional; the aggregate answers one row, a count of 0 for none
    if not int(row.get("accounts") or 0):
        return None
    if "platform_admin" not in roles:
        return ["org_admin"] if "org_admin" in roles else ["writer"]
    return platform_roles(subject, verified_email=str(row.get("verified_email") or ""))


async def resolve_identity_for_email(
    email: str, *, org: str = "", platform_org: str = ""
) -> Identity | None:
    """Map an externally-verified email (e.g. an OIDC id_token's) to a loom
    identity. No password — the IdP already authenticated the user. Matches
    active SSO-only accounts (no password) by contact_email, and password
    accounts linked to the email (`sso_links`). An unlinked password account
    is never matched: self-signup takes any typed email unverified, so
    matching it would hand a stranger's namespace to whoever owns the address
    at the IdP. None when nothing matches. With `org`, for that org's own sign-in
    connection: only `org`'s accounts, and no platform role; else the deployment
    IdP's view (`sso_links.env_scope`), within `platform_org` alone when a sign-in under
    `oidc_jit_org_mode=personal` names the org it signs in to, so an email with accounts
    in several orgs signs in to the one named.
    """
    from server.auth import sso_links

    ident = email.strip().lower()
    if not ident:  # rows with no email (agents', bots') are nobody's to sign in as
        return None
    ch = get_client()
    seen = await sso_links.scope(org, platform_org=platform_org)
    # Every org's accounts decide (two orgs naming the email refuse), so an org that owes
    # the mirror its row is read from the head instead.
    columns = (
        "namespace",
        "owner_email",
        "org",
        "password_hash",
        "contact_email",
        "active",
        "tags",
    )
    with pg_registry.patching(columns, "contact_email = $2 AND active", ident) as patch:
        params = {"ident": ident, **seen.params}
        source = await patch.source(params)
        rows = await ch.query_all(
            f"""
            SELECT namespace, owner_email, org, password_hash, contact_email
            FROM {source}
            WHERE contact_email = {{ident:String}} AND active = 1{seen.rows}
              AND (password_hash = '' OR (org, namespace) IN (
                  SELECT org, namespace FROM loom.sso_links FINAL
                  WHERE email = {{ident:String}} AND linked = 1{seen.links}
              ))
            ORDER BY org, namespace
            """,
            params=params,
        )
    if not rows:
        return None
    # Fail closed on cross-org ambiguity: an externally-verified email must map
    # to exactly one org, else we can't safely choose the caller's tenant (a
    # namespace in another org sharing this contact_email could otherwise
    # capture the login). Same email may own several namespaces in ONE org.
    if len({r["org"] for r in rows}) > 1:
        return None
    # Likewise two owners (a password account linked beside another's): the
    # first row's subject would win, and with it the other's namespaces.
    if len({r["owner_email"] for r in rows}) > 1:
        return None
    # An org's IdP vouches within its org only: no platform role from its email.
    return await _with_restricted_grants(
        _identity_from_rows(rows, verified_email="" if org else ident)
    )


@router.post("/v1/auth/login", response_model=LoginOutput)
async def login(input: LoginInput, request: Request) -> LoginOutput:
    # With SSO on, the identity provider is the only way in: a local password
    # would skip its MFA and outlive a deactivation there. An operator who is
    # locked out mints a token on the host (`loom mint-token`).
    org = password_org(input.org)
    if refusal := await sso_only_refusal(org):
        raise HTTPException(
            status_code=404, detail={"code": "PASSWORD_LOGIN_SSO", "message": refusal}
        )
    # Before the role read in `resolve_user_credentials`: a removal of the org admin row
    # that read misses postdates the token, so its cutoff ends it.
    issued_at = int(time.time())
    try:
        resolved = await resolve_user_credentials(
            input.identifier, input.password, address=client_address(request), org=org
        )
    except LoginThrottled as e:
        raise HTTPException(
            status_code=429,
            detail={
                "code": "RATE_LIMITED",
                "message": e.message,
            },
            headers={"Retry-After": str(e.retry_after_s)},
        ) from e
    if resolved is None:
        raise HTTPException(status_code=401, detail=_BAD_CREDS)
    subject, org, namespaces, roles = resolved
    token = mint_token(
        subject=subject,
        org=org,
        namespaces=namespaces,
        roles=roles,
        ttl_seconds=_JWT_TTL_SECONDS,
        is_service_account=False,
        issued_at=issued_at,
    )
    expires_at = datetime.fromtimestamp(issued_at + _JWT_TTL_SECONDS, UTC).replace(tzinfo=None)
    return LoginOutput(
        token=token,
        subject=subject,
        org=org,
        namespaces=namespaces,
        expires_at=expires_at,
    )


async def sso_only_refusal(org: str) -> str:
    """Why a password or a sign-up is refused in `org`: the deployment signs in through
    its identity provider, or the org through its own (`org_connections.sso_only`); ''
    when neither does."""
    from server.auth import org_connections
    from server.settings import settings

    if settings.oauth_login_provider == "oidc":
        return "this deployment uses SSO; sign in via your identity provider"
    if await org_connections.sso_only(org):
        return ORG_SSO_ONLY
    return ""


def attach(app: Any) -> None:
    app.include_router(router)
