"""Just-in-time accounts for OIDC sign-in: a verified email with no account
in `oidc_jit_org` gets a personal namespace, and an existing one is never
rebuilt (that would hand back its data and an admin grant). A name holding
state with no account is passed over for the same reason. An org's own sign-in
connection provisions in its own org, for the domains it lists, and tags the account
`sso_links.ORG_SSO_TAG`; the deployment's IdP provisions in no org with a serving
connection. A sign-in on an org host names its org (`platform_org`): under
`oidc_jit_org_mode=fixed` JIT provisions there only when that org is oidc_jit_org.

Under `oidc_jit_org_mode=personal` the deployment's IdP provisions only in the org a sign-in
names (`platform_org`), never in oidc_jit_org, and only on an admission: the email owns the
org (the router's email-to-org index answers `check`), a personal org in which no account
was ever made, so its loom.namespaces holds no row, active or not; the owner's new account
also gets the org's admin row. The org verified the email's domain, and the IdP is trusted
for that domain (`identity_index.joins_by_domain`, on the ID token's `hd`). An invitation
admits too: a live grant of the org stored under the email. A refused email's row of the
index is removed: it only sent the sign-in to the wrong org."""

from __future__ import annotations

import enum
import hashlib
import itertools
import logging
import secrets
import time
from typing import TYPE_CHECKING, Any

from server.auth import login
from server.auth.directory import directory
from server.core import leases, pg_mirrors, write_deadline
from server.core.ch import get_client
from server.core.naming import SSO_NAMESPACE_PREFIX

if TYPE_CHECKING:
    from server.auth.org_connections import Connection

log = logging.getLogger(__name__)


async def registry_row(org: str, namespace: str) -> dict[str, Any] | None:
    """The registry row of `namespace`, active or not, read as of every write
    that landed (a concurrent first sign-in may have just written it)."""
    from server.core.ch import own_write_reads

    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            row = await get_client().query_one(
                """
                SELECT active, toString(contact_email) AS contact_email, password_hash = '' AS sso
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                LIMIT 1
                """,
                params={"org": org, "ns": namespace},
            )
    return None if row is None else dict(row)


async def accounts_naming(org: str, ident: str) -> list[dict[str, Any]]:
    """Every registry row in `org` whose contact is `ident`, active or not
    (deleted ones keep it; a released one has it cleared), read as of every
    write that landed."""
    from server.core.ch import own_write_reads

    with own_write_reads():
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await get_client().query_all(
                """
                SELECT namespace, toString(owner_email) AS owner, active, tags,
                       password_hash = '' AS sso
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND contact_email = {ident:String}
                """,
                params={"org": org, "ident": ident},
            )
    return [dict(r) for r in rows]


# Marks an account JIT provisioned, so a sign-in can finish one whose owner
# grant never landed.
JIT_TAG = "oidc-jit"


async def _finish_provisioning(org: str, accounts: list[dict[str, Any]]) -> None:
    """Write the owner grant of an active JIT account that never got one: its
    provisioning wrote the namespace row and failed before the grant. A grant
    revoked or lowered since leaves a row, so it is never given back here."""
    from server.auth.self_signup import insert_owner_grant

    for a in accounts:
        if a["active"] and JIT_TAG in a["tags"] and not await _ever_granted(org, a):
            log.info("oidc jit: finishing %s/%s, whose owner grant never landed", org, a["owner"])
            await insert_owner_grant(org, a["namespace"], a["owner"])


async def _ever_granted(org: str, account: dict[str, Any]) -> bool:
    """Whether any grant row, live, revoked or pending, names the owner."""
    from server.core.ch import own_write_reads

    with own_write_reads():
        row = await get_client().query_one(
            """
            SELECT 1 AS x FROM loom.namespace_grants
            WHERE org = {org:String} AND namespace = {ns:String} AND subject = {sub:String}
            LIMIT 1
            """,
            params={"org": org, "ns": account["namespace"], "sub": account["owner"]},
        )
    return row is not None


# The names a JIT sign-up tries past the first: `<name>-2` to `<name>-6`, then
# random suffixes.
_JIT_SUFFIX_TRIES = 5
_JIT_RANDOM_TRIES = 5
# How long a sign-in waits for another sign-up of the same email to finish.
_JIT_WAIT_S = 10.0


class Name(enum.Enum):
    """What the walk over a JIT sign-up's names found."""

    FREE = enum.auto()  # a name for the new account
    THEIRS = enum.auto()  # the person's account, which a first sign-in elsewhere just wrote
    NONE_FREE = enum.auto()  # every name tried is taken


def account_name(ident: str) -> str:
    """The SSO account name of a verified, lowered email: a readable slug and an email
    hash, so two different emails never collide onto one account."""
    local = ident.split("@", 1)[0]
    slug = "".join(c if c.isalnum() else "-" for c in local).strip("-")[:40] or "user"
    return f"{SSO_NAMESPACE_PREFIX}{slug}-{hashlib.sha256(ident.encode()).hexdigest()[:8]}"


async def jit_provision_for_email(
    email: str, *, connection: Connection | None = None, platform_org: str = "", hd: str = ""
) -> login.Identity | None:
    """Just-in-time provisioning for OIDC: when enabled, a verified email with
    no loom account gets a personal namespace auto-created (in oidc_jit_org, or in the
    org of `connection`, its org's own sign-in connection, which always provisions),
    then resolves like any other account. Returns None (the caller then
    rejects the login) when JIT is off or the email's domain isn't allowed,
    when the deployment's IdP would provision in an org with a serving connection,
    when an account of the person's there is revoked outright, when their
    active account there does not resolve (the cross-org guard), or when no
    free name is found, or when an org host's sign-in names an org (`platform_org`) other
    than oidc_jit_org. Under `oidc_jit_org_mode=personal`: in `platform_org` alone, and
    only on an admission (the module docstring; `hd` is the verified ID token's claim),
    except an org's own connection, which provisions in its org for anyone it admits.
    """
    from server.auth import identity_index, org_connections
    from server.auth.self_signup import CLAIM_TTL_S, email_claim
    from server.auth.sso_links import ORG_SSO_TAG
    from server.settings import settings as _settings

    ident = email.strip().lower()
    if "@" not in ident:
        return None
    if connection is not None:
        if not connection.admits(ident):
            return None
        org, tags, connection_org = connection.org, [JIT_TAG, ORG_SSO_TAG], connection.org
    elif identity_index.personal():
        if not platform_org:
            return None  # nothing new is placed in oidc_jit_org
        org, tags, connection_org = platform_org, [JIT_TAG], ""
        if org in await org_connections.closed_orgs():
            log.info("oidc jit: %s signs in through its own connection; no account", org)
            return None
    else:
        if not _settings.oidc_jit_provision:
            return None
        if platform_org and platform_org != _settings.oidc_jit_org:
            return None  # an org host signs in to its own org, which JIT does not fill
        allowed = _settings.oidc_jit_email_domains_set
        if allowed and ident.rsplit("@", 1)[1] not in allowed:
            return None
        org, tags, connection_org = _settings.oidc_jit_org, [JIT_TAG], ""
        if org in await org_connections.closed_orgs():
            log.info("oidc jit: %s signs in through its own connection; no account", org)
            return None
    base = account_name(ident)
    # One sign-up per email at a time on any replica, under self-signup's claim of
    # the email: a second sign-in waits and finds the account the first wrote.
    try:
        async with leases.holding(
            email_claim(org, ident), ttl_s=CLAIM_TTL_S, wait_s=_JIT_WAIT_S
        ) as held:
            if not held:
                log.warning("oidc jit: sign-up of %r in %s still running elsewhere", ident, org)
                raise login.SignInUnavailable
            return await _provision_jit(
                org,
                ident,
                base,
                tags=tags,
                connection_org=connection_org,
                platform_org=platform_org,
                hd=hd,
            )
    except login.SignInUnavailable:
        raise
    except Exception as e:  # a read or write that failed or ran out of time: retryable
        log.error("oidc jit: sign-up of %r in %s failed: %s", ident, org, e, exc_info=True)
        raise login.SignInUnavailable from e


async def finish_unfinished_account(email: str, *, org: str = "", platform_org: str = "") -> None:
    """Before an OIDC sign-in resolves `email`: write the owner grant of its
    JIT account if that account's provisioning failed before the grant. `org`: the org
    of the sign-in's own connection; '' for the deployment's IdP, a no-op when its JIT is
    off, its org has a serving connection or an org host's sign-in names another org
    (`platform_org`). Under `oidc_jit_org_mode=personal` the org the sign-in names, and a
    no-op with none. Raises `SignInUnavailable` when it cannot read."""
    from server.auth import identity_index, org_connections
    from server.settings import settings as _settings

    ident = email.strip().lower()
    if not org and identity_index.personal():
        if not platform_org:
            return
        org = platform_org
    elif not org:
        org = _settings.oidc_jit_org
        if platform_org and platform_org != org:
            return  # an org host's sign-in: JIT accounts are in oidc_jit_org alone
        if not _settings.oidc_jit_provision or org in await org_connections.closed_orgs():
            return
    try:
        await _finish_provisioning(org, await accounts_naming(org, ident))
    except Exception as e:  # a read or write that failed or ran out of time: retryable
        log.error("oidc jit: finishing %r in %s failed: %s", ident, org, e, exc_info=True)
        raise login.SignInUnavailable from e


async def _provision_jit(
    org: str,
    ident: str,
    base: str,
    *,
    tags: list[str],
    connection_org: str,
    platform_org: str,
    hd: str,
) -> login.Identity | None:
    """`jit_provision_for_email` past its gates, under the email's claim. `connection_org`
    is the org of the connection signing in; '' for the deployment's IdP. `platform_org`:
    the org a personal-mode sign-in names, where only an admission provisions."""
    from server.auth.self_signup import provision_account
    from server.observability import audit

    accounts = await accounts_naming(org, ident)
    # A password account naming the email is no proof the person owns it
    # (self-signup never verified the address), so it is not theirs here.
    if any(a["active"] and a["sso"] for a in accounts):
        return await _resolve_as_written(ident, connection_org, platform_org)  # their account
    if await refuses_new_account(org, ident, accounts):
        return None
    from server.auth import identity_index

    # An org's own connection already admitted the email. Personal-mode admission is for
    # the deployment IdP, whose index only routes: it must not refuse that connection.
    if identity_index.personal() and not connection_org:
        admission = await _admission(org, ident, hd)
    else:
        admission = "member"
    if not admission:
        log.info("oidc jit: nothing admits a new account of %r in %s", ident, org)
        await identity_index.removed(ident, org)
        return None
    owner = admission == "owner"
    found, name = await free_name(org, ident, base, admin=owner)
    if found is Name.THEIRS:
        return await _resolve_as_written(ident, connection_org, platform_org)
    if found is Name.NONE_FREE:
        log.warning("oidc jit: no free name for %r in %s", ident, org)
        return None
    # On a cell, an account is written only in an org it holds (recorded, or 503 for a
    # configured org not placed yet).
    from server.auth import tenancy
    from server.core import org_admins

    write_deadline.start()  # before the check that admits the org
    await tenancy.ensure_held(org, None)
    if owner:
        # The admin row first, as an owner claim's redeem writes it: an account without one
        # would never be made the org's admin again. A failed account write keeps it, since
        # the account may land after the error: the next sign-in finds that account or makes
        # it under the same name and row (`free_name`).
        await org_admins.grant(org, name)
    await provision_account(
        org=org,
        namespace=name,
        subject=name,
        contact_email=ident,
        password_hash="",  # SSO-only account
        description="Auto-provisioned via OIDC SSO.",
        tags=tags,
        index_role="owner" if owner else "member",
    )
    await audit.emit(
        "auth.jit_provisioned",
        org=org,
        namespace=name,
        actor=ident,
        subject={"provider": "oidc", "namespace": name, "org_connection": bool(connection_org)},
    )
    # Two processes that both found the name free write the same row, and
    # ReplacingMergeTree keeps one.
    return await _resolve_as_written(ident, connection_org, platform_org)


async def _admission(org: str, ident: str, hd: str) -> str:
    """What lets `ident` have a new account in `org` under `personal`: `owner` (it owns the
    org, a personal org whose loom.namespaces holds no row, so a released or deleted account
    leaves no owner admission), `domain` (the org verified its domain, and the IdP is
    trusted for it on `hd`, the ID token's claim), `grant` (a live grant of the org is
    stored under it, in any case, as aliases match) or '' (nothing). A member or an invited
    row of the router's index alone never admits: the cell's own rows decide."""
    from server.auth import identity_index
    from server.core.ch import own_write_reads
    from server.core.grant_sql import LIVE_GRANT

    with own_write_reads():
        # The local read first: an org past its first account, for an email no domain
        # admits, needs no router round trip.
        first = not await identity_index.holds_registry_rows(org)
        by_domain = identity_index.joins_by_domain(ident, hd)
        if first or by_domain:
            known = await identity_index.admissions(ident, org)
            if first and "owner" in known:
                return "owner"
            if by_domain and "domain" in known:
                return "domain"
        granted = await get_client().query_one(
            "SELECT 1 AS x FROM loom.namespace_grants FINAL WHERE org = {org:String} "
            f"AND lower(subject) = {{ident:String}} AND {LIVE_GRANT} LIMIT 1",
            params={"org": org, "ident": ident},
        )
    return "grant" if granted is not None else ""


async def refuses_new_account(org: str, ident: str, accounts: list[dict[str, Any]]) -> bool:
    """Whether `ident` gets no new SSO account in `org` beside `accounts`, the
    registry rows naming it there, none of them an active SSO account."""
    # A password account is someone else's to sit beside: a password sign-in
    # with the email still finds that account, and a revocation of the address
    # reaches both (`aliases.spellings`). The address is freed by releasing
    # that account (`loom claim-release`).
    if any(a["active"] for a in accounts):
        log.info("a password account names %r in %s; no new SSO account", ident, org)
        return True
    # Any account naming the email counts, a password one too: its owner may
    # be the person offboarded. A squatter's is released (`loom claim-release`
    # clears its email), not revoked, to free the address.
    if await _any_revoked(accounts):
        # Offboarded: a fresh name would be a new subject past the revoke.
        log.info("an account of %r in %s is revoked; no new SSO account", ident, org)
        return True
    return False


async def free_name(org: str, ident: str, base: str, *, admin: bool = False) -> tuple[Name, str]:
    """The first name free for a new account: `base`, `base-2` and on, then
    random suffixes, so taking every predictable name cannot lock the person
    out. A taken name is never rebuilt: that would hand back its data and an
    admin grant. Nor is a name with no registry row taken when a live org admin
    row names it (its account would sign in as that org's admin) or it holds
    state (`holds_state`) its account would inherit. With `admin` the new account
    becomes the org's admin anyway (a personal org's owner), so an admin row is
    no obstacle, and a retry takes the name and row its failed write left."""
    predictable = [base, *(f"{base}-{n}" for n in range(2, _JIT_SUFFIX_TRIES + 2))]
    random_names = (f"{base}-{secrets.token_hex(4)}" for _ in range(_JIT_RANDOM_TRIES))
    for ns in itertools.chain(predictable, random_names):
        row = await registry_row(org, ns)
        if row is None:
            if (admin or not await admin_row_live(org, ns)) and not await holds_state(org, ns):
                return Name.FREE, ns
        elif is_their_account(row, ident):
            return Name.THEIRS, ns
    return Name.NONE_FREE, ""


async def holds_state(org: str, namespace: str) -> bool:
    """Whether `namespace`, which has no registry row, holds state a new account under it
    would inherit: data, a live grant on it, a webhook, an open erasure and the like
    (`NamespaceDirectory.in_use`). Raises when that cannot be read."""
    return await directory().in_use(org, namespace)


def is_their_account(row: dict[str, Any] | None, ident: str) -> bool:
    """Whether registry `row` is an active SSO-only account naming `ident`: one only the
    email's sign-in reaches."""
    return row is not None and bool(row["active"] and row["sso"]) and row["contact_email"] == ident


async def admin_row_live(org: str, namespace: str) -> bool:
    """Whether a live org admin row names `namespace`, read as of every write that landed.
    A redeem or an owner's sign-in whose account write failed can leave one with no
    account."""
    from server.core import org_admins
    from server.core.ch import own_write_reads

    with own_write_reads():
        return await org_admins.is_admin(org, namespace)


async def _any_revoked(accounts: list[dict[str, Any]]) -> bool:
    """Whether the subject of any of `accounts` is revoked outright."""
    from server.auth.revocation import subjects_revoked

    subjects = {a["namespace"] for a in accounts} | {a["owner"] for a in accounts}
    return await subjects_revoked(sorted(subjects - {""}), issued_at=int(time.time()))


async def _resolve_as_written(
    ident: str, org: str, platform_org: str = ""
) -> login.Identity | None:
    """`resolve_identity_for_email` (in `org` for its connection, in `platform_org` for a
    personal-mode sign-in), reading every write that landed."""
    from server.core.ch import own_write_reads

    with own_write_reads():
        return await login.resolve_identity_for_email(ident, org=org, platform_org=platform_org)
