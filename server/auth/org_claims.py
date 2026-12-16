"""Owner claims (docs/architecture/cells.md, "Owner claims"): how an org created in the
directory gets its first org admin: the router's on a cell, or with no router under the
ClickHouse authority the deployment's own (`local_orgs`).

org.create and a verified self-service sign-up answer a one-time claim. Its owner posts it
to `/org/claim` at the host of the org's cell, which checks it against the cell's copy of
the org's row, writes nothing and answers a page with the redeem form.
The redeem spends the claim in the directory first (`claimed`, a compare-and-set under the
org's name lock or lease), and only then makes the owner's account and its `loom.org_admins`
row, so two redeems of one claim never both make one. The owner's identity comes through the
deployment's one sign-in method: the platform identity provider under
`oauth_login_provider='oidc'`, a password otherwise.
"""

from __future__ import annotations

import html
import logging
import time
from datetime import UTC, datetime
from typing import Any, Protocol

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response

from server.auth import local_orgs, tenancy
from server.auth.attempts import Attempts, address_key, client_address
from server.core import org_admins, org_names, pg_mirrors, write_deadline
from server.core.errors import (
    ORG_REFUSED,
    BackendUnavailableError,
    LoomServerError,
    WrongCellError,
)
from server.settings import settings

log = logging.getLogger(__name__)
router = APIRouter()

CLAIM_PATH = "/org/claim"
_REDEEM_PATH = "/org/claim/redeem"
_TITLE = "Claim your Loom org"
# Claims posted that matched no live claim, per address: each costs a Postgres read, and a
# claim is 256 bits, so this bounds the reads, not the guessing.
_failed_by_address = Attempts("org.claim", 30, 900)


def _ttl_s() -> int:
    return settings.org_owner_claim_ttl_hours * 3600


async def ask_directory(org: str, what: str, method: str, path: str, **kw: Any) -> dict[str, Any]:
    """Call the router's org directory route `path` for this cell."""
    return await tenancy.ask_router(
        org, what, method, f"/cells/v1/cells/{settings.cell}/orgs{path}", **kw
    )


class OrgDirectory(Protocol):
    """The org directory owner claims read and write: the router's on a cell (`_Router`),
    or with no router under the ClickHouse authority `local_orgs`."""

    async def get(self, org: str) -> dict[str, Any]: ...

    async def create(
        self,
        name: str,
        display_name: str,
        origin: org_names.OrgOrigin,
        actor: str,
        *,
        nonce: str,
        claim_hash: bytes,
        claim_ttl_s: int,
    ) -> dict[str, Any]: ...

    async def update(
        self,
        name: str,
        version: int,
        actor: str,
        *,
        display_name: str | None = None,
        claim: tuple[bytes, int, int] | None = None,
        state: org_names.OrgState | None = None,
    ) -> dict[str, Any]: ...

    async def claimed(self, name: str, claim_version: int, claim_hash: bytes) -> dict[str, Any]: ...

    async def delete(
        self, name: str, actor: str, *, grace_s: int, immediate: bool, reason: str
    ) -> dict[str, Any]: ...

    async def list_rows(
        self,
        after: str,
        limit: int,
        *,
        state: str | None = None,
        on_cell: str | None = None,
        origin: str | None = None,
        unclaimed_before: datetime | None = None,
    ) -> list[dict[str, Any]]: ...

    async def claimable(self, org: str) -> org_admins.Claimable | None: ...


class _Router:
    """The router's org directory for this cell, which answers its rows; a claim is
    checked against the cell's synced copy (`org_admins.claimable`)."""

    async def get(self, org: str) -> dict[str, Any]:
        return await ask_directory(org, "org read", "GET", "/get", params={"name": org})

    async def create(
        self,
        name: str,
        display_name: str,
        origin: org_names.OrgOrigin,
        actor: str,
        *,
        nonce: str,
        claim_hash: bytes,
        claim_ttl_s: int,
    ) -> dict[str, Any]:
        body = {
            "name": name,
            "display_name": display_name,
            "origin": origin,
            "actor": actor,
            "nonce": nonce,
            "owner_claim_sha256": claim_hash.hex(),
            "owner_claim_ttl_s": claim_ttl_s,
            # Every URL this build hands out for the org names its cell's host.
            "any_cell": True,
        }
        return await ask_directory(name, "org create", "POST", "/create", json=body)

    async def update(
        self,
        name: str,
        version: int,
        actor: str,
        *,
        display_name: str | None = None,
        claim: tuple[bytes, int, int] | None = None,
        state: org_names.OrgState | None = None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {"name": name, "version": version, "actor": actor}
        if display_name is not None:
            body["display_name"] = display_name
        if state is not None:
            body["state"] = state
        if claim is not None:
            body["owner_claim_sha256"] = claim[0].hex()
            body["owner_claim_version"] = claim[1]
            body["owner_claim_ttl_s"] = claim[2]
        return await ask_directory(name, "org update", "POST", "/update", json=body)

    async def claimed(self, name: str, claim_version: int, claim_hash: bytes) -> dict[str, Any]:
        body = {
            "org": name,
            "owner_claim_version": claim_version,
            "owner_claim_sha256": claim_hash.hex(),
        }
        return await ask_directory(name, "org claim", "POST", "/claimed", json=body)

    async def delete(
        self, name: str, actor: str, *, grace_s: int, immediate: bool, reason: str
    ) -> dict[str, Any]:
        body = {
            "name": name,
            "actor": actor,
            "grace_s": grace_s,
            "immediate": immediate,
            "reason": reason,
        }
        return await ask_directory(name, "org delete", "POST", "/delete", json=body)

    async def list_rows(
        self,
        after: str,
        limit: int,
        *,
        state: str | None = None,
        on_cell: str | None = None,
        origin: str | None = None,
        unclaimed_before: datetime | None = None,
    ) -> list[dict[str, Any]]:
        params = {"after": after, "limit": str(limit)}
        for key, value in (("state", state), ("cell", on_cell), ("origin", origin)):
            if value is not None:
                params[key] = value
        if unclaimed_before is not None:
            params["unclaimed_before"] = unclaimed_before.isoformat()
        answer = await ask_directory("*", "org list", "GET", "", params=params)
        return list(answer.get("orgs", []))

    async def claimable(self, org: str) -> org_admins.Claimable | None:
        return await org_admins.claimable(org)


_ROUTER = _Router()


def org_directory() -> OrgDirectory:
    """This deployment's org directory."""
    return local_orgs if org_admins.local() else _ROUTER


async def directory_row(org: str) -> dict[str, Any]:
    """`org`'s row in the org directory; NotFoundError when it has none."""
    return await org_directory().get(org)


async def update_row(
    name: str,
    version: int,
    actor: str,
    *,
    display_name: str | None = None,
    claim: tuple[bytes, int] | None = None,
    state: org_names.OrgState | None = None,
) -> dict[str, Any]:
    """Change org `name`'s row at `version`: its display name, with `claim` (hash, claim
    version) a reissued owner claim, or with `state` a suspension or a reactivation. The
    row at the next version."""
    reissued = (*claim, _ttl_s()) if claim else None
    return await org_directory().update(
        name, version, actor, display_name=display_name, claim=reissued, state=state
    )


def _live(row: dict[str, Any]) -> bool:
    """Whether the directory row still holds an unredeemed, unexpired claim."""
    expires = row.get("owner_claim_expires_at")
    if row.get("claimed_at") is not None or not row.get("owner_claim_version") or not expires:
        return False
    return datetime.fromisoformat(expires) > datetime.now(UTC)


async def create(
    name: str,
    display_name: str,
    origin: org_names.OrgOrigin,
    actor: str,
    *,
    email: str = "",
    nonce: str = "",
) -> tuple[dict[str, Any], str]:
    """Create org `name` in the directory with an owner claim; its row and the claim. A
    replayed request answers the create's own claim while it is unclaimed and unexpired,
    and none once it is claimed, expired or reissued; a platform admin's replay also answers
    the claim the admin reissued. `email` and `nonce` are a self-service sign-up's verified
    email and its link's nonce."""
    digest = org_names.request_hash(name, display_name, origin, nonce)
    claim = org_admins.secret(name, digest, 1)
    claim_hash = org_admins.stored_hash(claim, name, email)
    row = await org_directory().create(
        name, display_name, origin, actor, nonce=nonce, claim_hash=claim_hash, claim_ttl_s=_ttl_s()
    )
    claim_version = row["owner_claim_version"]
    # A claim a platform admin reissued is theirs to hand out, never a sign-up link's.
    if not _live(row) or (claim_version > 1 and origin != "admin"):
        return row, ""
    claim = org_admins.secret(name, digest, claim_version)
    if org_admins.stored_hash(claim, name, email).hex() == row["owner_claim_sha256"]:
        return row, claim
    if claim_version == 1 and origin == "admin":
        # The first cell's root secret was rotated since the claim was made: a fresh one.
        return await reissue(name, row["version"], actor, row=row)
    return row, ""


async def reissue(
    name: str, version: int, actor: str, *, row: dict[str, Any] | None = None
) -> tuple[dict[str, Any], str]:
    """A new claim for org `name` at directory `version`, with no email, which leaves the
    org unclaimed: its redeem adds an org admin. The row and the claim. The first cell
    makes it for an org on any cell: the org's cell only compares its hash."""
    if row is None:
        row = await directory_row(name)
    digest = bytes.fromhex(row["request_hash"] or "")
    claim_version = row["owner_claim_version"] + 1
    claim = org_admins.secret(name, digest, claim_version)
    reissued = (org_admins.stored_hash(claim, name), claim_version)
    return await update_row(name, version, actor, claim=reissued), claim


# -- the landing and the redeem ------------------------------------------------------------


def _page(body: str, status: int = 200) -> Response:
    from server.auth.oauth import html_page

    return html_page(_TITLE, body, status)


def _field(name: str, value: str) -> str:
    return f'<input type="hidden" name="{name}" value="{html.escape(value)}">'


def _entry_form(error: str = "", status: int = 200) -> Response:
    message = f'<p class="error">{html.escape(error)}</p>' if error else ""
    return _page(
        f"""<h2>{_TITLE}</h2>{message}
<form method="post" action="{CLAIM_PATH}">
<input name="org" placeholder="org" required autocomplete="off">
<input name="claim" placeholder="owner claim" required autocomplete="off">
<input name="email" type="email" placeholder="email (a sign-up's claim only)">
<button type="submit">Continue</button></form>""",
        status,
    )


def _not_live() -> Response:
    return _entry_form(
        "This claim does not match an org here: it may be mistyped, spent, expired or "
        "reissued. A platform admin can reissue it.",
        404,
    )


async def _form(request: Request) -> dict[str, str]:
    from server.auth.oauth import form_body

    return await form_body(request)


async def _not_held(org: str) -> Response | None:
    """The page that refuses `org` when this cell does not hold it, else None. No
    principal: nothing is placed."""
    write_deadline.start()  # before the check that admits the org
    try:
        await tenancy.ensure_held(org, None)
    except WrongCellError:
        return _page("<h2>This org is not served here</h2><p>Claim it on its own cell.</p>", 409)
    except ORG_REFUSED as e:
        return _page(
            "<h2>This org cannot be claimed</h2><p>It is suspended or gone.</p>", e.status_code
        )
    except LoomServerError as e:
        log.warning("org claim of %r: the cell check did not answer: %s", org, e.code)
        return _try_again()
    return None


async def _checked(form: dict[str, str], address: str) -> org_admins.Claimable | Response:
    """The org whose live claim `form` posts, or the page that refuses it."""
    if not settings.cell and not org_admins.local():
        return _page("<h2>No org claims here</h2><p>This deployment has no org directory.</p>", 404)
    if await _failed_by_address.blocked(address):
        return _page("<h2>Too many tries from here</h2><p>Try again in 15 minutes.</p>", 429)
    org, claim, email = (form.get(k, "").strip() for k in ("org", "claim", "email"))
    found = await org_directory().claimable(org) if org else None
    claim_email = email if found is not None and found.binds_email else ""
    if found is None or not found.admits(claim, claim_email):
        await _failed_by_address.record(address)
        return _not_live()
    return found


@router.get(CLAIM_PATH)
async def claim_entry(request: Request) -> Response:
    """The form a claim is typed into. A claim is posted, never put in a URL, where logs
    and the browser's history would keep it."""
    if request.query_params:
        return _entry_form("Post the claim with this form; it never goes in a link.", 400)
    return _entry_form()


@router.post(CLAIM_PATH)
async def claim_landing(request: Request) -> Response:
    """Check a posted claim and answer the redeem form. Writes nothing and sets no cookie."""
    form = await _form(request)
    found = await _checked(form, address_key(client_address(request)))
    if isinstance(found, Response):
        return found
    refused = await _not_held(found.org)
    if refused is not None:
        return refused
    email = form.get("email", "").strip() if found.binds_email else ""
    hidden = _field("org", found.org) + _field("claim", form["claim"].strip())
    hidden += _field("email", email)
    named = f"<p>Org <b>{html.escape(found.org)}</b> ({html.escape(found.display_name)})"
    named += f", claimed for {html.escape(email)}.</p>" if email else ".</p>"
    if settings.oauth_login_provider == "oidc":
        how = (
            "<p>Sign in with your identity provider to become the org's admin. One email "
            "signs in to one account: an email whose one account is in this org makes that "
            "account the org's admin, and any other email must have no account here yet.</p>"
            '<button type="submit">Sign in and claim</button>'
        )
    else:
        contact = (
            ""
            if email
            else '<input name="contact_email" type="email" placeholder="your email" required>'
        )
        how = (
            "<p>Choose your account name, which is also your first namespace, and a password.</p>"
            '<input name="namespace" placeholder="account name" required autocomplete="off">'
            f"{contact}"
            '<input name="password" type="password" placeholder="password" required '
            'autocomplete="new-password"><button type="submit">Claim</button>'
        )
    return _page(
        f'<h2>{_TITLE}</h2>{named}<form method="post" action="{_REDEEM_PATH}">{hidden}{how}</form>'
    )


@router.post(_REDEEM_PATH)
async def claim_redeem(request: Request) -> Response:
    """Redeem a posted claim through the deployment's sign-in method."""
    from server.auth.oauth import start_oidc_login

    form = await _form(request)
    address = client_address(request)
    found = await _checked(form, address_key(address))
    if isinstance(found, Response):
        return found
    refused = await _not_held(found.org)
    if refused is not None:
        return refused
    email = form.get("email", "").strip() if found.binds_email else ""
    if settings.oauth_login_provider == "oidc":
        if form.get("password"):
            # That account could never sign in: under SSO the identity provider is the only way.
            raise HTTPException(
                status_code=404,
                detail={
                    "code": "PASSWORD_LOGIN_SSO",
                    "message": "this deployment uses SSO; claim the org through your identity "
                    "provider",
                },
            )
        return await start_oidc_login(
            "org_claim", address, org=found.org, claim=form["claim"].strip(), claim_email=email
        )
    return await _password_redeem(found, form, email)


async def _password_redeem(
    found: org_admins.Claimable, form: dict[str, str], email: str
) -> Response:
    from server.auth.passwords import (
        PASSWORD_MAX_LENGTH,
        PASSWORD_MIN_LENGTH,
        hash_password_off_loop,
    )
    from server.auth.self_signup import claimable_namespace, valid_signup_email

    contact = (email or form.get("contact_email", "")).strip().lower()
    password = form.get("password", "")
    if not valid_signup_email(contact):
        return _page('<p class="error">The email is not a valid address.</p>', 400)
    if not PASSWORD_MIN_LENGTH <= len(password) <= PASSWORD_MAX_LENGTH:
        return _page(
            f'<p class="error">A password is {PASSWORD_MIN_LENGTH} to {PASSWORD_MAX_LENGTH} '
            "characters.</p>",
            400,
        )
    try:
        namespace = claimable_namespace(form.get("namespace", ""))
    except HTTPException as e:
        return _refusal(e)
    password_hash = await hash_password_off_loop(password)
    claim = form["claim"].strip()
    return await _redeem_new_account(found, claim, email, namespace, contact, password_hash)


def _refusal(e: HTTPException) -> Response:
    message = e.detail.get("message", "") if isinstance(e.detail, dict) else str(e.detail)
    return _page(f'<p class="error">{html.escape(message)}</p>', e.status_code)


async def _account_exists(org: str, namespace: str) -> bool:
    from server.auth import jit
    from server.core.ch import get_client, sequential_reads

    with sequential_reads(), pg_mirrors.reading(pg_mirrors.orgs([org])):
        row = await get_client().query_one(
            "SELECT 1 AS x FROM loom.namespaces FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
            params={"org": org, "ns": namespace},
        )
    return row is not None or await jit.holds_state(org, namespace)


def _no_free_name() -> Response:
    """An IdP redeem's refusal when the names JIT would give the email are in use."""
    return _page(
        "<h2>No account name is free for this email here</h2><p>Nothing was spent: the "
        "claim still works.</p>",
        409,
    )


def _try_again(*, nothing_spent: bool = False) -> Response:
    spent = " Nothing was spent: the claim still works." if nothing_spent else ""
    return _page(f"<h2>Claiming is unavailable right now</h2><p>Try again shortly.{spent}</p>", 503)


async def _redeem_new_account(
    found: org_admins.Claimable,
    claim: str,
    email: str,
    namespace: str,
    contact_email: str,
    password_hash: str,
) -> Response:
    """`_redeem` once the account name is free and its email is in no other password
    account of the org (a password redeem) or in no active account of it (an IdP redeem):
    under the claims self-signup holds on the name, the account and the email, so a sign-up
    or a JIT sign-in of the same name or email cannot pass the same checks meanwhile.
    Nothing is spent when a check refuses."""
    from server.auth.jit import accounts_naming, admin_row_live
    from server.auth.self_signup import email_in_use, refuse_empowered, signup_claims
    from server.core.ch import get_client

    org = found.org
    try:
        async with signup_claims(org, namespace, contact_email):
            if not password_hash:
                # JIT writes under the email's claim, so an account of the email it wrote
                # since `finish_oidc` read shows here, and the retry binds it.
                if any(a["active"] for a in await accounts_naming(org, contact_email)):
                    return _try_again(nothing_spent=True)
                # Taken since the walk, which passes it on the retry. No `refuse_empowered`:
                # as under JIT, a grant on the email's own name is the person's.
                if await admin_row_live(org, namespace) or await _account_exists(org, namespace):
                    return _try_again(nothing_spent=True)
                return await _redeem(found, claim, email, namespace, contact_email, "")
            ch = get_client()
            await refuse_empowered(ch, org, namespace)
            if await _account_exists(org, namespace):
                return _page('<p class="error">That name is taken.</p>', 409)
            if await email_in_use(ch, org, contact_email):
                return _page('<p class="error">That email already has an account here.</p>', 409)
            return await _redeem(found, claim, email, namespace, contact_email, password_hash)
    except HTTPException as e:
        return _refusal(e)


async def _redeem(
    found: org_admins.Claimable,
    claim: str,
    email: str,
    namespace: str,
    contact_email: str,
    password_hash: str,
) -> Response:
    """Spend the claim in the directory, then make the owner's account and org admin row.
    Nothing else is written unless the directory spent the claim, but for the owner's row
    of the router's email-to-org index, posted first: a post that fails spends nothing,
    and a row with no account only misroutes a sign-in once."""
    from server.auth import identity_index
    from server.auth.jit import JIT_TAG
    from server.auth.self_signup import provision_account

    org = found.org
    try:
        await identity_index.account_added(
            contact_email, org, role="owner", verified=not password_hash
        )
    except LoomServerError as e:
        log.warning("org claim of %r: the index did not take the owner's row: %s", org, e)
        return _try_again(nothing_spent=True)
    refused = await _spend(found, claim, email)
    if refused is not None:
        return refused
    try:
        # The admin row first: a password account without it could not be made an admin
        # again, since a reissued claim's redeem refuses a taken name (an SSO account is
        # bound instead, `_bind`). A failed account write revokes the row (`_ungrant`).
        await org_admins.grant(org, namespace)
        written = await provision_account(
            org=org,
            namespace=namespace,
            subject=namespace,
            contact_email=contact_email,
            password_hash=password_hash,
            description="Created by the org's owner claim.",
            tags=[] if password_hash else [JIT_TAG],
            index_role="",  # posted before the spend
        )
    except Exception as e:  # noqa: BLE001 — the claim is spent: say so, whatever failed
        log.error("org claim of %r: spent, but the account was not made: %s", org, e)
        # A grant refused its lease wrote nothing. Any other failure may follow a row that
        # landed, the grant's own included: a write can land and still raise.
        if not isinstance(e, org_admins.LeaseRefused):
            await _ungrant(org, namespace)
        return _page(
            "<h2>The claim is spent, but your account was not made</h2>"
            "<p>Ask a platform admin to reissue the org's claim.</p>",
            503,
        )
    page = await _claimed_by(org, namespace, password=bool(password_hash))
    await written.landed()
    return page


async def _bind(found: org_admins.Claimable, claim: str, email: str, subject: str) -> Response:
    """Spend the claim and make `subject`, the SSO account the IdP-vouched email signs in
    to, an org admin. The account exists and is the person's, so nothing else is written,
    and nothing is revoked when the grant fails: a reissued claim binds it again."""
    org = found.org
    refused = await _spend(found, claim, email)
    if refused is not None:
        return refused
    try:
        await org_admins.grant(org, subject)
    except Exception as e:  # noqa: BLE001 — the claim is spent: say so, whatever failed
        log.error("org claim of %r: spent, but %r was not made an org admin: %s", org, subject, e)
        return _page(
            "<h2>The claim is spent, but you were not made the org's admin</h2>"
            "<p>Ask a platform admin to reissue the org's claim.</p>",
            503,
        )
    return await _claimed_by(org, subject, password=False)


async def _spend(found: org_admins.Claimable, claim: str, email: str) -> Response | None:
    """Spend the claim in the directory: None once spent, else the page that answers."""
    org = found.org
    claim_hash = org_admins.stored_hash(claim, org, email)
    # Checked again: an IdP redeem reaches here from its callback, not through `_checked`.
    refused = await _not_held(org)
    if refused is not None:
        return refused
    try:
        await org_directory().claimed(org, found.claim_version, claim_hash)
    except LoomServerError as e:
        if e.code == "OWNER_CLAIM_SPENT":
            return _page(f"<h2>This claim is spent</h2><p>{html.escape(e.message)}.</p>", 409)
        log.warning("org claim of %r: the directory did not spend it: %s", org, e.code)
        return _try_again()
    return None


async def _claimed_by(org: str, subject: str, *, password: bool) -> Response:
    from server.observability import audit

    await audit.emit(
        "auth.org_owner_claimed",
        org=org,
        namespace=subject,
        actor=subject,
        subject={"org": org, "namespace": subject},
    )
    if password:
        done = "<p>Sign in at this address with your account name or email and your password.</p>"
    else:
        done = '<p><a href="/me?sign_in=sso">Sign in</a> with your identity provider.</p>'
    return _page(f"<h2>Org {html.escape(org)} is yours</h2>{done}")


async def _ungrant(org: str, subject: str) -> None:
    """Revoke the admin row a failed redeem granted. A revoke that fails leaves the row
    live: no other account can take its name (`jit.free_name`, sign-up refuses it), and
    `auth.org_owner_ungrant_failed` names it for `remove_org_admin`."""
    from server.observability import audit

    try:
        await org_admins.revoke(org, subject)
    except Exception as e:  # noqa: BLE001 — best effort: the 503 page answers either way
        log.error("org claim of %r: the admin row of %r is left live: %s", org, subject, e)
        await audit.emit(
            "auth.org_owner_ungrant_failed",
            org=org,
            namespace=subject,
            actor=subject,
            subject={"org": org, "namespace": subject},
        )


async def finish_oidc(pending: dict[str, Any], email: str, upstream: str) -> Response:
    """The IdP vouched for `email` in a redeem the claim landing started. The email's one SSO
    account in the claim's org becomes an org admin; an email with no account in the org
    gets a new SSO account there, named as JIT names one; an email that reaches anything
    else is refused (one email signs in to one account). The IdP's refresh token is not
    kept."""
    from server.auth import oidc
    from server.auth.login import SignInUnavailable

    await oidc.revoke(upstream)
    org, claim, claim_email = pending["org"], pending["claim"], pending.get("claim_email", "")
    found = await org_directory().claimable(org)
    if not email or found is None or not found.admits(claim, claim_email):
        return _not_live()
    ident = email.strip().lower()
    if claim_email and ident != claim_email.strip().lower():
        return _page(
            "<h2>This claim is for another email</h2>"
            f"<p>Sign in as {html.escape(claim_email)} to claim the org.</p>",
            403,
        )
    try:
        return await _redeem_for_email(found, claim, claim_email, ident)
    except (BackendUnavailableError, SignInUnavailable):
        return _try_again()


async def _redeem_for_email(
    found: org_admins.Claimable, claim: str, claim_email: str, ident: str
) -> Response:
    """`finish_oidc` once the claim and the email check out. The accounts are read as of
    every write that landed, so a JIT sign-in that just made the email's account on another
    replica is bound, not passed. Under `oidc_jit_org_mode=personal` a sign-in resolves in
    the org it names, so only the claimed org's accounts are read: one elsewhere does not
    block the redeem."""
    from server.auth import identity_index, jit, scim, sso_links
    from server.auth.login import resolve_identity_for_email
    from server.auth.revocation import subjects_revoked
    from server.core.ch import own_write_reads

    org = found.org
    within = org if identity_index.personal() else ""
    # Reach first: a JIT account written after this read shows in a later read, and the
    # retry binds it.
    with own_write_reads():
        reached = await sso_links.reaching(ident, platform_org=within)
        identity = await resolve_identity_for_email(ident, platform_org=within) if reached else None
    if reached:
        subject = reached[0][1] if len(reached) == 1 and reached[0][0] == org else ""
        if (
            not subject
            or identity is None
            or identity[:2] != (subject, org)
            or not jit.is_their_account(await jit.registry_row(org, subject), ident)
        ):
            return _page(
                "<h2>This email already has a Loom account</h2><p>One email signs in to one "
                "account, so claim the org with an email that has not signed in here yet. "
                "Nothing was spent: the claim still works.</p>",
                409,
            )
        # The checks a sign-in makes: an offboarded person's account can still be active,
        # and a subject that cannot sign in gets no org admin row either.
        if await subjects_revoked([subject], issued_at=int(time.time())) or (
            await scim.refuses_subject(subject, org=org, verified_email=ident)
        ):
            return _page(
                "<h2>This account cannot sign in</h2><p>Nothing was spent: the claim still "
                "works.</p>",
                403,
            )
        return await _bind(found, claim, claim_email, subject)
    accounts = await jit.accounts_naming(org, ident)
    if any(a["active"] and a["sso"] for a in accounts):
        return _try_again(nothing_spent=True)  # JIT wrote it since: the retry binds it
    if await jit.refuses_new_account(org, ident, accounts):
        return _page(
            "<h2>This email already had an account in this org</h2><p>Claim the org with "
            "another email. Nothing was spent: the claim still works.</p>",
            409,
        )
    # JIT's walk, so both give the email the same name.
    walked, name = await jit.free_name(org, ident, jit.account_name(ident))
    if walked is jit.Name.THEIRS:
        return _try_again(nothing_spent=True)  # as above, written since the accounts read
    if walked is jit.Name.NONE_FREE:
        return _no_free_name()
    return await _redeem_new_account(found, claim, claim_email, name, ident, "")


def attach(app: Any) -> None:
    app.include_router(router)
