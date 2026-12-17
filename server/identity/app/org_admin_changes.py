"""Making and removing org admins. A platform admin does it in any org with `org.update`
(`add_org_admin`, `remove_org_admin`); an org admin does it in its own org with
`org.admin.add` and `org.admin.remove`, which never remove the org's last org admin. An
org admin row (`server.core.org_admins`) puts org_admin in the account's tokens from its
next sign-in; a removal also ends the tokens carrying org_admin in the org that were issued
to it before (docs/architecture/security.md, "Org admins")."""

from __future__ import annotations

from typing import Any

from server.auth import authz, org_claims, revocation, subject_revocation
from server.auth.context import current_auth
from server.core import org_admins
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OrgRegistryUnavailableError,
    PreconditionFailedError,
)
from server.identity.api.models_org_admins import OrgAdminChangeInput, OrgAdminChangeOutput
from server.identity.app.org_admin import one_org
from server.identity.store import namespaces as namespaces_repo
from server.memory.app.provenance import writer_actor
from server.observability import audit
from server.settings import settings


async def add(org: str, subject: str, actor: str) -> None:
    """Make `subject`, an account of `org`, an org admin of it, again if it was removed, and
    record who did. A subject with no account is refused: a row on a name nobody holds would
    keep the next sign-up from taking it."""
    if not await namespaces_repo.holds_account(org, subject):
        raise NotFoundError(
            f"{subject!r} holds no account in org {org!r}: make an org admin of someone who "
            "has signed in"
        )
    await org_admins.grant(org, subject)
    await audit.emit(
        "org_admin.granted", org=org, namespace="-", actor=actor, subject={"subject": subject}
    )


async def remove(org: str, subject: str, actor: str, *, keep_one: bool) -> None:
    """Revoke `subject`'s org admin row of `org` and end the tokens carrying org_admin in it
    that were issued to the subject before, also when the revoke raised (it may have
    landed). `keep_one`: refuse removing the org's last org admin, which revokes nothing.
    A repeat does the same again."""
    try:
        revoked_at = await org_admins.revoke(org, subject, keep_one=keep_one)
    except PreconditionFailedError:
        raise
    except Exception:
        # The revoke may have landed though it raised, so its tokens end anyway; a row still
        # live gives org_admin back at the next sign-in. The retry revokes it.
        await end_tokens(org, subject, actor)
        raise
    if revoked_at is None:
        raise NotFoundError(f"{subject!r} is not an org admin of org {org!r}")
    await end_tokens(org, subject, actor)


async def end_tokens(org: str, subject: str, actor: str) -> None:
    """Write the cutoff that ends the tokens carrying org_admin in `org` that were issued to
    `subject` so far. Sign-in writes org_admin into the token, and a password sign-in's token
    lives a year and never refreshes. One subject name in another org is another account.

    Taken from the clock once the revoke returned, when every later read sees it: a token
    whose role was read before that was issued before it (`login.roles_at_issue`). The
    stored revocation time is earlier than that on both stores."""
    cutoff, _ = await revocation.record_cutoff(
        revocation.org_admin_key(org, subject),
        issued_before=revocation.from_now_on(),
        reason="org admin removed",
        revoked_by=actor,
    )
    await subject_revocation.audit_revocation(
        cutoff, token_id=subject, kind="org_admin", by=actor, org=org
    )


async def org_here(org: str) -> dict[str, Any]:
    """Org `org`'s directory row, refused unless this cell holds the org's admins: its own
    cell, or with no router the deployment."""
    row = await org_claims.directory_row(org)
    if row["cell"] != settings.cell:
        at = f" at {row['host']}" if row.get("host") else ""
        raise PreconditionFailedError(
            f"org {org!r} is placed on cell {row['cell']!r}, which holds its org admins: "
            f"send the change to that cell{at}",
            reason="cell",
        )
    return row


def _changer(org: str) -> str:
    """The caller's actor, where it may change the org admins of `org`: a platform admin, or
    an org admin of `org` itself on a token its principal uses itself (`authz.org_reach`),
    never one of another org, a `*` token, a scoped or delegated token, or a third-party
    client's session. Refused with auth off, and on a Postgres deployment with no router,
    which keeps no org admins."""
    one_org(org)
    auth = current_auth()
    if not settings.auth_actually_required() or auth is None:
        raise AuthInsufficientError("org admins need a server with sign-in on")
    if not (authz.is_platform_admin(auth) or authz.org_reach(auth, org)):
        raise AuthInsufficientError(
            f"changing the org admins of org {org!r} needs an org admin of it signed in "
            "itself, or a platform admin"
        )
    if not org_admins.kept():
        raise OrgRegistryUnavailableError(
            "this deployment keeps no org admins: under LOOM_STORAGE_AUTHORITY=postgres they "
            "are kept on a cell of a router (LOOM_CELL set)"
        )
    return writer_actor()


async def handle_add(input: OrgAdminChangeInput) -> OrgAdminChangeOutput:
    """Make an account of the org an org admin: it administers every standard namespace of
    the org and its org-wide settings from its next sign-in."""
    actor = _changer(input.org)
    await org_here(input.org)
    await add(input.org, input.subject, actor)
    return OrgAdminChangeOutput(org=input.org, subject=input.subject, is_org_admin=True)


async def handle_remove(input: OrgAdminChangeInput) -> OrgAdminChangeOutput:
    """Remove an org admin of the org, ending its tokens that carry the role; the org's last
    org admin is refused (409 `PRECONDITION_FAILED`, `reason: "last_org_admin"`)."""
    actor = _changer(input.org)
    await org_here(input.org)
    await remove(input.org, input.subject, actor, keep_one=True)
    return OrgAdminChangeOutput(org=input.org, subject=input.subject, is_org_admin=False)
