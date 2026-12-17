"""What an org admin's op checks about its target and its caller, for the ops
that set an org-wide control (`org.set_model_calls`, `extraction_policy.set`)."""

from __future__ import annotations

from server.core.errors import AuthInsufficientError, ValidationError


def one_org(org: str) -> None:
    """Refuse a value that names no org: "", "-" (the identity tuple's none),
    "*" (a wildcard) or one with surrounding space."""
    if org.strip() in ("", "-", "*") or org != org.strip():
        raise ValidationError(f"org must name one org, got {org!r}")


def caller() -> tuple[str, bool]:
    """(the caller's subject, whether it is a platform admin). With auth off
    (development) there is no caller: "admin", and nothing to lock against."""
    from server.auth.context import current_auth
    from server.operations.base import Role

    auth = current_auth()
    if auth is None:
        return "admin", True
    return auth.subject or "admin", auth.has_role(Role.PLATFORM_ADMIN)


def own_authority(org: str) -> None:
    """Refuse a caller that may not change who is or becomes an org admin of `org`, or how
    the org's people sign in (`org.admin.*`, `org.sso.set|delete`, `org.issuers.set|delete`,
    `org.domain.add|verify|remove`): only a platform admin, or an org admin of `org` on a
    token its principal uses itself (`authz.org_reach`), may. A scoped, delegated or
    impersonated token, or a third-party client's session, keeps org_admin for the org's
    other ops, but through these it could make the org admins of its next sign-in. With
    auth off there is no caller to check."""
    from server.auth import authz
    from server.auth.context import current_auth
    from server.settings import settings

    auth = current_auth()
    if auth is None and not settings.auth_actually_required():
        return
    if auth is None or not (authz.is_platform_admin(auth) or authz.org_reach(auth, org)):
        raise AuthInsufficientError(
            f"changing who administers org {org!r}, or how its people sign in, needs an org "
            "admin of it signed in itself, or a platform admin"
        )
