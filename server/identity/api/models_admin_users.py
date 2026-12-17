"""admin.users — org-wide membership view for an org admin.

Surfaces every subject that has held a namespace grant or owned a
namespace, with their (namespace, role) pairs and last-active time.
Admin-only: this enumerates the org's users, but for the memberships of the
restricted namespaces the caller may not read.
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class AdminUsersInput(BaseModel):
    org: str
    namespace: str | None = None
    # Also list subjects with neither a contact email nor a password (service accounts);
    # off, they are left out.
    include_service_accounts: bool = False
    # Users per page, in subject order; 1 to 1,000.
    limit: int = Field(default=200, ge=1, le=1000)
    # Resume after the previous page with the same filters; unset for the first page.
    cursor: str | None = None


class UserNamespaceGrant(BaseModel):
    namespace: str
    role: str
    is_owner: bool
    granted_at: datetime | None = None
    # Role queued via an unapproved elevation request; `role` is current.
    pending_role: str | None = None


class UserSummary(BaseModel):
    subject: str
    # Empty for service-account / programmatic callers.
    contact_email: str
    grants: list[UserNamespaceGrant]
    is_platform_admin: bool
    # Holds a live org admin row of this org: an owner claim it redeemed, or an org admin or
    # platform admin made it one. A member of the org sign-in connection's admin group is an
    # org admin at its sign-in and is not marked. None where the deployment keeps no org
    # admin rows (Postgres with no router), where none can be made.
    is_org_admin: bool | None = False
    last_active: datetime | None = None
    # Distinguishes human signups from token-only / SSO-bridged identities.
    has_password_auth: bool = False


class AdminUsersOutput(BaseModel):
    # The page of users in subject order, each with its grants and owned namespaces,
    # without those of a restricted namespace the caller may not read.
    users: list[UserSummary]
    # Users matching the filters across every page.
    total: int
    # Pass as `cursor` for the next page; None when this page is the last.
    next_cursor: str | None = None
    # True when more users follow this page (`next_cursor` is set).
    truncated: bool = False
    # Grants on this page with an unapproved elevation request.
    total_pending_elevations: int = 0
    # Users on this page with an audit row in the last 7 days.
    total_active_last_7d: int = 0
    # The configured platform-admin identities, sorted; empty unless the caller is a
    # platform admin (or auth is off).
    platform_admins_configured: list[str]
