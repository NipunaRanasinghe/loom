"""Wire models of `org.admin.add` and `org.admin.remove`: an org admin makes and removes
the org admins of its own org, a platform admin those of any org."""

from __future__ import annotations

from pydantic import BaseModel, Field


class OrgAdminChangeInput(BaseModel):
    org: str = Field(
        min_length=1,
        max_length=2048,
        description="The org whose org admins change: the caller's own, unless a platform "
        "admin calls.",
    )
    subject: str = Field(
        min_length=1,
        max_length=320,
        description="The account, by its subject as admin.users lists it, that becomes or "
        "stops being an org admin.",
    )


class OrgAdminChangeOutput(BaseModel):
    org: str = Field(description="The org.")
    subject: str = Field(description="The account.")
    is_org_admin: bool = Field(
        description="Whether the account is an org admin of the org now. It carries the role "
        "from its next sign-in; a removal ends its tokens that carry it, on every server "
        "process within the revocation refresh (LOOM_JWT_REVOCATION_CACHE_TTL_SECONDS)."
    )
