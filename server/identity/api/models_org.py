"""Wire models of the `org.*` operations: a platform admin's org administration, served from
the router's org directory, or with no router under the ClickHouse authority the
deployment's own (docs/architecture/cells.md, "The org directory")."""

from __future__ import annotations

from pydantic import BaseModel, Field

from server.core.org_names import DISPLAY_NAME_MAX_BYTES, OrgOrigin, OrgState

_NAME = "The org's name."


class Org(BaseModel):
    name: str = Field(description=_NAME)
    state: str = Field(
        description="`active`, `suspended`, `deleting` or `deleted`: every state but "
        "`active`, and one a later build writes, refuses every call and worker pass "
        "(403 `ORG_SUSPENDED`)."
    )
    display_name: str = Field(description="The name shown for the org.")
    legacy_name: bool = Field(
        description="A name from before the name rule, or a reserved one: it serves, and "
        "gets no org host."
    )
    origin: str = Field(
        description="What made the row: `admin` (org.create), `self_service` (a verified "
        "sign-up), `backfill` (an org that existed before the directory) or `config` (an org "
        "the cell's configuration names)."
    )
    cell: str = Field(description="The cell the org is placed on; empty with no router.")
    version: int = Field(description="The row's version, which org.update names.")
    created_at: str = Field(description="When the row was written (ISO 8601).")
    updated_at: str = Field(description="When the row last changed (ISO 8601).")
    owner_claim_version: int = Field(
        description="How many owner claims were issued for the org; 0 for none."
    )
    owner_claim_expires_at: str | None = Field(
        description="When the unredeemed owner claim expires (ISO 8601); null when none is live."
    )
    claimed_at: str | None = Field(
        description="When the last owner claim was redeemed (ISO 8601); null while unclaimed."
    )
    suspended_at: str | None = Field(
        default=None,
        description="When the org was suspended (ISO 8601); null while it is active.",
    )
    deleting_at: str | None = Field(
        default=None,
        description="When org.delete started the org's deletion (ISO 8601); null before.",
    )
    deleted_at: str | None = Field(
        default=None,
        description="When nothing of the org was left and it became `deleted` (ISO 8601); "
        "null before.",
    )


class OrgClaimed(Org):
    owner_claim: str = Field(
        description="The one-time owner claim its owner posts at `claim_url` to become org "
        "admin. A replayed create answers it again while unredeemed and unexpired; else empty."
    )
    claim_url: str = Field(description="Where the owner posts the claim.")


class OrgCreateInput(BaseModel):
    name: str = Field(
        min_length=1,
        max_length=63,
        description="The new org's name: a DNS label, 1 to 63 of a-z, 0-9 and '-', starting "
        "and ending with a letter or digit, not starting with 'xn--'.",
    )
    # The limit is in bytes, which the handler checks; as characters it is an upper bound
    # the schema can state.
    display_name: str = Field(
        default="",
        max_length=DISPLAY_NAME_MAX_BYTES,
        description="The name shown for the org; empty shows `name`.",
    )


class OrgGetInput(BaseModel):
    name: str = Field(min_length=1, max_length=2048, description=_NAME)


class OrgUpdateInput(BaseModel):
    name: str = Field(min_length=1, max_length=2048, description=_NAME)
    version: int = Field(
        ge=1,
        description="The version org.get or org.list answered: a row changed since answers "
        "409 `PRECONDITION_FAILED`.",
    )
    display_name: str | None = Field(
        default=None,
        min_length=1,
        max_length=DISPLAY_NAME_MAX_BYTES,
        description="The new display name; null leaves it.",
    )
    reissue_owner_claim: bool = Field(
        default=False,
        description="Issue a new owner claim, which replaces any unredeemed one; on a claimed "
        "org its redeem adds one more org admin.",
    )
    state: OrgState | None = Field(
        default=None,
        description="`suspended`, which a token acting in the org cannot set (422), refuses "
        "every call and worker pass in it, deleting nothing; `active` serves it again.",
    )
    add_org_admin: str = Field(
        default="",
        max_length=320,
        description="An account of this org, by its subject, to make org admin: it carries "
        "org_admin from its next sign-in. Empty makes none.",
    )
    remove_org_admin: str = Field(
        default="",
        max_length=320,
        description="An org admin's subject: revoked, the org's last one included, and its "
        "tokens that carry org_admin in this org and were issued before now end, so it signs "
        "in again as a writer. Empty removes none.",
    )


class OrgDeleteInput(BaseModel):
    name: str = Field(min_length=1, max_length=2048, description=_NAME)
    immediate: bool = Field(
        default=False,
        description="Delete now, before the grace after the suspension "
        "(`LOOM_ORG_DELETE_GRACE_DAYS`, 30 days by default) ends; needs a `reason`.",
    )
    reason: str = Field(
        default="",
        max_length=500,
        description="Why the org is deleted, kept in the audit rows; needed with `immediate`.",
    )


class OrgListInput(BaseModel):
    cursor: str = Field(
        default="", max_length=2048, description="`next_cursor` of the previous page."
    )
    limit: int = Field(default=100, ge=1, le=500, description="Rows per page.")
    state: str | None = Field(default=None, max_length=32, description="Only orgs in this state.")
    cell: str | None = Field(default=None, max_length=32, description="Only orgs on this cell.")
    origin: OrgOrigin | None = Field(default=None, description="Only orgs of this origin.")
    unclaimed_before: str = Field(
        default="",
        max_length=64,
        description="Only orgs a create made whose owner claim expired unredeemed before this "
        "time (ISO 8601 with a time zone); empty filters none.",
    )


class OrgListOutput(BaseModel):
    orgs: list[Org] = Field(description="The page, in name order.")
    next_cursor: str = Field(description="Pass as `cursor` for the next page; empty at the end.")
