"""Handlers of the `org.*` operations: a platform admin's org administration. The first cell
of a router serves them from the router's org directory with its own router credential
(docs/architecture/cells.md, "The org directory"), and an org's own cell serves
`add_org_admin` and `remove_org_admin` for it; with the router unreachable they answer 503
and the cell keeps serving from its loom.orgs. With no router under the ClickHouse
authority, the ClickHouse-only default, every process serves them from the deployment's own
directory in ClickHouse (`server.auth.local_orgs`). A Postgres deployment with no router has no
directory: every org op answers 503 `ORG_REGISTRY_UNAVAILABLE`."""

from __future__ import annotations

import contextlib
from datetime import datetime
from typing import Any

from server.auth import authz, org_claims
from server.auth.context import current_caller
from server.core import cell, org_admins, org_names
from server.core.errors import (
    BackendUnavailableError,
    OrgRegistryRequiredError,
    OrgRegistryUnavailableError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_org import (
    Org,
    OrgClaimed,
    OrgCreateInput,
    OrgDeleteInput,
    OrgGetInput,
    OrgListInput,
    OrgListOutput,
    OrgUpdateInput,
)
from server.identity.app import org_admin_changes
from server.identity.store import org_replica
from server.memory.app.provenance import writer_actor
from server.settings import settings


def _admin(*, any_cell: bool = False) -> str:
    """The calling platform admin's actor: a token that wields `platform_admin`; refused for
    anyone else, with auth off, and on a cell that is not a router's first (unless
    `any_cell`: `add_org_admin` and `remove_org_admin`, which the org's own cell serves) or a
    Postgres deployment with no router (503, retryable while this cell has not read its
    cell state)."""
    authz.require_platform_admin(
        "the org ops need a token that wields platform_admin, on a server with auth on"
    )
    if org_admins.local():
        return writer_actor()
    if not settings.cell:
        raise OrgRegistryUnavailableError(
            "this deployment has no org directory: under LOOM_STORAGE_AUTHORITY=postgres the "
            "org ops run on the first cell of a router (LOOM_CELL set); a single-cell router "
            "is enough"
        )
    first = cell.is_first()
    if first is None:
        raise BackendUnavailableError(
            "this cell has not yet read whether it is the first cell, which serves the "
            "org ops: retry"
        )
    if not first and not any_cell:
        raise OrgRegistryUnavailableError(
            f"cell {settings.cell!r} is not the first cell, which serves the org ops"
        )
    return writer_actor()


def _org(row: dict[str, Any]) -> Org:
    # A router of the build before suspension answers no `suspended_at`.
    return Org(name=row["org"], **{k: row[k] for k in Org.model_fields if k in row})


def _claim_url(row: dict[str, Any]) -> str:
    """Where the org's owner claims it: at its cell's host, which a router's row answers,
    else from LOOM_PUBLIC_BASE_URL, never a Host; a path alone where none is set."""
    if row.get("host"):
        return f"https://{row['host']}{org_claims.CLAIM_PATH}"
    return f"{settings.public_base_url.strip().rstrip('/')}{org_claims.CLAIM_PATH}"


def _with_claim(row: dict[str, Any], claim: str) -> OrgClaimed:
    return OrgClaimed(**_org(row).model_dump(), owner_claim=claim, claim_url=_claim_url(row))


async def handle_create(inp: OrgCreateInput) -> OrgClaimed:
    """Create an active org with a one-time owner claim, under a router on the open cell
    with the most room. The same name and display name answer the org created before, at
    any age, with the same claim while it is unredeemed and unexpired; anything else that
    holds the name answers 409 `ORG_EXISTS`. With no router, an org already in use that has
    no row gets one. The placement rule is docs/architecture/cells.md, "Where new orgs go"."""
    actor = _admin()
    shown = inp.display_name or inp.name
    reason = org_names.chosen_refusal(inp.name, frozenset())
    if reason := reason or org_names.display_name_refusal(shown):
        raise ValidationError(reason)
    return _with_claim(*await org_claims.create(inp.name, shown, "admin", actor))


async def handle_get(inp: OrgGetInput) -> Org:
    _admin()
    return _org(await org_claims.directory_row(inp.name))


async def handle_update(inp: OrgUpdateInput) -> OrgClaimed:
    """At its version: rename an org's display name, reissue its owner claim, make an
    account of the org an org admin, revoke an org admin, ending its org admin tokens in the
    org, or suspend or reactivate the org. One change a call."""
    admin_change = bool(inp.add_org_admin or inp.remove_org_admin)
    actor = _admin(any_cell=admin_change)
    changes = [
        inp.display_name is not None,
        inp.reissue_owner_claim,
        bool(inp.add_org_admin),
        bool(inp.remove_org_admin),
        inp.state is not None,
    ]
    if sum(changes) != 1:
        raise ValidationError(
            "an update makes one change: display_name, reissue_owner_claim, add_org_admin, "
            "remove_org_admin or state"
        )
    if inp.state is not None:
        _, token_org = current_caller()
        if inp.state == "suspended" and token_org == inp.name:
            raise ValidationError(
                f"this token acts in org {inp.name!r}, so it could not reactivate it: "
                "suspend it with a token of another org"
            )
        changed = await org_claims.update_row(inp.name, inp.version, actor, state=inp.state)
        return _with_claim(changed, "")
    if admin_change:
        row = await org_admin_changes.org_here(inp.name)
        if row["version"] != inp.version:
            raise PreconditionFailedError(
                f"org {inp.name!r} is at version {row['version']}, not {inp.version}: read it "
                "again",
                reason="version",
            )
        if inp.add_org_admin:
            await org_admin_changes.add(inp.name, inp.add_org_admin, actor)
        else:
            await org_admin_changes.remove(inp.name, inp.remove_org_admin, actor, keep_one=False)
        return _with_claim(row, "")
    if inp.reissue_owner_claim:
        return _with_claim(*await org_claims.reissue(inp.name, inp.version, actor))
    shown = inp.display_name or ""
    if reason := org_names.display_name_refusal(shown):
        raise ValidationError(reason)
    answer = await org_claims.update_row(inp.name, inp.version, actor, display_name=shown)
    return _with_claim(answer, "")


async def handle_delete(inp: OrgDeleteInput) -> Org:
    """Start the deletion of a suspended org: it moves to `deleting`, and the org_delete
    job of its cell (with no router, of the deployment) erases its rows and moves it to
    `deleted` (docs/architecture/cells.md, "Deleting an org"). A resend answers the
    deletion under way."""
    actor = _admin()
    reason = inp.reason.strip()
    if inp.immediate and not reason:
        raise ValidationError("an immediate delete states its reason")
    # On a cell a deleted org has no live registry row, which only a required registry
    # refuses.
    if not org_admins.local() and (await org_replica.registry_state()).required_at is None:
        raise OrgRegistryRequiredError(
            f"cell {settings.cell!r}'s org registry is not required yet, so it would serve a "
            "deleted org: make it required first"
        )
    grace_s = settings.org_delete_grace_days * 86400
    # The directory writes the audit row with the state, so a resend writes none.
    row = await org_claims.org_directory().delete(
        inp.name, actor, grace_s=grace_s, immediate=inp.immediate, reason=reason
    )
    return _org(row)


async def handle_list(inp: OrgListInput) -> OrgListOutput:
    _admin()
    at = None
    if inp.unclaimed_before:
        with contextlib.suppress(ValueError):
            at = datetime.fromisoformat(inp.unclaimed_before)
        if at is None or at.tzinfo is None:
            raise ValidationError("unclaimed_before is an ISO 8601 time with a time zone")
    found = await org_claims.org_directory().list_rows(
        inp.cursor,
        inp.limit,
        state=inp.state,
        on_cell=inp.cell,
        origin=inp.origin,
        unclaimed_before=at,
    )
    rows = [_org(r) for r in found]
    return OrgListOutput(orgs=rows, next_cursor=rows[-1].name if len(rows) == inp.limit else "")
