"""The `org.admin.*` operations: an org admin makes and removes the org admins of its own
org, never removing its last one. Wire models are in models_org_admins.py."""

from __future__ import annotations

from typing import Any

from server.identity.api.models_org_admins import OrgAdminChangeInput, OrgAdminChangeOutput
from server.identity.app import org_admin_changes as h
from server.operations.base import Operation, Role


def _op(name: str, handler: Any) -> Operation:
    # The admin of the org the input names, never a namespace's admin; the handler holds it
    # to the caller's own org unless a platform admin calls.
    return Operation(
        name=name,
        input_model=OrgAdminChangeInput,
        output_model=OrgAdminChangeOutput,
        handler=handler,
        required_role=Role.ORG_ADMIN,
        skip_namespace_authz=True,
        maturity="experimental",
        idempotent=True,
        audit=True,
    )


OPERATIONS: list[Operation] = [
    _op("org.admin.add", h.handle_add),
    _op("org.admin.remove", h.handle_remove),
]
