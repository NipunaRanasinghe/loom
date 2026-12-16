"""The per-namespace conversation-logging switch on the namespace directory row."""

from __future__ import annotations

import time
from typing import Any

from server.auth.authz import row_reach, scope_refusal
from server.auth.context import current_auth
from server.auth.fail_closed import note_answered_unverified
from server.auth.grant_claims import account_change
from server.auth.own_namespace import caller_owns, creator_owns
from server.core import pg, pg_registry
from server.core.datetimes import naive_utc_now_seconds
from server.identity.store import namespaces as namespaces_repo
from server.operations.base import Role

# The refusal for a token whose maker owns the namespace but which is not that person, such
# as a Standard dashboard token in its maker's own namespace.
TOKEN_IS_NOT_YOU = (
    'this token is not you; recording in your own namespace needs a "My coding agent" token'
)


async def check_may_set_logging(org: str, namespace: str) -> None:
    """Refuse `conversation.set_logging` unless the caller is an admin of the namespace or it
    is the caller's own (`caller_owns`). Its op admits any writer, so this is the check that
    keeps a shared namespace's switch with its admins. A soft-deleted or unregistered
    namespace is nobody's own."""
    admin = await row_reach(org, namespace, Role.ADMIN)
    if admin:
        return
    row = await namespaces_repo.fetch_row(org, namespace) or {}
    owner = str(row.get("owner_email") or "") if row.get("active") else ""
    auth = current_auth()
    if await caller_owns(org, namespace, owner, auth):
        return
    if admin is None:  # the admin check could not be read: the refusal is the server's
        note_answered_unverified()
    if await creator_owns(org, namespace, owner, auth):
        raise await scope_refusal(TOKEN_IS_NOT_YOU, Role.ADMIN, org, namespace)
    raise await scope_refusal(
        f"only an admin of {namespace} can turn its recording on or off; "
        "in your own namespace you can",
        Role.ADMIN,
        org,
        namespace,
    )


async def set_conversation_logging(org: str, namespace: str, enabled: bool) -> int:
    """Write a new `loom.namespaces` version row, the same shape as
    namespace.delete: the live row copied forward with the switch flipped and its
    change time (`conversation_logging_set_at`, epoch milliseconds) stamped, so
    FINAL readers see it at once without a synchronous mutation. A namespace
    written to but never registered has no row, so one is created: a mutation
    there would match nothing and the Record conversations switch would report
    On for a namespace that never records. Returns the change time."""
    from server.auth.authz import identity_write
    from server.core.ch import get_client

    ch = get_client()
    async with account_change(org, namespace):  # a release must not be written back over
        existing = await namespaces_repo.fetch_row(org, namespace, ch=ch)
        if existing is None:
            from server.identity.app.namespace import refuse_sso_name

            refuse_sso_name(namespace)
        now = naive_utc_now_seconds()
        set_at = int(time.time() * 1000)

        def switched(held: dict[str, Any] | None) -> dict[str, Any]:
            row = (
                dict(held)
                if held is not None
                else {
                    "org": org,
                    "namespace": namespace,
                    "active": True,
                    "visibility": "private",
                    "created_at": now,
                }
            )
            row["conversation_logging_enabled"] = enabled
            row["conversation_logging_set_at"] = set_at
            row["updated_at"] = now
            return row

        if pg.enabled():
            await pg_registry.change(org, namespace, switched)
        else:
            with identity_write(org):
                await ch.insert("loom.namespaces", [switched(existing)])
    return set_at
