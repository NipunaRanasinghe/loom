"""What other domains need from identity's namespace directory: registering a
namespace, and reading its row and retention.

A code repository or a tracker source reads the namespace directory and makes its
creator the admin through these, and a report reads a namespace's retention here, not
through identity's store.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Any

from server.core.errors import AuthInsufficientError
from server.core.repo_base import _CHClient
from server.identity.store import grants as grants_repo
from server.identity.store import namespaces as namespaces_repo

logger = logging.getLogger(__name__)


async def namespace_row(
    org: str, namespace: str, *, ch: _CHClient | None = None
) -> dict[str, Any] | None:
    """The directory row of (org, namespace), every column (a re-insert must carry each
    one forward), active or soft-deleted; None when the name was never registered."""
    return await namespaces_repo.fetch_row(org, namespace, ch=ch)


async def put_back(rows: Iterable[dict[str, Any] | None]) -> None:
    """Write each soft-deleted row of `rows` an add took a name back from again, when the
    add failed or was cut short after the take-back began: the names are soft-deleted
    again, so the add can be retried. One insert, run to its end through a cancellation
    (anyio repeats one at every await) but never past the claims the add holds, so it
    never lands over a later holder's take-back; each row never behind the first row the
    add wrote, as on a tie the row inserted last wins. A put-back that fails or is cut off
    leaves live a name whose take-back landed."""
    from server.auth.authz import identity_write
    from server.auth.grant_claims import to_its_end_within_claims
    from server.core import pg, pg_registry
    from server.core.ch import get_client
    from server.core.datetimes import naive_utc_now_seconds
    from server.identity.domain.take_back import soft_deleted

    deleted = [row for row in rows if soft_deleted(row)]
    if not deleted:
        return
    now = naive_utc_now_seconds()
    back = [{**row, "updated_at": max(now, row["updated_at"])} for row in deleted]
    org = str(deleted[0]["org"])  # one add: one org

    async def _write() -> None:
        if pg.enabled():
            await pg_registry.write(back)
            return
        with identity_write(org):
            await get_client().insert("loom.namespaces", back)

    try:
        await to_its_end_within_claims(_write(), name="namespace.put_back")
    except Exception as e:  # noqa: BLE001 — the add's own failure is the answer
        logger.warning(
            "%s: %s may stay live after a failed add: %s",
            org,
            ", ".join(str(row["namespace"]) for row in deleted),
            type(e).__name__,
        )


async def classifications(
    org: str, namespaces: list[str], *, ch: _CHClient | None = None
) -> dict[str, str]:
    """The classification of each of `namespaces` that has a directory row, in one read."""
    return await namespaces_repo.classifications(org, namespaces, ch=ch)


async def namespace_retention_days(org: str, namespace: str, *, ch: _CHClient | None = None) -> int:
    """The retention the namespace's rows follow over the table's global one: its own
    `retention_days`, else its org's default; 0 when neither is set."""
    from server.identity.store import retention as retention_repo

    row = await namespace_row(org, namespace, ch=ch)
    own = int(row.get("retention_days") or 0) if row else 0
    if own:
        return own
    return (await retention_repo.org_days([org], ch=ch)).get(org, 0)


async def refused_as_in_use(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether (org, namespace) is in use (`directory().in_use`) and the caller fails the
    gate's ADMIN check on it there. A path that registers a name as new refuses it then.
    Auth off refuses nobody."""
    from server.auth.authz import Role, row_reach
    from server.auth.directory import directory
    from server.auth.fail_closed import note_answered_unverified

    verdict = await row_reach(org, namespace, Role.ADMIN)
    if verdict or not await directory().in_use(org, namespace, ch=ch):
        return False
    if verdict is None:
        note_answered_unverified()
    return True


async def not_admin_error(org: str, namespace: str, caller: str) -> AuthInsufficientError:
    """The refusal of a non-admin who would rewrite a registered name or register an
    in-use one as new: one answer, so the two cannot be told apart."""
    from server.auth.authz import Role, scope_refusal

    return await scope_refusal(
        f"{caller!r} is not an admin of {org}/{namespace}; cannot update an existing namespace",
        Role.ADMIN,
        org,
        namespace,
    )


async def namespace_claimable(org: str, namespace: str, *, kinds: tuple[str, ...]) -> bool:
    """Whether a domain may register (org, namespace) as new for the caller: no
    directory row and not refused as in use (`refused_as_in_use`), or a soft-deleted
    row of one of the domain's `kinds` the gate admits the caller to at ADMIN
    (`row_reach`), as `namespace.register` does. With auth off the caller's own grant
    decides. A soft-deleted namespace keeps its data and grant rows, so registering it
    again would make anyone else, a subject whose grant there was revoked included, its
    admin; and a row of another kind keeps its data under that kind's rules, which only
    `namespace.register` changes."""
    from server.auth.authz import Role, grant_role_for, row_reach
    from server.auth.context import current_auth, current_caller
    from server.auth.default_namespace import auth_off_subject
    from server.auth.fail_closed import note_answered_unverified
    from server.identity.app.namespace_classification import note_restricted

    row = await namespace_row(org, namespace)
    if row is None:
        return not await refused_as_in_use(org, namespace)
    subject = current_caller()[0] or auth_off_subject()
    if row.get("active") is not False or not subject or str(row.get("kind")) not in kinds:
        return False
    if current_auth() is None:
        role = await grant_role_for(org, namespace, subject)
        return role is not None and role.value >= Role.ADMIN.value
    if row.get("classification") == "restricted":
        note_restricted(org, namespace)  # the row may be newer than the gate's snapshot
    verdict = await row_reach(org, namespace, Role.ADMIN)
    if verdict is None:
        note_answered_unverified()
    return bool(verdict)


def admin_grantee(namespace: str, subject: str) -> str:
    """Who the admin grant of a namespace the caller `subject` creates goes to: `subject`,
    or for a delegated token the account that created it, whose grant is the one that
    token's gate reads everywhere but a restricted namespace (`authz._check_delegated`). A
    collection's check (`sharing.check`) reads the token's own grants within its creator's
    role, so a collection's stays the token's."""
    from server.auth.context import current_auth
    from server.auth.sharing import is_collection

    auth = current_auth()
    if auth is None or not auth.creator or auth.subject != subject:
        return subject
    return subject if is_collection(namespace) else auth.creator


async def grant_self_admin(org: str, namespace: str, subject: str) -> None:
    """An active admin grant on (org, namespace) for its creator (`admin_grantee`), granted
    by that creator: the creator of a namespace administers it, and a grant of its own is
    no share someone else made (`namespace_membership`'s `is_new`)."""
    now = datetime.now(UTC).replace(tzinfo=None)
    grantee = admin_grantee(namespace, subject)
    await grants_repo.insert_row(
        {
            "org": org,
            "namespace": namespace,
            "subject": grantee,
            "role": "admin",
            "status": "active",
            "pending_role": None,
            "pending_since": None,
            "granted_at": now,
            "granted_by": grantee,
            "revoked_at": None,
            "version": time.time_ns(),
        }
    )


__all__ = [
    "admin_grantee",
    "classifications",
    "grant_self_admin",
    "namespace_claimable",
    "namespace_retention_days",
    "namespace_row",
    "not_admin_error",
    "put_back",
    "refused_as_in_use",
]
