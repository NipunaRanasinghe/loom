"""admin.users handler — org-wide membership rollup."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from server.auth.context import current_auth, restricted_namespaces_hidden_from
from server.auth.login import platform_roles
from server.core import pg_mirrors
from server.core.ch import CHClient, get_client
from server.core.ch_params import none_of
from server.core.cursors import decode_bound_key, encode_bound_key
from server.core.grant_sql import VERIFIED_EMAIL_SQL
from server.identity.api.models_admin_users import (
    AdminUsersInput,
    AdminUsersOutput,
    UserNamespaceGrant,
    UserSummary,
)
from server.identity.app.restricted_access import note_restricted_access
from server.observability import degradations

# A subject with a contact email or a password on a namespace it owns; the others are
# service accounts.
_HUMANS = """
    AND subject IN (
        SELECT owner_email FROM loom.namespaces FINAL
        WHERE org = {org:String} AND (contact_email != '' OR password_hash != '')
    )
"""


def _memberships(where: str, where_owner: str) -> str:
    """Every (subject, namespace, role) the org knows about, from two sources: the
    grants table does not always carry the owner (owners get implicit admin via the
    namespace row). `where` narrows the grants, `where_owner` the owners; both carry
    `_narrow_and_note`'s fragment, so neither half holds a row of a restricted
    namespace the caller may not read."""
    return f"""
        SELECT subject, namespace, toString(role) AS role, granted_at, pending_role,
               0 AS is_owner
        FROM loom.namespace_grants FINAL
        WHERE org = {{org:String}} AND revoked_at IS NULL{where}

        UNION ALL

        SELECT owner_email AS subject, namespace, 'admin' AS role,
               created_at AS granted_at, '' AS pending_role, 1 AS is_owner
        FROM loom.namespaces FINAL
        WHERE org = {{org:String}} AND active = 1 AND owner_email != ''{where_owner}
    """


async def _narrow_and_note(input: AdminUsersInput) -> tuple[str, dict[str, Any]] | None:
    """Narrows the listing and writes the op's one row. It answers the WHERE fragment
    both halves of `_memberships` take, with its parameters: the fragment leaves out the
    restricted namespaces the caller may not read and, with a namespace named, every
    other one. A call that names a restricted namespace the caller may read writes its
    `namespace.restricted_access` audit row here, before the read. None when the
    restricted set cannot be read, noted as `identity: restricted_unread`.

    Naming a restricted namespace the caller may not read matches no row, as a name the
    org does not hold: a refusal would tell a token whose claim does not cover the name
    that it exists.
    """
    hidden = await restricted_namespaces_hidden_from(input.org)
    if hidden == ["*"]:
        # The answer lists no user; the note tells it from an org that has none.
        degradations.partial("identity", "restricted_unread")
        return None
    # Always bound, empty included, so every caller whose list fits one parameter sends
    # one statement text.
    not_hidden, bound = none_of("namespace", hidden, "ns_hidden")
    where = f" AND {not_hidden}"
    params: dict[str, Any] = dict(bound)
    if input.namespace:
        where += " AND namespace = {ns:String}"
        params["ns"] = input.namespace
        if input.namespace not in hidden:
            await note_restricted_access(
                current_auth(),
                op="admin.users",
                org=input.org,
                namespace=input.namespace,
                transport="op",
            )
    return where, params


async def _contacts(ch: CHClient, org: str, subjects: list[str]) -> list[dict[str, Any]]:
    """Each subject's contact email, verified email and password presence (humans vs
    service accounts)."""
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        return await ch.query_all(
            """
            SELECT owner_email AS subject,
                   -- An owner's other rows (a personal namespace) name no email.
                   anyIf(contact_email, contact_email != '') AS contact,
                   max(password_hash != '') AS has_pw,
                   anyIf(contact_email, contact_email != '' AND {verified}) AS verified_email
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND owner_email IN {subjects:Array(String)}
            GROUP BY owner_email
            """.replace("{verified}", VERIFIED_EMAIL_SQL),
            params={"org": org, "subjects": subjects},
        )


async def handle_admin_users(input: AdminUsersInput) -> AdminUsersOutput:
    """Aggregate subjects from namespace_grants + namespaces.owner_email,
    join in last-active from the audit log, mark configured platform
    admins. ORG_ADMIN at the wire surface; the deployment's platform-admin
    list (operator identities across every org) goes only to a platform admin.

    Pages in subject order: a page reads only its own subjects' rows, and
    `next_cursor` resumes after the last one.

    No grant, pending request or owner row of a restricted namespace the caller may not
    read is listed or counted, and a call that names one is answered as a call that
    names a namespace with no members. With the restricted set unread, no user is listed
    and `degraded` names `identity: restricted_unread`.
    """
    from server.settings import settings as _settings

    ch = get_client()
    platform_admins = sorted(_settings.platform_admins_set) if _sees_platform_admins() else []
    scope = ("admin.users", input.org, input.namespace or "", str(input.include_service_accounts))
    after = decode_bound_key(input.cursor, scope) if input.cursor else ""
    narrowed = await _narrow_and_note(input)
    if narrowed is None:
        # not a setting: `total` counts the users listed, none with the restricted set unread
        return AdminUsersOutput(users=[], total=0, platform_admins_configured=platform_admins)
    ns_filter, ns_params = narrowed
    params: dict[str, Any] = {
        "org": input.org,
        "after": after,
        "lim": input.limit + 1,
        **ns_params,
    }
    everyone = _memberships(ns_filter, ns_filter)
    humans = "" if input.include_service_accounts else _HUMANS

    with pg_mirrors.reading(pg_mirrors.orgs([input.org])):
        picked = await ch.query_all(
            f"""
            SELECT DISTINCT subject FROM ({everyone})
            WHERE subject > {{after:String}} {humans}
            ORDER BY subject
            LIMIT {{lim:UInt32}}
            """,
            params=params,
        )
        counted = await ch.query_all(
            f"SELECT uniqExact(subject) AS n FROM ({everyone}) WHERE 1 {humans}", params=params
        )
    page = [str(r["subject"]) for r in picked[: input.limit]]
    rows: list[dict[str, Any]] = []
    if page:
        with pg_mirrors.reading(pg_mirrors.orgs([input.org])):
            rows = await ch.query_all(
                _memberships(
                    ns_filter + " AND subject IN {page:Array(String)}",
                    ns_filter + " AND owner_email IN {page:Array(String)}",
                ),
                params={**params, "page": page},
            )

    # Group by subject, dedup (subject, namespace) — owner row beats
    # grant row when both exist.
    by_subject: dict[str, dict[str, dict[str, Any]]] = {}
    for r in rows:
        subj = str(r["subject"])
        ns = str(r["namespace"])
        existing = by_subject.setdefault(subj, {})
        prev = existing.get(ns)
        if prev is None or (r["is_owner"] and not prev["is_owner"]):
            existing[ns] = r

    # Last-active from audit_log.actor (the JWT principal), not
    # agent_events.user_id (the end-user the agent acts for, not the subject).
    subjects = list(by_subject.keys())
    last_active_map: dict[str, Any] = {}
    if subjects:
        active_rows = await ch.query_all(
            """
            SELECT actor AS subject, max(ts) AS last_active
            FROM loom.audit_log
            WHERE org = {org:String} AND actor IN {subjects:Array(String)}
            GROUP BY actor
            """,
            params={"org": input.org, "subjects": subjects},
        )
        last_active_map = {str(r["subject"]): r["last_active"] for r in active_rows}

    # Contact emails + password presence (humans vs service accounts).
    contact_map: dict[str, dict[str, Any]] = {}
    if subjects:
        contact_rows = await _contacts(ch, input.org, subjects)
        contact_map = {
            str(r["subject"]): {
                "contact_email": str(r.get("contact") or ""),
                "has_pw": bool(r.get("has_pw") or False),
                "verified_email": str(r.get("verified_email") or ""),
            }
            for r in contact_rows
        }

    users: list[UserSummary] = []
    for subj in sorted(by_subject.keys()):
        grants = by_subject[subj]
        info = contact_map.get(subj, {})
        contact = str(info.get("contact_email", ""))
        # The rule an SSO sign-in applies (`platform_roles`): a handle entry matches the
        # subject, an email entry a verified address only. A password sign-in carries no
        # verified email, so a linked account listed by email is admin over SSO only.
        verified = str(info.get("verified_email", ""))
        is_admin = platform_roles(subj, verified_email=verified) == ["platform_admin"]
        users.append(
            UserSummary(
                subject=subj,
                contact_email=contact,
                grants=[
                    UserNamespaceGrant(
                        namespace=g["namespace"],
                        role=str(g["role"]),
                        is_owner=bool(g["is_owner"]),
                        granted_at=g.get("granted_at"),
                        pending_role=(str(g["pending_role"]) or None)
                        if g.get("pending_role")
                        else None,
                    )
                    for g in sorted(grants.values(), key=lambda x: x["namespace"])
                ],
                is_platform_admin=is_admin,
                last_active=last_active_map.get(subj),
                has_password_auth=bool(info.get("has_pw")),
            )
        )
    # Counts over the page, matching what's rendered.
    pending_count = sum(1 for u in users for g in u.grants if g.pending_role)
    seven_days = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=7)
    active_count = sum(
        1 for u in users if u.last_active and u.last_active.replace(tzinfo=None) >= seven_days
    )
    next_cursor = None
    if len(picked) > input.limit:
        next_cursor = encode_bound_key(scope, page[-1])
    return AdminUsersOutput(
        users=users,
        total=int(counted[0]["n"]) if counted else 0,
        next_cursor=next_cursor,
        truncated=next_cursor is not None,
        total_pending_elevations=pending_count,
        total_active_last_7d=active_count,
        platform_admins_configured=platform_admins,
    )


def _sees_platform_admins() -> bool:
    """The configured platform-admin list names operators of the whole deployment, not
    members of this org: a platform admin (or the auth-off operator) reads it."""
    from server.operations.base import Role

    auth = current_auth()
    return auth is None or auth.has_role(Role.PLATFORM_ADMIN)
