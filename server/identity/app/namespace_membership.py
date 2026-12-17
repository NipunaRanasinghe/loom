"""Namespace self-service membership: join, leave, cancel a request, list the
caller's namespaces, mark them seen, and say which of them the caller took up."""

from __future__ import annotations

import asyncio
import logging
import sys
import time
from collections.abc import Awaitable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

from server.auth.aliases import lowered
from server.auth.grant_claims import admins_change, grant_change
from server.auth.sharing import collection_kind, is_collection, owns_personal
from server.core import pg_mirrors
from server.core.ch import get_client, own_write_reads
from server.core.grant_sql import LIVE_GRANT
from server.identity.api.models import (
    NamespaceCancelRequestInput,
    NamespaceCancelRequestOutput,
    NamespaceJoinInput,
    NamespaceJoinOutput,
    NamespaceLeaveInput,
    NamespaceLeaveOutput,
    NamespaceListMineInput,
    NamespaceListMineOutput,
    NamespaceMarkSeenInput,
    NamespaceMarkSeenOutput,
    _MineEntry,
)
from server.identity.app import namespace as _registry
from server.identity.app import namespace_kinds
from server.identity.app.invites import tell_admins
from server.identity.app.namespace_classification import RESTRICTED, config_classification
from server.identity.domain import join_policy as _jp
from server.identity.domain.grants import GrantRole, GrantState
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.operations.base import Role, grant_rank


def _refuse_outside_role_map(op: str, org: str, namespace: str) -> None:
    """Refuse a token with a role map (`ns_roles`) that names no role on (org, namespace):
    it is its own ceiling, and acts on its subject's membership only where its map names
    the namespace. The map is the bound, not the gate's capped check: these ops change the
    subject's grant rows there (`mark_seen` its `loom.namespace_visits` row), and a pending
    request caps the claim at no access while the token must still withdraw it. Raised
    before anything is read, so the answer is the same for a namespace that exists and one
    that does not."""
    from server.auth.context import current_auth
    from server.core.errors import AuthInsufficientError
    from server.core.listed_names import quoted_scope

    auth = current_auth()
    if auth is not None and auth.has_ns_roles() and auth.effective_role(org, namespace) is None:
        raise AuthInsufficientError(
            f"scoped token: {op} acts only on a namespace the token's namespace roles name, "
            f"and they name none on {quoted_scope(org, namespace)}"
        )


async def handle_namespace_join(
    input: NamespaceJoinInput,
) -> NamespaceJoinOutput:
    """Self-grant a role on a namespace, or ask its admins for it.

    Under the namespace's resolved rule (`join_policy.join_gate`), `viewer` on an open
    namespace that is not restricted (by its directory row or its repository config) is
    active at once and a join for more than the caller holds waits for an admin: a caller
    with no live grant has no access meanwhile, and a member keeps the role they hold. A
    request for more stays on file when `viewer` is granted at once beside it. A closed
    namespace refuses the join, and to a caller with no grant or request there it answers
    as an absent name does. A restricted one also answers a caller with no grant or
    request there as an absent name does, unless it is a repository (a `code` directory
    row) whose rule resolves to `approval`. A collection and a repository `writer` join are
    refused. A new request emails the namespace's admins (`invites.tell_admins`). On a
    namespace with no admin it waits on the org's admins (`grants.pending_for_me`), and one
    on a restricted namespace with no admin, which no org authority reaches, is refused. The
    join decides over every live row of the caller's, stored under any of their spellings
    (`_caller_rows`), and writes over one of them rather than file a second one under the
    spelling they signed in by: a row that already holds a request, which a new request
    replaces, then the highest active grant, then the row spelled as the caller.

    Idempotent where the namespace takes the join: asking for a role at or below one held,
    or again for the role a request waits on while that join still waits, changes nothing.
    An inheriting service account with no grant of its own holds its creator's role there,
    off a restricted namespace, so asking for it or less writes no grant that would
    replace it.
    """
    from server.core.errors import ValidationError

    _refuse_outside_role_map("namespace.join", input.org, input.namespace)
    if is_collection(input.namespace):
        raise ValidationError("a collection is shared by grants, not joined")
    caller = _registry.resolve_subject(input.subject)
    held = sorted(await _caller_rows(input.org, input.namespace, caller), key=_write_order)
    subject = held[0][0] if held else caller
    async with grant_change(input.org, input.namespace, subject):
        out, filed_kind = await _join(input, subject, [row for _, row in held[1:]])
    if filed_kind is not None:
        # After the claim, which a slow mail server must not hold.
        await tell_admins(
            input.org,
            input.namespace,
            kind=filed_kind,
            requester=subject,
            role=input.role,
            admins=out.pending_admins,
        )
    return out


async def _caller_rows(org: str, namespace: str, subject: str) -> list[tuple[str, GrantState]]:
    """The caller's live rows on `namespace`, each with the subject it is stored under,
    those spelled as `subject` first: under each of their spellings, the login handle and
    verified emails the directory ties (`verified_spellings`), matched in any case as the
    gate matches them (`grants_repo.stored_spellings`). Read past a write another replica
    just made, as the reads under a grant's claim are; raises when the directory cannot
    be read."""
    from server.auth.aliases import verified_spellings
    from server.identity.store import grants as grants_repo

    with own_write_reads():
        spellings = await verified_spellings(org, subject)
        stored = await grants_repo.stored_spellings(org, namespace, spellings)
        rows = [
            (s, await grants_repo.find_any_grant(org, namespace, s))
            for s in sorted(stored, key=lambda s: s.lower() != subject.lower())
        ]
    return [(s, row) for s, row in rows if row is not None]


async def holds_live_row(org: str, namespace: str, subject: str) -> bool:
    """Whether `subject` holds a grant or a pending request on `namespace` under any of
    their spellings, the rows the join counts as the caller's (`_caller_rows`). Raises
    when the directory or the grants cannot be read."""
    from server.auth.aliases import verified_spellings
    from server.identity.store import grants as grants_repo

    spellings = await verified_spellings(org, subject)
    return bool(await grants_repo.stored_spellings(org, namespace, spellings))


def _asked(row: GrantState) -> GrantRole | None:
    """The role `row`'s request asks for: a pending row's own role, since it holds none,
    or an active grant's `pending_role`; None when it asks for nothing."""
    return row.role if row.status == "pending" else row.pending_role


def _top_grant(rows: Sequence[GrantState]) -> GrantState | None:
    """The highest active grant among `rows`, the role the person holds; None when every
    one is a pending row, which holds no role."""
    return max(
        (r for r in rows if r.status != "pending"), key=lambda r: grant_rank(r.role), default=None
    )


def _write_order(held: tuple[str, GrantState]) -> tuple[bool, int]:
    """The order the join picks the row it writes by: request first, then highest active
    grant, then own spelling (stable, over `_caller_rows`'s order)."""
    _, row = held
    return _asked(row) is None, -(0 if row.status == "pending" else grant_rank(row.role))


async def _join(
    input: NamespaceJoinInput, subject: str, others: Sequence[GrantState]
) -> tuple[NamespaceJoinOutput, str | None]:
    """The join of the caller's row stored under `subject`, under its claim, beside their
    `others` live rows under their other spellings, and the namespace's kind when it filed
    a new request, whose admins are emailed; else None. It answers with the highest role
    the person holds across all of them (`_top_grant`), or, holding none, the one an
    inheriting service account reads through its creator (`_inherited_role`)."""

    ch = get_client()
    with pg_mirrors.reading(pg_mirrors.orgs([input.org])):
        row = await ch.query_one(
            """
            SELECT toString(visibility) AS visibility, active, requires_approval,
                   ifNull(kind, 'memory') AS kind, toString(join_policy) AS join_policy,
                   toString(classification) AS classification
            FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
            LIMIT 1
            """,
            params={"org": input.org, "ns": input.namespace},
        )
    if row is None or not bool(row.get("active", False)):
        from server.core.errors import NotFoundError

        raise NotFoundError(f"namespace {input.namespace!r} does not exist in org {input.org!r}")

    # The directory row says how it is joined. `inherit` resolves to the default rule (public
    # + viewer + not requires_approval → active; else pending). Code namespaces have readers
    # and maintainers; a writer self-join on one is refused, not pended.
    from server.core.errors import AuthInsufficientError, ValidationError
    from server.identity.store import grants as grants_repo

    existing = await grants_repo.find_any_grant(input.org, input.namespace, subject)
    mine = [r for r in (existing, *others) if r is not None]
    top = _top_grant(mine)
    policy = _jp.effective_join_policy(row)
    decision = _jp.join_gate(policy=policy, role=input.role)
    kind = str(row.get("kind") or "memory")
    # A restricted row is kept out of the directory (its existence is part of what is kept),
    # except a restricted repository whose rule resolves to approval, which a person may find
    # and ask for; to a caller with no grant or request there, any other one answers as an
    # absent name does.
    # The gate's two inputs: the repository config, and the directory row read just now.
    restricted = (
        str(row.get("classification") or "") == RESTRICTED
        or config_classification(input.org, input.namespace) == RESTRICTED
    )
    hidden = restricted and not _jp.listed_when_restricted(kind, policy)
    if (decision == "closed" or hidden) and not mine:
        # A closed namespace is joined by an admin's grant only; to a caller with no grant or
        # request there, a distinct refusal would confirm the name, so it answers as an
        # absent one does.
        from server.core.errors import NotFoundError

        raise NotFoundError(f"namespace {input.namespace!r} does not exist in org {input.org!r}")
    ceiling = _jp.code_role_ceiling_violation(kind, input.role)
    if ceiling:
        raise ValidationError(ceiling, code="ROLE_CEILING")
    if decision == "closed":
        raise AuthInsufficientError(
            f"namespace {input.namespace!r} is closed to self-join; ask an admin for a grant",
            join_policy=policy,
        )
    # A restricted namespace grants nothing by itself, whatever its rule says.
    gated = decision == "pending" or restricted
    now = datetime.now(UTC).replace(tzinfo=None)

    # An inheriting service account with no grant of its own holds its creator's role here,
    # but never on a restricted namespace (`authz._check_restricted`). A grant written now
    # would replace that role, so a join at or below it changes nothing.
    held_role = top.role if top is not None else None
    if held_role is None and not restricted:
        held_role = await _inherited_role(input, subject)
    standing = await _standing(input, ch, mine, held_role, gated=gated, now=now)
    if standing is not None:
        return standing, None

    if gated:
        pending_admins = await _list_namespace_admins(ch, input.org, input.namespace)
        if restricted and not pending_admins:
            # A request no namespace admin can decide waits on the org's admins, but no org
            # authority reaches a restricted namespace: refused, not filed to wait unseen.
            # The caller knows the name (a grant or request of theirs, or a listed
            # repository), and that repository's listing already says it has no maintainer.
            from server.core.errors import PreconditionFailedError

            raise PreconditionFailedError(
                f"{input.namespace!r} has no {_jp.role_word(kind, 'admin')} yet, and as it is "
                "restricted no one else can approve a request; ask again once it has one",
                reason="no_admin",
            )
        # No active grant → status='pending' row (zero access until an
        # admin flips it active); a second request replaces the first, it
        # never becomes a base role. Active grant → keep that base role and
        # record the elevation as pending_role.
        if existing is None or existing.status == "pending":
            await grants_repo.insert_row(
                {
                    "org": input.org,
                    "namespace": input.namespace,
                    "subject": subject,
                    "role": input.role,
                    "status": "pending",
                    "pending_role": None,
                    "pending_since": now,
                    "granted_at": now,
                    "granted_by": subject,
                    "revoked_at": None,
                    "version": time.time_ns(),
                }
            )
            # A person who holds a role under another spelling, or an inheriting account
            # through its creator, keeps it while the request waits, as on the elevation
            # path below.
            return NamespaceJoinOutput(
                joined=held_role is not None,
                namespace=input.namespace,
                role=held_role or input.role,
                status="pending",
                requested_role=input.role,
                pending_admins=pending_admins,
                joined_at=now,
            ), kind

        assert top is not None  # `existing` is an active grant among `mine`
        await grants_repo.insert_row(
            {
                "org": input.org,
                "namespace": input.namespace,
                "subject": subject,
                "role": existing.role,
                "status": "active",
                "pending_role": input.role,
                "pending_since": now,
                "granted_at": now,
                "granted_by": subject,
                "revoked_at": None,
                "version": time.time_ns(),
            }
        )
        return NamespaceJoinOutput(
            joined=True,
            namespace=input.namespace,
            role=top.role,
            status="pending",
            requested_role=input.role,
            pending_admins=pending_admins,
            joined_at=now,
        ), kind

    # Ungated path — single row, exact role requested. Of existing rows only a pending one
    # gets here (any held role is at least viewer); its request for more stays on file, and
    # the answer names it, else one still waiting under another spelling.
    waiting = existing if existing is not None and existing.role != input.role else None
    asked = waiting.role if waiting else next((a for a in map(_asked, others) if a), None)
    await grants_repo.insert_row(
        {
            "org": input.org,
            "namespace": input.namespace,
            "subject": subject,
            "role": input.role,
            "status": "active",
            "pending_role": waiting.role if waiting else None,
            "pending_since": waiting.pending_since if waiting else None,
            "granted_at": now,
            "granted_by": subject,
            "revoked_at": None,
            "version": time.time_ns(),
        }
    )
    return NamespaceJoinOutput(
        joined=True,
        namespace=input.namespace,
        role=input.role,
        status="active",
        requested_role=asked,
        pending_admins=(
            await _list_namespace_admins(ch, input.org, input.namespace) if asked else []
        ),
        joined_at=now,
    ), None


async def _standing(
    input: NamespaceJoinInput,
    ch: Any,
    mine: Sequence[GrantState],
    held_role: GrantRole | None,
    *,
    gated: bool,
    now: datetime,
) -> NamespaceJoinOutput | None:
    """The join's no-op answer, decided over every row of the person's (`mine`, under
    each of their spellings) and the role they hold (`held_role`): they hold the role asked
    for or more, or a gated join's request for it already waits on one of them; else
    None."""
    asks = [_asked(r) for r in mine]
    asked = next((a for a in asks if a), None)
    if held_role is not None and grant_rank(held_role) >= grant_rank(input.role):
        return NamespaceJoinOutput(
            joined=False,
            namespace=input.namespace,
            role=held_role,
            status="active",
            requested_role=asked,
            pending_admins=(
                await _list_namespace_admins(ch, input.org, input.namespace) if asked else []
            ),
            joined_at=now,
        )
    if gated and input.role in asks:
        return NamespaceJoinOutput(
            joined=False,
            namespace=input.namespace,
            role=held_role or input.role,
            status="pending",
            requested_role=input.role,
            pending_admins=await _list_namespace_admins(ch, input.org, input.namespace),
            joined_at=now,
        )
    return None


async def _inherited_role(input: NamespaceJoinInput, subject: str) -> GrantRole | None:
    """The role `subject` holds on the namespace through its creator's live grant, where
    it is a service account that inherits (`authz._lookup_grant`); None for anyone else.
    A failed read raises, as the join's other reads do: taken for no role, it would write
    the account a grant of its own, which replaces its creator's."""
    from server.auth.aliases import verified_spellings
    from server.auth.authz import read_grant_role
    from server.auth.service_accounts import RegistryUnreadable, read_inheriting_creator
    from server.core.errors import BackendUnavailableError

    try:
        creator = await read_inheriting_creator(input.org, subject)
    except RegistryUnreadable as e:
        raise BackendUnavailableError(
            "the service-account registry could not be read", operation="namespace.join"
        ) from e
    if creator is None:
        return None
    spellings = await verified_spellings(input.org, creator)
    role = await read_grant_role(input.org, input.namespace, spellings)
    return cast(GrantRole, role.name.lower()) if role is not None else None


async def _list_namespace_admins(ch: Any, org: str, namespace: str) -> list[str]:
    """Return the subjects who can approve a pending grant on this
    (org, namespace). Used to tell the requester who they're waiting
    on. Excludes pending rows — only active admins can approve."""
    rows = await ch.query_all(
        """
        SELECT subject FROM loom.namespace_grants FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND role = 'admin' AND {live}
        """.replace("{live}", LIVE_GRANT),
        params={"org": org, "ns": namespace},
    )
    return [r["subject"] for r in rows]


async def handle_namespace_leave(
    input: NamespaceLeaveInput,
) -> NamespaceLeaveOutput:
    """Drop the caller's grants on a namespace: the active row under each of their
    spellings (`_caller_rows`), each under its own claim, since the gate admits them by
    any of them, as `grants.revoke` takes every live row of a person's. A request with no
    grant beside it is the cancel's to clear and stays. A row under another spelling, or
    one of several, is audited as its write lands (`_drop`).

    Refused before any row is dropped when the rows are every active admin grant there,
    as `grants.revoke` refuses: an ownership transfer comes first (`grants.create`
    promotes another member, then re-leave). The rows and the admin count are read past a
    write another replica just made. Each admin row is counted again under the admins'
    claim, so when a concurrent change stops a later row, the namespace keeps an admin and
    a row dropped before it stays dropped.
    """
    _refuse_outside_role_map("namespace.leave", input.org, input.namespace)
    caller = _registry.resolve_subject(input.subject)
    with own_write_reads():
        held = [
            (subject, row)
            for subject, row in await _caller_rows(input.org, input.namespace, caller)
            if row.status != "pending"
        ]
        admins = sum(row.role == "admin" for _, row in held)
        if admins:
            await _refuse_last_admin(input, named=caller, also_going=admins - 1)
    out = NamespaceLeaveOutput(left=False, namespace=input.namespace)
    for subject, before in held:
        audit_as = caller if subject != caller or len(held) > 1 else None
        left = await _leave_row(input, subject, before, audit_as, caller=caller)
        if left.left and not out.left:
            out = left
    return out


async def _refuse_last_admin(
    input: NamespaceLeaveInput, *, named: str, also_going: int = 0
) -> None:
    """Refuse a leave that would take the namespace's last active admin grant, with
    `also_going` more of its admin rows taken by the same leave, naming the leaver as
    they signed in (`named`), whichever spelling the grant is stored under."""
    from server.identity.store import grants as grants_repo

    admins = await grants_repo.count_active_admins(input.org, input.namespace, ch=get_client())
    if admins <= 1 + also_going:
        from server.core.errors import PreconditionFailedError

        raise PreconditionFailedError(
            f"{named!r} is the only admin of {input.namespace!r}; promote "
            f"another member to admin (grants.create) before leaving"
        )


async def _leave_row(
    input: NamespaceLeaveInput,
    subject: str,
    before: GrantState,
    audit_as: str | None,
    *,
    caller: str,
) -> NamespaceLeaveOutput:
    """The leave of the row stored under `subject`, read as `before` outside any claim:
    under its claim, and under the admins' claim when it is an admin grant."""
    from server.identity.store import grants as grants_repo

    if before.role != "admin":
        async with grant_change(input.org, input.namespace, subject):
            now = await grants_repo.find_active_grant(input.org, input.namespace, subject)
            if now is None or now.role != "admin":
                return await _leave(input, subject, audit_as, caller=caller)
    # Only an admin's leave takes admin away, so only it is counted against the admins.
    async with (
        admins_change(input.org, input.namespace),
        grant_change(input.org, input.namespace, subject),
    ):
        return await _leave(input, subject, audit_as, caller=caller)


async def _leave(
    input: NamespaceLeaveInput, subject: str, audit_as: str | None, *, caller: str
) -> NamespaceLeaveOutput:
    """The leave, under the grant's claim."""
    from server.identity.store import grants as grants_repo

    existing = await grants_repo.find_active_grant(input.org, input.namespace, subject)
    if existing is None:
        return NamespaceLeaveOutput(left=False, namespace=input.namespace)
    if existing.role == "admin":
        await _refuse_last_admin(input, named=caller)

    now = datetime.now(UTC).replace(tzinfo=None)
    await _drop(
        "namespace.leave",
        input,
        {
            "org": input.org,
            "namespace": input.namespace,
            "subject": subject,
            "role": existing.role,
            "granted_at": now,
            "granted_by": existing.granted_by,
            "revoked_at": now,
            "version": time.time_ns(),
        },
        audit_as,
    )
    return NamespaceLeaveOutput(left=True, namespace=input.namespace, left_at=now)


async def _drop(
    op: str,
    input: NamespaceLeaveInput | NamespaceCancelRequestInput,
    row: dict[str, Any],
    audit_as: str | None,
) -> None:
    """Write a leave's or a cancel's `row`. With `audit_as`, the caller's spelling, the row
    (under another spelling, or one of several) gets its own audit row as its write
    lands, even when the insert raises (marked unconfirmed), as each row `grants.revoke`
    takes does: a later row that fails fails the call, and the op's own audit row is
    written only for a call that succeeds."""
    from server.identity.app.grants import audit_stored_row
    from server.identity.store import grants as grants_repo

    landed = False
    try:
        await grants_repo.insert_row(row)
        landed = True
    finally:
        if audit_as is not None:
            await audit_stored_row(
                op,
                input.org,
                input.namespace,
                row["subject"],
                named=audit_as,
                unconfirmed=not landed,
            )


async def handle_namespace_cancel_request(
    input: NamespaceCancelRequestInput,
) -> NamespaceCancelRequestOutput:
    """Clear the caller's requests and keep their base grants: on each row of theirs that
    holds a request, under any of their spellings (`_caller_rows`), each under its own
    claim, since the admins' bell lists a request on any of them. A row under another
    spelling, or one of several, is audited as its write lands (`_drop`). Answers with the
    first request cleared."""
    _refuse_outside_role_map("namespace.cancel_request", input.org, input.namespace)
    caller = _registry.resolve_subject(input.subject)
    out = NamespaceCancelRequestOutput(cancelled=False, namespace=input.namespace)
    asking = [
        subject
        for subject, row in await _caller_rows(input.org, input.namespace, caller)
        if _asked(row)
    ]
    for subject in asking:
        audit_as = caller if subject != caller or len(asking) > 1 else None
        async with grant_change(input.org, input.namespace, subject):
            done = await _cancel_request(input, subject, audit_as)
        if done.cancelled and not out.cancelled:
            out = done
    return out


async def _cancel_request(
    input: NamespaceCancelRequestInput, subject: str, audit_as: str | None
) -> NamespaceCancelRequestOutput:
    """The cancel, under the grant's claim."""

    from server.identity.store import grants as grants_repo

    existing = await grants_repo.find_any_grant(input.org, input.namespace, subject)
    if existing is None:
        return NamespaceCancelRequestOutput(
            cancelled=False,
            namespace=input.namespace,
        )

    pending_role = existing.pending_role
    # No-base-access request: status='pending', role IS the request, no
    # pending_role (see handle_namespace_join's `existing is None and gated`
    # branch). Elevation request: status='active', pending_role carries it.
    no_base_access = existing.status == "pending"
    if not pending_role and not no_base_access:
        return NamespaceCancelRequestOutput(
            cancelled=False,
            namespace=input.namespace,
        )

    now = datetime.now(UTC).replace(tzinfo=None)
    if no_base_access and not pending_role:
        # No underlying base row — cancelling means revoking entirely.
        await _drop(
            "namespace.cancel_request",
            input,
            {
                "org": input.org,
                "namespace": input.namespace,
                "subject": subject,
                "role": existing.role,
                "status": "pending",
                "pending_role": None,
                "pending_since": None,
                "granted_at": now,
                "granted_by": existing.granted_by or subject,
                "revoked_at": now,
                "version": time.time_ns(),
            },
            audit_as,
        )
        return NamespaceCancelRequestOutput(
            cancelled=True,
            namespace=input.namespace,
            cleared_role=existing.role,
            cancelled_at=now,
        )

    # New-shape: clear pending_role, leave base role active.
    await _drop(
        "namespace.cancel_request",
        input,
        {
            "org": input.org,
            "namespace": input.namespace,
            "subject": subject,
            "role": existing.role,
            "status": "active",
            "pending_role": None,
            "pending_since": None,
            "granted_at": now,
            "granted_by": existing.granted_by or subject,
            "revoked_at": None,
            "version": time.time_ns(),
        },
        audit_as,
    )
    return NamespaceCancelRequestOutput(
        cancelled=True,
        namespace=input.namespace,
        cleared_role=pending_role,
        cancelled_at=now,
    )


_MEMBERSHIP_SQL = """
        SELECT
            g.namespace AS namespace,
            g.role AS role,
            ifNull(toString(g.status), 'active') AS status,
            g.pending_role AS pending_role,
            g.pending_since AS pending_since,
            g.granted_at AS joined_at,
            toString(ifNull(n.visibility, 'private')) AS visibility,
            ifNull(n.kind, '') AS kind,
            ifNull(n.title, '') AS title,
            ifNull(n.description, '') AS description,
            if(g.granted_by != g.subject AND
               (v.last_seen_at IS NULL OR v.last_seen_at < g.granted_at),
               1, 0) AS is_new
        FROM (SELECT * FROM loom.namespace_grants FINAL) AS g
        LEFT JOIN (SELECT * FROM loom.namespaces FINAL) AS n
            ON n.org = g.org AND n.namespace = g.namespace
        LEFT JOIN (
            -- a visit under any of the person's spellings clears `is_new`; visits are
            -- written as signed in, so the exact spellings find them and keep the key prune
            SELECT org, namespace, max(last_seen_at) AS last_seen_at
            FROM loom.namespace_visits FINAL
            WHERE org = {org:String} AND subject IN {visitors:Array(String)}
            GROUP BY org, namespace
        ) AS v
            ON v.org = g.org AND v.namespace = g.namespace
        WHERE g.org = {org:String} AND lower(g.subject) IN {subs:Array(String)}
          AND g.revoked_at IS NULL
          AND ifNull(n.active, true) = true
        ORDER BY g.granted_at DESC
        -- A grant on a namespace with no directory row (a repository listed only in
        -- LOOM_CODE_REPOS_JSON) is a member's too: with the default, the join's empty
        -- side reads `active = false` and the row would be dropped.
        SETTINGS join_use_nulls = 1
"""


def _kind(configured: dict[str, str], namespace: str, kind: object) -> str:
    """A namespace's kind: its directory row's, else a configured repository's (`code`,
    from `configured_kinds`), else the one its name's reserved prefix gives (`collection`
    for a `col-` name whose directory row is missing), else `memory`."""
    if kind:
        return str(kind)
    return configured.get(namespace) or collection_kind(namespace) or "memory"


async def _membership_rows(ch: Any, org: str, subjects: list[str]) -> list[dict[str, Any]]:
    """Active grant rows (joined with the directory + visits) for any of
    `subjects` — one person's aliases, or a token's creator's."""
    subs = lowered(subjects)
    with pg_mirrors.reading(pg_mirrors.orgs([org])):
        rows: list[dict[str, Any]] = list(
            await ch.query_all(
                _MEMBERSHIP_SQL,
                params={"org": org, "subs": subs, "visitors": list(dict.fromkeys(subjects))},
            )
        )
    return rows


def _one_per_namespace(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One row per namespace when a person holds grants under more than one
    spelling (`server.auth.aliases`): the first row (newest grant) stands, the
    highest role wins, and the namespace is new only if no spelling has seen it."""
    by_ns: dict[str, dict[str, Any]] = {}
    for r in rows:
        ns = str(r.get("namespace") or "")
        head = by_ns.get(ns)
        if head is None:
            by_ns[ns] = dict(r)
            continue
        if grant_rank(str(r.get("role"))) > grant_rank(str(head.get("role"))):
            head["role"] = r.get("role")
        head["is_new"] = int(bool(head.get("is_new")) and bool(r.get("is_new")))
    return list(by_ns.values())


async def _inherited_rows(ch: Any, org: str, caller: str, skip: set[str]) -> list[dict[str, Any]]:
    """A client token (`sa:` subject minted by `service_accounts.create`) reads every namespace its
    creator holds a live grant on when its row says it inherits (`server/auth/service_accounts`,
    the gate's rule), so `namespace.list_mine` must list those too, or
    the doctor and any client asking "what can I read" would see only the token's own rows.
    Returns the creator's rows for namespaces not in `skip`, minus restricted ones —
    inheritance never reads a restricted namespace. Fails open to [] on any error, noted:
    the list stays what it was."""
    from server.auth.service_accounts import inheriting_creator

    creator = await inheriting_creator(org, caller, ch=ch)
    if creator is None:
        return []
    try:
        from server.auth.aliases import subject_aliases
        from server.identity.app.namespace_classification import restricted_set

        subjects = await subject_aliases(org, creator, ch=ch)
        rows = await _membership_rows(ch, org, subjects)
        try:
            restricted = await restricted_set(org)
        except Exception as e:  # noqa: BLE001 — unknown restrictions: list nothing inherited
            # Inheritance never reads a restricted namespace. Without the restricted set we
            # cannot tell which those are, so none are listed; the caller's own rows are
            # unaffected.
            logging.getLogger(__name__).warning(
                "namespace.list_mine: restricted set unreadable (%s); no inherited rows", e
            )
            degradations.partial("namespace.list_mine", "inherited_rows_unread", e)
            return []
        out: list[dict[str, Any]] = []
        for r in rows:
            ns = str(r.get("namespace") or "")
            if not ns or ns in skip or (r.get("status") or "active") != "active":
                continue
            # Restricted by the directory, or by its own entry in the repository config.
            if ns in restricted or config_classification(org, ns) == RESTRICTED:
                continue
            skip.add(ns)
            out.append(r)
        return out
    except Exception as e:  # noqa: BLE001 — inherited rows are extra; list_mine keeps its own rows
        degradations.partial("namespace.list_mine", "inherited_rows_unread", e)
        return []


async def handle_namespace_list_mine(
    input: NamespaceListMineInput,
) -> NamespaceListMineOutput:
    """List namespaces the caller is a member of in `org`.

    Union of the JWT's `namespaces` claim and the caller's active rows in
    `loom.namespace_grants` — under the caller's subject or any spelling the
    directory ties to it (`server.auth.aliases`: a person's login handle and
    verified email are one principal, as the read gate counts them). Also auto-claims
    `personal-<sub>` if it doesn't yet exist — the dashboard calls this on
    load, so the personal namespace lazily-creates on first visit.
    """
    from server.auth.aliases import subject_aliases
    from server.code.domain.index.repos import derived_once
    from server.identity.app.namespace_kinds import configured_kinds

    ch = get_client()
    caller = _registry.resolve_subject(input.subject)

    # The personal namespace is provisioned by the transports' admission
    # gate (server.transport.gates.authorize →
    # server.auth.personal_namespace.ensure_personal_namespace_cached), so
    # this handler stays read-only.
    # Union of grant rows + JWT namespaces. LEFT JOIN namespace_visits
    # for the `is_new` flag — true when the caller hasn't visited since
    # the grant was made. A grant written under the person's verified email
    # before their first sign-in (an operator's, an invitation's, a sync's) is
    # theirs as much as one under the login handle: the gate reads both,
    # so this list names both — else the dashboard would refuse a namespace
    # the server serves.
    subjects = await subject_aliases(input.org, caller, ch=ch)
    grant_rows = _one_per_namespace(await _membership_rows(ch, input.org, subjects))
    # the configured kinds, and each grant a token inherits when `_inherited_rows` asks
    # whether its entry is restricted
    with derived_once():
        configured = configured_kinds(input.org)
        seen = {r["namespace"] for r in grant_rows}
        # Only resolve admins for rows with a pending_role.
        needs_admins = {r["namespace"] for r in grant_rows if r.get("pending_role")}
        admins_by_ns: dict[str, list[str]] = {}
        for ns in needs_admins:
            admins_by_ns[ns] = await _list_namespace_admins(ch, input.org, ns)

        out_rows: list[_MineEntry] = [
            _MineEntry(
                namespace=r["namespace"],
                role=r["role"],
                status=(r.get("status") or "active"),
                pending_role=r.get("pending_role") or None,
                pending_since=r.get("pending_since"),
                pending_admins=admins_by_ns.get(r["namespace"], []),
                visibility=r.get("visibility") or "private",
                kind=_kind(configured, r["namespace"], r.get("kind")),
                title=r.get("title") or "",
                description=r.get("description") or "",
                joined_at=r["joined_at"],
                is_new=bool(r.get("is_new")),
            )
            for r in grant_rows
        ]

        from server.auth.authz import live_claims
        from server.auth.context import current_auth, named_claims

        auth = current_auth()
        if auth is not None:
            # A soft-deleted namespace a sign-in names for its take-back is no membership,
            # as its grant row is none: the picker never offers it.
            skip = seen | await namespace_kinds.deleted(input.org)
            jwt_only = await live_claims(
                auth, input.org, [ns for ns in named_claims(auth, input.org) if ns not in skip]
            )
            # Claim-only namespaces have no grant row to JOIN through, so look up
            # kind/visibility directly — otherwise a code namespace named in a
            # token's claim would masquerade as a memory namespace and the header
            # picker would happily default to it.
            meta = await _namespace_meta(ch, input.org, jwt_only) if jwt_only else {}
            held = await _held_roles(auth, input.org, jwt_only)
            for ns in jwt_only:
                m = meta.get(ns) or {}
                out_rows.append(
                    _MineEntry(
                        namespace=ns,
                        role="jwt",
                        token_role=held.get(ns),
                        visibility=m.get("visibility") or "private",  # type: ignore[arg-type]
                        kind=_kind(configured, ns, m.get("kind")),
                        title=m.get("title") or "",
                        description=m.get("description") or "",
                    )
                )

        # What a client token reads through its creator.
        seen_all = seen | {r.namespace for r in out_rows}
        for r in await _inherited_rows(ch, input.org, caller, seen_all):
            out_rows.append(
                _MineEntry(
                    namespace=r["namespace"],
                    role=r["role"],
                    status="active",
                    visibility=r.get("visibility") or "private",
                    kind=_kind(configured, r["namespace"], r.get("kind")),
                    title=r.get("title") or "",
                    description=r.get("description") or "",
                    joined_at=r.get("joined_at"),
                    is_new=False,
                    inherited=True,
                )
            )

        # Inside the block: `taken_up` asks each inherited namespace's repository entry.
        await _say_in_sessions(ch, input.org, out_rows)
        if input.include_review_counts:
            await _say_review_counts(input.org, out_rows)
        return NamespaceListMineOutput(rows=out_rows)


async def _held_roles(auth: Any, org: str, namespaces: list[str]) -> dict[str, str]:
    """For each of `namespaces` the gate admits the token at, the highest of admin, writer
    and viewer it admits; a namespace it admits at none (a restricted one, a collection no
    grant reaches) is left out. {} when the gate could not answer, noted: the list answers
    without."""
    from server.auth.authz import CachedGate
    from server.auth.directory import repositories_read_once

    gate = CachedGate(auth, org)
    held: dict[str, str] = {}
    try:
        # one registry read answers a platform admin's checks of the rows no grant covers
        with repositories_read_once(namespaces):
            for ns in namespaces:
                for role in (Role.ADMIN, Role.WRITER, Role.VIEWER):
                    if await gate.admits(ns, role):
                        held[ns] = role.name.lower()
                        break
    except Exception as e:  # noqa: BLE001 — the list answers without the token roles
        logging.getLogger(__name__).warning(
            "namespace.list_mine: token roles unread (%s); none served", e
        )
        degradations.partial("namespace.list_mine", "token_roles_unread", e)
        return {}
    return held


async def _say_review_counts(org: str, rows: list[_MineEntry]) -> None:
    """Sets `open_document_drafts` and `open_marks` on each active row whose namespace the
    gate admits the caller to at writer, the role that publishes a draft: one grouped read
    of each count. A viewer row is asked too: a writer grant on an ancestor collection or
    a group's grant may reach it. Every other row keeps None, as each row does when a read
    fails, noted."""
    from server.auth.authz import CachedGate
    from server.auth.context import current_auth
    from server.auth.directory import repositories_read_once
    from server.knowledge.app import drafts

    note_budget_shape("review_counts")
    active = [r for r in rows if r.status == "active"]
    try:
        auth = current_auth()
        if auth is None:  # no sign-in: the grant rows' roles decide
            publishing = [r for r in active if r.role in ("writer", "admin")]
        else:
            gate = CachedGate(auth, org)
            # one registry read answers a platform admin's checks of the rows no grant covers
            with repositories_read_once([r.namespace for r in active]):
                publishing = [r for r in active if await gate.admits(r.namespace, Role.WRITER)]
        counts = await drafts.review_counts(org, [r.namespace for r in publishing])
    except Exception as e:  # noqa: BLE001 — the list answers without the counts
        logging.getLogger(__name__).warning(
            "namespace.list_mine: review counts unread (%s); none served", e
        )
        degradations.partial("namespace.list_mine", "review_counts_unread", e)
        return
    for r in publishing:
        r.open_document_drafts, r.open_marks = counts[r.namespace]


async def _say_in_sessions(ch: Any, org: str, rows: list[_MineEntry]) -> None:
    """Sets `in_sessions` on each row held by an active grant whose take-up something
    reads, from one `taken_up` read over all of them: a memory row by the read the
    context pack makes, so the label and the pack agree; a collection or personal row,
    where the knowledge fan-out reads its kind, by the read of the file hook's documents
    (visits counted). Every other row keeps None, as each row does when the read fails,
    noted: a state that was not read is never answered as taken up."""
    documents = [r for r in rows if r.status == "active" and hook_reads_kind(r.kind)]
    judged = [r for r in rows if r.status == "active" and r.kind == "memory"] + documents
    if not judged:
        return
    try:
        taken = set(
            await taken_up(
                org,
                [r.namespace for r in judged],
                ch=ch,
                visited=[r.namespace for r in documents],
            )
        )
    except Exception as e:  # noqa: BLE001 — the list answers without the label
        logging.getLogger(__name__).warning(
            "namespace.list_mine: take-up state unread (%s); no in_sessions", e
        )
        degradations.partial("namespace.list_mine", "in_sessions_unread", e)
        return
    for r in judged:
        r.in_sessions = r.namespace in taken


def hook_reads_kind(kind: str) -> bool:
    """Whether the take-up of a namespace of `kind` decides which documents the file hook
    offers: a collection or personal kind the knowledge fan-out reads
    (`knowledge_search_fanout_kinds`, empty for every kind)."""
    from server.settings import settings

    if kind not in ("collection", "personal"):
        return False
    kinds = namespace_kinds.fanout_kinds(str(settings.knowledge_search_fanout_kinds))
    return not kinds or kind in kinds


@dataclass(frozen=True)
class _Grants:
    """What `taken_up` reads of one subject's grants."""

    subjects: tuple[str, ...]  # the subject's spellings (`subject_aliases`)
    live: frozenset[str]  # namespaces with a live grant under any spelling
    acknowledged: frozenset[str]  # of those, the ones `namespace.list_mine` does not flag new


async def _grant_state(ch: Any, org: str, subject: str) -> _Grants:
    """The namespaces `subject` holds a live grant on, under any spelling, and those of
    them `namespace.list_mine` does not flag new: a grant its subject made, or one opened
    since. A pending request is no live grant."""
    from server.auth.aliases import subject_aliases

    subjects = tuple(await subject_aliases(org, subject, ch=ch))
    rows = await _membership_rows(ch, org, list(subjects))
    live = frozenset(r["namespace"] for r in rows if (r.get("status") or "active") == "active")
    seen = frozenset(r["namespace"] for r in _one_per_namespace(rows) if not r.get("is_new"))
    return _Grants(subjects, live, seen & live)


def _taker() -> str:
    """The subject whose acts take a namespace up: the token's, and with sign-in off the
    single user."""
    from server.auth.context import current_auth
    from server.auth.default_namespace import auth_off_subject

    auth = current_auth()
    return auth.subject if auth is not None else auth_off_subject()


async def taken_up(
    org: str,
    namespaces: Sequence[str],
    *,
    ch: Any | None = None,
    own: Awaitable[_Grants] | None = None,
    visited: Collection[str] = (),
) -> list[str]:
    """The namespaces of `namespaces`, in order, that the caller took up. A grant is its
    sender's act, so a namespace counts only when it is the caller's own personal
    collection (which takes no grant) or after an act of the caller: the token names it
    (a `*` does not), a live grant of the caller is not flagged new, a client token
    inherits one its creator took up that is not restricted, or, for a namespace of
    `visited` the caller holds no live grant on, the caller visited it
    (`namespace.mark_seen`): the act that takes up a collection reached through an
    ancestor's, a group's or the org's grant. With sign-in off the caller is the single
    user. A failed grant, visit or classification read raises; a failed alias or creator
    lookup takes up less, never more. `own` is the read of the caller's grants
    (`_grant_state`) when the caller of this function sent it."""
    from server.auth.authz import names_namespace
    from server.auth.context import current_auth
    from server.auth.service_accounts import inheriting_creator
    from server.identity.app.namespace_classification import restricted_set
    from server.identity.store import namespace_visits

    auth = current_auth()
    taken = {
        ns
        for ns in namespaces
        if auth is not None and (names_namespace(auth, org, ns) or owns_personal(auth, org, ns))
    }
    subject = _taker()
    unnamed = set(namespaces) - taken
    if not unnamed or not subject:
        return [ns for ns in namespaces if ns in taken]
    ch = ch or get_client()
    grants = await (own if own is not None else _grant_state(ch, org, subject))
    taken |= grants.acknowledged
    creator = await inheriting_creator(org, subject, ch=ch)
    if creator is not None:
        inherited = (unnamed - taken) & (await _grant_state(ch, org, creator)).acknowledged
        # Inheritance never reads a restricted namespace: the directory's, or a repository entry's.
        restricted = await restricted_set(org) if inherited else frozenset()
        taken |= {
            ns
            for ns in inherited
            if ns not in restricted and config_classification(org, ns) != RESTRICTED
        }
    left = unnamed.intersection(visited) - taken - grants.live
    if left:
        taken |= await namespace_visits.visited(org, grants.subjects, left, ch=ch)
    return [ns for ns in namespaces if ns in taken]


async def taken_up_memory_namespaces(org: str, home: str) -> list[str]:
    """The memory namespaces besides `home` that the caller took up, in fan-out order:
    the fan-out's own gates decide what is readable, and `taken_up` only narrows it. The
    caller's grants are read beside the fan-out, as neither read needs the other's
    answer: the list answers after the slower of the two, not after both in turn."""
    from server.auth.fanout import namespaces_to_search

    subject = _taker()
    own = asyncio.ensure_future(_grant_state(get_client(), org, subject)) if subject else None
    try:
        split = await namespaces_to_search(org, home, "all_mine", kinds="memory")
        others = [ns for ns in split.read if ns != home]
        return await taken_up(org, others, own=own) if others else []
    finally:
        # A fan-out that failed or named no other namespace leaves the read unused.
        if own is not None:
            own.cancel()
            await asyncio.gather(own, return_exceptions=True)


async def taken_up_document_namespaces(org: str, home: str) -> list[str]:
    """The namespaces and collections besides `home` whose documents the caller's coding
    sessions are offered: the readable ones of the knowledge fan-out's kinds
    (`knowledge_search_fanout_kinds`), in fan-out order, that the caller took up, visits
    counted. The caller's grants are read beside the fan-out, as
    `taken_up_memory_namespaces` reads them."""
    from server.auth.fanout import resolve_fanout
    from server.settings import settings

    subject = _taker()
    own = asyncio.ensure_future(_grant_state(get_client(), org, subject)) if subject else None
    try:
        kinds = str(settings.knowledge_search_fanout_kinds)
        # every namespace of the fan-out, in its order: no cut, so no visibility read
        fan = await resolve_fanout(org, sys.maxsize, kinds)
        others = [ns for ns in fan.namespaces if ns != home]
        return await taken_up(org, others, own=own, visited=others) if others else []
    finally:
        if own is not None:
            own.cancel()
            await asyncio.gather(own, return_exceptions=True)


async def _namespace_meta(ch: Any, org: str, namespaces: list[str]) -> dict[str, dict[str, str]]:
    """kind/visibility/title/description for a handful of namespaces; {} on error, noted
    (fail-open to the private defaults and the name's kind — never sink list_mine)."""
    try:
        with pg_mirrors.reading(pg_mirrors.orgs([org])):
            rows = await ch.query_all(
                """
                SELECT namespace, kind, toString(visibility) AS visibility, title, description
                FROM loom.namespaces FINAL
                WHERE org = {org:String} AND namespace IN {ns:Array(String)}
                """,
                params={"org": org, "ns": namespaces},
            )
    except Exception as e:  # noqa: BLE001 — rows list without metadata
        degradations.partial("namespace.list_mine", "metadata_defaulted", e)
        return {}
    return {
        str(r["namespace"]): {
            "kind": str(r.get("kind") or ""),
            "visibility": str(r.get("visibility") or "private"),
            "title": str(r.get("title") or ""),
            "description": str(r.get("description") or ""),
        }
        for r in rows
    }


async def handle_namespace_mark_seen(
    input: NamespaceMarkSeenInput,
) -> NamespaceMarkSeenOutput:
    """Record that the caller has visited `namespace`. Clears the
    `is_new` indicator on subsequent list_mine calls."""
    _refuse_outside_role_map("namespace.mark_seen", input.org, input.namespace)
    ch = get_client()
    caller = _registry.resolve_subject(input.subject)
    now = datetime.now(UTC).replace(tzinfo=None)
    # Committed, not batched: the table is partitioned by org, so a shared flush still
    # makes a part per org, and a flush that spans more than 100 orgs fails for every
    # insert in it.
    await ch.insert(
        "loom.namespace_visits",
        [
            {
                "org": input.org,
                "namespace": input.namespace,
                "subject": caller,
                "last_seen_at": now,
                "version": time.time_ns(),
            }
        ],
    )
    return NamespaceMarkSeenOutput(namespace=input.namespace, seen_at=now)
