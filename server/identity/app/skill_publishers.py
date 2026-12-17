"""Who may publish a draft, as far as the server can see: the hint a save, a fork and a
read of a draft answer (`no_publisher`, `self_publish`, `publishers`, `next`).

A publish needs a person who administers the namespace: one who saved no part of the
draft, or, where the namespace's review rule is off, the caller themselves on their own
call (`server.identity.app.reviewers.reviews_own`). `publishing_of` reads the rule, the
caller's role and at most a few live admin grants. It is a hint computed on each answer:
it decides no publish, and a read that fails leaves the answer without what it would
have said.

What the grants cannot show: an org administrator and a token that carries the admin
role publish without a grant, so `no_publisher` can be answered while someone may
publish; it is not when that someone is the caller. A grant to a group or to a service
account counts as an administrator, although it may name no person. The rule is read
as a decision reads it (`review_routes.rule_on`); the grants are read without sequential
consistency, so the hint may trail a grant another replica wrote."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import NamedTuple

from server.auth.authz import CachedGate
from server.auth.single_user import reachable_only_locally, single_user_person
from server.identity.app import reviewers
from server.identity.domain.skill_decide import no_publisher
from server.identity.store import grants as grants_repo
from server.memory.app import review_routes
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)

# How many admin grant subjects `publishers` names; the grants are read one row past it.
PUBLISHERS_NAMED = 3


class Publishing(NamedTuple):
    """`no_publisher`: why the draft may have nobody to publish it (`no_publisher`), ''
    when someone may. `self_publish`: the caller may publish it themselves although they
    contributed to it. `publishers`: admin grant subjects other than the caller who may
    publish it, at most `PUBLISHERS_NAMED`; `more`: the grants name more; `read`: the
    grants were read, so an empty `publishers` names nobody."""

    no_publisher: str = ""
    self_publish: bool = False
    publishers: tuple[str, ...] = ()
    more: bool = False
    read: bool = False


async def _caller(org: str, namespace: str) -> tuple[str, bool, bool]:
    """The caller's subject ('' for no person), whether they are a person who
    administers the namespace, and whether their token is their own
    (`reviewers.own_token`)."""
    auth = reviewers.person()
    if auth is None:
        return "", False, False
    admin = await CachedGate(auth, org).admits(namespace, Role.ADMIN)
    return auth.subject, admin, reviewers.own_token(auth)


async def _rule_on(org: str, namespace: str) -> bool:
    """The namespace's review rule; on when it cannot be read, which names the fewest
    publishers."""
    try:
        return await review_routes.rule_on(org, namespace)
    except Exception as e:  # noqa: BLE001 — a hint must not fail a read or a save that is already written
        log.warning("skill: the review rule of %s/%s was not read: %r", org, namespace, e)
        return True


async def publishing_of(org: str, namespace: str, contributors: Sequence[str]) -> Publishing:
    """Who may publish a draft of `namespace` that `contributors` saved, for the caller.

    Without sign-in no grant is read: the one user of a server only this machine reaches
    publishes its own drafts (from the dashboard, the CLI or an SDK, without a token:
    `reviewers.Reviewer.single_user`), and on any other server no caller is a person.
    With it, the caller publishes it themselves where the rule is off and they are a person who
    administers the namespace with a token of their own; they publish it as a reviewer
    where they administer it as a person and saved none of it (their subject alone is
    compared: no alias is read). The grants named are those of others than the
    contributors where the rule is on, and of others than the caller where it is off."""
    if not settings.auth_actually_required():
        single_user = settings.effective_identity_provider() == "single-user"
        if single_user and reachable_only_locally():
            return Publishing(self_publish=bool(single_user_person()), read=True)
        return Publishing(no_publisher(False, 0), read=True)
    try:
        subject, admin, own = await _caller(org, namespace)
    except Exception as e:  # noqa: BLE001 — a hint must not fail a read or a save that is already written
        log.warning("skill: the role of the caller on %s/%s was not read: %r", org, namespace, e)
        subject, admin, own = "", False, False
    rule_on = await _rule_on(org, namespace)
    self_publish = admin and own and not rule_on
    reviews = admin and reviewers.independent({subject.casefold()}, contributors)
    excluding = list(contributors) if rule_on else [subject] if subject else []
    try:
        named = await grants_repo.active_admin_subjects(
            org, namespace, excluding=excluding, limit=PUBLISHERS_NAMED + 1
        )
    except Exception as e:  # noqa: BLE001 — a hint must not fail a read or a save that is already written
        log.warning("skill: the admin grants of %s/%s were not read: %r", org, namespace, e)
        return Publishing(self_publish=self_publish)
    waits = "" if self_publish or reviews else no_publisher(True, len(named))
    return Publishing(
        waits,
        self_publish,
        tuple(named[:PUBLISHERS_NAMED]),
        len(named) > PUBLISHERS_NAMED,
        read=True,
    )
