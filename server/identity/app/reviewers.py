"""Who may accept proposed content: a person who administers the namespace, acts under
their own name and wrote none of what they review.

`reviewer_subjects` refuses with a typed reason and the calling op words its own
answer, so the rule names no kind of content.

Independence follows the namespace's review rule. Where the rule is off, the default, a
person's own call (`Reviewer.own_call`: their own token over the HTTP op transport, never
an agent's tool connection or a token made for one) may also decide what they wrote
(`reviews_own`), as their own write there is served without review. Where the rule is
`independent`, nobody decides their own content. A skill publish and a proposal accept
ask it; the calling op records such a decision as the author's own.

On a single-user server only this machine reaches, the one user decides from the HTTP
op transport (`server.auth.single_user.single_user_person`). There is no second person,
so independence cannot hold: `Reviewer.single_user` waives it and every other check of
the calling op stays."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from server.auth import aliases, context
from server.auth.authz import CachedGate
from server.auth.single_user import single_user_person
from server.core.ch import sequential_reads
from server.memory.app import review_routes
from server.memory.app.provenance import deciding_actor
from server.memory.domain import trust
from server.observability import invocation
from server.operations.base import Role

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo

# Why a caller may not review, in the order the rule tests: no principal or subject, a
# service account, an actor that is not the token's own, no admin role on the namespace.
Reason = Literal["signed_out", "service_account", "actor", "role"]


class NotAReviewer(Exception):
    """The caller may not review: `reason` is the first test of the rule it fails."""

    def __init__(self, reason: Reason) -> None:
        super().__init__(reason)
        self.reason = reason


def person() -> AuthInfo | None:
    """The request's principal when it is signed in under a subject and is not a
    service account."""
    auth = context.current_auth()
    if auth is None or not auth.subject or auth.is_service_account:
        return None
    return auth


def own_token(auth: AuthInfo) -> bool:
    """Whether a person's token is their own: it acts for nobody else, was made from no
    other token (no `creator`, `parents`, impersonation, agent, end user or personal-agent
    claim) and is no third-party client's sign-in (a `session_id` that is not
    `first_party`)."""
    made_for_another = (
        auth.creator
        or auth.parents
        or auth.impersonated_by
        or auth.agent_principal
        or auth.read_user_id
        or auth.reads_as_creator
    )
    return not made_for_another and (not auth.session_id or auth.first_party)


def own_call() -> bool:
    """Whether the request is a person's own call: a person (`person`) with a token of
    their own (`own_token`), calling over the HTTP op transport
    (`invocation.call_transport`): the dashboard, the CLI or an SDK, never an agent's
    tool connection."""
    auth = person()
    return auth is not None and invocation.call_transport() == "http" and own_token(auth)


def independent(reviewers: set[str], authors: Iterable[str]) -> bool:
    """Whether the reviewer whose subjects are `reviewers` (`reviewer_subjects`) is none
    of `authors`, compared case-folded. Never for an empty `authors`: a caller that
    cannot say who wrote the content cannot show its reviewer is someone else.

    A blank author names no principal (`trust.subject_of` gives `''` for a pipeline's
    actor) and is never the reviewer, so a caller for which blank means an unknown
    author drops it or refuses first, as `memory.proposal_decide` does with
    `trust.is_valid_actor`."""
    folded = {author.casefold() for author in authors}
    return bool(folded) and folded.isdisjoint(reviewers)


@dataclass(frozen=True)
class Reviewer:
    """Who reviews. `subjects`: the case-folded subject and aliases. `single_user`: the
    one user of a single-user server only this machine reaches, who has no second
    person to be independent of. `own_call`: the reviewer decides on their own call
    (`own_call`), so may decide what they wrote where the review rule is off
    (`reviews_own`)."""

    subjects: frozenset[str]
    single_user: bool = False
    own_call: bool = False

    def independent_of(self, authors: Iterable[str]) -> bool:
        """`independent` of `authors`; always for the single user. The one place the
        single user's waiver is decided: a caller passes no `authors` for content whose
        author it cannot name (a proposal without a valid actor, a report that cannot be
        read), which only the waiver passes."""
        return self.single_user or independent(set(self.subjects), authors)


async def reviewer_subjects(org: str, namespace: str, actor: str) -> Reviewer:
    """The caller, who must be a person administering `namespace`. `actor`, the name the
    decision is recorded under, must be the caller's own (`deciding_actor`). Raises
    `NotAReviewer` with the first test failed, in the order of `Reason`.

    The single user (`single_user_person`) administers every namespace of its server,
    as sign-in off admits every call; it is the reviewer with no grant read.

    The aliases are read with sequential consistency and a failed read raises: an alias
    missing from the set would make its author look independent."""
    auth = person()
    if auth is None:
        if you := single_user_person():
            if actor != trust.actor_for(you, is_service_account=False):
                raise NotAReviewer("actor")
            return Reviewer(frozenset({you.casefold()}), single_user=True)
        # A principal with a subject that is no person is a service account.
        principal = context.current_auth()
        signed_in = principal is not None and bool(principal.subject)
        raise NotAReviewer("service_account" if signed_in else "signed_out")
    if actor != deciding_actor():
        raise NotAReviewer("actor")
    if not await CachedGate(auth, org).admits(namespace, Role.ADMIN):
        raise NotAReviewer("role")
    with sequential_reads():
        tied = await aliases.read_aliases(org, auth.subject, None)
    subjects = frozenset(subject.casefold() for subject in [auth.subject, *tied])
    return Reviewer(subjects, own_call=own_call())


async def reviews_own(reviewer: Reviewer, org: str, namespace: str) -> bool:
    """Whether `reviewer` may decide content they wrote: on their own call
    (`Reviewer.own_call`) in a namespace whose review rule is off. Nothing is read
    for any other call. The rule is read from a replica that has every change of it,
    never from a cache; a read that fails refuses with 503 (`review_routes.rule_on`)."""
    return reviewer.own_call and not await review_routes.rule_on(org, namespace)
