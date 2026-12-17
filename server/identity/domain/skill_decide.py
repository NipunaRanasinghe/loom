"""What a `skill.decide` writes, read from the fold of the skill's rows.

A decision is one row: a `publish` or a `reject` of a revision, or an `archive` of the
skill. `planned` is the transition table: the row a decision writes, None when the skill
is already in the state asked (nothing is written), `Missing` for a skill or a revision
that does not exist and `Conflict` for a decision the state of the skill refuses. Every
answer reads the fold (`skill_state.fold`), never a row by a rule of its own. Pure, no
I/O.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Literal

from server.identity.domain.skill_state import (
    ARCHIVE,
    ARCHIVED,
    DRAFT,
    FORKED_FROM,
    PUBLISH,
    PUBLISHED,
    REJECT,
    REJECTED,
    WITHDRAWN,
    Revision,
    SkillState,
)

Decision = Literal["publish", "reject", "archive"]

# The states of the latest revision a publish may leave.
_PUBLISHABLE = (DRAFT, REJECTED, WITHDRAWN)
# The keys of a row's `origin` this build knows. A step that stores another key adds it
# here with the check a publish makes of it, in the same change. A publish makes no
# check of `forked_from`: it records the skill a fork copied, and
# `skill_state.lineage_of` is its one reader. Of `evidence` it checks that every row
# named still exists.
EVIDENCE = "evidence"
ORIGIN_KEYS = frozenset({"source", FORKED_FROM, EVIDENCE})

# One row a revision was built from: its kind, its namespace and its id.
Entry = tuple[str, str, str]

# Why a draft may have nobody to publish it (`no_publisher`).
SIGN_IN_OFF = "sign_in_off"
NO_OTHER_ADMIN = "no_other_admin"


class Missing(Exception):
    """The skill, or the revision the decision names, does not exist: never saved, or
    void."""


class Conflict(Exception):
    """The state of the skill refuses the decision. `message` names what to do. Only
    this module raises it, so the message holds revision numbers and states of the
    fold and no text of another exception."""

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(message)


@dataclass(frozen=True)
class Planned:
    """The row a decision writes: its act, the revision and the hash it names, and that
    revision as the fold holds it (None when its `save` row is not in the table, which
    only an `archive` can name)."""

    seq: int
    act: str
    revision: int
    content_sha256: str
    target: Revision | None


def target_of(state: SkillState, decision: str, revision: int) -> Revision | None:
    """The revision a decision is about: the one `revision` names, or for an archive the
    served one. `Missing` for a skill with no revision and a number that names none."""
    if not state.latest_revision:
        raise Missing
    if decision == ARCHIVE:
        return state.revisions.get(state.served.revision) if state.served else None
    target = state.revisions.get(revision)
    if target is None:
        raise Missing
    return target


def _archive(state: SkillState, target: Revision | None) -> Planned | None:
    served = state.served
    if served is not None:
        return Planned(state.next_seq, ARCHIVE, served.revision, served.content_sha256, target)
    if state.state == ARCHIVED:
        return None
    raise Conflict(
        "no revision of this skill was ever served, so there is nothing to archive; "
        "`skill.delete` removes a draft or the whole skill"
    )


def planned(state: SkillState, decision: str, revision: int) -> Planned | None:
    """The row `decision` writes on a skill in `state`; None when it changes nothing."""
    target = target_of(state, decision, revision)
    # `target_of` answers no revision only for an archive.
    if decision == ARCHIVE or target is None:
        return _archive(state, target)
    if decision == PUBLISH:
        if revision != state.latest_revision:
            raise Conflict(
                f"revision {revision} is not the latest revision of this skill, which is "
                f"{state.latest_revision}; read that revision and publish it"
            )
        if target.state == PUBLISHED:
            return None
        if target.state not in _PUBLISHABLE:
            raise Conflict(f"revision {revision} is {target.state} and is not published again")
        return Planned(state.next_seq, PUBLISH, revision, target.content_sha256, target)
    if target.state == REJECTED:
        return None
    if revision != state.open_draft:
        raise Conflict(
            f"revision {revision} is not the open draft of this skill, and only the open "
            "draft is rejected; to stop the skill being served, archive it"
        )
    return Planned(state.next_seq, REJECT, revision, target.content_sha256, target)


def unknown_origin_keys(origin: str) -> list[str]:
    """The keys of a row's `origin` this build does not know, sorted. A later build
    stores a key with a check a publish must make; a build without the check does not
    publish past it."""
    stored = json.loads(origin or "{}")
    return sorted(key for key in stored if key not in ORIGIN_KEYS)


def evidence_of(origin: str) -> list[Entry]:
    """The rows a revision names as its evidence, in the order stored; empty for a row
    without the key."""
    stored = json.loads(origin or "{}").get(EVIDENCE) or []
    return [(str(e["kind"]), str(e["namespace"]), str(e["id"])) for e in stored]


def names_other_evidence(state: SkillState, entries: Iterable[Entry]) -> bool:
    """Whether a save of the latest revision's files with `entries` is a new revision:
    that revision can still be published, and it names other rows. The order of the
    entries decides nothing."""
    latest = state.revisions.get(state.latest_revision)
    return (
        latest is not None
        and latest.state in _PUBLISHABLE
        and set(evidence_of(str(latest.row["origin"]))) != set(entries)
    )


def no_publisher(sign_in_required: bool, other_admin_grants: int) -> str:
    """Why a draft may have nobody to publish it; empty when someone may. A publish
    needs a person: without sign-in no caller is one. With it, it needs an
    administrator: `other_admin_grants` counts the live admin grants of the namespace
    that name someone who may publish it other than the caller. The code is a hint
    read from grants: `planned` and the reviewer rule alone decide a publish."""
    if not sign_in_required:
        return SIGN_IN_OFF
    return "" if other_admin_grants else NO_OTHER_ADMIN


# Where a person publishes: `skill.decide` is no tool of an agent's connection.
_WHERE = "from the dashboard, the CLI or an SDK; an agent's tool connection does not publish"


def _either(names: Sequence[str], more: bool, namespace: str) -> str:
    """`a`, `a or b`, `a, b or c`, or with `more` `a, b, c or another administrator of
    <namespace>`."""
    listed = [*names, f"another administrator of {namespace}"] if more else list(names)
    if len(listed) == 1:
        return listed[0]
    return f"{', '.join(listed[:-1])} or {listed[-1]}"


def draft_next(
    namespace: str,
    *,
    code: str,
    self_publish: bool,
    publishers: Sequence[str],
    more: bool,
    agent: bool = False,
) -> str:
    """What happens to a draft a call stored, in two sentences: it is not served, and who
    may publish it, from the hint (`no_publisher`, `self_publish`, `publishers`). Over an
    agent's tool connection (`agent`) a self-publish is left to the person, as the
    server cannot tell their CLI or SDK call from one an agent sends with their token."""
    saved = "The draft is not served until it is published."
    if code == SIGN_IN_OFF:
        return (
            "The draft is not served, and nobody can publish it: the server runs without "
            "sign-in, so no caller is a person."
        )
    if self_publish and agent:
        return (
            f"{saved} The person whose token saved it may publish it themselves, from the "
            "dashboard, the CLI or an SDK, after reading it: tell them, and do not publish "
            "it for them."
        )
    if self_publish:
        return f"{saved} You may publish it yourself {_WHERE}."
    if publishers:
        return f"{saved} {_either(publishers, more, namespace)} can publish it {_WHERE}."
    if code == NO_OTHER_ADMIN:
        return (
            f"{saved} No other administrator of {namespace} holds a grant, so it may have "
            "nobody to publish it: grant the admin role to a second person. An org "
            "administrator, or a token that carries the admin role, can publish it now."
        )
    return f"{saved} An administrator of {namespace} publishes it {_WHERE}."


def matching(reviewers: set[str], contributors: Iterable[str]) -> list[str]:
    """The contributors that are the reviewer, as stored, compared case-folded."""
    return [name for name in contributors if name.casefold() in reviewers]
