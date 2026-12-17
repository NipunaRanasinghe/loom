"""`skill.decide`: an administrator publishes or rejects a revision of a namespace's
skill, or archives the skill.

A decision is one row in `loom.skills`: a `publish` or a `reject` of a revision, or an
`archive`. Under the claim every write of the namespace's skills holds
(`skill_save.lease_name`), in this order:

1. The rows of the name are folded (`skill_state.fold`).
2. The transition table (`skill_decide.planned`) names the row, refuses, or finds the
   skill already in the state asked, which writes nothing.
3. A publish passes the publish rule (`_publish_rule`): the caller is a person who
   administers the namespace and saved no part of the revision, the hash they approved
   is the revision's, and the revision's `origin` holds no key this build cannot check.
   Where the namespace's review rule is off, a contributor publishes on their own call
   too (`reviewers.reviews_own`), and the audit row says `self_published`. On a
   single-user server only this machine reaches, the one user publishes from the HTTP
   op transport (`reviewers.Reviewer.single_user`): no second person exists, so the
   part about saving none of it is waived and the audit row says `single_user`.
4. A publish that would write reads the rows its revision names as evidence
   (`_evidence_rule`), with the server's own reach: one that is gone refuses the
   publish, and a read that fails refuses it too.
5. The audit row is written and waited for. A decision without its record does not
   happen: when the row cannot be written the op refuses and nothing has changed.
6. One insert writes the row.

Rejecting and archiving need the op's role alone: stopping a skill is the safe
direction, so a service account may. With sign-in off on any other server no caller is
a person, and nothing is published.

A `dry_run` takes no claim and writes nothing: it reads the rows with sequential
consistency, passes steps 2 to 4 and answers what the decision would leave, or the
refusal the decision would get.

The audit row records names, numbers and hashes (`_audit_subject`): the audit log
outlives an erasure, so the note reaches it as its hash and length.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any

from server.core import leases
from server.core.ch import own_write_reads, sequential_reads
from server.core.datetimes import naive_utc_now_seconds
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_skills import (
    SkillDecideInput,
    SkillDecideOutput,
    SkillOperation,
)
from server.identity.app import skill_evidence
from server.identity.app.reviewers import NotAReviewer, Reviewer, reviewer_subjects, reviews_own
from server.identity.app.skill_save import lease_name, refuse_label
from server.identity.app.skills import stored_operations
from server.identity.domain import skill_decide
from server.identity.domain.skill_drafts import NOTE_CHARS_MAX
from server.identity.domain.skill_format import _utf8
from server.identity.domain.skill_state import PUBLISH, REJECT, Revision, SkillState, fold
from server.identity.store import skills as repo
from server.memory.app.provenance import deciding_actor
from server.observability import audit
from server.settings import settings

# Why a caller may not publish, by the test of `reviewer_subjects` it fails.
_NOT_A_REVIEWER = {
    "signed_out": "Publishing needs an administrator signed in as a person.",
    "service_account": (
        "This token is a service account's. Publishing needs an administrator signed in "
        "as a person."
    ),
    "actor": "A publish is recorded under the caller's own name.",
    "role": "Publishing needs an administrator of the skill's namespace.",
}


def _refuse_fields(input: SkillDecideInput) -> None:
    """Each decision takes its own fields, and a field it does not take is refused: a
    hash or a revision sent with a decision that checks neither would read as checked."""
    takes_revision = input.decision in (PUBLISH, REJECT)
    if takes_revision and not input.revision:
        raise ValidationError(f"{input.decision} needs `revision`: the revision to decide")
    if not takes_revision and input.revision:
        raise ValidationError("archive takes no `revision`: it stops the whole skill being served")
    if input.decision == PUBLISH and not input.approved_sha256:
        raise ValidationError(
            "publish needs `approved_sha256`: the `content_sha256` of the revision as read"
        )
    if input.decision != PUBLISH and input.approved_sha256:
        raise ValidationError(f"{input.decision} takes no `approved_sha256`")
    if input.decision == PUBLISH and input.note:
        raise ValidationError("publish takes no `note`")
    if input.decision == REJECT and not input.note.strip():
        raise ValidationError("reject needs `note`: why the draft is not published")
    refuse_label("note", input.note, NOTE_CHARS_MAX)


def _contributed(same: list[str], reviewer: Reviewer) -> str:
    """The refusal of a contributor who may not publish their own revision: the
    namespace's review rule is on, or the call is no person's own (`own_call`)."""
    named = f"You contributed to this revision ({', '.join(same)})"
    if reviewer.own_call:
        return (
            f"{named}, and this namespace requires independent review. Another "
            "administrator publishes it."
        )
    return (
        f"{named}. Another administrator publishes it, or you do yourself, signed in as "
        "yourself in the dashboard, the CLI or an SDK, where the namespace does not "
        "require independent review."
    )


async def _publish_rule(
    input: SkillDecideInput, target: Revision, actor: str
) -> tuple[Reviewer, bool]:
    """Refuse a publish that is not a person's approval of these files, independent of
    its contributors or, where the review rule allows it, one of them on their own call;
    else answer the reviewer and whether they contributed (`self_published`). Each
    refusal writes nothing."""
    try:
        reviewer = await reviewer_subjects(input.org, input.namespace, actor)
    except NotAReviewer as e:
        raise AuthInsufficientError(_NOT_A_REVIEWER[e.reason]) from e
    contributors = [str(name) for name in target.row["contributors"]]
    own = False
    if not reviewer.independent_of(contributors):
        same = skill_decide.matching(set(reviewer.subjects), contributors)
        if not same:
            raise AuthInsufficientError(
                "This revision names no contributor, so no reviewer can be shown to be "
                "someone else. Save it again while signed in."
            )
        own = await reviews_own(reviewer, input.org, input.namespace)
        if not own:
            raise AuthInsufficientError(_contributed(same, reviewer))
    if input.approved_sha256 != target.content_sha256:
        # Without the stored hash: the caller reads the revision again and approves
        # the text it holds now, never a hash it has not seen the text of.
        raise PreconditionFailedError(
            "`approved_sha256` is not the hash of this revision's files; read the "
            "revision again and approve what it holds"
        )
    if skill_decide.unknown_origin_keys(str(target.row["origin"])):
        raise PreconditionFailedError("this revision was saved by a newer build; retry")
    return reviewer, own


async def _evidence_rule(org: str, target: Revision) -> None:
    """Refuse a publish of a revision that names evidence which no longer exists, or
    whose evidence could not be read. The refusal names positions and the revision's
    contributors, never a namespace or an id: the reviewer may read none of them."""
    entries = skill_decide.evidence_of(str(target.row["origin"]))
    if not entries:
        return
    try:
        exists = await skill_evidence.available(org, entries, strong=True)
    except Exception as e:  # a publish must not pass on evidence it could not read
        raise BackendUnavailableError(
            "the evidence of this revision could not be read; nothing was published, retry",
            operation="skill.decide",
        ) from e
    gone = [n for n, entry in enumerate(entries, 1) if not exists[entry]]
    if not gone:
        return
    contributors = [str(name) for name in target.row["contributors"]]
    # No contributor: the publish rule let only the one user of a single-user server
    # this far, and they make the save themselves.
    remedy = (
        f"Ask a contributor ({', '.join(contributors)}) to save the revision again"
        if contributors
        else "Save the revision again"
    )
    raise PreconditionFailedError(
        "This revision names evidence that no longer exists (entry "
        f"{', '.join(str(n) for n in gone)}). Whoever saved it could read every entry then. "
        f"{remedy} without that evidence, then publish the new revision.",
        reason="evidence_unavailable",
        positions=gone,
        contributors=contributors,
    )


def _audit_subject(
    input: SkillDecideInput, plan: skill_decide.Planned, judged: _Judged
) -> dict[str, Any]:
    """What the decision's audit row records, never text: the skill, the revision and
    its hash, the decision, who saved the revision, the note as its hash and length,
    `single_user` for a publish by the one user of a single-user server and
    `self_published` for one by a contributor, which no independent person reviewed."""
    saved = plan.target.row if plan.target is not None else {}
    note = _utf8(input.note)
    return {
        "name": input.name,
        "revision": plan.revision,
        "content_sha256": plan.content_sha256,
        "decision": input.decision,
        "author": str(saved.get("actor", "")),
        "contributors": [str(name) for name in saved.get("contributors", ())],
        "note_sha256": hashlib.sha256(note).hexdigest() if note else "",
        "note_chars": len(input.note),
        **({"single_user": True} if judged.single_user else {}),
        **({"self_published": True} if judged.self_published else {}),
    }


def _row(input: SkillDecideInput, plan: skill_decide.Planned, actor: str) -> dict[str, Any]:
    """The decision's row. It holds no text of the skill."""
    row: dict[str, Any] = {
        "org": input.org,
        "namespace": input.namespace,
        "name": input.name,
        "seq": plan.seq,
        "act": plan.act,
        "revision": plan.revision,
        "content_sha256": plan.content_sha256,
        "note": input.note,
        # A skill belongs to its namespace: no row is filed under an agent, a user or
        # a session.
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "actor": actor,
        "source_class": "asserted",
        "build_commit": settings.build_commit,
        "at": naive_utc_now_seconds(),
    }
    if plan.act == PUBLISH and plan.target is not None:
        # What a listing answers of the served revision, read from this row alone.
        saved = plan.target.row
        row |= {"description": str(saved["description"]), "listed": int(saved["listed"])}
    return row


async def _record(
    input: SkillDecideInput, plan: skill_decide.Planned, actor: str, judged: _Judged
) -> None:
    """The audit row, waited for, so no decision lands without its record."""
    try:
        await audit.emit_strict(
            "skill.decide",
            org=input.org,
            namespace=input.namespace,
            actor=actor or "-",
            subject=_audit_subject(input, plan, judged),
        )
    except Exception as e:  # a decision must not land without its record
        raise BackendUnavailableError(
            "the decision could not be recorded; nothing was decided, retry",
            operation="skill.decide",
        ) from e


def _operations(decision: str, decided: Revision | None) -> list[SkillOperation]:
    """What a publish answers of the operations its revision names: the names the save
    stored, against this build's registry, as a read of the revision answers them. The
    text is not read again and no name refuses the publish: one unknown at the save may
    be served now, and one known then may be gone. Empty for a reject and an archive."""
    if decision != PUBLISH or decided is None:
        return []
    return stored_operations(decided.row["op_names"])


@dataclass(frozen=True)
class _Judged:
    """A decision judged on the skill's rows: the fold, the revision it is about, the row
    it writes (None when the skill is already in the state asked), and for a publish
    that passed the rule, who decided it."""

    state: SkillState
    target: Revision | None
    plan: skill_decide.Planned | None
    single_user: bool = False
    self_published: bool = False


async def _judge(input: SkillDecideInput, rows: list[dict[str, Any]], actor: str) -> _Judged:
    """Steps 1 to 4 on the rows read: the fold, the transition, the publish rule and the
    evidence. Each refusal raises and writes nothing."""
    state = fold(rows)
    try:
        target = skill_decide.target_of(state, input.decision, input.revision)
        plan = skill_decide.planned(state, input.decision, input.revision)
    except skill_decide.Missing:
        raise NotFoundError("no such skill or revision") from None
    except skill_decide.Conflict as e:
        raise PreconditionFailedError(e.message) from None
    judged = _Judged(state, target, plan)
    # A repeat of a publish that landed names the served revision by its hash and
    # writes nothing; any other publish passes the rule.
    if (
        input.decision == PUBLISH
        and target is not None
        and (plan is not None or input.approved_sha256 != target.content_sha256)
    ):
        reviewer, own = await _publish_rule(input, target, actor)
        judged = _Judged(state, target, plan, reviewer.single_user, own)
    # After the publish rule: a caller who may not publish learns nothing of the evidence.
    if plan is not None and input.decision == PUBLISH and target is not None:
        await _evidence_rule(input.org, target)
    return judged


def _answer(input: SkillDecideInput, judged: _Judged, state: SkillState) -> SkillDecideOutput:
    """The revision decided, in the state the call left it (or, for a dry run, would
    leave it); an archive that writes nothing names none."""
    decided = judged.plan or judged.target
    after = state.revisions.get(decided.revision) if decided is not None else None
    return SkillDecideOutput(
        namespace=input.namespace,
        name=input.name,
        decision=input.decision,
        revision=decided.revision if decided is not None else 0,
        content_sha256=decided.content_sha256 if decided is not None else "",
        state=state.state,
        revision_state=after.state if after is not None else "",
        published_revision=state.served.revision if state.served else 0,
        operations=_operations(input.decision, after),
        self_published=judged.self_published,
        dry_run=input.dry_run,
    )


async def _rehearse(input: SkillDecideInput, actor: str) -> SkillDecideOutput:
    """A dry run: the rows read with sequential consistency and no claim, judged as the
    decision would be, and the state its row would leave. Nothing is written."""
    with sequential_reads():
        rows = await repo.skill_acts(input.org, input.namespace, input.name)
    judged = await _judge(input, rows, actor)
    plan = judged.plan
    state = fold([*rows, _row(input, plan, actor)]) if plan is not None else judged.state
    return _answer(input, judged, state)


async def handle_skill_decide(input: SkillDecideInput) -> SkillDecideOutput:
    _refuse_fields(input)
    # The name the row and the audit row carry, read once: the publish rule holds it
    # to the caller's own.
    actor = deciding_actor()
    if input.dry_run:
        return await _rehearse(input, actor)
    async with leases.holding(
        lease_name(input.org, input.namespace), ttl_s=60, wait_s=5.0, settle_writes=True
    ) as held:
        if not held:
            raise OverloadedError("another skill of this namespace is being written; retry shortly")
        with own_write_reads():
            rows = await repo.skill_acts(input.org, input.namespace, input.name)
        judged = await _judge(input, rows, actor)
        state = judged.state
        if judged.plan is not None:
            row = _row(input, judged.plan, actor)
            await _record(input, judged.plan, actor, judged)
            await repo.insert_rows([row])
            state = fold([*rows, row])
    # Built outside the claim: an answer that fails leaves the row written, and a repeat
    # of the call writes nothing and answers it.
    return _answer(input, judged, state)
