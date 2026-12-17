"""`knowledge.corrections.*`: the record of one investigation of doubtful shared knowledge.

A host opens a correction on reports, memories, documents, knowledge gaps, runs or
reflections. Each input is read under the caller's own token and kept as a reference
with the revision and content hash read, never its text. The same opener opening the
same inputs again gets the stored correction back, so a host that stopped resumes it.
The opener records each stage of the work with what it inspected, what it read outside
Loom, its outcome and its cost, and closes the correction with a coded result. A
correction that found something wrong is closed `awaiting_review` with a change plan
(`server.knowledge.app.correction_plan`), which an independent admin accepts
(`server.knowledge.app.corrections_apply`).
The opener and the namespace's admins read a correction, list the namespace's
corrections (an opener their own), cancel an open one and reject a plan with a reason;
anyone else is answered as for an id that does not exist. A correction changes no memory:
the accept publishes each item as the reviewer's own memory write.
Rules live in `server.knowledge.domain.corrections`, statements in
`server.knowledge.store.corrections` (docs/architecture/corrections.md).

Every change runs under the correction's claim, in both modes: the accept holds it across
memory writes that commit on their own. ClickHouse-only inserts the next version inside the
corrections' write fence. Under the Postgres authority a correction is a Postgres head: the
open inserts it and every change replaces it at the version read under the claim, so a
writer whose claim expired changes nothing (`write_version`).
"""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, NamedTuple

from server.auth import machines
from server.auth.single_user import single_user_subject
from server.core import ch, pg
from server.core.cursors import decode_bound_cursor, encode_bound_cursor
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import (
    AuthInsufficientError,
    BackendUnavailableError,
    LoomServerError,
    NotFoundError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.hashing import served_content_sha256
from server.identity.app.reviewers import NotAReviewer, Reviewer, reviewer_subjects
from server.knowledge.api.models_corrections import (
    Correction,
    CorrectionInput,
    CorrectionLimits,
    CorrectionListItem,
    CorrectionOutcome,
    CorrectionPlanItemServed,
    CorrectionReportLine,
    CorrectionStage,
    KnowledgeCorrectionsCancelInput,
    KnowledgeCorrectionsCancelOutput,
    KnowledgeCorrectionsCheckpointInput,
    KnowledgeCorrectionsCheckpointOutput,
    KnowledgeCorrectionsCloseInput,
    KnowledgeCorrectionsCloseOutput,
    KnowledgeCorrectionsGetInput,
    KnowledgeCorrectionsGetOutput,
    KnowledgeCorrectionsListInput,
    KnowledgeCorrectionsListOutput,
    KnowledgeCorrectionsOpenInput,
    KnowledgeCorrectionsOpenOutput,
)
from server.knowledge.app import citation_passage, record_writes, report_refs
from server.knowledge.app import correction_plan as plans
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections as corrections_store
from server.knowledge.store import pg_corrections
from server.memory.app.provenance import acting_actor, deciding_actor
from server.memory.domain.provenance import is_pipeline_actor
from server.memory.domain.sensitivity import reads_high
from server.memory.domain.trust import subject_of

LIST_OP = "knowledge.corrections.list"


class Caller(NamedTuple):
    """Who opens or reads a correction. `opener` is the token's principal as
    `acting_actor()` names it, the pipeline actor of a server job, or for the single user
    of a single-user server only this machine reaches `human:you` from its own HTTP call
    and `process:you`, its agent, from any other; '' when none names a caller, and for a
    token whose principal is spelled as a pipeline's actor (`_token_opener`). `person`
    is the person the token stands for, folded onto one spelling; the token's own subject
    when no person stands behind it (an agent's own account). A call without a token gets
    `you` on a single-user server only this machine reaches, unless it is an HTTP request
    that arrived on an address other than loopback (`single_user_subject`), and '' on any
    other. `person` is None only for an admin's read when the directory could not name
    the person, and for a listing, which reads none; any other call the directory cannot
    resolve is refused when it ties the token to two accounts, and answered with a retry
    when it cannot be read (`record_writes.person`). Neither '' nor None matches a
    report's filer. `admin` is whether the caller administers the namespace."""

    opener: str
    person: str | None
    admin: bool


async def every_replica_stores_corrections() -> bool:
    """Whether every live replica of every deployment kind runs a build whose erasure
    knows loom.corrections. An unread fleet counts as no."""
    return await machines.fleet_at(ch.get_client(), rules.CORRECTIONS_MIGRATION)


# The refusals that say what is stored, not what the body holds: each is a 409.
_CONFLICTS = frozenset({"attempts_exhausted", "stage_differs", "state"})


def _refusal(
    e: rules.CorrectionRefused, row: dict[str, Any] | None = None, *, field: str | None = None
) -> LoomServerError:
    """The answer to a broken correction rule: a 409 for what the stored correction
    refuses, with the `state` of `row` and the `result` of a closed one where the state
    refuses; else the 422 of a body the rules refuse, with the rule's reason code when
    it has one and the `field` that held it when one did. The text is the rule's own
    and quotes only the caller's input."""
    if e.reason not in _CONFLICTS:
        named = {k: v for k, v in (("reason", e.reason), ("field", field)) if v}
        return ValidationError(str(e), **named)
    stored: dict[str, Any] = {}
    if e.reason == "state" and row is not None:
        stored = {"state": row["state"]}
        if row["state"] == "closed":
            stored["result"] = row["result"]
    return PreconditionFailedError(str(e), reason=e.reason, **stored)


def served_outcomes(row: dict[str, Any]) -> list[CorrectionOutcome]:
    """The items' outcomes an accept stored on `row`, as the wire serves them."""
    held = plan_rules.item_outcomes(json.loads(row["outcomes"]))
    return [CorrectionOutcome(**outcome) for outcome in held]


def served_reports(row: dict[str, Any]) -> list[CorrectionReportLine]:
    """The reports' lines an accept stored on `row`, as the wire serves them."""
    held = plan_rules.report_lines(json.loads(row["outcomes"]))
    return [CorrectionReportLine(**line) for line in held]


def _served(
    row: dict[str, Any],
    inputs: list[dict[str, Any]],
    stages: list[dict[str, Any]],
    plan: list[dict[str, Any]],
    accept_refusal: str = "",
) -> Correction:
    """A stored version as the wire serves it, with `inputs`, the `stages`' inspected
    references and the `plan`'s items as this reader may see them. `accept_refusal` is
    why this reader may not accept the plan, '' when they may."""
    limits = json.loads(row["limits"])
    offered, refused = rules.actions(row, accept_refusal)
    updated_at = to_naive_utc(row["updated_at"])
    return Correction(
        correction_id=row["correction_id"],
        version=int(row["version"]),
        namespace=row["namespace"],
        agent=row["agent"],
        user_id=row["user_id"],
        session_id=row["session_id"],
        opened_by=row["opened_by"],
        attempt=int(row["attempt"]),
        run_id=row["run_id"],
        state=row["state"],
        result=row["result"],
        reason=row["reason"],
        decided_by=row["decided_by"],
        decision_reason=row["decision_reason"],
        cost_usd=float(row["cost_usd"]),
        limits=CorrectionLimits(**limits, max_idle_s=int(row["max_idle_s"])),
        inputs=[CorrectionInput(**i) for i in inputs],
        stages=[CorrectionStage(**stage) for stage in stages],
        interrupted=rules.interrupted(
            row["state"], updated_at, int(row["max_idle_s"]), naive_utc_now()
        ),
        actions=offered,
        action_reasons=refused,
        plan=[CorrectionPlanItemServed(**item) for item in plan],
        plan_sha256=row["plan_sha256"],
        plan_state=row["plan_state"],
        plan_items=int(row["plan_items"]),
        applied_items=int(row["applied_items"]),
        outcomes=served_outcomes(row),
        reports=served_reports(row),
        opened_at=row["opened_at"],
        updated_at=row["updated_at"],
    )


class HeadMoved(OverloadedError):
    """Under the Postgres authority, a correction write found its head changed since the
    read it was built from, or its first version already written: the claim expired under
    a slow change and another writer took it. Nothing was written; it answers as a claim
    another change holds."""

    def __init__(self) -> None:
        super().__init__("another change of this correction is running; retry", retry_after_s=1)


async def write_version(
    row: dict[str, Any], started_s: int, people: set[str], *, read: dict[str, Any] | None
) -> None:
    """Write a correction version under the claim its caller holds. `people`: everyone the
    write waits for the erasure of; `read`: the head the version was built from, None for
    a correction's first version.

    ClickHouse-only inserts it inside the write fence both correction erasers take. Under
    the Postgres authority the version is the correction's head, committed under the org's
    corrections lock (`record_writes.committed`): a first version as an insert, a later
    one over the head while it is still at `read`'s version; either raises HeadMoved,
    writing nothing, when another write got there first."""
    if not pg.enabled():
        await record_writes.fenced_insert(
            row,
            started_s,
            people,
            lease=rules.writer_lease_name(row["org"]),
            insert=corrections_store.insert_version,
        )
        return
    pg_corrections.refuse_unstorable(row)

    async def write(conn: Any) -> bool:
        if read is None:
            return await pg_corrections.insert_new(conn, row) is not None
        return await pg_corrections.update_at_version(conn, row, int(read["version"]))

    wrote = await record_writes.committed(
        row["org"],
        row["namespace"],
        started_s,
        people,
        lock_key=pg.CORRECTIONS_LOCK_KEY,
        busy=pg_corrections.CorrectionsBusy,
        write=write,
    )
    if not wrote:
        raise HeadMoved


def now_ms() -> datetime:
    """Now, to the millisecond, as the column holds it: a write answers what a get reads
    back."""
    now = naive_utc_now()
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


def _first_version(
    input: KnowledgeCorrectionsOpenInput,
    caller: Caller,
    correction_id: str,
    attempt: int,
    reads: list[report_refs.RefRead],
) -> dict[str, Any]:
    """Version 1 of an open correction under the body's identity tuple. `people` holds the
    persons the row rests on: the caller's and a report's filer, each folded, and the user
    of a memory row among the inputs and the row's own user, each as stored. A user
    erasure matches every one of them under any of the user's spellings, so the stored
    spelling of a user id needs no folding."""
    now = now_ms()
    kinds = [rules.split_ref(ref) for ref in input.inputs]
    people = {caller.person or "", *(r.person for r in reads), input.user_id}
    return {
        "org": input.org,
        "namespace": input.namespace,
        "agent": input.agent,
        "user_id": input.user_id,
        "session_id": input.session_id,
        "correction_id": correction_id,
        "version": 1,
        "attempt": attempt,
        "opened_by": caller.opener,
        "people": sorted(p for p in people if p and p != "-"),
        "report_ids": [ident for kind, ident in kinds if kind == "report"],
        "run_id": input.run_id,
        "inputs": json.dumps(
            [
                {"ref": ref, "kind": kind, "revision": read.revision, "sha256": read.sha256}
                for ref, (kind, _), read in zip(input.inputs, kinds, reads, strict=True)
            ]
        ),
        "limits": json.dumps(input.limits.model_dump(exclude={"max_idle_s"})),
        "max_idle_s": input.limits.max_idle_s,
        "state": "open",
        "result": "",
        "reason": "",
        "stages": "[]",
        "cost_usd": 0.0,
        "plan": "",
        "plan_sha256": "",
        "plan_state": "",
        "plan_items": 0,
        "applied_items": 0,
        "outcomes": "[]",
        "decided_by": "",
        "decision_reason": "",
        "opened_at": now,
        "updated_at": now,
    }


async def _read_inputs(
    input: KnowledgeCorrectionsOpenInput, caller: Caller
) -> list[report_refs.RefRead]:
    """Each input as the caller reads it now. One that is absent and one the caller may
    not read refuse the open with the same answer."""
    scope = input.model_dump(include={"org", "namespace", "agent", "user_id", "session_id"})
    reads = await report_refs.read_each(
        scope, input.inputs, admin=caller.admin, person=caller.person
    )
    for index, read in enumerate(reads):
        if read is None:
            raise ValidationError(
                f"input {index} was not found", reason="input_not_found", index=index
            )
    return [r for r in reads if r is not None]


async def _admit(input: KnowledgeCorrectionsOpenInput) -> None:
    """What an open passes before its caller is named: the fleet, then the body."""
    await record_writes.require_rollout(every_replica_stores_corrections, "corrections")
    try:
        rules.check_inputs(input.inputs)
    except rules.CorrectionRefused as e:
        raise _refusal(e) from e


async def open_correction(
    input: KnowledgeCorrectionsOpenInput, caller: Caller
) -> KnowledgeCorrectionsOpenOutput:
    """Open a correction on the inputs, or return the one `caller` already has open on
    them, as it is stored. A repeat keeps the revisions read at the open and ignores its
    own limits and `run_id`: they are not part of the id."""
    await _admit(input)
    return await _open(input, caller)


async def _open(
    input: KnowledgeCorrectionsOpenInput, caller: Caller
) -> KnowledgeCorrectionsOpenOutput:
    started_s = int(time.time())
    if not caller.opener:
        raise ValidationError("a correction is opened by a signed-in caller", reason="signed_out")
    org, namespace = input.org, input.namespace
    base = rules.base_id(org, namespace, caller.opener, input.inputs)
    async with record_writes.claim(rules.claim_name(org, namespace, base)) as held:
        if not held:
            raise OverloadedError("another open of these inputs is running; retry", retry_after_s=1)
        newest = await corrections_store.newest_attempt(org, namespace, *rules.attempt_range(base))
        if newest is not None and rules.resumable(newest):
            # The opener wrote the references and reads them as stored.
            return KnowledgeCorrectionsOpenOutput(
                correction=await served_to(newest, caller), resumed=True
            )
        try:
            attempt = rules.next_attempt(newest)
        except rules.CorrectionRefused as e:
            raise _refusal(e) from e
        reads = await _read_inputs(input, caller)
        row = _first_version(input, caller, rules.correction_id(base, attempt), attempt, reads)
        row = record_writes.stamped(row, caller.opener)
        await write_version(row, started_s, set(row["people"]), read=None)
    return KnowledgeCorrectionsOpenOutput(correction=await served_to(row, caller), resumed=False)


async def newest_attempt(
    org: str, namespace: str, opener: str, inputs: list[str]
) -> dict[str, Any] | None:
    """The newest correction `opener` opened on `inputs`, as it is stored; None when
    they opened none. The read the open makes for its attempt number: it opens nothing
    and takes no claim, so what it answers may be replaced by the time it is used."""
    base = rules.base_id(org, namespace, opener, inputs)
    return await corrections_store.newest_attempt(org, namespace, *rules.attempt_range(base))


@dataclass(frozen=True, slots=True)
class CorrectionLink:
    """What a row that lists a report says of the newest correction on it: the
    correction's id, where it stands and who opened it, each as stored. No word of a
    report, a fact or a plan."""

    correction_id: str
    state: str
    result: str
    plan_state: str
    opened_by: str


async def newest_for_reports(
    org: str, namespace: str, report_ids: Sequence[str]
) -> dict[str, CorrectionLink]:
    """The correction that changed last among those that name each of `report_ids`, by
    report id, whoever opened it; a report no correction names has no entry. It
    authorizes nobody: the caller has authorized its own caller as an admin of the
    `(org, namespace)` it passes, who reads every correction of the namespace. A failed
    read raises, so a caller never shows an unread report as one with no correction."""
    rows = await corrections_store.newest_by_reports(org, namespace, report_ids)
    return {
        str(r["report_id"]): CorrectionLink(
            correction_id=str(r["correction_id"]),
            state=str(r["state"]),
            result=str(r["result"]),
            plan_state=str(r["plan_state"]),
            opened_by=str(r["opened_by"]),
        )
        for r in rows
    }


async def read_correction(
    org: str, namespace: str, correction_id: str, caller: Caller
) -> KnowledgeCorrectionsGetOutput:
    """One correction for its opener or an admin of the namespace; anyone else is answered
    as for an id that does not exist. The opener reads each reference as stored. Any other
    reader is served one they cannot read now with its kind and state alone."""
    row = await corrections_store.latest(org, namespace, correction_id)
    if row is None or not _reads(row, caller):
        return KnowledgeCorrectionsGetOutput(found=False)
    return KnowledgeCorrectionsGetOutput(found=True, correction=await served_to(row, caller))


def _reads(row: dict[str, Any], caller: Caller) -> bool:
    """Whether `caller` reads the correction: its opener, or an admin of the namespace."""
    return caller.admin or _opened(row, caller)


def _opened(row: dict[str, Any], caller: Caller) -> bool:
    """Whether `caller` opened the correction. A caller no token names opened none."""
    return bool(caller.opener) and row["opened_by"] == caller.opener


async def not_independent(row: dict[str, Any], reviewer: Reviewer, person: str | None) -> str:
    """Why `reviewer`, whose person is `person`, is not independent of the plan on `row`,
    '' when they are: `actor` for the one who prepared it, `filer` when an item that kept
    no citation token rests on a report they filed. A report that cannot be read may be
    the reviewer's own, so an item that rests on one refuses too, whoever filed its other
    reports. Each test is `Reviewer.independent_of`, which the single user always
    passes: it has no second person to be independent of."""
    if not reviewer.independent_of({subject_of(row["opened_by"])}):
        return "actor"
    namespace = row["namespace"]
    rests = [
        plan_rules.report_ids(item["supports"])
        for item in plan_rules.stored_items(row["plan"])
        if not any(r["recheck"] for r in plan_rules.references(item, namespace))
    ]
    if not rests:
        return ""
    wanted = list(dict.fromkeys(ident for ids in rests for ident in ids))
    reports = await report_refs.readable_reports(
        row["org"], namespace, wanted, admin=True, person=None
    )
    mine = (
        replace(reviewer, subjects=reviewer.subjects | {person.casefold()}) if person else reviewer
    )
    for ids in rests:
        # A report that cannot be read names no filer to be independent of.
        filers = (
            {str(reports[ident]["reporter"]) for ident in ids}
            if all(ident in reports for ident in ids)
            else set()
        )
        if not mine.independent_of(filers):
            return "filer"
    return ""


async def accept_refusal(row: dict[str, Any], caller: Caller) -> str:
    """Why `caller` may not accept the plan on `row`, '' when they may: the first test
    of the reviewer rule they fail (`signed_out`, `service_account`, `actor`, `role`),
    then `not_independent`. A plan that takes no decision is not read."""
    if not rules.decidable(row):
        return "state"
    try:
        reviewers = await reviewer_subjects(row["org"], row["namespace"], deciding_actor())
    except NotAReviewer as e:
        return e.reason
    return await not_independent(row, reviewers, caller.person)


async def served_to(
    row: dict[str, Any],
    caller: Caller,
    checks: Sequence[Sequence[citation_passage.Passage]] | None = None,
) -> Correction:
    """The correction as `caller`, who reads it, is served it. Every distinct reference
    of the inputs, the stages and the plan is read once under the caller's token,
    grouped by kind, for `changed_since`. The opener is served each reference as stored;
    an admin is served one that read finds nothing for with its kind and state alone. An
    input is read as it is stored, a document's address whole; only a stage's reference
    names a document's revision after its address. A plan's items are served as
    `plans.served` computes them for this reader; `checks` is the quote check this
    request already made of the plan on `row` for `caller`, which is not made again."""
    inputs: list[dict[str, Any]] = json.loads(row["inputs"])
    stages: list[dict[str, Any]] = json.loads(row["stages"])
    items = plan_rules.stored_items(row["plan"])
    inspected = [i for stage in stages for i in stage["inspected"]]
    named = {i["ref"] for i in inputs} | {rules.read_ref(i["ref"])[0] for i in inspected}
    now = await report_refs.revisions_now(
        row,
        sorted(named | set(plan_rules.named_refs(items))),
        admin=caller.admin,
        person=caller.person,
    )
    own = _opened(row, caller)

    def read(entry: dict[str, Any]) -> dict[str, Any]:
        return rules.shown(entry, now[rules.read_ref(entry["ref"])[0]], own=own)

    return _served(
        row,
        [rules.shown(i, now[i["ref"]], own=own) for i in inputs],
        [{**stage, "inspected": [read(i) for i in stage["inspected"]]} for stage in stages],
        await plans.served(row, items, now, checks) if items else [],
        await accept_refusal(row, caller),
    )


async def list_corrections(
    input: KnowledgeCorrectionsListInput, caller: Caller
) -> KnowledgeCorrectionsListOutput:
    """One page of the namespace's corrections, newest change first: every one for an
    admin, the caller's own for anyone else, none for a caller no token names. The
    filters, the page and `interrupted` are the store's; the cursor is the last row's
    `(updated_at, correction_id)`, or under the Postgres authority, for a page its scan
    cap cut short, the last row its walk read, bound to the org and the namespace."""
    scope = [LIST_OP, input.org, input.namespace]
    after = decode_bound_cursor(input.cursor, scope) if input.cursor else None
    if not (caller.admin or caller.opener):
        return KnowledgeCorrectionsListOutput()
    read = await corrections_store.list_corrections(
        input.org,
        input.namespace,
        # One more than the page: its presence says another page follows.
        limit=input.limit + 1,
        opener=None if caller.admin else caller.opener,
        states=input.states or None,
        plan_states=input.plan_states or None,
        interrupted=input.interrupted,
        report_id=input.report_id,
        after=after,
    )
    page = read.rows[: input.limit]
    if len(read.rows) > input.limit:
        last = page[-1]
        next_cursor = encode_bound_cursor(
            scope, to_naive_utc(last["updated_at"]), last["correction_id"]
        )
    elif read.resume is not None:
        next_cursor = encode_bound_cursor(scope, *read.resume)
    else:
        next_cursor = ""
    return KnowledgeCorrectionsListOutput(
        items=[CorrectionListItem(**row) for row in page], next_cursor=next_cursor
    )


def screened(text: str, field: str, most: int = rules.MAX_REASON_CHARS) -> str:
    """The reason or label a correction stores from `text`: trimmed, 1 to `most`
    characters, and nothing that reads as a credential, a card or identity number or a
    stated PIN. Refuses any other with the name of the `field` that held it."""
    try:
        kept = rules.trimmed(text, field, most)
    except rules.CorrectionRefused as e:
        raise _refusal(e, field=field) from e
    if reads_high(kept):
        raise ValidationError(
            f"{field} reads as a credential, a card or identity number or a PIN; write it"
            " without one",
            reason="sensitive_text",
            field=field,
        )
    return kept


def absent() -> NotFoundError:
    """The answer for an id that does not exist, also given to a caller who may not read
    the correction."""
    return NotFoundError("no such correction")


@asynccontextmanager
async def _claimed(org: str, namespace: str, correction_id: str) -> AsyncIterator[dict[str, Any]]:
    """The correction as it is stored now, read under the claim one writer of its id
    base holds at a time: what the block judges is what its insert replaces."""
    name = rules.claim_name(org, namespace, rules.base_of(correction_id))
    async with record_writes.claim(name) as held:
        if not held:
            raise OverloadedError(
                "another change of this correction is running; retry", retry_after_s=1
            )
        row = await corrections_store.latest(org, namespace, correction_id)
        if row is None:
            raise absent()
        yield row


def _cancelled(row: dict[str, Any], reason: str, caller: Caller) -> dict[str, Any]:
    """The next version of `row`, cancelled by `caller` for `reason`: every other column
    is the one read. `decided_by` is the canceller's person, whom a user erasure matches,
    '-' when the call names none."""
    changed = {
        **row,
        "version": int(row["version"]) + 1,
        "state": "cancelled",
        "reason": reason,
        "decided_by": caller.person or "-",
        "updated_at": now_ms(),
    }
    return record_writes.stamped(changed, caller.opener)


def _rejected(row: dict[str, Any], reason: str, caller: Caller) -> dict[str, Any]:
    """The next version of `row` with its plan rejected by `caller` for `reason`: the
    correction stays closed with its result and its plan, and every other column is the
    one read. `decided_by` is the rejecter's person, as `_cancelled` stores it."""
    changed = {
        **row,
        "version": int(row["version"]) + 1,
        "plan_state": plan_rules.REJECTED,
        "decided_by": caller.person or "-",
        "decision_reason": reason,
        "updated_at": now_ms(),
    }
    return record_writes.stamped(changed, caller.opener)


async def cancel_correction(
    org: str, namespace: str, correction_id: str, reason: str, caller: Caller
) -> KnowledgeCorrectionsCancelOutput:
    """End an open correction, or reject the plan of a closed one that awaits review or
    is applied in part, for its opener or an admin of the namespace, with a `reason`
    that `screened` passed. A cancelled correction and a rejected plan are answered as
    stored, whatever the repeat's reason; any other closed one is refused with its state
    and its plan's. A caller who may not read the correction is answered as for a
    missing id before any claim is taken."""
    started_s = int(time.time())
    row = await corrections_store.latest(org, namespace, correction_id)
    if row is None or not _reads(row, caller):
        raise absent()
    async with _claimed(org, namespace, correction_id) as row:
        if row["state"] != "cancelled" and row["plan_state"] != plan_rules.REJECTED:
            if "cancel" not in rules.actions(row)[0]:
                plan_state = {"plan_state": row["plan_state"]} if row["plan_state"] else {}
                raise PreconditionFailedError(
                    f"a {row['state']} correction cannot be cancelled",
                    reason="state",
                    state=row["state"],
                    **plan_state,
                )
            end = _cancelled if row["state"] == "open" else _rejected
            read, row = row, end(row, reason, caller)
            await write_version(row, started_s, {*row["people"], row["decided_by"]}, read=read)
    return KnowledgeCorrectionsCancelOutput(correction=await served_to(row, caller))


async def _own(
    org: str, namespace: str, correction_id: str, caller: Caller, refusal: str
) -> dict[str, Any]:
    """Pass the opener of the correction and answer it as stored now. A caller who may
    not read it is answered as for a missing id, and an admin who did not open it with
    `refusal`: a host's steps are the opener's alone."""
    row = await corrections_store.latest(org, namespace, correction_id)
    if row is None or not _reads(row, caller):
        raise absent()
    if not _opened(row, caller):
        raise AuthInsufficientError(refusal)
    return row


def _stage_asked(input: KnowledgeCorrectionsCheckpointInput) -> dict[str, Any]:
    """The stage as its request states it, in the form it is stored and compared in: the
    reason and each external label screened, each external address stripped. Refuses a
    `skipped` or `failed` stage with no reason and references of another form."""
    reason = input.reason.strip()
    if reason or input.outcome != "completed":
        reason = screened(input.reason, "reason")
    try:
        rules.check_stage_refs(input.inspected, input.outputs)
        external = [
            {
                "label": screened(source.label, "external.label", rules.MAX_LABEL_CHARS),
                "address": rules.stripped_address(source.address),
                "state": source.state,
            }
            for source in input.external
        ]
    except rules.CorrectionRefused as e:
        raise _refusal(e) from e
    return {
        "stage": input.stage,
        "outcome": input.outcome,
        "reason": reason,
        "inspected": list(input.inspected),
        "external": external,
        "outputs": list(input.outputs),
        "cost": input.cost.model_dump(),
    }


def _with_stage(
    row: dict[str, Any],
    asked: dict[str, Any],
    found: list[report_refs.Inspected],
    cost_source: str,
    caller: Caller,
) -> dict[str, Any]:
    """The next version of `row` with the stage `asked` appended: each inspected
    reference as `found` read it, the cost with the server's `cost_source`, and every
    other column the one read. `people` gains the person each record read belongs to,
    as the open adds an input's."""
    now = now_ms()
    stage = {
        **asked,
        "inspected": [
            {
                "ref": ref,
                "kind": rules.split_ref(ref)[0],
                "revision": read.revision,
                "sha256": read.sha256,
                "state": read.state,
            }
            for ref, read in zip(asked["inspected"], found, strict=True)
        ],
        "cost": {**asked["cost"], "source": cost_source},
        "at": now.isoformat(timespec="milliseconds"),
    }
    people = {*row["people"], *(read.person for read in found)}
    changed = {
        **row,
        **rules.with_stage(row, stage),
        "version": int(row["version"]) + 1,
        "people": sorted(p for p in people if p and p != "-"),
        "updated_at": now,
    }
    return record_writes.stamped(changed, caller.opener)


async def _admit_stage(input: KnowledgeCorrectionsCheckpointInput) -> dict[str, Any]:
    """What a checkpoint passes before its caller is named: the fleet, then the body."""
    await record_writes.require_rollout(every_replica_stores_corrections, "corrections")
    return _stage_asked(input)


async def checkpoint_correction(
    input: KnowledgeCorrectionsCheckpointInput, caller: Caller, *, cost_source: str
) -> KnowledgeCorrectionsCheckpointOutput:
    """Store one stage of the open correction `caller` opened. `cost_source` says who
    measured the stage's cost: the op passes `reported`, and a server job that made the
    model call itself `metered`; no request sets it."""
    return await _checkpoint(input, await _admit_stage(input), caller, cost_source)


async def _checkpoint(
    input: KnowledgeCorrectionsCheckpointInput,
    asked: dict[str, Any],
    caller: Caller,
    cost_source: str,
) -> KnowledgeCorrectionsCheckpointOutput:
    """A stage stored with the same content is answered without a write, so a retry
    whose reply was lost counts no cost twice. A second stage sent at the same moment
    waits for the claim and is appended to the row the first one wrote."""
    started_s = int(time.time())
    org, namespace, correction_id = input.org, input.namespace, input.correction_id
    await _own(org, namespace, correction_id, caller, "only the opener records a stage")
    async with _claimed(org, namespace, correction_id) as row:
        try:
            fresh = rules.takes_stage(row, asked)
        except rules.CorrectionRefused as e:
            raise _refusal(e, row) from e
        if fresh:
            found = await report_refs.inspect_each(
                row, asked["inspected"], admin=caller.admin, person=caller.person
            )
            read, row = row, _with_stage(row, asked, found, cost_source, caller)
            await write_version(row, started_s, set(row["people"]), read=read)
    return KnowledgeCorrectionsCheckpointOutput(correction=await served_to(row, caller))


def _with_plan(row: dict[str, Any], submitted: plans.Submitted) -> dict[str, Any]:
    """The columns a submitted plan sets: its text, its hash, its state and item count,
    and the persons and reports it adds to the ones the row names."""
    people = {*row["people"], *submitted.people}
    return {
        "plan": submitted.plan,
        "plan_sha256": plan_rules.plan_sha256(submitted.plan),
        "plan_state": plan_rules.RESULT,
        "plan_items": submitted.items,
        "applied_items": 0,
        "people": sorted(p for p in people if p and p != "-"),
        "report_ids": list(dict.fromkeys([*row["report_ids"], *submitted.report_ids])),
    }


async def close_correction(
    org: str,
    namespace: str,
    correction_id: str,
    result: str,
    reason: str,
    caller: Caller,
    plan: plans.Asked | None = None,
) -> KnowledgeCorrectionsCloseOutput:
    """End the open correction `caller` opened with `result` and a `reason` that
    `screened` passed. A correction closed with that result is answered as stored; one
    closed with another result or cancelled is refused with its state. `plan` is the
    change plan of an `awaiting_review` close, as `plans.asked` passed it: it is checked
    under the caller's token before the claim is taken and stored with the result in one
    version, and the answer serves it from that check. A correction that holds another
    plan is refused as one closed with another result."""
    started_s = int(time.time())
    head = await _own(org, namespace, correction_id, caller, "only the opener closes a correction")
    submitted = None
    if plan is not None and head["state"] == "open":
        submitted = await plans.checked(head, plan, admin=caller.admin, person=caller.person)
    async with _claimed(org, namespace, correction_id) as row:
        same = plan is None or plan_rules.same_plan(
            plan_rules.stored_items(row["plan"]), plan.items, plan.cited()
        )
        try:
            fresh = rules.takes_result(row, result, same_plan=same)
        except rules.CorrectionRefused as e:
            raise _refusal(e, row) from e
        if fresh:
            closed = {
                **row,
                "version": int(row["version"]) + 1,
                "state": "closed",
                "result": result,
                "reason": reason,
                "updated_at": now_ms(),
            }
            if submitted is not None:
                closed |= _with_plan(row, submitted)
            read, row = row, record_writes.stamped(closed, caller.opener)
            await write_version(row, started_s, set(row["people"]), read=read)
    # Only the close that stored the plan serves it from its own check: a repeat is
    # answered with the stored plan, which another request checked.
    checks = submitted.checks if fresh and submitted is not None else None
    return KnowledgeCorrectionsCloseOutput(correction=await served_to(row, caller, checks))


async def redact_item(
    org: str, namespace: str, correction_id: str, item: str, redacted_sha256: str
) -> None:
    """Remove from the correction the text of a published version that was redacted.
    When the plan's `item` holds a value whose served hash is `redacted_sha256`, one
    version stores the item with no value and `redacted`, and empties every stage's
    reason, the closing reason and the decision's: each may quote the text.
    `plan_sha256` keeps naming what was approved. A correction that is gone and an item
    whose value has another hash write nothing. A `procedure` item is blanked without
    the comparison: the redacted row holds the whole procedure, the item only its graph,
    and the version's trace named the item."""
    started_s = int(time.time())
    if await corrections_store.latest(org, namespace, correction_id) is None:
        return
    name = rules.claim_name(org, namespace, rules.base_of(correction_id))
    async with record_writes.claim(name) as held:
        if not held:
            raise OverloadedError("a correction is being changed; retry redaction", retry_after_s=1)
        row = await corrections_store.latest(org, namespace, correction_id)
        held_item = None if row is None else plan_rules.item_named(row["plan"], item)
        if row is None or held_item is None or held_item["value"] is None:
            return
        graph_only = held_item["action"] == plan_rules.PROCEDURE
        if not graph_only and served_content_sha256(held_item["value"]) != redacted_sha256:
            return
        stages = [{**stage, "reason": ""} for stage in json.loads(row["stages"])]
        changed = {
            **row,
            "version": int(row["version"]) + 1,
            "plan": plan_rules.without_value(row["plan"], item),
            "stages": json.dumps(stages),
            "reason": "",
            "decision_reason": "",
            "updated_at": now_ms(),
        }
        if pg.enabled() and await pg_corrections.copied(org, namespace, correction_id):
            await _redact_frozen(org, namespace, correction_id, item)
        # The version keeps the `actor` it read: the redaction names nobody new, so
        # everyone the row names stays in `people` or is its `decided_by`.
        await write_version(changed, started_s, {*row["people"], row["decided_by"]}, read=row)


async def _redact_frozen(org: str, namespace: str, correction_id: str, item: str) -> None:
    """Under the Postgres authority, the redaction of `item` in the frozen ClickHouse
    versions of a correction the first boot copied, before its head: each version's plan
    without the item's value and its stages with no reason, as the head's. A failed
    rewrite leaves the head's text, by which a retry of the redaction finds it again."""
    plans: dict[int, str] = {}
    stages: dict[int, str] = {}
    for held in await corrections_store.frozen_versions(org, namespace, correction_id):
        version = int(held["version"])
        if plan_rules.item_named(held["plan"], item) is not None:
            plans[version] = plan_rules.without_value(held["plan"], item)
        stages[version] = json.dumps(
            [{**stage, "reason": ""} for stage in json.loads(held["stages"])]
        )
    await corrections_store.rewrite_frozen(org, namespace, correction_id, plans, stages)


def _token_opener() -> str:
    """The token's principal as an opener; '' when it is spelled as a pipeline's actor,
    which only the server's own job opens and reads as."""
    actor = acting_actor()
    return "" if is_pipeline_actor(actor) else actor


async def token_caller(org: str, namespace: str, *, reads: bool) -> Caller:
    """The caller from the token. A read by an admin whose person cannot be resolved goes
    on without one: an admin reads any correction, so only a filer match is lost."""
    admin = await record_writes.maintainer(org, namespace)
    person: str | None
    try:
        person = await record_writes.person(org)
    except (AuthInsufficientError, BackendUnavailableError):
        if not (reads and admin):
            raise
        person = None
    if person == "":
        # With no token the single user is the person the row rests on, so its erasure
        # finds it.
        person = single_user_subject()
    return Caller(_token_opener(), person, admin)


async def handle_knowledge_corrections_open(
    input: KnowledgeCorrectionsOpenInput,
) -> KnowledgeCorrectionsOpenOutput:
    # The fleet and the body are checked before the directory names the caller's person.
    await _admit(input)
    return await _open(input, await token_caller(input.org, input.namespace, reads=False))


async def handle_knowledge_corrections_get(
    input: KnowledgeCorrectionsGetInput,
) -> KnowledgeCorrectionsGetOutput:
    # The caller is resolved before the read, so a refusal never says whether the id exists.
    caller = await token_caller(input.org, input.namespace, reads=True)
    return await read_correction(input.org, input.namespace, input.correction_id, caller)


async def handle_knowledge_corrections_list(
    input: KnowledgeCorrectionsListInput,
) -> KnowledgeCorrectionsListOutput:
    # A listing matches the principal alone: no directory read names the caller's person.
    admin = await record_writes.maintainer(input.org, input.namespace)
    return await list_corrections(input, Caller(_token_opener(), None, admin))


async def handle_knowledge_corrections_cancel(
    input: KnowledgeCorrectionsCancelInput,
) -> KnowledgeCorrectionsCancelOutput:
    # The fleet and the reason are checked before the directory names the caller's person.
    await record_writes.require_rollout(every_replica_stores_corrections, "corrections")
    reason = screened(input.reason, "reason")
    caller = await token_caller(input.org, input.namespace, reads=False)
    return await cancel_correction(input.org, input.namespace, input.correction_id, reason, caller)


async def handle_knowledge_corrections_checkpoint(
    input: KnowledgeCorrectionsCheckpointInput,
) -> KnowledgeCorrectionsCheckpointOutput:
    # The fleet and the body are checked before the directory names the caller's person.
    asked = await _admit_stage(input)
    caller = await token_caller(input.org, input.namespace, reads=False)
    # A request never states who measured its cost: the op stores it as reported.
    return await _checkpoint(input, asked, caller, rules.COST_REPORTED)


async def handle_knowledge_corrections_close(
    input: KnowledgeCorrectionsCloseInput,
) -> KnowledgeCorrectionsCloseOutput:
    # The fleet and the reason are checked before the directory names the caller's person.
    await record_writes.require_rollout(every_replica_stores_corrections, "corrections")
    reason = screened(input.reason, "reason")
    if (input.result == plan_rules.RESULT) != (input.plan is not None):
        raise ValidationError("`plan` goes with the result awaiting_review, and only with it")
    plan = None if input.plan is None else plans.asked(input.org, input.namespace, input.plan)
    caller = await token_caller(input.org, input.namespace, reads=False)
    return await close_correction(
        input.org, input.namespace, input.correction_id, input.result, reason, caller, plan
    )
