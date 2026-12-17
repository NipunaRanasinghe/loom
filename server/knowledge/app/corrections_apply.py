"""`knowledge.corrections.apply`: an independent admin accepts a change plan by its hash.

The reviewer administers the namespace, signs in under their own name, did not prepare
the plan and filed no report an item rests on alone: the rule of a memory proposal
(`server.identity.app.reviewers`). They name the plan's hash, so they approve the text
they read. Under the correction's claim each item is published through its record's
own path as the reviewer's own write, under the target row's identity, with the
correction and the item as its trace, and its outcome is stored before the next item
begins: a memory item through `memory.set`; a definition item through `memory.set` and
then the promotion that names the written hash; a procedure item through
`procedure.revise`.

Nothing is published twice. Before any judgment the head of every item that has no
`applied` outcome is read: one that carries the item's trace and the hash of its value
is this plan's own write, and is recorded; a definition is recorded only when the shared
layer holds that content, and is promoted otherwise; a procedure that serves the item's
graph is recorded. The targets and the citations of the rest are then checked again
under the reviewer's token, all of them before any of their writes: a moved target or an
edited source stores the plan `stale`, which is final.

After the items, under the same claim, each report the plan resolves gets its line. A
report every listing item of which is applied is resolved by the report record's own
update, as the reviewer, on the revision its item published; the record decides whether
that revision is the one readers are served, and a resolve it refuses leaves the report
open with the record's code. Nothing here writes a report. The plan is `applied` once
every item is applied and every line is resolved or dismissed; a repeat of the accept
settles the lines still open. Rules live in `server.knowledge.domain.correction_plan`
(docs/architecture/corrections.md).
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from functools import partial
from types import SimpleNamespace
from typing import Any

from fastapi import HTTPException

from server.core import leases
from server.core.errors import (
    AuthInsufficientError,
    LoomServerError,
    OverloadedError,
    PreconditionFailedError,
)
from server.core.hashing import served_content_sha256
from server.identity.app.reviewers import NotAReviewer, reviewer_subjects
from server.knowledge.api.models_corrections import (
    KnowledgeCorrectionsApplyInput,
    KnowledgeCorrectionsApplyOutput,
)
from server.knowledge.api.models_reports import KnowledgeReportsUpdateInput
from server.knowledge.app import citation_passage, corrections, record_writes, report_refs
from server.knowledge.app import correction_plan as plans
from server.knowledge.domain import citation_pointer
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections as corrections_store
from server.memory.api.models_crud import MemoryGetOutput
from server.memory.api.models_lifecycle import MemoryPromoteInput
from server.memory.api.models_procedure import ProcedureReviseInput
from server.memory.app.provenance import deciding_actor
from server.memory.domain.delete_marks import correction_trace
from server.memory.domain.grounding import CITED
from server.memory.domain.procedure_graph import graph_digest
from server.memory.domain.provenance import pipeline_actor
from server.observability import audit

log = logging.getLogger(__name__)

# One accept holds the correction's claim for the resume read, the recheck, every item's
# write and outcome and the reports' lines: ten items, each one memory write and one row
# version, with one promotion for a definition; then ten reports, each one read of what
# its item published and one report write, and one row version for their lines.
CLAIM_TTL_S = 120.0  # not a setting: one accept's bound, not a capacity
CLAIM_WAIT_S = 5.0  # not a setting: how long a second reviewer waits their turn

# Whether the accept in flight is the single user's, whose independence of the plan's
# authors is waived (`reviewers.Reviewer.single_user`): each audit row it writes says so.
_SINGLE_USER: ContextVar[bool] = ContextVar("loom_correction_single_user", default=False)


def _waiver() -> dict[str, Any]:
    """`single_user: true` for an audit row of the single user's accept, else nothing."""
    return {"single_user": True} if _SINGLE_USER.get() else {}


def apply_audit_subject(input: KnowledgeCorrectionsApplyInput, response: Any) -> dict[str, Any]:
    """The accept's own audit row: its input (`audit.input_subject`), and `single_user`
    for an accept by the one user of a single-user server, which no independent person
    reviewed."""
    return {**audit.input_subject(input), **_waiver()}


# Why a caller may not accept, by the reason code `get` serves in `action_reasons`.
_WHO = {
    "signed_out": "a plan is accepted by a signed-in person",
    "service_account": "a plan is accepted by a person, not a service account",
    "role": "a plan is accepted by an admin of the namespace",
    "actor": "a plan is accepted by someone who did not prepare it",
    "filer": "a plan that rests on your own report is accepted by someone else",
}
# What a row a `revise` writes carries over from the row it changes.
_CARRIED = (
    "agent",
    "user_id",
    "session_id",
    "memory_type",
    "tags",
    "entities",
    "confidence",
    "char_limit",
    "pinned",
    "valid_at",
    "valid_to",
)


def _not_a_reviewer(reason: str) -> AuthInsufficientError:
    return AuthInsufficientError(_WHO[reason], reason=reason)


def _check_plan(row: dict[str, Any], approved_sha256: str) -> None:
    """Refuses a plan that takes no decision with its state and the outcomes it holds,
    and a hash that is not the stored plan's with the current one."""
    if not rules.decidable(row):
        named = {"plan_state": row["plan_state"]} if row["plan_state"] else {}
        raise PreconditionFailedError(
            "the correction holds no plan that awaits review",
            reason="state",
            state=row["state"],
            outcomes=[o.model_dump(mode="json") for o in corrections.served_outcomes(row)],
            **named,
        )
    if approved_sha256 != row["plan_sha256"]:
        raise PreconditionFailedError(
            "approved_sha256 is not the plan's hash; read the plan again",
            reason="plan_sha256",
            current_sha256=row["plan_sha256"],
        )


class _Refused(Exception):
    """The path that publishes an item refused it; `outcome` is what the plan stores."""

    def __init__(self, outcome: dict[str, Any]) -> None:
        super().__init__(outcome["code"])
        self.outcome = outcome


def _own_write(correction_id: str, item: dict[str, Any], head: MemoryGetOutput) -> bool:
    """Whether `head` is the row this plan published for `item`: it carries the item's
    trace and the hash of the item's value. An update that keeps the row's text keeps the
    trace; the hash holds the match to the plan's own text. A procedure is the item's
    when it serves the item's graph, whoever revised it to that graph."""
    if item["value"] is None:
        return False
    if item["action"] == plan_rules.PROCEDURE:
        return plans.serving_digest(head) == graph_digest(plans.proposed_graph(item))
    return head.source_trace == correction_trace(
        correction_id, item["item"]
    ) and head.content_sha256 == served_content_sha256(item["value"])


def _applied(item: dict[str, Any], written: Any, **promotion: Any) -> dict[str, Any]:
    """The `applied` outcome of an item `written` as a memory row; `promotion` holds
    what a definition item's promotion adds."""
    return plan_rules.outcome(
        item["item"],
        plan_rules.ITEM_APPLIED,
        memory_id=str(written.memory_id),
        version=int(written.version or 0),
        content_sha256=str(written.content_sha256),
        **promotion,
    )


def _revised(
    item: dict[str, Any], *, version: int, revision: int, digest: str, under_test: bool
) -> dict[str, Any]:
    """The `applied` outcome of a procedure item: the row version and the revision that
    serve its graph, and whether that revision is under test."""
    return plan_rules.outcome(
        item["item"],
        plan_rules.ITEM_APPLIED,
        version=version,
        memory_key=item["target"]["memory_key"],
        revision=revision,
        digest=digest,
        under_test=under_test,
    )


async def _found_again(
    row: dict[str, Any], item: dict[str, Any], head: MemoryGetOutput | None
) -> tuple[dict[str, Any] | None, bool]:
    """The resume read of one item: (its `applied` outcome when this plan already
    published it, whether its row is written and only its promotion is left). A
    definition's row is published once the shared layer holds its content."""
    from server.memory.app import definition_review
    from server.memory.app.procedure_evolve import pending_revision

    if head is None or not _own_write(row["correction_id"], item, head):
        return None, False
    if item["action"] == plan_rules.PROCEDURE:
        value: dict[str, Any] = dict(head.value)  # type: ignore[arg-type]
        return _revised(
            item,
            version=int(head.version or 0),
            revision=int(value.get("revision") or 1),
            digest=graph_digest(plans.proposed_graph(item)),
            under_test=pending_revision(value) is not None,
        ), False
    if not plan_rules.is_definition(item["target"]):
        return _applied(item, head), False
    served = await definition_review.shared_holds(
        row["org"], row["namespace"], item["target"]["memory_key"], str(head.content_sha256)
    )
    # The accept that promoted stopped before it stored the outcome: its event is not known.
    return (
        (_applied(item, head, promoted=True, promotion_event=""), False) if served else (None, True)
    )


async def _store(
    row: dict[str, Any],
    caller: corrections.Caller,
    started_s: int,
    results: Sequence[dict[str, Any]],
    lines: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """The next version of `row` with `results`, items' outcomes, stored, and with
    `lines` in place of the reports' lines when given: the plan's state and applied
    count follow them, and `decided_by` is the reviewer whose accept stores them, as a
    cancel stores its person: the version's writer is the person its erasure finds.
    Under the Postgres authority a head another writer changed since `row` means the
    claim expired: the accept is cut off, as a claim past its lifetime is."""
    items = plan_rules.stored_items(row["plan"])
    order = [item["item"] for item in items]
    outcomes = json.loads(row["outcomes"])
    for result in results:
        outcomes = plan_rules.with_outcome(outcomes, result, order)
    if lines is not None:
        outcomes = plan_rules.with_lines(outcomes, lines)
    state, applied = plan_rules.plan_state_after(
        len(order), outcomes, plan_rules.named_reports(items)
    )
    changed = {
        **row,
        "version": int(row["version"]) + 1,
        "outcomes": json.dumps(outcomes),
        "plan_state": state,
        "applied_items": applied,
        "decided_by": caller.person or "-",
        "updated_at": corrections.now_ms(),
    }
    changed = record_writes.stamped(changed, caller.opener)
    people = {*changed["people"], changed["decided_by"]}
    try:
        await corrections.write_version(changed, started_s, people, read=row)
    except corrections.HeadMoved:
        raise leases.ClaimExpired("another change of the correction landed first") from None
    return changed


def _judged(
    remaining: Sequence[tuple[dict[str, Any], MemoryGetOutput | None]],
    checks: dict[str, list[citation_passage.Passage]],
) -> list[dict[str, Any]]:
    """The recheck of the items still to publish, all of it before any of their writes:
    the `stale` outcome of each item whose target moved or whose source changed. Refuses
    with 403 an item one of whose citations the reviewer's check could not read, naming
    the item and never the document, and with 503 a check that ran out of budget: the
    plan is as the resume read left it after either."""
    stale = []
    for item, head in remaining:
        answers = [(c.answer.verdict, c.answer.reason) for c in checks[item["item"]]]
        kinds = {plan_rules.citation_blocks(*answer)[0] for answer in answers}
        if "unreadable" in kinds:
            raise AuthInsufficientError(
                f"item {item['item']!r} cites a document you cannot read; a reviewer who "
                "reads it accepts the plan",
                reason="citation_unreadable",
                item=item["item"],
            )
        if "over_budget" in kinds:
            raise OverloadedError("the citations could not all be checked; retry", retry_after_s=5)
        at: dict[str, Any] | None
        if item["action"] == plan_rules.PROCEDURE:
            serving = plans.serving_digest(head)
            at = None if serving is None else {"graph_digest": serving}
        elif head is None:
            at = None
        else:
            at = {"version": head.version, "content_sha256": head.content_sha256}
        why = plan_rules.stale_reason(item, at, answers)
        if why:
            stale.append(plan_rules.outcome(item["item"], plan_rules.ITEM_STALE, reason=why))
    return stale


def _refusal(status: int, code: str, reason: str, item: dict[str, Any]) -> dict[str, Any] | None:
    """The `refused` outcome of a write the memory path refused; None for an error that
    is no refusal (a store failure, a timeout, a rate limit), which ends the call."""
    if not 400 <= status < 500 or status in (408, 429):
        return None
    return plan_rules.outcome(item["item"], plan_rules.ITEM_REFUSED, code=code, reason=reason)


@contextmanager
def _refusals(item: dict[str, Any]) -> Iterator[None]:
    """Raises as `_Refused`, with the item's `refused` outcome, a refusal of the call
    made inside; an error that is no refusal leaves as it is."""
    try:
        yield
    except LoomServerError as e:
        refused = _refusal(e.status_code, e.code, str(e.extra.get("reason") or ""), item)
        if refused is None:
            raise
        raise _Refused(refused) from e
    except HTTPException as e:
        detail: dict[str, Any] = e.detail if isinstance(e.detail, dict) else {}
        # The code alone: a blacklist refusal's `reason` is the pattern author's words.
        refused = _refusal(e.status_code, str(detail.get("code") or ""), "", item)
        if refused is None or not refused["code"]:
            raise
        raise _Refused(refused) from e


async def _promote(row: dict[str, Any], item: dict[str, Any], written: Any) -> dict[str, Any]:
    """Promote the definition row `written` for `item`, naming the hash of the written
    content, as the review of a definition draft promotes one, and answer the item's
    outcome: `applied` once the promotion answered, `refused` with its code when it
    refused. The row stays either way, carrying the trace: the next accept promotes it."""
    from server.memory.app import promote

    org, namespace, key = row["org"], row["namespace"], item["target"]["memory_key"]
    approved = str(written.content_sha256)
    try:
        with _refusals(item):
            out = await promote.handle_memory_promote(
                MemoryPromoteInput(
                    org=org,
                    namespace=namespace,
                    agent="-",
                    memory_key=key,
                    approved_sha256=approved,
                    rationale=correction_trace(row["correction_id"], item["item"]),
                )
            )
    except _Refused as refused:
        return refused.outcome
    await audit.emit(
        "memory.promote",
        org=org,
        namespace=namespace,
        actor=deciding_actor(),
        request_id=out.promotion_event,
        subject={
            "memory_key": key,
            "promotion_event": out.promotion_event,
            "approved_sha256": approved,
            **_waiver(),
        },
    )
    return _applied(item, written, promoted=True, promotion_event=out.promotion_event)


async def _revise(row: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
    """Publish a procedure item as the reviewer's own `procedure.revise`, never forced,
    and answer its outcome. The revision's reason and the row version's trace name the
    correction and the item. The revision serves at once and stays under test until the
    procedure's own evaluation accepts it or restores the graph before it; a graph that
    withdraws the revision under test leaves none. The revision compares the item's
    digest on the read its write is conditioned on, so a procedure that serves another
    graph by then is refused `target_changed`: the next accept finds the moved target."""
    from server.memory.app.procedure_evolve import handle_procedure_revise

    target = item["target"]
    revision = ProcedureReviseInput(
        org=row["org"],
        namespace=row["namespace"],
        agent=target["agent"],
        user_id=target["user_id"],
        session_id=target["session_id"],
        memory_key=target["memory_key"],
        graph=item["value"],
        reason=correction_trace(row["correction_id"], item["item"]),
    )
    revision._trace = revision.reason
    revision._if_digest = target["graph_digest"]
    with _refusals(item):
        out = await handle_procedure_revise(revision)
    return _revised(
        item,
        version=out.version,
        revision=out.revision,
        digest=out.digest,
        under_test=out.outcome != "withdrawn",
    )


async def _publish(
    row: dict[str, Any], item: dict[str, Any], head: MemoryGetOutput | None
) -> dict[str, Any]:
    """Publish one item through its record's own path and answer its outcome: a
    procedure item as a revision; a definition item as the memory write and then its
    promotion, once the refusals a promotion makes before it writes have passed again;
    any other item as the memory write."""
    from server.memory.app import definition_review

    try:
        if item["action"] == plan_rules.PROCEDURE:
            return await _revise(row, item)
        if not plan_rules.is_definition(item["target"]):
            return _applied(item, await _write(row, item, head))
        with _refusals(item):
            await definition_review.preflight(
                row["org"], row["namespace"], item["target"]["memory_key"], item["value"]
            )
        return await _promote(row, item, await _write(row, item, head))
    except _Refused as refused:
        return refused.outcome


async def _write(row: dict[str, Any], item: dict[str, Any], head: MemoryGetOutput | None) -> Any:
    """Write one item as the reviewer's own `memory.set` and answer what it wrote. The
    row's `actor` is the reviewer, stamped by the server; its class is `derived`, since
    the reviewer did not write the text; its trace names the correction and the item;
    and it carries the item's references as its evidence, graded `cited`. A write
    answered as a merge into another key stored no row with the trace: it is refused."""
    from server.memory.app.write import handle_memory_set

    target = item["target"]
    existing = None
    if head is not None:
        carried = {field: getattr(head, field) for field in _CARRIED}
        existing = SimpleNamespace(memory_key=target["memory_key"], **carried)
    write = plans.item_write(row, item, existing, dry_run=False)
    references = plan_rules.references(item, row["namespace"])
    write.source_class = "derived"
    write.source_resource_id = str(references[0]["key"]) if references else ""
    write._trace = correction_trace(row["correction_id"], item["item"])
    if references:
        write._grounding = CITED
        write._evidence = citation_pointer.wrap(references)
    with _refusals(item):
        written = await handle_memory_set(write)
    if written.noop:
        raise _Refused(
            plan_rules.outcome(
                item["item"],
                plan_rules.ITEM_REFUSED,
                code=PreconditionFailedError.code,
                reason="already_stated",
            )
        )
    return written


def _open(report_id: str, reason: str, item: str = "") -> dict[str, Any]:
    return plan_rules.report_line(report_id, plan_rules.REPORT_OPEN, reason=reason, item=item)


async def _resolve(
    row: dict[str, Any],
    report: Mapping[str, Any],
    revision: int,
    added: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The line of one resolve, made by the report record's own update as the reviewer,
    on the report version read: `resolved` on `revision` when the record made it; `open`
    with the record's reason code when it refused the resolution with one; `open` as
    `resolve_failed`, logged, for anything else. A report about a target names
    `revision`. A report with no target names `added`, the target of the row its item
    added, and no revision: the record reads it. No failure leaves this function: the
    publication stands whatever its report's resolve does."""
    from server.knowledge.app.reports import handle_knowledge_reports_update

    ident = str(report["report_id"])
    update = KnowledgeReportsUpdateInput(
        org=row["org"],
        namespace=row["namespace"],
        report_id=ident,
        action="resolve",
        expected_version=int(report["version"]),
        resolution_revision="" if added else str(revision),
        resolution_kind="memory" if added else "",
        resolution_key=added["memory_key"] if added else "",
        resolution_agent=added["agent"] if added else "",
    )
    try:
        await handle_knowledge_reports_update(update)
    except LoomServerError as e:
        why = plan_rules.resolve_refusal(e.status_code, e.code, str(e.extra.get("reason") or ""))
        if why == "resolve_failed":
            log.warning(
                "correction %s: report %s was not resolved: %s", row["correction_id"], ident, e.code
            )
        return _open(ident, why)
    except Exception:  # a failed resolve leaves its report open and never fails the accept
        log.warning(
            "correction %s: report %s was not resolved", row["correction_id"], ident, exc_info=True
        )
        return _open(ident, "resolve_failed")
    # The update is an audited op: its in-process call leaves the row the transport writes.
    await audit.emit(
        "knowledge.reports.update",
        org=row["org"],
        namespace=row["namespace"],
        actor=deciding_actor(),
        subject={**audit.input_subject(update), **_waiver()},
    )
    return plan_rules.report_line(
        ident, plan_rules.REPORT_RESOLVED, resolution_revision=str(revision)
    )


async def _report_line(
    row: dict[str, Any],
    items: Sequence[dict[str, Any]],
    outcomes: Sequence[Mapping[str, Any]],
    ident: str,
    report: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """The line of one report every listing item of which is applied. `report` is the
    report as stored now, None when the reviewer reads none. One that is resolved or
    dismissed is settled as it is. Otherwise the item that fixes it must be applied and
    still be what readers are served: a procedure serves the item's graph with no
    revision under test, and is named at the row version read here, since each
    evaluation rewrites the row; a row added for a report with no target is still the
    head its outcome names. Then the report record resolves it."""
    from server.memory.app.procedure_evolve import pending_revision

    if report is None:
        return _open(ident, "resolve_failed")
    if report["state"] == plan_rules.REPORT_RESOLVED:
        return plan_rules.report_line(
            ident, plan_rules.REPORT_RESOLVED, resolution_revision=report["resolution_revision"]
        )
    if report["state"] == plan_rules.REPORT_DISMISSED:
        return plan_rules.report_line(ident, plan_rules.REPORT_DISMISSED)
    item = plan_rules.publishing_item(report, items)
    if item is None:
        log.warning("correction %s: no item fixes report %s", row["correction_id"], ident)
        return _open(ident, "resolve_failed")
    published = next(
        (o for o in plan_rules.item_outcomes(outcomes) if o["item"] == item["item"]), None
    )
    if published is None or published["state"] != plan_rules.ITEM_APPLIED:
        return _open(ident, "item_refused", item["item"])
    revision = int(published["version"])
    if item["action"] == plan_rules.PROCEDURE:
        head = await plans.exact_row(row, item["target"])
        serving = plans.serving_digest(head)
        under_test = (
            head is not None
            and serving is not None
            and pending_revision(dict(head.value)) is not None  # type: ignore[arg-type]
        )
        why = plan_rules.revision_reason(serving, published["digest"], under_test=under_test)
        if why or head is None:
            return _open(ident, why)
        revision = int(head.version or 0)
    if report["target_kind"]:
        return await _resolve(row, report, revision)
    head = await plans.exact_row(row, item["target"])
    if head is None or (head.memory_id, int(head.version or 0)) != (
        published["memory_id"],
        revision,
    ):
        return _open(ident, "not_served_revision")
    return await _resolve(row, report, revision, item["target"])


async def _settle_reports(
    row: dict[str, Any], caller: corrections.Caller, started_s: int
) -> dict[str, Any]:
    """The report phase of an accept, under its claim: one line for each report the plan
    resolves, in the order the plan first names them, stored in one row version after
    the last. A stored line that is resolved or dismissed is kept and nothing is read. A
    report one of whose listing items is not applied stays open on the first such item,
    unread. The rest are read as the reviewer in one statement and settled one at a
    time. A call stopped before the lines are stored loses nothing: the next accept
    reads each report's own state first, so none is resolved twice."""
    items = plan_rules.stored_items(row["plan"])
    named = plan_rules.named_reports(items)
    if not named:
        return row
    outcomes = json.loads(row["outcomes"])
    stored = {line["report_id"]: line for line in plan_rules.report_lines(outcomes)}
    lines: dict[str, dict[str, Any]] = {}
    for ident in named:
        if ident in stored and plan_rules.settled(stored[ident]):
            lines[ident] = stored[ident]
            continue
        refused = plan_rules.unapplied(plan_rules.listing(items, ident), outcomes)
        if refused:
            lines[ident] = _open(ident, "item_refused", refused)
    unread = [ident for ident in named if ident not in lines]
    reports = await report_refs.readable_reports(
        row["org"], row["namespace"], unread, admin=caller.admin, person=caller.person
    )
    for ident in unread:
        lines[ident] = await _report_line(row, items, outcomes, ident, reports.get(ident))
    settled = [lines[ident] for ident in named]
    if settled == plan_rules.report_lines(outcomes):
        # A repeat that changed no line stores no version.
        return row
    return await _store(row, caller, started_s, [], settled)


async def _accept(
    row: dict[str, Any], caller: corrections.Caller, started_s: int
) -> tuple[dict[str, Any], list[list[citation_passage.Passage]]]:
    """Under the claim: the resume read, which makes the promotion a written definition
    lacks; the recheck; each write with its outcome; then the reports' lines. Answers
    the row as last stored and the quote check made, per item of the plan."""
    org, namespace = row["org"], row["namespace"]
    items = plan_rules.stored_items(row["plan"])
    done = plan_rules.applied_names(json.loads(row["outcomes"]))
    todo = [item for item in items if item["item"] not in done]
    heads = await plans.each([partial(plans.exact_row, row, item["target"]) for item in todo])
    people = {*row["people"], caller.person or ""}
    # In plan order: the items this plan has not published, each with its head.
    pending = []
    for item, head in zip(todo, heads, strict=True):
        applied, written = await _found_again(row, item, head)
        if written:
            # The row this plan wrote is not judged again: its promotion is made here,
            # before a stale item of the plan can end the accept. An erasure reaching
            # the record refuses the outcome write, so it refuses the promotion too.
            await record_writes.refuse_erased(org, namespace, started_s, people)
            applied = await _promote(row, item, head)
        if applied is not None:
            row = await _store(row, caller, started_s, [applied])
        else:
            pending.append((item, head))
    held = [plan_rules.references(item, namespace) for item in items]
    made = iter(await citation_passage.passages(org, namespace, [r for refs in held for r in refs]))
    checks = [[next(made) for r in refs for _ in r["recheck"]] for refs in held]
    by_item = {item["item"]: own for item, own in zip(items, checks, strict=True)}
    stale = _judged(pending, by_item)
    if stale:
        row = await _store(row, caller, started_s, stale)
        raise PreconditionFailedError(
            "the plan is stale: a target or a cited document changed since it was written; "
            "open the next attempt",
            reason="stale",
            plan_state=plan_rules.STALE,
            items=[{"item": o["item"], "reason": o["reason"]} for o in stale],
        )
    # An erasure reaching the record refuses each outcome write: it refuses here too,
    # before the first item is published.
    if pending:
        await record_writes.refuse_erased(org, namespace, started_s, people)
    for item, head in pending:
        row = await _store(row, caller, started_s, [await _publish(row, item, head)])
    return await _settle_reports(row, caller, started_s), checks


async def handle_knowledge_corrections_apply(
    input: KnowledgeCorrectionsApplyInput,
) -> KnowledgeCorrectionsApplyOutput:
    await record_writes.require_rollout(corrections.every_replica_stores_corrections, "corrections")
    started_s = int(time.time())
    org, namespace, correction_id = input.org, input.namespace, input.correction_id
    try:
        reviewers = await reviewer_subjects(org, namespace, deciding_actor())
    except NotAReviewer as e:
        raise _not_a_reviewer(e.reason) from e
    _SINGLE_USER.set(reviewers.single_user)
    caller = await corrections.token_caller(org, namespace, reads=False)

    async def admitted() -> dict[str, Any]:
        """The correction as stored now, once the reviewer and the plan pass."""
        row = await corrections_store.latest(org, namespace, correction_id)
        if row is None:
            raise corrections.absent()
        refusal = await corrections.not_independent(row, reviewers, caller.person)
        if refusal:
            raise _not_a_reviewer(refusal)
        _check_plan(row, input.approved_sha256)
        return row

    await admitted()
    name = rules.claim_name(org, namespace, rules.base_of(correction_id))
    try:
        async with leases.holding(name, ttl_s=CLAIM_TTL_S, wait_s=CLAIM_WAIT_S) as held:
            if not held:
                raise OverloadedError(
                    "another change of this correction is running; retry", retry_after_s=1
                )
            # What the block judges is what its inserts replace. The reviewer is the
            # actor of each row the accept writes and of each promotion: the token's,
            # else the single user deciding from the HTTP op transport, whom no token
            # names (`deciding_actor`).
            with pipeline_actor(deciding_actor()):
                row, checks = await _accept(await admitted(), caller, started_s)
    except leases.ClaimExpired as e:
        # The outcomes stored so far stay; the same call goes on from the resume read.
        raise OverloadedError(
            "the accept ran out of its time; send it again to go on", retry_after_s=1
        ) from e
    return KnowledgeCorrectionsApplyOutput(
        correction=await corrections.served_to(row, caller, checks),
        outcomes=corrections.served_outcomes(row),
        reports=corrections.served_reports(row),
    )
