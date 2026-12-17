"""Fact proposals: list them with their graded
evidence, and accept or reject them.

A proposal is written with `memory.set(proposed=true)`; the read path serves
it only under `include_proposed`. `memory.proposals` answers "which facts are
on trial and how are they doing": each row carries the graded runs that
relied on it (from `run.grade`), the self-reported usage counters, what the
namespace owner's policy thresholds say (`ready`), `advice` with the reasons
for it: advice, not a decision, the state of the checks of the regression suite
that covers its key (`checks`), for text a copy rule's run wrote the namespace and
the rule it came from (`copied_from`, `copy_rule`), for a proposal written with
`citations` their verdicts as the caller's own check reads them (`citation_check`),
where its writer said the text came from and whether the caller can still read that
source (`source`), and the other keys under which a pending proposal holds the same
text (`same_text_keys`).
`memory.proposal_decide`
takes an administrator's decision; acceptance requires an authenticated human independent
of the proposer, and satisfied checks where the suite that covers the key is required.
In a namespace that is the caller's own, a writer also keeps, drops and reopens the
session memories it wrote. An automatic policy may reject, but cannot accept.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.memory.domain.memory_stage import MemoryStage, SaidBy
from server.memory.domain.proposal_policy import ProposalPolicy
from server.memory.domain.provenance import SourceState


class MemoryProposalsInput(BaseModel):
    org: str
    namespace: str
    # Narrow the listing: a key prefix (`lesson_`), any-match tags.
    prefix: str = Field(default="", max_length=256)
    # Only proposals carrying any of these tags; empty = no tag filter.
    tags: list[str] = Field(default_factory=list, max_length=20)
    # Only pending proposals under these keys, cut by `limit` like any listing; empty lists
    # every proposal.
    memory_keys: list[Annotated[str, Field(min_length=1)]] = Field(
        default_factory=list, max_length=500
    )
    # `ready` keeps only proposals with enough passes for a person to review
    # (`accept`) or at the fail limit (`reject`); "" lists every proposal.
    only: Literal["", "ready"] = ""
    # At most this many proposals returned, from the end `order` names.
    limit: int = Field(default=50, ge=1, le=500)
    # Which end of the queue is listed first: `newest` (the default) or `oldest`, the
    # proposals that waited longest; both go by first write, to the second, then by id in
    # the same direction. Past the scan cap one call reads that end only, and `cursor`
    # reads on. `count_only` counts the same rows either way.
    order: Literal["newest", "oldest"] = "newest"
    # The `next_cursor` of the answer before, to read the page after it. Send it with the
    # same `order`, `only`, `prefix`, `tags` and `memory_keys`; `limit` may change. Empty
    # (the default) reads the first page.
    cursor: str = Field(default="", max_length=512)
    # Answer `total`, the exact number of pending proposals that match prefix, tags and
    # memory_keys, and the namespace's `policy`, with no proposal or graded count read;
    # default off.
    count_only: bool = False
    # Only the session memories waiting for the caller's review: captures (`source_class`
    # extracted, a session id) still proposed. In a namespace that is the caller's own
    # (namespace.get `own`), every capture in it for the single user or a person with
    # ADMIN on it; otherwise the captures the caller wrote. Default false.
    mine: bool = False
    # With mine: when the caller was last offered a review, in an earlier session. With
    # count_only, `expiring_3d` counts the waiting session memories last written before it
    # that the expiry rule drops within 3 days; on a page, each such proposal has
    # `expiring`. UTC; a later instant counts as now. None (the default): none is expiring.
    offered_before: datetime | None = None
    # With count_only and mine: also count `corrected_7d` (one more read). Default false.
    corrected: bool = False


class ProposalAdviceReason(BaseModel):
    # What holds for the proposal: `policy_ready`, `policy_reject`, `contradicts_fact`,
    # `harm_reported`, `usage_unread`, `sensitive`, `checks_required`, `policy_unmet`,
    # `untested`, `stale`, `proposal_changed`, `source_unavailable` or
    # `same_text_pending`. A client shows a code it does not know by its title.
    code: str
    # The words for it, at most 30 characters.
    title: str


class ProposalChecks(BaseModel):
    # The regression suite that covers the proposal's key, and its current revision.
    suite: str
    revision: int
    # `satisfied`, `failed` and `missing` describe the newest result set for this content
    # at the current revision; `missing` is also the state when the key has no result
    # set, and `outdated` when its only sets are for other content or an earlier revision.
    state: Literal["satisfied", "failed", "missing", "outdated"]
    # Cases of the deciding set by their outcome with this content; zeros without one.
    passed: int
    failed: int
    unavailable: int
    # True when the suite is required: `memory.proposal_decide` then accepts the proposal
    # only in the state `satisfied`.
    required: bool = False


class CitedDocument(BaseModel):
    # The namespace that holds the cited document, and the document's address.
    namespace: str
    key: str
    # The revision the proposal cites.
    revision: int
    # What the caller's check read for the citations to this revision: `found`,
    # `not_in_cited_revision`, or `unchecked` when the cited revision was replaced
    # (`superseded`) or its text is too large to compare (`too_large`).
    verdict: Literal["found", "not_in_cited_revision", "unchecked"]
    reason: str = ""
    # Citations to this revision that did not read `found` when the proposal was written.
    missed: int = 0


class ProposalCitationCheck(BaseModel):
    # False when no check ran for this row; `reason` then says why.
    checked: bool
    # "" when checked; `over_budget` (the rows before it used the check's 50 citations:
    # list the proposal alone by `memory_keys`) or `unavailable` (the check failed, or
    # the listing did not read the proposal's text: list it again).
    reason: str = ""
    # The proposal's citations by verdict, checked now under the caller's token: always
    # `found`, `not_in_cited_revision` and `unchecked` when checked. A citation that did
    # not read `found` when the proposal was written counts as `not_in_cited_revision`.
    verdict_counts: dict[str, int] = Field(default_factory=dict)
    # The citations by each reason that occurred, as `knowledge.citations.check` names
    # them.
    reason_counts: dict[str, int] = Field(default_factory=dict)
    # What the verdicts mean and do not mean; the fixed text of
    # `knowledge.citations.check`.
    note: str = ""
    # One entry per cited document the caller's check read. A document the caller
    # cannot read, an absent one and one the check did not reach are counted above and
    # not named here.
    documents: list[CitedDocument] = Field(default_factory=list)


class ProposalSource(BaseModel):
    """Where the proposal's writer said its text came from. Loom stores the trace a
    write carried and does not verify that the text came from it."""

    # The class the server stamped on the row: `asserted`, `extracted`, `observed`,
    # `derived`, `imported` or `external`; "" for a row with none.
    source_class: str = ""
    # What the trace names: `conversation`, `learning`, `run`, `contrast` (two sessions
    # compared), `document`, `extracted`, `observed`, `consolidated`, `app` (an
    # application's own `<scheme>://` trace), `other`, or `manual` for a row with no trace.
    kind: str = ""
    # The ids the trace names, in its order: a thread, a candidate, a run, two sessions
    # or a document address. Empty unless `state` is `readable`.
    refs: list[str] = Field(default_factory=list, max_length=2)
    # `readable`: the caller can read every id of `refs`. `unavailable`: at least one
    # does not exist or the caller may not read it; the two are not told apart.
    # `none`: the kind has nothing Loom can look up, or the trace names no id.
    # `not_recorded`: the row has no trace. "" when the state could not be read
    # (`degraded` then names `sources_unread`).
    state: SourceState = ""


# The replaced memories a proposal names (`MemoryProposal.replaces`).
REPLACES_SHOWN = 5


class ReplacedMemory(BaseModel):
    memory_id: str
    # The stored content hash; "" for a high row.
    content_sha256: str = ""
    # The first 400 characters of the value; "" for a high row.
    value_preview: str = ""
    # Pinned, locked or a definition: a keep cannot supersede it, so it is flagged beside
    # the kept memory; revise it with the kept text instead (memory.update_by_id).
    by_edit: bool = False
    # The tags to send when revising it with the kept or the user's text
    # (memory.update_by_id `tags`): its own tags and the session memory's roles joined
    # with the user's, without decision:proposed. [] for a high row, which is never
    # revised.
    kept_tags: list[str] = Field(default_factory=list)


class MemoryProposal(BaseModel):
    memory_key: str
    memory_id: str
    # The stored content hash; "" for a high row, whose hash comes with its value
    # (memory.get_by_id).
    content_sha256: str = ""
    agent: str = ""
    # Who proposed it, as the server stamped the row: `human:<subject>` or
    # `process:<subject>` from the writer's token, or a pipeline's own actor
    # (`process:session_contrast`) for a proposal the server wrote. `agent` is the label
    # the writing client sent.
    actor: str = ""
    memory_type: str = ""
    # The first 400 characters of the value; "" for a high row, read by key (memory.get),
    # and for a row whose text the listing did not read, whose `citation_check` then
    # says `unavailable`.
    value_preview: str = ""
    # Sensitivity tier ('' | low | medium | high).
    sensitivity: str = ""
    tags: list[str] = Field(default_factory=list)
    created_at: str = ""
    # Graded runs that relied on its current text (run.complete memories_used +
    # run.grade): the runs that named its key and started at or after that text was
    # first written.
    graded_passes: int = 0
    # Failed graded runs that relied on its current text.
    graded_fails: int = 0
    # The newest grade among the runs of its current text; "" when none counts.
    last_graded_at: str = ""
    # Graded runs that relied on the key and started before the proposal's current text
    # was written. They count toward neither `graded_passes` nor `graded_fails`.
    graded_set_aside: int = 0
    # Self-reported usage (run.complete / memory.outcome counters).
    used_count: int = 0
    harm_count: int = 0
    # How often its text was said: 1, plus each time a session said it again (an exact
    # repeat folded into it, from the usage totals' evidence count). 0 when the counts
    # were not read.
    seen_count: int = 0
    # What the policy thresholds say: `accept` = enough passes for a person to review,
    # `reject` = at the fail limit, "" = neither.
    ready: Literal["", "accept", "reject"] = ""
    # A contradiction recorded on trial (surfaced when accepted).
    conflict_with: list[str] = Field(default_factory=list)
    # `ready`, with `accept` emptied by a recorded conflict, a harm report, unread usage
    # counters, a `high` row or required checks that are not satisfied; `reject` only at
    # the policy's fail limit. Advice, not a decision: it changes nothing
    # `memory.proposal_decide` allows.
    advice: Literal["", "accept", "reject"] = ""
    # Why, in a fixed order: what decides, what blocks an acceptance, what informs. Never
    # empty on a listed proposal.
    advice_reasons: list[ProposalAdviceReason] = Field(default_factory=list)
    # The covering suite's state for this content, as `knowledge.suites.results` answers
    # it for the row's stored hash; a `high` row lists it too. None when no regression
    # suite covers the key, when the checks could not be read (`degraded` then names
    # `checks_unread`), and for a token narrowed below the namespace.
    checks: ProposalChecks | None = None
    # The namespace a copy rule's run copied the proposal's text from, as stored on its
    # row. "" for a proposal no rule's run wrote, and for text proposed again or revised
    # at the key of a run's proposal.
    copied_from: str = ""
    # `<rule_id>@<revision>` of the copy rule whose run wrote the proposal's text. Set
    # and "" with `copied_from`.
    copy_rule: str = ""
    # The proposal's citations, checked now under the caller's token. None for a
    # proposal that cites nothing and for a `high` row; a proposal whose text the
    # listing did not read answers `unavailable`, never None. Advice for the reviewer:
    # it changes no `advice` and nothing `memory.proposal_decide` allows.
    citation_check: ProposalCitationCheck | None = None
    # The source the proposal's writer stated and whether the caller can read it now. A
    # `high` row lists it too: a reference is an id, never content. It changes no
    # `advice`.
    source: ProposalSource | None = None
    # Up to five other keys, in key order, under which a pending proposal the caller can
    # read holds the same stored text. Empty for a `high` row, when no other key holds
    # it, and when the comparison could not be read, which `degraded` names as
    # `same_text_unread`.
    same_text_keys: list[str] = Field(default_factory=list)
    # How many other keys hold the same text, also past the five listed.
    same_text_total: int = 0
    # With mine: the tags a keep of it stores, and an edit of it should send (its tags
    # without decision:proposed, its roles joined with the user's).
    kept_tags: list[str] = Field(default_factory=list)
    # On a session memory, in a namespace that is the caller's own: the live memories its
    # writer wrote under the key it was captured over (or a sibling of it) that keeping
    # it replaces: each superseded and restorable, except a `by_edit` one, which the keep
    # flags and only an edit replaces. One retired since stands for the memory that
    # replaced it. At most `REPLACES_SHOWN`; `replaces_total` counts them all.
    replaces: list[ReplacedMemory] = Field(default_factory=list, max_length=REPLACES_SHOWN)
    replaces_total: int = 0
    # How many memories accepting it flags as conflicting beside it. On a session memory
    # in a namespace that is the caller's own: the live or waiting memories it does not
    # replace (another writer's, another key's, or a `by_edit` one). On any other
    # proposal: those of its `conflict_with` still live or waiting.
    flagged_total: int = 0
    # With mine and offered_before: last written before it, and dropped by the expiry rule
    # within 3 days.
    expiring: bool = False
    # Who said it, from its `source_role:` tags, as on memory.get; "" for a row with none.
    said_by: SaidBy = ""
    # decided | undecided | "", from its tags, type, pin and attestation, as on memory.get.
    stage: MemoryStage = ""
    # The one parenthetical a printed line carries before its text, `(undecided)` or
    # `(undecided, said=assistant)`; "" for none. The answer's `legend` explains it.
    label: str = ""


class MemoryProposalsOutput(BaseModel):
    # The proposals in scope, in the asked `order` (newest first by default), with graded
    # counts and `ready`.
    proposals: list[MemoryProposal] = Field(default_factory=list)
    # Proposals in scope from the cursor's position on, before `only` and `limit`, up to
    # the scan cap; exact with `count_only`.
    total: int = 0
    # Send as `cursor` to read the next page. Empty when the queue ended.
    next_cursor: str = ""
    # The namespace's proposal policy: `mode` (manual / auto) and thresholds.
    policy: ProposalPolicy = Field(default_factory=ProposalPolicy)
    # With count_only and mine: the waiting session memories `mine` counts that were last
    # written before offered_before and are dropped by the expiry rule within 3 days. 0
    # otherwise.
    expiring_3d: int = 0
    # With count_only, mine and corrected: the session memories `mine` covers that were
    # deleted in this namespace in the last 7 days. 0 otherwise.
    corrected_7d: int = 0
    # With mine: the deployment's memory_capture_proposal_ttl_days, the days an offered
    # session memory waits before it is dropped. 0 otherwise.
    capture_ttl_days: int = 0
    # One line explaining the labels the page's proposals carry; "" when none carries one.
    legend: str = ""


class MemoryProposalDecideInput(BaseModel):
    org: str
    namespace: str
    # Keys of the proposals to decide, one pending row per key; a key that is not a
    # proposal is left as is and reported.
    memory_keys: list[str] = Field(min_length=1, max_length=500)
    # `accept` makes each proposal live (`active`, or `conflicted` when contradicted
    # on trial); `reject` sets it `rejected`; `reopen` sets a rejected proposal waiting
    # again.
    decision: Literal["accept", "reject", "reopen"]
    # Binds the decision to the text the reviewer read: for each key the
    # `content_sha256` of that read, from `memory.get_by_id` to accept, from it or from
    # `memory.proposals` to reject; a reopen names the hash the proposal held when it was
    # rejected (the `content_sha256` the listing served). A key with no hash is left
    # undecided (`hash_required`); among several rows of a key, the hash names the one.
    approved_sha256: dict[str, str] = Field(default_factory=dict, max_length=500, fail_fast=True)
    # Why; stored as the rejection reason on `reject` ("proposal rejected" when empty).
    reason: str = Field(default="", max_length=512)


class MemoryProposalDecision(BaseModel):
    memory_key: str
    decided: bool
    # The row's status after the call ('' = no such key); `proposed` after a reopen.
    status: str = ""
    # Why the key was left as it is, as a sentence; "" when decided.
    reason: str = ""
    # The same as a word: "" when decided, else `not_found`, `not_proposed`,
    # `hash_required`, `changed` (the hash names no pending row of the key), `ambiguous`
    # (several pending rows match), `not_independent` (the reviewer proposed it, and the
    # namespace's review rule is on or the call is not the reviewer's own),
    # `proposer_unknown`, `value_refused` (an earlier deletion refuses the text, which
    # no decision writes), `checks_required` (the suite that covers the key is required
    # and its checks are not satisfied for this content), `not_writer` (outside an
    # administrator's review, a caller decides only the session memories it wrote, in a
    # namespace that is its own) or `not_rejected` (a reopen found no rejected proposal
    # under the key). A client shows a code it does not know by `reason`.
    code: str = ""
    # The row decided or judged; "" when the key named none.
    memory_id: str = ""
    # True when the reviewer accepted a proposal they made, which the namespace's review
    # rule `off` allows from the dashboard, the CLI or an SDK, never over an agent's tool
    # connection. Such an acceptance records no verifier, and its audit row says
    # `self_accepted`.
    self_accepted: bool = False
    # The accepted row's citations, checked after the decision under the caller's
    # token. None for a rejection, a key left undecided and a row that cites nothing.
    # It reports; it holds no acceptance back.
    citation_check: ProposalCitationCheck | None = None


class MemoryProposalDecideOutput(BaseModel):
    # How many keys were decided.
    decided: int = 0
    # One entry per key: decided or not, its status after, why not, and the row.
    results: list[MemoryProposalDecision] = Field(default_factory=list)
