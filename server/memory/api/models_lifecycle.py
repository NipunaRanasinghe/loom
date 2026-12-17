"""memory.* lifecycle / promotion ops — promote, demote, reject, cross_promote, stack.

(memory.pin shares MemorySetInput/Output with memory.set and lives in memory_crud.)
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    model_serializer,
)

from server.core.past_time import Coverage
from server.memory.api.models_common import IdentityName, _Identity
from server.memory.api.models_kinds import KindStateOptional
from server.memory.api.models_trust import DecisionTrustOptional, without_unset_trust
from server.memory.domain.definition_check import LapseReason
from server.memory.domain.event_refs import EventFlag
from server.memory.domain.use_guidance import UseGuidance

# ============================================================
# memory.promote / memory.demote — shared memory plane
# ============================================================


class MemoryPromoteInput(BaseModel):
    """Promote a single source memory to the namespace's shared layer.

    The explicit, caller-driven path.
    """

    org: str
    namespace: str
    agent: str
    user_id: IdentityName = Field(default="-")
    session_id: IdentityName = Field(default="-")
    memory_key: str  # source key in loom.memory
    target_key: str | None = None  # default = memory_key
    # Why it was promoted; stored on the shared row and returned by memory.lineage.
    rationale: str = ""
    # Stored as the shared row's `promoted_by` (None records `explicit`); ignored for a
    # definition, whose promoter is the token's actor, and named in `ignored_args`.
    approver: str | None = None
    # Days (0–90) the promotion counts as reversible; memory.demote reports it.
    reversible_for_days: int = Field(default=7, ge=0, le=90)
    # On learnings.review-driven promotions (not for a definition, where it is named in
    # `ignored_args`), written to loom.shared.promoted_from_candidate_id so memory.lineage
    # resolves via an FK-style lookup. NULL for a direct caller.
    promoted_from_candidate_id: str | None = None
    # For a definition, the content hash it approves (the row's `content_sha256` as
    # memory.get serves it), required and checked; for any other row it is ignored and
    # named in `ignored_args`.
    approved_sha256: str | None = None


class MemoryPromoteOutput(BaseModel):
    # The key the shared row was written under (`target_key`, else the source key).
    shared_memory_key: str
    promotion_event: str  # UUID, also the audit_log request_id
    # End of the reversal window: now plus `reversible_for_days`.
    reversible_until: datetime
    # Fields the call sent that this promotion does not use: for a definition `approver`
    # and `promoted_from_candidate_id`, for any other row `approved_sha256`.
    ignored_args: list[str] = Field(default_factory=list)


class MemoryDemoteInput(BaseModel):
    org: str
    namespace: str
    # The shared memory to tombstone.
    memory_key: str
    # Why it was demoted; stored on the tombstone row (empty keeps the promotion's rationale).
    rationale: str = ""


class MemoryDemoteOutput(BaseModel):
    # False when the key has no live shared row; a demote outside the window still succeeds.
    demoted: bool
    was_reversible: bool  # whether within the reversal window
    # When the shared row and its embedding were tombstoned; None when nothing was demoted.
    tombstoned_at: datetime | None = None


# ============================================================
# memory.definitions.list — the shared definitions and whether each is governed
# ============================================================


class MemoryDefinitionsListInput(BaseModel):
    """The namespace's shared definitions and whether each is governed.

    The most recently promoted come first, with why a lapsed one lapsed and the names a
    governed one loses."""

    org: str
    namespace: str
    # A record time: the definitions the namespace shared then, each graded against its
    # source as it stood then. None = what is held now.
    known_as_of: datetime | None = None


class LostName(BaseModel):
    name: str  # as the definition writes it
    winner: str  # the key of the definition that holds it


class DefinitionEntry(BaseModel):
    memory_key: str
    promoted_at: datetime
    # Beyond the ceiling's most recently promoted: its source is not read and the fields
    # below stay empty.
    capped: bool = False
    term: str | None = None
    aliases: list[str] = Field(default_factory=list)
    # None for a capped entry.
    verdict: Literal["governed", "lapsed"] | None = None
    # Why a lapsed definition lapsed (docs/concepts/identities-and-namespaces.md).
    lapse_reason: LapseReason | None = None
    # The names a governed definition loses to another that holds them.
    lost: list[LostName] = Field(default_factory=list)


class MemoryDefinitionsListOutput(BaseModel):
    # How many live shared definitions the namespace holds, capped ones included.
    count: int
    # `memory_shared_definitions_max`.
    ceiling: int
    # At most twice the ceiling, the most recently promoted first.
    definitions: list[DefinitionEntry]
    # Set when `known_as_of` was sent: what the answer covers.
    coverage: Coverage | None = None


# ============================================================
# memory.definitions.disputes — the names whose current definitions differ
# ============================================================


class MemoryDefinitionsDisputesInput(BaseModel):
    """Names whose current definitions differ; none is preferred, so show both or ask which applies.

    Each name comes with the definitions that disagree. Only live definitions saved for
    the whole namespace (agent, user and session `-`) under a `definition/` key are
    compared. A dispute whose `state` is `alternatives` holds definitions that declare
    teams, products or periods that do not overlap in `applies_to`; one whose `state` is
    `allowed` holds definitions an administrator recorded as both applying; one whose
    `state` is `confirmed` holds definitions an administrator recorded as disagreeing,
    with nothing settled. The read writes nothing."""

    org: str
    namespace: str
    # A definition's term or one of its aliases, compared as names are (case and spacing
    # folded): only the dispute that holds it is returned. None returns every dispute.
    term: str | None = None


class DefinitionClaimReport(BaseModel):
    """An open correction request on a claim: a report (`knowledge.reports.submit`) about
    the claim's key at its current `content_sha256`. Its words and its reporter are read
    with `knowledge.reports.get`."""

    report_id: str
    # The report's kind and state, as the report operations name them.
    kind: str
    state: str
    updated_at: datetime


class DefinitionClaim(BaseModel):
    """One live namespace-wide definition that holds a disputed name."""

    memory_key: str
    memory_id: str
    version: int
    # The hash memory.promote takes as `approved_sha256`.
    content_sha256: str
    term: str  # as the definition writes it
    aliases: list[str] = Field(default_factory=list)  # as the definition writes them
    # The definition's `body`; None when it is not a string, and the definition is then
    # compared by its whole value.
    body: str | None = None
    # What the definition says it applies to, from its value's `applies_to`: the `team`,
    # the `product`, the period from `effective_from` to `effective_to` (days as
    # `YYYY-MM-DD`, both inclusive, either end open) and the `note` that gives the reason,
    # as written, trimmed; a blank one is left out. Two definitions are told apart by
    # teams, products or periods that do not overlap, never by the note. Empty when it
    # declares none, and when `applies_to_invalid` is true.
    applies_to: dict[str, str] = Field(default_factory=dict)
    # True when the definition's `applies_to` is not one the read accepts: it then
    # declares nothing and separates the definition from no other.
    applies_to_invalid: bool = False
    # Who wrote the current version: `human:<subject>` or `process:<subject>`.
    actor: str = ""
    # How the current version's content entered memory, as the row stores it.
    source_class: str = ""
    # The resource the current version was lifted from; '' when none.
    source_resource_id: str = ""
    # The open correction requests on this text the caller may read, newest change
    # first, at most twenty: every one for an administrator of the namespace, and for
    # anyone else the ones they filed. A request decides nothing about the dispute.
    reports: list[DefinitionClaimReport] = Field(default_factory=list)
    # True when the caller may read more requests on this text than `reports` lists.
    reports_incomplete: bool = False


class DefinitionException(BaseModel):
    """An administrator's recorded decision that two of a dispute's definitions both apply
    (`conflicts.resolve` with `allow`)."""

    # The two definitions' keys; `memory_key_a` sorts before `memory_key_b`.
    memory_key_a: str
    memory_key_b: str
    allowed_at: datetime
    # The actor of the token that recorded it.
    allowed_by: str
    reason: str
    # True while both definitions read as they did when the decision was recorded. False
    # once either was edited: the decision then allows nothing, and the pair is decided
    # again.
    current: bool


class DefinitionConfirmation(BaseModel):
    """An administrator's record that two of a dispute's definitions disagree
    (`conflicts.resolve` with `confirm`). It prefers neither and settles nothing."""

    # The two definitions' keys; `memory_key_a` sorts before `memory_key_b`.
    memory_key_a: str
    memory_key_b: str
    confirmed_at: datetime
    # The actor of the token that recorded it.
    confirmed_by: str
    reason: str
    # True while both definitions read as they did when the disagreement was confirmed.
    # False once either was edited: the confirmation then counts for nothing, and the
    # pair is looked at again.
    current: bool


class DefinitionDispute(BaseModel):
    # Every name (folded, sorted) exactly these definitions hold. A name is in at most one
    # dispute, so any of them is what `term` takes.
    names: list[str]
    # Two or more, by key; the order prefers none.
    claims: list[DefinitionClaim]
    # `alternatives` when every two claims whose texts differ both declare a `team` or a
    # `product` with different values (case and spacing folded), or both declare periods
    # that share no day: definitions for teams, products or periods that do not overlap,
    # so ask which applies. `allowed` when every two claims whose texts differ
    # are so separated or hold a current exception, and at least one pair holds one: an
    # administrator recorded that both apply, so show both. `confirmed` when every two
    # claims whose texts differ are so separated, hold a current exception or hold a
    # current confirmation, and at least one pair holds a confirmation: an administrator
    # looked and recorded that the definitions disagree, and nothing is settled.
    # `suspected` otherwise, and when the request's bound ended before every pair was
    # checked: the definitions may contradict each other, and no current record covers
    # every pair that differs.
    state: Literal["suspected", "alternatives", "allowed", "confirmed"] = "suspected"
    # The decisions that two of these claims both apply, by key. One that is not
    # `current` counts for nothing in `state`.
    exceptions: list[DefinitionException] = Field(default_factory=list)
    # The confirmations that two of these claims disagree, by key. One that is not
    # `current` counts for nothing in `state`.
    confirmations: list[DefinitionConfirmation] = Field(default_factory=list)


class MemoryDefinitionsDisputesOutput(BaseModel):
    # By each dispute's first name.
    disputes: list[DefinitionDispute]
    # Live namespace-wide definitions whose names were compared.
    compared: int
    # Live rows under `definition/` that were not compared: no valid term or aliases,
    # names past the per-definition bound, labelled `high`, or one that changed before
    # it was read.
    skipped: int
    # Definitions exist that were not reached: more than `memory_shared_definitions_max`
    # of them, names past the request's bound, or one whose names row was gone when read.
    capped: bool
    # Folded names two or more compared definitions hold whose text was not read (the
    # request's text bound); a call with `term` set to one reads it when its definitions
    # fit the bound.
    unread_names: list[str] = Field(default_factory=list)
    # True when the correction requests could not be read: every claim's `reports` is
    # then empty whatever is filed, and the disputes are served as they are.
    reports_unread: bool = False


# ============================================================
# memory.reject — explicit lifecycle state
# ============================================================


class MemoryRejectInput(_Identity):
    """Mark a memory as explicitly rejected (extractor / user review decided the
    candidate fact is wrong), so it isn't re-extracted. A decision the decision extractor
    mined (agent `loom-decisions`, user `-`) is refused with `reason: use_decision_review`:
    decision.review's `reject` marks it wrong."""

    # The memory to mark `rejected`, matched on org, namespace, agent, user and key.
    memory_key: str
    # Stored as the row's `rejection_reason`; empty stores none.
    rejection_reason: str = ""


class MemoryRejectOutput(BaseModel):
    # True on every 200 answer, also when no live row matched (nothing is written then);
    # a locked row in any session refuses the whole reject with 423 LOCKED.
    rejected: bool
    # The server time of the reject.
    rejected_at: datetime | None = None


# ============================================================
# memory.cross_promote — copy one row to a peer namespace
# ============================================================


class MemoryCrossPromoteInput(BaseModel):
    """Cross-namespace promotion with provenance.

    Crosses the namespace boundary entirely, unlike memory.promote (private →
    shared within one namespace). Caller must hold ADMIN on both source and
    target. The target row stores cross_promoted_from_memory_id +
    cross_promoted_from_namespace for lineage. The source's vector is not copied: the
    copy is embedded in the call under the deployment's embedder, so a search finds it
    once the call answers.
    """

    from_org: str = Field(..., description="Source namespace's org.")
    # The source row's namespace; the caller needs ADMIN on it, and the row must live there.
    from_namespace: str
    from_memory_id: str = Field(..., description="UUID of the source row.")
    # The namespace the copy is written into, in the same org; the caller needs ADMIN on it.
    to_namespace: str
    target_key: str | None = Field(
        default=None,
        description="Override the destination memory_key. Defaults to the source row's memory_key.",
    )
    target_agent: str = Field(
        default="-",
        description="Agent identity to attribute the target row to. Defaults "
        "to '-' so the row reads as namespace-owned, not bound to "
        "any single agent in the target.",
    )
    rationale: str = Field(
        default="",
        description="Human-readable reason; the audit row keeps only its SHA-256 and length.",
    )


class MemoryCrossPromoteOutput(BaseModel):
    promoted: bool  # False = source row not found / tombstoned
    target_memory_id: str = ""  # new UUID in the target namespace
    # The namespace the copy was written into, echoed.
    target_namespace: str
    # The copy's memory_key: `target_key`, else the source row's key.
    target_key: str
    # The source row's id, also stored on the copy as its lineage.
    cross_promoted_from_memory_id: str = ""


# ============================================================
# memory.copy_to — self-service copy into another namespace
# ============================================================


class MemoryCopyToInput(BaseModel):
    """Self-service copy of a memory into another namespace.

    The user-facing counterpart to memory.cross_promote (which is operator-only:
    ADMIN on both ends, addressed by UUID). Here ANY user may copy a memory they
    can READ into any namespace they can WRITE — no ADMIN — and it is addressed
    by (namespace, memory_key), the way the dashboard holds a memory. Non-destructive:
    the source stays; the target records cross_promoted_from_* lineage and is
    embedded in the call under the deployment's embedder, so a search finds it once the
    call answers.
    """

    from_org: str = Field(..., description="Org (source and target share it).")
    from_namespace: str = Field(..., description="Source namespace.")
    memory_key: str = Field(..., description="Source memory_key to copy.")
    from_agent: str = Field(
        default="*",
        description="Which agent's row to copy; '*' resolves to the "
        "most-recently-written row for the key (namespace-wide).",
    )
    # The source row's user id, part of the identity the key is looked up under.
    from_user_id: IdentityName = Field(default="-")
    # The source row's session id, part of the identity the key is looked up under.
    from_session_id: IdentityName = Field(default="-")
    to_namespace: str = Field(..., description="Target namespace. Caller must hold WRITER on it.")
    target_key: str | None = Field(
        default=None,
        description="Destination memory_key. Defaults to the source key.",
    )
    target_agent: str = Field(
        default="-",
        description="Attribution in the target; '-' reads as namespace-owned.",
    )
    rationale: str = Field(
        default="",
        description="Human-readable reason; the audit row keeps only its SHA-256 and length.",
    )


class MemoryCopyToOutput(BaseModel):
    copied: bool  # False = source row not found / tombstoned
    target_memory_id: str = ""  # new UUID in the target namespace
    # The namespace the copy was written into, echoed.
    target_namespace: str
    # The copy's memory_key: `target_key`, else the source row's key.
    target_key: str


# ============================================================
# memory.provenance — where did this memory come from?
# ============================================================


class MemoryEvidenceInput(_Identity):
    """List the source turns a memory was extracted from, with the supporting
    span and whether each link was cited by the extractor, matched lexically,
    or fell back to the whole window."""

    memory_key: str = Field(..., description="The memory whose evidence to list.")
    # At most this many links (1–200), oldest first; `truncated` says more exist.
    limit: int = Field(default=50, ge=1, le=200)


class MemoryEvidenceItem(BaseModel):
    evidence_id: str
    # How the link was made: `extracted_from` = the extractor
    # cited the turn; `lexical_support` = the server matched the fact to its
    # best turn; `window` = nothing matched and the whole window was linked.
    support_type: str
    # cited | lexical | window — the scope the support_type implies. Rows
    # that carry `extracted_from` for a whole-window link with zero-length
    # spans are reported as `window` so an
    # integrity read does not mistake them for citations.
    # `derived`: the link is consolidation lineage and the item's content is
    # the source MEMORY's text, prefixed with its key.
    scope: Literal["cited", "lexical", "window", "derived", "other"]
    role: str = ""
    observed_at: datetime | None = None
    # The evidence turn, clipped to 600 characters.
    content: str = ""
    char_start: int = 0
    char_end: int = 0
    # The supporting substring when the link carries a span.
    span: str = ""
    # The recorded conversation the turn is in, when the caller can open it; "" otherwise.
    thread_id: str = ""
    # The turn's message id in that conversation while the message is live; "" otherwise.
    msg_id: str = ""
    # True when `thread_id` names a conversation the caller can open; null when the turn's
    # capture named no session, the item is a memory, or its evidence row is not readable.
    recorded: bool | None = None


class MemoryEvidenceOutput(DecisionTrustOptional):
    # False when no live row has the key under the caller's identity (or a wildcard lookup).
    found: bool
    # The requested key, echoed; empty when not found.
    memory_key: str = ""
    # The resolved memory row's id.
    memory_id: str = ""
    # The memory's value as text, clipped to 2000 characters.
    value: str = ""
    # One item per live evidence link on this page, ordered by `observed_at`.
    items: list[MemoryEvidenceItem] = Field(default_factory=list)
    # True when the memory has more live links than `limit`.
    truncated: bool = False
    # Counts by scope over ALL links (not just the returned page).
    cited: int = 0
    # Links scoped `lexical`, over all links.
    lexical: int = 0
    # Links scoped `window`, over all links.
    window: int = 0
    # Links scoped `derived` (consolidation lineage), over all links.
    derived: int = 0


class MemoryProvenanceInput(_Identity):
    """Resolve a memory's origin for user-facing provenance."""

    memory_key: str = Field(..., description="The memory to trace.")


class MemoryProvenanceLink(BaseModel):
    """An authored edge (loom.operator_edges) touching this memory."""

    direction: str  # "out" = this → other; "in" = other → this
    memory_key: str  # the other endpoint
    relation: str = ""
    label: str = ""
    # The edge's justification as written; '' / [] / 1.0 when the author gave
    # none.
    explanation: str = ""
    evidence: list[str] = Field(default_factory=list)
    confidence: float = 1.0
    author: str = ""
    run_id: str = ""


class MemoryProvenanceOutput(BaseModel):
    # False when no live row has the key under the caller's identity; the rest is then empty.
    found: bool
    # The row's raw `source_trace` as written; empty for a memory added manually.
    source_trace: str = ""
    # conversation | learning | run | contrast | document | extracted | observed |
    # consolidated | app | manual | other (derived at read time from the source_trace
    # convention, as the `source.kind` of `memory.proposals`)
    source_kind: str = ""
    # Stored at write time: who wrote the live version and
    # asserted | extracted | observed | derived | imported | external.
    actor: str = ""
    # The row's stamped provenance class (`asserted`, `extracted`, …); see `actor` above.
    source_class: str = ""
    source_label: str = ""  # human-readable origin
    # The conversation thread id, set only when `source_trace` is `conversation:<id>`.
    thread_id: str = ""
    # Whether the source conversation is live for the caller: one of its turns is still
    # retained, in the caller's read scope and session reach; false when the thread read
    # failed, which `degraded` names as `thread_unread`.
    thread_exists: bool = False
    # The live thread's title; empty when the thread is not live for the caller or is
    # untitled.
    thread_title: str = ""
    agent: str = ""
    session_id: str = ""
    run_id: str = ""
    # The live version's `created_at`, as a string.
    written_at: str = ""
    # Caller-supplied pointer to the primary cited source (file/doc/URL).
    source_resource_id: str = ""
    # Authored "derived_from"/etc. edges (memory.link) touching this memory.
    links: list[MemoryProvenanceLink] = Field(default_factory=list)


# ============================================================
# memory.stack — token-budgeted wake-up bundle
# ============================================================


class MemoryStackInput(_Identity):
    """Compose a token-budgeted recall bundle for agent wake-up.

    Returns profile (profile.render), top pinned memories, recent-recall
    memories, optional matched procedures (procedure.match when seed_query is
    set), and optional knowledge top-K, all trimmed to `token_budget`. Pure
    composition over existing planes — no LLM, no new SQL — so a caller building
    a system prompt makes one call instead of 4-5 plus budget arithmetic.
    """

    # Estimated tokens (chars / 4) all sections share; an entry that would
    # overflow it ends its section.
    token_budget: int = Field(default=4000, ge=200, le=32000)
    # At most this many pinned memories, newest version first (0 skips the section).
    pinned_limit: int = Field(default=10, ge=0, le=100)
    # At most this many recalled, unpinned memories, most recalled first (0 skips the section).
    recent_limit: int = Field(default=20, ge=0, le=200)
    # True adds a knowledge section searched on `seed_query` (or the recent-recall excerpt).
    include_knowledge: bool = False
    # Knowledge hits to request when `include_knowledge` is set; 0 skips the section.
    knowledge_top_k: int = Field(default=3, ge=0, le=20)
    # Drives the procedure.match query and the knowledge-search query. Without it
    # the procedure section is skipped and knowledge falls back to the recent-recall excerpt.
    seed_query: str = ""
    # Procedures to match on `seed_query`; 0, or no `seed_query`, skips the section.
    procedure_limit: int = Field(default=3, ge=0, le=20)


class _StackEntry(DecisionTrustOptional, KindStateOptional):
    # Not on the wire: the document passage a knowledge entry is, for its read receipt
    # (the entry names the document's address, not its revision or the passage).
    _document: Any = PrivateAttr(default=None)
    # Not on the wire: the scope label a printed line of a pinned or recent entry carries,
    # such as `(this session only)`; "" for a row that applies everywhere.
    _scope_label: str = PrivateAttr(default="")
    # Not on the wire: the id of the stored row a pinned or recent entry was read from, by
    # which a pack tells the memory from another stored under the same key; "" for the
    # other entries.
    _memory_id: str = PrivateAttr(default="")
    # Not on the wire: the newest change of a memory a pinned or recent entry rests on
    # (`upstream.row_flags`), which its printed line names; its guidance says it changed.
    _upstream_change: Any = PrivateAttr(default=None)

    use_guidance: UseGuidance | None = None
    section: Literal["profile", "pinned", "recent_recall", "procedure", "knowledge"]
    memory_key: str = ""
    memory_type: str = ""
    value: str = ""
    tokens: int  # rough estimate: len(value) // 4
    pinned: bool = False
    recall_count: int = 0
    last_recalled_at: datetime | None = None
    # The memory's writer (`human:<subject>` / `process:<subject>`); "" for the profile
    # and knowledge entries and for rows with no recorded actor.
    actor: str = ""
    # The namespace the row lives in, when it is not the request's: a procedure matched
    # in another of the caller's namespaces. "" = the request's.
    namespace: str = ""
    # The PR or issue whose merge or close makes a pinned or recent entry out of date; off
    # the wire when none does.
    event: EventFlag | None = None

    @model_serializer(mode="wrap")
    def _omit_no_event(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if self.event is None:
            data.pop("event", None)
        return without_unset_trust(data, self)


class MemoryStackOutput(BaseModel):
    # Profile, pinned, recent_recall, procedure, knowledge entries, in that section order.
    entries: list[_StackEntry]
    # Estimated tokens the returned entries use (chars / 4 each).
    tokens_used: int
    # The `token_budget` the bundle was trimmed to, echoed.
    tokens_budget: int
    truncated: bool  # true when at least one section was trimmed to fit
    section_counts: dict[str, int]  # how many entries per section
    # Rows the read selected that the memory authority no longer serves at the revision
    # read (rewritten, retired, deleted, redacted or expired since): dropped with no
    # refill, so a short answer says why. 0 with ClickHouse as the only authority.
    stale_dropped: int = 0
