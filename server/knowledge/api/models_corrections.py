"""Wire models of `knowledge.corrections.*`."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from server.core.naming import named
from server.knowledge.api.models_citations import MAX_CITATIONS, Citation, Verdict
from server.knowledge.domain.correction_plan import (
    ITEM_NAME_PATTERN,
    MAX_ITEM_REFS,
    MAX_ITEMS,
    MAX_REPORTS,
)
from server.knowledge.domain.corrections import (
    ID_PATTERN,
    MAX_ADDRESS_CHARS,
    MAX_MODEL_CHARS,
    MAX_OUTPUTS,
    MAX_REPORT_ID_CHARS,
    MAX_STAGE_USD,
    STAGE_NAME_PATTERN,
)
from server.memory.api.models_common import IdentityName, version_number

CorrectionStateWire = Literal["open", "closed", "cancelled"]
CorrectionPlanStateWire = Literal[
    "awaiting_review", "partly_applied", "applied", "rejected", "stale"
]
CorrectionRefKindWire = Literal["report", "memory", "document", "gap", "run", "reflection"]
CorrectionOutcomeWire = Literal["completed", "skipped", "failed"]
CorrectionResultWire = Literal[
    "no_correction_needed", "evidence_unavailable", "budget_exhausted", "awaiting_review"
]
CorrectionPlanActionWire = Literal["revise", "add", "procedure"]
CorrectionRefStateWire = Literal["read", "missing", "unreadable"]
CorrectionExternalStateWire = Literal["read", "unavailable", "no_access"]
CorrectionCostSourceWire = Literal["reported", "metered"]

_INPUTS_HELP = (
    "References only, never copied text: report:<report_id>, memory:<memory_id>,"
    " document:<source URI>, gap:<id>, run:<id> or reflection:<id>."
)


class CorrectionLimits(BaseModel):
    max_stages: int = Field(default=20, ge=1, le=20, description="Stages the host may record.")
    max_refs: int = Field(
        default=50, ge=1, le=50, description="References the host's stages may cite in all."
    )
    max_usd: float = Field(
        default=0, ge=0, le=1000, description="The spend in US dollars the host may report."
    )
    max_idle_s: int = Field(
        default=3600,
        ge=60,
        le=86400,
        description="Seconds without a write after which an open correction reads as interrupted.",
    )


class KnowledgeCorrectionsOpenInput(BaseModel):
    """Open a correction: the record of one investigation of doubtful shared knowledge,
    with the revision of each input as you read it now. You must be able to read every
    input: a report, as its filer or an admin of the namespace; a gap, as an admin; any
    other kind, as whoever reads the record. Opening the same inputs again returns your
    open correction with `resumed: true`. A correction changes no memory."""

    org: str
    namespace: str
    agent: str = "-"
    user_id: IdentityName = "-"
    session_id: IdentityName = "-"
    inputs: list[str] = Field(min_length=1, max_length=10, description=_INPUTS_HELP)
    limits: CorrectionLimits = Field(default_factory=CorrectionLimits)
    run_id: str = Field(
        default="",
        max_length=128,
        description="The run that investigates; '-' and the empty string both mean no run.",
    )

    @field_validator("run_id")
    @classmethod
    def _no_run(cls, v: str) -> str:
        # The SDKs send "-" on a call that names no run: stored as none.
        return named(v) or ""


class CorrectionInput(BaseModel):
    ref: str = Field(
        description="The reference as it was given; empty when you cannot read the record now."
    )
    kind: CorrectionRefKindWire
    revision: int = Field(
        default=0,
        description="The report or memory version, or the document revision, that was read;"
        " 0 for a kind with no revision.",
    )
    # The same number as a decimal string, exact for a JavaScript caller (a memory version
    # is above 2^53, which JSON.parse rounds). Set from `revision`.
    revision_text: str = ""
    sha256: str = Field(
        default="", description="The content_sha256 that was read, where the kind has one."
    )
    changed_since: bool | None = Field(
        default=None,
        description="Whether the record has another revision now than the one kept, as you"
        " read it: true when it was written again, also by a write that left its text as it"
        " was. null for a reference that was not read and for a record you cannot read now.",
    )

    @model_validator(mode="after")
    def _revision_text(self) -> CorrectionInput:
        self.revision_text = str(self.revision)
        return self


class CorrectionInspected(CorrectionInput):
    """A reference one stage inspected, with the revision and hash it read."""

    state: CorrectionRefStateWire = Field(
        description="read: the host read it. missing: no run or document is there."
        " unreadable: nothing was read for the host: the record is absent or not the"
        " host's to read, or its read failed. missing and unreadable keep no revision and"
        " no hash."
    )


class CorrectionExternal(BaseModel):
    """A source the host read under its own credentials."""

    label: str
    address: str = Field(
        default="", description="The source's URL as scheme, host, port and path; empty with none."
    )
    state: CorrectionExternalStateWire
    verified: bool = Field(default=False, description="Always false: Loom did not read the source.")


class CorrectionStageCost(BaseModel):
    """What one stage cost, as the host measured it."""

    usd: float = Field(default=0, ge=0, le=MAX_STAGE_USD, description="Spend in US dollars.")
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    model: str = Field(default="", max_length=MAX_MODEL_CHARS)


class CorrectionStoredCost(CorrectionStageCost):
    source: CorrectionCostSourceWire = Field(
        description="Who measured the cost: reported, by the host that recorded the stage,"
        " or metered, by a server job that made the model call itself."
    )


class CorrectionStage(BaseModel):
    stage: str
    outcome: CorrectionOutcomeWire
    reason: str = ""
    inspected: list[CorrectionInspected] = Field(default_factory=list)
    external: list[CorrectionExternal] = Field(default_factory=list)
    outputs: list[str] = Field(
        default_factory=list,
        description="References the host named as the stage's outputs; Loom read none of them.",
    )
    cost: CorrectionStoredCost
    at: datetime


class CorrectionPlanTarget(BaseModel):
    """The row a plan item changes. A `revise` names `memory_id`, `version` and
    `content_sha256` as `memory.get` or `memory.get_by_id` served them, and the row's
    key, type and identity are read from it. An `add` names `memory_key` and, where they
    are not the defaults, `memory_type`, `agent`, `user_id` and `session_id`. A
    `procedure` names the procedure's `memory_key`, its identity and `graph_digest`. A
    definition is revised or added only as the namespace-wide row under a `definition/`
    key: type `definition`, agent, user and session `-`."""

    memory_id: str = Field(default="", max_length=36, description="revise: the row's id.")
    version: int | str = Field(
        default=0,
        description="revise: the version the row was read at; an integer or its decimal"
        " text, which is exact for a JavaScript caller.",
    )
    content_sha256: str = Field(
        default="",
        max_length=64,
        description="revise: the content_sha256 the row was read at.",
    )
    memory_key: str = Field(
        default="", max_length=512, description="add: the key to write. procedure: its key."
    )
    memory_type: str = Field(default="semantic", max_length=64)
    agent: str = Field(default="-", max_length=256)
    user_id: IdentityName = Field(default="-", max_length=256)
    session_id: IdentityName = Field(default="-", max_length=256)
    graph_digest: str = Field(
        default="",
        max_length=16,
        description="procedure: the digest of the graph the procedure serves: `digest` of"
        " procedure.revise, or `current_digest` of this op's 409 target_changed.",
    )

    @field_validator("version")
    @classmethod
    def _decimal(cls, v: int | str) -> int:
        return version_number(v)


class CorrectionPlanTargetServed(BaseModel):
    """The row a stored plan item changes, as the server read it at submission: the
    row's id, version and hash for a `revise`, each empty or 0 for an `add` and a
    `procedure`, the key, type and identity of the row the item writes, and for a
    `procedure` the digest of the graph it was written against."""

    memory_id: str = ""
    version: int = 0
    # The same number as a decimal string (a memory version is above 2^53). Set from `version`.
    version_text: str = ""
    content_sha256: str = ""
    memory_key: str = ""
    memory_type: str = "semantic"
    agent: str = "-"
    user_id: str = "-"
    session_id: str = "-"
    graph_digest: str = ""

    @model_validator(mode="after")
    def _version_text(self) -> CorrectionPlanTargetServed:
        self.version_text = str(self.version)
        return self


class CorrectionPlanItem(BaseModel):
    """One change a plan proposes, as its author submits it."""

    item: str = Field(
        pattern=ITEM_NAME_PATTERN,
        max_length=64,
        description="The item's name, unique in the plan: letters, digits, '_', '.' and"
        " '-', starting with a letter or a digit.",
    )
    action: CorrectionPlanActionWire = Field(
        description="revise: a new version of a memory row. add: a row under a key that"
        " holds none. procedure: a revision of a procedure's graph."
    )
    target: CorrectionPlanTarget
    value: dict[str, Any] | list[Any] | str | int | float | bool = Field(
        description="The proposed content, as memory.set takes `value`; for a procedure"
        " the proposed graph, as procedure.revise takes `graph`."
    )
    citations: list[Citation] = Field(
        default_factory=list,
        max_length=MAX_CITATIONS,
        description="The quotes the change rests on, each with `quote`, checked as"
        " knowledge.citations.check checks them. A reference to each cited revision is"
        " kept, never the quoted text.",
    )
    conflicting: list[str] = Field(
        default_factory=list,
        max_length=MAX_ITEM_REFS,
        description="References to what contradicts the change. " + _INPUTS_HELP,
    )
    supports: list[str] = Field(
        default_factory=list,
        max_length=MAX_ITEM_REFS,
        description="References to what supports the change; only a report you can read"
        " supports an item that has no quote found in its cited revision. " + _INPUTS_HELP,
    )
    resolves: list[Annotated[str, Field(max_length=MAX_REPORT_ID_CHARS)]] = Field(
        default_factory=list,
        max_length=MAX_ITEM_REFS,
        description="Ids of the reports the change resolves: each among the correction's"
        " inputs or the item's supports, on a row a revise item of the plan revises or"
        " the procedure a procedure item revises; a report with no target only on an add"
        f" item for the whole namespace. At most {MAX_REPORTS} distinct ids in a plan.",
    )


class CorrectionPlanExisting(BaseModel):
    """What the row an item revises holds now, as you read it: its value, version and
    hash, or for a procedure the graph it serves with its revision, digest and steps."""

    value: dict[str, Any] | list[Any] | str | int | float | bool | None = None
    version: int = 0
    version_text: str = ""
    content_sha256: str = ""
    graph: dict[str, Any] | None = Field(
        default=None, description="procedure: the graph the procedure serves now."
    )
    revision: int = Field(default=0, description="procedure: the revision it serves now.")
    digest: str = Field(default="", description="procedure: the digest of the serving graph.")
    steps: list[str] = Field(
        default_factory=list, description="procedure: the serving graph's live steps, in order."
    )

    @model_validator(mode="after")
    def _version_text(self) -> CorrectionPlanExisting:
        self.version_text = str(self.version)
        return self


class CorrectionPlanCitation(BaseModel):
    """One citation of an item as your token checks it now."""

    namespace: str | None = Field(
        default=None,
        description="The namespace of the cited document; null when you cannot be told"
        " which document it is.",
    )
    key: str | None = Field(default=None, description="The document's address, or null.")
    version: int | None = Field(default=None, description="The cited revision, or null.")
    verdict: Verdict
    reason: str = ""
    passage: str = Field(
        default="",
        description="With `found`: the document's text around the quote, in the form"
        " quotes are compared in. Empty with any other verdict.",
    )
    quote_spans: list[list[int]] = Field(
        default_factory=list,
        description="With `found`: the quote's [start, end] in code points of `passage`.",
    )


class CorrectionPlanReference(BaseModel):
    ref: str | None = Field(
        default=None,
        description="The reference as it was given; null when you cannot read the record now.",
    )
    kind: CorrectionRefKindWire
    readable: bool


class CorrectionPlanAffected(BaseModel):
    kind: Literal["memory", "shared_definition", "procedure"] = Field(
        default="memory",
        description="memory: the row the item writes. shared_definition: the definition"
        " the namespace's shared layer serves once the item is promoted. procedure: the"
        " procedure whose graph the item revises.",
    )
    memory_id: str = Field(default="", description="The row the item revises; empty for an add.")
    memory_key: str
    version_text: str = Field(
        default="", description="The version the item revises, as text; empty for an add."
    )
    revision: int = Field(
        default=0,
        description="procedure: the revision the procedure serves now; 0 when you cannot read it.",
    )


class CorrectionPlanItemServed(BaseModel):
    """One change of a plan as you read it now. `existing`, the citations' verdicts and
    passages and which references are named are computed for your token on each read."""

    item: str
    action: CorrectionPlanActionWire
    target: CorrectionPlanTargetServed
    proposed: dict[str, Any] | list[Any] | str | int | float | bool | None = Field(
        default=None,
        description="The item's value; null once a redaction of the version it published"
        " removed it.",
    )
    redacted: bool = Field(
        default=False,
        description="True when the version this item published was redacted: the plan"
        " no longer holds its value.",
    )
    proposed_steps: list[str] = Field(
        default_factory=list,
        description="procedure: the steps a revision to the proposed graph serves, in order.",
    )
    existing: CorrectionPlanExisting | None = Field(
        default=None,
        description="The row a revise changes or the procedure a procedure item revises,"
        " as it is now; null for an add and when you cannot read it.",
    )
    target_changed: bool | None = Field(
        default=None,
        description="revise: whether the row is no longer at the item's version and hash."
        " add: whether the key now holds a row. procedure: whether it serves another"
        " graph than the item's graph_digest. null when you cannot tell.",
    )
    citations: list[CorrectionPlanCitation] = Field(default_factory=list)
    verdict_counts: dict[str, int] = Field(
        default_factory=dict, description="The item's citations by verdict: always the three."
    )
    reason_counts: dict[str, int] = Field(default_factory=dict)
    note: str = Field(default="", description="What the verdicts mean and do not mean.")
    supports: list[CorrectionPlanReference] = Field(default_factory=list)
    conflicting: list[CorrectionPlanReference] = Field(default_factory=list)
    resolves: list[str] = Field(default_factory=list)
    readers: Literal["namespace", "user"] = Field(
        description="Who reads the row the item changes: every reader of the namespace,"
        " or one user."
    )
    affects: list[CorrectionPlanAffected] = Field(default_factory=list)


class CorrectionOutcome(BaseModel):
    """What an accept did with one item of the plan."""

    item: str
    state: Literal["applied", "refused", "stale"] = Field(
        description="applied: the item is published as the row below. refused: the write"
        " was refused with `code`; a repeat of the accept tries it again. stale: the"
        " item's target or a document it cites changed since the plan was written."
    )
    memory_id: str = Field(default="", description="applied: the published row's id.")
    version: int = Field(default=0, description="applied: the published version.")
    # The same number as a decimal string (a memory version is above 2^53). Set from `version`.
    version_text: str = ""
    content_sha256: str = Field(default="", description="applied: the published content's hash.")
    code: str = Field(default="", description="refused: the error code of the write.")
    reason: str = Field(
        default="",
        description="refused: the write's reason code when it has one. stale:"
        " target_changed, target_not_found, key_holds_row, or the quote check's reason.",
    )
    promoted: bool = Field(
        default=False,
        description="applied, a definition: true, the shared layer serves the published"
        " text to every reader of the namespace.",
    )
    promotion_event: str = Field(
        default="",
        description="applied, a definition: the promotion's event id; empty when an"
        " earlier accept made the promotion and stopped before it stored this outcome.",
    )
    memory_key: str = Field(default="", description="applied, a procedure: its key.")
    revision: int = Field(
        default=0, description="applied, a procedure: the revision that serves the graph."
    )
    digest: str = Field(default="", description="applied, a procedure: the graph's digest.")
    under_test: bool = Field(
        default=False,
        description="applied, a procedure: whether the revision was under test when this"
        " outcome was stored: true for a revision the accept opened, false when the item"
        " withdrew the revision under test. It is not updated when the procedure's"
        " evaluation later accepts the revision or restores the graph before it.",
    )

    @model_validator(mode="after")
    def _version_text(self) -> CorrectionOutcome:
        self.version_text = str(self.version)
        return self


class CorrectionReportLine(BaseModel):
    """What an accept did with one report the plan resolves."""

    report_id: str
    state: Literal["resolved", "dismissed", "open"] = Field(
        description="resolved: the report is resolved on `resolution_revision`. dismissed:"
        " someone dismissed it. open: `reason` holds it; a repeat of the accept tries again."
    )
    resolution_revision: str = Field(
        default="",
        description="resolved: the revision the report is resolved on, as decimal text.",
    )
    reason: str = Field(
        default="",
        description="open: item_refused (an item that lists the report is not applied),"
        " under_test (the procedure revision is not accepted yet), revision_replaced (the"
        " procedure serves another graph), the report's own refusal code such as"
        " target_gone, not_served_revision or awaits_promotion, or resolve_failed.",
    )
    item: str = Field(default="", description="open, item_refused: the item not applied.")


class Correction(BaseModel):
    correction_id: str
    version: int
    namespace: str
    agent: str
    user_id: str
    session_id: str
    opened_by: str
    attempt: int
    run_id: str = ""
    state: CorrectionStateWire
    result: str = Field(
        default="",
        description="How a closed correction ended: no_correction_needed,"
        " evidence_unavailable, budget_exhausted or awaiting_review, with a change plan;"
        " empty while it is open or cancelled.",
    )
    reason: str = ""
    decided_by: str = Field(
        default="",
        description="The person who cancelled the correction, or accepted or rejected its"
        " plan, or that token's own subject when no person stands behind it; '-' with no"
        " token, empty while nobody has.",
    )
    decision_reason: str = Field(
        default="",
        description="Why the plan was rejected, in the rejecter's words; empty unless"
        " plan_state is rejected, and once a redaction or the rejecter's erasure removed it.",
    )
    plan: list[CorrectionPlanItemServed] = Field(
        default_factory=list,
        description="The change plan of a correction closed awaiting_review, one entry per"
        " change; empty with no plan.",
    )
    plan_sha256: str = Field(
        default="", description="The hash of the stored plan: what a reviewer approves."
    )
    plan_state: str = Field(
        default="", description="The state of the change plan; empty with no plan."
    )
    plan_items: int = Field(default=0, description="Changes in the plan; 0 with no plan.")
    applied_items: int = Field(default=0, description="Changes of the plan that are applied.")
    outcomes: list[CorrectionOutcome] = Field(
        default_factory=list,
        description="What an accept did with each item it reached; empty while nobody"
        " accepted the plan.",
    )
    reports: list[CorrectionReportLine] = Field(
        default_factory=list,
        description="What the last accept did with each report the plan resolves; empty"
        " while nobody accepted the plan. The plan is applied once each is resolved or"
        " dismissed.",
    )
    cost_usd: float = Field(default=0, description="The sum of the stages' cost.usd.")
    limits: CorrectionLimits
    inputs: list[CorrectionInput] = Field(default_factory=list)
    stages: list[CorrectionStage] = Field(
        default_factory=list, description="The stages the host recorded, in the order stored."
    )
    interrupted: bool = Field(
        default=False,
        description="True when the correction is open and has had no write for longer than"
        " its max_idle_s: its host stopped. Open the same inputs again to resume it.",
    )
    actions: list[str] = Field(
        default_factory=list,
        description="The review calls you may make on this correction now, each named by its"
        " op's last word.",
    )
    action_reasons: dict[str, str] = Field(
        default_factory=dict,
        description="For each review call not offered, one reason code.",
    )
    opened_at: datetime
    updated_at: datetime


class KnowledgeCorrectionsOpenOutput(BaseModel):
    correction: Correction
    resumed: bool = Field(
        description="True when this answer is the correction an earlier open stored."
    )


class KnowledgeCorrectionsGetInput(BaseModel):
    """One correction, for its opener or an admin of the namespace; anyone else is answered
    as for an id that does not exist. An input you cannot read now is served with its kind
    alone."""

    org: str
    namespace: str
    correction_id: str = Field(pattern=ID_PATTERN, max_length=32)


class KnowledgeCorrectionsGetOutput(BaseModel):
    found: bool
    correction: Correction | None = None


class KnowledgeCorrectionsListInput(BaseModel):
    """The namespace's corrections, newest change first: all of them for an admin of the
    namespace, your own for anyone else. Each filter narrows the list, and a page holds
    `limit` rows while more match, or fewer, with a `next_cursor`, when the read stopped at
    its scan cap. Pass `next_cursor` back as `cursor` for the next page."""

    org: str
    namespace: str
    states: list[CorrectionStateWire] | None = Field(
        default=None,
        max_length=3,
        description="Only corrections in one of these states; empty means any.",
    )
    plan_states: list[CorrectionPlanStateWire] | None = Field(
        default=None,
        max_length=5,
        description="Only corrections whose change plan is in one of these states; empty"
        " means any.",
    )
    interrupted: bool | None = Field(
        default=None,
        description="true: only open corrections with no write for longer than their"
        " max_idle_s. false: only the others. Omitted: both.",
    )
    report_id: str = Field(
        default="",
        max_length=MAX_REPORT_ID_CHARS,
        description="Only corrections opened on this knowledge report.",
    )
    limit: int = Field(default=50, ge=1, le=100, description="Rows in one page.")
    cursor: str = Field(
        default="",
        max_length=512,
        description="The next_cursor of the page before, for the same org and namespace.",
    )


class CorrectionListItem(BaseModel):
    correction_id: str
    version: int
    state: CorrectionStateWire
    result: str = ""
    plan_state: str = Field(
        default="", description="The state of the correction's change plan; empty with no plan."
    )
    plan_items: int = Field(default=0, description="Changes in the plan; 0 with no plan.")
    applied_items: int = Field(default=0, description="Changes of the plan that are applied.")
    opened_by: str
    report_ids: list[str] = Field(default_factory=list)
    attempt: int
    cost_usd: float = 0
    interrupted: bool = Field(
        default=False,
        description="True when the correction is open and has had no write for longer than"
        " its max_idle_s, by the store's clock.",
    )
    opened_at: datetime
    updated_at: datetime


class KnowledgeCorrectionsListOutput(BaseModel):
    items: list[CorrectionListItem] = Field(default_factory=list)
    next_cursor: str = Field(
        default="", description="Pass as `cursor` for the next page; empty on the last page."
    )


class KnowledgeCorrectionsCancelInput(BaseModel):
    """End an open correction, or reject the change plan of a closed one, with a reason.
    Its opener or an admin of the namespace may; anyone else is answered as for an id
    that does not exist. A plan is rejected while it awaits review or is applied in part.
    A repeat answers the correction as stored; a closed correction with no plan to reject
    is refused. The next open of the same inputs is a new attempt."""

    org: str
    namespace: str
    correction_id: str = Field(pattern=ID_PATTERN, max_length=32)
    reason: str = Field(
        max_length=2000,
        description="Why, stored with the correction: 1 to 500 characters once trimmed, with"
        " no credential, card or identity number or PIN.",
    )


class KnowledgeCorrectionsCancelOutput(BaseModel):
    correction: Correction


class CorrectionExternalSource(BaseModel):
    label: str = Field(
        max_length=2000,
        description="The source's name: 1 to 200 characters once trimmed, with no credential,"
        " card or identity number or PIN.",
    )
    address: str = Field(
        default="",
        max_length=MAX_ADDRESS_CHARS,
        description="The source's URL. Its scheme, host, port and path are stored; userinfo,"
        " query and fragment are dropped.",
    )
    state: CorrectionExternalStateWire


class KnowledgeCorrectionsCheckpointInput(BaseModel):
    """Record one stage of an open correction you opened: what it inspected, what it read
    outside Loom, how it ended and what it cost. Each inspected reference is read under
    your token and kept with its revision; one you cannot read is kept as a gap. Sending
    a stored stage again with the same content answers the correction; other content
    under that name is refused. Spend above the correction's limits.max_usd, 0 unless
    the open set it, closes the correction as budget_exhausted."""

    org: str
    namespace: str
    correction_id: str = Field(pattern=ID_PATTERN, max_length=32)
    stage: str = Field(
        pattern=STAGE_NAME_PATTERN,
        max_length=64,
        description="The stage's name, unique in the correction: letters, digits, '.', '_',"
        " ':' and '-'.",
    )
    outcome: CorrectionOutcomeWire
    reason: str = Field(
        default="",
        max_length=2000,
        description="Why, required for skipped and failed: at most 500 characters once"
        " trimmed, with no credential, card or identity number or PIN.",
    )
    inspected: list[str] = Field(
        default_factory=list,
        max_length=50,
        description=_INPUTS_HELP
        + " document:<source URI>@<revision> names a document as read at that revision.",
    )
    external: list[CorrectionExternalSource] = Field(
        default_factory=list,
        max_length=50,
        description="Sources you read under your own credentials; Loom does not read them.",
    )
    outputs: list[str] = Field(
        default_factory=list,
        max_length=MAX_OUTPUTS,
        description="References to what the stage produced, in the form of inspected; stored"
        " as given and never read.",
    )
    cost: CorrectionStageCost = Field(default_factory=CorrectionStageCost)


class KnowledgeCorrectionsCheckpointOutput(BaseModel):
    correction: Correction


class KnowledgeCorrectionsCloseInput(BaseModel):
    """End an open correction you opened with a result. `awaiting_review` takes `plan`,
    the changes you propose: each is checked under your token (its target at the named
    version, its quotes in the cited revisions, its supports, a dry run of the write)
    and one that fails refuses the plan and stores nothing. Closing a correction again
    with the result and plan it holds answers it as stored; another result or plan is
    refused, and so is any result on a cancelled correction. A closed correction takes
    no stage: the next open of the same inputs is a new attempt, once a plan is applied
    or rejected."""

    org: str
    namespace: str
    correction_id: str = Field(pattern=ID_PATTERN, max_length=32)
    result: CorrectionResultWire
    reason: str = Field(
        max_length=2000,
        description="Why, stored with the correction: 1 to 500 characters once trimmed, with"
        " no credential, card or identity number or PIN.",
    )
    plan: list[CorrectionPlanItem] | None = Field(
        default=None,
        max_length=MAX_ITEMS,
        description=f"With result awaiting_review, and only then: 1 to {MAX_ITEMS} changes,"
        f" citing at most {MAX_CITATIONS} quotes in all.",
    )


class KnowledgeCorrectionsCloseOutput(BaseModel):
    correction: Correction


class KnowledgeCorrectionsApplyInput(BaseModel):
    """Accept a change plan by its hash: each item is published as your own write, under
    the target row's identity, with the correction as its trace: a memory row through
    `memory.set`, a definition then through its promotion to the namespace's shared
    layer, a procedure through `procedure.revise`. You administer the namespace, sign in
    under your own name, did not prepare the plan and did not file a report an item rests
    on alone. The plan awaits review or is applied in part, and `approved_sha256` is its
    `plan_sha256`. A plan whose target or cited document changed since it was written is
    stored `stale` and refused; an item the write refuses is recorded and the rest are
    published. Each report the plan resolves is then resolved on the revision its item
    published, or stays open with a reason. A repeat publishes nothing twice and settles
    the reports still open."""

    org: str
    namespace: str
    correction_id: str = Field(pattern=ID_PATTERN, max_length=32)
    approved_sha256: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        max_length=64,
        description="The plan_sha256 knowledge.corrections.get served with the plan you read.",
    )


class KnowledgeCorrectionsApplyOutput(BaseModel):
    correction: Correction
    outcomes: list[CorrectionOutcome] = Field(
        default_factory=list, description="Each item's outcome, as the correction holds it."
    )
    reports: list[CorrectionReportLine] = Field(
        default_factory=list,
        description="One line for each report the plan resolves, as this call left it.",
    )
