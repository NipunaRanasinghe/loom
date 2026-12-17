"""The kind and state a row of development knowledge carries on `memory.get`,
`memory.get_by_id`, `memory.list`, `memory.search`, `memory.for_file`, `memory.stack`,
`context.pack` and `namespace.worklist`: a requirement, hypothesis or experiment row, and a
decision while it is set aside. The state is read from the row's own tags
(`record_kinds.state_of`), so serving it costs no statement, except on the worklist, which
reads its kind items' tags in one statement.

Its own module, imported by every model that serves it, as `models_trust` is. It also holds
the models of the record ops (`hypothesis.record`, `requirement.record`,
`experiment.record`) and of `memory.set_aside`, whose operations are in `ops_kinds`, and a
hypothesis's assessment as `memory.chain` serves it (`KindAssessment`).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import asdict
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    StringConstraints,
    model_serializer,
)

from server.core.naming import SENTINEL
from server.memory.api.models_common import IdentityName
from server.memory.api.models_upstream import NotLive, SettledNote
from server.memory.domain import record_kinds
from server.memory.domain.record_kinds import Kind, Outcome, SetAsideReason
from server.memory.domain.sensitivity import Sensitivity


class SetAside(BaseModel):
    # Why the row was set aside: priority, constraint, scope, premise or other.
    reason: SetAsideReason
    # The note given when it was set aside, one line of at most 300 characters; '' for none.
    note: str = ""
    # The UTC day it was set aside, YYYY-MM-DD; '' when none was recorded.
    on: str


class KindState(BaseModel):
    # The row's kind: requirement, hypothesis, experiment or decision.
    kind: Kind
    # hypothesis open, supported or refuted; experiment planned or done; decision proposed
    # or decided; '' for a requirement.
    status: str = ""
    # What set a hypothesis's status: an experiment's key, or `writer` for its writer's
    # stated status; '' otherwise.
    status_by: str = ""
    # The UTC day of the assessment that set the status, YYYY-MM-DD; '' when none did.
    status_on: str = ""
    # Present while the row is set aside; the status still holds beside it.
    set_aside: SetAside | None = None

    @classmethod
    def of(cls, state: record_kinds.State) -> KindState:
        aside = state.set_aside
        return cls(
            kind=state.kind,
            status=state.status,
            status_by=state.status_by,
            status_on=state.status_on,
            set_aside=None if aside is None else SetAside(**asdict(aside)),
        )


def kind_state(memory_type: str, tags: Iterable[str]) -> KindState | None:
    """The served field of a row read: None for a row of no kind, and for a decision that
    is not set aside, whose stage `stage` already serves."""
    state = record_kinds.state_of(memory_type, tags)
    if state is None or (state.kind == "decision" and state.set_aside is None):
        return None
    return KindState.of(state)


def without_unset_kind(data: dict[str, Any], row: BaseModel) -> dict[str, Any]:
    """`data`, a dump of `row`, without `kind_state` when `row` leaves it unset."""
    if getattr(row, "kind_state", None) is None:
        data.pop("kind_state", None)
    return data


class KindStateOptional(BaseModel):
    """`kind_state` on a model serving rows of every type, left out of the answer for a row
    of no kind. A model with a serializer of its own calls `without_unset_kind` (or
    `without_unset_trust`, which calls it); list this base last, after every base that
    brings a serializer: pydantic applies the first serializer in the MRO."""

    @model_serializer(mode="wrap")
    def _omit_unset_kind(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return without_unset_kind(handler(self), self)

    # The row's kind and state; left out for a row of no kind and for a decision that is
    # not set aside (its stage is `stage`).
    kind_state: KindState | None = None


class StatusSet(BaseModel):
    # The hypothesis row whose status this call set, by key, id and writer identity.
    memory_key: str
    memory_id: str
    agent: str
    user_id: str
    session_id: str
    # The status this call wrote: open, supported or refuted.
    status: str
    # What set it: an experiment's key, `writer`, or '' when no assessment is left.
    status_by: str = ""
    # The UTC day of that assessment, YYYY-MM-DD; '' when none.
    status_on: str = ""


class KindAssessment(BaseModel):
    # experiment: an experiment's evidence edge; writer: the hypothesis writer's stated
    # status.
    source: Literal["experiment", "writer"]
    # The experiment's key; '' for the writer.
    memory_key: str = ""
    # The evidence relation: supports, validates, refutes or tests; '' for the writer.
    relation: str = ""
    # What it says: supported, refuted, open, or none for tests.
    outcome: Literal["supported", "refuted", "open", "none"]
    # The edge's author, or the record's writer.
    by: str = ""
    # When it was declared or stated.
    at: datetime


# Text a record op takes, stored stripped; whitespace alone in a needed field answers 422
# before any write.
_Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
_Sentences = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=2000)]
_Rationale = Annotated[str, StringConstraints(strip_whitespace=True, max_length=4000)]
_Line = Annotated[str, StringConstraints(strip_whitespace=True, max_length=500)]
_Condition = Annotated[str, StringConstraints(strip_whitespace=True, max_length=1000)]
_Paragraph = Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)]
_Ref = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]


class KindRecordInput(BaseModel):
    """The writer identity and options every kind record op takes."""

    org: str
    namespace: str
    agent: str
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    # The run this was recorded in (run.begin); `-` for none.
    run_id: str = Field(default=SENTINEL)
    # The row's key; '' derives it from the name: the kind's prefix (req:, hyp: or exp:)
    # and the name's words joined by -.
    memory_key: str = Field(default="", max_length=256)
    # A short name, the row's title.
    name: _Name
    # Keys of memories this rests on; each becomes a watched depends_on edge, and a change
    # to one flags this row.
    depends_on: list[str] = Field(default_factory=list, max_length=20)
    # Plain tags on the row; tags under the kind-status and set-aside prefixes are dropped.
    tags: list[str] = Field(default_factory=list, max_length=16)
    # The row's sensitivity; unset, the level its text reads as (memory.set's rule).
    sensitivity: Sensitivity | None = None


class HypothesisRecordInput(KindRecordInput):
    # The claim, as one or two sentences.
    claim: _Sentences
    # What result would show the claim wrong.
    refutation_criterion: _Condition = ""
    # Why the team expects it to hold.
    rationale: _Rationale = ""
    # open, supported or refuted, stated by the hypothesis's writer; unset keeps a status
    # already set, and a first record, or one over a row nothing assessed, reads the
    # evidence at the key.
    status: Literal["open", "supported", "refuted"] | None = None


class RequirementRecordInput(KindRecordInput):
    # What is required, as one or two sentences.
    statement: _Sentences
    # Why it is required.
    rationale: _Rationale = ""
    # Where it comes from: a customer, a contract, a regulation, a person.
    source: _Line = ""
    # When it does not apply.
    exception: _Condition = ""
    # Keys of memories it is derived from; each becomes a watched derived_from edge.
    derived_from: list[str] = Field(default_factory=list, max_length=20)


class TestedHypothesis(BaseModel):
    # The hypothesis's key.
    key: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=1024)]
    # supports, refutes or inconclusive; written as a supports, refutes or tests edge.
    outcome: Outcome


class ExperimentRecordInput(KindRecordInput):
    # What was tried.
    tried: _Sentences
    # The conditions it ran under: data, load, versions.
    conditions: _Paragraph = ""
    # What happened; '' while planned.
    result: _Rationale = ""
    # planned or done.
    status: Literal["planned", "done"]
    # The hypotheses it tests, each with its outcome; a planned experiment takes only
    # inconclusive.
    tests: list[TestedHypothesis] = Field(default_factory=list, max_length=20)
    # Links, run ids or file paths behind the result.
    evidence_refs: list[_Ref] = Field(default_factory=list, max_length=20)


class KindRecordOutput(BaseModel):
    # The row's key: the one sent, or the one derived from the name.
    memory_key: str
    # The id of the writer's row this call wrote.
    memory_id: str
    # The id of the record version written.
    record_id: str
    # True when the writer's own active record at the key existed and is now superseded by
    # this one.
    superseded_prior: bool = False
    # How many edges this call wrote besides its depends_on and derived_from edges: an
    # experiment's edges to the hypotheses it tests; 0 for a requirement or a hypothesis.
    edges_written: int = 0
    # The depends_on and derived_from keys now linked.
    depends_on_linked: list[str] = Field(default_factory=list)
    # depends_on and derived_from keys no memory has ever been written at, still linked:
    # check them for a typo. Such a key raises nothing until it is written, and its first
    # write raises nothing.
    depends_on_unknown: list[str] = Field(default_factory=list)
    # depends_on and derived_from keys with memory history and no live row, still linked:
    # rest on the successor_key instead, where there is one.
    upstream_not_live: list[NotLive] = Field(default_factory=list)
    # A depends_on or derived_from edge written raises a note when its upstream changes.
    watches_upstream: bool = False
    # Each upstream change this call cleared, with every row it cleared it on: an edge
    # written again clears its note on every row at the key, and new text clears every
    # note on the writer's own row. A read in the next few seconds may still show a note
    # listed here.
    notes_settled: list[SettledNote] = Field(default_factory=list)
    # The written row's kind and state, read back.
    kind_state: KindState
    # The hypothesis rows whose status this call changed, each with the status it wrote,
    # which a concurrent write may have changed since (kind_state reads the row back); []
    # when none changed.
    status_set: list[StatusSet] = Field(default_factory=list)
    # Request fields not applied.
    ignored_args: list[str] = Field(default_factory=list)
    # Plain-text hint naming the follow-up operations.
    next: str = ""


class HypothesisRecordOutput(KindRecordOutput):
    pass


class RequirementRecordOutput(KindRecordOutput):
    pass


class ExperimentRecordOutput(KindRecordOutput):
    # Tested keys with no live row you can read; no edge was written for them.
    tests_missing: list[str] = Field(default_factory=list)


class MemorySetAsideInput(BaseModel):
    org: str
    namespace: str
    # The caller's identity, for which rows it may change: team rows and its own.
    agent: str
    # The caller's user: that user's rows at the key are set aside with the team's;
    # `'-'` for team rows only. A token bounded to one user acts as that user.
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    # The key of the requirement, hypothesis, experiment or decision to set aside.
    memory_key: str = Field(min_length=1, max_length=1024)
    # Why: priority, constraint, scope, premise or other; required unless restore.
    reason: SetAsideReason | None = None
    # A note kept on one line and cut to 300 characters; required with reason other.
    note: str = Field(default="", max_length=2000)
    # True takes the row back: its set-aside is removed and its status stays.
    restore: bool = False


class SetAsideRow(BaseModel):
    # A row at the key this call set aside or restored, by id and writer identity.
    memory_id: str
    agent: str
    user_id: str
    session_id: str
    # False when the row already read as asked, so nothing was written to it.
    changed: bool


class MemorySetAsideOutput(BaseModel):
    # The key sent.
    memory_key: str
    # Every row at the key this call wrote or found already as asked: the team's rows and
    # the caller's own.
    rows: list[SetAsideRow]
    # The state of the caller's own row at the key as this call left it, else the first
    # team row's.
    kind_state: KindState
    # Upstream notes on these rows that setting aside or restoring cleared.
    notes_settled: list[SettledNote] = Field(default_factory=list)
