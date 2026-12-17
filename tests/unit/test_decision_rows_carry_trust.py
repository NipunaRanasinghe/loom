"""Every op output model that serves memory rows either carries a decision's trust fields
(`origin`, `check_flags`) or says why it does not. A new model serving rows fails here
until it is in one of the two tables."""

from __future__ import annotations

import typing
from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel

from server.memory.api.models_trust import DecisionTrustOptional
from server.operations.registry import ALL_OPERATIONS

# The models that serve a decision row, each with an op that serves it.
DECISION_ROW_MODELS: dict[str, str] = {
    "server.memory.api.models_search._MemorySearchHit": "memory.search",
    "server.memory.api.models_crud.MemoryGetOutput": "memory.get",
    "server.memory.api.models_crud.MemoryGetByIdOutput": "memory.get_by_id",
    "server.memory.api.models_crud._MemoryListEntry": "memory.list",
    "server.memory.api.models_for_file._MemoryForFileHit": "memory.for_file",
    "server.memory.api.models_context.ContextUseGuidance": "context.pack",
    "server.memory.api.models_decision.DecisionRow": "decision.precedents",
    "server.memory.api.models_decision.QueueRow": "decision.review_queue",
    "server.identity.api.models_worklist.WorklistItem": "namespace.worklist",
    "server.memory.api.models_lifecycle._StackEntry": "memory.stack",
    "server.memory.api.models_graph._MemoryRelatedHit": "memory.related",
    "server.memory.api.models_temporal._MemoryTimelineEntry": "memory.timeline",
    "server.memory.api.models_conflicts._ConflictRow": "conflicts.list",
    "server.memory.api.models_inspect.InspectRow": "memory.inspect",
    "server.memory.api.models_lifecycle.MemoryEvidenceOutput": "memory.evidence",
    "server.tasks.api.models_question.QuestionPrecedent": "question.ask",
}

# The models that serve memory rows and no decision's trust fields, each with why.
NOT_DECISION_ROWS: dict[str, str] = {
    "server.erasure.api.models_speaker.SpeakerQuotingDecision": (
        "a decision quoting the person in an admin's speaker erasure preview, a write op's plan"
    ),
    "server.identity.api.models._SnapshotMemoryRow": (
        "stored columns exported for namespace.restore; trust fields are computed at read "
        "and are never stored or restored"
    ),
    "server.identity.api.models_findings.FindingEvidence": (
        "identifiers of a report's sample, no content served; the row is read through "
        "memory.get_by_id"
    ),
    "server.knowledge.api.models_corrections.CorrectionPlanTargetServed": (
        "the row a stored correction plan changes, as read when the plan was submitted"
    ),
    "server.memory.api.models_admin.ConsolidateMember": (
        "a member of an admin's merge preview, a write op's plan"
    ),
    "server.memory.api.models_admin.MemoryHealthTopRow": (
        "a health statistic of an admin report: counts and keys"
    ),
    # `serves_rows` misses it (its key is its node's), so its reason is listed by hand.
    "server.memory.api.models_chain.ChainRow": (
        "a row of a chain node: its kind, status, label and a short excerpt; a decision seed's "
        "trust fields come in seed_decision, and a node is read in full by its key"
    ),
    "server.memory.api.models_conflicts._ConflictCandidateMemory": (
        "a write op's echo of the rows it proposes to revise"
    ),
    "server.memory.api.models_kinds.KindAssessment": (
        "one assessment of a hypothesis row: the experiment's key and its outcome, whose row "
        "is served as a node of the chain"
    ),
    "server.memory.api.models_learnings._LearningEntry": (
        "a learning candidate not yet written as an active row: it has no edge and no review record"
    ),
    "server.memory.api.models_procedure.ProcedureReviseOutput": (
        "a procedure write's answer; never a decision row"
    ),
    "server.memory.api.models_proposals.MemoryProposal": (
        "a proposed row awaiting promotion: no edge and no review record yet"
    ),
    "server.memory.api.models_search._SearchTraceHit": (
        "a ranking trace for debugging search, not an answer an agent acts on"
    ),
}

TRUST_FIELDS = ("origin", "check_flags")
_CONTENT = frozenset({"memory_type", "value", "content_excerpt", "outcome"})


def _name(model: type[BaseModel]) -> str:
    return f"{model.__module__}.{model.__qualname__}"


def _models_in(annotation: Any, seen: dict[type[BaseModel], None]) -> None:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        if annotation not in seen:
            seen[annotation] = None
            for f in annotation.model_fields.values():
                _models_in(f.annotation, seen)
        return
    for arg in typing.get_args(annotation):
        _models_in(arg, seen)


def reachable(ops: Iterable[Any]) -> dict[str, tuple[type[BaseModel], set[str]]]:
    """Qualified name -> (model, the ops whose output reaches it)."""
    out: dict[str, tuple[type[BaseModel], set[str]]] = {}
    for op in ops:
        seen: dict[type[BaseModel], None] = {}
        _models_in(op.output_model, seen)
        for model in seen:
            out.setdefault(_name(model), (model, set()))[1].add(op.name)
    return out


def serves_rows(model: type[BaseModel]) -> bool:
    fields = model.model_fields
    return "memory_key" in fields and bool(_CONTENT & set(fields))


def unlisted(found: dict[str, tuple[type[BaseModel], set[str]]]) -> list[str]:
    listed = DECISION_ROW_MODELS.keys() | NOT_DECISION_ROWS.keys()
    return sorted(n for n, (m, _ops) in found.items() if serves_rows(m) and n not in listed)


def without_trust(found: dict[str, tuple[type[BaseModel], set[str]]]) -> list[str]:
    return sorted(
        n
        for n in DECISION_ROW_MODELS
        if n in found and not all(f in found[n][0].model_fields for f in TRUST_FIELDS)
    )


def test_each_decision_row_model_is_served_and_declares_the_trust_fields():
    found = reachable(ALL_OPERATIONS)
    for name, op in DECISION_ROW_MODELS.items():
        assert name in found, f"{name} is reached from no op"
        assert op in found[name][1], f"{name} is not reached from {op}"
    assert without_trust(found) == []


def test_the_tables_are_disjoint_and_each_reason_says_why():
    assert not DECISION_ROW_MODELS.keys() & NOT_DECISION_ROWS.keys()
    for name, reason in NOT_DECISION_ROWS.items():
        assert len(reason) >= 20, name


def test_every_model_serving_memory_rows_is_in_a_table():
    found = reachable(ALL_OPERATIONS)
    assert unlisted(found) == []
    # Every reason names a model still served.
    assert sorted(set(NOT_DECISION_ROWS) - set(found)) == []


class _Row(BaseModel):
    memory_key: str
    value: str


class _Answer(BaseModel):
    rows: list[_Row]


class _FakeOp:
    name = "fake.list"
    output_model = _Answer


def test_a_model_in_neither_table_fails():
    assert unlisted(reachable([_FakeOp()])) == [_name(_Row)]


def test_a_listed_model_without_the_fields_fails(monkeypatch):
    monkeypatch.setitem(DECISION_ROW_MODELS, _name(_Row), "fake.list")
    assert without_trust(reachable([_FakeOp()])) == [_name(_Row)]


def test_an_optional_model_carries_them_too():
    class _Hit(DecisionTrustOptional):
        memory_key: str
        value: str

    class _Hits(BaseModel):
        hits: list[_Hit]

    class _Op:
        name = "fake.hits"
        output_model = _Hits

    found = reachable([_Op()])
    assert all(f in found[_name(_Hit)][0].model_fields for f in TRUST_FIELDS)
