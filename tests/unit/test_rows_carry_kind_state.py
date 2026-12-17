"""Every op output model that serves memory rows either carries `kind_state` or says why it
does not. A new model serving rows fails here until it is in one of the two tables, and a
model listing `KindStateOptional` before a base that brings a serializer, which would put
`kind_state` or the trust fields on rows of no kind, fails too."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel

from server.operations.registry import ALL_OPERATIONS
from tests.unit.test_decision_rows_carry_trust import (
    NOT_DECISION_ROWS,
    _name,
    reachable,
    serves_rows,
)

# The models that serve a row of a kind, each with an op that serves it.
KIND_ROW_MODELS: dict[str, str] = {
    "server.memory.api.models_search._MemorySearchHit": "memory.search",
    "server.memory.api.models_crud.MemoryGetOutput": "memory.get",
    "server.memory.api.models_crud.MemoryGetByIdOutput": "memory.get_by_id",
    "server.memory.api.models_crud._MemoryListEntry": "memory.list",
    "server.memory.api.models_for_file._MemoryForFileHit": "memory.for_file",
    "server.memory.api.models_context.ContextUseGuidance": "context.pack",
    "server.memory.api.models_lifecycle._StackEntry": "memory.stack",
    "server.identity.api.models_worklist.WorklistItem": "namespace.worklist",
    "server.memory.api.models_chain.ChainRow": "memory.chain",
}

# The models that serve memory rows and no `kind_state`, each with why.
NOT_KIND_ROWS: dict[str, str] = {
    # The trust census's rows without trust fields, but those that carry `kind_state`.
    **{n: why for n, why in NOT_DECISION_ROWS.items() if n not in KIND_ROW_MODELS},
    "server.memory.api.models_graph._MemoryRelatedHit": (
        "dedup neighbours of one row, read for merging; kind state is read through memory.get"
    ),
    "server.memory.api.models_temporal._MemoryTimelineEntry": (
        "one key's past versions; a version's state is not the row's current state"
    ),
    "server.memory.api.models_conflicts._ConflictRow": (
        "two rows' texts compared for a conflict; kind state is read through memory.get"
    ),
    "server.memory.api.models_inspect.InspectRow": (
        "an inspection of stored columns, tags included"
    ),
    "server.memory.api.models_lifecycle.MemoryEvidenceOutput": (
        "the evidence behind one memory; its kind state is read through memory.get"
    ),
    "server.memory.api.models_decision.DecisionRow": (
        "decision rows only, whose stage is served as `stage`"
    ),
    "server.tasks.api.models_question.QuestionPrecedent": (
        "decision rows only, whose stage is served as `stage`"
    ),
    "server.memory.api.models_decision.QueueRow": (
        "decision rows waiting for a person's review or marked wrong, served by "
        "decision.review_queue; a set-aside decision's kind state is read through memory.get"
    ),
}


def test_each_kind_row_model_is_served_and_declares_kind_state() -> None:
    found = reachable(ALL_OPERATIONS)
    for name, op in KIND_ROW_MODELS.items():
        assert name in found, f"{name} is reached from no op"
        assert op in found[name][1], f"{name} is not reached from {op}"
        assert "kind_state" in found[name][0].model_fields, name


def test_the_tables_are_disjoint_and_each_reason_says_why() -> None:
    assert not KIND_ROW_MODELS.keys() & NOT_KIND_ROWS.keys()
    for name, reason in NOT_KIND_ROWS.items():
        assert len(reason) >= 20, name


def test_every_model_serving_memory_rows_is_in_a_table() -> None:
    found = reachable(ALL_OPERATIONS)
    listed = KIND_ROW_MODELS.keys() | NOT_KIND_ROWS.keys()
    assert sorted(n for n, (m, _ops) in found.items() if serves_rows(m) and n not in listed) == []
    # Every reason names a model still served.
    assert sorted(set(NOT_KIND_ROWS) - set(found)) == []


def _built(model: type[BaseModel]) -> BaseModel:
    """`model` with only its required fields, unvalidated: a nested model built the same
    way, anything else None."""
    values: dict[str, Any] = {}
    for name, f in model.model_fields.items():
        if f.is_required():
            kind = f.annotation
            nested = isinstance(kind, type) and issubclass(kind, BaseModel)
            values[name] = _built(kind) if nested else None  # type: ignore[arg-type]
    return model.model_construct(**values)


@pytest.mark.parametrize("name", sorted(KIND_ROW_MODELS))
def test_each_kind_row_model_leaves_out_an_unset_kind_state_and_trust(name: str) -> None:
    model = reachable(ALL_OPERATIONS)[name][0]
    dumped = _built(model).model_dump(mode="json", warnings=False)
    assert "kind_state" not in dumped and "origin" not in dumped, _name(model)
