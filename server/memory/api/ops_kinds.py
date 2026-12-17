"""Operations over the wire models in `server.memory.api.models_kinds`: the record ops of
the kinds of development knowledge other than a decision (`decision.record`), and
`memory.set_aside`, which sets a row of any of the four kinds aside; and `memory.chain`
(`server.memory.api.models_chain`), which reads the typed path through a row."""

from __future__ import annotations

from server.memory.api.models_chain import MemoryChainInput, MemoryChainOutput
from server.memory.api.models_kinds import (
    ExperimentRecordInput,
    ExperimentRecordOutput,
    HypothesisRecordInput,
    HypothesisRecordOutput,
    MemorySetAsideInput,
    MemorySetAsideOutput,
    RequirementRecordInput,
    RequirementRecordOutput,
)
from server.memory.app.chain import handle_memory_chain
from server.memory.app.kind_records import (
    handle_experiment_record,
    handle_hypothesis_record,
    handle_memory_set_aside,
    handle_requirement_record,
)
from server.operations.base import Operation, Role

hypothesis_record = Operation(
    name="hypothesis.record",
    maturity="experimental",
    input_model=HypothesisRecordInput,
    output_model=HypothesisRecordOutput,
    handler=handle_hypothesis_record,
    # The same key restates the writer's record; the record plane is versioned.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    # A coding plugin records what its person stated in the session, as decision.record.
    session_content=True,
)

requirement_record = Operation(
    name="requirement.record",
    maturity="experimental",
    input_model=RequirementRecordInput,
    output_model=RequirementRecordOutput,
    handler=handle_requirement_record,
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    session_content=True,
)

experiment_record = Operation(
    name="experiment.record",
    maturity="experimental",
    input_model=ExperimentRecordInput,
    output_model=ExperimentRecordOutput,
    handler=handle_experiment_record,
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
    session_content=True,
)

memory_set_aside = Operation(
    name="memory.set_aside",
    maturity="experimental",
    input_model=MemorySetAsideInput,
    output_model=MemorySetAsideOutput,
    handler=handle_memory_set_aside,
    # A repeat finds each row already as asked and writes nothing.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
)

memory_chain = Operation(
    name="memory.chain",
    maturity="experimental",
    input_model=MemoryChainInput,
    output_model=MemoryChainOutput,
    handler=handle_memory_chain,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

OPERATIONS: list[Operation] = [
    hypothesis_record,
    requirement_record,
    experiment_record,
    memory_set_aside,
    memory_chain,
]
