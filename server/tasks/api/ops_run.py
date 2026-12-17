"""The `run.*` operation declarations; their wire models are in `models_run`."""

from __future__ import annotations

from server.operations.base import Operation, Role
from server.tasks.api.models_run import (
    RunActiveInput,
    RunActiveOutput,
    RunBeginInput,
    RunBeginOutput,
    RunCompleteInput,
    RunCompleteOutput,
    RunGetInput,
    RunGetOutput,
    RunGradeInput,
    RunGradeOutput,
    RunIntentInput,
    RunIntentOutput,
    RunListInput,
    RunListOutput,
    RunProgressInput,
    RunProgressOutput,
    RunRelianceInput,
    RunRelianceOutput,
    RunRetractCreditInput,
    RunRetractCreditOutput,
)
from server.tasks.app.run import (
    handle_run_begin,
    handle_run_complete,
    handle_run_get,
    handle_run_grade,
    handle_run_list,
    handle_run_reliance,
    handle_run_retract_credit,
)
from server.tasks.app.run_active import handle_run_active
from server.tasks.app.run_intent import handle_run_intent
from server.tasks.app.run_progress import handle_run_progress

run_begin = Operation(
    name="run.begin",
    session_content=True,
    input_model=RunBeginInput,
    output_model=RunBeginOutput,
    handler=handle_run_begin,
    # Re-sending the same run_id replaces the row (RMT), never duplicates.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
)

run_complete = Operation(
    name="run.complete",
    session_content=True,
    input_model=RunCompleteInput,
    output_model=RunCompleteOutput,
    handler=handle_run_complete,
    # A close after the client's credits only the memories no close reported, but two
    # racing may each credit a memory neither found reported.
    idempotent=False,
    required_role=Role.WRITER,
    audit=True,
)

run_progress = Operation(
    name="run.progress",
    maturity="experimental",
    # Hooks send the reply's first sentence and the commands they chose, as run.begin does.
    session_content=True,
    input_model=RunProgressInput,
    output_model=RunProgressOutput,
    handler=handle_run_progress,
    # Omitted fields keep; a replay writes the same values.
    idempotent=True,
    required_role=Role.WRITER,
    audit=False,
)

run_intent = Operation(
    name="run.intent",
    maturity="experimental",
    # A declared intent carries the run's one-sentence summary, and paths and symbols
    # name what a session is working on.
    session_content=True,
    input_model=RunIntentInput,
    output_model=RunIntentOutput,
    handler=handle_run_intent,
    # A repeated report merges into its keys (first_seen and last_seen are min and max).
    idempotent=True,
    required_role=Role.WRITER,
    audit=False,
)

run_get = Operation(
    name="run.get",
    input_model=RunGetInput,
    output_model=RunGetOutput,
    handler=handle_run_get,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

run_active = Operation(
    name="run.active",
    maturity="experimental",
    input_model=RunActiveInput,
    output_model=RunActiveOutput,
    handler=handle_run_active,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

run_reliance = Operation(
    name="run.reliance",
    maturity="experimental",
    input_model=RunRelianceInput,
    output_model=RunRelianceOutput,
    handler=handle_run_reliance,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

run_list = Operation(
    name="run.list",
    input_model=RunListInput,
    output_model=RunListOutput,
    handler=handle_run_list,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

run_grade = Operation(
    name="run.grade",
    maturity="experimental",
    input_model=RunGradeInput,
    output_model=RunGradeOutput,
    handler=handle_run_grade,
    # A regrade with the same verdict and source changes nothing.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
)

run_retract_credit = Operation(
    name="run.retract_credit",
    maturity="experimental",
    input_model=RunRetractCreditInput,
    output_model=RunRetractCreditOutput,
    handler=handle_run_retract_credit,
    # Retracting twice cancels once: the second call finds every net at zero.
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
)

OPERATIONS: list[Operation] = [
    run_begin,
    run_complete,
    run_progress,
    run_intent,
    run_get,
    run_active,
    run_reliance,
    run_list,
    run_grade,
    run_retract_credit,
]
