"""memory.update resolves its key with `agent` "*" / "-" and `user_id` /
`session_id` "-" read as unset, as memory.ask does: the SDKs' `Agent.call`
stamps "-" on every call, which must not narrow the key to rows written with
no user and no session."""

from __future__ import annotations

from typing import Any, get_args

import pytest
from pydantic import BaseModel

from server.code.api.models_common import _CodeIdentity
from server.knowledge.api.models_corrections import CorrectionPlanTarget
from server.knowledge.api.models_reports import KnowledgeReportsSubmitInput
from server.memory.api.models_common import IdentityName, _Identity
from server.memory.api.models_context import ContextPackInput
from server.memory.api.models_crud import (
    MemoryGetInput,
    MemoryListInput,
    MemorySetInput,
    MemoryUpdateInput,
)
from server.memory.api.models_lifecycle import MemoryCopyToInput, MemoryPromoteInput
from server.memory.api.models_observe import ObserveRecordInput
from server.memory.api.models_procedure import ProcedureMatchInput
from server.memory.api.models_temporal import MemoryHistoryInput
from server.memory.app import update as update_mod
from server.operations.registry import ALL_OPERATIONS

_SCOPE = {"org": "o", "namespace": "ns", "agent": "a"}
_BOTH = ("user_id", "session_id")

# Why a model outside the code plane's identity model keeps `user_id` or `session_id` a
# plain string: an empty value means something other than `-` there, or the field is no
# identity a memory row is stored under. Every other op that declares one reads an empty
# value as `-`.
_ANY = "an empty one names any user or session: the key is resolved across the namespace"
_NOT_GIVEN = "an optional filter: an empty one is not given"
_AS_SENT = "an optional filter matched as sent: unset or `*` reads every value"
_CONVERSATION = "the owner of conversation turns and saved messages, stored on their rows"
_DOCUMENT = "the authoring session stamped on a document; the handler stores an empty one as `-`"
_RUN = "the user and session of a run's ledger row; the handler reads an empty one as `-`"


def _plain(model: str, reason: str, *fields: str) -> dict[str, str]:
    """The reason of each plain field of `model`: both fields when none is named."""
    return {f"{model}.{field}": reason for field in fields or _BOTH}


_PLAIN_FIELDS: dict[str, str] = {
    **_plain("MemoryUpdateInput", _ANY),
    **_plain("MemoryAmendInput", _ANY),
    **_plain("MemoryApplyEverywhereInput", _ANY),
    **_plain("MemorySearchInput", _NOT_GIVEN),
    **_plain("MemorySearchTraceInput", _NOT_GIVEN),
    **_plain("MemoryChangesInput", _AS_SENT),
    **_plain("MemoryClearInput", "the user whose rows a bulk delete removes, as sent", "user_id"),
    **_plain("MemoryExportEvidenceInput", _NOT_GIVEN, "session_id"),
    **_plain(
        "MemoryImportEvidenceInput",
        "the user stamped on evidence chunks; an empty one keeps each chunk's",
        "user_id",
    ),
    **_plain("EvidenceChunk", "a row of `loom.memory_chunks`, which is no memory row"),
    **_plain("EvidenceDigest", "a row of `loom.session_summaries`, which is no memory row"),
    **_plain(
        "MemoryOwnerReportInput",
        "the user a report is about; an empty one is the caller's own",
        "user_id",
    ),
    **_plain("NamespaceInventoryInput", "the user and session a narrowed read scope counts for"),
    **_plain(
        "MemoryHeldStatusInput",
        "the user and session a narrowed read scope reads as; the held_id names the row",
    ),
    **_plain("_SnapshotMemoryRow", "a snapshot's memory row, restored as it was stored"),
    **_plain("PolicyCheckInput", "a dry run of the policy rules: no row is written or looked up"),
    **_plain("BudgetStatusInput", _NOT_GIVEN, "user_id"),
    **_plain("CostSummaryInput", _NOT_GIVEN, "user_id"),
    **_plain("CostRecordTurnsInput", "the user and session of cost rows"),
    **_plain("ConversationCreateInput", _CONVERSATION, "user_id"),
    **_plain("ConversationAppendInput", _CONVERSATION, "user_id"),
    **_plain("ConversationImportInput", _CONVERSATION, "user_id"),
    **_plain("ConversationSaveMessageInput", _CONVERSATION, "user_id"),
    **_plain("ConversationUnsaveMessageInput", _CONVERSATION, "user_id"),
    **_plain("ConversationSavedStatusInput", _CONVERSATION, "user_id"),
    **_plain("ConversationListSavedMessagesInput", _CONVERSATION, "user_id"),
    **_plain("ConversationSearchSavedMessagesInput", _CONVERSATION, "user_id"),
    **_plain("ConversationSearchInput", _NOT_GIVEN, "user_id"),
    **_plain("KnowledgeAddInput", _DOCUMENT, "session_id"),
    **_plain("KnowledgeBulkAddInput", _DOCUMENT, "session_id"),
    **_plain("KnowledgeIngestInput", _DOCUMENT, "session_id"),
    **_plain("KnowledgeUpsertInput", _DOCUMENT, "session_id"),
    **_plain(
        "KnowledgeSynthesizeInput",
        "the user whose spend cap the synthesis is checked against",
        "user_id",
    ),
    **_plain("PushConfigureInput", "who configured a source's push, stored on its registration"),
    **_plain("RunBeginInput", _RUN),
    **_plain("RunCompleteInput", _RUN),
    **_plain("RunGradeInput", _NOT_GIVEN, "session_id"),
    **_plain("RunListInput", _NOT_GIVEN, "session_id"),
    **_plain(
        "CodeSessionTimelineInput",
        "the session a timeline shows, no identity of a memory row; `-` or an empty one names none",
        "session_id",
    ),
}


def _models(annotation: Any, seen: set[type[BaseModel]]) -> set[type[BaseModel]]:
    """`annotation`'s model and every model nested in its fields, through containers
    and unions."""
    for inner in get_args(annotation):
        _models(inner, seen)
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        if annotation not in seen:
            seen.add(annotation)
            for field in annotation.model_fields.values():
                _models(field.annotation, seen)
    return seen


@pytest.mark.parametrize(
    ("model", "scope", "user", "session"),
    [
        (MemorySetInput, {**_SCOPE, "memory_key": "k", "value": "v"}, "user_id", "session_id"),
        (MemoryGetInput, {**_SCOPE, "memory_key": "k"}, "user_id", "session_id"),
        (MemoryHistoryInput, {**_SCOPE, "memory_key": "k"}, "user_id", "session_id"),
        (MemoryListInput, _SCOPE, "user_id", "session_id"),
        # A model that declares the two fields again keeps the rule.
        (ContextPackInput, _SCOPE, "user_id", "session_id"),
        (MemoryPromoteInput, {**_SCOPE, "memory_key": "k"}, "user_id", "session_id"),
        (
            MemoryCopyToInput,
            {"from_org": "o", "from_namespace": "ns", "memory_key": "k", "to_namespace": "t"},
            "from_user_id",
            "from_session_id",
        ),
        # A model outside the shared one that reads or writes a memory row by its identity.
        (ProcedureMatchInput, {"org": "o", "namespace": "ns", "situation": "s"}, *_BOTH),
        (ObserveRecordInput, {**_SCOPE, "tool_name": "Bash"}, *_BOTH),
        (
            KnowledgeReportsSubmitInput,
            {"org": "o", "namespace": "ns", "kind": "incorrect", "problem": "p"},
            *_BOTH,
        ),
        # A model nested in an op's input: the row a correction plan's item changes.
        (CorrectionPlanTarget, {"memory_key": "k"}, *_BOTH),
    ],
)
def test_an_empty_user_or_session_is_the_absent_one(
    model: Any, scope: dict[str, Any], user: str, session: str
) -> None:
    """A write that sends an empty `user_id` or `session_id` stores the row under `-`,
    and an op that addresses the row by its identity asks for `-` when it is sent one:
    a read, a promotion, and a copy by the source row's user and session. A write that
    kept the empty string stored a row `memory.history`, which reads a version's user as
    `-`, never listed."""
    sent = model(**scope, **{user: "", session: ""})
    assert (getattr(sent, user), getattr(sent, session)) == ("-", "-")
    named = model(**scope, **{user: "u1", session: " "})
    assert (getattr(named, user), getattr(named, session)) == ("u1", " ")


def test_every_op_reads_an_empty_user_or_session_as_absent_or_says_why_not() -> None:
    """The rule is the field's type. Every model an op takes as input, the models nested
    in it included, carries it on each `user_id` and `session_id` and each field ending
    in either, unless the field is named above with its reason or the model carries the
    code plane's identity, where the user rides along for trace attribution. A field
    declared with a plain `str` drops the rule and fails here, also beside an exempt field
    of its model."""
    (rule,) = IdentityName.__metadata__
    plain: set[str] = set()
    modules: dict[str, set[str]] = {}
    shared: set[str] = set()
    for op in ALL_OPERATIONS:
        for model in _models(op.input_model, set()):
            if issubclass(model, _CodeIdentity):
                continue
            named = [name for name in model.model_fields if name.endswith(_BOTH)]
            if not named:
                continue
            modules.setdefault(model.__name__, set()).add(model.__module__)
            if issubclass(model, _Identity):
                shared.add(model.__name__)
            plain |= {
                f"{model.__name__}.{name}"
                for name in named
                if rule not in model.model_fields[name].metadata
            }
    assert not plain - set(_PLAIN_FIELDS), sorted(plain - set(_PLAIN_FIELDS))
    assert not set(_PLAIN_FIELDS) - plain, "an exemption names a field that is not plain"
    # A field is named by its model, so two such models never share a name, and a model
    # on the shared identity model is never exempt.
    assert not {name for name, where in modules.items() if len(where) > 1}
    assert not {key for key in _PLAIN_FIELDS if key.split(".")[0] in shared}


def test_an_empty_run_id_is_kept() -> None:
    """The rule covers the user and the session only: the run ops read an empty
    `run_id` as sent."""
    assert _Identity(**_SCOPE, run_id="").run_id == ""


async def _resolution_params(**identity: str) -> dict[str, Any]:
    seen: list[dict[str, Any]] = []

    class _CH:
        async def query_all(self, _sql: str, params: Any = None) -> list[dict[str, Any]]:
            seen.append(params)
            return [{"memory_id": "m"}]

    inp = MemoryUpdateInput(org="o", namespace="ns", memory_key="k", value="v", **identity)
    await update_mod.live_rows_for_key(inp, _CH())
    return seen[0]


@pytest.mark.parametrize(
    "identity",
    [
        {"agent": "-", "user_id": "-", "session_id": "-"},
        {"agent": "*", "user_id": "-", "session_id": "-"},
        {"agent": "", "user_id": "", "session_id": ""},
    ],
)
async def test_the_identity_sentinels_resolve_the_key_namespace_wide(identity):
    params = await _resolution_params(**identity)
    assert not {"agent", "user_id", "session_id"} & params.keys()


async def test_a_user_or_session_star_is_a_literal_value_as_in_ask():
    params = await _resolution_params(user_id="*", session_id="*")
    assert (params["user_id"], params["session_id"]) == ("*", "*")


async def test_a_named_identity_still_narrows_the_key():
    params = await _resolution_params(agent="writer", user_id="u1", session_id="s1")
    assert (params["agent"], params["user_id"], params["session_id"]) == ("writer", "u1", "s1")
