"""Native orchestration with replayed model turns and offline authenticated-tool seams."""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any

import httpx
import pytest

from server.assistant.app import agent, evidence, runtime, service, tools
from server.assistant.app.tools import Receipt
from server.assistant.domain import context, history
from server.code.api.models_symbol import CodeSymbolInput
from server.core.errors import AssistantUpstreamError, AuthInsufficientError, classified
from server.llm import agent as model
from server.llm.agent_bedrock import BedrockStream, converse_body
from server.llm.agent_http import AnthropicStream, ChatCompletionsStream
from server.observability import cost_accumulator
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.transport import mcp_call


@pytest.fixture
def offline(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, Any]]:
    calls: list[tuple[str, Any]] = []
    monkeypatch.setattr(settings, "assistant_enabled", True)
    monkeypatch.setattr(settings, "assistant_provider", "fake")
    monkeypatch.setattr(settings, "assistant_model", "")
    monkeypatch.setattr(settings, "assistant_price_model", "")
    monkeypatch.setattr(settings, "assistant_max_context_bytes", 200000)
    monkeypatch.setattr(settings, "assistant_max_tokens", 1000000)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: True)

    async def affordable(*args: Any) -> None:
        return None

    async def request(self: tools.Tools, name: str, args: dict[str, Any]) -> dict[str, Any]:
        calls.append((name, args))
        return {"results": []}

    monkeypatch.setattr(runtime, "_afford", affordable)
    monkeypatch.setattr(tools.Tools, "_request", request)
    return calls


def run(question: str = "our deployment policy") -> tuple[agent.State, list[dict[str, Any]]]:
    async def answer() -> tuple[agent.State, list[dict[str, Any]]]:
        state = agent.State()
        chunks = [
            frame
            async for frame in agent.run(
                "org",
                "ns",
                "answer-token",
                "viewer",
                [{"role": "user", "content": question}],
                state,
            )
        ]
        return state, chunks

    return asyncio.run(answer())


def test_host_context_precedes_the_first_model_request(
    offline: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Replay:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            assert [name for name, _ in offline] == ["loom_memory_search", "loom_knowledge_search"]
            assert [m["role"] for m in messages][-4:] == ["assistant", "tool", "assistant", "tool"]
            assert "answer-token" not in json.dumps(messages)
            assert len(descriptors) < len(tools.Tools("org", "ns", "t", "r").operations)
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = "Nothing stored in Loom answers this."
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    state, chunks = run()
    assert state.turns == 1 and len(state.receipts) == 2
    assert {r.origin for r in state.receipts} == {"host_context"}
    assert chunks[-1]["usage"]["prompt_tokens"] == 100


def _planned_symbol_request() -> tuple[str, dict[str, Any]]:
    """What the chat sends for the symbol lookup the host plans for a question that
    names `authorize_request`."""
    return (
        "loom_code_symbol",
        {
            "name": "authorize_request",
            "include_history": False,
            "include_examples": False,
            "lead": False,
            "token_budget": settings.assistant_max_tool_result_chars // 8,
            "org": "org",
        },
    )


def test_a_question_that_names_a_symbol_reads_it_before_the_first_model_request(
    offline: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Replay:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            # A plan the tool bound refuses fails the answer before this request.
            assert offline == [_planned_symbol_request()]
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = "Nothing stored in Loom answers this."
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    state, _ = run("Who calls `authorize_request`?")
    assert state.turns == 1
    assert [(r.op, r.origin) for r in state.receipts] == [("code.symbol", "host_context")]


_SEARCHES = ["memory.search", "knowledge.search"]
_WORKLIST_THEN_CATALOG = ["namespace.worklist", "insights.catalog"]

# One row per branch of the plan. A new branch adds its row here, which also sends its
# read through the tool bound.
_ROUTES = [
    ("Where is function `run_agent` implemented?", ["code.symbol"]),
    ("How does repository code enforce isolation?", ["code.search"]),
    ("How do I use Loom?", ["help.search"]),
    ("How many calls ran?", ["insights.catalog"]),
    # What waits for a decision is the worklist, read before the count rule.
    ("What waits for a decision here?", ["namespace.worklist"]),
    ("Which proposals are pending review?", ["namespace.worklist"]),
    # A count of what waits reads the worklist first and keeps the catalog: the
    # worklist counts conflicts, proposals and stale verifications, and other things
    # wait too.
    ("How many conflicts are waiting?", _WORKLIST_THEN_CATALOG),
    ("How many memories are still waiting for an embedding?", _WORKLIST_THEN_CATALOG),
    ("What is the trend of pending proposals this month?", _WORKLIST_THEN_CATALOG),
    # Conflicts are rows that wait, however the question names them; how to settle one is
    # help.
    ("Why so many conflicts?", ["namespace.worklist"]),
    ("Is this conflict still there?", ["namespace.worklist"]),
    # A decision made, and how to settle a conflict, are not about waiting rows.
    ("What did we decide about the deploy window?", _SEARCHES),
    ("How do I resolve a conflict?", ["help.search"]),
    ("How do I resolve conflicts?", ["help.search"]),
]


@pytest.mark.parametrize(("question", "operations"), _ROUTES)
def test_initial_context_routes_without_a_model(question: str, operations: list[str]) -> None:
    assert [op for op, _ in context.initial([question])] == operations


@pytest.mark.parametrize(("question", "operations"), _ROUTES)
def test_every_planned_read_is_inside_the_tool_bound(
    offline: list, question: str, operations: list[str]
) -> None:
    plan = context.initial([question])

    async def scenario() -> None:
        tool = tools.Tools("org", "ns", "t", "r")
        for op, args in plan:
            await tool.call("loom_" + op.replace(".", "_"), args, origin="host_context")

    # The transport is replaced here, so the bound is the one check a planned read meets.
    asyncio.run(scenario())
    assert [name for name, _ in offline] == ["loom_" + op.replace(".", "_") for op in operations]
    for (_, sent), (_, planned) in zip(offline, plan, strict=True):
        assert {k: sent[k] for k in planned if k in sent} == planned


def _first_request(monkeypatch: pytest.MonkeyPatch, history: list[dict[str, str]]) -> list:
    """The messages the first model request of an answer to `history` carries; the host's
    reads before it are in the `offline` fixture's calls."""
    sent: list[list] = []

    class Replay:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            sent.append(list(messages))
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = "Nothing stored in Loom answers this."
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())

    async def answer() -> None:
        async for _ in agent.run("org", "ns", "answer-token", "viewer", history, agent.State()):
            pass

    asyncio.run(answer())
    return sent[0]


def test_a_follow_up_searches_with_the_subject_asked_about_before(
    offline: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    history = [
        {"role": "user", "content": "How do leases renew?"},
        {"role": "assistant", "content": "Each holder renews its lease every 30 seconds."},
        {"role": "user", "content": "And what happens if renewal fails?"},
    ]
    _first_request(monkeypatch, history)
    # The newest question first, then the earlier one; the answer between them is no
    # question and is not searched for.
    query = "And what happens if renewal fails?\nHow do leases renew?"
    assert [(name, args["query"]) for name, args in offline] == [
        ("loom_memory_search", query),
        ("loom_knowledge_search", query),
    ]


@pytest.mark.parametrize(
    ("questions", "operations"),
    [
        (["What waits for my review?", "Who wrote the deploy runbook?"], _SEARCHES),
        (["How many memories were written this week?", "What does Ada prefer?"], _SEARCHES),
        (["Who wrote the deploy runbook?", "What waits for my review?"], ["namespace.worklist"]),
    ],
)
def test_a_change_of_topic_is_planned_as_the_newest_question_asks(
    questions: list[str], operations: list[str]
) -> None:
    assert [op for op, _ in context.initial(questions)] == operations


def test_a_change_of_topic_searches_with_one_earlier_question_not_the_conversation() -> None:
    leases = ["How do leases renew?", "What if a holder restarts?", "Who renews after failover?"]
    plan = context.initial([*leases, "What does Ada prefer?"])
    assert {args["query"] for _, args in plan} == {
        "What does Ada prefer?\nWho renews after failover?"
    }


@pytest.mark.parametrize(
    ("sent", "query"),
    [
        (
            "Context: Review queue page\n\nWhat did we decide about the deploy window?",
            "What did we decide about the deploy window?",
        ),
        # The item "Ask about this" names is what the question is about: it is searched for,
        # first, so a long question never cuts it.
        (
            'Context: Memories page, memory "user/pref/lang"\n\nWhat does this mean?',
            'memory "user/pref/lang"\nWhat does this mean?',
        ),
        (
            'Context: Memories page, memory "user/pref/lang"\n\n' + "Why " * 200,
            ('memory "user/pref/lang"\n' + "Why " * 200)[:500],
        ),
        # Its words choose no read: a key that holds "loom" is no question about Loom.
        (
            'Context: Memories page, memory "deploy/loom-window"\n\nWhy did this change?',
            'memory "deploy/loom-window"\nWhy did this change?',
        ),
    ],
)
def test_the_page_a_question_is_asked_from_stays_out_of_its_plan(
    offline: list, monkeypatch: pytest.MonkeyPatch, sent: str, query: str
) -> None:
    messages = _first_request(monkeypatch, [{"role": "user", "content": sent}])
    assert [(name, args["query"]) for name, args in offline] == [
        ("loom_memory_search", query),
        ("loom_knowledge_search", query),
    ]
    # The model still reads the question as it was sent, its page included.
    assert {"role": "user", "content": sent} in messages


def test_the_model_is_offered_no_input_the_mcp_listing_hides() -> None:
    offered = tools.Tools("org", "ns", "t", "r").descriptors(
        context.relevant({"code.symbol", "insights.catalog", "help.search"})
    )
    by_name = {t["function"]["name"]: t["function"]["parameters"]["properties"] for t in offered}
    # `lead` is accepted when a call names it and costs the model no schema text.
    assert set(by_name["loom_code_symbol"]) == {
        "agent",
        "user_id",
        "name",
        "symbol_id",
        "include_body",
        "include_history",
        "include_examples",
    }
    marked = [
        (tool, k)
        for tool, props in by_name.items()
        for k, v in props.items()
        if "x-mcp-hidden" in v
    ]
    assert marked == []


def test_every_tool_the_model_may_be_offered_says_what_it_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # With a ClickHouse user per statement the SQL tool is offered too.
    monkeypatch.setattr(type(settings), "ch_users_per_statement", lambda _: True)
    every = context.relevant({"insights.catalog", "help.search"})
    offered = tools.Tools("org", "ns", "t", "r").descriptors(every)
    assert {t["function"]["name"] for t in offered} == {
        "loom_" + op.replace(".", "_") for op in every
    }
    for tool in offered:
        name, text = tool["function"]["name"], tool["function"]["description"]
        # One sentence on what the tool does: not its own name, not its handler's notes,
        # and no other tool, which the model may not be offered (`agent._arguments`).
        assert "\n" not in text and text.endswith(".") and ". " not in text, (name, text)
        assert "loom_" not in text, (name, text)
        assert [op for op in OPERATIONS_BY_NAME if op in text] == [], (name, text)


def test_the_assistant_connection_accepts_the_planned_symbol_read() -> None:
    _, planned = _planned_symbol_request()
    op = OPERATIONS_BY_NAME["code.symbol"]
    read = mcp_call._validated_input(1, op, planned, "rid", toolset="assistant")
    assert isinstance(read, CodeSymbolInput) and read.lead is False
    assert (read.name, read.include_history, read.include_examples) == (
        "authorize_request",
        False,
        False,
    )
    # A lookup that names no `lead`, as the model's do, is served with the block.
    unnamed = {k: v for k, v in planned.items() if k != "lead"}
    served = mcp_call._validated_input(2, op, unnamed, "rid", toolset="assistant")
    assert isinstance(served, CodeSymbolInput) and served.lead is True


@pytest.mark.parametrize(
    ("question", "offered"),
    [("How many memories are still waiting for an embedding?", True), ("What waits here?", False)],
)
def test_a_count_of_what_waits_keeps_the_sql_tools(question: str, offered: bool) -> None:
    plan = {op for op, _ in context.initial([question])}
    names = {
        t["function"]["name"]
        for t in tools.Tools("org", "ns", "t", "r").descriptors(context.relevant(plan))
    }
    # `agent._arguments` refuses a call to a tool the plan did not offer.
    assert ({"loom_insights_catalog", "loom_insights_query"} <= names) is offered
    assert "loom_namespace_worklist" in names


@pytest.mark.parametrize(
    "plan", [set(_SEARCHES), {"code.symbol"}, {"help.search"}, {"insights.catalog"}, set()]
)
def test_the_worklist_is_offered_whatever_the_plan(plan: set[str]) -> None:
    offered = tools.Tools("org", "ns", "t", "r").descriptors(context.relevant(plan))
    by_name = {t["function"]["name"]: t["function"] for t in offered}
    # A question the rule missed still has the tool; its limit is the connection's, and
    # its one input names at most one kind, with no null alternative.
    assert by_name["loom_namespace_worklist"]["parameters"]["properties"] == {
        "kinds": {"type": "array", "items": {"type": "string", "maxLength": 64}, "maxItems": 1}
    }
    assert by_name["loom_namespace_worklist"]["description"] == (
        "List what waits for a person's decision in this namespace: each kind's total "
        "when `kinds` is empty, and up to five rows of the one kind `kinds` names."
    )


def _widest_worklist_answer(named: str, limit: int) -> dict[str, Any]:
    """The largest answer an assistant call that names the kind `named` can get: the
    kind's rows at the limit (items or entries by the kind's `row`), every kind's row, a
    line of `not_listed` for every kind and one unknown name."""
    from server.identity.api.models_worklist import (
        NamespaceWorklistOutput,
        WorklistEntry,
        WorklistItem,
        WorklistKind,
        WorklistNotListed,
    )
    from server.memory.domain.worklist import GRADED_COVERS, KINDS, RUNS_EXAMINED, SERVED_COVERS

    served = "2026-01-01T00:00:00"
    listed = next(k for k in KINDS if k.kind == named)
    item = WorklistItem(
        kind=named,
        memory_key="k" * 200,
        memory_id="00000000-0000-0000-0000-000000000000",
        version=10**6,
        agent="a" * 64,
        user_id="u" * 64,
        session_id="s" * 64,
        source_class="extracted",
        sensitivity="medium",
        updated_at=served,
        served_count=10**6,
        served_agents=10**6,
        last_served_at=served,
        used_count=10**6,
        harm_count=10**6,
        verified_by="process:" + "v" * 64,
        verified_at=served,
        # The longer of the two states an item of changed evidence carries.
        state="source_changed",
        steward="group:" + "g" * 64,
        responsible="r" * 64,
        steward_problem="steward_no_grant",
        runs=10**6,
        runs_examined=RUNS_EXAMINED,
        runs_readable=RUNS_EXAMINED,
        grades={"pass": RUNS_EXAMINED, "fail": RUNS_EXAMINED, "ungraded": RUNS_EXAMINED},
        runs_sampled=False,
    )
    entry = WorklistEntry(
        kind=named,
        target_kind="definition",
        target_key="t" * 200,
        agent="a" * 64,
        ref="r" * 64,
        revision=10**6,
        state="s" * 64,
        label="l" * 200,
        waiting_since=served,
        steward="group:" + "g" * 64,
        responsible="r" * 64,
        steward_problem="steward_no_grant",
    )
    output = NamespaceWorklistOutput(
        org="o" * 64,
        namespace="n" * 64,
        computed_at=served,
        window_days=90,
        kinds=[
            WorklistKind(
                kind=k.kind,
                total=10**6,
                truncated=True,
                reason=k.reason,
                settle_op=k.settle_op,
                settle_role=k.settle_role,
                listing_role=k.listing_role,
                capped=True,
            )
            for k in KINDS
        ],
        items=[item] * limit if listed.row else [],
        entries=[] if listed.row else [entry] * limit,
        not_listed=[
            WorklistNotListed(
                kind=k.kind, cause="unavailable", listing_role="writer", code="C" * 64
            )
            for k in KINDS
        ],
        unknown_kinds=["x" * 64],
        served_recorded=True,
        served_covers=SERVED_COVERS,
        served_total=10**9,
        runs_evidence="not_recorded",
        graded_covers=GRADED_COVERS,
        fallback_steward="f" * 64,
        fallback_problem="steward_no_grant",
    )
    return output.model_dump(mode="json")


def test_the_widest_worklist_answer_for_one_named_kind_fits_the_tool_result_bound() -> None:
    from server.memory.domain.worklist import KINDS
    from server.operations.toolsets import ASSISTANT_FORCED_ARGS, ASSISTANT_LIST_CAPS

    limit = ASSISTANT_FORCED_ARGS["namespace.worklist"]["limit"]
    assert isinstance(limit, int)
    # The connection lists one kind a call: the bound below is one kind's rows.
    assert ASSISTANT_LIST_CAPS["namespace.worklist"] == {"kinds": 1}
    bound = type(settings).model_fields["assistant_max_tool_result_chars"].default
    for k in KINDS:
        answer = _widest_worklist_answer(k.kind, limit)
        assert len(answer["items"]) + len(answer["entries"]) == limit
        # The measure `Tools._request` refuses a result over. A new kind or a new field of
        # an item, an entry or a kind grows it.
        size = len(json.dumps(answer, ensure_ascii=False))
        assert size <= bound, (k.kind, size)


def test_an_assistant_worklist_call_that_names_no_kind_lists_none(offline: list) -> None:
    async def scenario() -> Receipt:
        tool = tools.Tools("org", "ns", "t", "r")
        return await tool.call("loom_namespace_worklist", {}, origin="host_context")

    receipt = asyncio.run(scenario())
    # The request and the receipt carry the empty list: the answer holds the totals alone.
    assert offline[0][1]["kinds"] == [] and offline[0][1]["limit"] == 5
    assert receipt.arguments["kinds"] == []


def test_an_assistant_worklist_call_that_names_one_kind_keeps_it(offline: list) -> None:
    async def scenario() -> None:
        tool = tools.Tools("org", "ns", "t", "r")
        await tool.call("loom_namespace_worklist", {"kinds": ["conflict"]}, origin="model_tool")

    asyncio.run(scenario())
    assert (offline[0][1]["kinds"], offline[0][1]["limit"]) == (["conflict"], 5)


def test_an_assistant_worklist_call_that_names_two_kinds_is_refused(offline: list) -> None:
    async def scenario() -> None:
        tool = tools.Tools("org", "ns", "t", "r")
        with pytest.raises(AssistantUpstreamError, match="outside its bounded schema"):
            await tool.call(
                "loom_namespace_worklist",
                {"kinds": ["conflict", "proposal"]},
                origin="model_tool",
            )
        assert tool.receipts == []

    asyncio.run(scenario())
    assert offline == []


def test_model_followup_is_adaptive_and_bounded(
    offline: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    turns: list[int] = []

    class Replay:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            turns.append(1)
            turn.sent = turn.usage_complete = True
            turn.usage = model.Usage(100, 10)
            if len(turns) == 1:
                turn.stop = "tool_calls"
                turn.calls = [model.ToolCall("next", "loom_memory_get", '{"memory_key":"policy"}')]
            else:
                turn.stop, turn.text = "stop", "Nothing stored in Loom answers this."
                yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    state, _ = run()
    assert state.turns == 2 and state.input_tokens == 200
    assert state.receipts[-1].origin == "model_tool"
    assert offline[-1] == (
        "loom_memory_get",
        {"memory_key": "policy", "org": "org", "namespace": "ns"},
    )


@pytest.mark.parametrize("name", ["loom_assistant_ask", "loom_memory_set", "loom_token_mint"])
def test_model_cannot_expand_the_tool_roster(
    offline: list, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    class Replay:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 1), "tool_calls"
            turn.calls = [model.ToolCall("attack", name, "{}")]
            if False:
                yield ""

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    with pytest.raises(AssistantUpstreamError, match="outside"):
        run()
    assert len(offline) == 2


def test_scope_and_duplicate_queries_refuse_before_dispatch(offline: list) -> None:
    async def scenario() -> None:
        tool = tools.Tools("org", "ns", "t", "r")
        with pytest.raises(AuthInsufficientError):
            await tool.call(
                "loom_memory_search", {"query": "x", "org": "other"}, origin="model_tool"
            )
        await tool.call(
            "loom_memory_search", {"query": "  Policy  ", "top_k": 3}, origin="host_context"
        )
        with pytest.raises(AssistantUpstreamError, match="repeated"):
            await tool.call(
                "loom_memory_search", {"query": "policy", "top_k": 10}, origin="model_tool"
            )

    asyncio.run(scenario())
    assert len(offline) == 1
    assert offline[0][1]["auto_touch"] is False


@pytest.mark.parametrize("mirrored", [False, True])
def test_cancellation_closes_the_model_and_accounts_once(
    offline: list, monkeypatch: pytest.MonkeyPatch, mirrored: bool
) -> None:
    closed: list[bool] = []

    class Slow:
        async def stream(self, messages: list, descriptors: list, maximum: int, turn: model.Turn):
            turn.sent = True
            try:
                yield "provisional"
                await asyncio.Event().wait()
            finally:
                closed.append(True)

    monkeypatch.setattr(model, "model_for", lambda *_: Slow())
    monkeypatch.setattr(
        service, "current_definition", lambda: service.Definition("fake", "claude-haiku-4-5")
    )

    async def scenario() -> None:
        acc = cost_accumulator.begin_op()
        state = agent.State()
        stream = agent.run(
            "org", "ns", "t", "viewer", [{"role": "user", "content": "policy"}], state
        )
        with runtime.private_work() if mirrored else contextlib.nullcontext():
            async with contextlib.aclosing(stream):
                await anext(stream)
                await anext(stream)
                assert (await anext(stream))["choices"][0]["delta"]["content"] == "provisional"
                if mirrored:
                    await asyncio.create_task(stream.aclose())
        assert acc.llm_calls == 1 and acc.cost_usd > 0 and acc.cost_estimated
        assert state.spent == acc.cost_usd and closed == [True]

    asyncio.run(scenario())


def test_zero_input_usage_retains_the_reservation(offline, monkeypatch):
    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage = model.Usage(0, 0)
            turn.stop, turn.text = "stop", "provisional"
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    monkeypatch.setattr(
        service, "current_definition", lambda: service.Definition("fake", "claude-haiku-4-5")
    )

    async def scenario():
        acc = cost_accumulator.begin_op()
        state = agent.State()
        with pytest.raises(AssistantUpstreamError, match="without complete usage"):
            _ = [
                frame
                async for frame in agent._model(
                    state, [{"role": "user", "content": "policy"}], [], model.Turn()
                )
            ]
        assert state.spent == acc.cost_usd > 0 and acc.cost_estimated
        assert acc.llm_calls == 1 and acc.llm_input_tokens == acc.llm_output_tokens == 0

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    [
        ("loom_code_search", {"query": "policy"}),
        ("loom_code_symbol", {"name": "authorize_request"}),
    ],
)
def test_assistant_code_reads_have_a_finite_result_budget(offline, tool_name, arguments):
    async def scenario():
        tool = tools.Tools("org", "ns", "t", "run")
        await tool.call(tool_name, arguments, origin="host_context")

    asyncio.run(scenario())
    [(name, sent)] = offline
    assert name == tool_name
    assert 0 < sent["token_budget"] * 4 < settings.assistant_max_tool_result_chars


def test_deadline_joins_blocked_tool(offline: list, monkeypatch: pytest.MonkeyPatch) -> None:
    closed: list[bool] = []

    async def blocked(self: tools.Tools, *_: Any) -> dict:
        try:
            await asyncio.Event().wait()
        finally:
            closed.append(True)

    monkeypatch.setattr(tools.Tools, "_request", blocked)
    monkeypatch.setattr(settings, "assistant_answer_ttl_s", 0.02)
    ticket = runtime.Ticket("org", "ns", "t", 1, "viewer")

    async def scenario() -> None:
        with pytest.raises(AssistantUpstreamError, match="deadline"):
            async for _ in runtime.stream(
                ticket, [{"role": "user", "content": "policy"}], runtime.Answer()
            ):
                pass
        assert closed == [True]

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("setting", "value"),
    [
        ("assistant_max_context_bytes", 1),
        ("assistant_max_tokens", 1),
        ("assistant_answer_ceiling_usd", 0),
    ],
)
def test_budget_refusal_sends_no_model(
    offline: list, monkeypatch: pytest.MonkeyPatch, setting: str, value: int
) -> None:
    monkeypatch.setattr(settings, setting, value)
    monkeypatch.setattr(model, "model_for", lambda *_: pytest.fail("model sent"))
    if setting == "assistant_answer_ceiling_usd":
        monkeypatch.setattr(
            service, "current_definition", lambda: service.Definition("fake", "claude-haiku-4-5")
        )
    with pytest.raises(AssistantUpstreamError):
        run()


def _chat_completions(
    text: str = "answer", stop: str = "stop", usage: bool = True
) -> ChatCompletionsStream:
    turn = model.Turn()
    parser = ChatCompletionsStream(turn)
    parser.feed({"choices": [{"delta": {"content": text}, "finish_reason": stop}]})
    turn.text = text
    if usage:
        parser.feed(
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 100,
                    "completion_tokens": 12,
                    "prompt_tokens_details": {"cached_tokens": 20},
                    "completion_tokens_details": {"reasoning_tokens": 5},
                },
            }
        )
    return parser


def test_chat_completions_requires_terminal_marker_and_preserves_usage() -> None:
    parser = _chat_completions()
    with pytest.raises(AssistantUpstreamError, match="terminal"):
        parser.finish()
    parser.feed(None)
    parser.finish()
    assert parser.turn.usage == model.Usage(80, 12, cache_read=20, reasoning=5)


@pytest.mark.parametrize("stop", ["length", "content_filter", "refusal", "", "unknown"])
def test_provider_partial_stops_refuse_completion(stop: str) -> None:
    parser = _chat_completions(stop=stop)
    parser.feed(None)
    with pytest.raises(AssistantUpstreamError):
        parser.finish()


def test_missing_or_repeated_usage_fails_closed() -> None:
    parser = _chat_completions(usage=False)
    parser.feed(None)
    with pytest.raises(AssistantUpstreamError, match="usage"):
        parser.finish()
    parser = _chat_completions()
    with pytest.raises(AssistantUpstreamError, match="repeated usage"):
        parser.feed({"choices": [], "usage": {"prompt_tokens": 100, "completion_tokens": 1}})


def test_anthropic_stream_preserves_cache_write_ttls() -> None:
    parser = AnthropicStream(model.Turn())
    parser.feed(
        {
            "type": "message_start",
            "message": {
                "usage": {
                    "input_tokens": 100,
                    "cache_read_input_tokens": 20,
                    "cache_creation_input_tokens": 30,
                    "cache_creation": {"ephemeral_1h_input_tokens": 10},
                }
            },
        }
    )
    parser.feed(
        {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}
    )
    parser.turn.text = parser.feed(
        {
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "text_delta", "text": "answer"},
        }
    )
    parser.feed({"type": "content_block_stop", "index": 0})
    parser.feed(
        {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": 10},
        }
    )
    parser.feed({"type": "message_stop"})
    parser.finish()
    assert parser.turn.usage == model.Usage(100, 10, 20, 20, 10)


def test_bedrock_stream_and_tool_results_use_converse_contract() -> None:
    parser = BedrockStream(model.Turn())
    parser.feed("messageStart", {"role": "assistant"})
    parser.turn.text = parser.feed(
        "contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "answer"}}
    )
    parser.feed("contentBlockStop", {"contentBlockIndex": 0})
    parser.feed("messageStop", {"stopReason": "end_turn"})
    parser.feed(
        "metadata", {"usage": {"inputTokens": 100, "outputTokens": 10, "cacheReadInputTokens": 20}}
    )
    parser.finish()
    assert parser.turn.usage == model.Usage(100, 10, 20)
    messages = [
        {"role": "system", "content": "rules"},
        {"role": "user", "content": "q"},
        {
            "role": "assistant",
            "content": "",
            "tool_calls": [model.ToolCall("a", "tool", "{}").wire()],
        },
        {"role": "tool", "tool_call_id": "a", "content": "result"},
    ]
    body = converse_body(messages, [], 100)
    assert body["messages"][-1]["content"][0]["toolResult"]["toolUseId"] == "a"
    assert "temperature" not in json.dumps(body)


@pytest.mark.parametrize("first", ["tool", "text"])
@pytest.mark.parametrize("reused", ["tool_start", "text_delta", "tool_delta", "text_start"])
def test_bedrock_rejects_reused_closed_content_block_indices(first: str, reused: str) -> None:
    parser = BedrockStream(model.Turn())

    def feed(kind: str, frame: dict[str, Any]) -> None:
        parser.turn.text += parser.feed(kind, frame)

    feed("messageStart", {"role": "assistant"})
    if first == "tool":
        feed(
            "contentBlockStart",
            {"contentBlockIndex": 0, "start": {"toolUse": {"toolUseId": "a", "name": "tool_a"}}},
        )
        feed("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "{}"}}})
    else:
        feed("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "first"}})
    feed("contentBlockStop", {"contentBlockIndex": 0})
    original_call = parser.calls.get(0)
    with pytest.raises(AssistantUpstreamError):
        if reused == "tool_start":
            feed(
                "contentBlockStart",
                {
                    "contentBlockIndex": 0,
                    "start": {"toolUse": {"toolUseId": "b", "name": "tool_b"}},
                },
            )
            feed(
                "contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "{}"}}}
            )
        elif reused == "text_delta":
            feed("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "second"}})
        elif reused == "tool_delta":
            feed(
                "contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "{}"}}}
            )
        else:
            feed("contentBlockStart", {"contentBlockIndex": 0, "start": {"text": ""}})
        feed("contentBlockStop", {"contentBlockIndex": 0})
        feed("messageStop", {"stopReason": "tool_use" if parser.calls else "end_turn"})
        feed("metadata", {"usage": {"inputTokens": 100, "outputTokens": 10}})
        parser.finish()
    assert parser.calls.get(0) is original_call
    assert not parser.turn.calls and not parser.turn.usage_complete


@pytest.mark.parametrize("index", [0, 7])
def test_bedrock_preserves_implicit_text_start_and_multiple_open_deltas(index: int) -> None:
    parser = BedrockStream(model.Turn())
    parser.feed("messageStart", {"role": "assistant"})
    for text in ["hello ", "world"]:
        parser.turn.text += parser.feed(
            "contentBlockDelta", {"contentBlockIndex": index, "delta": {"text": text}}
        )
    parser.feed("contentBlockStop", {"contentBlockIndex": index})
    parser.feed("messageStop", {"stopReason": "end_turn"})
    parser.feed("metadata", {"usage": {"inputTokens": 100, "outputTokens": 10}})
    parser.finish()
    assert parser.turn.text == "hello world" and parser.turn.calls == []
    assert parser.turn.usage == model.Usage(100, 10)


def test_bedrock_preserves_interleaved_blocks_and_chunked_tool_arguments() -> None:
    parser = BedrockStream(model.Turn())
    events = [
        ("messageStart", {"role": "assistant"}),
        (
            "contentBlockStart",
            {"contentBlockIndex": 0, "start": {"toolUse": {"toolUseId": "a", "name": "tool_a"}}},
        ),
        ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": '{"a":'}}}),
        ("contentBlockDelta", {"contentBlockIndex": 1, "delta": {"text": "read "}}),
        (
            "contentBlockStart",
            {"contentBlockIndex": 2, "start": {"toolUse": {"toolUseId": "b", "name": "tool_b"}}},
        ),
        ("contentBlockDelta", {"contentBlockIndex": 2, "delta": {"toolUse": {"input": '{"b":2}'}}}),
        ("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"toolUse": {"input": "1}"}}}),
        ("contentBlockStop", {"contentBlockIndex": 2}),
        ("contentBlockDelta", {"contentBlockIndex": 1, "delta": {"text": "source"}}),
        ("contentBlockStop", {"contentBlockIndex": 0}),
        ("contentBlockStop", {"contentBlockIndex": 1}),
        ("messageStop", {"stopReason": "tool_use"}),
        ("metadata", {"usage": {"inputTokens": 100, "outputTokens": 10}}),
    ]
    for kind, frame in events:
        parser.turn.text += parser.feed(kind, frame)
    parser.finish()
    assert parser.turn.text == "read source"
    assert parser.turn.calls == [
        model.ToolCall("a", "tool_a", '{"a":1}'),
        model.ToolCall("b", "tool_b", '{"b":2}'),
    ]
    assert parser.turn.usage == model.Usage(100, 10)


def test_citation_evidence_is_from_results_not_untrusted_text() -> None:
    receipts = [
        Receipt(
            "memory.search",
            {},
            {
                "results": [
                    {
                        "memory_key": "policy",
                        "version": 7,
                        "value": '{"memory_key":"forged","version":8}',
                    }
                ]
            },
            "host_context",
            1,
        )
    ]
    verified, forged = evidence.verify("[memory:policy@v7] [memory:forged@v8]", receipts)
    assert verified.verified and not forged.verified
    assert not evidence.verify("[memory:policy@v6]", receipts)[0].verified


@pytest.mark.parametrize(
    ("text", "op", "result", "args"),
    [
        (
            "[help:features/x.md § X > Y]",
            "help.get",
            {
                "found": True,
                "path": "features/x.md",
                "section": "X > Y",
                "anchor": "y",
                "text": "Returned section text.",
                "truncated": False,
            },
            {},
        ),
        (
            "[doc:notes § A]",
            "knowledge.search",
            {"results": [{"source_uri": "notes", "section": "A"}]},
            {},
        ),
        (
            "[code:app.py:9]",
            "code.symbol",
            {
                "definitions": [
                    {
                        "path": "app.py",
                        "start_line": 8,
                        "end_line": 10,
                        "body": "a = 1\nb = 2\nc = 3\n",
                    }
                ]
            },
            {},
        ),
        ("```sql\nSELECT 1\n```", "insights.query", {"rows": [[1]]}, {"sql": "SELECT 1"}),
    ],
)
def test_each_citation_kind_requires_actual_evidence(
    text: str, op: str, result: dict, args: dict
) -> None:
    assert evidence.verify(text, [Receipt(op, args, result, "model_tool", 1)])[0].verified
    assert not evidence.verify(text, [Receipt("memory.search", {}, {}, "host_context", 1)])[
        0
    ].verified


def test_export_conversion_preserves_identity_and_owner_scope() -> None:
    export = {
        "conversationId": "c1",
        "user": "owner1",
        "messages": [
            {"messageId": "m1", "parentMessageId": "", "isCreatedByUser": True, "text": "question"},
            {
                "messageId": "m2",
                "parentMessageId": "m1",
                "isCreatedByUser": False,
                "text": "answer",
            },
        ],
    }
    archive = history.convert(
        export, subject="alice", org="org", namespace="ns", owner_bindings={"owner1": "alice"}
    )
    assert archive["conversation_id"] == "c1"
    assert [m["id"] for m in archive["messages"]] == ["m1", "m2"]
    assert history.history(archive, subject="alice", org="org", namespace="ns", leaf="m2") == [
        {"role": "user", "content": "question"},
        {"role": "assistant", "content": "answer"},
    ]
    with pytest.raises(ValueError, match="owner"):
        history.convert(
            export, subject="bob", org="org", namespace="ns", owner_bindings={"owner1": "alice"}
        )
    with pytest.raises(ValueError, match="scope"):
        history.history(archive, subject="alice", org="org", namespace="other", leaf="m2")


@pytest.mark.parametrize(("uncached", "cached"), [(100, 20), (10, 100)])
def test_bedrock_cache_counters_are_additive(uncached, cached):
    parser = BedrockStream(model.Turn())
    parser.feed("messageStart", {"role": "assistant"})
    parser.turn.text = parser.feed(
        "contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "answer"}}
    )
    parser.feed("contentBlockStop", {"contentBlockIndex": 0})
    parser.feed("messageStop", {"stopReason": "end_turn"})
    parser.feed(
        "metadata",
        {"usage": {"inputTokens": uncached, "outputTokens": 10, "cacheReadInputTokens": cached}},
    )
    parser.finish()
    assert parser.turn.usage.input == uncached
    assert parser.turn.usage.total_input == uncached + cached


def test_missing_document_cannot_validate_a_citation():
    receipts = [
        Receipt(
            "knowledge.get",
            {"source_uri": "missing"},
            {"found": False, "source_uri": "missing"},
            "model_tool",
            1,
        )
    ]
    assert not evidence.verify("[doc:missing]", receipts)[0].verified


def test_full_document_citation_matches_its_returned_revision() -> None:
    from server.knowledge.api.models_knowledge import KnowledgeGetOutput

    doc = KnowledgeGetOutput(
        found=True, source_uri="operations.md", revision=2, content="## Backups\nKeep a copy."
    )
    receipt = Receipt("knowledge.get", {}, doc.model_dump(mode="json"), "model_tool", 1)
    citations = evidence.verify(
        "[doc:operations.md] [doc:operations.md, revision 2] "
        "[doc:operations.md, revision 1] [doc:operations.md § Backups]",
        [receipt],
    )
    assert [citation.verified for citation in citations] == [True, True, False, False]


def test_section_citation_matches_its_returned_revision() -> None:
    result = {"results": [{"source_uri": "operations.md", "section": "Backups", "revision": 2}]}
    receipt = Receipt("knowledge.search", {}, result, "model_tool", 1)
    citations = evidence.verify(
        "[doc:operations.md § Backups, revision 2] [doc:operations.md § Backups, revision 1]",
        [receipt],
    )
    assert [citation.verified for citation in citations] == [True, False]


@pytest.mark.parametrize(
    "change",
    [
        {"messageId": "m1", "parentMessageId": "missing", "text": "x", "role": "user"},
        {"messageId": "m1", "parentMessageId": "", "text": "x", "role": "tool"},
        {
            "messageId": "m1",
            "parentMessageId": "",
            "text": "x",
            "role": "user",
            "files": ["private"],
        },
        {"messageId": "m1", "parentMessageId": "", "text": "x" * 20001, "role": "user"},
    ],
)
def test_export_refuses_unbounded_or_nontext_state(change):
    export = {"conversationId": "c1", "user": "owner", "messages": [change]}
    with pytest.raises(ValueError):
        history.convert(
            export, subject="alice", org="org", namespace="ns", owner_bindings={"owner": "alice"}
        )


def test_model_cannot_select_a_tool_model_or_price(offline):
    async def scenario():
        native = tools.Tools("org", "ns", "t", "r")
        with pytest.raises(AssistantUpstreamError, match="bounded schema"):
            await native.call(
                "loom_memory_search",
                {"query": "policy", "rerank_model": "other-model"},
                origin="model_tool",
            )

    asyncio.run(scenario())
    assert offline == []


def test_bedrock_cache_write_ttls_are_preserved():
    from server.llm.agent_bedrock import _usage

    usage = _usage(
        {
            "inputTokens": 10,
            "outputTokens": 2,
            "cacheWriteInputTokens": 100,
            "cacheDetails": [{"ttl": "1h", "inputTokens": 60}, {"ttl": "5m", "inputTokens": 40}],
        }
    )
    assert usage == model.Usage(10, 2, 0, 40, 60)
    with pytest.raises(AssistantUpstreamError, match="breakdown"):
        _usage({"inputTokens": 10, "outputTokens": 2, "cacheWriteInputTokens": 100})


def test_reported_usage_is_charged_once_even_when_the_provider_cuts_the_answer(
    offline, monkeypatch
):
    class Cut:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10, 20, 5, 2), "length"
            turn.text = "partial"
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Cut())
    monkeypatch.setattr(
        service, "current_definition", lambda: service.Definition("fake", "claude-haiku-4-5")
    )

    async def scenario():
        acc = cost_accumulator.begin_op()
        state = agent.State()
        with pytest.raises(AssistantUpstreamError):
            [
                frame
                async for frame in agent.run(
                    "org", "ns", "t", "viewer", [{"role": "user", "content": "policy"}], state
                )
            ]
        assert acc.llm_calls == 1 and acc.llm_input_tokens == 127 and acc.llm_output_tokens == 10
        assert not acc.cost_estimated
        assert acc.cost_usd == pytest.approx(state.spent)

    asyncio.run(scenario())


def test_mirror_marker_precedes_native_producer_work(monkeypatch):
    called = []

    async def producer(*args):
        called.append(True)
        yield {"choices": []}

    monkeypatch.setattr(agent, "run", producer)

    async def scenario():
        stream = runtime.stream(
            runtime.Ticket("org", "ns", "t", 1, "viewer", True),
            [{"role": "user", "content": "policy"}],
            runtime.Answer(),
        )
        assert await anext(stream) == b'data: {"mirrored":true}\n\n'
        assert called == []
        await stream.aclose()

    asyncio.run(scenario())


def _whole_answer(
    monkeypatch: pytest.MonkeyPatch, text: str, question: str = "policy"
) -> tuple[runtime.Answer, list[bytes]]:
    """An answer of `text` to `question`, read as the whole-answer route and
    `assistant.ask` read it (no live events): the answer and the frames it sent."""

    class Writes:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = text
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Writes())

    async def scenario() -> tuple[runtime.Answer, list[bytes]]:
        answer = runtime.Answer()
        received = [
            frame
            async for frame in runtime.stream(
                runtime.Ticket("org", "ns", "t", 1, "viewer"),
                [{"role": "user", "content": question}],
                answer,
            )
        ]
        return answer, received

    return asyncio.run(scenario())


def test_an_unverified_citation_is_marked_and_the_answer_keeps_its_text(offline, monkeypatch):
    answer, received = _whole_answer(monkeypatch, "The policy is weekly [memory:unread@v1].")
    assert "".join(answer.text) == "The policy is weekly [memory:unread@v1]."
    assert [(c.text, c.verified, c.reason) for c in answer.citations] == [
        ("[memory:unread@v1]", False, "this answer did not read this source")
    ]
    assert answer.support == "unsupported"
    assert received[-1] == b"data: [DONE]\n\n"
    checked = json.loads(received[-2].removeprefix(b"data: "))
    assert checked["object"] == "loom.citations"
    assert [(c["text"], c["verified"]) for c in checked["citations"]] == [
        ("[memory:unread@v1]", False)
    ]
    assert checked["support"] == "unsupported"


def test_an_unknown_name_is_listed_and_makes_the_answer_unsupported(offline, monkeypatch):
    async def unknown(text: str) -> list[str]:
        return ["memory.frobnicate"] if "memory.frobnicate" in text else []

    monkeypatch.setattr(runtime.citations, "unknown_names", unknown)
    # A greeting reads nothing, so only the name makes the answer unsupported.
    answer, received = _whole_answer(monkeypatch, "Call `memory.frobnicate`.", question="hello")
    assert answer.state is not None and answer.state.receipts == []
    assert "".join(answer.text) == "Call `memory.frobnicate`."
    assert answer.unknown_names == ["memory.frobnicate"]
    assert answer.support == "unsupported"
    assert received[-1] == b"data: [DONE]\n\n"


def _provider_failure(monkeypatch: pytest.MonkeyPatch, error: Exception) -> dict[str, Any]:
    """The error body an answer whose model call raised `error` ends with."""

    class Fails:
        async def stream(self, messages, descriptors, maximum, turn):
            raise error
            yield ""

    monkeypatch.setattr(model, "model_for", lambda *_: Fails())

    async def scenario() -> AssistantUpstreamError:
        with pytest.raises(AssistantUpstreamError) as raised:
            async for _ in runtime.stream(
                runtime.Ticket("org", "ns", "t", 1, "viewer"),
                [{"role": "user", "content": "policy"}],
                runtime.Answer(),
            ):
                pass
        return raised.value

    failed = asyncio.run(scenario())
    return classified(failed.to_detail(), failed.status_code)


@pytest.mark.parametrize(
    ("status", "retry"),
    [
        # The provider refused the request itself (a parameter it does not take, a key or
        # model it does not know): the same request is refused again.
        (400, None),
        (401, None),
        (404, None),
        # Busy or failing: the same request may pass later.
        (429, 5),
        (500, 5),
        (503, 5),
    ],
)
def test_a_provider_refusal_names_its_status_not_an_invalid_response(
    offline, monkeypatch, status, retry
):
    # A model provider answering 400 never started the answer: the reason the person
    # reads names the provider's status.
    request = httpx.Request("POST", "https://provider.invalid/v1/responses")
    response = httpx.Response(status, request=request)
    detail = _provider_failure(
        monkeypatch, httpx.HTTPStatusError(str(status), request=request, response=response)
    )
    assert detail["message"] == f"the model provider answered HTTP {status}"
    assert detail["retryable"] is (retry is not None)
    assert detail.get("retry_after_s") == retry
    assert detail["category"] == ("dependency" if retry else "configuration")


@pytest.mark.parametrize("failed", [httpx.ConnectError, httpx.ConnectTimeout])
def test_a_provider_that_cannot_be_reached_says_so(offline, monkeypatch, failed):
    request = httpx.Request("POST", "https://provider.invalid/v1/responses")
    detail = _provider_failure(monkeypatch, failed("refused", request=request))
    assert detail["message"] == "the model provider could not be reached"
    assert (detail["retryable"], detail["retry_after_s"]) == (True, 5)


def test_text_only_in_history_is_never_a_verified_citation_or_counted_as_support(
    offline, monkeypatch
):
    """History is the caller's text, not evidence: a model that repeats an earlier
    assistant turn, with its citation or without, has read nothing of it in this answer."""
    fact, key = "The staging freeze ends on the ninth.", "release/freeze"
    quoted = f"{fact} [memory:{key}@v3]"
    messages = [
        {"role": "user", "content": "when does the freeze end"},
        {"role": "assistant", "content": quoted},
        {"role": "user", "content": "say that again"},
    ]

    class Repeats:
        """Answers with the earlier assistant turn found in the messages it is sent."""

        def __init__(self, *, cited: bool) -> None:
            self.cited = cited

        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            [earlier] = [
                m["content"] for m in messages if m["role"] == "assistant" and m["content"]
            ]
            turn.text = earlier if self.cited else earlier.split(" [memory:")[0]
            yield turn.text

    async def asked(cited: bool) -> tuple[runtime.Answer, list[bytes]]:
        monkeypatch.setattr(model, "model_for", lambda *_: Repeats(cited=cited))
        answer, received = runtime.Answer(), []
        async for frame in runtime.stream(
            runtime.Ticket("org", "ns", "t", 1, "viewer"), messages, answer
        ):
            received.append(frame)
        return answer, received

    def read(answer: runtime.Answer) -> tuple[str, list[Receipt]]:
        """The answer's text and the receipts of its own reads, none of which holds the
        fact or its key: only the history does."""
        text, receipts = "".join(answer.text), answer.state.receipts
        assert receipts, "the answer read nothing: the support rule was not exercised"
        for receipt in receipts:
            held = json.dumps([receipt.arguments, receipt.result])
            assert fact not in held and key not in held
        return text, receipts

    answer, received = asyncio.run(asked(cited=True))
    text, receipts = read(answer)
    assert text == quoted
    # The repeated citation is marked: its source was not read in this answer.
    assert [(c.ref, c.verified) for c in answer.citations] == [(key, False)]
    assert answer.citations == evidence.verify(text, receipts)
    assert answer.support == "unsupported"
    assert received[-1] == b"data: [DONE]\n\n"

    answer, received = asyncio.run(asked(cited=False))
    text, receipts = read(answer)
    assert text == fact
    assert answer.citations == [] and evidence.verify(text, receipts) == []
    assert answer.support == evidence.support(text, receipts, []) != "supported"
    assert received[-1] == b"data: [DONE]\n\n"


@pytest.mark.parametrize(
    "question", ["Who calls `authorize_request`?", "Where is `app/auth.py:12` implemented?"]
)
def test_named_code_routing_recognizes_definition_and_caller_questions(question):
    assert context.initial([question])[0][0] == "code.symbol"


def test_greeting_does_not_force_context_calls():
    assert context.initial(["Hello!"]) == []


def test_model_step_limit_refuses_a_followup_before_dispatch(offline, monkeypatch):
    monkeypatch.setattr(settings, "assistant_max_steps", 1)

    class Followup:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "tool_calls"
            turn.calls = [model.ToolCall("next", "loom_memory_search", '{"query":"another"}')]
            yield ""

    monkeypatch.setattr(model, "model_for", lambda *_: Followup())
    with pytest.raises(AssistantUpstreamError, match="step budget"):
        run()
    assert [name for name, _ in offline] == ["loom_memory_search", "loom_knowledge_search"]


def test_tool_limit_counts_host_context_before_any_model(offline, monkeypatch):
    monkeypatch.setattr(settings, "assistant_max_tool_calls", 1)
    monkeypatch.setattr(model, "model_for", lambda *_: pytest.fail("model sent"))
    with pytest.raises(AssistantUpstreamError, match="tool budget"):
        run()
    assert [name for name, _ in offline] == ["loom_memory_search"]


def test_reported_output_above_the_token_cap_refuses(offline, monkeypatch):
    monkeypatch.setattr(settings, "assistant_max_output_tokens", 64)

    class Oversized:
        async def stream(self, messages, descriptors, maximum, turn):
            assert maximum == 64
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 65), "stop"
            turn.text = "answer"
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Oversized())
    with pytest.raises(AssistantUpstreamError, match="output token cap"):
        run()


def test_provisional_text_above_the_character_cap_withholds_done(offline, monkeypatch):
    monkeypatch.setattr(settings, "assistant_max_output_chars", 1000)

    class Oversized:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = "x" * 1001
            yield turn.text

    monkeypatch.setattr(model, "model_for", lambda *_: Oversized())

    async def scenario():
        ticket = runtime.Ticket("org", "ns", "t", 1, "viewer")
        seen = []
        with pytest.raises(AssistantUpstreamError, match="output bound"):
            async for chunk in runtime.stream(
                ticket, [{"role": "user", "content": "policy"}], runtime.Answer()
            ):
                seen.append(chunk)
        assert b"data: [DONE]\n\n" not in seen

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("text", "refused"), [("x" * 1001, True), ("文" * 300, False)], ids=("oversize", "unicode")
)
def test_tool_result_character_bound_uses_the_model_json_shape(monkeypatch, text, refused):
    from fastapi import FastAPI

    monkeypatch.setattr(settings, "assistant_max_tool_result_chars", 1000)
    app = FastAPI()

    @app.post("/mcp")
    async def response():
        return {"result": {"structuredContent": {"data": text}}}

    monkeypatch.setattr(tools, "_app", app)

    async def scenario():
        tool = tools.Tools("org", "ns", "t", "run")
        if refused:
            with pytest.raises(AssistantUpstreamError, match="response bound"):
                await tool._request("loom_memory_get", {})
        else:
            assert await tool._request("loom_memory_get", {}) == {"data": text}

    asyncio.run(scenario())


@pytest.mark.parametrize("operation", ["code.symbol", "code.search"])
@pytest.mark.parametrize(
    ("change", "line", "verified"),
    [
        ({}, 9, True),
        ({"granularity": "file"}, 9, True),
        ({"body": ""}, 9, False),
        ({"body": None}, 9, False),
        ({"body": ["a = 1", "b = 2", "c = 3"]}, 9, False),
        ({"body": "a = 1\n"}, 9, False),
        ({"body": "a = 1\nb = 2\nc = 3\nextra = 4\n"}, 9, False),
        ({"elided": True, "body": ""}, 9, False),
        ({"elided": True}, 9, False),
        ({"granularity": "card"}, 9, False),
        ({"granularity": "skeleton", "body": "class A:\n    # body elided\n    pass\n"}, 9, False),
        ({"kind": "class_skeleton"}, 9, False),
        ({"granularity": "unknown"}, 9, False),
        ({"start_line": True}, 9, False),
        ({"start_line": 0}, 9, False),
        ({"end_line": "10"}, 9, False),
        ({"end_line": 100}, 50, False),
        ({}, 7, False),
        ({}, 11, False),
    ],
)
def test_code_citations_require_the_complete_delivered_source_span(
    operation, change, line, verified
):
    unit = {"path": "app.py", "start_line": 8, "end_line": 10, "body": "a = 1\nb = 2\nc = 3\n"}
    unit.update(change)
    container = "definitions" if operation == "code.symbol" else "results"
    receipt = Receipt(operation, {}, {container: [unit]}, "model_tool", 1)
    (citation,) = evidence.verify(f"[code:app.py:{line}]", [receipt])
    assert citation.verified is verified


@pytest.mark.parametrize("operation", ["code.symbol", "code.search"])
def test_code_citation_metadata_without_a_body_does_not_count_as_a_source_read(operation):
    from server.code.domain.units import CodeUnit

    unit = CodeUnit(path="app.py", start_line=8, end_line=10, elided=True, granularity="card")
    delivered = unit.model_dump()
    assert delivered["body"] == "" and delivered["elided"] is True
    container = "definitions" if operation == "code.symbol" else "results"
    receipt = Receipt(operation, {}, {container: [delivered]}, "model_tool", 1)
    assert not evidence.verify("[code:app.py:9]", [receipt])[0].verified


@pytest.mark.parametrize("origin", ["host_context", "model_tool"])
def test_tool_failure_records_no_receipt_and_withholds_done(offline, monkeypatch, origin):
    attempted = []
    turns = []

    async def request(self, name, args):
        attempted.append(name)
        if origin == "host_context" or name == "loom_memory_get":
            raise AssistantUpstreamError("injected tool failure")
        return {"results": []}

    class Followup:
        async def stream(self, messages, descriptors, maximum, turn):
            turns.append(1)
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 1), "tool_calls"
            turn.calls = [model.ToolCall("next", "loom_memory_get", '{"memory_key":"policy"}')]
            if False:
                yield ""

    monkeypatch.setattr(tools.Tools, "_request", request)
    monkeypatch.setattr(model, "model_for", lambda *_: Followup())

    async def scenario():
        answer = runtime.Answer()
        received = []
        with pytest.raises(AssistantUpstreamError, match="injected tool failure"):
            async for frame in runtime.stream(
                runtime.Ticket("org", "ns", "t", 1, "viewer"),
                [{"role": "user", "content": "policy"}],
                answer,
                live=True,
            ):
                received.append(frame)
        assert b"data: [DONE]\n\n" not in received
        assert answer.state is not None
        expected = [] if origin == "host_context" else ["memory.search", "knowledge.search"]
        assert [receipt.op for receipt in answer.state.receipts] == expected
        labels = ["Searched memories", "Searched documents"][: len(expected)]
        assert runtime._steps(answer) == [
            {"op": op, "text": label, "ok": True}
            for op, label in zip(expected, labels, strict=True)
        ]

    asyncio.run(scenario())
    assert len(attempted) == (1 if origin == "host_context" else 3)
    assert len(turns) == (0 if origin == "host_context" else 1)


@pytest.mark.parametrize(
    ("reads", "text", "expected"),
    [
        (
            [("memory.search", {"results": []}), ("namespace.inventory", {})],
            "A claim from the inventory.",
            "unchecked",
        ),
        (
            [
                ("memory.search", {"results": [{"memory_key": "policy"}]}),
                ("namespace.inventory", {}),
            ],
            "A claim without its memory citation.",
            "unsupported",
        ),
        (
            [("memory.get", {"found": False}), ("namespace.inventory", {})],
            "A claim from the inventory.",
            "unchecked",
        ),
        (
            [("memory.get", {"found": True}), ("namespace.inventory", {})],
            "A claim without its memory citation.",
            "unsupported",
        ),
        ([("mentor.guide", {})], "Write one claim per key.", "none"),
        ([("namespace.inventory", {})], "An uncitable count.", "unchecked"),
        (
            [("memory.get", {"found": True, "canonical_key": "policy", "version": 7})],
            "A cited claim [memory:policy@v7].",
            "supported",
        ),
    ],
)
def test_successful_receipt_support_uses_delivered_found_signals(reads, text, expected):
    receipts = [Receipt(op, {}, result, "model_tool", 1) for op, result in reads]
    citations = evidence.verify(text, receipts)
    assert evidence.support(text, receipts, citations) == expected


def test_prior_value_question_reads_and_cites_authoritative_history(offline, monkeypatch):
    from server.memory.api.models_temporal import MemoryHistoryInput, MemoryHistoryOutput

    key = "api/default-public-rate-limit"
    old, current = 9007199254740993, 9007199254740995
    requests = []
    turns = []

    async def request(self, name, arguments):
        requests.append((name, arguments))
        if name == "loom_memory_search":
            return {
                "results": [
                    {
                        "memory_key": key,
                        "version_text": str(current),
                        "value": {"rate_limit": 600},
                        "agent": "writer",
                        "user_id": "person-a",
                        "session_id": "conversation-a",
                    }
                ]
            }
        if name == "loom_knowledge_search":
            return {"results": []}
        assert name == "loom_memory_history"
        inp = MemoryHistoryInput.model_validate(arguments)
        assert (inp.org, inp.namespace, inp.agent) == ("org", "ns", "writer")
        assert (inp.user_id, inp.session_id, inp.memory_key, inp.limit) == (
            "person-a",
            "conversation-a",
            key,
            2,
        )
        return MemoryHistoryOutput.model_validate(
            {
                "rows": [
                    {
                        "memory_id": "rate-limit",
                        "version": version,
                        "value": {"rate_limit": value},
                        "confidence": 1,
                        "created_at": "2024-01-01T00:00:00Z",
                        "agent": "writer",
                    }
                    for version, value in [(current, 600), (old, 300)]
                ]
            }
        ).model_dump(mode="json")

    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            turns.append(1)
            turn.sent = turn.usage_complete = True
            turn.usage = model.Usage(100, 10)
            if len(turns) == 1:
                retrieved = [
                    json.loads(message["content"])
                    for message in messages
                    if message["role"] == "tool"
                ]
                assert retrieved[0]["results"][0]["value"] == {"rate_limit": 600}
                assert len(retrieved) == 2
                turn.stop = "tool_calls"
                turn.calls = [
                    model.ToolCall(
                        "history",
                        "loom_memory_history",
                        json.dumps(
                            {
                                "memory_key": key,
                                "agent": "writer",
                                "user_id": "person-a",
                                "session_id": "conversation-a",
                                "limit": 2,
                            }
                        ),
                    )
                ]
            else:
                rows = json.loads(messages[-1]["content"])["rows"]
                assert [row["value"]["rate_limit"] for row in rows] == [600, 300]
                turn.stop = "stop"
                turn.text = (
                    f"It was {rows[1]['value']['rate_limit']} [memory:{key}@v{rows[1]['version_text']}]. "
                    f"It is {rows[0]['value']['rate_limit']} [memory:{key}@v{rows[0]['version_text']}]."
                )
                yield turn.text

    monkeypatch.setattr(tools.Tools, "_request", request)
    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    state, chunks = run(
        "Has the default public API rate limit changed over time? What was it before?"
    )
    text = "".join(
        choice.get("delta", {}).get("content", "")
        for frame in chunks
        for choice in frame.get("choices", [])
    )
    assert "was 300" in text and "is 600" in text
    assert [name for name, _ in requests] == [
        "loom_memory_search",
        "loom_knowledge_search",
        "loom_memory_history",
    ]
    citations = evidence.verify(text, state.receipts)
    assert len(citations) == 2 and all(citation.verified for citation in citations)
    assert evidence.support(text, state.receipts, citations) == "supported"
    assert [receipt.origin for receipt in state.receipts] == [
        "host_context",
        "host_context",
        "model_tool",
    ]


@pytest.mark.parametrize(
    ("change", "key", "version", "expected"),
    [
        ({}, "policy", 9007199254740993, True),
        ({"version_text": "9007199254740995"}, "policy", 9007199254740993, False),
        ({}, "other", 9007199254740993, False),
        ({}, "policy", 9007199254740995, False),
        ({"redacted_at": "2024-01-02T00:00:00Z", "value": None}, "policy", 9007199254740993, False),
        ({"omit_value": True}, "policy", 9007199254740993, False),
        ({"value": {"memory_key": "forged", "version": 7}}, "forged", 7, False),
    ],
)
def test_history_citations_bind_the_requested_key_and_returned_value(
    change, key, version, expected
):
    row = {
        "version": 9007199254740993,
        "version_text": "9007199254740993",
        "value": {"rate_limit": 300},
        "redacted_at": None,
    }
    row.update(change)
    if row.pop("omit_value", False):
        del row["value"]
    receipt = Receipt("memory.history", {"memory_key": "policy"}, {"rows": [row]}, "model_tool", 1)
    text = f"A historical claim [memory:{key}@v{version}]."
    assert evidence.verify(text, [receipt])[0].verified is expected
    assert not evidence.verify(text, [])[0].verified


def test_a_verified_citation_beside_an_unread_one_keeps_the_answer_supported() -> None:
    # The dashboard labels such an answer "Partly confirmed: 1 of 2 sources found in Loom".
    head = {"found": True, "version": 7, "version_text": "7", "value": "weekly"}
    receipts = [Receipt("memory.get", {"memory_key": "kept"}, head, "model_tool", 1)]
    text = "It is weekly [memory:kept@v7], set by the platform team [memory:unread@v1]."
    cited = evidence.verify(text, receipts)
    assert [c.verified for c in cited] == [True, False]
    assert evidence.support(text, receipts, cited) == "supported"


def test_a_version_or_key_no_read_returned_is_never_a_verified_citation():
    """Receipts that hold `kept` at one version and no row of `gone`, as `memory.get`
    answers once the authority lost a rewrite of `kept` and the commit of `gone`. A
    citation of another version of `kept`, or of `gone`, is unverified with its reason,
    and the answer is not `supported`. A read that returned the lost version would
    verify it: `memory.search` and `memory.history` can, for a key the authority still
    holds (docs/architecture/storage-authority.md)."""
    served, lost, born = 1796831003868681647, 1796831004201869016, 1796831004827207655
    head = {"version": served, "version_text": str(served), "value": "as first written"}
    receipts = [
        Receipt("memory.get", {"memory_key": "kept"}, {"found": True, **head}, "model_tool", 1),
        Receipt("memory.get", {"memory_key": "gone"}, {"found": False}, "model_tool", 1),
        Receipt(
            "memory.search",
            {"query": "first written"},
            {"results": [{"memory_key": "kept", **head}]},
            "model_tool",
            2,
        ),
        Receipt(
            "memory.history",
            {"memory_key": "kept"},
            {"rows": [{**head, "redacted_at": None}]},
            "model_tool",
            3,
        ),
        Receipt("memory.history", {"memory_key": "gone"}, {"rows": []}, "model_tool", 3),
    ]
    # The control: the head the authority serves is a verified citation of these receipts.
    current = f"It reads as first written [memory:kept@v{served}]."
    assert [c.verified for c in evidence.verify(current, receipts)] == [True]
    assert evidence.support(current, receipts, evidence.verify(current, receipts)) == "supported"

    for cited in (f"[memory:kept@v{lost}]", f"[memory:gone@v{born}]"):
        text = f"It was rewritten {cited}."
        citations = evidence.verify(text, receipts)
        assert [(c.text, c.verified) for c in citations] == [(cited, False)]
        assert citations[0].reason == "this answer did not read this source"
        assert evidence.support(text, receipts, citations) != "supported"
    # A verified citation beside it does not verify the lost one.
    both = f"{current} It was rewritten [memory:kept@v{lost}]."
    assert [c.verified for c in evidence.verify(both, receipts)] == [True, False]


@pytest.mark.parametrize("rows", [[], [{"version": 1, "value": "prior value"}]])
def test_uncited_history_is_citable_evidence(rows):
    receipt = Receipt("memory.history", {"memory_key": "policy"}, {"rows": rows}, "model_tool", 1)
    assert evidence.support("An uncited historical claim.", [receipt], []) == "unsupported"


@pytest.mark.parametrize("mode", ["complete", "partial", "unavailable"])
def test_writer_population_question_reads_authoritative_inventory(offline, monkeypatch, mode):
    from server.identity.api.models_inventory import (
        NamespaceInventoryInput,
        NamespaceInventoryOutput,
    )

    requested = []
    turns = []

    async def request(self, name, arguments):
        requested.append(name)
        if name in {"loom_memory_search", "loom_knowledge_search"}:
            return {"results": [], "candidates_total": 700}
        assert name == "loom_namespace_inventory"
        inp = NamespaceInventoryInput.model_validate(arguments)
        assert (inp.org, inp.namespace, inp.population_limit) == ("org", "ns", 20)
        return NamespaceInventoryOutput.model_validate(
            {
                "scope": {
                    "org": "org",
                    "namespace": "ns",
                    "read_scope": "namespace",
                    "user_id": None,
                    "session_id": None,
                },
                "sections": [],
                "capabilities": [],
                "computed_at": "2024-01-01T00:00:00Z",
                "populations": [
                    {
                        "population": "members",
                        "total": None,
                        "top": [],
                        "complete": False,
                        "reason": "membership unavailable",
                    },
                    {
                        "population": "agents",
                        "total": None if mode == "unavailable" else (3 if mode == "partial" else 2),
                        "complete": mode != "unavailable",
                        "reason": "population unavailable" if mode == "unavailable" else "",
                        "top": []
                        if mode == "unavailable"
                        else [
                            {"name": "handbook-bot", "rows": 500},
                            {"name": "ops-bot", "rows": 1},
                        ],
                    },
                ],
            }
        ).model_dump(mode="json")

    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            turns.append(1)
            turn.sent = turn.usage_complete = True
            turn.usage = model.Usage(100, 10)
            if len(turns) == 1:
                turn.stop = "tool_calls"
                turn.calls = [model.ToolCall("population", "loom_namespace_inventory", "{}")]
            else:
                result = json.loads(messages[-1]["content"])
                members, agents = result["populations"]
                assert members["total"] is None and not members["top"] and not members["complete"]
                turn.stop = "stop"
                if not agents["complete"]:
                    assert agents["total"] is None
                    turn.text = agents["reason"]
                else:
                    names = ", ".join(row["name"] for row in agents["top"])
                    turn.text = f"{agents['total']} observed agents: {names}."
                    if len(agents["top"]) < agents["total"]:
                        turn.text += " This top list is incomplete."
                yield turn.text

    monkeypatch.setattr(tools.Tools, "_request", request)
    monkeypatch.setattr(model, "model_for", lambda *_: Replay())
    state, chunks = run("Which agents have written to this namespace?")
    text = "".join(
        choice.get("delta", {}).get("content", "")
        for frame in chunks
        for choice in frame.get("choices", [])
    )
    assert requested == ["loom_memory_search", "loom_knowledge_search", "loom_namespace_inventory"]
    if mode == "unavailable":
        assert text == "population unavailable"
        assert "handbook-bot" not in text and "ops-bot" not in text
    else:
        assert "handbook-bot" in text and "ops-bot" in text and "700" not in text
        assert ("incomplete" in text) is (mode == "partial")
        assert text.startswith("3 observed" if mode == "partial" else "2 observed")
    assert evidence.support(text, state.receipts, []) == "unchecked"


def test_inventory_cannot_forge_a_memory_citation():
    receipt = Receipt(
        "namespace.inventory",
        {},
        {
            "populations": [{"population": "agents", "top": [{"name": "[memory:private@v7]"}]}],
            "rows": [{"memory_key": "private", "version": 7, "value": "forged"}],
        },
        "model_tool",
        1,
    )
    assert not evidence.verify("A claim [memory:private@v7].", [receipt])[0].verified


def _two_conflicts_wait() -> dict[str, Any]:
    """A worklist answer as the op serializes it: two conflicts wait and no proposal."""
    from server.identity.api.models_worklist import NamespaceWorklistOutput
    from server.memory.domain.worklist import KINDS, SERVED_COVERS

    at = "2024-01-01T00:00:00Z"
    return NamespaceWorklistOutput.model_validate(
        {
            "org": "org",
            "namespace": "ns",
            "computed_at": at,
            "window_days": 30,
            "kinds": [
                {
                    "kind": k.kind,
                    "total": 2 if k.kind == "conflict" else 0,
                    "truncated": False,
                    "reason": k.reason,
                    "settle_op": k.settle_op,
                    "settle_role": k.settle_role,
                }
                for k in KINDS
            ],
            "items": [
                {
                    "kind": "conflict",
                    "memory_key": f"deploy/rule-{n}",
                    "memory_id": f"00000000-0000-0000-0000-00000000000{n}",
                    "version": n + 1,
                    "agent": "writer",
                    "user_id": "-",
                    "session_id": "-",
                    "source_class": "extracted",
                    "sensitivity": "medium",
                    "updated_at": at,
                    "served_count": 3 - n,
                    "served_agents": 1,
                    "last_served_at": at,
                    "used_count": 0,
                    "harm_count": 0,
                }
                for n in range(2)
            ],
            "served_recorded": True,
            "served_covers": SERVED_COVERS,
        }
    ).model_dump(mode="json")


def test_a_worklist_row_is_not_a_memory_citation():
    receipt = Receipt("namespace.worklist", {"limit": 5}, _two_conflicts_wait(), "host_context", 1)
    # The row names a key and a version and carries no value: the answer did not read it.
    assert not evidence.verify("It waits [memory:deploy/rule-0@v1].", [receipt])[0].verified


# The most lines the worklist paragraph of the instructions holds: every answer pays for
# each of them.
_WORKLIST_PARAGRAPH_LINES = 16


def _worklist_paragraph() -> str:
    return next(
        p for p in service.current_definition().instructions.split("\n\n") if "worklist" in p
    )


def test_the_instructions_give_a_worklist_row_no_citation_form():
    paragraph = _worklist_paragraph()
    # An earlier paragraph asks for `[memory:<key>@v<version>]` wherever a result holds
    # a key and a version, which a worklist row does; the check refuses that citation.
    said = " ".join(paragraph.split())
    assert "A worklist row has no citation form: name it by key and version" in said
    assert len(paragraph.splitlines()) <= _WORKLIST_PARAGRAPH_LINES
    # A call lists one kind: the totals come first, then a second call names a kind.
    assert "With no kind named it returns each kind's total and no rows" in said
    assert "call again with kinds set to that one kind" in said
    # A kind that was not read is reported without a number.
    assert 'say "not shown to your role" or "could not be read" and give no number' in said
    # Each number keeps its own denominator, and a number that was not read is no zero.
    assert (
        "Report served, used, graded runs and harm apart, each with what it is a share of; "
        "for a null say not recorded."
    ) in said


def test_the_worklist_paragraph_names_the_curator_tab():
    paragraph = _worklist_paragraph()
    # The worklist holds no curator finding and no word of a report: an admin's answer
    # ends with where they are, in two fixed sentences that need no read.
    said = " ".join(paragraph.split())
    assert said.endswith(
        "For an admin, end with: Reports that a fact is missing, incorrect or outdated are "
        "on the Review queue's Reports tab. Facts reported as harmful or out of date are on "
        "the Review queue's Curator tab."
    )
    assert len(paragraph.splitlines()) <= _WORKLIST_PARAGRAPH_LINES


def test_the_worklist_paragraph_says_how_a_dispute_and_a_skill_draft_are_named():
    """Fails when an answer may pick the right definition of a disputed name, or names a
    skill draft without the revision an admin decides."""
    said = " ".join(_worklist_paragraph().split())
    assert (
        "For a disputed definition, give the names it holds and its state, and do not say "
        "which definition is right."
    ) in said
    assert (
        "Name a skill draft by its skill and revision; an admin publishes it or sends it "
        "back on the skill's Changes tab."
    ) in said


def test_the_worklist_paragraph_says_how_changed_evidence_and_a_drafted_answer_are_named():
    """Fails when an answer may name the document a fact cites, which the row does not
    carry, or may say what a drafted answer holds, which the worklist never reads."""
    said = " ".join(_worklist_paragraph().split())
    assert (
        "For changed evidence, say from state whether the cited document changed or is gone; "
        "the row does not name the document."
    ) in said
    assert (
        "Name a drafted answer by its key; its text is read in the Review queue, and the "
        "worklist never carries it."
    ) in said


@pytest.mark.parametrize("cited", [False, True], ids=("plain words", "memory citations"))
def test_a_worklist_answer_completes_when_it_names_its_rows_in_plain_words(
    offline, monkeypatch, cited
):
    requested = []

    async def request(self, name, arguments):
        requested.append((name, arguments["limit"]))
        return _two_conflicts_wait()

    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            result = json.loads(messages[-1]["content"])
            conflicts = result["kinds"][0]
            rows = [
                f"[memory:{row['memory_key']}@v{row['version']}]"
                if cited
                else f"{row['memory_key']} (version {row['version']}, {row['served_count']} reads)"
                for row in result["items"]
            ]
            turn.sent = turn.usage_complete = True
            turn.usage, turn.stop = model.Usage(100, 10), "stop"
            turn.text = (
                f"{conflicts['total']} conflicts wait for an {conflicts['settle_role']}: "
                + "; ".join(rows)
                + "."
            )
            yield turn.text

    monkeypatch.setattr(tools.Tools, "_request", request)
    monkeypatch.setattr(model, "model_for", lambda *_: Replay())

    answer = runtime.Answer()

    async def scenario():
        return [
            frame
            async for frame in runtime.stream(
                runtime.Ticket("org", "ns", "t", 1, "viewer"),
                [{"role": "user", "content": "What waits for a decision here?"}],
                answer,
            )
        ]

    received = asyncio.run(scenario())
    assert requested == [("loom_namespace_worklist", 5)]
    assert received[-1] == b"data: [DONE]\n\n"
    checked = [json.loads(f[len(b"data: ") :]) for f in received if b'"loom.citations"' in f]
    if cited:
        # A worklist row is no memory read: each citation of one is marked unverified.
        assert [c["verified"] for c in checked[0]["citations"]] == [False, False]
        assert checked[0]["support"] == "unsupported"
        return
    rows = "deploy/rule-0 (version 1, 3 reads); deploy/rule-1 (version 2, 2 reads)"
    assert "".join(answer.text) == f"2 conflicts wait for an admin: {rows}."
    assert (checked[0]["support"], checked[0]["citations"]) == ("unchecked", [])
    assert checked[0]["steps"] == [
        {"op": "namespace.worklist", "text": "Read the worklist", "ok": True}
    ]
