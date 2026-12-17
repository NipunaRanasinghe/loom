"""Configuration refuses before spend reads; routed aliases retain explicit prices; the
architecture page names every assistant provider and streaming model module."""

import asyncio
import importlib.util
import re
from typing import get_args
from unittest.mock import AsyncMock

import pytest

from server.assistant.app import agent, runtime, service
from server.core.errors import AssistantUnavailableError, AssistantUpstreamError, classified
from server.llm import agent as models
from server.observability import cost_accumulator
from server.settings import Settings, settings
from tests.unit._docs_tables import ROOT, code_spans, section

ARCHITECTURE = ROOT / "docs/architecture/assistant.md"


@pytest.fixture
def configured(monkeypatch):
    monkeypatch.setattr(settings, "assistant_enabled", True)
    monkeypatch.setattr(settings, "assistant_provider", "anthropic")
    monkeypatch.setattr(settings, "assistant_model", "claude-haiku-4-5")
    monkeypatch.setattr(settings, "assistant_price_model", "")
    monkeypatch.setattr(settings, "assistant_answer_ceiling_usd", 0.03)
    monkeypatch.setattr(settings, "assistant_max_output_tokens", 128)
    monkeypatch.setattr(settings, "assistant_max_context_bytes", 12000)
    monkeypatch.setattr(settings, "assistant_max_tokens", 14000)
    monkeypatch.setattr(settings, "bedrock_region", "us-east-1")
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: True)
    monkeypatch.setattr(type(settings), "gateway_required", lambda _: False)
    monkeypatch.setattr(service.gateway, "keyless", lambda: False)
    monkeypatch.setattr(service, "provider_key", lambda _: "fixture-key")
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        service.importlib.util,
        "find_spec",
        lambda name: object() if name == "botocore" else find_spec(name),
    )


@pytest.mark.parametrize("explicit_price", (False, True))
def test_assistant_accepts_a_vendor_prefixed_price(configured, monkeypatch, explicit_price):
    model = "routed-model-alias" if explicit_price else "openai/gpt-6-luna"
    monkeypatch.setattr(settings, "assistant_provider", "openai")
    monkeypatch.setattr(settings, "assistant_model", model)
    if explicit_price:
        monkeypatch.setattr(settings, "assistant_price_model", "openai/gpt-6-luna")
    assert service.configuration_error() == ""
    assert service.assistant_state() == (True, "")
    definition = service.current_definition()
    assert definition.model == model
    assert definition.price_model == "openai/gpt-6-luna"
    assert agent._reserve(agent.State(), 100, definition) == pytest.approx(0.000084)


@pytest.mark.parametrize("check", ("readiness", "reservation"))
@pytest.mark.parametrize(
    ("provider", "model"),
    [
        (
            "bedrock",
            "bedrock:arn:aws:bedrock:us-east-1:000000000000:inference-profile/claude-sonnet-4-6",
        ),
        ("bedrock", "claude-sonnet-4-6"),
        ("openai", "other/gpt-6-luna"),
        ("openai", "openai/unverified/gpt-6-luna"),
    ],
)
def test_unverified_assistant_route_needs_an_explicit_price(
    configured, monkeypatch, check, provider, model
):
    monkeypatch.setattr(settings, "assistant_provider", provider)
    monkeypatch.setattr(settings, "assistant_model", model)
    if check == "readiness":
        assert service.configuration_error() == "model_price_unknown"
    else:
        with pytest.raises(AssistantUpstreamError, match="no configured price"):
            agent._reserve(agent.State(), 100, service.current_definition())

    monkeypatch.setattr(settings, "assistant_price_model", "claude-haiku-4-5")
    definition = service.current_definition()
    assert definition.model == model
    assert service.configuration_error() == ""
    assert agent._reserve(agent.State(), 100, definition) == pytest.approx(0.00084)


def test_unlisted_vertex_route_needs_an_explicit_price(configured, monkeypatch):
    loaded = Settings(
        _env_file=None,
        llm_provider="fake",
        assistant_enabled=True,
        assistant_provider="vertex",
        assistant_model="gemini-9-flash",
        assistant_answer_ceiling_usd=0.03,
        assistant_max_output_tokens=128,
        vertex_project="test-project",
        vertex_location="global",
    )
    monkeypatch.setattr(service, "settings", loaded)
    assert service.current_definition().model == "vertex:gemini-9-flash"
    assert service.configuration_error() == "model_price_unknown"
    with pytest.raises(AssistantUpstreamError, match="no configured price"):
        agent._reserve(agent.State(), 100, service.current_definition())

    monkeypatch.setattr(loaded, "assistant_price_model", "vertex:gemini-3.1-flash-lite")
    assert service.configuration_error() == ""
    assert agent._reserve(agent.State(), 100, service.current_definition()) == pytest.approx(
        0.0002662
    )


@pytest.mark.parametrize("model", ("gemini-3.1-flash-lite", "vertex:gemini-3.1-flash-lite"))
def test_vertex_assistant_uses_its_own_provider_and_a_priced_model(configured, monkeypatch, model):
    loaded = Settings(
        _env_file=None,
        llm_provider="fake",
        assistant_enabled=True,
        assistant_provider="vertex",
        assistant_model=model,
        assistant_answer_ceiling_usd=0.03,
        vertex_project="test-project",
        vertex_location="global",
    )
    monkeypatch.setattr(service, "settings", loaded)
    assert loaded.llm_provider == "fake"
    assert service.assistant_state() == (True, "")
    definition = service.current_definition()
    assert definition.model == definition.price_model == "vertex:gemini-3.1-flash-lite"
    assert cost_accumulator.turn_cost_usd(
        definition.price_model, input_tokens=1000, cache_read_tokens=1000, output_tokens=1000
    ) == pytest.approx(0.000275 + 0.0000275 + 0.00165)


@pytest.mark.parametrize(
    ("field", "value", "error"),
    [
        ("assistant_model", "", "LOOM_ASSISTANT_MODEL"),
        ("assistant_model", "claude-sonnet", "Gemini model ID"),
        ("vertex_project", "", "LOOM_VERTEX_PROJECT and LOOM_VERTEX_LOCATION"),
        ("vertex_project", "https://example.com", "LOOM_VERTEX_PROJECT must name"),
        ("vertex_location", "", "LOOM_VERTEX_PROJECT and LOOM_VERTEX_LOCATION"),
        ("vertex_location", "europe-west4/inject", "LOOM_VERTEX_LOCATION must be"),
    ],
)
def test_vertex_assistant_validates_its_route_at_settings_load(field, value, error):
    route = {
        "assistant_model": "gemini-3.1-flash-lite",
        "vertex_project": "test-project",
        "vertex_location": "global",
    }
    route[field] = value
    with pytest.raises(ValueError, match=error):
        Settings(_env_file=None, llm_provider="fake", assistant_provider="vertex", **route)


@pytest.mark.parametrize("policy", ("required", "keyless"))
def test_vertex_assistant_requires_a_direct_route(configured, monkeypatch, policy):
    monkeypatch.setattr(settings, "assistant_provider", "vertex")
    monkeypatch.setattr(settings, "assistant_model", "vertex:gemini-3.1-flash-lite")
    monkeypatch.setattr(type(settings), "gateway_required", lambda _: policy == "required")
    monkeypatch.setattr(service.gateway, "keyless", lambda: policy == "keyless")
    assert service.assistant_state() == (False, "vertex_requires_direct_route")


def test_the_architecture_page_describes_every_assistant_provider():
    routes = section(ARCHITECTURE, "## Model and cost").lower()
    providers = get_args(Settings.model_fields["assistant_provider"].annotation)
    assert [p for p in providers if p and not re.search(rf"\b{p}\b", routes)] == []


def test_the_architecture_page_lists_every_streaming_model_module():
    spans = set(code_spans(section(ARCHITECTURE, "## Source entry points")))
    modules = sorted(m.name for m in (ROOT / "server/llm").glob("agent*.py"))
    assert [m for m in modules if not {m, f"server/llm/{m}"} & spans] == []


@pytest.mark.parametrize(
    ("condition", "reason"),
    [
        ("disabled", "not_configured"),
        ("legacy_enablement", "provider_required"),
        ("model_missing", "model_required"),
        ("anthropic_model_missing", "model_required"),
        ("budget_zero", "budget_required"),
        ("model_unpriced", "model_price_unknown"),
        ("alias_unpriced", "model_price_unknown"),
        ("embedding_only_price", "model_price_unknown"),
        ("real_provider_free_price", "model_price_unknown"),
        ("key_missing", "provider_key_missing"),
        ("bedrock_region_missing", "bedrock_configuration_missing"),
        ("bedrock_signer_missing", "bedrock_configuration_missing"),
        ("bedrock_gateway_required", "bedrock_requires_direct_route"),
        ("bedrock_keyless_gateway", "bedrock_requires_direct_route"),
    ],
)
def test_configuration_refuses_before_admission_reads(configured, monkeypatch, condition, reason):
    if condition.startswith("bedrock_"):
        monkeypatch.setattr(settings, "assistant_provider", "bedrock")
        monkeypatch.setattr(settings, "assistant_model", "bedrock:fixture-profile")
        monkeypatch.setattr(settings, "assistant_price_model", "claude-haiku-4-5")
    if condition == "disabled":
        monkeypatch.setattr(settings, "assistant_enabled", False)
    elif condition == "legacy_enablement":
        monkeypatch.setattr(settings, "assistant_provider", "")
        monkeypatch.setattr(settings, "assistant_model", "")
    elif condition == "model_missing":
        monkeypatch.setattr(settings, "assistant_provider", "openai")
        monkeypatch.setattr(settings, "assistant_model", "")
    elif condition == "anthropic_model_missing":
        monkeypatch.setattr(settings, "assistant_model", "")
    elif condition == "budget_zero":
        monkeypatch.setattr(settings, "assistant_answer_ceiling_usd", 0)
    elif condition == "model_unpriced":
        monkeypatch.setattr(settings, "assistant_model", "unpriced-route")
    elif condition == "alias_unpriced":
        monkeypatch.setattr(settings, "assistant_price_model", "unpriced-alias")
    elif condition == "embedding_only_price":
        monkeypatch.setattr(settings, "assistant_price_model", "text-embedding-3-small")
    elif condition == "real_provider_free_price":
        monkeypatch.setattr(settings, "assistant_price_model", "fake-echo-1")
    elif condition == "key_missing":
        monkeypatch.setattr(service, "provider_key", lambda _: "")
    elif condition == "bedrock_region_missing":
        monkeypatch.setattr(settings, "bedrock_region", "")
    elif condition == "bedrock_signer_missing":
        find_spec = importlib.util.find_spec
        monkeypatch.setattr(
            service.importlib.util,
            "find_spec",
            lambda name: None if name == "botocore" else find_spec(name),
        )
    elif condition == "bedrock_gateway_required":
        monkeypatch.setattr(type(settings), "gateway_required", lambda _: True)
    elif condition == "bedrock_keyless_gateway":
        monkeypatch.setattr(service.gateway, "keyless", lambda: True)
    assert service.configuration_error() == reason
    assert service.assistant_state() == ((None, "") if condition == "disabled" else (False, reason))
    org_budget = AsyncMock(
        side_effect=AssertionError("configuration must refuse before spend reads")
    )
    monkeypatch.setattr(runtime, "switched_off", org_budget)
    with pytest.raises(AssistantUnavailableError):
        asyncio.run(runtime._afford("example", "personal"))
    org_budget.assert_not_awaited()


def test_a_model_on_the_operators_own_server_is_ready_at_no_cost(configured, monkeypatch):
    # Whatever the model's name, with auth off too: the local provider bills nothing.
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "qwen3:8b")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: False)
    assert service.configuration_error() == ""
    price = service.current_definition().price_model
    assert cost_accumulator.turn_cost_usd(price, input_tokens=1000, output_tokens=1000) == 0


@pytest.mark.parametrize("policy", ("required", "keyless"))
def test_a_local_model_off_the_required_gateways_hosts_is_not_ready(
    configured, monkeypatch, policy
):
    # Each send would be refused at the host check, so readiness says so first, ahead of
    # the price a keyless route also lacks.
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "routed-model-alias")
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    monkeypatch.setattr(type(settings), "gateway_required", lambda _: True)
    monkeypatch.setattr(service.gateway, "keyless", lambda: policy == "keyless")
    assert service.assistant_state() == (False, "local_requires_gateway_host")
    monkeypatch.setattr(settings, "local_llm_base_url", "https://gateway.example/v1")
    monkeypatch.setattr(settings, "assistant_price_model", "claude-haiku-4-5")
    assert service.assistant_state() == (True, "")


@pytest.mark.parametrize("route", ("workload_bearer", "gateway_host"))
def test_a_local_model_behind_a_gateway_needs_its_price_reference(configured, monkeypatch, route):
    # A Chat-Completions-only gateway bills per token: no ceiling holds at $0.
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "routed-model-alias")
    if route == "workload_bearer":
        monkeypatch.setattr(settings, "inference_workload_token_mode", "bearer")
        monkeypatch.setattr(service.gateway, "keyless", service.gateway.bearing)
        monkeypatch.setattr(type(settings), "gateway_required", lambda _: True)
    monkeypatch.setattr(settings, "inference_gateway_hosts", "gateway.example")
    monkeypatch.setattr(settings, "local_llm_base_url", "https://gateway.example/v1")
    assert service.current_definition().price_model == "routed-model-alias"
    assert service.configuration_error() == "model_price_unknown"
    monkeypatch.setattr(settings, "assistant_price_model", "claude-haiku-4-5")
    assert service.configuration_error() == ""


def test_a_free_local_server_keeps_the_nonzero_check_for_an_explicit_price(configured, monkeypatch):
    # Only the `local` entry itself is exempt; a zero reference the operator names is not.
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", "qwen3:8b")
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    monkeypatch.setattr(settings, "assistant_price_model", "fake-echo-1")
    assert service.configuration_error() == "model_price_unknown"


def _span_attributes(monkeypatch) -> dict:
    """Record what the answer's generation span is given."""
    import contextlib

    from server.observability import genai

    attrs: dict = {}

    class Span:
        def set_attribute(self, key, value):
            attrs[key] = value

    @contextlib.contextmanager
    def span(**kw):
        yield genai._Generation(Span(), kw["model"])

    monkeypatch.setattr(genai, "generation_span", span)
    return attrs


@pytest.mark.parametrize("served", ("qwen3:8b", "gpt-4o-mini"))
def test_a_free_local_answer_span_costs_what_its_ledger_row_books(configured, monkeypatch, served):
    # The ledger books a known $0 under `local`; the span says the same, whether the
    # price table holds the served name or not.
    monkeypatch.setattr(settings, "assistant_provider", "local")
    monkeypatch.setattr(settings, "assistant_model", served)
    monkeypatch.setattr(settings, "local_llm_base_url", "http://localhost:11434/v1")
    attrs = _span_attributes(monkeypatch)

    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            turn.sent = turn.usage_complete = True
            turn.usage = models.Usage(1000, 10)
            turn.stop, turn.text = "stop", "Hello!"
            yield turn.text

    monkeypatch.setattr(models, "model_for", lambda provider, model: Replay())

    async def scenario():
        acc = cost_accumulator.begin_op()
        state, turn = agent.State(), models.Turn()
        async for _ in agent._model(state, [{"role": "user", "content": "Hello!"}], [], turn):
            pass
        assert list(acc.by_model) == [cost_accumulator.LOCAL_MODEL_PRICE]
        assert acc.cost_usd == 0 and state.spent == 0

    asyncio.run(scenario())
    assert attrs["gen_ai.usage.cost"] == 0.0
    assert "loom.llm.cost_unknown" not in attrs


def test_routed_alias_reserves_and_accounts_at_its_explicit_price(configured, monkeypatch):
    monkeypatch.setattr(settings, "assistant_model", "routed-model-alias")
    monkeypatch.setattr(settings, "assistant_price_model", "claude-haiku-4-5")
    assert service.configuration_error() == ""
    attrs = _span_attributes(monkeypatch)
    requested = []

    class Replay:
        async def stream(self, messages, descriptors, maximum, turn):
            assert maximum == 128 and descriptors == []
            turn.sent = turn.usage_complete = True
            turn.usage = models.Usage(100, 10)
            turn.stop, turn.text = "stop", "Hello!"
            yield turn.text

    def model_for(provider, model):
        requested.append((provider, model))
        return Replay()

    monkeypatch.setattr(models, "model_for", model_for)

    async def scenario():
        acc = cost_accumulator.begin_op()
        state, turn = agent.State(), models.Turn()
        frames = [
            frame
            async for frame in agent._model(
                state, [{"role": "user", "content": "Hello!"}], [], turn
            )
        ]
        expected = cost_accumulator.turn_cost_usd(
            "claude-haiku-4-5", input_tokens=100, output_tokens=10
        )
        assert requested == [("anthropic", "routed-model-alias")]
        assert frames[0]["model"] == "routed-model-alias"
        assert state.turns == 1 and state.spent == pytest.approx(expected)
        assert acc.llm_calls == 1 and acc.cost_usd == pytest.approx(expected)
        assert not acc.cost_estimated

    asyncio.run(scenario())
    expected = cost_accumulator.turn_cost_usd(
        "claude-haiku-4-5", input_tokens=100, output_tokens=10
    )
    assert attrs["gen_ai.usage.cost"] == pytest.approx(expected)
    assert "loom.llm.cost_unknown" not in attrs


def _token_state(monkeypatch, *, revocation_age_s: float, keyring_loaded: bool) -> None:
    from server.auth import keyring, revocation

    monkeypatch.setattr(settings, "jwt_revocation_max_stale_seconds", 600)
    monkeypatch.setattr(revocation, "loaded", lambda: True)
    monkeypatch.setattr(revocation, "snapshot_age_seconds", lambda: revocation_age_s)
    monkeypatch.setattr(keyring, "loaded", lambda: keyring_loaded)
    monkeypatch.setattr(keyring, "snapshot_age_seconds", lambda: 10.0)


@pytest.mark.parametrize(
    ("revocation_age_s", "keyring_loaded", "reason"),
    [
        (10.0, True, ""),
        (900.0, True, "revocation_list_unready"),
        (10.0, False, "signing_keyring_unready"),
    ],
)
def test_with_auth_off_the_assistant_reports_the_state_its_answer_tokens_are_checked_against(
    configured, monkeypatch, revocation_age_s, keyring_loaded, reason
):
    from server.auth import keyring, revocation

    monkeypatch.setattr(type(settings), "auth_actually_required", lambda _: False)
    _token_state(monkeypatch, revocation_age_s=revocation_age_s, keyring_loaded=keyring_loaded)
    assert service.configuration_error() == reason
    assert service.readiness_check().ok == (not reason)
    assert service.readiness_check().reason == reason
    # The required checks stay ready with auth off: only the reported assistant check fails.
    assert revocation.readiness_check().ok and keyring.readiness_check().ok
    if reason:
        spend = AsyncMock(side_effect=AssertionError("the token state must refuse before spend"))
        monkeypatch.setattr(runtime, "switched_off", spend)
        with pytest.raises(AssistantUnavailableError) as refused:
            asyncio.run(runtime._afford("example", "personal"))
        spend.assert_not_awaited()
        # The process's next read of the token state clears it: a client may ask again.
        body = classified(refused.value.to_detail(), refused.value.status_code)
        assert (body["category"], body["retryable"]) == ("dependency", True)
        assert refused.value.headers() == {"Retry-After": "5"}


def test_with_auth_on_the_assistant_leaves_the_token_state_to_the_required_checks(
    configured, monkeypatch
):
    from server.auth import revocation

    _token_state(monkeypatch, revocation_age_s=900.0, keyring_loaded=False)
    assert service.configuration_error() == ""
    assert not revocation.readiness_check().ok


def test_readiness_reports_a_provider_whose_last_assistant_call_failed(configured, monkeypatch):
    from server.core import readiness
    from server.observability import provider_health

    monkeypatch.setattr(provider_health, "_state", {})
    assert service.provider_readiness_check() == readiness.CheckResult(True)
    # Another job's calls to the same provider say nothing about the assistant's.
    provider_health.record_failure("anthropic", "HTTPStatusError (HTTP 429)")
    assert service.provider_readiness_check().ok
    # What the provider answered the assistant's own last call, read from the record of
    # calls already made: readiness makes none.
    provider_health.record_failure("anthropic:assistant", "HTTPStatusError (HTTP 400)")
    assert service.provider_readiness_check() == readiness.CheckResult(False, "provider_failing")
    # Its own check: the `assistant` check, which a dashboard reads as one that stops
    # questions, stays ready, and answers are not refused.
    assert service.readiness_check() == readiness.CheckResult(True)
    assert service.assistant_state() == (True, "")
    # The next call that succeeds is what clears it.
    provider_health.record_success("anthropic:assistant")
    assert service.provider_readiness_check().ok
