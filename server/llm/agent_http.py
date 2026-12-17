"""OpenAI and Anthropic streaming tool requests over the guarded model transport."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncGenerator, Iterator
from typing import Any, ClassVar

import httpx

from server.clients._http import get_model_client
from server.core.errors import AssistantUpstreamError
from server.core.provider_keys import provider_key
from server.llm import customer, gateway
from server.llm.agent import ToolCall, Turn, Usage, count, model_stream, sse
from server.observability.provider_health import recording
from server.settings import settings

log = logging.getLogger(__name__)
# How much of an error body is read, and for how long: a local server's 404 (a missing model
# or a wrong path) and a refusal's error fields are at its start.
_ERROR_BODY_BYTES = 4096
_ERROR_BODY_S = 5.0


def anthropic_messages(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for message in messages:
        role = message["role"]
        if role == "system":
            continue
        if role == "tool":
            blocks = [
                {
                    "type": "tool_result",
                    "tool_use_id": message["tool_call_id"],
                    "content": message["content"],
                }
            ]
            role = "user"
        else:
            blocks = (
                [{"type": "text", "text": message["content"]}] if message.get("content") else []
            )
            for call in message.get("tool_calls", []):
                fn = call["function"]
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": call["id"],
                        "name": fn["name"],
                        "input": json.loads(fn["arguments"]),
                    }
                )
        if out and out[-1]["role"] == role:
            out[-1]["content"].extend(blocks)
        else:
            out.append({"role": role, "content": blocks})
    return out


def responses_input(messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The conversation after the system message as Responses API input items: a tool call
    goes back as a `function_call` item (by its `call_id`, without the item id the answer
    gave it) and its result as a `function_call_output`."""
    out: list[dict[str, Any]] = []
    for message in messages:
        role = message["role"]
        if role == "system":
            continue
        if role == "tool":
            out.append(
                {
                    "type": "function_call_output",
                    "call_id": message["tool_call_id"],
                    "output": message["content"],
                }
            )
            continue
        if message.get("content"):
            out.append({"role": role, "content": message["content"]})
        for call in message.get("tool_calls", []):
            fn = call["function"]
            out.append(
                {
                    "type": "function_call",
                    "call_id": call["id"],
                    "name": fn["name"],
                    "arguments": fn["arguments"],
                }
            )
    return out


class HTTPAgentModel:
    # The module that reports this client's usage (usage meter): this one fills
    # `Turn.usage`, and the answer's loop reports it.
    usage_reporter: ClassVar[str] = "server.assistant.app.agent"

    def __init__(self, provider: str, model: str) -> None:
        self.provider, self.model = provider, model

    async def _request(
        self, messages: list[dict[str, Any]], tools: list[dict[str, Any]], max_tokens: int
    ) -> tuple[str, dict[str, str], dict[str, Any]]:
        who = await customer.require()
        anthropic = self.provider == "anthropic"
        root = (
            settings.anthropic_base_url
            if anthropic
            else settings.local_llm_base_url
            if self.provider == "local"
            else settings.openai_base_url
        ).rstrip("/")
        # OpenAI's Chat Completions refuses function tools beside some reasoning models'
        # default effort, so OpenAI is asked through the Responses API, as Loom's other OpenAI
        # calls are.
        url = root + {"anthropic": "/v1/messages", "openai": "/responses"}.get(
            self.provider, "/chat/completions"
        )
        key = provider_key(self.provider) if self.provider != "local" else ""
        bearer = await gateway.bearer(key, url)
        headers = dict(customer.headers(who))
        if bearer:
            # A local server takes no key; an empty bearer is not a legal header value.
            headers["Authorization"] = f"Bearer {bearer}"
        if anthropic:
            headers.update({"x-api-key": bearer, "anthropic-version": "2023-06-01"})
            body = {
                "model": self.model,
                "stream": True,
                "max_tokens": max_tokens,
                "system": messages[0]["content"],
                "messages": anthropic_messages(messages),
                "tools": [
                    {
                        "name": t["function"]["name"],
                        "description": t["function"]["description"],
                        "input_schema": t["function"]["parameters"],
                    }
                    for t in tools
                ],
            }
        elif self.provider == "openai":
            # No temperature, reasoning effort or speculative capability negotiation: the
            # model's defaults. An incompatible endpoint refuses this route; no paid 400 is
            # retried with another field. `store: false`, as Loom's other Responses calls.
            body = {
                "model": self.model,
                "instructions": messages[0]["content"],
                "input": responses_input(messages),
                "tools": [
                    {
                        "type": "function",
                        "name": t["function"]["name"],
                        "description": t["function"]["description"],
                        "parameters": t["function"]["parameters"],
                    }
                    for t in tools
                ],
                "stream": True,
                "store": False,
                "max_output_tokens": max_tokens,
            }
        else:
            # A local model server speaks Chat Completions (Ollama, vLLM, llama.cpp).
            body = {
                "model": self.model,
                "messages": messages,
                "tools": tools,
                "stream": True,
                "stream_options": {"include_usage": True},
                "max_tokens": max_tokens,
            }
        return url, headers, body

    async def stream(
        self,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]],
        max_tokens: int,
        turn: Turn,
    ) -> AsyncGenerator[str]:
        url, headers, body = await self._request(messages, tools, max_tokens)
        client = get_model_client()
        with recording(f"{self.provider}:assistant"), _local_server(self.provider, url):
            turn.sent = True
            async with model_stream(
                client,
                "POST",
                url,
                json=body,
                headers=headers,
                timeout=settings.llm_request_timeout_s,
                follow_redirects=False,
                extensions={"loom_identity_retried": True, "loom_bounded_refusal": True},
            ) as response:
                if self.provider == "local" and response.status_code == 404:
                    raise await _not_served(response, url, self.model)
                if response.is_error:
                    await _log_refusal(response, self.provider, self.model)
                response.raise_for_status()
                parser: AnthropicStream | ResponsesStream | ChatCompletionsStream = (
                    AnthropicStream(turn)
                    if self.provider == "anthropic"
                    else ResponsesStream(turn)
                    if self.provider == "openai"
                    else ChatCompletionsStream(turn)
                )
                async for frame in sse(response):
                    text = parser.feed(frame)
                    if text:
                        turn.text += text
                        if len(turn.text) > settings.assistant_max_output_chars:
                            raise AssistantUpstreamError("the answer exceeded its output bound")
                        yield text
                parser.finish()


@contextlib.contextmanager
def _local_server(provider: str, url: str) -> Iterator[None]:
    """A local model server that is not running is named, not reported as an invalid
    provider response. The caller reads the setting's name; its value, which can carry a
    credential, goes only to the log."""
    try:
        yield
    except httpx.ConnectError as e:
        if provider != "local":
            raise
        log.warning(
            "no model server answers at %s: start it (with Ollama: ollama serve)", _shown(url)
        )
        raise AssistantUpstreamError(
            "no model server answers at LOOM_LOCAL_LLM_BASE_URL: start it, or point the "
            "setting at one"
        ) from e


async def _not_served(response: httpx.Response, url: str, model: str) -> AssistantUpstreamError:
    """A local server's 404: the model is missing when the body's start says so,
    else the base URL's path serves no Chat Completions (Ollama's ends in /v1)."""
    text = (await _body_prefix(response)).decode("utf-8", "replace").lower()
    if "model" in text and ("not found" in text or "does not exist" in text):
        log.warning(
            "the model server at %s does not serve %s (with Ollama: ollama pull %s)",
            _shown(url),
            model,
            model,
        )
        return AssistantUpstreamError(
            "the model server does not serve the configured model LOOM_ASSISTANT_MODEL",
            configuration=True,
        )
    log.warning(
        "the model server answered 404 at %s: is the base URL's path its "
        "Chat Completions root (Ollama's ends in /v1)?",
        _shown(url),
    )
    return AssistantUpstreamError(
        "the path of LOOM_LOCAL_LLM_BASE_URL serves no Chat Completions endpoint",
        configuration=True,
    )


async def _body_prefix(response: httpx.Response) -> bytes:
    """An error body's first bytes, read within a short deadline: they only name the error,
    so a stalled or trickled body never holds the failed answer."""
    body = b""
    with contextlib.suppress(httpx.HTTPError, httpx.StreamError, TimeoutError):
        async with asyncio.timeout(_ERROR_BODY_S):
            async for chunk in response.aiter_bytes():
                body += chunk
                if len(body) >= _ERROR_BODY_BYTES:
                    break
    return body[:_ERROR_BODY_BYTES]


def _shown(url: str) -> str:
    """`url` for a log line, without the userinfo a credential can ride in."""
    return str(httpx.URL(url).copy_with(userinfo=b""))


async def _log_refusal(response: httpx.Response, provider: str, model: str) -> None:
    """Log what a refusal's body names: its error type, code and the field it refused
    (OpenAI's `error.param`), read from a bounded prefix. Not its message, which can quote
    part of the key, and nothing to the caller."""
    fields: dict[str, Any] = {}
    with contextlib.suppress(ValueError, UnicodeError):
        data = json.loads(await _body_prefix(response))
        error = data.get("error") if isinstance(data, dict) else None
        if isinstance(error, dict):
            fields = {k: error[k] for k in ("type", "code", "param") if error.get(k)}
    log.warning(
        "the %s model %s refused the assistant's request (HTTP %d) %s",
        provider,
        model,
        response.status_code,
        json.dumps(fields)[:300],
    )


class ChatCompletionsStream:
    """Chat Completions chunks, which the `local` provider streams."""

    def __init__(self, turn: Turn) -> None:
        self.turn = turn
        self.calls: dict[int, ToolCall] = {}
        self.done = False

    def feed(self, frame: dict[str, Any] | None) -> str:
        if self.done:
            raise AssistantUpstreamError("the model sent data after its terminal marker")
        if frame is None:
            self.done = True
            return ""
        if frame.get("usage") is not None:
            self._usage(frame["usage"])
        choices = frame.get("choices")
        if not isinstance(choices, list) or len(choices) > 1:
            raise AssistantUpstreamError("the model returned invalid choices")
        if not choices:
            return ""
        choice = choices[0]
        delta = choice.get("delta") or {}
        if not isinstance(delta, dict) or delta.get("refusal"):
            raise AssistantUpstreamError("the model refused the answer")
        if self.turn.stop:
            raise AssistantUpstreamError("the model sent choices after its stop")
        for call in delta.get("tool_calls", []):
            self._call(call)
        if choice.get("finish_reason") is not None:
            self.turn.stop = str(choice["finish_reason"])
        text = delta.get("content") or ""
        if not isinstance(text, str):
            raise AssistantUpstreamError("the model returned non-text content")
        return text

    def _usage(self, raw: dict[str, Any]) -> None:
        if self.turn.usage is not None:
            raise AssistantUpstreamError("the model repeated usage")
        total = count(raw.get("prompt_tokens"))
        cached = count((raw.get("prompt_tokens_details") or {}).get("cached_tokens", 0))
        if cached > total:
            raise AssistantUpstreamError("the model returned invalid cache usage")
        details = raw.get("completion_tokens_details") or {}
        reasoning = details.get("reasoning_tokens")
        self.turn.usage = Usage(
            total - cached,
            count(raw.get("completion_tokens")),
            cached,
            reasoning=count(reasoning) if reasoning is not None else None,
        )
        self.turn.usage_complete = True

    def _call(self, raw: dict[str, Any]) -> None:
        index = count(raw.get("index"))
        if index >= settings.assistant_max_tool_calls:
            raise AssistantUpstreamError("the model requested too many tools")
        if index not in self.calls:
            self.calls[index] = ToolCall("", "", "")
        call = self.calls[index]
        call.id += str(raw.get("id") or "")
        fn = raw.get("function") or {}
        call.name += str(fn.get("name") or "")
        call.arguments += str(fn.get("arguments") or "")
        _bounded(call)

    def finish(self) -> None:
        if not self.done:
            raise AssistantUpstreamError("the model stream ended without its terminal marker")
        if sorted(self.calls) != list(range(len(self.calls))):
            raise AssistantUpstreamError("the model omitted a tool frame")
        self.turn.calls = list(self.calls.values())
        self.turn.check()


class ResponsesStream:
    """The Responses API's events: output text, function calls by output index, and one
    terminal `response.completed`, `response.incomplete` or `response.failed` (the stream
    has no `[DONE]`; a gateway's trailing one is ignored)."""

    def __init__(self, turn: Turn) -> None:
        self.turn = turn
        self.calls: dict[int, ToolCall] = {}
        self.done = False

    def feed(self, frame: dict[str, Any] | None) -> str:
        if frame is None:
            return ""
        if self.done:
            raise AssistantUpstreamError("the model sent data after its terminal event")
        kind = frame.get("type")
        if kind == "response.output_text.delta":
            text = frame.get("delta")
            if not isinstance(text, str):
                raise AssistantUpstreamError("the model returned non-text content")
            return text
        if kind == "response.output_item.added":
            item = frame.get("item") or {}
            if item.get("type") == "function_call":
                self._call(count(frame.get("output_index")), item)
        elif kind == "response.function_call_arguments.delta":
            call = self.calls.get(count(frame.get("output_index")))
            if call is None:
                raise AssistantUpstreamError("the model wrote to an unopened tool call")
            call.arguments += str(frame.get("delta") or "")
            _bounded(call)
        elif kind in ("response.refusal.delta", "response.refusal.done"):
            raise AssistantUpstreamError("the model refused the answer")
        elif kind in ("response.completed", "response.incomplete", "response.failed"):
            self._end(frame.get("response") or {})
        elif kind == "error":
            raise AssistantUpstreamError("the model returned a stream error")
        return ""

    def _call(self, index: int, item: dict[str, Any]) -> None:
        if index in self.calls or len(self.calls) >= settings.assistant_max_tool_calls:
            raise AssistantUpstreamError("the model repeated or exceeded its tool calls")
        call = ToolCall(
            str(item.get("call_id") or ""),
            str(item.get("name") or ""),
            str(item.get("arguments") or ""),
        )
        _bounded(call)
        self.calls[index] = call

    def _end(self, response: dict[str, Any]) -> None:
        self.done = True
        status = response.get("status")
        if status == "failed":
            raise AssistantUpstreamError("the model failed the answer")
        usage = response.get("usage")
        if isinstance(usage, dict):
            total = count(usage.get("input_tokens"))
            cached = count((usage.get("input_tokens_details") or {}).get("cached_tokens", 0))
            if cached > total:
                raise AssistantUpstreamError("the model returned invalid cache usage")
            reasoning = (usage.get("output_tokens_details") or {}).get("reasoning_tokens")
            self.turn.usage = Usage(
                total - cached,
                count(usage.get("output_tokens")),
                cached,
                reasoning=count(reasoning) if reasoning is not None else None,
            )
            self.turn.usage_complete = True
        if status == "completed":
            self.turn.stop = "tool_calls" if self.calls else "stop"
        else:
            # Cut at the output cap or filtered: `Turn.check` refuses the turn.
            self.turn.stop = str((response.get("incomplete_details") or {}).get("reason") or status)

    def finish(self) -> None:
        if not self.done:
            raise AssistantUpstreamError("the model stream ended without its terminal event")
        self.turn.calls = [self.calls[i] for i in sorted(self.calls)]
        self.turn.check()


def _bounded(call: ToolCall) -> None:
    if len(call.arguments) > 20000 or len(call.name) > 200 or len(call.id) > 256:
        raise AssistantUpstreamError("the model returned an oversized tool request")


class AnthropicStream:
    def __init__(self, turn: Turn) -> None:
        self.turn = turn
        self.blocks: dict[int, ToolCall | None] = {}
        self.open: set[int] = set()
        self.started = self.done = False

    def feed(self, frame: dict[str, Any] | None) -> str:
        if frame is None or self.done:
            raise AssistantUpstreamError("the model returned an invalid terminal frame")
        kind = frame.get("type")
        if kind == "ping":
            return ""
        if kind == "message_start":
            if self.started:
                raise AssistantUpstreamError("the model repeated message_start")
            self.started = True
            self._usage(frame["message"]["usage"], initial=True)
        elif not self.started:
            raise AssistantUpstreamError("the model omitted message_start")
        elif kind == "content_block_start":
            self._start(frame)
        elif kind == "content_block_delta":
            return self._delta(frame)
        elif kind == "content_block_stop":
            index = count(frame.get("index"))
            if index not in self.open:
                raise AssistantUpstreamError("the model closed an unopened block")
            self.open.remove(index)
        elif kind == "message_delta":
            if self.turn.stop:
                raise AssistantUpstreamError("the model repeated its stop")
            stop = frame["delta"].get("stop_reason")
            self.turn.stop = {"end_turn": "stop", "tool_use": "tool_calls"}.get(stop, str(stop))
            self._usage(frame["usage"], initial=False)
        elif kind == "message_stop":
            self.done = True
        else:
            raise AssistantUpstreamError("the model returned an unsupported stream frame")
        return ""

    def _start(self, frame: dict[str, Any]) -> None:
        index = count(frame.get("index"))
        if index in self.blocks or len(self.blocks) >= 64:
            raise AssistantUpstreamError("the model repeated or exceeded its content blocks")
        block = frame["content_block"]
        kind = block.get("type")
        if kind == "text" and not block.get("text"):
            self.blocks[index] = None
        elif kind == "tool_use" and not block.get("input"):
            self.blocks[index] = ToolCall(str(block["id"]), str(block["name"]), "")
        else:
            raise AssistantUpstreamError("the model returned unsupported content")
        self.open.add(index)

    def _delta(self, frame: dict[str, Any]) -> str:
        index = count(frame.get("index"))
        if index not in self.open:
            raise AssistantUpstreamError("the model wrote to an unopened block")
        delta, call = frame["delta"], self.blocks[index]
        if delta.get("type") == "text_delta" and call is None:
            text = delta["text"]
            if isinstance(text, str):
                return text
        elif delta.get("type") == "input_json_delta" and call is not None:
            call.arguments += delta["partial_json"]
            if len(call.arguments) <= 20000:
                return ""
        raise AssistantUpstreamError("the model returned an invalid block delta")

    def _usage(self, raw: dict[str, Any], *, initial: bool) -> None:
        if initial:
            writes = count(raw.get("cache_creation_input_tokens", 0))
            split = raw.get("cache_creation") or {}
            hour = count(split.get("ephemeral_1h_input_tokens", 0))
            if hour > writes:
                raise AssistantUpstreamError("the model returned invalid cache usage")
            self.turn.usage = Usage(
                count(raw.get("input_tokens")),
                0,
                count(raw.get("cache_read_input_tokens", 0)),
                writes - hour,
                hour,
            )
        else:
            if self.turn.usage is None:
                raise AssistantUpstreamError("the model omitted input usage")
            self.turn.usage.output = count(raw.get("output_tokens"))
            self.turn.usage_complete = True

    def finish(self) -> None:
        if not self.done or self.open:
            raise AssistantUpstreamError("the model stream ended before message_stop")
        self.turn.calls = [b for b in self.blocks.values() if b is not None]
        self.turn.check()
