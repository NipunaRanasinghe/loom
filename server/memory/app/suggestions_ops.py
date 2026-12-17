"""Handlers for memory.suggestions and memory.suggestion_decide."""

from __future__ import annotations

from server.memory.api.models_suggestions import (
    MemorySuggestionDecideInput,
    MemorySuggestionDecideOutput,
    MemorySuggestionsInput,
    MemorySuggestionsOutput,
)
from server.memory.app import link_suggestions


async def handle_memory_suggestions(input: MemorySuggestionsInput) -> MemorySuggestionsOutput:
    return await link_suggestions.list_page(input.org, input.namespace, input)


async def handle_memory_suggestion_decide(
    input: MemorySuggestionDecideInput,
) -> MemorySuggestionDecideOutput:
    return MemorySuggestionDecideOutput(
        results=await link_suggestions.decide(input.org, input.namespace, input)
    )
