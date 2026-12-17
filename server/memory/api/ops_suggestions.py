"""Operations over the wire models in `server.memory.api.models_suggestions`."""

from __future__ import annotations

from server.memory.api.models_suggestions import (
    MemorySuggestionDecideInput,
    MemorySuggestionDecideOutput,
    MemorySuggestionsInput,
    MemorySuggestionsOutput,
)
from server.memory.app.suggestions_ops import (
    handle_memory_suggestion_decide,
    handle_memory_suggestions,
)
from server.operations.base import Operation, Role

memory_suggestions = Operation(
    name="memory.suggestions",
    maturity="experimental",
    input_model=MemorySuggestionsInput,
    output_model=MemorySuggestionsOutput,
    handler=handle_memory_suggestions,
    idempotent=True,
    required_role=Role.VIEWER,
    audit=False,
)

# Any writer of the namespace decides a suggestion; a kind on another person's user- or
# session-scoped row, and a link accepted by a token narrowed to one user or session,
# answer not_permitted per id.
memory_suggestion_decide = Operation(
    name="memory.suggestion_decide",
    maturity="experimental",
    input_model=MemorySuggestionDecideInput,
    output_model=MemorySuggestionDecideOutput,
    handler=handle_memory_suggestion_decide,
    idempotent=True,
    required_role=Role.WRITER,
    audit=True,
)

OPERATIONS: list[Operation] = [memory_suggestions, memory_suggestion_decide]
