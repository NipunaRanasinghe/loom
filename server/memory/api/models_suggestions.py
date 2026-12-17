"""Link and kind suggestions: a model's proposal that a row a coding session wrote is a
requirement, hypothesis, experiment or decision, or that it links to another row, held
apart from the edges until a writer accepts or rejects it.

`memory.suggestions` lists the pending ones in the caller's read scope, newest first. A
suggestion is listed only while the caller can read both its ends at the text it was made
from; any other is counted in `hidden`, never named. `memory.suggestion_decide` accepts
them, writing the kind or the edge as the caller, or rejects them, so the pair is not
suggested again.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from server.core.naming import SENTINEL
from server.memory.api.models_common import IdentityName
from server.memory.domain.link_suggestions import (
    DECIDE_IDS,
    NOTE_CHARS,
    WIRE_ID_HEX,
    Direction,
    SuggestionSaidBy,
    SuggestionType,
)


class MemorySuggestionsInput(BaseModel):
    """Pending link and kind suggestions in the caller's read scope, newest first.

    Those naming a row the caller cannot read are counted, never listed."""

    org: str
    namespace: str
    # Only suggestions from captures of the caller's own sessions (the person behind the
    # credential is among the suggestion's owners); default false lists every suggestion.
    mine: bool = False
    # Only suggestions made or refreshed after this instant (UTC); None (the default) sets
    # no bound.
    since: datetime | None = None
    # Only suggestions naming one of these keys at either end; empty (the default) filters
    # no key.
    memory_keys: list[Annotated[str, Field(min_length=1, max_length=512)]] = Field(
        default_factory=list, max_length=100
    )
    # Only suggestions from captures on this workstream (the value of their `work:` tag);
    # "" (the default) lists every workstream.
    workstream: str = Field(default="", max_length=200)
    # Answer `total` alone, with no suggestion read; default false.
    count_only: bool = False
    # At most this many suggestions returned; default 20.
    limit: int = Field(default=20, ge=1, le=100)
    # The `next_cursor` of the answer before, sent with the same filters, to read the page
    # after it; "" (the default) reads the first page.
    cursor: str = Field(default="", max_length=512)


class Suggestion(BaseModel):
    # The id `memory.suggestion_decide` takes.
    id: str
    # The hash of the suggestion as stored, the reason and quote this answer may leave out
    # included; an accept sends it back as the id's `approved_sha256`.
    content_sha256: str
    # `kind`: the row may be of `suggested_kind`; `link`: the row links to `target_key`.
    type: SuggestionType
    # The row the suggestion is listed under: a row a coding session wrote.
    memory_key: str
    # The start of that row's text; "" for a high-sensitivity row.
    memory_excerpt: str = ""
    # On a kind suggestion, the kind the row may be; "" on a link.
    suggested_kind: str = ""
    # On a kind suggestion, that kind's status; "" on a link and for a kind with none.
    suggested_status: str = ""
    # On a link, its relation; "" on a kind.
    relation: str = ""
    # On a link, `out` when it runs from `memory_key` and `in` when it runs into it; None
    # on a kind.
    direction: Direction | None = None
    # On a link, the row at its other end; "" on a kind.
    target_key: str = ""
    # The start of that row's text; "" on a kind and for a high-sensitivity row.
    target_excerpt: str = ""
    # On a link, the other end's kind; "" when it is of no kind.
    target_kind: str = ""
    # On a link, the other end's status; "" when it is of no kind.
    target_status: str = ""
    # On a link, why the other end was set aside; "" when it is not set aside.
    target_set_aside: str = ""
    # Why the model suggested it, in one sentence; "" when either end is a
    # high-sensitivity row.
    reason: str
    # On a link, the words of a new row that state it; "" on a kind and when either end is
    # a high-sensitivity row.
    quote: str = ""
    # Who said the rows the suggestion rests on: `user`, `assistant` or `mixed`.
    said_by: SuggestionSaidBy
    # The person who said them: the caller when the caller's session captured them, else the
    # first capture's writer; "" when `said_by` is `assistant`.
    said_by_person: str = ""
    # True when the caller said them in their own session.
    said_by_you: bool = False
    # The workstream the capture was on; "" for none.
    workstream: str = ""
    # True while `memory_key` is a session memory that waits for its review.
    held: bool = False
    # The ids of the kind suggestions an accept of this link needs in the same call: its
    # ends do not hold the kinds its relation joins yet.
    needs_kind: list[str] = Field(default_factory=list)
    # When it was made or last refreshed (UTC).
    suggested_at: datetime
    # When it expires if nobody decides it (UTC).
    expires_at: datetime


class MemorySuggestionsOutput(BaseModel):
    # The page, newest first.
    suggestions: list[Suggestion] = Field(default_factory=list)
    # The pending suggestions the filters match, whether or not the caller can read their
    # rows, so `since` or `workstream` tells a token narrowed to one user whether other
    # users' captures made such suggestions.
    total: int = 0
    # Send it as `cursor` to read the next page; "" when the list ended.
    next_cursor: str = ""
    # The suggestions this page read past that name a row the caller cannot read, or one
    # whose text changed since the suggestion was made; they are never named.
    hidden: int = 0


class MemorySuggestionDecideInput(BaseModel):
    """Accept or reject link and kind suggestions by id.

    An accept writes each kind and link as the caller; a reject records the refusal, so the
    pair is not suggested again. Each id is answered on its own."""

    org: str
    namespace: str
    # The suggestion ids `memory.suggestions` listed, each decided once.
    ids: list[Annotated[str, Field(min_length=WIRE_ID_HEX, max_length=WIRE_ID_HEX)]] = Field(
        min_length=1, max_length=DECIDE_IDS
    )
    # `accept` writes each suggestion's kind or link; `reject` refuses it for good.
    decision: Literal["accept", "reject"]
    # The user you act as when the token is not narrowed to one: an accepted kind is set
    # on team rows and on this user's rows; `'-'` (the default) for team rows only.
    user_id: IdentityName = Field(default=SENTINEL)
    # For each id, the `content_sha256` the reviewer read; required to accept, optional
    # to reject, and an id whose suggestion changed since is left as it is.
    approved_sha256: dict[str, str] = Field(
        default_factory=dict, max_length=DECIDE_IDS, fail_fast=True
    )
    # Why, kept with each decided suggestion; "" (the default) for no note.
    note: str = Field(default="", max_length=NOTE_CHARS)


class SuggestionEdge(BaseModel):
    # The row the accepted link runs from.
    from_key: str
    # The row it runs to.
    to_key: str
    # Its relation.
    relation: str


class SuggestionDecided(BaseModel):
    # The id sent.
    id: str
    # True when the decision took: the kind or link is written, or the refusal recorded.
    decided: bool
    # The suggestion's state after the call (`pending`, `accepted`, `rejected`, `dropped`
    # or `stale`); "" when no suggestion the caller can see has the id.
    state: str = ""
    # Why the id was left as it is, "" when decided: `not_found`, `not_pending`,
    # `expired`, `changed` (the hash is not the suggestion's, or missing on an accept),
    # `row_changed` (a row it names changed), `row_held` (a row it names waits for its
    # review), `not_permitted` (a kind on another person's row, or a link accepted by a
    # token narrowed to one user or session, since an edge has no user axis), `needs_kind`
    # (its hypothesis or experiment kind is not accepted yet), `planned_has_outcome` (a
    # planned experiment cannot support or refute) or `write_failed` (retry). A client
    # shows a code it does not know as one to reload for.
    code: str = ""
    # The edge an accepted link names, already there or written by this call.
    edge: SuggestionEdge | None = None
    # The kind an accepted kind suggestion set on its row; "" otherwise.
    recorded_kind: str = ""


class MemorySuggestionDecideOutput(BaseModel):
    # One answer per id, in the order sent.
    results: list[SuggestionDecided]
