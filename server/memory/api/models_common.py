"""Shared memory-plane primitives used across the split memory.* op modules.

The identity tuple base model + the two module-level constants, in one place
so the per-group modules (memory_crud, memory_search, ...) import them rather
than duplicating.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, Field

from server.core.naming import SENTINEL, named
from server.memory.domain.files import MAX_FILE_CHARS, MAX_FILES
from server.memory.domain.past_time import StartBasis, Verdict

# Open string at the wire so operators can register custom taxonomies via
# tag_registry. Core four (semantic/procedural/preference = searchable+embedded,
# episodic = session-scoped) remain a runtime convention the handlers key off.
MemoryType = str


def version_number(v: int | str) -> int:
    """A row version sent as an integer or its decimal text: a nanosecond version is
    above 2^53, which a JavaScript number rounds."""
    if isinstance(v, str):
        if not (v.isascii() and v.isdigit()):
            raise ValueError("`version` is a version number")
        v = int(v)
    if not 0 <= v < 2**64:
        raise ValueError("`version` is a version number")
    return v


# The repo files a row is about, as memory.set and decision.record take them.
FileRefs = Annotated[
    list[Annotated[str, Field(max_length=MAX_FILE_CHARS)]], Field(max_length=MAX_FILES)
]


def _absent_when_empty(value: Any) -> Any:
    return SENTINEL if value == "" else value


# The user or the session of an op that addresses a row by its identity. An empty one is
# the absent one: a write stores `-` and a read asks for `-`, so every such op addresses
# the row a write with no user made. A model that declares the field again uses the type.
IdentityName = Annotated[str, BeforeValidator(_absent_when_empty)]


class _Identity(BaseModel):
    """The identity tuple every memory op carries.

    `run_id` is the task-scope axis (one agent execution). Defaults to
    `'-'` so single-shot write paths don't need to set it.
    """

    org: str
    namespace: str
    agent: str
    user_id: IdentityName = Field(default=SENTINEL)
    session_id: IdentityName = Field(default=SENTINEL)
    run_id: str = Field(default=SENTINEL)


class ChecksHeld(BaseModel):
    """An entry a batch write left out because a required regression suite holds its
    text: what the 409 `CHECKS_REQUIRED` of a point write lists for the key."""

    memory_key: str
    # The required suite that covers the key, and its current revision.
    suite: str
    revision: int
    # The state of the entry's text under that revision; '' for a token narrowed below
    # the namespace, which also reads no counts (null).
    state: str = ""
    # The deciding result set's cases by outcome.
    passed: int | None = None
    failed: int | None = None
    unavailable: int | None = None
    # The hash to record results under with knowledge.suites.submit_results; the same
    # entry is then written.
    content_sha256: str = ""


def run_next_hint(run_id: str | None) -> str:
    """The `next` nudge attached to recall responses made under a run_id.

    Empty when there is no run (the common, un-instrumented call pays no
    tokens). Names the exact op and field so the agent can act without
    reading a description: the `used` signal only exists if it is reported.
    """
    rid = named((run_id or "").strip())
    if rid is None:
        return ""
    return (
        f"run_id={rid}: when you rely on a result, keep its memory_key and pass "
        "it in run.complete(memories_used=[...]) so loom learns which memories "
        "were used, not only returned."
    )


class MemorySetPeer(BaseModel):
    """A row the conflict check compared the write against.

    Enough to act on without a second read: the key is the handle for
    `memory.update`, the excerpt says what the store holds, `valid_at` says
    when it held, `similarity` is the cosine the verdict was reached on.
    """

    memory_id: str = ""
    memory_key: str = ""
    excerpt: str = ""
    valid_at: datetime | None = None
    similarity: float = 0.0


# Chars of a peer's value that ride the write response. Long enough to tell
# "Tuesday" from "Thursday", short enough that five peers stay under a
# kilobyte.
SET_PEER_EXCERPT_CHARS = 200
SET_PEERS_MAX = 5


def set_peer_excerpt(value: str, limit: int = SET_PEER_EXCERPT_CHARS) -> str:
    """The stored value as one line, clipped. A JSON string loses its quotes
    so the agent reads the fact, not its encoding."""
    text = (value or "").strip()
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        text = text[1:-1]
    text = " ".join(text.split())
    if len(text) > limit:
        return text[: limit - 1].rstrip() + "…"
    return text


def set_next_hint(
    verdict: str,
    peers: list[MemorySetPeer],
    *,
    repeated_merge: bool = False,
    relations_unlinked: bool = False,
) -> str:
    """The `next` nudge on a write response: the same shape as
    `run_next_hint` — the exact op and field the agent should reach for, or
    nothing. Empty on the common clear write so it costs no tokens.

    `conflict` names the peer the store now disagrees with and the update verb
    keyed by that peer's key; a third copy of the fact would not settle it.
    A `merge` the store has seen before (the row was already reinforced) names
    `memory.set` with `pinned=true`: the fact keeps arriving, so the agent may want
    later writes not to replace it. A merge into another writer's row says the write's `relations`
    were not linked (`relations_unlinked`). A first merge, a duplicate, a clear write:
    empty.
    """
    if verdict == "conflict" and peers:
        p = peers[0]
        return (
            f"verdict=conflict: this write disagrees with {p.memory_key!r} "
            f"(similarity {p.similarity:.2f}). If the fact changed, revise that row: "
            f"memory.update(memory_key={p.memory_key!r}, value=...). "
            "Writing a third copy will not settle it."
        )
    if verdict == "rejected" and peers:
        p = peers[0]
        return (
            f"verdict=rejected: {p.memory_key!r} is pinned and close to this value. "
            f"Revise it explicitly with memory.update(memory_key={p.memory_key!r}, value=...) "
            "or unpin it first; a plain memory.set will answer 409."
        )
    if verdict != "merge":
        return ""
    hints = []
    if relations_unlinked:
        hints.append("relations not linked: this merged into a row that is not yours.")
    if repeated_merge and peers:
        p = peers[0]
        hints.append(
            f"loom already holds this fact as {p.memory_key!r} and has now "
            "heard it more than once; nothing was written. If later writes should not "
            f"replace it, memory.set(memory_key={p.memory_key!r}, value=..., pinned=true) "
            "keeps it."
        )
    return "verdict=merge: " + " ".join(hints) if hints else ""


def proposal_next_hint(namespace: str) -> str:
    """The `next` of a write stored as a proposal: who decides the row, and which reads
    return it until then."""
    return (
        f"status=proposed: an admin of namespace {namespace!r} accepts or rejects this row "
        "(memory.proposal_decide); until then memory.search returns it only with "
        "include_proposed, and memory.get by key returns it."
    )


# What a time field on a point read means, as the tool listing shows it.
KNOWN_AS_OF_HELP = "Record time: answer as a read at that instant would have."
AS_OF_HELP = "World time: answer what held on that date."


class PastTimeItem(BaseModel):
    """What an answer for a past record time or a world time says about the version it
    serves. Every field is absent from an answer to a request with no time field."""

    # What the key answers at the instants asked: `value` (the version's fields are
    # served), `redacted` (a version was held and its content has been removed),
    # `no_recorded_assertion` (nothing was held), `not_retained` (history of that time
    # is no longer kept), `withdrawn` (the version held was not in force; `status` says
    # why), `ended` (the content had ended by then) or `pending` (writes at that time may
    # still arrive).
    verdict: Verdict | None = None
    # When the version served was committed.
    recorded_at: datetime | None = None
    # When the version's content starts to hold; null when it held from an unknown time
    # until its `valid_to` (no stated start, and its anchor and first write not before
    # that end).
    valid_from: datetime | None = None
    # Where `valid_from` came from: `stated` by the writer, the time the text is
    # `anchor`ed to, or the key's `first_write`; with a null `valid_from`, where it would
    # have come from.
    valid_basis: StartBasis | None = None
    # What happened to the key after the version served: `current` (its content and
    # status are still the key's), `changed`, or `deleted`.
    since: Literal["current", "changed", "deleted"] | None = None
    # When the next version of the key was committed; None when there is none.
    superseded_at: datetime | None = None
    # False when the time the version's status took effect is not recorded.
    status_dated: bool | None = None
    # When the version's content was removed; set with `verdict: "redacted"`.
    redacted_at: datetime | None = None
    # Why the version's content was removed; set with `verdict: "redacted"`.
    redaction_reason: str | None = None
    # `refused` when the version's text matches a deletion and is not served.
    withheld: Literal["refused"] | None = None


PAST_TIME_ITEM_FIELDS: tuple[str, ...] = tuple(PastTimeItem.model_fields)


# A memory's scope fields (`fact_scope`) and the value each is left off the wire at: an
# unscoped row's payload is unchanged.
_SCOPE_WIRE_DEFAULTS: dict[str, object] = {
    "fact_scope": "everywhere",
    "fact_branch": "",
    "fact_scope_label": "",
    "fact_scope_ended": False,
}


def without_unscoped_fields(data: dict[str, Any]) -> dict[str, Any]:
    """`data` without the scope fields that hold their defaults."""
    for name, default in _SCOPE_WIRE_DEFAULTS.items():
        if data.get(name, default) == default:
            data.pop(name, None)
    return data


def without_past_time_fields(data: dict[str, Any], *extra: str) -> dict[str, Any]:
    """`data` without the fields only an answer for another time carries (and `extra`):
    the wire shape of a read with no time field is the one it had before them."""
    for name in (*PAST_TIME_ITEM_FIELDS, *extra):
        data.pop(name, None)
    return data
