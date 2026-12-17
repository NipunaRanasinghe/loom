"""The sentences a chain read serves (`memory.chain`): one per edge, each end with its kind
and status, and one per pending suggestion, marked as not accepted. A client prints them
as they are, so the words live here once. Pure.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Final, NamedTuple

from server.memory.domain import record_kinds, served_label
from server.memory.domain.upstream import Edge

# How an edge's relation reads between its two ends, from_key first.
RELATION_WORDS: Final[Mapping[str, str]] = {
    "depends_on": "rests on",
    "derived_from": "comes from",
    "supports": "supports",
    "refutes": "refutes",
    "tests": "tests",
    "supersedes": "replaces",
    "validates": "confirms",
    "caused": "led to",
    "influenced": "influenced",
    "refines": "refines",
    "implements": "implements",
    "fixes": "fixes",
    "blocks": "blocks",
    "precedes": "comes before",
    "contradicts": "contradicts",
    "related_to": "is related to",
}
# not a setting: the characters of the from node's text an edge's sentence quotes
QUOTE_CHARS: Final = 80


class NodeFacts(NamedTuple):
    """What a sentence names of one end: its key, and its newest readable row's type,
    state (`record_kinds.state_of`) and excerpt ('' for a high row)."""

    key: str
    memory_type: str
    state: record_kinds.State | None
    excerpt: str


class SuggestionFacts(NamedTuple):
    """A pending suggestion as its sentence names it."""

    what: str  # link or kind
    from_key: str
    to_key: str
    relation: str
    kind: str
    status: str
    said_by: str  # a person's name, or "the assistant"


def relation_words(relation: str) -> str:
    """`relation` as words: its `RELATION_WORDS` entry, else the verb with `_` read as a
    space."""
    return RELATION_WORDS.get(relation) or relation.replace("_", " ")


def status_words(state: record_kinds.State | None, memory_type: str) -> str:
    """`kind, status` (the kind alone for a requirement, the type alone for a row of no
    kind), then for a set-aside row its set-aside words: `decision, decided, set aside: a
    premise changed, "hyp:ledger-latency", 15 Dec`."""
    if state is None:
        return memory_type
    words = f"{state.kind}, {state.status}" if state.status else state.kind
    aside = served_label.set_aside_words(state)
    return f"{words}, {aside}" if aside else words


def _quoted(text: str) -> str:
    """`text` on one line, cut at the last space within QUOTE_CHARS (at that length when
    it holds none), ending in `…` when cut."""
    line = " ".join(text.split())
    if len(line) <= QUOTE_CHARS:
        return line
    head = line[: QUOTE_CHARS + 1]
    space = head.rfind(" ")
    return (head[:space] if space > 0 else head[:QUOTE_CHARS]).rstrip() + "…"


def edge_at(edge: Edge) -> datetime:
    """When the edge was declared, else when it was written."""
    return edge.declared or edge.written_at


def sentence(edge: Edge, from_node: NodeFacts, to_node: NodeFacts) -> str:
    """One edge as a sentence: `exp:latency-run (experiment, done) refutes
    hyp:ledger-latency (hypothesis, refuted): "p99 rose to 80 ms with FINAL" (14 Dec,
    alice).` The from node's text is left out with its `: ` when it has none to show, and
    the author when the edge names none."""
    quote = _quoted(from_node.excerpt)
    said = f': "{quote}"' if quote else ""
    when = ", ".join(p for p in (served_label.written_day(edge_at(edge)), edge.author) if p)
    return (
        f"{from_node.key} ({status_words(from_node.state, from_node.memory_type)}) "
        f"{relation_words(edge.relation)} "
        f"{to_node.key} ({status_words(to_node.state, to_node.memory_type)}){said} ({when})."
    )


def suggestion_sentence(s: SuggestionFacts) -> str:
    """A pending suggestion as a sentence: a link `hyp:x rests on dec:y (suggested, said
    by the assistant)`, a kind `exp:load-test is an experiment (done) (suggested, said by
    alice)`."""
    said = f"(suggested, said by {s.said_by})"
    if s.what == "link":
        return f"{s.from_key} {relation_words(s.relation)} {s.to_key} {said}"
    article = "an" if s.kind.startswith(tuple("aeiou")) else "a"
    status = f" ({s.status})" if s.status else ""
    return f"{s.from_key} is {article} {s.kind}{status} {said}"
