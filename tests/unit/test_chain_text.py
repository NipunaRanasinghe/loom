"""The sentences `memory.chain` serves: one per edge with each end's kind and status, and
one per pending suggestion, marked as not accepted."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from server.memory.domain import chain_text
from server.memory.domain.chain_text import NodeFacts, SuggestionFacts
from server.memory.domain.edge_relations import CANONICAL_RELATIONS
from server.memory.domain.record_kinds import SetAsideFacts, State
from server.memory.domain.upstream import Edge

_DAY = datetime(2026, 12, 14, 9, 30, tzinfo=UTC)
_EXPERIMENT = State("experiment", "done")
_REFUTED = State("hypothesis", "refuted", "exp:latency-run", "2026-12-14")


def _edge(relation: str = "refutes", *, author: str = "alice") -> Edge:
    # Declared on the 14th and written on the 15th: the sentence gives the declared day.
    return Edge(
        from_key="exp:latency-run",
        to_key="hyp:ledger-latency",
        relation=relation,
        written_at=datetime(2026, 12, 15, tzinfo=UTC),
        author=author,
        declared=_DAY,
    )


def _node(key: str, state: State | None, excerpt: str = "", memory_type: str = "") -> NodeFacts:
    return NodeFacts(key, memory_type or (state.kind if state else "semantic"), state, excerpt)


def test_the_why_sentence_is_the_prds_with_the_to_nodes_state() -> None:
    said = chain_text.sentence(
        _edge(),
        _node("exp:latency-run", _EXPERIMENT, "p99 rose to 80 ms with FINAL"),
        _node("hyp:ledger-latency", _REFUTED, "The ledger read is slow"),
    )
    assert said == (
        "exp:latency-run (experiment, done) refutes hyp:ledger-latency (hypothesis, refuted): "
        '"p99 rose to 80 ms with FINAL" (14 Dec, alice).'
    )


@pytest.mark.parametrize(
    ("relation", "words"),
    [
        ("depends_on", "rests on"),
        ("derived_from", "comes from"),
        ("supports", "supports"),
        ("refutes", "refutes"),
        ("tests", "tests"),
        ("supersedes", "replaces"),
        ("validates", "confirms"),
        ("caused", "led to"),
        ("influenced", "influenced"),
        ("refines", "refines"),
        ("implements", "implements"),
        ("fixes", "fixes"),
        ("blocks", "blocks"),
        ("precedes", "comes before"),
        ("contradicts", "contradicts"),
        ("related_to", "is related to"),
        ("rolled_back", "rolled back"),
    ],
)
def test_each_relation_reads_as_its_words(relation: str, words: str) -> None:
    assert chain_text.relation_words(relation) == words
    said = chain_text.sentence(
        _edge(relation, author=""), _node("a", None), _node("b", None, memory_type="decision")
    )
    assert said == f"a (semantic) {words} b (decision) (14 Dec)."


def test_every_canonical_relation_has_its_words() -> None:
    assert set(chain_text.RELATION_WORDS) == set(CANONICAL_RELATIONS)


def test_a_high_row_has_no_excerpt() -> None:
    # A high row reaches the sentence with no excerpt (`chain._excerpt`), and the quote
    # leaves with its `: `.
    said = chain_text.sentence(
        _edge(), _node("exp:latency-run", _EXPERIMENT, ""), _node("hyp:ledger-latency", _REFUTED)
    )
    assert said == (
        "exp:latency-run (experiment, done) refutes hyp:ledger-latency (hypothesis, refuted) "
        "(14 Dec, alice)."
    )


def test_a_long_excerpt_is_cut_at_a_space() -> None:
    text = "word " * 30
    said = chain_text.sentence(_edge(), _node("a", None, text), _node("b", None))
    quote = said.split('"')[1]
    assert quote.endswith("…") and len(quote) <= chain_text.QUOTE_CHARS + 1
    assert quote == ("word " * 16).strip() + "…"


def test_a_set_aside_node_names_its_reason() -> None:
    premise = State(
        "decision",
        "decided",
        set_aside=SetAsideFacts("premise", "hyp:ledger-latency", "2026-12-15"),
    )
    other = State(
        "requirement",
        "",
        set_aside=SetAsideFacts("other", "the customer dropped the export", "2026-12-15"),
    )
    assert chain_text.status_words(premise, "decision") == (
        'decision, decided, set aside: a premise changed, "hyp:ledger-latency", 15 Dec'
    )
    said = chain_text.sentence(
        _edge("depends_on", author=""),
        _node("req:export", other),
        _node("dec:ledger", premise),
    )
    assert said == (
        'req:export (requirement, set aside: "the customer dropped the export", 15 Dec) '
        "rests on dec:ledger (decision, decided, set aside: a premise changed, "
        '"hyp:ledger-latency", 15 Dec) (14 Dec).'
    )


def test_a_requirement_prints_no_status_and_a_row_of_no_kind_its_type() -> None:
    assert chain_text.status_words(State("requirement", ""), "requirement") == "requirement"
    assert chain_text.status_words(None, "episodic") == "episodic"


def test_a_kind_suggestion_reads_as_a_sentence() -> None:
    kind = SuggestionFacts("kind", "exp:load-test", "", "", "experiment", "done", "alice")
    assert chain_text.suggestion_sentence(kind) == (
        "exp:load-test is an experiment (done) (suggested, said by alice)"
    )
    bare = SuggestionFacts("kind", "req:x", "", "", "requirement", "", "the assistant")
    assert chain_text.suggestion_sentence(bare) == (
        "req:x is a requirement (suggested, said by the assistant)"
    )
    link = SuggestionFacts("link", "hyp:x", "dec:y", "depends_on", "", "", "the assistant")
    assert chain_text.suggestion_sentence(link) == (
        "hyp:x rests on dec:y (suggested, said by the assistant)"
    )
