"""Gate derivation for the embedder-calibration boot probe.

The read-time trigger gates (rerank_skip / hyde_fallback /
query_rewrite) must derive from the QUESTION→FACT cosine distribution,
not the paraphrase distribution: a retrieval top-hit is an
interrogative query against a declarative stored fact, which cosines
well below statement↔statement paraphrases on every real embedder.
Paraphrase-anchored gates sit above the whole realistic top-hit range
and never skip.
"""

from __future__ import annotations

import asyncio
import json
import math
import random
from collections.abc import Iterator
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.core import pg
from server.core.errors import ValidationError
from server.memory.app import embedder_calibration as ec
from server.memory.domain.conflicts import canonical
from server.memory.store import pg_calibration

# Synthetic probe distributions mirroring the measured shape on a real
# embedder: paraphrase pairs cosine high, question→fact pairs cosine in
# a clearly lower band, distractors near the floor.
SIMILAR = [0.69, 0.71, 0.73, 0.75, 0.77, 0.78, 0.80, 0.82, 0.84, 0.86]
QUESTION_FACT = [0.42, 0.46, 0.50, 0.55, 0.58, 0.60, 0.62, 0.64, 0.66, 0.70]
DISTRACTOR = [0.05, 0.08, 0.10, 0.12, 0.15, 0.18, 0.20, 0.22, 0.24, 0.26]


def _derive() -> ec.CalibrationResult:
    return ec.derive_thresholds(
        SIMILAR, QUESTION_FACT, DISTRACTOR, embedder_model="stub-embedder-1"
    )


# ---- derivation from a synthetic probe result ----


def test_trigger_gates_derive_from_question_fact_distribution() -> None:
    r = _derive()
    assert r.rerank_skip_above == pytest.approx(ec._percentile(QUESTION_FACT, 75))
    assert r.hyde_fallback_threshold == pytest.approx(ec._percentile(QUESTION_FACT, 25))
    assert r.query_rewrite_threshold == pytest.approx(ec._percentile(QUESTION_FACT, 10))


def test_question_fact_gates_sit_between_distractor_ceiling_and_paraphrase_floor() -> None:
    r = _derive()
    paraphrase_floor = ec._percentile(SIMILAR, 10)
    for gate in (
        r.query_rewrite_threshold,
        r.hyde_fallback_threshold,
        r.rerank_skip_above,
    ):
        assert r.noise_floor < gate < paraphrase_floor


def test_gate_ladder_is_monotone() -> None:
    r = _derive()
    assert (
        r.noise_floor
        <= r.abstain_threshold
        <= r.query_rewrite_threshold
        <= r.hyde_fallback_threshold
        <= r.rerank_skip_above
        <= r.conflict_threshold
        <= r.duplicate_threshold
    )


def test_filter_and_write_gates_keep_their_anchors() -> None:
    # noise_floor/abstain stay distractor-anchored; conflict/duplicate
    # stay paraphrase-anchored (a racing write IS the statement-vs-
    # statement shape).
    r = _derive()
    assert r.noise_floor == pytest.approx(ec._percentile(DISTRACTOR, 90) + 0.02)
    assert r.abstain_threshold == pytest.approx(r.noise_floor + 0.05)
    assert r.conflict_threshold == pytest.approx(ec._percentile(SIMILAR, 50))
    assert r.duplicate_threshold == pytest.approx(ec._percentile(SIMILAR, 75))


def test_result_exposes_both_distributions() -> None:
    r = _derive()
    assert r.similar_pairs_n == len(SIMILAR)
    assert r.question_fact_pairs_n == len(QUESTION_FACT)
    assert r.distractor_pairs_n == len(DISTRACTOR)
    assert 0.0 < r.question_fact_p50 < r.similar_p50
    assert r.question_fact_p10 <= r.question_fact_p25 <= r.question_fact_p50 <= r.question_fact_p75


def test_degenerate_question_fact_distribution_clamps_to_noise_floor() -> None:
    # A question→fact distribution that collapses into the distractor
    # range (weak embedder) must not produce trigger gates below the
    # drop floor — a sub-floor trigger can never fire.
    qf_low = [0.08, 0.10, 0.12, 0.15, 0.18]
    r = ec.derive_thresholds(SIMILAR, qf_low, DISTRACTOR, embedder_model="stub-embedder-1")
    assert r.query_rewrite_threshold >= r.noise_floor
    assert r.query_rewrite_threshold <= r.hyde_fallback_threshold <= r.rerank_skip_above


def test_question_fact_corpus_shape() -> None:
    # Interrogative query on the left, declarative fact on the right.
    assert len(ec.QUESTION_FACT_PAIRS) >= 20
    for question, fact in ec.QUESTION_FACT_PAIRS:
        assert question.strip().endswith("?")
        assert not fact.strip().endswith("?")


# ---- the instructions plan's close cut ----

RULE_PARAPHRASE = [0.55, 0.60, 0.65, 0.70, 0.72, 0.74, 0.76, 0.80, 0.84, 0.88]
RESTATEMENT_FIXTURE = Path(__file__).parent / "fixtures" / "instruction_restatement_pairs.json"


def test_close_cut_is_the_rule_paraphrase_p10() -> None:
    low_distractors = [0.10, 0.20, 0.30, 0.40]
    r = ec.derive_thresholds(
        SIMILAR,
        QUESTION_FACT,
        DISTRACTOR,
        embedder_model="stub-embedder-1",
        rule_paraphrase_cosines=RULE_PARAPHRASE,
        rule_distractor_cosines=low_distractors,
    )
    assert r.rule_paraphrase_p10 == pytest.approx(ec._percentile(RULE_PARAPHRASE, 10))
    assert r.rule_distractor_p90 == pytest.approx(ec._percentile(low_distractors, 90))
    assert r.instruction_close_threshold == pytest.approx(r.rule_paraphrase_p10)


def test_close_cut_is_floored_above_the_rule_distractors() -> None:
    # An embedder that scores any two rules high must not list every rule close.
    high_distractors = [0.50, 0.55, 0.60, 0.65]
    r = ec.derive_thresholds(
        SIMILAR,
        QUESTION_FACT,
        DISTRACTOR,
        embedder_model="stub-embedder-1",
        rule_paraphrase_cosines=RULE_PARAPHRASE,
        rule_distractor_cosines=high_distractors,
    )
    assert r.instruction_close_threshold == pytest.approx(
        ec._percentile(high_distractors, 90) + 0.02
    )
    assert r.instruction_close_threshold > r.rule_paraphrase_p10


def test_close_cut_is_zero_without_rule_pairs() -> None:
    r = _derive()
    assert (r.rule_paraphrase_p10, r.rule_distractor_p90, r.instruction_close_threshold) == (
        0.0,
        0.0,
        0.0,
    )


def test_a_calibration_without_the_rule_fields_constructs_and_hashes() -> None:
    # A shared row an older build published holds none of the three fields.
    payload = {
        k: v
        for k, v in asdict(_derive()).items()
        if k not in {"rule_paraphrase_p10", "rule_distractor_p90", "instruction_close_threshold"}
    }
    c = ec.calibration_from_payload(json.dumps(payload))
    assert c is not None and c.instruction_close_threshold == 0.0
    assert len(ec.calibration_hash(c)) == 16


def test_rule_corpora_shape() -> None:
    assert len(ec.RULE_PARAPHRASE_PAIRS) >= 30
    assert len(ec.RULE_DISTRACTOR_PAIRS) >= 20
    for a, b in ec.RULE_PARAPHRASE_PAIRS + ec.RULE_DISTRACTOR_PAIRS:
        assert canonical(a) != canonical(b)


def test_rule_corpora_stay_apart_from_the_restatement_fixture() -> None:
    # The fixture is the independent gate of the close cut: a calibration pair that is
    # also a gate pair would grade the cut on what it was derived from.
    rows = json.loads(RESTATEMENT_FIXTURE.read_text())
    gate_texts = {text for row in rows for text in (row["memory"], row["line"])}
    gate_canonical = {canonical(text) for text in gate_texts}
    for pair in ec.RULE_PARAPHRASE_PAIRS + ec.RULE_DISTRACTOR_PAIRS:
        for text in pair:
            assert text not in gate_texts, text
            assert canonical(text) not in gate_canonical, text


# ---- probe plumbing (stub embedders; no network) ----


def _unit_vec(c: float) -> list[float]:
    # Unit vector at cosine `c` from the base axis [1, 0, 0].
    return [c, math.sqrt(max(0.0, 1.0 - c * c)), 0.0]


class _TableEmbedder:
    model_name = "stub-embedder-1"
    dim = 3

    def __init__(self, table: dict[str, list[float]]) -> None:
        self._table = table

    async def embed(self, text: str) -> list[float]:
        return self._table[text]

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return [await self.embed(text) for text in texts]


class _HashEmbedder:
    model_name = "stub-embedder-1"
    dim = 8

    async def embed(self, text: str) -> list[float]:
        rnd = random.Random(text)
        v = [rnd.uniform(-1.0, 1.0) for _ in range(self.dim)]
        norm = math.sqrt(sum(x * x for x in v))
        return [x / norm for x in v]

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return [await self.embed(text) for text in texts]


class _FakeNamedEmbedder:
    model_name = "fake-ngram-1024"
    dim = 1024

    async def embed(self, text: str) -> list[float]:  # pragma: no cover
        raise AssertionError("fake embedder must be skipped before any embed call")


async def test_probe_matches_document_pairs_and_query_document_pairs(monkeypatch) -> None:
    queries = []
    documents = []
    table = {
        "statement one": [1.0, 0.0],
        "statement two": [1.0, 0.0],
        "answer": [0.6, 0.8],
        "distractor": [0.0, 1.0],
        "rule": [1.0, 0.0],
        "reworded rule": [0.8, 0.6],
        "other rule": [0.0, 1.0],
    }
    monkeypatch.setattr(ec, "RULE_PARAPHRASE_PAIRS", [("rule", "reworded rule")])
    monkeypatch.setattr(ec, "RULE_DISTRACTOR_PAIRS", [("rule", "other rule")])

    class Asymmetric:
        model_name = "asymmetric-test"
        dim = 2

        async def embed(self, text):
            queries.append(text)
            return [1.0, 0.0]

        async def embed_many(self, texts):
            documents.extend(texts)
            return [table[text] for text in texts]

    monkeypatch.setattr("server.embedding.embedder.get_embedder", Asymmetric)
    result = await ec.calibrate_embedder(
        paraphrase_pairs=[("statement one", "statement two")],
        question_fact_pairs=[("question", "answer")],
        distractor_pairs=[("unrelated query", "distractor")],
    )
    assert result is not None
    assert result.similar_p50 == pytest.approx(1.0)
    assert result.question_fact_p50 == pytest.approx(0.6)
    assert result.distractor_p90 == pytest.approx(0.0)
    # Both rule corpora are embedded as documents, as the instructions plan embeds them.
    assert result.rule_paraphrase_p10 == pytest.approx(0.8)
    assert result.rule_distractor_p90 == pytest.approx(0.0)
    assert result.instruction_close_threshold == pytest.approx(0.8)
    assert queries == ["question", "unrelated query"]
    assert documents == [
        "statement one",
        "statement two",
        "answer",
        "distractor",
        "rule",
        "reworded rule",
        "rule",
        "other rule",
    ]


async def test_code_calibrate_persists_query_document_positive_gates(monkeypatch, tmp_path):
    from server.code.api.models_ingest import CodeCalibrateInput
    from server.code.app import admin
    from server.code.domain.index.state import CALIBRATION_SOURCE_KEY

    positives = [0.50, 0.55, 0.60, 0.65, 0.70]
    distractors = [0.05, 0.10, 0.15, 0.20, 0.25]
    probes = [
        {"query": f"query{i}", "positive": f"code{i}", "distractor": f"other{i}"}
        for i in range(len(positives))
    ]
    corpus = tmp_path / "probes.jsonl"
    corpus.write_text("\n".join(json.dumps(probe) for probe in probes))
    documents = {
        **{f"query{i}": [0.0, 1.0, 0.0] for i in range(len(positives))},
        **{f"code{i}": _unit_vec(cosine) for i, cosine in enumerate(positives)},
        **{f"other{i}": _unit_vec(cosine) for i, cosine in enumerate(distractors)},
        "rule": [1.0, 0.0, 0.0],
        "reworded rule": _unit_vec(0.7),
        "other rule": _unit_vec(0.2),
    }
    # A namespace's probe keeps the module rule corpora: its operator corpus has none.
    monkeypatch.setattr(ec, "RULE_PARAPHRASE_PAIRS", [("rule", "reworded rule")])
    monkeypatch.setattr(ec, "RULE_DISTRACTOR_PAIRS", [("rule", "other rule")])

    class Asymmetric:
        model_name = "asymmetric-code-test"

        async def embed(self, text):
            return [1.0, 0.0, 0.0]

        async def embed_many(self, texts):
            return [documents[text] for text in texts]

    insert = AsyncMock()
    monkeypatch.setattr("server.core.ch.get_client", lambda: SimpleNamespace(insert=insert))
    monkeypatch.setattr("server.embedding.embedder.get_embedder", Asymmetric)
    monkeypatch.setattr(admin, "_PROBES_PATH", corpus)

    stored: dict[str, str] = {}

    class NoDocumentedUnits:
        async def calibration_units(self, *args, **kwargs):
            return []

        async def get_state(self, *args, **kwargs):
            return ""  # no chunk stamp yet

        async def set_state(self, org, ns, key, value):
            stored[key] = value

    # a namespace with no documented functions is calibrated on the fixed corpus
    monkeypatch.setattr(admin, "CodeRepo", NoDocumentedUnits)
    monkeypatch.setattr(admin, "require_code_intel", lambda: None)
    monkeypatch.setattr(admin, "resolve_code_identity", lambda *args: ("org", "team"))
    result = await admin.handle_code_calibrate(CodeCalibrateInput())
    # no chunk stamp yet: the worker tries the fixed-corpus row again once one lands
    assert stored == {CALIBRATION_SOURCE_KEY: "unstamped"}
    insert.assert_awaited_once()
    table, rows = insert.call_args.args
    assert table == "loom.namespace_calibration_result"
    row = rows[0]
    assert (row["org"], row["namespace"]) == ("org", "team")
    assert row["conflict_threshold"] == pytest.approx(0.60)
    assert row["duplicate_threshold"] == pytest.approx(0.65)
    assert row["similar_p50"] == pytest.approx(0.60)
    assert row["similar_p75"] == pytest.approx(0.65)
    assert row["noise_floor"] == pytest.approx(0.25)
    assert row["abstain_threshold"] == pytest.approx(0.30)
    assert row["rule_paraphrase_p10"] == pytest.approx(0.7)
    assert row["rule_distractor_p90"] == pytest.approx(0.2)
    assert row["instruction_close_threshold"] == pytest.approx(0.7)
    assert result.noise_floor == pytest.approx(row["noise_floor"])
    assert result.abstain_threshold == pytest.approx(row["abstain_threshold"])
    # the confident-hit cosine code.search reads its confidence against
    assert result.rerank_skip_above == pytest.approx(row["rerank_skip_above"])
    assert result.rerank_skip_above == pytest.approx(0.65)
    assert (result.positives, result.distractors) == (5, 5)


async def test_probe_end_to_end_with_stub_embedder(monkeypatch) -> None:
    para_cosines = [0.72, 0.76, 0.80, 0.84, 0.88]
    qf_cosines = [0.45, 0.52, 0.58, 0.63, 0.68]
    dist_cosines = [0.05, 0.12, 0.20, 0.24]

    table: dict[str, list[float]] = {"q": [1.0, 0.0, 0.0]}
    para, qf, dist = [], [], []
    for i, c in enumerate(para_cosines):
        table[f"p{i}"] = _unit_vec(c)
        para.append(("q", f"p{i}"))
    for i, c in enumerate(qf_cosines):
        table[f"f{i}"] = _unit_vec(c)
        qf.append(("q", f"f{i}"))
    for i, c in enumerate(dist_cosines):
        table[f"d{i}"] = _unit_vec(c)
        dist.append(("q", f"d{i}"))

    monkeypatch.setattr(ec, "RULE_PARAPHRASE_PAIRS", [("q", "p0")])
    monkeypatch.setattr(ec, "RULE_DISTRACTOR_PAIRS", [("q", "d0")])
    monkeypatch.setattr("server.embedding.embedder.get_embedder", lambda: _TableEmbedder(table))
    r = await ec.calibrate_embedder(
        paraphrase_pairs=para, distractor_pairs=dist, question_fact_pairs=qf
    )
    assert r is not None
    assert r.embedder_model == "stub-embedder-1"
    assert not r.is_fake
    assert r.rerank_skip_above == pytest.approx(ec._percentile(qf_cosines, 75), abs=1e-6)
    assert r.hyde_fallback_threshold == pytest.approx(ec._percentile(qf_cosines, 25), abs=1e-6)
    assert r.noise_floor < r.query_rewrite_threshold <= r.rerank_skip_above < r.similar_p10


async def test_per_ns_probe_defaults_to_module_question_fact_corpus(monkeypatch) -> None:
    # The per-NS corpus table carries only similar/distractor pair
    # types; the probe must fall back to the module question→fact
    # corpus rather than reverting gates to paraphrase anchors.
    monkeypatch.setattr("server.embedding.embedder.get_embedder", _HashEmbedder)
    r = await ec.calibrate_embedder(
        paraphrase_pairs=[("a", "b"), ("c", "d"), ("e", "f")],
        distractor_pairs=[("g", "h"), ("i", "j")],
    )
    assert r is not None
    assert r.question_fact_pairs_n == len(ec.QUESTION_FACT_PAIRS)
    assert r.instruction_close_threshold > 0  # and the module rule corpora


class _Counting(_HashEmbedder):
    """Counts every embedding and the most in flight; `fail` raises on that text."""

    def __init__(self, fail: str = "") -> None:
        self.fail, self.calls, self.now, self.peak = fail, 0, 0, 0

    async def embed(self, text: str) -> list[float]:
        self.calls += 1
        self.now += 1
        self.peak = max(self.peak, self.now)
        try:
            await asyncio.sleep(0)
            if text == self.fail:
                raise RuntimeError("provider refused")
            return await super().embed(text)
        finally:
            self.now -= 1


async def test_probe_embeds_each_pair_once_with_its_calls_bounded(monkeypatch) -> None:
    # Each pair sends two calls; 200 pairs gathered at once would hold 400 open.
    embedder = _Counting()
    monkeypatch.setattr("server.embedding.embedder.get_embedder", lambda: embedder)
    positives = [(f"q{i}", f"d{i}") for i in range(200)]
    r = await ec.calibrate_embedder(
        paraphrase_pairs=positives,
        distractor_pairs=[(f"q{i}", f"x{i}") for i in range(200)],
        question_fact_pairs=positives,
        paraphrase_pair_purpose="query_document",
    )
    assert r is not None
    assert embedder.peak == 16
    # two calls a pair; the positives, passed as both positive corpora, are embedded once,
    # and the built-in rule corpora add their own pairs
    rule_pairs = len(ec.RULE_PARAPHRASE_PAIRS) + len(ec.RULE_DISTRACTOR_PAIRS)
    assert embedder.calls == 800 + 2 * rule_pairs


async def test_a_failed_pair_stops_the_rest_of_its_phase(monkeypatch) -> None:
    embedder = _Counting(fail="q0")
    monkeypatch.setattr("server.embedding.embedder.get_embedder", lambda: embedder)
    pairs = [(f"q{i}", f"d{i}") for i in range(200)]
    assert await ec.calibrate_embedder(pairs, pairs, pairs) is None
    for _ in range(1000):  # a pair still running would start its call here
        await asyncio.sleep(0)
    # the 8 pairs in flight when the first one failed, and the one pair that took the
    # slot it freed once its partner call was joined
    assert embedder.calls <= 18


class _PairStub:
    """`fail` raises once the other text's call is in flight; every other call waits
    until it is cancelled. `done` lists the calls that reached their cleanup."""

    model_name = "pair-stub"

    def __init__(self, fail: str, other: str) -> None:
        self.fail, self.other = fail, other
        self.started = {fail: asyncio.Event(), other: asyncio.Event()}
        self.done: list[str] = []

    async def _call(self, text: str) -> list[float]:
        self.started[text].set()
        try:
            if text == self.fail:
                await self.started[self.other].wait()
                raise RuntimeError("provider refused")
            await asyncio.Event().wait()
            return [1.0, 0.0]
        finally:
            self.done.append(text)

    async def embed(self, text: str) -> list[float]:
        return await self._call(text)

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        return [await self._call(texts[0])]


@pytest.mark.parametrize("fail", ["q0", "d0"], ids=["query-fails", "document-fails"])
async def test_a_failed_call_cancels_and_joins_its_partner_before_calibration_returns(
    monkeypatch, fail: str
) -> None:
    # One call of a pair raises while the other is still on the provider: calibration
    # must not return, and release its connections, before that call is cancelled.
    embedder = _PairStub(fail, "d0" if fail == "q0" else "q0")
    monkeypatch.setattr("server.embedding.embedder.get_embedder", lambda: embedder)
    pairs = [("q0", "d0")]
    result = await ec.calibrate_embedder(
        pairs, pairs, pairs, paraphrase_pair_purpose="query_document"
    )
    assert result is None
    assert sorted(embedder.done) == ["d0", "q0"]


def test_the_answer_cap_moves_the_trigger_gates_with_the_floor() -> None:
    answers = [0.40 + 0.02 * i for i in range(17)]  # p10 0.432, p75 0.64
    r = ec.derive_thresholds(answers, answers, [0.62] * 20, embedder_model="m", cap_at_answers=True)
    assert r.abstain_threshold == pytest.approx(r.question_fact_p10)
    assert r.noise_floor == pytest.approx(r.question_fact_p10 - 0.05)
    assert r.query_rewrite_threshold == pytest.approx(r.question_fact_p10)
    assert r.rerank_skip_above == pytest.approx(r.question_fact_p75)
    # the memory derivation keeps the distractors' floor, and its gates clamp to it
    uncapped = ec.derive_thresholds(answers, answers, [0.62] * 20, embedder_model="m")
    assert uncapped.abstain_threshold == pytest.approx(0.69)
    assert uncapped.rerank_skip_above == pytest.approx(0.65)


def test_the_answer_cap_leaves_distractors_over_most_answers_without_a_scale() -> None:
    answers = [0.40 + 0.01 * i for i in range(17)]  # p75 0.52, under the distractors
    r = ec.derive_thresholds(answers, answers, [0.60] * 20, embedder_model="m", cap_at_answers=True)
    assert r.abstain_threshold == pytest.approx(0.67)
    assert r.rerank_skip_above < r.abstain_threshold


async def test_probe_failure_returns_none(monkeypatch) -> None:
    def _broken() -> None:
        raise RuntimeError("no embedder configured")

    monkeypatch.setattr("server.embedding.embedder.get_embedder", _broken)
    assert await ec.calibrate_embedder() is None


async def test_fake_embedder_returns_none(monkeypatch) -> None:
    monkeypatch.setattr("server.embedding.embedder.get_embedder", _FakeNamedEmbedder)
    assert await ec.calibrate_embedder() is None


async def test_empty_question_fact_corpus_returns_none(monkeypatch) -> None:
    monkeypatch.setattr("server.embedding.embedder.get_embedder", _HashEmbedder)
    r = await ec.calibrate_embedder(
        paraphrase_pairs=[("a", "b")],
        distractor_pairs=[("c", "d")],
        question_fact_pairs=[],
    )
    assert r is None


# ---- scalar fallback when no calibration is installed ----


def test_effective_helpers_fall_back_to_scalars_without_calibration() -> None:
    old = ec.get_calibration()
    try:
        ec.set_calibration(None)
        assert ec.effective_noise_floor(0.22) == 0.22
        assert ec.effective_hyde_fallback_threshold(0.45) == 0.45
        assert ec.effective_abstain_threshold(0.30) == 0.30
    finally:
        ec.set_calibration(old)


def test_effective_helpers_read_calibrated_gates_when_installed() -> None:
    old = ec.get_calibration()
    try:
        r = _derive()
        ec.set_calibration(r)
        assert ec.effective_hyde_fallback_threshold(0.45) == pytest.approx(
            r.hyde_fallback_threshold
        )
    finally:
        ec.set_calibration(old)


# ---- the calibrations under the Postgres authority ----

MODEL = "stub-embedder-1"


class _Postgres:
    """Postgres behind a recording fake: each statement with its arguments; `row` is what a
    read returns."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.row: dict[str, Any] | None = None

    async def execute(self, sql: str, *args: Any) -> str:
        self.statements.append((sql, args))
        return "INSERT 0 1"

    async def fetchrow(self, sql: str, *args: Any) -> Any:
        self.statements.append((sql, args))
        return self.row


class _NoClickHouse:
    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"a Postgres-mode calibration call used ClickHouse ({name})")


@pytest.fixture
def postgres(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Postgres]:
    store = _Postgres()
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "execute", store.execute)
    monkeypatch.setattr(pg, "fetchrow", store.fetchrow)
    monkeypatch.setattr("server.core.ch.get_client", _NoClickHouse)
    monkeypatch.setattr("server.memory.store.calibration._default_client", _NoClickHouse)
    monkeypatch.setattr(ec, "_served_model", lambda: MODEL)
    monkeypatch.setattr(ec.settings, "adaptive_thresholds", True)
    old = ec.get_calibration()
    ec.clear_ns_overrides()
    yield store
    ec.clear_ns_overrides()
    ec.set_calibration(old)


def _gates(c: ec.CalibrationResult | None) -> dict[str, Any]:
    """What a namespace's row stores of `c`."""
    assert c is not None
    return {n: getattr(c, n) for n in (*pg_calibration.THRESHOLDS, "similar_pairs_n")}


def _stored_namespace_row(c: ec.CalibrationResult) -> dict[str, Any]:
    """`c` as loom.namespace_calibration returns it."""
    row = ec.namespace_calibration_row("o", "n", c)
    return {name: row[name] for name in pg_calibration.NAMESPACE}


async def test_under_postgres_a_namespace_calibration_is_one_upsert_by_version(
    postgres: _Postgres,
) -> None:
    c = _derive()
    await ec.persist_namespace_calibration("o", "n", c)
    ((sql, args),) = postgres.statements
    assert sql == pg_calibration.UPSERT_NAMESPACE
    assert sql.endswith("WHERE EXCLUDED.version >= stored.version")
    written = {name: values[0] for name, values in zip(pg_calibration.NAMESPACE, args, strict=True)}
    assert written == {
        **ec.namespace_calibration_row("o", "n", c),
        **{k: written[k] for k in ("calibrated_at", "version")},
    }
    assert written["embedder_model"] == ec.shared_key(MODEL)
    assert written["calibrated_at"].tzinfo is not None and written["version"] > 0


async def test_under_postgres_the_namespace_read_is_one_statement_per_cache_miss(
    postgres: _Postgres,
) -> None:
    c = _derive()
    postgres.row = _stored_namespace_row(c)
    first = await ec.get_namespace_calibration("o", "n")
    assert _gates(first) == _gates(c) and first.distractor_pairs_n == c.distractor_pairs_n
    assert await ec.get_namespace_calibration("o", "n") is first
    assert postgres.statements == [(pg_calibration.READ_NAMESPACE, ("o", "n"))]
    # The worker's read of the stored key reads that column alone.
    assert await ec.get_namespace_calibration_stored_key("o", "n") == ec.shared_key(MODEL)
    assert postgres.statements[-1] == (pg_calibration.READ_NAMESPACE_MODEL, ("o", "n"))
    # A write drops the cache: the next search reads the row again.
    await ec.persist_namespace_calibration("o", "n", c)
    await ec.get_namespace_calibration("o", "n")
    assert [s for s, _ in postgres.statements].count(pg_calibration.READ_NAMESPACE) == 2


async def test_under_postgres_a_namespace_without_a_row_falls_through_and_is_cached(
    postgres: _Postgres,
) -> None:
    assert await ec.get_namespace_calibration("o", "n") is None
    assert await ec.get_namespace_calibration("o", "n") is None
    assert len(postgres.statements) == 1
    # A row of another embedding space reads as missing.
    postgres.row = {**_stored_namespace_row(_derive()), "embedder_model": "other@0"}
    ec.clear_ns_overrides()
    assert await ec.get_namespace_calibration("o", "n") is None


async def test_under_postgres_a_key_postgres_cannot_store_is_read_as_missing_and_refused(
    postgres: _Postgres,
) -> None:
    assert await ec.get_namespace_calibration("o", "n\x00") is None
    assert await ec.get_namespace_calibration_stored_key("o", "\ud800") is None
    assert postgres.statements == []
    with pytest.raises(ValidationError):
        await ec.persist_namespace_calibration("o", "n\x00", _derive())
    assert postgres.statements == []


async def test_under_postgres_publish_upserts_the_shared_row_by_version(
    postgres: _Postgres,
) -> None:
    c = _derive()
    assert await ec.publish_calibration(c)
    ((sql, args),) = postgres.statements
    assert sql == pg_calibration.UPSERT_EMBEDDER
    assert sql.endswith("WHERE EXCLUDED.version >= stored.version")
    written = {name: values[0] for name, values in zip(pg_calibration.EMBEDDER, args, strict=True)}
    assert written["embedder_model"] == ec.shared_key(c.embedder_model)
    assert ec.calibration_from_payload(written["thresholds_json"]) == c
    assert written["calibration_hash"] == ec.calibration_hash(c)
    assert written["calibrated_at"].tzinfo is not None and written["version"] > 0


async def test_under_postgres_the_refresh_reads_the_shared_row_from_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def no_probe(*_a: Any, **_k: Any) -> None:
        raise AssertionError("probed while a shared row exists")

    monkeypatch.setattr(ec, "calibrate_embedder", no_probe)
    shared = ec.derive_thresholds(SIMILAR, QUESTION_FACT, DISTRACTOR, embedder_model=MODEL)
    postgres.row = {"thresholds_json": json.dumps(asdict(shared), sort_keys=True)}
    ec.set_calibration(None)
    await ec.refresh_shared()
    assert ec.get_calibration() == shared and ec.calibration_source() == "shared"
    assert postgres.statements == [(pg_calibration.READ_EMBEDDER, (ec.shared_key(MODEL),))]


async def test_under_postgres_the_first_boot_publishes_its_probe_to_postgres(
    postgres: _Postgres, monkeypatch: pytest.MonkeyPatch
) -> None:
    probed = ec.derive_thresholds(SIMILAR, QUESTION_FACT, DISTRACTOR, embedder_model=MODEL)

    async def probe(*_a: Any, **_k: Any) -> ec.CalibrationResult:
        return probed

    monkeypatch.setattr(ec, "calibrate_embedder", probe)
    assert await ec.adopt_or_probe() == probed
    assert ec.calibration_source() == "shared"
    assert [s for s, _ in postgres.statements] == [
        pg_calibration.READ_EMBEDDER,
        pg_calibration.UPSERT_EMBEDDER,
    ]


async def test_under_clickhouse_only_nothing_reaches_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_postgres(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a ClickHouse-only calibration call used Postgres")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "execute", no_postgres)
    monkeypatch.setattr(pg, "fetchrow", no_postgres)
    monkeypatch.setattr(ec, "_served_model", lambda: MODEL)
    c = _derive()
    sent: list[str] = []

    class _ClickHouse:
        async def insert(self, table: str, rows: list[dict[str, Any]], **_k: Any) -> None:
            sent.append(table)

        async def query_one(self, sql: str, **_k: Any) -> dict[str, Any]:
            sent.append(sql)
            return _stored_namespace_row(c)

    monkeypatch.setattr("server.core.ch.get_client", _ClickHouse)
    monkeypatch.setattr("server.memory.store.calibration._default_client", _ClickHouse)
    ec.clear_ns_overrides()
    try:
        await ec.persist_namespace_calibration("o", "n", c)
        assert _gates(await ec.get_namespace_calibration("o", "n")) == _gates(c)
        assert await ec.publish_calibration(c)
    finally:
        ec.clear_ns_overrides()
    assert sent[0] == "loom.namespace_calibration_result"
    assert "FROM loom.namespace_calibration_result FINAL" in sent[1]
    assert sent[2] == "loom.embedder_calibration"
