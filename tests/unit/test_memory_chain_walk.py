"""`chain.walk` over a fake edge read, the edge read's statement, and how a chain answer
places a suggestion's ends."""

from __future__ import annotations

from collections.abc import Collection, Iterable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.memory.api.models_suggestions import Suggestion
from server.memory.app import chain
from server.memory.app.chain import UPSTREAM_AT_FROM, UPSTREAM_AT_TO, walk
from server.memory.domain.edge_relations import CANONICAL_RELATIONS
from server.memory.domain.record_kinds import KindHead
from server.memory.domain.upstream import Edge, Version
from server.memory.store import operator_edges
from server.memory.store.operator_edges import CHAIN_LEG_ROWS, ChainEdgeRead, chain_edges

_AT = datetime(2026, 12, 14, tzinfo=UTC)


class _Edges:
    """`chain_edges` over a list of (from, to, relation), as the statement reads it: out of
    the keys but `from_skip`, into them but `to_skip`. Records each call."""

    def __init__(self, edges: Iterable[tuple[str, str, str]], *, full: bool = False) -> None:
        self.edges = [Edge(a, b, r, _AT) for a, b, r in edges]
        self.full = full
        self.calls: list[tuple[list[str], frozenset[str], frozenset[str]]] = []

    async def __call__(
        self, keys: Sequence[str], *, from_skip: Collection[str], to_skip: Collection[str]
    ) -> ChainEdgeRead:
        self.calls.append((list(keys), frozenset(from_skip), frozenset(to_skip)))
        out: list[Any] = [
            ("from", e) for e in self.edges if e.from_key in keys and e.relation not in from_skip
        ]
        out += [("to", e) for e in self.edges if e.to_key in keys and e.relation not in to_skip]
        return ChainEdgeRead(out, self.full)


def _shown(hidden: Collection[str] = (), calls: list[list[str]] | None = None) -> Any:
    async def shown(keys: list[str]) -> list[str]:
        if calls is not None:
            calls.append(list(keys))
        return [k for k in keys if k not in hidden]

    return shown


async def _walk(edges: _Edges, seed: str, direction: Any, **kw: Any) -> chain.Walk:
    kw.setdefault("depth", 3)
    kw.setdefault("shown", _shown())
    return await walk(seed, fetch=edges, direction=direction, **kw)


def _reached(w: chain.Walk) -> set[tuple[str, int, str]]:
    return {(h.key, h.hop, h.relation) for h in w.hops}


# hyp rests on dec, which comes from note; exp refutes hyp; hyp supports claim; plan rests
# on hyp.
_GRAPH = [
    ("hyp", "dec", "depends_on"),
    ("dec", "note", "derived_from"),
    ("exp", "hyp", "refutes"),
    ("hyp", "claim", "supports"),
    ("plan", "hyp", "depends_on"),
]


@pytest.mark.asyncio
async def test_why_follows_rests_on_at_to_and_evidence_at_from() -> None:
    w = await _walk(_Edges(_GRAPH), "hyp", "why")
    assert _reached(w) == {
        ("dec", 1, "depends_on"),
        ("exp", 1, "refutes"),
        ("note", 2, "derived_from"),
    }
    assert {h.key: h.via for h in w.hops} == {"dec": "hyp", "exp": "hyp", "note": "dec"}
    assert all(h.direction == "why" for h in w.hops) and not w.cut and not w.hidden


@pytest.mark.asyncio
async def test_impact_is_the_reverse() -> None:
    w = await _walk(_Edges(_GRAPH), "hyp", "impact")
    assert _reached(w) == {("claim", 1, "supports"), ("plan", 1, "depends_on")}
    w = await _walk(_Edges(_GRAPH), "note", "impact")
    assert _reached(w) == {
        ("dec", 1, "derived_from"),
        ("hyp", 2, "depends_on"),
        ("claim", 3, "supports"),
        ("plan", 3, "depends_on"),
    }


@pytest.mark.asyncio
async def test_why_and_impact_pass_swapped_skip_lists() -> None:
    edges = _Edges(_GRAPH)
    await _walk(edges, "hyp", "why", depth=1)
    await _walk(edges, "hyp", "impact", depth=1)
    (_, why_from, why_to), (_, impact_from, impact_to) = edges.calls
    assert (why_from, why_to) == (UPSTREAM_AT_FROM, UPSTREAM_AT_TO)
    assert (impact_from, impact_to) == (UPSTREAM_AT_TO, UPSTREAM_AT_FROM)


@pytest.mark.asyncio
@pytest.mark.parametrize("relation", ["contradicts", "related_to"])
async def test_a_symmetric_relation_is_walked_from_both_ends(relation: str) -> None:
    edges = _Edges([("a", "b", relation)])
    for direction in ("why", "impact"):
        assert _reached(await _walk(edges, "a", direction)) == {("b", 1, relation)}
        assert _reached(await _walk(edges, "b", direction)) == {("a", 1, relation)}


@pytest.mark.asyncio
async def test_an_unmapped_verb_is_walked_from_both_ends() -> None:
    edges = _Edges([("deploy", "release", "rolled_back")])
    for direction in ("why", "impact"):
        assert {h.key for h in (await _walk(edges, "deploy", direction)).hops} == {"release"}
        assert {h.key for h in (await _walk(edges, "release", direction)).hops} == {"deploy"}


def test_every_canonical_relation_is_upstream_at_one_end_or_symmetric() -> None:
    # A relation added later fails here until it is placed.
    symmetric = {"contradicts", "related_to"}
    groups = [UPSTREAM_AT_TO, UPSTREAM_AT_FROM, symmetric]
    assert sum(len(g) for g in groups) == len(set().union(*groups))
    assert set().union(*groups) == set(CANONICAL_RELATIONS)


@pytest.mark.asyncio
async def test_each_key_once_at_its_shortest_hop() -> None:
    # seed rests on a and on b; a rests on b and on c; c rests on b.
    edges = _Edges(
        [
            ("seed", "a", "depends_on"),
            ("seed", "b", "depends_on"),
            ("a", "b", "depends_on"),
            ("a", "c", "depends_on"),
            ("c", "b", "depends_on"),
            ("c", "seed", "depends_on"),
        ]
    )
    w = await _walk(edges, "seed", "why")
    assert [(h.key, h.hop) for h in w.hops] == [("a", 1), ("b", 1), ("c", 2)]
    assert len(w.edges) == 6  # every edge read, once each


@pytest.mark.asyncio
async def test_an_unshown_key_is_counted_and_not_expanded() -> None:
    edges = _Edges(
        [("seed", "x", "depends_on"), ("x", "y", "depends_on"), ("seed", "z", "depends_on")]
    )
    asked: list[list[str]] = []
    w = await _walk(edges, "seed", "why", shown=_shown({"x"}, asked))
    assert [h.key for h in w.hops] == ["z"]
    assert w.hidden == {"x"}
    assert asked == [["x", "z"]]  # once a hop; z has no edges, so the walk ends
    assert all("x" not in keys for keys, _, _ in edges.calls)


@pytest.mark.asyncio
async def test_the_walk_stops_at_max_nodes_and_says_cut() -> None:
    edges = _Edges(
        [("seed", f"k{i}", "depends_on") for i in range(5)]
        + [(f"k{i}", f"deep{i}", "depends_on") for i in range(5)]
    )
    asked: list[list[str]] = []
    w = await _walk(edges, "seed", "why", shown=_shown((), asked), max_nodes=3)
    assert [h.key for h in w.hops] == ["k0", "k1", "k2"]
    assert w.cut and len(edges.calls) == 1
    assert asked == [["k0", "k1", "k2"]]
    # Room left after hop 1 bounds hop 2.
    w = await _walk(edges, "seed", "why", max_nodes=7)
    assert [h.key for h in w.hops][5:] == ["deep0", "deep1"] and w.cut


@pytest.mark.asyncio
async def test_a_full_edge_leg_says_cut() -> None:
    edges = _Edges([("seed", "a", "depends_on"), ("a", "b", "depends_on")], full=True)
    w = await _walk(edges, "seed", "why")
    assert [h.key for h in w.hops] == ["a"] and w.cut and len(edges.calls) == 1


class _CH:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or []
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
        self.calls.append((sql, dict(params or {})))
        return self.rows


@pytest.mark.asyncio
async def test_chain_edges_adds_only_to_both_legs_and_refuses_an_empty_list() -> None:
    ch = _CH()
    await chain_edges("o", "n", ["b", "a", "a"], ["refutes"], ["depends_on"], ch=ch)
    ((sql, params),) = ch.calls
    assert "relation IN {only" not in sql and "only" not in params
    assert sql.count("relation NOT IN") == 2 and sql.count("LIMIT {per:UInt32}") == 2
    assert params["keys"] == ["a", "b"] and params["per"] == CHAIN_LEG_ROWS
    assert (params["from_skip"], params["to_skip"]) == (["refutes"], ["depends_on"])

    ch = _CH()
    await chain_edges("o", "n", ["a"], ["refutes"], ["depends_on"], ["caused", "blocks"], ch=ch)
    ((sql, params),) = ch.calls
    assert sql.count("AND relation IN {only:Array(String)}") == 2
    assert params["only"] == ["blocks", "caused"]

    for lists in ([[], ["x"], None], [["x"], [], None], [["x"], ["y"], []]):
        with pytest.raises(ValueError):
            await chain_edges("o", "n", ["a"], *lists, ch=_CH())


@pytest.mark.asyncio
async def test_a_leg_of_a_thousand_rows_says_cut() -> None:
    def row(leg: str, i: int) -> dict[str, Any]:
        return {
            "leg": leg,
            "from_key": "a" if leg == "from" else f"k{i}",
            "to_key": f"k{i}" if leg == "from" else "a",
            "relation": "depends_on",
            "author": "",
            "created_at": _AT,
            "declared_at": None,
        }

    full = await chain_edges(
        "o", "n", ["a"], ["refutes"], ["x"], ch=_CH([row("from", i) for i in range(CHAIN_LEG_ROWS)])
    )
    assert full.cut and len(full.edges) == CHAIN_LEG_ROWS and full.edges[0][0] == "from"
    rows = [row("from", i) for i in range(CHAIN_LEG_ROWS - 1)] + [row("to", 0)]
    assert not (await chain_edges("o", "n", ["a"], ["refutes"], ["x"], ch=_CH(rows))).cut


def test_chain_edges_reads_the_live_edges_of_one_namespace() -> None:
    for sql in (operator_edges._CHAIN_EDGES_SQL, operator_edges._CHAIN_EDGES_ONLY_SQL):
        assert sql.count("tombstoned_at IS NULL") == 2
        assert sql.count("org = {org:String} AND namespace = {ns:String}") == 2


def _suggestion(**kw: Any) -> Suggestion:
    return Suggestion.model_validate(
        {
            "id": "s1",
            "content_sha256": "h",
            "memory_key": "hyp:x",
            "reason": "r",
            "said_by": "assistant",
            "suggested_at": _AT,
            "expires_at": _AT,
        }
        | kw
    )


def test_a_suggested_link_runs_the_way_it_points() -> None:
    out = chain._suggestion(
        _suggestion(type="link", relation="depends_on", direction="out", target_key="dec:y")
    )
    assert (out.from_key, out.to_key, out.said_by) == ("hyp:x", "dec:y", "the assistant")
    assert out.sentence == "hyp:x rests on dec:y (suggested, said by the assistant)"
    into = chain._suggestion(
        _suggestion(
            type="link",
            relation="supports",
            direction="in",
            target_key="exp:z",
            said_by="user",
            said_by_person="alice",
        )
    )
    assert (into.from_key, into.to_key) == ("exp:z", "hyp:x")
    assert into.sentence == "exp:z supports hyp:x (suggested, said by alice)"
    kind = chain._suggestion(
        _suggestion(type="kind", suggested_kind="experiment", suggested_status="done")
    )
    assert (kind.what, kind.from_key, kind.to_key) == ("kind", "hyp:x", "")


def test_a_suggestion_both_said_names_the_person_and_the_assistant() -> None:
    out = chain._suggestion(
        _suggestion(
            type="link",
            relation="depends_on",
            direction="out",
            target_key="dec:y",
            said_by="mixed",
            said_by_person="alice",
        )
    )
    assert out.said_by == "alice and the assistant"
    assert out.sentence.endswith("(suggested, said by alice and the assistant)")


def _version(minutes: int, sha: str = "h1", state: str = "") -> Version:
    """A version of row `m` stamped `minutes` after `_AT`, written by `w<minutes>`."""
    stamp = _AT + timedelta(minutes=minutes)
    return Version(
        memory_key="hyp:x",
        memory_id="m",
        agent="a",
        user_id="-",
        session_id="-",
        version=int(stamp.timestamp() * 1e9),
        stamped_at=stamp,
        content_sha256=sha,
        actor=f"w{minutes}",
        state=state,
        at=stamp,
    )


def test_a_row_cut_short_names_no_writer_its_run_may_start_before() -> None:
    head = KindHead(
        namespace="n",
        agent="a",
        user_id="-",
        session_id="-",
        memory_key="hyp:x",
        memory_id="m",
        memory_type="note",
        tags=(),
        actor="w20",
        created_at=_AT,
        version=1,
        sensitivity="low",
        text="t",
    )
    # A claim written at 0, rewritten at 10 and refuted there, then restated at 20.
    versions = [_version(0, "h0"), _version(10, state="refuted"), _version(20, state="refuted")]
    whole = chain._row("o", head, chain._Facts({"m": versions}, set(), {}))
    assert (whole.written_by, whole.state_by) == ("w10", "w10")
    # The oldest version read starts both runs: an older one may start them.
    cut = chain._row("o", head, chain._Facts({"m": versions[1:]}, {head.identity}, {}))
    assert (cut.written_by, cut.written_at, cut.state_by, cut.state_at) == ("", None, "", None)
