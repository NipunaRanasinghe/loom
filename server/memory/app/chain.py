"""`memory.chain`: the typed path behind a memory (why) and in front of it (impact).

`walk` goes breadth first from a seed over every relation, each key once at its shortest
hop. Each relation names which end of an edge is upstream: why follows an edge from its
downstream end in the frontier to its upstream end, impact the other way, and a relation
that names neither (`contradicts`, `related_to`, an unmapped verb) is followed from both
ends. After each hop one read keeps the keys with a live row in the caller's read scope;
only those expand, and the rest, deleted keys included, are counted and never named.

`handle_memory_chain` then reads, over the shown nodes, who wrote each row's claim and who
refuted it or set it aside (the version ladder), a hypothesis's assessments (its evidence
edges from experiments that count for it, and its writer's stated statuses), the seed's
decision record and the pending suggestions about the nodes, which stay apart from the
path. Each edge between two shown nodes is served as a sentence (`chain_text`).

`decision.chain` walks its four relations with the same `walk`.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Final, Literal, NamedTuple, Protocol

from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters
from server.memory.api.models_chain import (
    ChainEdge,
    ChainNode,
    ChainRow,
    ChainSuggestion,
    MemoryChainInput,
    MemoryChainOutput,
)
from server.memory.api.models_decision import DecisionRow
from server.memory.api.models_kinds import KindAssessment, kind_state
from server.memory.api.models_suggestions import Suggestion
from server.memory.app import link_suggestions
from server.memory.app.kind_records import no_live_row
from server.memory.app.kind_status import assessing_experiments, edge_assessment
from server.memory.app.serve_line import person_label
from server.memory.domain import chain_text, memory_stage, record_kinds, served_label
from server.memory.domain.record_kinds import KINDS, Assessment, KindHead, reaches
from server.memory.domain.upstream import (
    Edge,
    SameClaims,
    Version,
    content_run,
    event_times,
    state_run_start,
)
from server.memory.store import KindRecord, kind_record_history, operator_edges
from server.memory.store.operator_edges import ChainEdgeRead
from server.memory.store.past_time import KeyId
from server.memory.store.reads import kind_heads
from server.memory.store.upstream_reads import ladder_versions, version_states
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape

log = logging.getLogger(__name__)

# The relations whose upstream is the edge's to_key: its from_key rests on it, comes from
# it, replaces it, refines it, implements it or fixes it.
UPSTREAM_AT_TO: Final = frozenset(
    {"depends_on", "derived_from", "supersedes", "refines", "implements", "fixes"}
)
# The relations whose upstream is the edge's from_key: evidence for the to_key, or what came
# before it, caused it, influenced it or blocks it.
UPSTREAM_AT_FROM: Final = frozenset(
    {"supports", "validates", "refutes", "tests", "caused", "influenced", "blocks", "precedes"}
)
MAX_CHAIN_NODES: Final = 200  # not a setting: the keys one walk shows past its seed
ROWS_SHOWN: Final = 5  # not a setting: the rows of one node an answer shows
EXCERPT_CHARS: Final = 200  # not a setting: the characters of a row's text an answer shows

Direction = Literal["why", "impact"]


@dataclass(frozen=True, slots=True)
class Hop:
    """A key a walk reached, `hop` edges from the seed on its `direction` side, over an edge
    of `relation` from the key `via`."""

    key: str
    hop: int
    direction: Direction
    relation: str
    via: str


class Walk(NamedTuple):
    hops: list[Hop]  # each shown key once, at its shortest hop, by hop then key
    edges: list[Edge]  # every edge read, once each
    hidden: set[str]  # keys reached that `shown` kept out, never expanded
    cut: bool  # stopped at `max_nodes`, or a hop's read came back full


class Fetch(Protocol):
    """One hop's edges: out of `keys` but `from_skip`'s relations, into them but
    `to_skip`'s (`operator_edges.chain_edges` with its org and namespace bound)."""

    def __call__(
        self, keys: Sequence[str], *, from_skip: Collection[str], to_skip: Collection[str]
    ) -> Awaitable[ChainEdgeRead]: ...


# The keys of a list that a walk may show and expand.
Shown = Callable[[list[str]], Awaitable[Collection[str]]]


async def walk(
    seed: str,
    *,
    fetch: Fetch,
    shown: Shown,
    direction: Direction,
    depth: int,
    at_to: frozenset[str] = UPSTREAM_AT_TO,
    at_from: frozenset[str] = UPSTREAM_AT_FROM,
    max_nodes: int = MAX_CHAIN_NODES,
) -> Walk:
    """Breadth first from `seed`, up to `depth` hops, each key once at its shortest hop;
    only the keys `shown` keeps expand, and `shown` is called once a hop with at most
    `max_nodes` keys. Why reads a frontier's edges out but the `at_from` relations and its
    edges in but the `at_to` ones; impact swaps the two lists. An edge read out of a key
    reaches its to_key, one read into a key its from_key. The walk stops at the hop where
    the keys it has shown and the new keys the hop reaches number more than `max_nodes`
    (a key `shown` leaves out uses none of the room after its hop), or where a read came
    back full, and says it was cut."""
    from_skip, to_skip = (at_from, at_to) if direction == "why" else (at_to, at_from)
    seen = {seed}
    hops: list[Hop] = []
    edges: dict[tuple[str, str, str], Edge] = {}
    hidden: set[str] = set()
    cut = False
    frontier = [seed]
    for hop in range(1, depth + 1):
        read = await fetch(frontier, from_skip=from_skip, to_skip=to_skip)
        cut = read.cut
        reached: dict[str, Hop] = {}
        # In key order, so which edge reaches a key first does not depend on the read.
        for leg, e in sorted(read.edges, key=lambda le: (*_triple(le[1]), le[0])):
            edges.setdefault(_triple(e), e)
            via, key = (e.from_key, e.to_key) if leg == "from" else (e.to_key, e.from_key)
            if key not in seen and key not in reached:
                reached[key] = Hop(key, hop, direction, e.relation, via)
        found = sorted(reached)
        room = max_nodes - len(hops)
        if len(found) > room:
            cut, found = True, found[:room]
        kept = set(await shown(found)) if found else set()
        seen.update(found)
        hidden.update(k for k in found if k not in kept)
        frontier = [k for k in found if k in kept]
        hops += [reached[k] for k in frontier]
        if cut or not frontier:
            break
    return Walk(hops, list(edges.values()), hidden, cut)


def _triple(e: Edge) -> tuple[str, str, str]:
    return (e.from_key, e.to_key, e.relation)


async def handle_memory_chain(input: MemoryChainInput) -> MemoryChainOutput:
    # Imported here: `decision` imports this module at load.
    from server.memory.app.decision import seed_decision

    if input.depth == 4:
        note_budget_shape("depth_4")
    org, namespace, seed = input.org, input.namespace, input.memory_key
    scope = request_scope()
    # The live rows read in the caller's scope, by key and id: each hop's, kept for the
    # answer, so no row is read twice.
    heads: dict[str, dict[str, KindHead]] = {}

    async def shown(keys: list[str]) -> set[str]:
        for h in await kind_heads(org, namespace, keys, scope=scope):
            heads.setdefault(h.memory_key, {})[h.memory_id] = h
        return {k for k in keys if k in heads}

    if not await shown([seed]):
        raise no_live_row(seed)
    directions: list[Direction] = (
        ["why", "impact"] if input.direction == "both" else [input.direction]
    )
    fetch = functools.partial(operator_edges.chain_edges, org, namespace)
    walks = await asyncio.gather(
        *(walk(seed, fetch=fetch, shown=shown, direction=d, depth=input.depth) for d in directions)
    )
    placed: dict[str, Hop] = {}
    for w in walks:
        for h in w.hops:
            # A key both walks reach keeps its smaller hop, the first walk's at a tie.
            if h.key not in placed or h.hop < placed[h.key].hop:
                placed[h.key] = h
    keys = [seed, *sorted(placed, key=lambda k: (placed[k].hop, k))]
    rows = {k: _newest(heads[k].values()) for k in keys}

    async def decision() -> DecisionRow | None:
        if any(h.memory_type == "decision" for h in rows[seed]):
            return await seed_decision(org, namespace, seed)
        return None

    facts, decided, suggested = await asyncio.gather(
        _facts(org, namespace, rows, scope), decision(), _suggested(org, namespace, keys)
    )
    return MemoryChainOutput(
        seed=seed,
        seed_decision=decided,
        nodes=[
            ChainNode(
                memory_key=k,
                hop=placed[k].hop if k in placed else 0,
                direction=placed[k].direction if k in placed else "seed",
                rows=[_row(org, h, facts) for h in rows[k]],
            )
            for k in keys
        ],
        edges=_edges(walks, rows),
        suggested=suggested,
        not_shown=len(set().union(*(w.hidden for w in walks)) - placed.keys()),
        cut=any(w.cut for w in walks),
    )


def _newest(heads: Iterable[KindHead]) -> list[KindHead]:
    """A node's rows as an answer shows them: newest first, at most ROWS_SHOWN."""
    return sorted(heads, key=lambda h: (h.created_at, h.memory_id), reverse=True)[:ROWS_SHOWN]


class _Facts(NamedTuple):
    """What the answer reads beside the rows: each row's versions in version order with
    their event times and kind states, by id; the identities whose versions were cut short;
    and each hypothesis row's assessments, by id."""

    versions: Mapping[str, list[Version]]
    cut: Collection[KeyId]
    assessments: Mapping[str, list[KindAssessment]]


async def _facts(
    org: str, namespace: str, rows: Mapping[str, list[KindHead]], scope: ReadFilters
) -> _Facts:
    """The versions of every shown row, the kind states of those refuted or set aside, and
    each shown hypothesis row's assessments, read at once."""
    keys = list(rows)
    shown = [h for at_key in rows.values() for h in at_key]
    held = sorted({h.memory_key for h in shown if record_kinds.state_value(h.memory_type, h.tags)})
    hypotheses = [h for h in shown if h.memory_type == "hypothesis"]
    (ladder, cut), states, assessed = await asyncio.gather(
        ladder_versions(org, namespace, keys, scope=scope),
        version_states(org, namespace, held, scope=scope),
        _assessments(org, namespace, hypotheses, scope),
    )
    by_id: dict[str, list[Version]] = {}
    # Each row's states in version order; a refuted or set-aside version carries its state.
    for v in event_times([v for at_key in ladder.values() for v in at_key])[0]:
        state = states.get((v.memory_id, v.version))
        by_id.setdefault(v.memory_id, []).append(replace(v, state=state) if state else v)
    return _Facts(by_id, cut, assessed)


async def _assessments(
    org: str, namespace: str, hypotheses: Sequence[KindHead], scope: ReadFilters
) -> dict[str, list[KindAssessment]]:
    """Each hypothesis row's assessments, newest first, by id: the evidence edges into it
    from an experiment the caller can read that counts for it (`kind_status`: done, and
    readable by every reader of the row), and each status its writer stated, once a
    statement (a record restated without a status carries the last one forward)."""
    if not hypotheses:
        return {}
    keys = sorted({h.memory_key for h in hypotheses})
    evidence, history = await asyncio.gather(
        operator_edges.evidence_into(org, namespace, keys),
        kind_record_history(
            org,
            namespace,
            KINDS["hypothesis"].schema,
            [(h.memory_key, h.agent, h.user_id, h.session_id) for h in hypotheses],
        ),
    )
    sources = await kind_heads(org, namespace, sorted({e.from_key for e in evidence}), scope=scope)
    experiments = assessing_experiments(sources)
    records: dict[tuple[str, str, str, str], list[KindRecord]] = {}
    for r in history:
        records.setdefault((*r.identity, r.memory_key), []).append(r)
    out: dict[str, list[KindAssessment]] = {}
    for h in hypotheses:
        row = (h.user_id, h.session_id)
        found = [
            edge_assessment(e)
            for e in evidence
            if e.to_key == h.memory_key
            and any(reaches(x, row) for x in experiments.get(e.from_key, ()))
        ]
        stated = {
            a.at: a
            for r in records.get(h.identity, ())
            if (a := record_kinds.writer_assessment(r.record_json, r.created_at))
        }
        out[h.memory_id] = [
            _assessment(a) for a in sorted([*found, *stated.values()], key=_at, reverse=True)
        ]
    return out


def _at(a: Assessment) -> datetime:
    return a.at


# An assessment's outcome as served: `tests` says none.
_OUTCOME: Final[Mapping[str, Literal["supported", "refuted", "open", "none"]]] = {
    "supported": "supported",
    "refuted": "refuted",
    "open": "open",
    "": "none",
}


def _assessment(a: Assessment) -> KindAssessment:
    return KindAssessment(
        source=a.source,
        memory_key=a.key,
        relation=a.relation,
        outcome=_OUTCOME[a.outcome],
        by=a.by,
        at=a.at,
    )


def _row(org: str, h: KindHead, facts: _Facts) -> ChainRow:
    """A shown row with its label: a refuted or set-aside row's, else its stage's words and
    a person row's owner, as an explicit read labels it (`serve_line.person_label`)."""
    state = record_kinds.state_of(h.memory_type, h.tags)
    versions = facts.versions.get(h.memory_id, [])
    head = versions[-1] if versions else None
    stage = memory_stage.stage_of(
        h.memory_type,
        h.tags,
        person_attested=head is not None
        and memory_stage.person_attested(
            head.verified_by, head.verified_sha256, head.content_sha256
        ),
        pinned=head is not None and head.pinned,
    )
    # The run compares hashes only: the chain reads no stored value, so a rewrite that
    # changes only whitespace names its rewriter. A run reaching the oldest version of a
    # list cut short names no writer: an older version may start it.
    cut = h.identity in facts.cut
    run = content_run(versions, SameClaims(), dependent=False, cut=cut)
    written = run[-1] if run else None
    since = state_run_start(versions, cut=cut)
    return ChainRow(
        memory_id=h.memory_id,
        agent=h.agent,
        user_id=h.user_id,
        session_id=h.session_id,
        memory_type=h.memory_type,
        label=served_label.line_label(
            stage,
            memory_stage.said_by_of(h.tags),
            None,
            not_current=served_label.kind_label(state),
            scope=person_label(org, h.tags, h.actor),
        ),
        excerpt=_excerpt(h),
        written_by=written.actor if written else "",
        written_at=written.at if written else None,
        state_by=since.actor if since else "",
        state_at=since.at if since else None,
        assessments=facts.assessments.get(h.memory_id, []),
        kind_state=kind_state(h.memory_type, h.tags),
    )


def _excerpt(h: KindHead) -> str:
    """The start of a row's text on one line; '' for a high row."""
    return "" if h.sensitivity == "high" else " ".join(h.text.split())[:EXCERPT_CHARS]


def _node(key: str, rows: Mapping[str, list[KindHead]]) -> chain_text.NodeFacts:
    """What a sentence names of a node: its newest row's type, state and excerpt."""
    h = rows[key][0]
    return chain_text.NodeFacts(
        key, h.memory_type, record_kinds.state_of(h.memory_type, h.tags), _excerpt(h)
    )


def _edges(walks: Iterable[Walk], rows: Mapping[str, list[KindHead]]) -> list[ChainEdge]:
    """The edges the walks read whose two ends are shown, once each, newest first."""
    found = {
        _triple(e): e for w in walks for e in w.edges if e.from_key in rows and e.to_key in rows
    }
    return [
        ChainEdge(
            from_key=e.from_key,
            to_key=e.to_key,
            relation=e.relation,
            author=e.author,
            at=chain_text.edge_at(e),
            sentence=chain_text.sentence(e, _node(e.from_key, rows), _node(e.to_key, rows)),
        )
        for e in sorted(
            found.values(), key=lambda e: (chain_text.edge_at(e), _triple(e)), reverse=True
        )
    ]


async def _suggested(org: str, namespace: str, keys: Sequence[str]) -> list[ChainSuggestion]:
    """The pending suggestions naming a shown key that the caller may be shown, newest
    first; none, noted as partial, when they cannot be read."""
    try:
        found = await link_suggestions.pending_for_keys(org, namespace, keys)
    except Exception as e:  # noqa: BLE001 — suggestions never fail the chain
        log.warning("memory.chain: suggestions not read: %s", e)
        degradations.partial("memory.chain", "suggestions_unread", e)
        return []
    return [_suggestion(s) for s in found]


def _suggestion(s: Suggestion) -> ChainSuggestion:
    if s.type == "link" and s.direction == "in":
        from_key, to_key = s.target_key, s.memory_key
    else:
        from_key, to_key = s.memory_key, s.target_key
    person = s.said_by_person
    said_by = (
        f"{person} and the assistant"
        if s.said_by == "mixed" and person
        else person or "the assistant"
    )
    return ChainSuggestion(
        suggestion_id=s.id,
        what=s.type,
        from_key=from_key,
        to_key=to_key,
        relation=s.relation,
        suggested_kind=s.suggested_kind,
        said_by=said_by,
        sentence=chain_text.suggestion_sentence(
            chain_text.SuggestionFacts(
                s.type,
                from_key,
                to_key,
                s.relation,
                s.suggested_kind,
                s.suggested_status,
                said_by,
            )
        ),
    )
