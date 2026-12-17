"""Communities over the entity co-occurrence graph.

The graph in `loom.entity_edges` says which entities are mentioned together
and how often. This module finds its clusters — deterministic weighted
label propagation, pure Python, no networkx — and writes one row per
entity to `loom.entity_communities` with a community id, its size and a
human-readable label (the highest-degree member). An entity is a cluster of the
namespace's identity, under its display name, and a name a person hides is in no
community (`clustered_edges`). Readers use the latest
pass per namespace. Once the relink pass has gone past a namespace, a pass
whose read held every pair of the namespace and found none a live row names
removes the namespace's rows. So does a pass whose read held every pair and found
none between two clusters.

Why label propagation and not Girvan–Newman or Leiden: Girvan–Newman is
O(m²·n) and only works on toy graphs; Leiden needs a native dependency for one algorithm. Weighted
LPA is O(iterations × m), deterministic under a fixed node order with
smallest-label tie-breaking, and good enough for the two consumers here:
diversifying graph expansion and naming a namespace's topics. A hierarchy
(level > 0) is left for a later pass; the table already carries `level`.
"""

from __future__ import annotations

import asyncio
import bisect
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol

from server.core import org_registry, pg_registry
from server.core.datetimes import naive_utc_now
from server.memory.app import graph_support, identity
from server.memory.store import graph_reads
from server.observability.store.event_reads import MASKED_EVENTS
from server.workers import pass_context

log = logging.getLogger(__name__)

TABLE = "loom.entity_communities"


class _CHClient(Protocol):
    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]: ...

    async def insert(
        self, table: str, rows: list[dict[str, Any]], settings: dict[str, Any] | None = None
    ) -> None: ...

    async def execute(self, sql: str, params: dict[str, Any] | None = None) -> Any: ...


@dataclass(frozen=True)
class Community:
    community_id: int
    label: str
    size: int
    members: tuple[str, ...]  # degree-descending


def label_propagation(
    edges: list[tuple[str, str, float]],
    *,
    max_iterations: int = 30,
) -> dict[str, int]:
    """node -> community id for an undirected weighted edge list.

    Asynchronous updates in sorted node order; a node takes the label with
    the largest total incident weight among its neighbours, ties broken by
    the smallest label. Stops when a full sweep changes nothing or after
    `max_iterations`. Community ids are renumbered by size descending, then
    by the smallest member name, so id 0 is the largest cluster and the
    output is stable across runs on the same graph.
    """
    adj: dict[str, dict[str, float]] = {}
    for a, b, w in edges:
        if not a or not b or a == b or w <= 0:
            continue
        adj.setdefault(a, {})[b] = adj.get(a, {}).get(b, 0.0) + float(w)
        adj.setdefault(b, {})[a] = adj.get(b, {}).get(a, 0.0) + float(w)
    nodes = sorted(adj)
    if not nodes:
        return {}
    label = {n: i for i, n in enumerate(nodes)}
    for _ in range(max_iterations):
        changed = False
        for n in nodes:
            score: dict[int, float] = {}
            for m, w in adj[n].items():
                score[label[m]] = score.get(label[m], 0.0) + w
            if not score:
                continue
            best = max(score.values())
            new = min(lbl for lbl, s in score.items() if s == best)
            if new != label[n]:
                label[n] = new
                changed = True
        if not changed:
            break
    # Renumber: size desc, then smallest member name for determinism.
    groups: dict[int, list[str]] = {}
    for n, lbl in label.items():
        groups.setdefault(lbl, []).append(n)
    ordered = sorted(groups.values(), key=lambda ms: (-len(ms), min(ms)))
    return {n: cid for cid, members in enumerate(ordered) for n in members}


def summarize_communities(assignment: dict[str, int], degree: dict[str, int]) -> list[Community]:
    """Group an assignment into Community records, members degree-descending,
    label = highest-degree member (ties: lexical)."""
    groups: dict[int, list[str]] = {}
    for n, cid in assignment.items():
        groups.setdefault(cid, []).append(n)
    out: list[Community] = []
    for cid in sorted(groups):
        members = sorted(groups[cid], key=lambda n: (-int(degree.get(n, 0)), n))
        out.append(
            Community(community_id=cid, label=members[0], size=len(members), members=tuple(members))
        )
    return out


@dataclass(frozen=True)
class EntityCommunitiesConfig:
    max_edges_per_namespace: int = 200_000
    min_co_occur: int = 1
    max_iterations: int = 30
    org_filter: str | None = None
    namespace_filter: str | None = None
    # A namespace whose graph was walked (facts.traverse / facts.related / facts.path /
    # namespace.taxonomy in loom.agent_events within walked_days) joins the
    # consolidation_enabled set — the dashboard's Graph view and the Explorer's community facet
    # read communities for any namespace a user walks, not only the consolidation
    # opt-ins. 0 = the opt-ins only.
    walked_days: int = 14
    # Drop the top fraction of entities by degree before propagating; the extractor's
    # generic tokens otherwise fuse the graph.
    hub_drop_fraction: float = 0.002
    # When the partition at hub_drop_fraction leaves one community holding more than
    # giant_share of the entities, the fraction doubles and the namespace is partitioned
    # again, up to hub_drop_max_fraction (four doublings from the default). A dense
    # graph (a code corpus: 15k entities, 200k pairs) fuses at 0.002 and parts at 0.016;
    # a conversational graph parts at 0.004. giant_share 0 = never escalate (a single
    # pass at hub_drop_fraction).
    giant_share: float = 0.5
    hub_drop_max_fraction: float = 0.032


@dataclass
class EntityCommunitiesResult:
    namespaces: int = 0
    rows_written: int = 0
    truncated: dict[str, bool] = field(default_factory=dict)  # "org/ns" -> strongest N kept
    per_namespace: dict[str, int] = field(default_factory=dict)  # "org/ns" -> communities
    hubs_dropped: dict[str, list[str]] = field(default_factory=dict)  # "org/ns" -> entities
    # "org/ns" -> the hub fraction the partition was taken at,
    # recorded only when it escalated past cfg.hub_drop_fraction; `giant`
    # lists the namespaces whose largest community still holds more than
    # giant_share of the entities at hub_drop_max_fraction (written anyway).
    hub_fraction_used: dict[str, float] = field(default_factory=dict)
    giant: list[str] = field(default_factory=list)
    # "org/ns" of each namespace whose read, partition or write raised; the pass carries on.
    failed: list[str] = field(default_factory=list)
    # "org/ns" of each namespace whose last pass was removed: no live row names a pair.
    retired: list[str] = field(default_factory=list)


# The graph reads that render communities for any namespace.
WALK_OPERATIONS: tuple[str, ...] = (
    "facts.traverse",
    "facts.related",
    "facts.path",
    "namespace.taxonomy",
)


def _scope_where(cfg: EntityCommunitiesConfig, alias: str) -> tuple[list[str], dict[str, Any]]:
    """The org / namespace filters, qualified with `alias`: the statement
    joins loom.namespaces and both tables carry the columns."""
    where = ["1 = 1"]
    params: dict[str, Any] = {}
    q = f"{alias}."
    if cfg.org_filter is not None:
        where.append(f"{q}org = {{org:String}}")
        params["org"] = cfg.org_filter
    if cfg.namespace_filter is not None:
        where.append(f"{q}namespace = {{ns:String}}")
        params["ns"] = cfg.namespace_filter
    return where, params


async def _opted_in_namespaces(
    ch: _CHClient, cfg: EntityCommunitiesConfig
) -> list[tuple[str, str]]:
    where, params = _scope_where(cfg, "e")
    # The namespaces that asked for offline consolidation
    # are the ones whose outline and profile fold read communities. An org owing a
    # registry delivery waits for a later pass.
    with pg_registry.skipping("n.org") as registry:
        left_out = await registry.term(params)
        sql = (
            "SELECT DISTINCT e.org AS org, e.namespace AS namespace "
            "FROM loom.entity_edges AS e "
            "INNER JOIN loom.namespaces AS n FINAL ON e.org = n.org AND e.namespace = n.namespace "
            f"WHERE n.active = true AND n.consolidation_enabled = true AND {' AND '.join(where)}"
            f"{left_out} ORDER BY org, namespace"
        )
        rows = await ch.query_all(sql, params=params)
    return [(str(r["org"]), str(r["namespace"])) for r in rows]


async def _walked_namespaces(ch: _CHClient, cfg: EntityCommunitiesConfig) -> list[tuple[str, str]]:
    """Active namespaces with a successful graph read in the
    last `walked_days`. The ts range leads the predicate: agent_events is
    partitioned by month, so the window prunes to at most two partitions
    before the operation filter reads the rest (a 14-day read over a few
    thousand namespaces of events stays under 100 ms)."""
    where, params = _scope_where(cfg, "a")
    params.update({"days": int(cfg.walked_days), "ops": list(WALK_OPERATIONS)})
    with pg_registry.skipping("n.org") as registry:  # an owing org waits for a later pass
        left_out = await registry.term(params)
        sql = (
            "SELECT DISTINCT a.org AS org, a.namespace AS namespace "
            f"FROM {MASKED_EVENTS} AS a "
            "INNER JOIN loom.namespaces AS n FINAL ON a.org = n.org AND a.namespace = n.namespace "
            "WHERE a.ts >= now() - INTERVAL {days:UInt32} DAY "
            "AND a.operation IN {ops:Array(String)} AND a.success = true "
            f"AND n.active = true AND {' AND '.join(where)}{left_out} "
            "ORDER BY org, namespace"
        )
        rows = await ch.query_all(sql, params=params)
    return [(str(r["org"]), str(r["namespace"])) for r in rows]


async def _namespaces_with_edges(
    ch: _CHClient, cfg: EntityCommunitiesConfig
) -> list[tuple[str, str]]:
    """The pass covers the union of the opted-in namespaces and the walked
    ones. A walked namespace without edges costs one empty edge read."""
    out = await _opted_in_namespaces(ch, cfg)
    if cfg.walked_days > 0:
        seen = set(out)
        out.extend(pair for pair in await _walked_namespaces(ch, cfg) if pair not in seen)
    return out


async def _edges(
    ch: _CHClient, org: str, ns: str, cfg: EntityCommunitiesConfig
) -> list[dict[str, Any]]:
    """The namespace's strongest current pairs, one past `max_edges_per_namespace` at
    most: the extra pair says that something was cut. Once the relink pass has gone
    past the namespace only the pairs a live row names are returned, each with
    `candidates`, how many pairs were tested, so an entity no such pair names is in no
    community of this pass (`store.graph_reads.community_pairs_sql`)."""
    return await ch.query_all(
        graph_reads.community_pairs_sql(supported=await graph_support.applies(org, ns)),
        params=_read_bounds(org, ns, cfg),
    )


def _read_bounds(org: str, ns: str, cfg: EntityCommunitiesConfig) -> dict[str, Any]:
    """The parameters of the pass's read of one namespace's pairs."""
    return {
        "org": org,
        "ns": ns,
        "min_co": int(cfg.min_co_occur),
        "lim": int(cfg.max_edges_per_namespace) + 1,
    }


async def read_was_cut(ch: _CHClient, org: str, ns: str, cfg: EntityCommunitiesConfig) -> bool:
    """Whether the namespace holds more pairs than a pass reads. A tested read that was
    cut tested the strongest pairs only: where it found none a live row names, a
    weaker pair past the cut can still be named by one."""
    rows = await ch.query_all(
        graph_reads.community_pairs_sql(counted=True), params=_read_bounds(org, ns, cfg)
    )
    return int(rows[0]["pairs"]) > cfg.max_edges_per_namespace


async def has_pass(ch: _CHClient, org: str, ns: str) -> bool:
    """Whether the namespace holds a row of any pass."""
    rows = await ch.query_all(
        f"SELECT 1 AS held FROM {TABLE} "
        "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
        params={"org": org, "ns": ns},
    )
    return bool(rows)


async def retire_passes(ch: _CHClient, org: str, ns: str) -> None:
    """Remove the namespace's rows of every pass (a lightweight delete), for a namespace
    where no live row names a pair any more: its readers then find no community, as
    before its first pass. The caller has shown that: a read that held every pair of
    the namespace found none a live row names. The rows are the pass's own and name
    entities only. It waits for the delete: the pass is no request, and a read after it
    lists none of them."""
    await ch.execute(
        "DELETE FROM loom.entity_communities WHERE org = {org:String} AND namespace = {ns:String}",
        params={"org": org, "ns": ns},
    )


async def _remove_unnamed(
    ch: _CHClient, org: str, ns: str, cfg: EntityCommunitiesConfig, result: EntityCommunitiesResult
) -> None:
    """Remove the earlier passes of a namespace whose read found no pair, where that
    read was tested and held every pair of the namespace: the entities of those passes
    are named by no live row. A read that was cut tested the strongest pairs only and
    has not shown that, so its namespace keeps the pass before it, as a namespace read
    without the test does."""
    if not (await graph_support.applies(org, ns) and await has_pass(ch, org, ns)):
        return
    key = f"{org}/{ns}"
    if await read_was_cut(ch, org, ns, cfg):
        log.info(
            "entity_communities: %s: no live row names one of its strongest %d pairs;"
            " its passes are kept",
            key,
            cfg.max_edges_per_namespace,
        )
        return
    await retire_passes(ch, org, ns)
    result.retired.append(key)
    log.info("entity_communities: %s names no pair; its passes removed", key)


async def _remove_unclustered(
    ch: _CHClient, org: str, ns: str, result: EntityCommunitiesResult
) -> None:
    """Remove the earlier passes of a namespace whose read held every pair and left none
    between two clusters: each pair names a hidden name or lies inside one cluster. Those
    passes predate the decision or the join that did that, and would still list the
    hidden name or the cluster's names apart."""
    if not await has_pass(ch, org, ns):
        return
    key = f"{org}/{ns}"
    await retire_passes(ch, org, ns)
    result.retired.append(key)
    log.info("entity_communities: %s names no pair between two clusters; its passes removed", key)


def clustered_edges(
    entities: identity.EntityIdentity, raw: list[dict[str, Any]]
) -> list[tuple[str, str, float]]:
    """The pairs `raw` holds, between the clusters of the namespace's identity: each name
    read as its cluster's display name, a pair inside one cluster or naming a hidden name
    left out, and the weights of the pairs that join the same two clusters summed, so a
    cluster is one node of the partition."""
    weights: dict[tuple[str, str], float] = {}
    for r in raw:
        a, b = str(r["entity_a"]), str(r["entity_b"])
        if entities.hidden(a) or entities.hidden(b):
            continue
        a, b = sorted((entities.display(a), entities.display(b)))
        if a != b:
            weights[a, b] = weights.get((a, b), 0.0) + float(r["w"] or 0)
    return [(a, b, w) for (a, b), w in weights.items()]


def drop_hubs(
    edges: list[tuple[str, str, float]], fraction: float
) -> tuple[list[tuple[str, str, float]], list[str]]:
    """The top `floor(fraction × entities)` entities by degree
    leave the graph before propagation, with every edge they touch. A hub
    that co-occurs with half the namespace says nothing about which half;
    left in, label propagation hands it the whole graph. Returns the
    remaining edges and the dropped entities, degree-descending; nothing is
    dropped when the fraction is 0 or the graph is too small for one."""
    if fraction <= 0 or not edges:
        return edges, []
    degree: dict[str, int] = {}
    for a, b, _w in edges:
        degree[a] = degree.get(a, 0) + 1
        degree[b] = degree.get(b, 0) + 1
    n_drop = int(len(degree) * fraction)
    if n_drop <= 0:
        return edges, []
    hubs = [e for e, _d in sorted(degree.items(), key=lambda kv: (-kv[1], kv[0]))[:n_drop]]
    hub_set = set(hubs)
    kept = [(a, b, w) for a, b, w in edges if a not in hub_set and b not in hub_set]
    return kept, hubs


def rows_for_namespace(
    org: str,
    ns: str,
    edges: list[tuple[str, str, float]],
    *,
    computed_at: datetime,
    max_iterations: int = 30,
) -> tuple[list[dict[str, Any]], list[Community]]:
    """Pure: edges -> insert rows + Community records (for logging/tests)."""
    assignment = label_propagation(edges, max_iterations=max_iterations)
    degree: dict[str, int] = {}
    for a, b, _w in edges:
        degree[a] = degree.get(a, 0) + 1
        degree[b] = degree.get(b, 0) + 1
    comms = summarize_communities(assignment, degree)
    by_id = {c.community_id: c for c in comms}
    rows = [
        {
            "org": org,
            "namespace": ns,
            "level": 0,
            "entity": n,
            "community_id": int(cid),
            "label": by_id[cid].label,
            "size": by_id[cid].size,
            "degree": int(degree.get(n, 0)),
            "computed_at": computed_at,
        }
        for n, cid in sorted(assignment.items())
    ]
    return rows, comms


def _walk_from(
    pairs: list[tuple[str, str]], after: tuple[str, str] | None
) -> list[tuple[str, str]]:
    """Sorted `pairs` past `after` to the end, or all of them when none is past it: a new
    walk. A namespace no longer selected still places the start: the next one in order."""
    if after is not None:
        rest = pairs[bisect.bisect_right(pairs, after) :]
        if rest:
            return rest
    return pairs


async def run_entity_communities(
    cfg: EntityCommunitiesConfig | None = None,
    ch: _CHClient | None = None,
    seconds: float | None = None,
) -> EntityCommunitiesResult:
    """One pass: recompute and write the communities of the selected namespaces (opted-in +
    walked) in (org, namespace) order, from after the last one the previous pass reached to
    the end, starting none once `seconds` have passed (None: no budget)."""
    cfg = cfg or EntityCommunitiesConfig()
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    result = EntityCommunitiesResult()
    now = naive_utc_now()
    stop_at = None if seconds is None else time.monotonic() + seconds
    refused = await org_registry.work_refused()
    if refused is None:  # a shut cell gate: nothing may be taken
        return result
    pairs = sorted(await _namespaces_with_edges(ch, cfg))
    walk = _walk_from(pairs, pass_context.resume_pair())
    for i, (org, ns) in enumerate(walk):
        pass_context.check_stop()
        if stop_at is not None and time.monotonic() >= stop_at:
            log.info(
                "entity_communities: pass budget reached; %d namespaces left from %s/%s",
                len(walk) - i,
                org,
                ns,
            )
            # The rest of the walk follows after the behind interval, after a failed
            # namespace too: the cursor is past it.
            pass_context.mark_behind(despite_failures=True)
            return result
        # Only an org active on this cell is computed.
        if org_registry.takes_work(org, refused):
            await _compute_namespace(ch, org, ns, cfg, result, now)
        # The cursor passes a failed namespace too: it waits for the next walk.
        pass_context.set_cursor(json.dumps([org, ns]))
    # The walk is done, so the next one starts at the first namespace. "[]" is a cursor
    # that names none: an empty one would keep the last pass's.
    pass_context.set_cursor("[]")
    if len(walk) < len(pairs):
        # A walk of several passes: a namespace that failed in this one waits for the next
        # walk, as one that failed in an earlier pass does. A sooner retry would rerun the
        # whole walk without backing off: its clean passes reset the failure streak.
        pass_context.skip_partial_retry()
    return result


async def _compute_namespace(
    ch: _CHClient,
    org: str,
    ns: str,
    cfg: EntityCommunitiesConfig,
    result: EntityCommunitiesResult,
    now: datetime,
) -> None:
    """Read one namespace's edges, partition them and write its communities, or remove
    its earlier passes where a tested read of every pair finds none."""
    key = f"{org}/{ns}"
    try:
        raw = await _edges(ch, org, ns, cfg)
        read = int(raw[0].get("candidates") or len(raw)) if raw else 0
        if read > cfg.max_edges_per_namespace:
            # Keep the strongest max_edges pairs (the read is
            # weight-descending), as the Graph page does.
            raw = raw[: cfg.max_edges_per_namespace]
            result.truncated[key] = True
            log.info(
                "entity_communities: %s/%s over %d pairs; strongest %d kept (min weight %s)",
                org,
                ns,
                cfg.max_edges_per_namespace,
                len(raw),
                raw[-1]["w"] if raw else None,
            )
        edges = (
            clustered_edges(await identity.namespace_mapping(org, ns, ch=ch), raw) if raw else []
        )
        # Hub drop + propagation (escalated up to ~5 partitions) is seconds
        # of CPU on a max_edges graph: run it in a thread so the loop keeps
        # serving requests and other workers. Only this coroutine touches
        # `result`, and it is suspended while the thread writes to it.
        rows, comms = await asyncio.to_thread(_partition, org, ns, edges, cfg, result, now)
        pass_context.check_stop()  # the thread ran on past a lost lease
        if not rows:
            # A pass with no row cannot replace the one before it.
            if not raw:
                await _remove_unnamed(ch, org, ns, cfg, result)
            elif not edges and key not in result.truncated:
                await _remove_unclustered(ch, org, ns, result)
            return
        await ch.insert(TABLE, rows, settings={"async_insert": 0, "wait_for_async_insert": 1})
    # PassStopped and a cancel are BaseExceptions: they still end the pass.
    except Exception as e:  # one namespace's failure must not skip the rest
        # The result names a namespace that raised only in `failed`.
        for recorded in (result.truncated, result.hubs_dropped, result.hub_fraction_used):
            recorded.pop(key, None)
        result.giant[:] = [g for g in result.giant if g != key]
        result.failed.append(key)
        log.warning("entity_communities: %s/%s failed", org, ns, exc_info=True)
        pass_context.note_failure(e, key)
        return
    result.namespaces += 1
    result.rows_written += len(rows)
    result.per_namespace[key] = len(comms)


def largest_share(comms: list[Community]) -> float:
    """Share of the assigned entities in the largest community; 0 for none."""
    total = sum(c.size for c in comms)
    return max((c.size for c in comms), default=0) / total if total else 0.0


def _partition(
    org: str,
    ns: str,
    edges: list[tuple[str, str, float]],
    cfg: EntityCommunitiesConfig,
    result: EntityCommunitiesResult,
    now: datetime,
) -> tuple[list[dict[str, Any]], list[Community]]:
    """Hub drop and propagation, escalated:
    while the largest community holds more than `giant_share` of the
    entities and the fraction is under `hub_drop_max_fraction`, double the
    fraction and partition again from the same edges. A partition where one
    community is most of the graph is not a partition; a fixed fraction that
    parts a conversational graph fuses a code corpus."""
    key = f"{org}/{ns}"
    start = fraction = float(cfg.hub_drop_fraction)
    ceiling = max(float(cfg.hub_drop_max_fraction), fraction)
    used = start
    hubs: list[str] = []
    while True:
        pass_context.check_stop()  # in the thread: a stopped pass partitions no further
        kept, new_hubs = drop_hubs(edges, fraction)
        if fraction > start and len(new_hubs) == len(hubs):
            break  # the step dropped no further hub: the partition is the same
        hubs, used = new_hubs, fraction
        rows, comms = rows_for_namespace(
            org, ns, kept, computed_at=now, max_iterations=cfg.max_iterations
        )
        share = largest_share(comms)
        if cfg.giant_share <= 0 or share <= cfg.giant_share or fraction >= ceiling:
            break
        fraction = min(fraction * 2 if fraction > 0 else ceiling, ceiling)
    fraction = used
    if hubs:
        result.hubs_dropped[key] = hubs
    if not hubs:
        # Too small for one hub at any fraction: one cluster
        # is its partition, nothing escalated and nothing to report.
        return rows, comms
    if fraction != start:
        result.hub_fraction_used[key] = fraction
        log.info(
            "entity_communities: %s fused at hub fraction %g; partitioned at %g "
            "(%d hubs, largest community %.1f%% of %d entities)",
            key,
            cfg.hub_drop_fraction,
            fraction,
            len(hubs),
            share * 100,
            len(rows),
        )
    if cfg.giant_share > 0 and share > cfg.giant_share:
        result.giant.append(key)
        log.info(
            "entity_communities: %s still fused at hub fraction %g "
            "(largest community %.1f%% of %d entities); written as is",
            key,
            fraction,
            share * 100,
            len(rows),
        )
    return rows, comms


# ------------------------------------------------------------------- readers


async def fetch_communities(
    ch: _CHClient, *, org: str, namespace: str, top_n: int = 12, members_per: int = 8
) -> list[dict[str, Any]]:
    """Largest communities of the latest pass with their top members
    (degree-descending). Empty when the worker has never run.

    Two statements, no FINAL. A pass writes one row per entity at one `computed_at`, so
    `computed_at = latest` is already one row per entity — FINAL would only merge every
    pass's rows first (tens of thousands of rows read for a dozen communities). The
    first statement ranks community ids by size on two small columns; the second reads
    the members of the ids it keeps."""
    ids = await ch.query_all(
        """
        WITH (
            SELECT max(computed_at) FROM loom.entity_communities
            WHERE org = {org:String} AND namespace = {ns:String} AND level = 0
        ) AS latest
        SELECT community_id, any(size) AS size, latest AS computed_at
        FROM loom.entity_communities
        WHERE org = {org:String} AND namespace = {ns:String} AND level = 0
          AND computed_at = latest
        GROUP BY community_id
        ORDER BY size DESC, community_id ASC
        LIMIT {lim:UInt32}
        """,
        params={"org": org, "ns": namespace, "lim": int(top_n)},
    )
    if not ids:
        return []
    latest = ids[0].get("computed_at")
    order = [int(r["community_id"]) for r in ids]
    members = await ch.query_all(
        """
        SELECT community_id, any(label) AS label, any(size) AS size,
               arraySlice(arrayMap(x -> x.2, arrayReverseSort(x -> x.1,
                   groupArray((degree, entity)))), 1, {mp:UInt32}) AS top_entities
        FROM loom.entity_communities
        WHERE org = {org:String} AND namespace = {ns:String} AND level = 0
          AND computed_at = {latest:DateTime}
          AND community_id IN {ids:Array(UInt32)}
        GROUP BY community_id
        """,
        params={
            "org": org,
            "ns": namespace,
            "mp": int(members_per),
            "latest": latest,
            "ids": order,
        },
    )
    by_id = {int(r["community_id"]): r for r in members}
    out: list[dict[str, Any]] = []
    for cid in order:
        r = by_id.get(cid)
        if r is None:
            continue
        out.append(
            {
                "community_id": cid,
                "label": str(r["label"] or ""),
                "size": int(r["size"] or 0),
                "top_entities": [str(e) for e in (r["top_entities"] or [])],
                "computed_at": latest,
            }
        )
    return out


async def community_assignment(
    ch: _CHClient, *, org: str, namespaces: list[str], entities: list[str]
) -> dict[str, int | None]:
    """entity -> community id (latest pass, first namespace that knows the
    entity). Entities the graph has not clustered map to None."""
    if not entities:
        return {}
    rows = await ch.query_all(
        """
        SELECT entity, community_id
        FROM loom.entity_communities FINAL
        WHERE org = {org:String} AND namespace IN {nss:Array(String)} AND level = 0
          AND entity IN {ents:Array(String)}
          AND (namespace, computed_at) IN (
              SELECT namespace, max(computed_at) FROM loom.entity_communities
              WHERE org = {org:String} AND namespace IN {nss:Array(String)} AND level = 0
              GROUP BY namespace
          )
        ORDER BY namespace
        """,
        params={"org": org, "nss": list(namespaces), "ents": list(entities)},
    )
    out: dict[str, int | None] = {e: None for e in entities}
    for r in rows:
        e = str(r["entity"])
        if out.get(e) is None:
            out[e] = int(r["community_id"])
    return out
