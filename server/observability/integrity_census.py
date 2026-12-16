"""The integrity census: invariants of the stored data that read 0 unless a write path or a
repair is broken, and the embed backlog (docs/operations/monitoring.md, "Integrity
invariants").

The census walks every org on the process that holds the census lease, one bounded step per
`otel_invariants_step_s`. A step reads one slice of `repair_slice_rows` memory keys of one
org (the repair walks' slice bound): the memory and vector counts of the keys it holds, and
the namespace counts of the namespaces whose last key it holds. Every statement fixes the
org and bounds its key or namespace range, so a step reads the memory rows its slice holds,
not what the deployment holds. Entity edges, chunks and retired ingestions are read only in
the namespaces its slice spans whole with no memory row or ends with no live memory. In
each such namespace it reads all the edges and chunks, so a step whose slice spans a
knowledge collection reads the whole collection. A new walk starts once
`otel_invariants_probe_s` has passed since the last one started.

The walk is kept in `loom.worker_status` under WORKER, one row a step: where it stands, the
running totals of the walk in progress and the totals and duration of the last finished
walk. A restart, a deploy or a lease move goes on from the last row. The row never names a
user, session or memory key, which would outlive an erasure of that user: a resumed walk
finds its key again as its agent's `passed`-th, as the repair walks do.
"""

from __future__ import annotations

import json
import logging
import time
from dataclasses import asdict, dataclass, field
from typing import Any

from server.core import pg
from server.observability.instance import stamps
from server.observability.state_inputs import SliceKey, state_inputs
from server.settings import settings

log = logging.getLogger(__name__)

WORKER = "integrity_census"

# Read by the slice statement, in its column order. The first seven are per memory
# identity, so a slice holds every row of the identities it covers on both tables; the two
# registry counts are per namespace, taken in the slice that holds its last key.
SLICE_COUNTS = (
    "embed_pending",
    "divergent_entities",
    "orphan_vectors",
    "dim0_with_vector",
    "tombstone_status_drift",
    "active_past_valid_to",
    "high_with_embedding",
    "live_ns_unregistered",
    "live_rows_unregistered",
)
COUNTS = (*SLICE_COUNTS, "orphan_graph_namespaces")

# Parallel FINAL splits intersecting part ranges into layers and reads the granules at
# every layer boundary again: 1.3-1.5x the rows on unmerged parts, measured. Off, a FINAL
# reads each row once; the result is the same, the read is only less parallel.
FINAL_SINGLE_PASS = "split_intersecting_parts_ranges_into_layers_final = 0"

# The census's next org: the least org above {after} that holds memory, vectors or entity
# edges, with no admission or filter, so a suspended org and an org whose memory is all
# erased while its vectors or edges remain are walked too. Each arm reads one key.
NEXT_ORG_SQL = """
SELECT org FROM (
    (SELECT org FROM loom.memory WHERE org > {after:String} ORDER BY org LIMIT 1)
    UNION ALL
    (SELECT org FROM loom.memory_embeddings WHERE org > {after:String} ORDER BY org LIMIT 1)
    UNION ALL
    (SELECT org FROM loom.entity_edges WHERE org > {after:String} ORDER BY org LIMIT 1)
)
ORDER BY org LIMIT 1
"""


def slice_sql(where: str, *, bounded_below: bool, bounded_above: bool) -> str:
    """The counts of one slice of an org's memory keys, `where` its key range on both
    tables (` AND org = ... AND ...`). `bounded_below` and `bounded_above` say whether the
    range starts after a key and ends at one, in the namespaces bound as `{ns_lo}` and
    `{ns_hi}`.

    The rows are grouped by the full tenancy identity (org, namespace, agent, user_id,
    session_id, memory_key): the same memory_key under two agents, users or sessions is
    two memories. loom.memory_embeddings sorts scope and model between the session and the
    memory key, so the range prunes its index by the five-column prefix and filters the
    rest. The per-invariant statements the CLIs run (`integrity-repair`,
    `erasure-re-verify`, the namespace census) are their own, and an integration test
    holds a finished walk's totals equal to them.

    A namespace is counted in the slice that holds its last key. The namespace of the
    upper key may go on into the next slice: its live rows so far come back as
    `open_live`, and the next slice adds them back as `{open_live}` for `{ns_lo}`.
    `emptied` lists the closed namespaces with memory rows and none live, for `graph_sql`.
    """
    carry = ""
    if bounded_below:
        carry = """
            UNION ALL
            SELECT {ns_lo:String}, 0, 0, 0, 0, 0, 0, 0, {open_live:UInt64}, 1"""
    closes = "namespace != {ns_hi:String}" if bounded_above else "1"
    registry = " AND namespace >= {ns_lo:String}" if bounded_below else ""
    if bounded_above:
        registry += " AND namespace <= {ns_hi:String}"
    return f"""
        SELECT
            -- Memories that search should find and cannot: live rows of an embedded
            -- type and sensitivity (the memory plane's `is_embedded`) with no live
            -- vector, whether an `embedding_dim = 0` row waits or no embedding row
            -- exists. Episodic, profile and `high` rows never get a vector.
            sum(n_pending) AS embed_pending,
            -- INVARIANTS, not levels: 0 is the only right reading for every one below.
            -- A live vector whose sorted entities differ from its live memory's.
            sum(n_div) AS divergent_entities,
            -- A live vector whose memory is gone: a search hit that resolves to nothing.
            sum(n_orphan_vec) AS orphan_vectors,
            -- A live vector row with `embedding_dim = 0` and a vector (never returned); a
            -- tombstoned memory whose status is not `tombstoned`; an active memory past
            -- its own `valid_to`; a live `high` memory with a live embedding row.
            sum(n_dim0_vec) AS dim0_with_vector,
            sum(n_drift) AS tombstone_status_drift,
            sum(n_past) AS active_past_valid_to,
            sum(n_high_emb) AS high_with_embedding,
            -- Registry census: live memory in a namespace with no loom.namespaces row.
            countIf(closes AND live > 0 AND NOT registered) AS live_ns_unregistered,
            sumIf(live, closes AND NOT registered) AS live_rows_unregistered,
            groupArrayIf(namespace, closes AND has_m AND live = 0) AS emptied,
            sumIf(live, NOT closes) AS open_live
        FROM (
            SELECT namespace,
                   sum(pending) AS n_pending, sum(div) AS n_div,
                   sum(orphan_vec) AS n_orphan_vec, sum(dim0_vec) AS n_dim0_vec,
                   sum(drift) AS n_drift, sum(past) AS n_past, sum(high_emb) AS n_high_emb,
                   sum(m_live) AS live, max(m_any) AS has_m, {closes} AS closes,
                   namespace IN (
                       SELECT namespace FROM loom.namespaces
                       WHERE org = {{org:String}}{registry}) AS registered
            FROM (
                SELECT namespace, pending, div, orphan_vec, dim0_vec, drift, past,
                       high_emb, m_live, m_any
                FROM (
                    SELECT org, namespace, agent, user_id, session_id, memory_key,
                           sum(is_m AND live) AS m_live, max(is_m) AS m_any,
                           sum(is_m AND NOT live AND st != 'tombstoned') AS drift,
                           sum(is_m AND live AND st = 'active' AND valid_to IS NOT NULL
                               AND assumeNotNull(valid_to) < now()) AS past,
                           sum(is_e AND dim > 0) AS e_vec,
                           sum(is_e AND dim = 0 AND vlen > 0) AS dim0_vec,
                           if(m_live > 0,
                              arrayCount(x -> x != anyIf(ents, is_m), groupArrayIf(ents, is_e)),
                              0) AS div,
                           if(m_live = 0, e_vec, 0) AS orphan_vec,
                           if(e_vec = 0, sum(is_m AND live AND embeds), 0) AS pending,
                           if(m_live > 0 AND maxIf(high, is_m) = 1, countIf(is_e), 0) AS high_emb
                    FROM (
                        -- Every memory row after FINAL (the drift count reads the
                        -- tombstoned ones) and the live vector rows. `entities` is an
                        -- unordered set: both sides arraySort()ed. `embedding.size0` is
                        -- length(embedding) without reading the vectors.
                        SELECT org, namespace, agent, user_id, session_id, memory_key,
                               1 AS is_m, 0 AS is_e,
                               tombstoned_at IS NULL AS live, toString(status) AS st,
                               valid_to, sensitivity = 'high' AS high,
                               memory_type NOT IN {{unembedded:Array(String)}}
                                   AND sensitivity != 'high' AS embeds,
                               arraySort(entities) AS ents, 0 AS dim, 0 AS vlen
                        FROM loom.memory FINAL
                        WHERE 1{where}
                        UNION ALL
                        SELECT org, namespace, agent, user_id, session_id, memory_key,
                               0, 1, 1, '', NULL, 0, 0, arraySort(entities),
                               embedding_dim, embedding.size0
                        FROM loom.memory_embeddings FINAL
                        WHERE tombstoned_at IS NULL{where}
                    )
                    GROUP BY org, namespace, agent, user_id, session_id, memory_key
                ){carry}
            )
            GROUP BY namespace
        )
        SETTINGS {FINAL_SINGLE_PASS}
    """


def graph_sql(gap: str) -> str:
    """How many namespaces of one slice hold entity edges and neither live memory nor live
    chunks. The candidates are the namespaces with edges that the slice closed with memory
    rows and none live (`{emptied}`), and those in its gap with no memory row at all. The
    gap (`gap`, a condition on `namespace`, "0" for none) is the namespaces strictly
    between the namespaces of the slice's bounding keys, so the gaps of an org's slices
    hold each namespace without memory once. Its memory rows are the slice's own; the
    memory filter prunes the edge read, so edges, chunks and retired ingestions are read
    only in the candidates, and all of a candidate's are read. The candidates are a
    scalar subquery, which ClickHouse runs once; a `WITH name AS (subquery)` runs at
    every use."""
    live = state_inputs().live_chunk_sql("candidates")
    return f"""
        WITH (
            SELECT groupUniqArray(namespace) FROM loom.entity_edges
            WHERE org = {{org:String}}
              AND (namespace IN {{emptied:Array(String)}}
                   OR ({gap} AND namespace NOT IN (
                       SELECT namespace FROM loom.memory WHERE org = {{org:String}} AND {gap})))
        ) AS candidates
        SELECT length(candidates) - uniqExact(namespace) FROM loom.chunks
        WHERE org = {{org:String}} AND has(candidates, namespace) AND {live}
    """


def _gap(after: SliceKey | None, upto: SliceKey | None) -> str:
    """`graph_sql`'s gap for a slice from `after` to `upto`; "0" when both keys are in one
    namespace, which leaves none between them."""
    if after is not None and upto is not None and after[0] == upto[0]:
        return "0"
    bounds = []
    if after is not None:
        bounds.append("namespace > {ns_lo:String}")
    if upto is not None:
        bounds.append("namespace < {ns_hi:String}")
    return " AND ".join(bounds) or "1"


# The walk's state: the newest row of WORKER whichever process wrote it. Only the version
# column is read across the worker's rows, and the detail of the one row that has it.
STATE_SQL = f"""
SELECT detail FROM loom.worker_status
WHERE worker = '{WORKER}'
  AND version = (SELECT max(version) FROM loom.worker_status WHERE worker = '{WORKER}')
LIMIT 1
"""


@dataclass
class Walk:
    """Where the walk that began at `started` (Unix seconds) stands: in `org`, None once
    the walk ended. `agent` is the namespace and agent of the last memory key read (None:
    none of the org's yet), `passed` counts the agent's keys up to it and `live` the live
    memory rows read so far in its namespace. `totals` sums the walk so far; `last` and
    `last_seconds` are the totals and the duration of the last finished walk."""

    started: int
    org: str | None = None
    agent: tuple[str, str] | None = None
    passed: int = 0
    live: int = 0
    totals: dict[str, int] = field(default_factory=dict)
    last: dict[str, int] | None = None
    last_seconds: int | None = None


def _text(walk: Walk) -> str:
    return json.dumps(asdict(walk), ensure_ascii=False, separators=(",", ":"))


def _parse(text: str) -> Walk | None:
    """The walk `text` holds; None for no walk, or a text `_text` did not write."""
    if not text:
        return None
    try:
        walk = Walk(**json.loads(text))
        if walk.agent is not None:
            namespace, agent = walk.agent
            walk.agent = (str(namespace), str(agent))
        return walk
    except (ValueError, TypeError) as e:
        log.warning("integrity census: walk state not readable (%s); a new walk starts", e)
        return None


@dataclass
class _Held:
    """What this process last wrote, with the exact memory key it reached, which the row
    does not hold; and when it last took a step."""

    text: str | None = None
    key: SliceKey | None = None
    stepped_at: float = 0.0
    walk: Walk | None = None


_HELD = _Held()


def forget() -> None:
    """Drop what this process holds of the walk: it no longer holds the census lease."""
    global _HELD
    _HELD = _Held()


def _key(row: Any) -> SliceKey:
    namespace, agent, user_id, session_id, memory_key = (str(v) for v in row)
    return (namespace, agent, user_id, session_id, memory_key)


def _first_row(client: Any, sql: str, params: dict[str, Any]) -> Any:
    rows = client.query(sql, parameters=params).result_rows
    return rows[0] if rows else None


def _next_org(client: Any, after: str) -> str | None:
    row = _first_row(client, NEXT_ORG_SQL, {"after": after})
    return str(row[0]) if row else None


def _add(walk: Walk, names: tuple[str, ...], row: Any) -> None:
    for name, value in zip(names, row, strict=True):
        walk.totals[name] = walk.totals.get(name, 0) + int(value or 0)


def _finish(walk: Walk, now: int) -> None:
    walk.last = {name: walk.totals.get(name, 0) for name in COUNTS}
    walk.last_seconds = max(now - walk.started, 0)
    walk.totals, walk.org = {}, None


def _resume_key(client: Any, walk: Walk, text: str) -> SliceKey | None:
    """The memory key the walk's next slice starts after. This process's own key when the
    row is the one it wrote; else the agent's `passed`-th key, or the agent's start when
    the agent has fewer keys now."""
    if walk.agent is None:
        return None
    if text == _HELD.text:
        return _HELD.key
    org = str(walk.org)
    namespace, agent = walk.agent
    if walk.passed > 0:
        params = {"org": org, "ns": namespace, "agent": agent, "skip": walk.passed - 1}
        row = _first_row(client, state_inputs().memory_key_slices.AGENT_KEY_AT_SQL, params)
        if row is not None:
            return _key(row)
    walk.passed = 0
    return (namespace, agent, "", "", "")


def _slice_step(client: Any, walk: Walk, text: str, now: int) -> SliceKey | None:
    """Read the org's next slice of memory keys; returns the last key it read. Past the
    org's last slice, move to the next org, or end the walk, and return None."""
    slices = state_inputs().memory_key_slices
    org = str(walk.org)
    after = _resume_key(client, walk, text)
    params: dict[str, Any] = {}
    row = _first_row(
        client, slices.slice_end_sql(org, after, settings.repair_slice_rows, params), params
    )
    upto = _key(row) if row is not None else None
    bounds: dict[str, Any] = {}
    if after is not None:
        bounds["ns_lo"] = after[0]
    if upto is not None:
        bounds["ns_hi"] = upto[0]
    params = {"org": org, "unembedded": list(state_inputs().unembedded_memory_types), **bounds}
    if after is not None:
        params["open_live"] = walk.live
    where = slices.slice_bounds_where(org, after, upto, params)
    sql = slice_sql(where, bounded_below=after is not None, bounded_above=upto is not None)
    *counts, emptied, live = client.query(sql, parameters=params).result_rows[0]
    if pg.enabled() and counts[-2]:
        counts = _registered_again(client, sql, params, counts)
    _add(walk, SLICE_COUNTS, counts)
    gap = _gap(after, upto)
    if gap != "0" or emptied:
        params = {"org": org, "emptied": list(emptied), **bounds}
        graph = client.query(graph_sql(gap), parameters=params).result_rows[0]
        _add(walk, ("orphan_graph_namespaces",), graph)
    if upto is None:
        walk.org = _next_org(client, org)
        walk.agent, walk.passed, walk.live = None, 0, 0
        if walk.org is None:
            _finish(walk, now)
        return None
    params = {}
    row = _first_row(client, slices.agent_keys_through_sql(org, after, upto, params), params)
    passed = int(row[0]) if row is not None else 0
    if after is not None and after[:2] == upto[:2]:
        passed += walk.passed
    walk.agent, walk.passed, walk.live = (upto[0], upto[1]), passed, int(live)
    return upto


def _registered_again(
    client: Any, sql: str, params: dict[str, Any], counts: list[Any]
) -> list[Any]:
    """`counts` with the registry counts read again once a mirror delivery under way has
    had `pg_mirror_wait_s` to land: the gauges' client reads the registry's mirror outside
    the guard, and a namespace registered a moment ago is not unregistered. A name stays
    counted when both reads count it."""
    time.sleep(float(settings.pg_mirror_wait_s))
    again = client.query(sql, parameters=params).result_rows[0]
    first, end = len(SLICE_COUNTS) - 2, len(SLICE_COUNTS)
    lower = (min(a, b) for a, b in zip(counts[first:], again[first:end], strict=True))
    return [*counts[:first], *lower]


# One row a step. Its times and version are the server's clock: the gauges' client does
# not go through ch.py, and would read a naive datetime as the host's local time.
STORE_SQL = f"""
INSERT INTO loom.worker_status (pass_id, worker, instance_label, process, build_commit,
                                pass_started, pass_finished, status, interval_s, detail,
                                version)
SELECT generateUUIDv4(), '{WORKER}', {{instance_label:String}}, {{instance:String}},
       {{build_commit:String}}, now64(3), now64(3), 'ok', {{interval_s:Float32}},
       {{detail:String}}, toUInt64(toUnixTimestamp64Nano(now64(9)))
"""


def _store(client: Any, walk: Walk, key: SliceKey | None) -> None:
    text = _text(walk)
    # The row that ends a walk is the last until the next walk starts: its interval tells
    # the workers' status page to wait that long before it calls the census stalled.
    interval = settings.otel_invariants_step_s
    if walk.org is None:
        interval = max(interval, settings.otel_invariants_probe_s)
    params = {**stamps(), "interval_s": interval, "detail": text}
    client.command(STORE_SQL, parameters=params)
    _HELD.text, _HELD.key, _HELD.walk = text, key, walk


def step(client: Any) -> Walk | None:
    """Take the walk's next step, from the newest stored state, and store where it stands;
    start a new walk once the last one started `otel_invariants_probe_s` ago. Returns the
    walk, None while there has never been one."""
    row = _first_row(client, STATE_SQL, {})
    text = str(row[0]) if row is not None and row[0] else ""
    walk = _parse(text)
    now = int(time.time())
    if walk is None or walk.org is None:
        if walk is not None and now - walk.started < settings.otel_invariants_probe_s:
            _HELD.walk = walk
            return walk
        walk = Walk(
            started=now,
            last=walk.last if walk else None,
            last_seconds=walk.last_seconds if walk else None,
        )
        walk.org = _next_org(client, "")
        if walk.org is None:
            _finish(walk, now)
            _store(client, walk, None)
            return walk
    key = _slice_step(client, walk, text, now)
    _store(client, walk, key)
    return walk


def step_when_due(client: Any) -> Walk | None:
    """The walk as this process last saw it, after a step when `otel_invariants_step_s`
    has passed since its last one. A failed step keeps that walk: the next refresh tries
    again."""
    now_m = time.monotonic()
    if _HELD.stepped_at and now_m - _HELD.stepped_at < settings.otel_invariants_step_s:
        return _HELD.walk
    ended = _HELD.walk
    if ended is not None and ended.org is None:
        if time.time() - ended.started < settings.otel_invariants_probe_s:
            return ended  # the next walk is not due: no read until it is
    _HELD.stepped_at = now_m
    try:
        return step(client)
    except Exception as e:  # noqa: BLE001 — a failed census step must not drop the fast readings
        log.warning("integrity census: step failed (%s: %s)", type(e).__name__, str(e)[:200])
        return _HELD.walk


def readings(walk: Walk | None) -> dict[str, int]:
    """The gauges' readings. Each invariant reads the greater of the last walk's total and
    the running one, so a breach shows on the step that finds it; the embed backlog drains,
    so it reads the last walk's. Before the first walk finishes, a count reads only once it
    is above 0: never a 0 the census has not read."""
    if walk is None:
        return {}
    out: dict[str, int] = {}
    for name in COUNTS:
        running = walk.totals.get(name, 0)
        if walk.last is None:
            if running > 0:
                out[name] = running
        elif name == "embed_pending":
            out[name] = walk.last.get(name, 0)
        else:
            out[name] = max(walk.last.get(name, 0), running)
    if walk.last_seconds is not None:
        out["census_walk_seconds"] = walk.last_seconds
    return out
