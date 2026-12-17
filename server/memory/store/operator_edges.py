"""Reads over `loom.operator_edges` for the bundle and for upstream notes.

The table is `ReplacingMergeTree(created_at)` keyed
`(org, namespace, from_key, to_key, relation)`, so a namespace's live edges
are one keyed range read, and the same tuple is the keyset cursor. The
`memory.export_evidence kind=edges` handler reads through here. The writers
(`memory.link`, the digest chain, trajectory notes) insert in their own modules.

The table is partitioned by the month of `created_at`; a `FINAL` read merges an edge's
rows across the partitions, so a re-link or a tombstone written in a later month reads
as the edge's last write. The edge reads out of keys (`counted_edges`,
`watched_edge_rows`, `edge_rows_out`) also read the tombstones and keep each edge's newest
row themselves.

The worklist walks a namespace's watched edges in windows of edge rows in key order
(`window_end`, then `counted_edge_window`), and `memory.health` asks first whether the
namespace holds one at all (`any_counted_edge`).

A hypothesis's status is derived from every evidence edge into it (`evidence_into`), and
the hypotheses an experiment assesses are found from the edges out of it
(`edge_rows_out`): both read a slice of keys at a time and each slice page by page on the
sort key, so no status is derived from part of a key's edges and no hypothesis is missed.

An accepted link suggestion is written only when its edge is not live already
(`live_between`): writing a live watched edge again would settle its note.
"""

from __future__ import annotations

from collections.abc import Collection, Sequence
from typing import Any, Final

from server.core.ch_params import chunks
from server.core.datetimes import as_aware_utc
from server.core.repo_base import _CHClient, _default_client, query_all_sliced
from server.memory.domain.record_kinds import EVIDENCE_RELATIONS
from server.memory.domain.upstream import WATCHED, Edge

EDGE_COLS = "from_key, to_key, relation, confidence, explanation, created_at"


async def list_live(
    org: str,
    namespace: str,
    *,
    limit: int,
    after: tuple[str, str, str] | None = None,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """Up to `limit` live edges of the namespace ordered by the table key,
    starting strictly after the `(from_key, to_key, relation)` cursor."""
    ch = ch or _default_client()
    params: dict[str, Any] = {"org": org, "ns": namespace, "lim": int(limit)}
    where = ["org = {org:String}", "namespace = {ns:String}", "tombstoned_at IS NULL"]
    if after is not None:
        where.append(
            "(from_key, to_key, relation) > ({c_from:String}, {c_to:String}, {c_rel:String})"
        )
        params["c_from"], params["c_to"], params["c_rel"] = after
    return await ch.query_all(
        f"""
        SELECT {EDGE_COLS}
        FROM loom.operator_edges FINAL
        WHERE {" AND ".join(where)}
        ORDER BY from_key ASC, to_key ASC, relation ASC
        LIMIT {{lim:UInt32}}
        """,
        params=params,
    )


# The watched edges out of a key list, a primary-key range per `from_key`. Under FINAL a
# tombstone and a re-link in one second read as the last insert; `argMax` would skip a
# NULL `tombstoned_at`.
_WATCHED_EDGES_SQL = """
        SELECT from_key, to_key, relation, created_at, author, run_id, tombstoned_at, declared_at
        FROM loom.operator_edges FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND from_key IN {keys:Array(String)}
          AND relation IN {watched:Array(String)}
        """


def _newest(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each edge's newest row."""
    newest: dict[tuple[str, str, str], dict[str, Any]] = {}
    for r in rows:
        key = (str(r["from_key"]), str(r["to_key"]), str(r["relation"]))
        if key not in newest or r["created_at"] >= newest[key]["created_at"]:
            newest[key] = r
    return list(newest.values())


def as_edge(r: dict[str, Any]) -> Edge:
    """An `operator_edges` row as the upstream rule reads it."""
    return Edge(
        from_key=str(r["from_key"]),
        to_key=str(r["to_key"]),
        relation=str(r["relation"]),
        written_at=as_aware_utc(r["created_at"]),
        author=str(r["author"] or ""),
        run_id=str(r["run_id"] or "-"),
        tombstoned=r["tombstoned_at"] is not None,
        declared=as_aware_utc(r["declared_at"]),
    )


async def counted_edges(
    org: str, namespace: str, from_keys: Sequence[str], *, ch: _CHClient | None = None
) -> list[Edge]:
    """The live `depends_on` and `derived_from` edges out of `from_keys`, each as its newest
    row; a run reflection's included (`upstream.counted` tells it apart)."""
    if not from_keys:
        return []
    params = {
        "org": org,
        "ns": namespace,
        "keys": sorted(set(from_keys)),
        "watched": sorted(WATCHED),
    }
    rows = await query_all_sliced(ch or _default_client(), _WATCHED_EDGES_SQL, params, "keys")
    return [e for e in map(as_edge, _newest(rows)) if not e.tombstoned]


async def watched_edge_rows(
    org: str,
    namespace: str,
    from_key: str,
    *,
    relations: Collection[str] = WATCHED,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The newest row of each edge of `relations` (`depends_on` and `derived_from` unless
    named) out of `from_key`, with every stored column, tombstones included: for an edge
    write that copies a stored edge (a re-affirm, a re-point, a move)."""
    return await edge_rows_out(org, namespace, [from_key], relations=relations, ch=ch)


# The live watched edges into a key list: `to_key` has a bloom index.
_EDGES_INTO_SQL = """
        SELECT from_key, to_key, relation, created_at, author, run_id, tombstoned_at, declared_at
        FROM loom.operator_edges FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND to_key IN {keys:Array(String)}
          AND relation IN {watched:Array(String)}
          AND tombstoned_at IS NULL
        """


async def edges_into(
    org: str, namespace: str, to_keys: Sequence[str], *, ch: _CHClient | None = None
) -> list[Edge]:
    """The live `depends_on` and `derived_from` edges into `to_keys`; a run reflection's
    included (`upstream.counted` tells it apart)."""
    if not to_keys:
        return []
    params = {
        "org": org,
        "ns": namespace,
        "keys": sorted(set(to_keys)),
        "watched": sorted(WATCHED),
    }
    rows = await query_all_sliced(ch or _default_client(), _EDGES_INTO_SQL, params, "keys")
    return [as_edge(r) for r in rows]


# The `from_key` of the edge row `rows` past `after`, whatever its relation, read in key
# order with no FINAL: where a window of the namespace's edge rows ends.
_WINDOW_END_SQL = """
        SELECT from_key FROM loom.operator_edges
        WHERE org = {org:String} AND namespace = {ns:String} AND from_key > {after:String}
        ORDER BY from_key, to_key, relation
        LIMIT 1 OFFSET {rows:UInt32}
        """


async def window_end(
    org: str, namespace: str, *, after: str, rows: int, ch: _CHClient | None = None
) -> str | None:
    """The `from_key` of the edge row `rows` past `after`, so a window `(after, end]` holds
    at most `rows` edge rows plus that key's others; None when fewer rows are left."""
    found = await (ch or _default_client()).query_all(
        _WINDOW_END_SQL, {"org": org, "ns": namespace, "after": after, "rows": int(rows)}
    )
    return str(found[0]["from_key"]) if found else None


# The counted edges of one window of `from_key`s. A LIMIT would not bound it: FINAL over
# the month partitions reads the whole key range before it limits, so the range is.
_WINDOW_SQL = """
        SELECT from_key, to_key, relation, created_at, author, run_id, tombstoned_at, declared_at
        FROM loom.operator_edges FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND from_key > {after:String}/*end*/
          AND relation IN {watched:Array(String)}
          AND tombstoned_at IS NULL
          AND from_key != concat('reflection:', run_id)
        """


async def counted_edge_window(
    org: str, namespace: str, *, after: str, end: str | None, ch: _CHClient | None = None
) -> list[Edge]:
    """The live counted edges whose `from_key` is past `after` and, with an `end`, at or
    before it: a run reflection's left out."""
    params: dict[str, Any] = {
        "org": org,
        "ns": namespace,
        "after": after,
        "watched": sorted(WATCHED),
    }
    bound = ""
    if end is not None:
        bound, params["end"] = " AND from_key <= {end:String}", end
    rows = await (ch or _default_client()).query_all(_WINDOW_SQL.replace("/*end*/", bound), params)
    return [as_edge(r) for r in rows]


# Whether the namespace holds a counted edge. `relation` is LowCardinality, so the
# PREWHERE reads a byte or two a row and the read stops at the first counted edge. No
# FINAL: a false is exact, and a true may come from a tombstoned edge's older row a merge
# has not replaced yet, which only costs the caller its bounded count.
_ANY_COUNTED_SQL = """
        SELECT 1 AS found FROM loom.operator_edges
        PREWHERE org = {org:String} AND namespace = {ns:String}
          AND relation IN {watched:Array(String)}
        WHERE tombstoned_at IS NULL AND from_key != concat('reflection:', run_id)
        LIMIT 1
        """


async def any_counted_edge(org: str, namespace: str, *, ch: _CHClient | None = None) -> bool:
    """Whether the namespace may hold a counted edge: False only when it holds none."""
    found = await (ch or _default_client()).query_all(
        _ANY_COUNTED_SQL, {"org": org, "ns": namespace, "watched": sorted(WATCHED)}
    )
    return bool(found)


EDGE_PAGE: Final = 1000  # not a setting: edge rows a page
EDGE_KEYS: Final = 100  # not a setting: keys a slice, and the most keys one recompute takes

# A page's start: past the cursor `(af, at, ar)` on the sort key. The first term lets the
# primary key skip what lies before the cursor.
_AFTER = (
    "AND from_key >= {af:String} "
    "AND (from_key, to_key, relation) > ({af:String}, {at:String}, {ar:String})"
)

# A page of the live evidence edges into a key slice (`to_key` has a bloom index).
_EVIDENCE_INTO_SQL = f"""
        SELECT from_key, to_key, relation, created_at, declared_at, author, run_id,
               tombstoned_at
        FROM loom.operator_edges FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND to_key IN {{keys:Array(String)}}
          AND relation IN {{relations:Array(String)}}
          AND tombstoned_at IS NULL {_AFTER}
        ORDER BY from_key, to_key, relation
        LIMIT {{page:UInt32}}
        """


# A page of every stored column of the edges of `relations` out of a key slice, tombstones
# included, with every column `ops.edge_row` writes, so a copy of a stored edge spreads its
# row.
_EDGE_ROWS_OUT_SQL = f"""
        SELECT from_key, to_key, relation, label, explanation, evidence, confidence, weight,
               author, run_id, created_at, tombstoned_at, declared_at
        FROM loom.operator_edges FINAL
        WHERE org = {{org:String}} AND namespace = {{ns:String}}
          AND from_key IN {{keys:Array(String)}}
          AND relation IN {{relations:Array(String)}} {_AFTER}
        ORDER BY from_key, to_key, relation
        LIMIT {{page:UInt32}}
        """


async def _paged(
    ch: _CHClient, sql: str, params: dict[str, Any], keys: Sequence[str]
) -> list[dict[str, Any]]:
    """Every row `sql` reads for `keys`: at most EDGE_KEYS keys a slice, cut further to fit
    one parameter, and each slice a page of EDGE_PAGE rows at a time from the cursor at the
    last page's last edge, until a page comes back short."""
    rows: list[dict[str, Any]] = []
    for start in range(0, len(keys), EDGE_KEYS):
        for part in chunks(keys[start : start + EDGE_KEYS]):
            af, at, ar = "", "", ""
            while True:
                bound = {"keys": part, "af": af, "at": at, "ar": ar, "page": EDGE_PAGE}
                page = await ch.query_all(sql, params | bound)
                rows += page
                if len(page) < EDGE_PAGE:
                    break
                last = page[-1]
                af, at, ar = str(last["from_key"]), str(last["to_key"]), str(last["relation"])
    return rows


async def evidence_into(
    org: str, namespace: str, to_keys: Sequence[str], *, ch: _CHClient | None = None
) -> list[Edge]:
    """Every live evidence edge (`supports`, `validates`, `refutes`, `tests`) into
    `to_keys`, with when it was declared."""
    keys = sorted({k for k in to_keys if k})
    if not keys:
        return []
    params = {"org": org, "ns": namespace, "relations": sorted(EVIDENCE_RELATIONS)}
    rows = await _paged(ch or _default_client(), _EVIDENCE_INTO_SQL, params, keys)
    return [as_edge(r) for r in rows]


async def edge_rows_out(
    org: str,
    namespace: str,
    from_keys: Sequence[str],
    *,
    relations: Collection[str],
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The newest row of each edge of `relations` out of `from_keys`, with every stored
    column, tombstones included: every page, so no edge out of a key is missed."""
    keys = sorted({k for k in from_keys if k})
    if not keys:
        return []
    params = {"org": org, "ns": namespace, "relations": sorted(relations)}
    return _newest(await _paged(ch or _default_client(), _EDGE_ROWS_OUT_SQL, params, keys))


# The live edges among exact triples: the key lists bound the range read, and the tuple
# test keeps only the triples asked, so no limit cuts a live one.
_LIVE_BETWEEN_SQL = """
        SELECT from_key, to_key, relation FROM loom.operator_edges FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND from_key IN {froms:Array(String)} AND to_key IN {tos:Array(String)}
          AND (from_key, to_key, relation) IN {triples:Array(Tuple(String, String, String))}
          AND tombstoned_at IS NULL
        LIMIT {n:UInt32}
        """


async def live_between(
    org: str,
    namespace: str,
    triples: Sequence[tuple[str, str, str]],
    *,
    ch: _CHClient | None = None,
) -> list[dict[str, Any]]:
    """The live edges among the `(from_key, to_key, relation)` triples asked, each as its
    three keys; no statement for none. The triple is the table's key, so FINAL answers at
    most one row a triple."""
    wanted = sorted(set(triples))
    if not wanted:
        return []
    params = {
        "org": org,
        "ns": namespace,
        "froms": sorted({f for f, _, _ in wanted}),
        "tos": sorted({t for _, t, _ in wanted}),
        "triples": wanted,
        "n": len(wanted),
    }
    return await (ch or _default_client()).query_all(_LIVE_BETWEEN_SQL, params)
