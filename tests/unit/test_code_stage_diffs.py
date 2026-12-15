"""The key-diff of each ingest stage takes the rows a file should hold: records that
carry the attributes a diff reads and no other, against the live rows an in-memory
repository returns. In snapshot mode the records are the rows another Loom instance
ships for the path, each at its own commit."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app.index import ingest_reconcile as reconcile
from server.code.app.index.ingest_chunks import ChunkDiff, chunk_row, diff_chunks, rewritten_chunks
from server.code.app.index.ingest_stats import FileIngestStats
from server.code.domain.extract.lang_reference import UNEMBEDDED_BY_DESIGN
from server.code.domain.extract.lang_sql_dialect import CONF_FOLDER, FACET_DIALECT
from server.code.domain.index import path_snapshot as fmt
from server.code.store.index import build_row
from tests.unit.test_code_ingest_stage_scope import _Repo

ORG, NS, PATH, MODEL = "o", "code-ns", "src/a.cpp", "m"
FILE = (ORG, NS, PATH)
_OLD, _NEW = "a" * 40, "b" * 40
# What every write stamps on a row, whatever the row holds.
_STAMPS = ("version", "created_at", "tombstoned_at")


def _columns(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in _STAMPS}


def _row_of(table: str, commit: str, **columns: Any) -> dict[str, Any]:
    """The columns of the row of this file that holds `columns`, written at `commit`."""
    held = {"path": PATH} | columns
    return _columns(build_row(table, org=ORG, namespace=NS, indexed_commit=commit, **held))


def _rows(repo: _Repo, table: str) -> list[dict[str, Any]]:
    return [r for t, rows in repo.inserts if t == table for r in rows]


def _stats() -> FileIngestStats:
    return FileIngestStats(path=PATH)


def _symbol(name: str, start: int, end: int) -> SimpleNamespace:
    named = {"qualified_name": f"DB::{name}", "id": f"id-{name}", "name": name}
    shape = {"kind": "function", "signature": "()", "return_type": "", "doc_comment": ""}
    return SimpleNamespace(**named, **shape, start_line=start, end_line=end)


@pytest.mark.asyncio
async def test_write_symbol_diff_keeps_rewrites_and_tombstones() -> None:
    kept = _symbol("kept", 1, 3)
    symbols = [kept, _symbol("moved", 5, 8), _symbol("gone", 10, 12)]
    first, stats = _Repo(), _stats()
    assert await reconcile.write_symbol_diff(first, *FILE, symbols, _OLD, stats)
    live = {r["symbol_id"]: r for r in _rows(first, "code_symbols")}
    assert list(live) == ["id-kept", "id-moved", "id-gone"]
    held = {k: v for k, v in vars(kept).items() if k != "id"}
    assert _columns(live["id-kept"]) == _row_of("code_symbols", _OLD, symbol_id="id-kept", **held)
    assert (stats.symbols_new, stats.symbols_moved, stats.symbols_tombstoned) == (3, 0, 0)
    assert stats.symbol_names_added == ["kept", "moved", "gone"]

    # an edit above `moved` shifted it one line down, and `gone` left the file
    symbols = [kept, _symbol("moved", 6, 9)]
    repo, stats = _Repo({"code_symbols": list(live.values())}), _stats()
    assert await reconcile.write_symbol_diff(repo, *FILE, symbols, _NEW, stats)
    rewritten, tombstone = _rows(repo, "code_symbols")
    span = {"start_line": 6, "end_line": 9, "indexed_commit": _NEW}
    assert rewritten["tombstoned_at"] is None
    assert _columns(rewritten) == _columns(live["id-moved"] | span)
    assert tombstone["tombstoned_at"] is not None
    assert _columns(tombstone) == _columns(live["id-gone"])
    assert (stats.symbols_new, stats.symbols_moved, stats.symbols_tombstoned) == (1, 1, 1)
    assert stats.symbol_names_added == [] and stats.symbol_names_removed == ["gone"]
    assert stats.symbols_tombstoned_ids == ["id-gone"]
    assert [s["symbol_id"] for s in stats.symbol_summaries] == ["id-kept", "id-moved"]

    # the same symbols over the rows just written: every key is kept
    settled = _Repo({"code_symbols": [live["id-kept"], rewritten]})
    assert not await reconcile.write_symbol_diff(settled, *FILE, symbols, _NEW, _stats())
    assert settled.written() == {}


def _edge(callee: str, line: int) -> SimpleNamespace:
    ends = {"from_symbol_id": "id-caller", "to_symbol_id": f"id-{callee}"}
    names = {"from_qualified_name": "DB::caller", "to_qualified_name": f"DB::{callee}"}
    return SimpleNamespace(edge_kind="calls", path=PATH, line=line, confidence=0.9, **ends, **names)


@pytest.mark.asyncio
async def test_write_edge_diff_inserts_new_keys_and_tombstones_gone_ones() -> None:
    kept, gone, new = _edge("kept", 2), _edge("gone", 3), _edge("new", 4)
    first = _Repo()
    await reconcile.write_edge_diff(first, *FILE, [kept, gone], _OLD, _stats())
    was_kept, was_gone = _rows(first, "code_edges")
    assert _columns(was_kept) == _row_of("code_edges", _OLD, **vars(kept))
    assert _columns(was_gone) == _row_of("code_edges", _OLD, **vars(gone))

    repo, stats = _Repo({"code_edges": [was_kept, was_gone]}), _stats()
    await reconcile.write_edge_diff(repo, *FILE, [kept, new], _NEW, stats)
    # the existing key is not written again: one insert and one tombstone
    inserted, tombstone = _rows(repo, "code_edges")
    assert inserted["tombstoned_at"] is None
    assert _columns(inserted) == _row_of("code_edges", _NEW, **vars(new))
    assert tombstone["tombstoned_at"] is not None
    assert _columns(tombstone) == _columns(was_gone)
    assert (stats.edges_new, stats.edges_tombstoned) == (1, 1)
    assert stats.callee_symbol_ids == ["id-gone", "id-kept", "id-new"]


def _miss(disposition: str, candidates: int) -> SimpleNamespace:
    site = {"callee_name": "helper", "path": PATH, "line": 7, "call_text": "obj.helper"}
    caller = {"from_symbol_id": "id-caller", "from_qualified_name": "DB::caller"}
    return SimpleNamespace(**site, **caller, disposition=disposition, candidates=candidates)


@pytest.mark.asyncio
async def test_write_miss_diff_refreshes_a_changed_verdict_in_place() -> None:
    table = "code_call_sites_unresolved"
    first, stats = _Repo(), _stats()
    unresolved = [_miss("unresolved", 0)]
    await reconcile.write_miss_diff(first, *FILE, unresolved, _OLD, stats, known_empty=True)
    assert first.reads == [], "a path known to hold no live row is not read"
    (live,) = _rows(first, table)
    assert _columns(live) == _row_of(table, _OLD, **vars(unresolved[0]))
    assert (stats.misses_new, stats.misses_refreshed, stats.misses_tombstoned) == (1, 0, 0)

    # two definitions of the name appeared in another file: the same site, another verdict
    repo, stats = _Repo({table: [live]}), _stats()
    await reconcile.write_miss_diff(repo, *FILE, [_miss("ambiguous", 2)], _NEW, stats)
    assert repo.reads == [table]
    (refreshed,) = _rows(repo, table)
    verdict = {"disposition": "ambiguous", "candidates": 2, "indexed_commit": _NEW}
    assert refreshed["tombstoned_at"] is None
    assert _columns(refreshed) == _columns(live | verdict)
    assert (stats.misses_new, stats.misses_refreshed, stats.misses_tombstoned) == (0, 1, 0)

    # the candidate count alone moved: refreshed again
    again, stats = _Repo({table: [refreshed]}), _stats()
    await reconcile.write_miss_diff(again, *FILE, [_miss("ambiguous", 3)], _NEW, stats)
    assert [r["candidates"] for r in _rows(again, table)] == [3]
    assert stats.misses_refreshed == 1

    settled, stats = _Repo({table: [refreshed]}), _stats()
    await reconcile.write_miss_diff(settled, *FILE, [_miss("ambiguous", 2)], _NEW, stats)
    assert settled.written() == {} and stats.misses_refreshed == 0


def _guards(site: int) -> SimpleNamespace:
    conditions = {"guards": ("x > 0",), "guard_kinds": ("if",)}
    sites = {"sites": (site,), "site_callees": (7,), "site_guards": ((0,),)}
    return SimpleNamespace(from_symbol_id="id-caller", path=PATH, **conditions, **sites)


@pytest.mark.asyncio
async def test_write_guard_diff_re_emits_a_changed_record_under_its_key() -> None:
    table = "code_caller_guards"
    first = _Repo()
    await reconcile.write_guard_diff(first, *FILE, [_guards(4)], _OLD, _stats())
    (live,) = _rows(first, table)
    lists = {"guards": ["x > 0"], "guard_kinds": ["if"], "sites": [4], "site_callees": [7]}
    held = lists | {"site_guards": [[0]], "from_symbol_id": "id-caller"}
    assert _columns(live) == _row_of(table, _OLD, **held)

    # the guarded call moved one line down
    repo, stats = _Repo({table: [live]}), _stats()
    await reconcile.write_guard_diff(repo, *FILE, [_guards(5)], _NEW, stats)
    (emitted,) = _rows(repo, table)
    assert emitted["tombstoned_at"] is None
    assert _columns(emitted) == _columns(live | {"sites": [5], "indexed_commit": _NEW})
    assert (stats.guards_new, stats.guards_tombstoned) == (1, 0)

    settled, stats = _Repo({table: [emitted]}), _stats()
    await reconcile.write_guard_diff(settled, *FILE, [_guards(5)], _NEW, stats)
    assert settled.written() == {} and (stats.guards_new, stats.guards_tombstoned) == (0, 0)


def _span(start: int, end: int, doc: tuple[int, ...] = ()) -> dict[str, Any]:
    """The columns a moved chunk takes at `_NEW`."""
    return {
        "start_line": start,
        "end_line": end,
        "kind": "function",
        "doc_lines": list(doc),
        "indexed_commit": _NEW,
    }


def test_diff_chunks_names_new_moved_and_gone() -> None:
    def live(chunk_id: str, start: int, end: int, **kind: str) -> dict[str, Any]:
        return {"chunk_id": chunk_id, "start_line": start, "end_line": end, "version": 1, **kind}

    existing = [
        live("kept", 1, 4, kind="function"),
        live("shifted", 6, 9, kind="function"),
        live("refiled", 11, 20, kind="other"),
        live("unkinded", 22, 23),
        live("gone", 25, 30, kind="function"),
    ]
    spans = [
        ("kept", 1, 4, "function", ()),
        ("fresh", 5, 5, "comment_block", ()),
        ("shifted", 7, 10, "function", ()),
        ("refiled", 11, 20, "function", ()),
        ("unkinded", 22, 23, "other", ()),
    ]
    # `refiled` keeps its span and changes kind; a live row read without a kind takes
    # the chunk's own, so `unkinded` is kept
    assert diff_chunks(existing, spans, _NEW) == ChunkDiff(
        new=[1], moved={"shifted": _span(7, 10), "refiled": _span(11, 20)}, gone=["gone"]
    )
    assert diff_chunks([], spans, _NEW) == ChunkDiff(new=[0, 1, 2, 3, 4], moved={}, gone=[])
    every = ["kept", "shifted", "refiled", "unkinded", "gone"]
    assert diff_chunks(existing, [], _NEW) == ChunkDiff(new=[], moved={}, gone=every)


def test_diff_chunks_re_versions_a_kept_chunk_whose_doc_rows_the_report_adds() -> None:
    # A row written before `doc_lines` existed reads as no doc rows. The parser now
    # reports them for the same bytes, so the row is moved with them -- embedding
    # carried over, nothing re-embedded -- instead of being kept with an empty column.
    existing = [
        {"chunk_id": "doc", "start_line": 2, "end_line": 4, "kind": "function", "version": 1},
        {
            "chunk_id": "same",
            "start_line": 6,
            "end_line": 8,
            "kind": "function",
            "doc_lines": [1, 2],
            "version": 1,
        },
        {
            "chunk_id": "plain",
            "start_line": 10,
            "end_line": 11,
            "kind": "function",
            "version": 1,
        },
    ]
    spans = [
        ("doc", 2, 4, "function", [1, 2]),
        ("same", 6, 8, "function", [1, 2]),
        ("plain", 10, 11, "function", ()),
    ]
    assert diff_chunks(existing, spans, _NEW) == ChunkDiff(
        new=[], moved={"doc": _span(2, 4, (1, 2))}, gone=[]
    )


_UNIT = {"scope": "DB::f", "kind": "function", "start_line": 3, "end_line": 6}
_TEXT = {"content": "int f() { return 1; }", "content_hash": "h", "lexemes": "f return"}
_CONTEXT = {"context_text": "src/a.cpp DB::f", "context_description": "Returns one."}
_CHUNK = (
    _UNIT
    | _TEXT
    | _CONTEXT
    | {
        "context_source": "llm",
        "symbol_ids": ["id-f"],
        "doc_lines": [1, 2],
    }
)


def _chunk_row(
    chunk_id: str, vector: list[float], error: str = "", unembedded: bool = False
) -> dict[str, Any]:
    embed = {"vector": vector, "embed_error": error, "unembedded": unembedded}
    row = {"chunk_id": chunk_id, "indexed_commit": _OLD}
    return chunk_row(ORG, NS, MODEL, PATH, **row, **_CHUNK, **embed)


class _ChunkRepo(_Repo):
    """The full-row read returns the seeded chunks it is asked for."""

    async def chunks_full_by_ids(self, *args: Any) -> list[dict[str, Any]]:
        self.reads.append("code_chunks:full")
        return [r for r in self.live.get("code_chunks", []) if r["chunk_id"] in args[-1]]


@pytest.mark.asyncio
async def test_rewritten_chunks_mirror_the_full_row() -> None:
    moved, gone = _chunk_row("moved", [0.25, 0.5]), _chunk_row("gone", [1.0, 0.0])
    repo = _ChunkRepo({"code_chunks": [moved, gone]})
    # `raced` lost its live row between the index read and this one: it is left out
    diff = ChunkDiff(new=[], moved={"moved": _span(4, 7), "raced": _span(9, 9)}, gone=["gone"])
    moved_rows, tombstones = await rewritten_chunks(repo, *FILE, MODEL, diff)
    assert repo.reads == ["code_chunks:full"]
    (row,) = moved_rows
    assert row["tombstoned_at"] is None and _columns(row) == _columns(moved | _span(4, 7))
    # nothing is embedded or described again
    kept = (row["embedding"], row["context_description"], row["context_text"])
    assert kept == ([0.25, 0.5], "Returns one.", "src/a.cpp DB::f")
    (tombstone,) = tombstones
    assert tombstone["tombstoned_at"] is not None and _columns(tombstone) == _columns(gone)

    idle = _ChunkRepo({"code_chunks": [moved]})
    nothing = ChunkDiff(new=[0], moved={}, gone=[])
    assert await rewritten_chunks(idle, *FILE, MODEL, nothing) == ([], [])
    assert idle.reads == [], "nothing moved or went: no read"


def test_chunk_row_marks_a_failed_embedding_and_a_row_unembedded_by_design() -> None:
    embedded = _chunk_row("c", [0.5, 0.25])
    key = {"org": ORG, "namespace": NS, "embedding_model": MODEL, "path": PATH, "chunk_id": "c"}
    embed = {"embedding": [0.5, 0.25], "embedding_dim": 2, "embed_attempts": 0}
    rest = {"embed_last_error": "", "embed_failed_at": None, "indexed_commit": _OLD}
    assert embedded["tombstoned_at"] is None
    assert _columns(embedded) == key | _CHUNK | embed | rest

    def attempts(row: dict[str, Any]) -> tuple[int, int, str]:
        return row["embedding_dim"], row["embed_attempts"], row["embed_last_error"]

    assert attempts(_chunk_row("c", [], "provider down")) == (0, 1, "provider down")
    by_design = _chunk_row("c", [], UNEMBEDDED_BY_DESIGN, unembedded=True)
    assert attempts(by_design) == (0, 0, UNEMBEDDED_BY_DESIGN)
    # no embedder: a stub, with no attempt made
    assert attempts(_chunk_row("c", [])) == (0, 0, "")


# -- snapshot mode: the records are another instance's live rows of the path --------------


class _FacetRepo(_Repo):
    async def live_facets_for_path(self, *_: Any) -> list[dict[str, Any]]:
        self.reads.append("code_test_facets")
        return self.live.get("code_test_facets", [])


def _shipped_symbol(commit: str, **changes: Any) -> fmt.SymbolRecord:
    columns = {"name": "f", "kind": "function", "signature": "()", "doc_comment": "Returns."}
    span = {"start_line": 3, "end_line": 6, "indexed_commit": commit}
    return fmt.SymbolRecord(qualified_name="DB::f", symbol_id="id-f", **(columns | span | changes))


def _shipped_edge(commit: str, **changes: Any) -> fmt.EdgeRecord:
    ends = {"from_symbol_id": "id-caller", "to_symbol_id": "id-f", "line": 4}
    names = {"from_qualified_name": "DB::caller", "to_qualified_name": "DB::f"}
    columns = ends | names | {"confidence": 0.5, "indexed_commit": commit} | changes
    return fmt.EdgeRecord(edge_kind="calls", **columns).placed(PATH)


def _shipped_miss(commit: str, **changes: Any) -> fmt.MissRecord:
    site = {"callee_name": "helper", "line": 7, "from_symbol_id": "id-caller"}
    text = {"from_qualified_name": "DB::caller", "call_text": "obj.helper"}
    verdict = {"disposition": "ambiguous", "candidates": 2, "indexed_commit": commit}
    return fmt.MissRecord(**(site | text | verdict | changes)).placed(PATH)


def _shipped_guard(commit: str, **changes: Any) -> fmt.GuardRecord:
    lists = {"guards": ["x > 0"], "guard_kinds": ["if"], "sites": [4], "site_callees": [7]}
    columns = lists | {"site_guards": [[0]], "indexed_commit": commit} | changes
    return fmt.GuardRecord(from_symbol_id="id-caller", **columns).placed(PATH)


def _shipped_facet(commit: str, **changes: Any) -> fmt.FacetRecord:
    columns = {"ordinal": 1, "line": 2, "confidence": 0.75, "indexed_commit": commit} | changes
    return fmt.FacetRecord(facet_kind="tag", name="no-fasttest", **columns)


async def _write_facets(repo: Any, *args: Any, **kw: Any) -> None:
    *head, records, commit, _stats = args
    await reconcile._reconcile_facets(
        repo, *head, records, commit, table="code_test_facets", **kw
    )


# table -> (the diff, a record of the path at a commit, a change of a column the
# built-in diff does not compare)
_SHIPPED: dict[str, tuple[Any, Any, dict[str, Any]]] = {
    "code_symbols": (reconcile.write_symbol_diff, _shipped_symbol, {"doc_comment": "Returns one."}),
    "code_edges": (reconcile.write_edge_diff, _shipped_edge, {"confidence": 0.9}),
    "code_call_sites_unresolved": (
        reconcile.write_miss_diff,
        _shipped_miss,
        {"call_text": "self.helper"},
    ),
    "code_caller_guards": (reconcile.write_guard_diff, _shipped_guard, {}),
    "code_test_facets": (_write_facets, _shipped_facet, {}),
}
# The commit of the pass that calls a diff. A snapshot's rows take their own.
_PASS = "c" * 40


@pytest.mark.parametrize("table", sorted(_SHIPPED))
async def test_snapshot_mode_rewrites_a_row_whose_commit_differs(table: str) -> None:
    write, record, other = _SHIPPED[table]
    first = _FacetRepo()
    await write(first, *FILE, [record(_OLD)], _PASS, _stats(), snapshot=True)
    (live,) = _rows(first, table)
    assert live["indexed_commit"] == _OLD, "the row takes its record's commit, not the pass's"
    assert live["path"] == PATH and (live["org"], live["namespace"]) == (ORG, NS)

    # the same record again: the row is kept, as bytes or text the store hands back
    for stored in (_OLD, _OLD.encode()):
        settled = _FacetRepo({table: [live | {"indexed_commit": stored}]})
        await write(settled, *FILE, [record(_OLD)], _PASS, _stats(), snapshot=True)
        assert settled.written() == {}, stored

    # the instance that built the index wrote the row again at another commit
    moved = _FacetRepo({table: [live]})
    await write(moved, *FILE, [record(_NEW)], _PASS, _stats(), snapshot=True)
    (rewritten,) = _rows(moved, table)
    assert rewritten["tombstoned_at"] is None
    assert _columns(rewritten) == _columns(live | {"indexed_commit": _NEW})
    # an ingest of the file at that commit keeps the row: it compares what a parse yields
    kept = _FacetRepo({table: [live]})
    await write(kept, *FILE, [record(_NEW)], _NEW, _stats())
    assert kept.written() == {}

    # a column no parse-time diff compares: equal in a snapshot or written again
    if other:
        changed = _FacetRepo({table: [live]})
        await write(changed, *FILE, [record(_OLD, **other)], _PASS, _stats(), snapshot=True)
        (rewritten,) = _rows(changed, table)
        assert _columns(rewritten) == _columns(live | other)

    # a row the snapshot lacks is tombstoned
    emptied = _FacetRepo({table: [live]})
    await write(emptied, *FILE, [], _PASS, _stats(), snapshot=True)
    (tombstone,) = _rows(emptied, table)
    assert tombstone["tombstoned_at"] is not None and _columns(tombstone) == _columns(live)


def test_snapshot_mode_moves_a_chunk_whose_commit_differs() -> None:
    def live(chunk_id: str, commit: Any) -> dict[str, Any]:
        span = {"start_line": 1, "end_line": 4, "kind": "function"}
        return {"chunk_id": chunk_id, "indexed_commit": commit, "version": 1} | span

    existing = [live("kept", _OLD), live("bytes", _OLD.encode()), live("rewritten", _OLD)]
    spans = [(c, 1, 4, "function", ()) for c in ("kept", "bytes", "rewritten", "fresh")]
    commits = [_OLD, _OLD, _NEW, _NEW]
    diff = diff_chunks(existing, spans, _PASS, commits=commits)
    # the span and the kind agree: only the commit says the row was written again
    assert diff == ChunkDiff(new=[3], moved={"rewritten": _span(1, 4)}, gone=[])
    # a span that moved takes its own commit, not the pass's
    shifted = diff_chunks(existing, [("kept", 2, 5, "function", ())], _PASS, commits=[_OLD])
    assert shifted.moved == {"kept": _span(2, 5) | {"indexed_commit": _OLD}}
    assert shifted.gone == ["bytes", "rewritten"]
    # without the commits the diff is the ingest's: a row at another commit is kept
    assert diff_chunks(existing, spans[:3], _NEW) == ChunkDiff(new=[], moved={}, gone=[])


async def test_snapshot_mode_tombstones_a_folder_inherited_facet_the_records_lack() -> None:
    """The folder pass gives a file its folder's dialect at the folder confidence, and an
    ingest keeps that row while the parse decides none. A snapshot holds the rows the
    instance that built it has, that one among them or not: nothing is kept beside it."""
    inherited = build_row(
        "code_test_facets",
        org=ORG,
        namespace=NS,
        path=PATH,
        facet_kind=FACET_DIALECT,
        name="clickhouse",
        ordinal=0,
        line=1,
        confidence=CONF_FOLDER,
        indexed_commit=_OLD,
    )
    ingest = _FacetRepo({"code_test_facets": [inherited]})
    facets = {"table": "code_test_facets"}
    assert not await reconcile._reconcile_facets(ingest, *FILE, [], _NEW, **facets)
    assert ingest.written() == {}

    shipped = _FacetRepo({"code_test_facets": [inherited]})
    assert await reconcile._reconcile_facets(shipped, *FILE, [], _PASS, **facets, snapshot=True)
    (tombstone,) = _rows(shipped, "code_test_facets")
    assert tombstone["tombstoned_at"] is not None and _columns(tombstone) == _columns(inherited)

    # the snapshot holds the row: kept as it is
    record = fmt.FacetRecord(
        facet_kind=FACET_DIALECT, name="clickhouse", line=1, confidence=CONF_FOLDER
    ).model_copy(update={"indexed_commit": _OLD})
    held = _FacetRepo({"code_test_facets": [inherited]})
    assert not await reconcile._reconcile_facets(
        held, *FILE, [record], _PASS, **facets, snapshot=True
    )


async def test_a_symbol_another_path_of_the_round_holds_is_not_tombstoned() -> None:
    """A symbol's key has no path. A function that moved to another file of the same round
    is that file's row: the file that lost it leaves the key alone."""
    stayed, moved = _shipped_symbol(_OLD), _shipped_symbol(_OLD, name="g")
    moved = moved.model_copy(update={"qualified_name": "DB::g", "symbol_id": "id-g"})
    first = _Repo()
    await reconcile.write_symbol_diff(first, *FILE, [stayed, moved], _PASS, _stats(), snapshot=True)
    live = _rows(first, "code_symbols")

    # the snapshot of this path no longer holds `g`; another snapshot of the round does
    repo, stats = _Repo({"code_symbols": live}), _stats()
    elsewhere = frozenset({("DB::g", "id-g")})
    wrote = await reconcile.write_symbol_diff(
        repo, *FILE, [stayed], _PASS, stats, snapshot=True, held_elsewhere=elsewhere
    )
    assert not wrote and repo.written() == {}
    assert (stats.symbols_tombstoned, stats.symbol_names_removed) == (0, [])

    # no other path holds it: it left the repository
    repo, stats = _Repo({"code_symbols": live}), _stats()
    assert await reconcile.write_symbol_diff(repo, *FILE, [stayed], _PASS, stats, snapshot=True)
    (tombstone,) = _rows(repo, "code_symbols")
    assert tombstone["symbol_id"] == "id-g" and tombstone["tombstoned_at"] is not None
    assert stats.symbol_names_removed == ["g"] and stats.symbols_tombstoned_ids == ["id-g"]
