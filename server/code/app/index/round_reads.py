"""A round's per-file resolution reads, served from round-wide statements.

`ingest_file` reads, per file, the path's live edges (`live_edges_for_path`) and the
name table its call sites resolve against (`name_candidates`). Those two dominate an
ingest pass's reads — one statement per file each, over a walk that already moves in
batches of 25 to 200 files.

`RoundReads` wraps the repository for one round of files: `prefetch` parses the round's
sources (the parse `ingest_file` would do; it is handed over so no file is parsed
twice), reads the live rows each path's key-diffs compare with (edges, symbols, declined
sites, caller guards, facets, and the contract facts of the paths that can state one,
none in an edges-only round) in batches of 100 paths a statement (two for the symbols),
then the candidates of every call name in the round in one more, and answers the
per-file reads from memory. The declined-site table leads with `callee_name`, so a
per-path read scans the namespace's slice per file; the round pays that once. Anything
not prefetched delegates to the repository: a name the round did not collect (one a
header supplied) is read on the miss, a path outside the round is read per file, and
every other attribute is the repository's own. A `code_symbols` insert drops the names
it carries from the cache, so a later file in the round re-reads a name this round
redefined (headers before sources); a `code_edges` insert drops its paths. Prefetch
failures fail open to the per-file reads.

With `embedding_model` the prefetch also reads the round's chunk index, the chunk index,
contract rows and file rows of the paths it did not parse (`parse_for_round` gives none
for a file the ingest stops at before parsing; `ingest_file` reads those rows for the
ones it tombstones), and with `reuse_from` the vectors that namespace holds for the
round's paths with no live chunk yet, up to `code_ingest_round_write_rows` of them; a
larger round reads them per file.

A round of paths whose rows arrive ready-made, an index another Loom instance ships,
opens with `prefetch_live` instead: the same reads of the live rows, every path's file
row and chunk index, and nothing parsed.

The round's writes are buffered. A read keyed by name, qualified name, symbol or
callee edge writes the buffer first only when an unwritten row carries one of its keys
(`_BufferedKeys`); any other read of this namespace does when it could see a buffered
path.

Rows are the same either way: the round-wide edge read groups by the same
full key with `path` in it, and the name read groups per key with no LIMIT,
so a name's candidates restricted from the union equal its own read.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Literal

from server.code.domain.contracts import is_contract_path
from server.code.store.index.symbols import NameCandidates

logger = logging.getLogger("loom.code_index.round_reads")

# The order the caller hands `ingest_file` (headers first) is kept; the round is a
# contiguous slice of it.
TIER = "treesitter"


def round_size() -> int:
    """`code_ingest_round_files`, 0 when the batched reads are off."""
    from server.settings import settings

    return max(0, int(settings.code_ingest_round_files))


def buffer_row_cap() -> int:
    """`code_ingest_round_write_rows`: a buffer this large is written early,
    so a round of large files never holds all its vectors at once, and a round
    reads no more reusable vectors than this in one statement."""
    from server.settings import settings

    return max(1, int(settings.code_ingest_round_write_rows))


def rounds(items: list[Any], size: int) -> list[list[Any]]:
    """Contiguous slices of `size` (the whole list as one round when size is
    0), so a cursor that advances by completed rounds stays exact."""
    if size <= 0 or not items:
        return [list(items)] if items else []
    return [items[i : i + size] for i in range(0, len(items), size)]


@dataclass
class _BufferedKeys:
    """What a set of unwritten rows is keyed by, for the reads that match on those
    keys: a read none of whose keys is here returns the same rows before the write."""

    names: set[str] = field(default_factory=set)
    qualified: set[str] = field(default_factory=set)
    symbols: set[tuple[str, str]] = field(default_factory=set)  # (qualified name, id)
    callees: set[tuple[str, str]] = field(default_factory=set)  # (edge kind, caller id)

    def add(self, table: str, rows: list[dict[str, Any]]) -> None:
        if table == "code_symbols":
            for r in rows:
                qualified = str(r.get("qualified_name") or "")
                self.names.add(str(r.get("name") or ""))
                self.qualified.add(qualified)
                self.symbols.add((qualified, str(r.get("symbol_id") or "")))
        elif table == "code_edges":
            for r in rows:
                self.callees.add(
                    (str(r.get("edge_kind") or ""), str(r.get("from_symbol_id") or ""))
                )


class RoundReads:
    """The repository, with one round's per-file reads answered from memory. A round
    opens it with `async with`, which writes the buffered rows when the round ends."""

    def __init__(self, repo: Any, org: str, ns: str, *, tier: str = TIER) -> None:
        self._repo = repo
        self._org, self._ns, self._tier = org, ns, tier
        self.parsed: dict[str, Any] = {}
        self._edges: dict[str, list[dict[str, Any]]] = {}
        self._symbols: dict[str, list[dict[str, Any]]] = {}
        self._misses: dict[str, list[dict[str, Any]]] = {}
        self._guards: dict[str, list[dict[str, Any]]] = {}
        self._facets: dict[str, list[dict[str, Any]]] = {}
        self._contracts: dict[str, list[dict[str, Any]]] = {}
        self._files: dict[str, list[dict[str, Any]]] = {}
        # The reuse namespace's vectors per path, and the (namespace, model) they are of.
        self._reuse: dict[str, list[dict[str, Any]]] = {}
        self._reuse_for: tuple[str, str] | None = None
        self._names: NameCandidates = {}
        self._read_names: NameCandidates = {}
        self._known: set[str] = set()
        # For the record and the tests: per-file reads answered here / sent on.
        self.hits = 0
        self.misses = 0
        self.statements = 0
        # The round's model answers, keyed by the exact call (round_models), and the
        # per-path reads the prefetch already made.
        self.describe_hints: dict[str, str] = {}
        self.embed_hints: dict[str, list[float]] = {}
        self._chunk_index: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self._cards: dict[str, str] = {}
        self._cards_for: tuple[str, frozenset[str]] | None = None
        # The round's writes, one INSERT per table when a read could see them or the
        # round ends (`flush`) — not one per file.
        self._pending: dict[str, list[dict[str, Any]]] = {}
        self._pending_paths: set[str] = set()
        self._pending_rows = 0
        self.flushes = 0
        # table -> rows a failed flush did not write: the INSERT that raised and every
        # table queued behind it. The flush raises in whichever file's read or write
        # started it, so only this count says how much the round lost.
        self.unwritten: dict[str, int] = {}
        # A flush in progress still counts as buffered: its paths are not yet
        # durable, so a concurrent reader (the dependents' tasks) waits on the
        # lock rather than read around it.
        self._flush_lock = asyncio.Lock()
        self._inflight_paths: set[str] = set()
        self._pending_keys = _BufferedKeys()
        self._inflight_keys = _BufferedKeys()
        # Return types by qualified name, for the round; a `code_symbols` insert drops
        # the names it carries (None = no type).
        self._return_types: dict[str, str | None] = {}
        # A header's chunks and a path's liveness, per round — otherwise every dependent
        # that includes one header reads it again. A code_chunks / code_files insert for
        # the path drops it.
        self._chunks_of: dict[tuple[str, int], list[dict[str, Any]]] = {}
        self._present: dict[str, bool] = {}

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._repo, name)
        if not self._unsettled() or not inspect.iscoroutinefunction(attr):
            return attr

        async def _read_after_flush(*args: Any, **kwargs: Any) -> Any:
            if self._may_see_pending(attr, args, kwargs):
                await self.flush()
            return await attr(*args, **kwargs)

        return _read_after_flush

    # -- the round's buffered writes ---------------------------------------------------

    def _may_see_pending(self, fn: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> bool:
        """Whether a repository read could return a row this round buffered.
        Only a read of THIS namespace scoped to paths none of which the buffer
        holds is known not to; anything else (a name lookup, a namespace-wide
        read, an unknown shape) flushes first, so it sees what it saw before."""
        try:
            bound = inspect.signature(fn).bind(*args, **kwargs).arguments
        except (TypeError, ValueError):
            return True
        ns = bound.get("ns", bound.get("namespace"))
        if ns is not None and ns != self._ns:
            return False
        if "path" in bound:
            return self._holds(str(bound["path"]))
        if "paths" in bound and isinstance(bound["paths"], (list, tuple, set, frozenset)):
            return any(self._holds(str(p)) for p in bound["paths"])
        return True

    def _holds(self, path: str) -> bool:
        """Whether a row of `path` is buffered or being written."""
        return path in self._pending_paths or path in self._inflight_paths

    def _unsettled(self) -> bool:
        return bool(self._pending or self._inflight_paths)

    def _buffers(
        self, keyed_by: Literal["names", "qualified", "symbols", "callees"], keys: Iterable[Any]
    ) -> bool:
        """Whether a row buffered or being written carries one of `keys`."""
        wanted = keys if isinstance(keys, set) else set(keys)
        return not (
            wanted.isdisjoint(getattr(self._pending_keys, keyed_by))
            and wanted.isdisjoint(getattr(self._inflight_keys, keyed_by))
        )

    async def __aenter__(self) -> RoundReads:
        return self

    async def __aexit__(self, *exc: object) -> None:
        """A round's owner writes what the round buffered, whether it finished or raised."""
        await self.flush()

    async def flush(self) -> None:
        """Write the buffered rows, one INSERT per table in first-write order;
        returns once every earlier flush is durable too. An INSERT that raises ends the
        flush: its rows and the tables behind it are dropped and counted in `unwritten`."""
        async with self._flush_lock:
            pending, self._pending = self._pending, {}
            self._inflight_paths, self._pending_paths = self._pending_paths, set()
            self._inflight_keys, self._pending_keys = self._pending_keys, _BufferedKeys()
            self._pending_rows = 0
            written = 0
            try:
                for table, rows in pending.items():
                    await self._repo.insert_rows(table, rows)
                    written += 1
            finally:
                self._inflight_paths = set()
                self._inflight_keys = _BufferedKeys()
                for table, rows in list(pending.items())[written:]:
                    self.unwritten[table] = self.unwritten.get(table, 0) + len(rows)
            if pending:
                self.flushes += 1

    # -- what the round's model prefetch read ------------------------------------------

    async def repo_read(self, method: str, *args: Any) -> Any:
        return await getattr(self._repo, method)(*args)

    def cache_chunk_index(self, path: str, model: str, rows: list[dict[str, Any]]) -> None:
        self._chunk_index[(path, model)] = list(rows)

    async def live_chunk_index_for_path(
        self, org: str, ns: str, path: str, embedding_model: str
    ) -> list[dict[str, Any]]:
        key = (path, embedding_model)
        if (org, ns) == (self._org, self._ns) and key in self._chunk_index:
            self.hits += 1
            return self._chunk_index.pop(key)
        if self._holds(path):
            await self.flush()
        rows: list[dict[str, Any]] = await self._repo.live_chunk_index_for_path(
            org, ns, path, embedding_model
        )
        return rows

    async def live_chunks_for_path(
        self, org: str, ns: str, path: str, embedding_model: str, *, with_embedding: bool = False
    ) -> list[dict[str, Any]]:
        """No statement for a path the round's chunk index shows without a live chunk:
        the tombstone read of a refused path that was never indexed."""
        if (org, ns) == (self._org, self._ns) and self._chunk_index.get(
            (path, embedding_model), None
        ) == []:
            self.hits += 1
            return []
        if self._holds(path):
            await self.flush()
        rows: list[dict[str, Any]] = await self._repo.live_chunks_for_path(
            org, ns, path, embedding_model, with_embedding=with_embedding
        )
        return rows

    async def embeddings_for_texts(
        self, org: str, ns: str, *, embedding_model: str, path: str, content_hashes: list[str]
    ) -> list[dict[str, Any]]:
        """A file's reusable vectors from the round's read of the reuse namespace, cut
        to `content_hashes` as the file's own statement cuts them; a path the round did
        not read is read per file."""
        if org == self._org and (ns, embedding_model) == self._reuse_for and path in self._reuse:
            self.hits += 1
            wanted = set(content_hashes)
            return [r for r in self._reuse.pop(path) if r["content_hash"] in wanted]
        rows: list[dict[str, Any]] = await self.__getattr__("embeddings_for_texts")(
            org, ns, embedding_model=embedding_model, path=path, content_hashes=content_hashes
        )
        return rows

    async def prefetch_cards(self, org: str, ns: str, model: str, paths: list[str]) -> None:
        """The round's file cards in one statement (only the `questions`
        prompt reads them); a failure leaves the per-file read."""
        from server.code.app.index.describe import describe_uses_cards

        if not paths or (org, ns) != (self._org, self._ns) or not describe_uses_cards():
            return
        try:
            self._cards = dict(await self._repo.cards_for_paths(org, ns, model, paths))
            self._cards_for = (model, frozenset(paths))
            self.statements += 1
        except Exception as exc:  # noqa: BLE001 — a missed prefetch: each file reads its own card
            logger.debug("round reads: card prefetch skipped (%s)", exc)

    async def cards_for_paths(
        self, org: str, ns: str, model: str, paths: list[str]
    ) -> dict[str, str]:
        covered = self._cards_for
        if (
            covered is not None
            and (org, ns) == (self._org, self._ns)
            and covered[0] == model
            and set(paths) <= covered[1]
        ):
            self.hits += 1
            return {p: self._cards[p] for p in paths if p in self._cards}
        out: dict[str, str] = await self.__getattr__("cards_for_paths")(org, ns, model, paths)
        return out

    # -- the round-wide reads --------------------------------------------------

    async def prefetch(
        self,
        sources: dict[str, bytes],
        denylist: Any = None,
        *,
        embedding_model: str = "",
        edges_only: bool = False,
        reuse_from: str = "",
    ) -> None:
        """Parse the round's files (skipping what `ingest_file` would refuse
        before parsing) and run the round-wide reads: edges, symbols, call
        misses and guards, facets, and with `embedding_model` the chunk rows
        (`_prefetch_chunk_rows`). Never raises."""
        from server.code.app.index.ingest_parse import parse_for_round
        from server.code.domain.extract.edges_treesitter import collect_call_names

        if not sources:
            return
        names: set[str] = set()
        for path, source in sources.items():
            parsed = await asyncio.to_thread(parse_for_round, path, source, denylist)
            if parsed is None:
                continue
            self.parsed[path] = parsed
            pf = parsed[0]
            if pf is not None:
                try:
                    names |= collect_call_names(pf, None)
                except Exception:  # noqa: BLE001 — the file's own ingest reports it
                    continue
        paths = list(sources)
        await self._read_live_rows(paths, edges_only=edges_only)
        if embedding_model:
            await self._prefetch_chunk_rows(
                paths, embedding_model, edges_only=edges_only, reuse_from=reuse_from
            )
        if not names:
            return
        try:
            self._names, self._read_names = await self._repo.name_candidate_views(
                self._org, self._ns, sorted(names)
            )
            self._known = set(names)
            self.statements += 1
        except Exception as exc:  # noqa: BLE001 — a missed prefetch: each file reads its own names
            logger.debug("round reads: name prefetch skipped (%s)", exc)
            self._names, self._read_names, self._known = {}, {}, set()

    async def prefetch_live(self, paths: list[str], embedding_model: str) -> None:
        """The round-wide reads for paths whose rows arrive ready-made: no parse and no
        name table; every path's contract facts, file row and chunk index besides
        `_read_live_rows`. Never raises: a read that fails leaves the per-file read."""
        if not paths:
            return
        await self._read_live_rows(paths, edges_only=False)
        self._contracts = await self._round_read("live_contracts_for_paths", paths)
        self._files = await self._round_read("live_files_for_paths", paths)
        index = await self._round_read("live_chunk_index_for_paths", paths, embedding_model)
        for path, rows in index.items():
            self._chunk_index.setdefault((path, embedding_model), rows)

    async def _read_live_rows(self, paths: list[str], *, edges_only: bool) -> None:
        """The round-wide reads of the live rows each path's key-diffs compare with:
        edges, symbols, declined sites, caller guards and facets, and the contract facts
        of the parsed paths that can state one (`is_contract_path`) unless the round is
        edges-only, whose files reconcile none."""
        self._edges = await self._round_read("live_edges_for_paths", paths, self._tier)
        self._symbols = await self._round_read("live_symbols_for_paths", paths, self._tier)
        self._misses = await self._round_read("live_call_misses_for_paths", paths)
        self._guards = await self._round_read("live_call_guards_for_paths", paths)
        self._facets = await self._round_read("live_facets_for_paths", paths)
        if edges_only:
            return
        contract_paths = [
            p
            for p, (pf, _) in self.parsed.items()
            if pf is not None and is_contract_path(p, pf.lang)
        ]
        if contract_paths:
            self._contracts = await self._round_read("live_contracts_for_paths", contract_paths)

    async def _prefetch_chunk_rows(
        self, paths: list[str], model: str, *, edges_only: bool, reuse_from: str
    ) -> None:
        """The chunk index each file's content-addressed reconcile compares on, the
        contract and file rows of the paths the round did not parse (`parse_for_round`
        gave none), and the vectors `reuse_from` holds for the paths with no live chunk
        yet (every chunk of those is new, so each would ask). An edges-only round reads
        no chunk index but an unparsed path's, which `ingest_file` reads for one it
        tombstones."""
        unparsed = [p for p in paths if p not in self.parsed]
        indexed = unparsed if edges_only else paths
        if indexed:
            index = await self._round_read("live_chunk_index_for_paths", indexed, model)
            for path, rows in index.items():
                self._chunk_index.setdefault((path, model), rows)
        if unparsed:
            self._contracts.update(await self._round_read("live_contracts_for_paths", unparsed))
            self._files = await self._round_read("live_files_for_paths", unparsed)
        fresh = [p for p in self.parsed if self._chunk_index.get((p, model), None) == []]
        if edges_only or not fresh or not reuse_from or reuse_from == self._ns:
            return
        cap = buffer_row_cap()
        try:
            found = await self._repo.embeddings_for_paths(
                self._org, reuse_from, embedding_model=model, paths=fresh, limit=cap + 1
            )
        except Exception as exc:  # noqa: BLE001 — a missed prefetch: each file reads its own vectors
            logger.debug("round reads: reuse prefetch skipped (%s)", exc)
            return
        # as `_round_read` counts: one per 100 paths (a read cut at the cap sent fewer)
        self.statements += max(1, (len(fresh) + 99) // 100)
        if len(found) > cap:
            return  # more vectors than a round holds at once: each file reads its own
        self._reuse_for = (reuse_from, model)
        self._reuse = {p: [] for p in fresh}
        for r in found:
            self._reuse.setdefault(str(r["path"]), []).append(r)

    async def _round_read(self, method: str, paths: list[str], *args: Any) -> dict[str, Any]:
        """One round-wide read by name; a repository without it, or a failing
        statement, fails open to the per-file reads (an empty cache)."""
        try:
            out: dict[str, Any] = await getattr(self._repo, method)(
                self._org, self._ns, paths, *args
            )
            self.statements += max(1, (len(paths) + 99) // 100)
            return out
        except Exception as exc:  # noqa: BLE001 — fail open to the per-file read
            logger.debug("round reads: %s skipped (%s)", method, exc)
            return {}

    # -- the per-file reads `ingest_file` makes ----------------------------------

    async def _per_path(
        self,
        cache: dict[str, list[dict[str, Any]]],
        method: str,
        org: str,
        ns: str,
        path: str,
        *args: Any,
    ) -> list[dict[str, Any]]:
        if (org, ns) == (self._org, self._ns) and path in cache:
            self.hits += 1
            return cache.pop(path)
        self.misses += 1
        if (org, ns) == (self._org, self._ns) and self._holds(path):
            await self.flush()
        rows: list[dict[str, Any]] = await getattr(self._repo, method)(org, ns, path, *args)
        return rows

    async def live_edges_for_path(
        self, org: str, ns: str, path: str, tier: str
    ) -> list[dict[str, Any]]:
        cache = self._edges if tier == self._tier else {}
        return await self._per_path(cache, "live_edges_for_path", org, ns, path, tier)

    async def live_symbols_for_path(
        self, org: str, ns: str, path: str, tier: str
    ) -> list[dict[str, Any]]:
        cache = self._symbols if tier == self._tier else {}
        return await self._per_path(cache, "live_symbols_for_path", org, ns, path, tier)

    async def live_call_misses_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return await self._per_path(self._misses, "live_call_misses_for_path", org, ns, path)

    async def live_facets_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return await self._per_path(self._facets, "live_facets_for_path", org, ns, path)

    async def live_contracts_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return await self._per_path(self._contracts, "live_contracts_for_path", org, ns, path)

    async def live_files_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return await self._per_path(self._files, "live_files_for_path", org, ns, path)

    async def live_call_guards_for_path(self, org: str, ns: str, path: str) -> list[dict[str, Any]]:
        return await self._per_path(self._guards, "live_call_guards_for_path", org, ns, path)

    async def name_candidates(self, org: str, ns: str, names: list[str]) -> NameCandidates:
        merged, _ = await self.name_candidate_views(org, ns, names)
        return merged

    async def name_candidate_views(
        self, org: str, ns: str, names: list[str]
    ) -> tuple[NameCandidates, NameCandidates]:
        if (org, ns) != (self._org, self._ns):
            other: tuple[NameCandidates, NameCandidates] = await self._repo.name_candidate_views(
                org, ns, names
            )
            return other
        missing = sorted({n for n in names if n not in self._known})
        if missing:
            self.misses += 1
            if self._buffers("names", missing):
                await self.flush()  # a name read sees every symbol the round wrote
            fetched, reads_fetched = await self._repo.name_candidate_views(org, ns, missing)
            self._names.update(fetched)
            self._read_names.update(reads_fetched)
            self._known.update(missing)
        else:
            self.hits += 1
        return (
            {n: list(self._names[n]) for n in names if n in self._names},
            {n: list(self._read_names[n]) for n in names if n in self._read_names},
        )

    async def return_types_for_qualified(
        self, org: str, ns: str, qualified_names: list[str]
    ) -> dict[str, str]:
        """One read per name per round, not one per call site. A name a buffered symbol
        row carries was dropped at its insert and is read after a flush."""
        if (org, ns) != (self._org, self._ns):
            other: dict[str, str] = await self._repo.return_types_for_qualified(
                org, ns, qualified_names
            )
            return other
        missing = sorted({q for q in qualified_names if q not in self._return_types})
        if missing:
            self.misses += 1
            if self._buffers("qualified", missing):
                await self.flush()
            got = await self._repo.return_types_for_qualified(org, ns, missing)
            for q in missing:
                self._return_types[q] = got.get(q)
        else:
            self.hits += 1
        return {q: t for q in qualified_names if (t := self._return_types.get(q))}

    async def declared_types_for_symbols(
        self, org: str, ns: str, keys: list[tuple[str, str]]
    ) -> dict[tuple[str, str], tuple[str, str]]:
        """Read after a write only when an unwritten symbol row has one of `keys`."""
        if (org, ns) == (self._org, self._ns) and self._buffers(
            "symbols", ((str(q), str(i)) for q, i in keys)
        ):
            await self.flush()
        out: dict[tuple[str, str], tuple[str, str]] = await self._repo.declared_types_for_symbols(
            org, ns, keys
        )
        return out

    async def edges_for_symbols(
        self,
        org: str,
        ns: str,
        symbol_ids: list[str],
        *,
        direction: str,
        edge_kinds: list[str] | None = None,
        **options: Any,
    ) -> list[dict[str, Any]]:
        """A callee read (a class's bases, once per Python file) is read after a write
        only when an unwritten edge is one it could return: one of its kinds, from one
        of its symbols. A caller read writes whatever the round holds first."""
        if (org, ns) == (self._org, self._ns) and self._unsettled():
            wanted = {(k, str(s)) for k in edge_kinds or ["calls"] for s in symbol_ids}
            if direction != "callees" or self._buffers("callees", wanted):
                await self.flush()
        rows: list[dict[str, Any]] = await self._repo.edges_for_symbols(
            org, ns, symbol_ids, direction=direction, edge_kinds=edge_kinds, **options
        )
        return rows

    async def chunks_of_path(
        self, org: str, ns: str, path: str, *, limit: int = 400
    ) -> list[dict[str, Any]]:
        if (org, ns) != (self._org, self._ns):
            other: list[dict[str, Any]] = await self._repo.chunks_of_path(
                org, ns, path, limit=limit
            )
            return other
        key = (path, int(limit))
        if key in self._chunks_of:
            self.hits += 1
            return [dict(r) for r in self._chunks_of[key]]
        self.misses += 1
        if self._holds(path):
            await self.flush()
        rows = await self._repo.chunks_of_path(org, ns, path, limit=limit)
        self._chunks_of[key] = [dict(r) for r in rows]
        return list(rows)

    async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
        if (org, ns) != (self._org, self._ns):
            other: set[str] = await self._repo.live_paths_present(org, ns, paths)
            return other
        wanted = sorted({str(p) for p in paths if p})[:500]
        missing = [p for p in wanted if p not in self._present]
        if missing:
            self.misses += 1
            if any(self._holds(p) for p in missing):
                await self.flush()
            got = set(await self._repo.live_paths_present(org, ns, missing))
            for p in missing:
                self._present[p] = p in got
        else:
            self.hits += 1
        return {p for p in wanted if self._present.get(p)}

    async def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        cache = {
            "code_symbols": self._symbols,
            "code_edges": self._edges,
            "code_call_sites_unresolved": self._misses,
            "code_caller_guards": self._guards,
            "code_files": self._files,
        }.get(table)
        if cache is not None:
            for r in rows:
                cache.pop(str(r.get("path") or ""), None)
        if table == "code_symbols":
            for r in rows:
                name = str(r.get("name") or "")
                self._known.discard(name)
                self._names.pop(name, None)
                self._read_names.pop(name, None)
                self._return_types.pop(str(r.get("qualified_name") or ""), None)
        if table == "code_chunks":
            touched = {str(r.get("path") or "") for r in rows}
            for key in [k for k in self._chunks_of if k[0] in touched]:
                del self._chunks_of[key]
            for r in rows:
                self._chunk_index.pop(
                    (str(r.get("path") or ""), str(r.get("embedding_model") or "")), None
                )
        elif table == "code_files":
            for r in rows:
                self._present.pop(str(r.get("path") or ""), None)
        if not rows:
            return
        self._pending.setdefault(table, []).extend(rows)
        self._pending_paths.update(str(r.get("path") or "") for r in rows)
        self._pending_keys.add(table, rows)
        self._pending_rows += len(rows)
        if self._pending_rows >= buffer_row_cap():
            await self.flush()
