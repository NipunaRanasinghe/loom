"""Applying a shipped index: one staged batch of path snapshots, merged into the index
tables of the entry it was uploaded for.

Another Loom instance (the indexer instance) built the rows; this deployment holds the
entry with `indexer: external` and starts no git for it. A batch is read from a cursor
in rounds, so an apply spans worker passes and continues where the last one stopped. Its
records apply in the order of the body, and a path named again replaces what its earlier
record wrote. Each path snapshot is key-diffed against the entry's live rows with the
functions the built-in ingest uses, in snapshot mode: a chunk that only moved keeps its
row and its vector, a chunk the entry lacks is embedded here, a row the snapshot lacks
is tombstoned, and a replayed batch writes nothing.

An apply leaves two marks. Before it reads any part of a batch, the batch row takes a
cursor: the batch is taken, takes no part from then on, and counts as begun in the
order of its namespace's batches. From before its first write to the index until its
head is written, the entry's state names the batch as not applied to its end, and the
entry takes no other delta.

The org and the namespace of every row written are the entry's. A snapshot names
neither, and a path outside the entry's scope fails its batch.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Literal

from server.code.app.common import invalidate_index_as_of
from server.code.app.index import erasing, history_bound, repo_registry, tier_health
from server.code.app.index.bootstrap import _note_embed_outcome, bootstrap_embedder
from server.code.app.index.denylist import Denylist, denylist_for, takes_path
from server.code.app.index.ingest import _embed_new_chunks, tombstone_file
from server.code.app.index.ingest_chunks import chunk_row, diff_chunks, rewritten_chunks
from server.code.app.index.ingest_pass import _record_language_stamps, _record_stage_stamps
from server.code.app.index.ingest_reconcile import (
    _reconcile_facets,
    write_edge_diff,
    write_guard_diff,
    write_miss_diff,
    write_symbol_diff,
)
from server.code.app.index.ingest_stats import EmbedResult, FileIngestStats
from server.code.app.index.pass_fetch import _publish_clone_head
from server.code.app.index.round_reads import RoundReads, round_size, rounds
from server.code.domain.extract.extractor_stamp import (
    LANGUAGE_FAMILIES,
    STAGES,
    extractor_stamp,
    language_stamps,
    stage_stamps,
)
from server.code.domain.extract.lang_reference import (
    REFERENCE_LANG,
    UNEMBEDDED_BY_DESIGN,
    UNEMBEDDED_EMBED_EXCLUDE,
)
from server.code.domain.index import path_snapshot
from server.code.domain.index.blame_range import sha_text
from server.code.domain.index.path_snapshot import LivePaths, PathsHeader, PathSnapshot
from server.code.domain.index.repos import externally_indexed, repo_for_namespace
from server.code.domain.index.state import (
    SHIPMENT_CHAIN_KEY,
    SHIPMENT_KEY,
    SHIPMENT_UNFINISHED_KEY,
    IndexState,
    chain_detail,
)
from server.code.store.index import CodeRepo, build_row
from server.code.store.index.paths_staging import PathsBatch, PathsPart
from server.core import jobs, leases, pg
from server.core.background import gather_or_cancel
from server.core.ch import sequential_reads
from server.core.ch_errors import is_transient_network_error
from server.core.datetimes import naive_utc_now
from server.core.errors import BACKEND_NOT_NOW, ValidationError, caller_text
from server.llm import customer
from server.workers import pass_context

logger = logging.getLogger("loom.code_index.paths_apply")

Outcome = Literal["applied", "partial", "failed", "waiting"]

# How many bytes of lines one round holds; its path count is `code_ingest_round_files`.
# not a setting: it bounds the apply's memory, not its pace
ROUND_BYTES = 16 * 1024 * 1024
# How many stored parts one read fetches ahead of the line being read.
_PARTS_PER_READ = 4
# A round of paths when `code_ingest_round_files` is 0 (the batched reads off).
_DEFAULT_ROUND = 25
# States of the backend that clear on their own (down, past a statement's deadline, out
# of connections), Postgres not answering a job's renewal or save under the Postgres
# authority, and a lost lease: the batch stays pending and the next pass continues at its
# cursor.
_CLEARS = (*BACKEND_NOT_NOW, pg.PostgresUnavailableError, leases.LeaseLost)
# The cursor of a batch the worker has taken and has applied no record of: the start of
# its body, with the digest of no path.
_START = f"0:0:{0:064x}"


def _digest(paths: Iterable[str], start: int = 0) -> int:
    """`start` plus the sha256 of each path, modulo 2**256: a digest of a set of paths
    that does not depend on their order and grows a path at a time. The apply keeps it
    over the records it applies, across rounds and passes, and holds a complete
    snapshot's list of live paths to it."""
    hashes = (hashlib.sha256(path.encode("utf-8")).digest() for path in paths)
    return (start + sum(int.from_bytes(h, "big") for h in hashes)) % 2**256


def _cursor(text: str) -> tuple[int, int, int]:
    """A batch row's cursor, `<part>:<offset>:<digest>`, as numbers: where the first
    line not applied yet starts, and the digest (`_digest`, 64 hex characters) of the
    paths of the records applied before it. '' is the start of the body, and a cursor
    without a digest reads as a digest of zero."""
    if not text:
        return 0, 0, 0
    part, offset, *digest = text.split(":")
    return int(part), int(offset), int(digest[0], 16) if digest else 0


class _Body:
    """A batch's decoded body from a cursor on, a line at a time. A part is checked
    against its stored hash and inflated only when a line needs it, and a line may span
    parts."""

    def __init__(self, repo: Any, org: str, ns: str, batch: PathsBatch) -> None:
        self._repo, self._org, self._ns = repo, org, ns
        self._batch_id, self._total = str(batch["batch_id"]), int(batch["total_parts"])
        self._part, self._offset, _ = _cursor(str(batch["cursor"]))
        self._data: bytes | None = None  # the decoded bytes of part `_part`, once read
        self._ahead: dict[int, PathsPart] = {}
        self._pushed: tuple[bytes, str] | None = None

    @property
    def cursor(self) -> str:
        """Where the next line starts."""
        return self._pushed[1] if self._pushed else f"{self._part}:{self._offset}"

    @property
    def part(self) -> int:
        """The part the next line starts in: the number of parts at the body's end."""
        return int(self.cursor.partition(":")[0])

    def push_back(self, line: bytes, at: str) -> None:
        """Give back a line read from `at`: the next `line` returns it again."""
        self._pushed = (line, at)

    async def _decoded(self, seq: int) -> bytes:
        if seq not in self._ahead:
            # Sequentially consistent: an upload that found a part gone and stored it
            # again is not followed by a read that still finds the part it replaced.
            with sequential_reads():
                rows = await self._repo.paths_parts(
                    self._org, self._ns, self._batch_id, seq, _PARTS_PER_READ
                )
            self._ahead = {int(r["seq"]): r for r in rows}
        part = self._ahead.pop(seq, None)
        if part is None:
            raise ValidationError(f"part {seq} of the batch is no longer stored")
        payload = str(part["payload"])
        if hashlib.sha256(payload.encode("utf-8")).hexdigest() != sha_text(part["payload_hash"]):
            raise ValidationError(f"part {seq} of the batch is not the content its hash names")
        try:
            return path_snapshot.decode_part(payload)
        except ValueError:
            raise ValidationError(
                f"part {seq} of the batch is not the base64 text of one gzip member of at "
                f"most {path_snapshot.MAX_DECODED_PART_BYTES} bytes"
            ) from None

    def _next_part(self) -> None:
        self._part, self._offset, self._data = self._part + 1, 0, None

    async def line(self) -> bytes | None:
        """The next line without its newline; None at the end of the body. A line is
        held to `MAX_RECORD_BYTES` before each of its fragments is copied, the one that
        ends it too: a line that ends in the part it began in is checked as one that
        runs on into the next."""
        if self._pushed is not None:
            (line, _), self._pushed = self._pushed, None
            return line
        pieces: list[bytes] = []
        held = 0
        while self._part < self._total:
            if self._data is None:
                self._data = await self._decoded(self._part)
            end = self._data.find(b"\n", self._offset)
            stop = end if end >= 0 else len(self._data)
            held += stop - self._offset
            if held > path_snapshot.MAX_RECORD_BYTES:
                raise ValidationError(
                    f"a line of the batch is longer than {path_snapshot.MAX_RECORD_BYTES} bytes"
                )
            pieces.append(self._data[self._offset : stop])
            if end >= 0:
                self._offset = end + 1
                if self._offset >= len(self._data):
                    self._next_part()
                return b"".join(pieces)
            self._next_part()
        if held:
            raise ValidationError("the batch's body ends inside a line")
        return None


@dataclass
class _Run:
    """One apply of one batch: the entry, the batch row as last written, and what the
    pass counts."""

    repo: Any
    cfg: Any
    batch: PathsBatch
    stop_after: float
    counters: dict[str, int]
    header: PathsHeader = field(init=False)
    body: _Body = field(init=False)
    model: str = ""
    rules: Denylist = field(default_factory=Denylist)
    # `_digest` of the paths of the records applied so far, in this pass and before it.
    digest: int = 0
    # Whether this pass has seen to it that the entry's state names the batch (`_name`).
    named: bool = False

    @property
    def cursor(self) -> str:
        """The batch row's cursor now: where the next line starts, then the digest."""
        return f"{self.body.cursor}:{self.digest:064x}"

    @property
    def org(self) -> str:
        return str(self.cfg.org)

    @property
    def ns(self) -> str:
        return str(self.cfg.namespace)

    async def pass_ends(self) -> Outcome | None:
        """Why no further round starts in this pass: the pass's budget is spent
        (`partial`), or the namespace is being erased or has no externally indexed entry
        any more (`waiting`; the next pass fails such a batch under the lease). None to
        go on. The entry is read from the registry snapshot, which is read again here
        once it is older than `code_repos_refresh_seconds`: an apply under way stops
        within that interval of its entry being removed or turned local."""
        pass_context.check_stop()
        if time.monotonic() >= self.stop_after:
            return "partial"
        if await erasing.being_erased(self.org, self.ns):
            return "waiting"
        await repo_registry.refresh_db_repos()
        if not externally_indexed(repo_for_namespace(self.org, self.ns)):
            return "waiting"
        return None


# ---------------------------------------------------------------------------
# One path snapshot
# ---------------------------------------------------------------------------


def _unembedded(lang: str, rules: Denylist, path: str) -> str:
    """The marker of a path whose chunks carry no vector by design, '' for any other:
    a reference fixture, or a path the entry's `embed_exclude` names. Decided here from
    the entry, as the built-in ingest decides it; a shipment does not say."""
    if lang == REFERENCE_LANG:
        return UNEMBEDDED_BY_DESIGN
    return UNEMBEDDED_EMBED_EXCLUDE if rules.embed_excluded(path) else ""


async def _apply_chunks(
    reads: Any,
    cfg: Any,
    record: PathSnapshot,
    commit: str,
    marker: str,
    stats: FileIngestStats,
    *,
    model: str,
    embedder: Any,
) -> None:
    """The path's chunks against its live rows under the served label: a chunk whose
    span, kind and commit agree is kept, one that moved is this deployment's own row
    with the shipped span, kind and commit (its vector, description and context text
    stay), one the path lacks is embedded here and written from the record, and a live
    one the snapshot lacks is tombstoned."""
    org, ns, path, chunks = cfg.org, cfg.namespace, record.path, record.chunks
    existing = await reads.live_chunk_index_for_path(org, ns, path, model)
    # a path snapshot carries no doc rows
    spans = [(c.chunk_id, c.start_line, c.end_line, c.kind, ()) for c in chunks]
    diff = diff_chunks(existing, spans, commit, commits=[c.indexed_commit for c in chunks])
    moved_rows, tombstones = await rewritten_chunks(reads, org, ns, path, model, diff)
    new = [chunks[i] for i in diff.new]
    embedded = EmbedResult()
    if embedder is not None and new and not marker:
        embedded, stats.embed_reused = await _embed_new_chunks(
            reads,
            org,
            ns,
            path=path,
            embedding_model=model,
            embedder=embedder,
            embed_reuse_from=cfg.embed_reuse_from,
            content_hashes=[c.content_hash for c in new],
            context_texts=[c.context_text for c in new],
        )
    rows = [
        chunk_row(
            org,
            ns,
            model,
            path,
            **c.model_dump(),
            doc_lines=(),
            vector=embedded.vectors.get(i, []),
            embed_error=marker or embedded.failures.get(i, ""),
            unembedded=bool(marker),
        )
        for i, c in enumerate(new)
    ]
    stats.chunks_new, stats.chunks_moved = len(rows), len(moved_rows)
    stats.chunks_tombstoned = len(tombstones)
    stats.chunks_kept = len(chunks) - len(rows) - len(moved_rows)
    stats.embedded = len(embedded.vectors)
    stats.embed_stubs = 0 if marker else len(new) - len(embedded.vectors)
    await reads.insert_rows("code_chunks", rows + moved_rows + tombstones)


def _file_as_shipped(row: dict[str, Any], columns: dict[str, Any]) -> bool:
    """Whether the live file row holds every shipped column. ClickHouse hands a
    FixedString back as bytes, or padded: a text column is compared as text."""
    return all(
        (int(row.get(name) or 0) if isinstance(value, int) else sha_text(row.get(name))) == value
        for name, value in columns.items()
    )


async def apply_snapshot(
    reads: Any,
    cfg: Any,
    record: PathSnapshot,
    *,
    model: str,
    embedder: Any,
    rules: Denylist,
    held: frozenset[tuple[str, str]],
) -> FileIngestStats:
    """Merge one path's snapshot into the entry's live rows: chunks, symbols, edges,
    declined call sites, caller guards and facets, as `ingest_file` writes them. The
    path's file row is not written here: the round has written the file rows of all its
    snapshots before the first of them is merged (`_write_file_rows`), so no row of a
    path lands before its file row. `reads` is the round's `RoundReads`, whose prefetch
    answers every live read; `held` names the symbol keys the round's snapshots hold,
    so a function that moved between two files of the round stays live."""
    file = record.file
    if file is None:  # `record_problem` names a live record without its file row
        raise ValidationError(f"{record.path}: a path snapshot carries its file row")
    org, ns, path, commit = cfg.org, cfg.namespace, record.path, file.indexed_commit
    stats = FileIngestStats(path=path)
    marker = _unembedded(file.lang, rules, path)
    await _apply_chunks(reads, cfg, record, commit, marker, stats, model=model, embedder=embedder)
    where = (reads, org, ns, path)
    await write_symbol_diff(
        *where, record.symbols, commit, stats, snapshot=True, held_elsewhere=held
    )
    await write_edge_diff(*where, record.edges, commit, stats, snapshot=True)
    await write_miss_diff(*where, record.misses, commit, stats, snapshot=True)
    await write_guard_diff(*where, record.guards, commit, stats, snapshot=True)
    await _reconcile_facets(*where, record.facets, commit, table="code_test_facets", snapshot=True)
    return stats


# ---------------------------------------------------------------------------
# One round of path records
# ---------------------------------------------------------------------------


def _checked(line: bytes, number: int, run: _Run) -> PathSnapshot | LivePaths:
    """A line of the body as the record the apply may write, or the list of live paths.
    A line that is no record, a record the format refuses (`record_problem`), a live
    path outside the entry's scope and a deleted path in a complete snapshot fail the
    batch."""
    record, why = path_snapshot.parse_line(line)
    if isinstance(record, LivePaths):
        return record
    if record is None or (why := path_snapshot.record_problem(record)):
        raise ValidationError(f"path record {number} of the batch: {why}")
    if record.deleted and run.header.complete:
        raise ValidationError(f"{record.path}: a complete snapshot holds no deleted path")
    scope = run.cfg.path_prefixes
    if not record.deleted and not takes_path(scope, run.rules, record.path, declared=True):
        raise ValidationError(f"{record.path}: the path is outside the entry's scope")
    return record


async def _round_of(run: _Run, applied: int) -> tuple[list[PathSnapshot], bool]:
    """(the next round's path records, whether the path records end with them): up to
    `code_ingest_round_files` records or `ROUND_BYTES` of lines. The records end at the
    end of the body, or at the list of live paths, which is left unread.

    A round holds a path once: its records are applied side by side over one set of
    reads, so a record of a path the round already holds is left unread too and opens
    the next round. A batch's records thus apply in the order of the body, and a path
    named again replaces what its earlier record wrote."""
    limit = round_size() or _DEFAULT_ROUND
    records: list[PathSnapshot] = []
    seen: set[str] = set()
    size = 0
    while len(records) < limit and size < ROUND_BYTES:
        at = run.body.cursor
        line = await run.body.line()
        if line is None:
            return records, True
        record = _checked(line, applied + len(records) + 1, run)
        if isinstance(record, LivePaths):
            run.body.push_back(line, at)
            return records, True
        if record.path in seen:
            run.body.push_back(line, at)
            return records, False
        seen.add(record.path)
        records.append(record)
        size += len(line)
    return records, False


async def _retire_path(reads: Any, run: _Run, path: str, files: list[dict[str, Any]]) -> None:
    """Tombstone every live row of `path`, which a delta deleted or a complete snapshot
    no longer lists, but for its file row: what `tombstone_file` retires, then the
    path's facet rows, which that leaves. The facet diff of the path against no record
    retires them all. The file row's tombstone is appended to `files`, which the round
    writes after its other rows have landed (`_retire_files`)."""
    await tombstone_file(
        reads, run.org, run.ns, path=path, embedding_model=run.model, file_tombstones=files
    )
    commit = run.header.commit_sha
    await _reconcile_facets(
        reads, run.org, run.ns, path, [], commit, table="code_test_facets", snapshot=True
    )


async def _retire_files(run: _Run, files: list[dict[str, Any]]) -> None:
    """Write the file rows' tombstones of the paths a round retired, once every other
    row of the round has landed: a path's file row is the last row the apply retires
    (the invariant at `_retire_unlisted`). A round that fails before this leaves the
    file rows live, and the paths to be found and retired again."""
    if files:
        await run.repo.insert_rows("code_files", files)


async def _write_file_rows(reads: Any, run: _Run, live: list[PathSnapshot]) -> None:
    """Write the file rows of a round's path snapshots, each when a shipped column
    differs from the live row's, in one insert that has landed before any other row of
    the round is written: a path's file row is the first row the apply writes (the
    invariant at `_retire_unlisted`). A round's own writes go out a table at a time, in
    the order the round first wrote to each, and an insert that fails drops the tables
    behind it, so a file row left to the round's end could be the one that is lost."""
    org, ns = run.org, run.ns
    rows = []
    for record in live:
        if record.file is None:  # `record_problem` names a live record without its file row
            raise ValidationError(f"{record.path}: a path snapshot carries its file row")
        columns = record.file.model_dump()
        held = await reads.live_files_for_path(org, ns, record.path)
        if not (held and _file_as_shipped(held[0], columns)):
            rows.append(build_row("code_files", org=org, namespace=ns, path=record.path, **columns))
    await reads.insert_rows("code_files", rows)
    await reads.flush()


async def _apply_round(run: _Run, records: list[PathSnapshot]) -> None:
    """Apply one round over one `RoundReads`: the file rows of its snapshots, then the
    deleted paths one after another, then the snapshots four at a time, then the file
    rows of the deleted paths. Each path is in the round once (`_round_of`): the round
    reads a path's live rows before it writes any. Leaving the round writes its rows;
    an insert that fails raises here, before the cursor moves.

    The file rows go first and last, each in an insert of its own that has landed apart
    from the round's other rows (`_write_file_rows`, `_retire_files`): whatever a round
    that fails has written, each of its paths has a live file row.

    The round's reads of live rows are sequentially consistent: the batch or round
    before it may have written those rows a moment ago, on another replica, and a row
    a read misses is never tombstoned."""
    cfg, model = run.cfg, run.model
    live = [r for r in records if not r.deleted]
    held = frozenset((s.qualified_name, s.symbol_id) for r in live for s in r.symbols)
    embedder = bootstrap_embedder()
    slots = asyncio.Semaphore(4)  # as a first-build slice runs its files
    tally = {"embedded": 0, "embed_stubs": 0}

    async def one(reads: Any, record: PathSnapshot) -> None:
        async with slots:
            stats = await apply_snapshot(
                reads, cfg, record, model=model, embedder=embedder, rules=run.rules, held=held
            )
        tally["embedded"] += stats.embedded
        tally["embed_stubs"] += stats.embed_stubs

    gone: list[dict[str, Any]] = []
    reads: Any  # the repository, with the round's reads answered from memory
    with sequential_reads():
        async with RoundReads(run.repo, run.org, run.ns) as reads:
            await reads.prefetch_live([r.path for r in records], model)
            await _write_file_rows(reads, run, live)
            for record in records:
                if record.deleted:
                    await _retire_path(reads, run, record.path, gone)
            # a held model call ends the round, its peers cancelled before the reads close
            await gather_or_cancel(*(one(reads, r) for r in live))
    await _retire_files(run, gone)
    # a provider that returned nothing opens the breaker: the next rounds store stubs
    _note_embed_outcome(cfg, embedder, tally)
    for name, n in (("paths", len(records)), *tally.items()):
        run.counters[name] = run.counters.get(name, 0) + n


async def _take(run: _Run) -> None:
    """Take the batch, before the pass reads any part of it: a batch row that has no
    cursor takes the cursor of the start of its body (`_START`). This is the first of
    an apply's two marks, and it is about the batch's parts.

    From that write on the batch takes no part: `code.paths_ingest` refuses one under
    the part's lease when the row has a cursor. So the bytes a pass reads are the bytes
    every later pass reads, and an offset counted in them stays true. Without it a part
    could expire after the worker read it and be stored again with other content before
    the first cursor was written, and the next pass would continue at an offset of the
    first content in the second.

    A batch that is taken counts as begun in the order of its namespace's batches
    (`later_paths_batch_begun`), and it is ready whatever parts are stored
    (`pending_paths_batches`): one whose parts are gone is read again, fails at the part
    it cannot read and is settled. It says nothing of the index. A batch whose first
    records are refused, and a delta that holds no record, is taken and has written no
    row: that is what the second mark says (`_name`). A pass whose budget is spent, and
    a batch that is refused or waits before its body is read, takes nothing."""
    if not run.batch["cursor"]:
        run.batch = await run.repo.write_paths_batch(run.batch, cursor=_START)


async def _name(run: _Run) -> None:
    """Name the batch in the entry's state (`SHIPMENT_UNFINISHED_KEY`) right before the
    pass's first write to the index, unless the state names it already. This is the
    second of an apply's two marks, and it is about the index: rows of the batch may be
    live under a head that is another commit. Whatever ends the apply before `_finish`
    (a failure, an entry that goes, a batch row or parts that expire) leaves the rows it
    wrote under that name: answers say stale, and the entry takes no other delta.

    It runs before a round of path records and before a round of retired paths, and
    nowhere else. A batch that writes no row of the index is therefore never named: one
    that is refused or has to wait, one whose first records are refused, one the
    pass's budget stops before its first round, and a delta that holds no record. A
    complete snapshot takes the row over from whatever batch it names."""
    if run.named:
        return
    batch_id = str(run.batch["batch_id"])
    with sequential_reads():
        named = await run.repo.get_state(run.org, run.ns, SHIPMENT_UNFINISHED_KEY)
    if named != batch_id:
        commit = sha_text(run.batch["commit_sha"])
        await run.repo.set_state(run.org, run.ns, SHIPMENT_UNFINISHED_KEY, batch_id, detail=commit)
    invalidate_index_as_of(run.org, run.ns)  # an answer says "stale" from here (`index_as_of`)
    run.named = True


async def _apply_records(run: _Run) -> Outcome | None:
    """Apply the batch's path records from its cursor on, a round at a time, writing the
    cursor after each. None once every record is applied; else why the pass stops. The
    batch is taken (`_take`) once the pass may go on and before its body is read: the
    first round is read here, so every read of the body, the list of live paths after
    the records too, is of a batch that is taken. It is named (`_name`) once a round's
    records are read and checked, before that round writes."""
    applied = int(run.batch["paths_applied"])
    ended = False
    while not ended:
        if why := await run.pass_ends():
            return why
        await _take(run)
        records, ended = await _round_of(run, applied)
        if not records:
            continue
        await _name(run)
        await _apply_round(run, records)
        applied += len(records)
        run.digest = _digest((r.path for r in records if not r.deleted), run.digest)
        run.batch = await run.repo.write_paths_batch(
            run.batch, cursor=run.cursor, paths_applied=applied
        )
    if applied != run.header.paths:
        raise ValidationError(
            f"the batch holds {applied} path records and its header says {run.header.paths}"
        )
    return None


# ---------------------------------------------------------------------------
# The end of a batch
# ---------------------------------------------------------------------------


async def _listed_paths(run: _Run) -> tuple[set[str], Outcome | None]:
    """(the paths the lines after the path records list, why the pass stops before it
    has read them all). Every one of those lines is a list of live paths, and only a
    complete snapshot has any. The pass is asked as before a round of records
    (`pass_ends`): before the list's first line, and again whenever the next line
    starts in another part. A pass that stops here keeps nothing of the list. The paths
    to retire are the live ones the whole list lacks, so the next pass reads it again
    from its first line, with a whole budget."""
    listed: set[str] = set()
    number, part = run.header.paths, -1
    while True:
        at = run.body.part
        if run.header.complete and at != part and at < run.header.total_parts:
            if why := await run.pass_ends():
                return listed, why
            part = at
        if (line := await run.body.line()) is None:
            return listed, None
        number += 1
        record = _checked(line, number, run)
        if not isinstance(record, LivePaths) or not run.header.complete:
            raise ValidationError("only the live paths of a complete snapshot follow its records")
        listed.update(record.live_paths)


async def _retire_unlisted(run: _Run) -> Outcome | None:
    """A complete snapshot: tombstone every live path of the entry it does not list, in
    rounds. The cursor stays at the list, so a pass that continues reads it again and
    finds fewer paths to retire. None once none is left; else why the pass stops: while
    it reads the list (`_listed_paths`), once it has read it, or before a round. The
    batch is taken by now (`_apply_records`), so the list is read from parts no upload
    replaces. A snapshot that holds no record is named (`_name`) before its first round
    here.

    The list is held to the records first, by their number and by the digest the cursor
    carries: a list that names another path than a record would retire the path that
    record wrote and keep one the snapshot does not hold."""
    listed, why = await _listed_paths(run)
    if why or not run.header.complete:
        return why
    # Reading the list may have used up the budget: the pass is asked again before it
    # retires or publishes anything, also when nothing is left to retire.
    if why := await run.pass_ends():
        return why
    if len(listed) != run.header.paths:
        raise ValidationError(
            f"the batch lists {len(listed)} live paths and holds {run.header.paths} path records"
        )
    if _digest(listed) != run.digest:
        raise ValidationError("the batch's live paths are not the paths of its records")
    # What is left to retire is read from the live file rows. They hold every path that
    # has a live row in any of the seven tables: the file row is the first row of a path
    # the apply writes (`_write_file_rows`) and the last one it retires (`_retire_files`).
    with sequential_reads():
        live = await run.repo.live_path_set(run.org, run.ns)
    for paths in rounds(sorted(live - listed), round_size() or _DEFAULT_ROUND):
        if why := await run.pass_ends():
            return why
        await _name(run)
        gone: list[dict[str, Any]] = []
        reads: Any
        with sequential_reads():  # live rows the rounds before may have just written
            async with RoundReads(run.repo, run.org, run.ns) as reads:
                await reads.prefetch_live(paths, run.model)
                for path in paths:
                    await _retire_path(reads, run, path, gone)
        await _retire_files(run, gone)
        run.counters["retired"] = run.counters.get("retired", 0) + len(paths)
    return None


def _recorded(state: IndexState, key: str) -> str:
    return str((state.get(key) or {}).get("value") or "")


def _healing(state: IndexState) -> bool:
    """Whether the combined stamp's detail names a `target`: a heal the built-in pass
    left half way, from a time this deployment indexed the entry itself."""
    try:
        detail = json.loads(str((state.get("extractor_stamp") or {}).get("detail") or "{}"))
    except ValueError:
        return False
    return isinstance(detail, dict) and bool(detail.get("target"))


async def _record_stamps(run: _Run, state: IndexState) -> None:
    """Record the running process's extractor stamps as the ones the entry's rows are at,
    unless they are recorded: a batch applies only when its header carries these stamps,
    and its instance ships only an index converged on them."""
    stages, families = stage_stamps(), language_stamps()
    had_stages = {s: _recorded(state, f"extractor_stamp_{s}") for s in STAGES}
    had_families = {f: _recorded(state, f"extractor_stamp_lang_{f}") for f in LANGUAGE_FAMILIES}
    settled = _recorded(state, "extractor_stamp") == extractor_stamp() and not _healing(state)
    if settled and had_stages == stages and had_families == families:
        return
    marked = json.dumps({"at": int(time.time()), "shipment": True})
    await run.repo.set_state(run.org, run.ns, "extractor_stamp", extractor_stamp(), detail=marked)
    await _record_stage_stamps(run.repo, run.cfg, stages, had_stages, "shipment")
    await _record_language_stamps(run.repo, run.cfg, families, had_families, "shipment")


async def _refresh_counts(run: _Run) -> None:
    """Publish the table counts and the coverage of the rows the batch moved, as the
    ingest pass does after its commits, under the key a reader of an entry another Loom
    instance indexes holds them by: its watermarks and its shipment marks, read now.
    The state and the counts are read sequentially consistent. Never fatal: both are
    cache rows."""
    from server.code.store.index import counts_fingerprint

    for refresh in (run.repo.refresh_table_counts, run.repo.refresh_coverage):
        try:
            # the counts too: a replica behind the last round would publish them without it
            with sequential_reads():
                state = await run.repo.all_state(run.org, run.ns)
                fingerprint = counts_fingerprint(state, shipped=True)
                await refresh(run.org, run.ns, fingerprint=fingerprint)
        except Exception as e:  # noqa: BLE001 — never fail an apply over a cache row
            logger.warning("paths apply: %s of %s failed: %s", refresh.__name__, run.cfg.label, e)


async def _keep_chain(run: _Run, state: IndexState) -> None:
    """Keep the header's first-parent chain in a state row of the entry, unless the row
    holds it: the worker resolves the head's history bound from that row every pass,
    and a state row, unlike the batch row, does not expire. A header without a chain
    writes an empty one, so the chain of an earlier head never stays."""
    header, detail = run.header, chain_detail(run.header.chain)
    row = state.get(SHIPMENT_CHAIN_KEY) or {}
    if (row.get("value"), row.get("detail")) != (header.commit_sha, detail):
        await run.repo.set_state(
            run.org, run.ns, SHIPMENT_CHAIN_KEY, header.commit_sha, detail=detail
        )


async def _finish(run: _Run) -> None:
    """The entry's state after a batch whose every record is applied. Each write can be
    repeated after a crash: the shipment row and the chain are written before the head,
    so a batch found at its own commit with its own shipment row is finished, not
    refused. The row that names a batch as not applied to its end
    (`SHIPMENT_UNFINISHED_KEY`) is emptied after the head is written, so it never goes
    while the head is the one the batch found. It is emptied when it names this batch,
    and by a complete snapshot whatever batch it names: a snapshot that had nothing to
    write never took the row over (`_name`), and the index is whole after it all the
    same. A batch that was taken and never named (a delta that holds no record) finds
    the row empty, or naming a batch a complete snapshot replaces."""
    repo, org, ns, header = run.repo, run.org, run.ns, run.header
    with sequential_reads():
        state: IndexState = await repo.all_state(org, ns)
    await _record_stamps(run, state)
    if header.remote_head:
        await _publish_clone_head(repo, org, ns, header.remote_head, run.cfg.git_branch)
    what = {
        "commit": header.commit_sha,
        "base": header.base_sha,
        "complete": header.complete,
        "remote_head": header.remote_head,
        "ahead": header.ahead,
        "paths": header.paths,
        "build": header.build,
        "applied_at": naive_utc_now().isoformat(timespec="seconds"),
    }
    await repo.set_state(org, ns, SHIPMENT_KEY, str(run.batch["batch_id"]), detail=json.dumps(what))
    await _keep_chain(run, state)
    if _recorded(state, "git_head") != header.commit_sha:
        how = "snapshot" if header.complete else f"delta from {header.base_sha[:12]}"
        await repo.set_state(org, ns, "git_head", header.commit_sha, detail=how)
    unfinished = _recorded(state, SHIPMENT_UNFINISHED_KEY)
    if unfinished and (header.complete or unfinished == str(run.batch["batch_id"])):
        await repo.set_state(org, ns, SHIPMENT_UNFINISHED_KEY, "")
    if header.paths or header.complete:
        await _refresh_counts(run)
    await history_bound.publish_shipped(run.cfg, repo, header.chain)
    await tier_health.record(repo, org, ns, "ingest")
    invalidate_index_as_of(org, ns)


def _off_base(run: _Run, state: IndexState) -> str:
    """Why `run`'s delta does not apply on the index `state` describes; '' when it does.

    A delta applies only on the commit it follows. The head moves only when a batch
    finishes, so a delta that continues still applies, and so does one whose finish was
    cut after it moved the head.

    Nor does a delta apply while the entry's state names another shipment as not
    applied to its end (`SHIPMENT_UNFINISHED_KEY`): that shipment left rows of its
    commit under a head it did not move, so the head is not what the index holds. The
    batch the state names is the one that goes on."""
    header, batch_id = run.header, str(run.batch["batch_id"])
    if _recorded(state, SHIPMENT_UNFINISHED_KEY) not in ("", batch_id):
        left = str((state.get(SHIPMENT_UNFINISHED_KEY) or {}).get("detail") or "")[:12]
        return (
            f"index shipment refused: the shipment at {left or 'another commit'} was not "
            "applied to its end and its rows are in this deployment's index; ship a "
            "complete snapshot"
        )
    head = _recorded(state, "git_head")
    finishing = _recorded(state, SHIPMENT_KEY) == batch_id
    if head == header.base_sha or (finishing and head == header.commit_sha):
        return ""
    return (
        f"index shipment refused: the batch follows {header.base_sha[:12]} and this "
        f"deployment's index is at {head[:12] or 'no commit'}; ship a complete snapshot"
    )


async def _older_is_ready(run: _Run) -> bool:
    """Whether an older batch of the namespace is ready (`pending_paths_batches`). The
    worker takes a namespace's oldest ready batch, so that one lacked a part when the
    worker took this one."""
    with sequential_reads():
        ready = await run.repo.pending_paths_batches(run.org, run.ns)
    return any(b["created_at"] < run.batch["created_at"] for b in ready)


async def _require_on_base(run: _Run) -> Outcome | None:
    """None when the batch applies on the index as it is: a complete snapshot at any
    head, a delta as `_off_base` says. A delta that does not is refused, which fails it
    for good, unless an older batch of its namespace is ready: then it is left pending
    (`waiting`, and nothing is written), and the next pass takes the older batch first.
    That batch may be the one this delta follows, complete since the worker took the
    delta.

    An older batch that still lacks a part holds nothing back: a shipment's parts are
    uploaded before the next shipment starts, so a delta is refused while the batch it
    follows is still being uploaded."""
    if run.header.complete:
        return None
    with sequential_reads():
        state: IndexState = await run.repo.all_state(run.org, run.ns)
    refusal = _off_base(run, state)
    if not refusal:
        return None
    if await _older_is_ready(run):
        logger.info(
            "paths apply: batch %s of %s waits: an older batch of its namespace is ready",
            run.batch["batch_id"],
            run.cfg.label,
        )
        return "waiting"
    raise ValidationError(refusal)


async def _apply(run: _Run) -> Outcome:
    """Apply `run`'s batch from its cursor: its records in rounds, then the paths a
    complete snapshot retires, then the entry's state. The batch is taken (`_take`)
    before its body is read and named in the entry's state (`_name`) before the first
    of those rounds that writes. A batch that is refused or has to wait before its
    body is read, and one the pass's budget stops there, is neither. One whose first
    records are refused, and one that has nothing to write, is taken and not named."""
    from server.embedding.embedder import get_embedder

    try:
        run.header = PathsHeader.model_validate_json(str(run.batch["header"]))
    except ValueError:
        raise ValidationError("the batch's stored header is not a header") from None
    # again at apply: the deployment may have been upgraded since the upload
    if why := path_snapshot.mismatch(run.header, run.cfg):
        raise ValidationError(path_snapshot.refusal(why))
    if why_waits := await _require_on_base(run):
        return why_waits
    run.model = get_embedder().model_name
    run.rules = denylist_for(run.cfg)
    run.body = _Body(run.repo, run.org, run.ns, run.batch)
    run.digest = _cursor(str(run.batch["cursor"]))[2]
    for phase in (_apply_records, _retire_unlisted):
        if why_stopped := await phase(run):
            return why_stopped
    # A pass whose budget has ended writes no head, whatever read used it up: the next
    # pass reads what is left of the batch again (for a complete snapshot, the list and
    # the live paths) and publishes with a whole budget.
    if why_stopped := await run.pass_ends():
        return why_stopped
    if await erasing.being_erased(run.org, run.ns):
        return "waiting"  # no state row is written under a purge
    await _finish(run)
    run.batch = await run.repo.write_paths_batch(
        run.batch, status="applied", applied_at=naive_utc_now()
    )
    return "applied"


async def _mark_failed(run: _Run, e: BaseException, kind: str = "shipment") -> None:
    """The batch is failed with the error a caller may read, and the entry's ingest tier
    says so. The rounds it applied stay: the index holds rows of two commits until the
    next complete snapshot, and until then no other delta is applied on it.

    Nothing is written here to say so. The entry's state names the batch since right
    before its first write (`_name`, `SHIPMENT_UNFINISHED_KEY`) and only `_finish`
    empties that row; a batch that failed before it was named wrote no row of the
    index. Its row keeps the cursor it was taken with (`_take`), so a failed batch that
    read its body counts as begun in its namespace's order."""
    message = caller_text(e)[:500]
    try:
        run.batch = await run.repo.write_paths_batch(run.batch, status="failed", error=message)
    except Exception as mark_err:  # noqa: BLE001 — the batch stays pending; the rest apply
        logger.warning("paths apply: marking %s failed: %s", run.batch["batch_id"], mark_err)
    failure = tier_health.ToolOutputError(getattr(e, "message", "") or message, kind=kind)
    await tier_health.record(run.repo, run.org, run.ns, "ingest", failure)


async def apply_batch(
    repo: CodeRepo,
    cfg: Any,
    batch: PathsBatch,
    *,
    stop_after: float,
    counters: dict[str, int] | None = None,
) -> Outcome:
    """Apply one pending batch for the entry `cfg`, or as much of it as fits before
    `stop_after` (a monotonic instant). `applied` and `failed` settle the batch; `partial`
    (the budget is spent) and `waiting` (an erasure, an entry that is gone or turned
    local, a held model call, a backend state that clears, a delta off its base while
    an older batch is ready) leave it pending at its cursor for the next pass.
    `counters` takes the paths applied and retired and the chunks embedded and stubbed.
    `repo` is the code store, or under the Postgres authority the store of the batch's
    claimed job (`pg_paths_jobs.JobBatches`), whose run ends the job."""
    if (str(batch["org"]), str(batch["namespace"])) != (cfg.org, cfg.namespace):
        raise ValueError("a batch is applied for the entry of its own org and namespace")
    run = _Run(repo, cfg, batch, stop_after, counters if counters is not None else {})
    batch_id = str(batch["batch_id"])
    try:
        return await _apply(run)
    except ValidationError as e:
        logger.warning("paths apply: batch %s of %s refused: %s", batch_id, cfg.label, e.message)
        await _mark_failed(run, e)
        return "failed"
    except customer.HOLDS:
        return "waiting"  # the org's model calls are held: the repository waits
    except jobs.JobLost:
        raise  # under the Postgres authority: the run no longer holds the batch's job
    except Exception as e:  # one batch must not stop the others
        if isinstance(e, _CLEARS) or is_transient_network_error(e):
            logger.warning("paths apply: batch %s of %s waits: %s", batch_id, cfg.label, e)
            pass_context.note_failure(e, cfg.namespace)
            await tier_health.record(repo, cfg.org, cfg.namespace, "ingest", e)
            return "waiting"
        logger.exception("paths apply: batch %s of %s failed", batch_id, cfg.label)
        await _mark_failed(run, e)
        return "failed"
