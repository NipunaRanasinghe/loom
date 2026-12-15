"""The wire format of a shipped index: what one Loom instance (the indexer instance)
sends another (the serving deployment) for an entry the receiver does not index itself.

A shipment is a header and a body. The header says what the body is: the commit its rows
are at, the commit a delta follows, the build, extractor stamps and row-shaping settings
that produced them, the remote tip and the head's first-parent chain. The body is JSON
Lines: one path snapshot a line (the path's live rows in `code_files`, `code_chunks`,
`code_symbols`, `code_edges`, `code_call_sites_unresolved`, `code_caller_guards` and
`code_test_facets`), a deleted path, or, ending a complete snapshot, the paths it holds.
The body travels in parts, each the base64 text of one gzip member of a slice of it.

No model here has an org, a namespace, a version, a label or a vector: the receiver
sets them. Every model forbids a field it does not name, so a line that carries one is
refused. Both directions live here: `record_of` and the part encoder build a shipment,
the models, `parse_line`, `record_problem` and `decode_part` read one.
"""

from __future__ import annotations

import base64
import binascii
import gzip
import hashlib
import json
import re
import uuid
import zlib
from collections.abc import Iterable, Iterator, Sequence
from typing import Annotated, Any, Literal, Self, cast

import pydantic
from pydantic import BaseModel, ConfigDict, Field, PrivateAttr, model_validator

from server import __version__
from server.code.domain.extract.extractor_stamp import (
    LANGUAGE_FAMILIES,
    STAGES,
    extractor_stamp,
    language_stamps,
    stage_stamps,
)
from server.code.domain.index.remote import repo_key
from server.settings import settings

# A build reads the version it writes and refuses any other: a format change is another
# number.
FORMAT_VERSION = 1
# The longest payload, as text. A client chooses its part size under it.
# not a setting: the cap on a request is LOOM_MAX_REQUEST_BYTES
MAX_PART_CHARS = 4 * 1024 * 1024
# not a setting: a gzip member of one byte fits it, so the part encoder always ends
MIN_PART_CHARS = 64
# not a setting: with the part cap it bounds a batch, whose parts one read counts
MAX_PARTS = 16384
# not a setting: what one stored part may inflate to in the apply's memory
MAX_DECODED_PART_BYTES = 64 * 1024 * 1024
# not a setting: one path's rows, which the apply holds as one line
MAX_RECORD_BYTES = 32 * 1024 * 1024
# not a setting: `history_bound.CHAIN_COMMITS`, the commits the bound is resolved from
CHAIN_MAX = 200
# How many paths one `live_paths` line lists.
LIVE_PATHS_PER_LINE = 2000

_SHA40 = re.compile(r"[0-9a-f]{40}")
_SHA64 = re.compile(r"[0-9a-f]{64}")
_LIVE_PATHS_LINE = re.compile(rb'\s*\{\s*"live_paths"\s*:')
# How much of one side's value a mismatch sentence shows.
_SHOWN_CHARS = 160
# How much of a path a record's refusal shows.
_SHOWN_PATH_CHARS = 200

_U8 = Annotated[int, Field(ge=0, le=0xFF)]
_U16 = Annotated[int, Field(ge=0, le=0xFFFF)]
_U32 = Annotated[int, Field(ge=0, le=0xFFFFFFFF)]

ChunkKind = Literal["function", "class_skeleton", "comment_block", "file_header", "other"]
ContextSource = Literal["structural", "llm"]
EdgeKind = Literal[
    "calls", "includes", "inherits", "overrides", "uses_type", "fixture_use", "reads", "writes"
]
Disposition = Literal["unresolved", "ambiguous"]


# ---------------------------------------------------------------------------
# The header
# ---------------------------------------------------------------------------


class PathsHeader(BaseModel):
    """What one shipment of an index is: its commit, the build and settings behind it.

    It rides part 0 of the upload and is stored with the batch. It never names an org,
    and the namespace it carries in `shape` is compared with the entry's, never used to
    address a row."""

    model_config = ConfigDict(extra="forbid")

    # The format the body is written in; a deployment applies only its own version.
    format_version: int = Field(ge=0)
    # The commit the shipped rows are at: the indexer's indexed commit, 40 hex characters.
    commit_sha: str
    # The commit a delta follows, 40 hex characters; '' for a complete snapshot.
    base_sha: str = ""
    # True when the body holds every live path of the indexer's index; false for a delta.
    complete: bool = False
    # How many parts the body is uploaded in (1..16384).
    total_parts: int = Field(ge=1, le=MAX_PARTS)
    # Path records in the body: snapshots plus deleted paths.
    paths: _U32
    # The indexer's Loom version; a deployment applies only a shipment of its own build.
    build: str = Field(min_length=1, max_length=64)
    # The indexer's extractor stamp.
    extractor_stamp: str = Field(max_length=64)
    # The indexer's stamp per ingest stage (chunk, symbol, edge, guard).
    stage_stamps: dict[str, str] = Field(max_length=16)
    # The indexer's stamp per language family.
    language_stamps: dict[str, str] = Field(max_length=16)
    # The entry's scope and the row-shaping settings on the indexer, each value as
    # canonical JSON of at most 4096 characters; it must equal the deployment's own.
    shape: dict[str, str] = Field(max_length=64)
    # The branch tip the indexer last fetched, 40 hex characters; '' when unknown.
    remote_head: str = ""
    # First-parent commits between `commit_sha` and `remote_head`; -1 when unknown.
    ahead: int = Field(default=-1, ge=-1, le=0xFFFFFFFF)
    # Up to 200 [sha, committer time in unix seconds] pairs of the head's first-parent
    # history, the head first; empty when the indexer could not read it.
    chain: list[tuple[str, int]] = Field(default_factory=list, max_length=CHAIN_MAX)

    @model_validator(mode="after")
    def _fits(self) -> Self:
        """The commits are commit ids (they reach state rows and later git arguments),
        and the header says one thing: a delta on its base, or a complete snapshot."""
        if not _SHA40.fullmatch(self.commit_sha):
            raise ValueError("commit_sha must be 40 hex characters")
        for name in ("base_sha", "remote_head"):
            if getattr(self, name) and not _SHA40.fullmatch(getattr(self, name)):
                raise ValueError(f"{name} must be 40 hex characters or empty")
        if bool(self.base_sha) == self.complete:
            raise ValueError("a shipment names base_sha (a delta) or complete, exactly one")
        for sha, at in self.chain:
            if not _SHA40.fullmatch(sha) or not 0 <= at <= 0xFFFFFFFF:
                raise ValueError("chain holds [40 hex characters, unix seconds] pairs")
        if self.chain and self.chain[0][0] != self.commit_sha:
            raise ValueError("chain starts at commit_sha")
        for name, longest in (("stage_stamps", 64), ("language_stamps", 64), ("shape", 4096)):
            held: dict[str, str] = getattr(self, name)
            if any(len(k) > 64 or len(v) > longest for k, v in held.items()):
                raise ValueError(f"{name} holds keys of at most 64 and values of {longest}")
        return self

    def canonical(self) -> str:
        """The header as the batch row stores it, and as two uploads of part 0 compare."""
        return json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _shape_settings() -> dict[str, Any]:
    """The settings that decide what rows a file yields, each read as the instance holds
    it. A setting that shapes a row joins this list; a resource bound of the parse (its
    time, its memory) and what a model writes (a chunk's description) do not: two
    instances may differ in those and still hold the same index."""
    return {
        "code_chunk_max_chars": settings.code_chunk_max_chars,
        "code_ingest_max_file_bytes": settings.code_ingest_max_file_bytes,
        "code_ingest_denylist_builtin": settings.code_ingest_denylist_builtin,
        "code_sql_statement_records": settings.code_sql_statement_records,
        "code_sql_chunk_target_chars": settings.code_sql_chunk_target_chars,
        "code_py_sql_islands": settings.code_py_sql_islands,
        "code_sql_column_lineage": settings.code_sql_column_lineage,
        "code_shell_islands": settings.code_shell_islands,
        "code_shell_chunk_target_chars": settings.code_shell_chunk_target_chars,
        "code_host_islands": settings.code_host_islands,
    }


def shape_of(cfg: Any) -> dict[str, str]:
    """What decides an entry's rows: the repository they are built from, its namespace
    (a chunk's id holds it), its branch, its scope and the row-shaping settings. Each
    value is canonical JSON, so two maps compare as text and a refusal can show both
    sides.

    The repository is the key `repo_key` gives the entry: the host and the path of
    its remote, in lower case and with no credential; when the remote is a local path
    or a `file://` mirror, the entry's `repo`, read as GitHub's unless its first segment
    names a host. Two entries with one namespace, branch and scope are otherwise one
    shape, and a snapshot built from another repository would be taken: one of another
    owner and name, and one of the same owner and name on another host. The remote
    itself, which can carry a credential, is never in a header."""
    entry: dict[str, Any] = {
        "repo": repo_key(str(cfg.repo or ""), str(cfg.git_remote or "")),
        "namespace": cfg.namespace,
        "git_branch": cfg.git_branch,
        "path_prefixes": sorted(p for p in cfg.path_prefixes if p),
        "exclude": sorted(cfg.exclude),
        "embed_exclude": sorted(cfg.embed_exclude),
        "include_contrib_paths": sorted(cfg.include_contrib_paths),
        "include_contrib": cfg.include_contrib,
        "exclude_generated": cfg.exclude_generated,
        "ignore_file": cfg.ignore_file,
    }
    return {key: _canonical(value) for key, value in {**entry, **_shape_settings()}.items()}


def _shown(value: Any) -> str:
    text = str(value) if value not in ("", None) else "(unset)"
    return text if len(text) <= _SHOWN_CHARS else text[: _SHOWN_CHARS - 1] + "…"


def _pairs(header: PathsHeader, cfg: Any) -> Iterator[tuple[str, Any, Any]]:
    """(name, the indexer's value, this deployment's) of everything a header must share
    with the process that applies it, in the order a mismatch is reported."""
    yield "format_version", header.format_version, FORMAT_VERSION
    yield "build", header.build, __version__
    yield "extractor_stamp", header.extractor_stamp, extractor_stamp()
    ours_stages, ours_families = stage_stamps(), language_stamps()
    for stage in STAGES:
        yield f"extractor_stamp_{stage}", header.stage_stamps.get(stage), ours_stages.get(stage)
    for family in LANGUAGE_FAMILIES:
        name = f"extractor_stamp_lang_{family}"
        yield name, header.language_stamps.get(family), ours_families.get(family)
    ours_shape = shape_of(cfg)
    for key in sorted({*header.shape, *ours_shape}):
        yield f"shape.{key}", header.shape.get(key), ours_shape.get(key)


def mismatch(header: PathsHeader, cfg: Any) -> str:
    """Why this process must not apply a shipment with `header` for the entry `cfg`: the
    first thing the indexer and this deployment differ in, with both values; '' when the
    header fits. Rows built by another build, extractor or setting are not the rows this
    deployment would have built, and the stamps it records after an apply would name
    rows they do not describe."""
    for name, theirs, ours in _pairs(header, cfg):
        if (theirs or "") != (ours or ""):
            return (
                f"the indexer's {name} is {_shown(theirs)} and this deployment's is {_shown(ours)}"
            )
    return ""


def refusal(why: str) -> str:
    """The sentence a mismatched shipment is refused with, at upload and at apply."""
    return (
        f"index shipment refused: {why}; run the indexer instance at this deployment's "
        "build with the same entry settings, then ship a complete snapshot"
    )


# ---------------------------------------------------------------------------
# The body: one record a line
# ---------------------------------------------------------------------------


class _Strict(BaseModel):
    """A record names every field it may carry, and a JSON value is of its field's type:
    a number is not read from a string."""

    model_config = ConfigDict(extra="forbid", strict=True)


class _PathRow(_Strict):
    """A row whose table keys it by its file's path. The path is the snapshot's and does
    not travel in the row: `placed` gives it the path of the snapshot it rides in, which
    the key-diffs read as `.path`."""

    _path: str = PrivateAttr(default="")

    @property
    def path(self) -> str:
        return self._path

    def placed(self, path: str) -> Self:
        self._path = path
        return self


class FileRecord(_Strict):
    """A `loom.code_files` row."""

    lang: str = ""
    module: str = ""
    content_hash: str = ""
    blob_sha: str = ""
    size_bytes: _U32 = 0
    loc: _U32 = 0
    chunk_count: _U16 = 0
    symbol_count: _U16 = 0
    index_error: str = ""
    indexed_commit: str = ""


class ChunkRecord(_Strict):
    """A `loom.code_chunks` row without its label and vector."""

    chunk_id: str
    scope: str = ""
    kind: ChunkKind = "other"
    start_line: _U32 = 0
    end_line: _U32 = 0
    content: str
    content_hash: str
    context_text: str = ""
    context_description: str = ""
    context_source: ContextSource = "structural"
    lexemes: str = ""
    symbol_ids: list[str] = []
    indexed_commit: str = ""


class SymbolRecord(_Strict):
    """A parser-tier `loom.code_symbols` row."""

    qualified_name: str
    symbol_id: str
    name: str = ""
    kind: str = ""
    signature: str = ""
    return_type: str = ""
    start_line: _U32 = 0
    end_line: _U32 = 0
    doc_comment: str = ""
    indexed_commit: str = ""

    @property
    def id(self) -> str:
        """The name the symbol key-diff reads the id by."""
        return self.symbol_id


class EdgeRecord(_PathRow):
    """A parser-tier `loom.code_edges` row."""

    edge_kind: EdgeKind
    to_symbol_id: str
    from_symbol_id: str
    line: _U32 = 0
    from_qualified_name: str = ""
    to_qualified_name: str = ""
    confidence: float = 1.0
    indexed_commit: str = ""


class MissRecord(_PathRow):
    """A `loom.code_call_sites_unresolved` row."""

    callee_name: str
    line: _U32 = 0
    from_symbol_id: str
    from_qualified_name: str = ""
    call_text: str = ""
    disposition: Disposition
    candidates: _U16 = 0
    indexed_commit: str = ""


class GuardRecord(_PathRow):
    """A `loom.code_caller_guards` row."""

    from_symbol_id: str
    guards: list[str] = []
    guard_kinds: list[str] = []
    sites: list[_U32] = []
    site_callees: list[_U32] = []
    site_guards: list[list[_U8]] = []
    indexed_commit: str = ""


class FacetRecord(_Strict):
    """A `loom.code_test_facets` row."""

    facet_kind: str
    name: str
    ordinal: _U16 = 0
    line: _U32 = 0
    confidence: float = 1.0
    indexed_commit: str = ""

    @property
    def kind(self) -> str:
        """The name the facet key-diff reads the kind by."""
        return self.facet_kind


class PathSnapshot(_Strict):
    """One path of a shipment: its live rows, or `deleted`."""

    path: str
    deleted: bool = False
    file: FileRecord | None = None
    chunks: list[ChunkRecord] = []
    symbols: list[SymbolRecord] = []
    edges: list[EdgeRecord] = []
    misses: list[MissRecord] = []
    guards: list[GuardRecord] = []
    facets: list[FacetRecord] = []

    def rows(self) -> dict[str, Sequence[Any]]:
        """The record's row lists by field name."""
        return {
            "chunks": self.chunks,
            "symbols": self.symbols,
            "edges": self.edges,
            "misses": self.misses,
            "guards": self.guards,
            "facets": self.facets,
        }

    def model_post_init(self, _context: Any) -> None:
        """Every row keyed by a path takes this record's: a record read from a line or
        built from store rows cannot hold a row of another path."""
        for row in (*self.edges, *self.misses, *self.guards):
            row.placed(self.path)


class LivePaths(_Strict):
    """Paths a complete snapshot holds. The lines of this kind end the body and together
    list every path with a snapshot in the batch."""

    live_paths: list[str]


def parse_line(line: bytes) -> tuple[PathSnapshot | LivePaths | None, str]:
    """One line of a body as (its record, ''), or (None, why it is no record): the first
    field at fault and what is wrong with it, never a value. The reason is returned, not
    raised, so a caller that fails a batch over it keeps no caught exception's text."""
    model = LivePaths if _LIVE_PATHS_LINE.match(line) else PathSnapshot
    try:
        return model.model_validate_json(line), ""
    except pydantic.ValidationError as e:
        first = e.errors(include_url=False, include_input=False, include_context=False)[0]
        where = ".".join(str(x) for x in first["loc"]) or "the line"
        return None, f"not a path record (at {where}: {first['type']})"


def _shown_path(path: str) -> str:
    return path if len(path) <= _SHOWN_PATH_CHARS else path[: _SHOWN_PATH_CHARS - 1] + "…"


def _path_problem(path: str) -> str:
    """What makes `path` no repository-relative path; '' for one that is."""
    if not path:
        return "a path record names no path"
    if len(path) > 4096:
        return "a path is longer than 4096 characters"
    if "\x00" in path:
        return "a path holds a NUL"
    shown = _shown_path(path)
    if path.startswith("/"):
        return f"{shown}: the path is absolute"
    if any(segment in ("", ".", "..") for segment in path.split("/")):
        return f"{shown}: the path has an empty, `.` or `..` segment"
    return ""


def _hex_problem(record: PathSnapshot) -> str:
    """The first field of `record` that must be empty or a hex id of its column's width
    and is neither."""
    file = record.file
    if file is not None:
        if file.content_hash and not _SHA64.fullmatch(file.content_hash):
            return "file.content_hash"
        if file.blob_sha and not _SHA40.fullmatch(file.blob_sha):
            return "file.blob_sha"
        if file.indexed_commit and not _SHA40.fullmatch(file.indexed_commit):
            return "file.indexed_commit"
    for name, rows in record.rows().items():
        for i, row in enumerate(rows):
            if row.indexed_commit and not _SHA40.fullmatch(row.indexed_commit):
                return f"{name}.{i}.indexed_commit"
    return ""


def _chunk_problem(record: PathSnapshot) -> str:
    """The first chunk field at fault: an id that is not a UUID as ClickHouse prints
    one, or a hash that is not the content's."""
    for i, chunk in enumerate(record.chunks):
        try:
            canonical = str(uuid.UUID(chunk.chunk_id))
        except ValueError:
            canonical = ""
        if canonical != chunk.chunk_id:
            return f"chunks.{i}.chunk_id"
        digest = hashlib.sha256(chunk.content.encode("utf-8", "replace")).hexdigest()
        if digest != chunk.content_hash:
            return f"chunks.{i}.content_hash"
    return ""


def record_problem(record: PathSnapshot) -> str:
    """Why the apply must not write `record`, '' when it may: a path that is not
    repository-relative, a deleted record with rows or a live one with no file row, a
    commit or hash that is not one (these values reach state rows and later git
    arguments), a chunk id that is not a UUID or a chunk hash that is not its content's,
    a list of more than 65,535 rows. The sentence names the path and the field, never a
    value."""
    if why := _path_problem(record.path):
        return why
    shown = _shown_path(record.path)
    held = [name for name, rows in record.rows().items() if rows]
    if record.deleted and (record.file is not None or held):
        return f"{shown}: a deleted path carries no row"
    if not record.deleted and record.file is None:
        return f"{shown}: a path snapshot carries its file row"
    for name, rows in record.rows().items():
        if len(rows) > 0xFFFF:
            return f"{shown}: {name} holds more than 65535 rows"
    if field := _hex_problem(record) or _chunk_problem(record):
        return f"{shown}: {field} is not what its column holds"
    return ""


# ---------------------------------------------------------------------------
# Building a shipment
# ---------------------------------------------------------------------------


def _text(value: Any) -> str:
    """A stored value as text: ClickHouse hands a FixedString back as bytes, padded with
    NULs, and a UUID as an object."""
    if isinstance(value, bytes | bytearray):
        return bytes(value).decode("utf-8", "replace").rstrip("\x00")
    return str(value if value is not None else "").rstrip("\x00")


def _commit(row: dict[str, Any]) -> str:
    return _text(row.get("indexed_commit"))


def _file_record(row: dict[str, Any]) -> FileRecord:
    return FileRecord(
        lang=_text(row.get("lang")),
        module=_text(row.get("module")),
        content_hash=_text(row.get("content_hash")),
        blob_sha=_text(row.get("blob_sha")),
        size_bytes=int(row.get("size_bytes") or 0),
        loc=int(row.get("loc") or 0),
        chunk_count=int(row.get("chunk_count") or 0),
        symbol_count=int(row.get("symbol_count") or 0),
        index_error=_text(row.get("index_error")),
        indexed_commit=_commit(row),
    )


def _chunk_record(row: dict[str, Any]) -> ChunkRecord:
    return ChunkRecord(
        chunk_id=_text(row.get("chunk_id")),
        scope=_text(row.get("scope")),
        kind=cast(ChunkKind, _text(row.get("kind")) or "other"),
        start_line=int(row.get("start_line") or 0),
        end_line=int(row.get("end_line") or 0),
        content=_text(row.get("content")),
        content_hash=_text(row.get("content_hash")),
        context_text=_text(row.get("context_text")),
        context_description=_text(row.get("context_description")),
        context_source=cast(ContextSource, _text(row.get("context_source")) or "structural"),
        lexemes=_text(row.get("lexemes")),
        symbol_ids=[_text(s) for s in row.get("symbol_ids") or []],
        indexed_commit=_commit(row),
    )


def _symbol_record(row: dict[str, Any]) -> SymbolRecord:
    return SymbolRecord(
        qualified_name=_text(row.get("qualified_name")),
        symbol_id=_text(row.get("symbol_id")),
        name=_text(row.get("name")),
        kind=_text(row.get("kind")),
        signature=_text(row.get("signature")),
        return_type=_text(row.get("return_type")),
        start_line=int(row.get("start_line") or 0),
        end_line=int(row.get("end_line") or 0),
        doc_comment=_text(row.get("doc_comment")),
        indexed_commit=_commit(row),
    )


def _edge_record(row: dict[str, Any]) -> EdgeRecord:
    return EdgeRecord(
        edge_kind=cast(EdgeKind, _text(row.get("edge_kind"))),
        to_symbol_id=_text(row.get("to_symbol_id")),
        from_symbol_id=_text(row.get("from_symbol_id")),
        line=int(row.get("line") or 0),
        from_qualified_name=_text(row.get("from_qualified_name")),
        to_qualified_name=_text(row.get("to_qualified_name")),
        confidence=float(row.get("confidence", 1.0)),
        indexed_commit=_commit(row),
    )


def _miss_record(row: dict[str, Any]) -> MissRecord:
    return MissRecord(
        callee_name=_text(row.get("callee_name")),
        line=int(row.get("line") or 0),
        from_symbol_id=_text(row.get("from_symbol_id")),
        from_qualified_name=_text(row.get("from_qualified_name")),
        call_text=_text(row.get("call_text")),
        disposition=cast(Disposition, _text(row.get("disposition"))),
        candidates=int(row.get("candidates") or 0),
        indexed_commit=_commit(row),
    )


def _guard_record(row: dict[str, Any]) -> GuardRecord:
    return GuardRecord(
        from_symbol_id=_text(row.get("from_symbol_id")),
        guards=[_text(g) for g in row.get("guards") or []],
        guard_kinds=[_text(k) for k in row.get("guard_kinds") or []],
        sites=[int(s) for s in row.get("sites") or []],
        site_callees=[int(s) for s in row.get("site_callees") or []],
        site_guards=[[int(i) for i in site] for site in row.get("site_guards") or []],
        indexed_commit=_commit(row),
    )


def _facet_record(row: dict[str, Any]) -> FacetRecord:
    return FacetRecord(
        facet_kind=_text(row.get("facet_kind")),
        name=_text(row.get("name")),
        ordinal=int(row.get("ordinal") or 0),
        line=int(row.get("line") or 0),
        confidence=float(row.get("confidence", 1.0)),
        indexed_commit=_commit(row),
    )


def record_of(
    path: str,
    file_row: dict[str, Any],
    chunks: Iterable[dict[str, Any]],
    symbols: Iterable[dict[str, Any]],
    edges: Iterable[dict[str, Any]],
    misses: Iterable[dict[str, Any]],
    guards: Iterable[dict[str, Any]],
    facets: Iterable[dict[str, Any]],
) -> PathSnapshot:
    """The snapshot of `path` from its live store rows: the file row, the chunks under
    the instance's own label, the parser-tier symbols and edges, the declined call
    sites, the caller guards and the facets. Each record keeps the columns the format
    ships and its row's own `indexed_commit`."""
    return PathSnapshot(
        path=path,
        file=_file_record(file_row),
        chunks=[_chunk_record(r) for r in chunks],
        symbols=[_symbol_record(r) for r in symbols],
        edges=[_edge_record(r) for r in edges],
        misses=[_miss_record(r) for r in misses],
        guards=[_guard_record(r) for r in guards],
        facets=[_facet_record(r) for r in facets],
    )


def deleted_record(path: str) -> PathSnapshot:
    """The record of a path the indexer's index no longer holds."""
    return PathSnapshot(path=path, deleted=True)


def live_path_lines(paths: Iterable[str]) -> Iterator[LivePaths]:
    """The lines that end a complete snapshot: `paths` in lists of `LIVE_PATHS_PER_LINE`."""
    batch: list[str] = []
    for path in paths:
        batch.append(path)
        if len(batch) == LIVE_PATHS_PER_LINE:
            yield LivePaths(live_paths=batch)
            batch = []
    if batch:
        yield LivePaths(live_paths=batch)


def encode_lines(records: Iterable[PathSnapshot | LivePaths]) -> Iterator[bytes]:
    """Each record as one line of the body: its JSON without the fields at their default,
    then a newline."""
    for record in records:
        yield record.model_dump_json(exclude_defaults=True).encode() + b"\n"


def _encoded(data: bytes) -> str:
    return base64.b64encode(gzip.compress(data, mtime=0)).decode("ascii")


def _fitting(data: bytes, part_chars: int) -> tuple[str, int]:
    """(payload, bytes taken) for the longest prefix of `data`, by halving, whose payload
    is at most `part_chars` characters."""
    take = len(data)
    payload = _encoded(data)
    while len(payload) > part_chars and take > 1:
        take = max(1, take // 2)
        payload = _encoded(data[:take])
    return payload, take


def slice_parts(lines: Iterable[bytes], part_chars: int) -> Iterator[str]:
    """The body `lines` as payloads of at most `part_chars` characters each, in order: the
    base64 text of one gzip member of a slice of the body. A slice may end inside a
    line. It gathers four times `part_chars` of the body, compresses, and halves the
    slice while its payload is too long. An empty body is one payload."""
    if not MIN_PART_CHARS <= part_chars <= MAX_PART_CHARS:
        raise ValueError(f"a part is {MIN_PART_CHARS}..{MAX_PART_CHARS} characters")
    gather = 4 * part_chars
    pending = bytearray()
    sent = False
    for line in lines:
        pending += line
        while len(pending) >= gather:
            payload, taken = _fitting(bytes(pending[:gather]), part_chars)
            del pending[:taken]
            sent = True
            yield payload
    while pending or not sent:
        payload, taken = _fitting(bytes(pending[:gather]), part_chars)
        del pending[:taken]
        sent = True
        yield payload


def part_problem(payload: str) -> str:
    """Why `payload` is no part, read without inflating it: over the cap, not base64, or
    not gzip by its first two bytes. '' for one that may be a part."""
    if len(payload) > MAX_PART_CHARS:
        return f"a part is at most {MAX_PART_CHARS} characters; this one is {len(payload)}"
    try:
        data = base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError):
        return "the part is not base64 text"
    if data[:2] != b"\x1f\x8b":
        return "the part is not a gzip member"
    return ""


def decode_part(payload: str) -> bytes:
    """The slice of the body a payload carries. `ValueError` for text that is not the
    base64 of one complete gzip member with nothing after it, and for one that inflates
    past `MAX_DECODED_PART_BYTES`: the inflater stops one byte past the cap."""
    try:
        data = base64.b64decode(payload, validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("the part is not base64 text") from None
    inflater = zlib.decompressobj(wbits=31)
    try:
        body = inflater.decompress(data, MAX_DECODED_PART_BYTES + 1)
    except zlib.error:
        raise ValueError("the part is not a gzip member") from None
    if len(body) > MAX_DECODED_PART_BYTES:
        raise ValueError(f"the part inflates past {MAX_DECODED_PART_BYTES} bytes")
    if not inflater.eof:
        raise ValueError("the part is not one complete gzip member")
    if inflater.unused_data:
        raise ValueError("the part holds bytes after its gzip member")
    return body
