"""What the shipped-index tests share: an externally indexed entry, a header that fits the
running process, store rows of one small file, a shipment cut into parts, and the
repository in memory."""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from typing import Any

from server import __version__
from server.code.domain.extract.extractor_stamp import (
    extractor_stamp,
    language_stamps,
    stage_stamps,
)
from server.code.domain.index import path_snapshot as fmt
from server.code.domain.index.repos import RepoConfig
from server.core.ch import sequential_reads_active

ORG, NS = "acme", "code-x"
COMMIT, BASE, TIP = "c" * 40, "b" * 40, "d" * 40
MODEL = "fake-ngram-1024"


def entry(**overrides: Any) -> RepoConfig:
    """An operator entry another Loom instance indexes."""
    fields: dict[str, Any] = {
        "org": ORG,
        "namespace": NS,
        "repo": "acme/x",
        "git_dir": "",
        "git_remote": "https://example.invalid/acme/x.git",
        "git_branch": "main",
        "path_prefixes": ("",),
        "github_token": "",
        "indexer": "external",
        **overrides,
    }
    return RepoConfig(**fields)


def header(cfg: Any = None, **overrides: Any) -> fmt.PathsHeader:
    """A header the running process applies for `cfg`: a complete snapshot of one part at
    `COMMIT` unless the overrides say otherwise."""
    fields: dict[str, Any] = {
        "format_version": fmt.FORMAT_VERSION,
        "commit_sha": COMMIT,
        "complete": True,
        "total_parts": 1,
        "paths": 0,
        "build": __version__,
        "extractor_stamp": extractor_stamp(),
        "stage_stamps": stage_stamps(),
        "language_stamps": language_stamps(),
        "shape": fmt.shape_of(cfg if cfg is not None else entry()),
        **overrides,
    }
    if fields.get("base_sha"):
        fields["complete"] = False
    return fmt.PathsHeader(**fields)


def chunk_id(ns: str, path: str, scope: str, content: str) -> str:
    """The id the chunker gives a chunk of `content` (`Chunk.chunk_id`)."""
    digest = hashlib.sha256(content.encode()).hexdigest()
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"loom://code/{ns}/{path}#{scope}@{digest[:16]}"))


def chunk(path: str, scope: str, content: str, *, start: int = 1, ns: str = NS) -> fmt.ChunkRecord:
    """A function chunk as an indexer ships it."""
    return fmt.ChunkRecord(
        chunk_id=chunk_id(ns, path, scope, content),
        scope=scope,
        kind="function",
        start_line=start,
        end_line=start + content.count("\n"),
        content=content,
        content_hash=hashlib.sha256(content.encode()).hexdigest(),
        context_text=f"{path} {scope}\n{content}",
        lexemes=f"{path} {scope}",
        symbol_ids=[f"s:{scope}"],
        indexed_commit=COMMIT,
    )


def symbol(name: str, *, start: int = 1, commit: str = COMMIT) -> fmt.SymbolRecord:
    return fmt.SymbolRecord(
        qualified_name=name,
        symbol_id=f"s:{name}",
        name=name,
        kind="function",
        signature="()",
        start_line=start,
        end_line=start + 1,
        indexed_commit=commit,
    )


def snapshot(path: str, *bodies: tuple[str, str], commit: str = COMMIT) -> fmt.PathSnapshot:
    """A path with one function chunk and one symbol per (name, content), each on the
    lines after the one before."""
    chunks, symbols, line = [], [], 1
    for name, content in bodies:
        chunks.append(chunk(path, name, content, start=line))
        symbols.append(symbol(name, start=line))
        line += content.count("\n") + 1
    source = "".join(content for _, content in bodies).encode()
    return fmt.PathSnapshot(
        path=path,
        file=fmt.FileRecord(
            lang="python",
            module=path.rsplit("/", 1)[0] if "/" in path else "",
            content_hash=hashlib.sha256(source).hexdigest(),
            blob_sha="e" * 40,
            size_bytes=len(source),
            loc=line,
            chunk_count=len(chunks),
            symbol_count=len(symbols),
            indexed_commit=commit,
        ),
        chunks=[c.model_copy(update={"indexed_commit": commit}) for c in chunks],
        symbols=[s.model_copy(update={"indexed_commit": commit}) for s in symbols],
    )


def parts(
    records: list[fmt.PathSnapshot],
    *,
    cfg: Any = None,
    part_chars: int = fmt.MAX_PART_CHARS,
    live_paths: bool | None = None,
    **overrides: Any,
) -> tuple[fmt.PathsHeader, list[str]]:
    """(header, payloads) of a shipment of `records`: a complete snapshot, which ends
    with its live paths, unless the overrides name a `base_sha`."""
    complete = not overrides.get("base_sha")
    lines: list[Any] = list(records)
    if complete if live_paths is None else live_paths:
        lines += fmt.live_path_lines(r.path for r in records if not r.deleted)
    payloads = list(fmt.slice_parts(fmt.encode_lines(lines), part_chars))
    fields = {"paths": len(records), "total_parts": len(payloads), **overrides}
    return header(cfg, **fields), payloads


# Store rows of one small file, as ClickHouse hands them back: a FixedString as bytes, a
# UUID as an object, and the columns a shipment leaves behind.
_STAMPS = {
    "org": "indexer-org",
    "namespace": NS,
    "tombstoned_at": None,
    "created_at": datetime(2001, 1, 1),
    "version": 7,
}
PATH = "src/util.py"
CONTENT = "def add(a, b):\n    return a + b\n"
STORE_ROWS: dict[str, Any] = {
    "file": {
        **_STAMPS,
        "path": PATH,
        "lang": "python",
        "module": "src",
        "content_hash": hashlib.sha256(CONTENT.encode()).hexdigest().encode(),
        "blob_sha": b"7" * 40,
        "size_bytes": len(CONTENT),
        "loc": 3,
        "chunk_count": 1,
        "symbol_count": 1,
        "index_error": "",
        "indexed_commit": COMMIT.encode(),
    },
    "chunks": [
        {
            **_STAMPS,
            "embedding_model": MODEL,
            "path": PATH,
            "chunk_id": uuid.UUID(chunk_id(NS, PATH, "add", CONTENT)),
            "scope": "add",
            "kind": "function",
            "start_line": 1,
            "end_line": 2,
            "content": CONTENT,
            "content_hash": hashlib.sha256(CONTENT.encode()).hexdigest().encode(),
            "context_text": "src/util.py add\n" + CONTENT,
            "context_description": "adds two numbers",
            "context_source": "llm",
            "lexemes": "src util py add a b return",
            "symbol_ids": ["s:add"],
            "embedding_dim": 1024,
            "embed_attempts": 0,
            "embed_last_error": "",
            "embed_failed_at": None,
            "indexed_commit": COMMIT.encode(),
        }
    ],
    "symbols": [
        {
            **_STAMPS,
            "tier": "treesitter",
            "qualified_name": "add",
            "symbol_id": "s:add",
            "name": "add",
            "kind": "function",
            "signature": "(a, b)",
            "return_type": "int",
            "path": PATH,
            "start_line": 1,
            "end_line": 2,
            "decl_paths": [],
            "doc_comment": "Adds.",
            "scip_symbol": "",
            "indexed_commit": COMMIT.encode(),
        }
    ],
    "edges": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "tier": "treesitter",
            "edge_kind": "calls",
            "to_symbol_id": "s:mul",
            "from_symbol_id": "s:add",
            "path": PATH,
            "line": 2,
            "from_qualified_name": "add",
            "to_qualified_name": "mul",
            "confidence": 0.800000011920929,
            "indexed_commit": BASE.encode(),
            "created_at": datetime(2001, 1, 1),
            "max_version": 7,
            "is_live": 1,
        }
    ],
    "misses": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "callee_name": "log",
            "path": PATH,
            "line": 2,
            "from_symbol_id": "s:add",
            "from_qualified_name": "add",
            "call_text": "log(a)",
            "disposition": "ambiguous",
            "candidates": 3,
            "indexed_commit": COMMIT.encode(),
            "created_at": datetime(2001, 1, 1),
            "max_version": 7,
            "is_live": 1,
        }
    ],
    "guards": [
        {
            "org": "indexer-org",
            "namespace": NS,
            "from_symbol_id": "s:add",
            "path": PATH,
            "guards": ["a > 0"],
            "guard_kinds": ["if"],
            "sites": [2],
            "site_callees": [1],
            "site_guards": [[0]],
            "indexed_commit": COMMIT.encode(),
            "created_at": datetime(2001, 1, 1),
            "is_live": 1,
        }
    ],
    "facets": [
        {
            **_STAMPS,
            "facet_kind": "tag",
            "name": "no-fasttest",
            "path": PATH,
            "ordinal": 1,
            "line": 1,
            "confidence": 0.5,
            "indexed_commit": b"\x00" * 40,  # a row written with no commit
        }
    ],
}


def store_record() -> fmt.PathSnapshot:
    """`record_of` over `STORE_ROWS`."""
    return fmt.record_of(
        PATH,
        STORE_ROWS["file"],
        STORE_ROWS["chunks"],
        STORE_ROWS["symbols"],
        STORE_ROWS["edges"],
        STORE_ROWS["misses"],
        STORE_ROWS["guards"],
        STORE_ROWS["facets"],
    )


# The sort key of each index table after (org, namespace), as schema.sql has it.
_KEYS: dict[str, tuple[str, ...]] = {
    "code_files": ("path",),
    "code_chunks": ("embedding_model", "path", "chunk_id"),
    "code_symbols": ("tier", "qualified_name", "symbol_id"),
    "code_edges": ("tier", "to_symbol_id", "edge_kind", "from_symbol_id", "path", "line"),
    "code_call_sites_unresolved": ("callee_name", "path", "line", "from_symbol_id"),
    "code_caller_guards": ("from_symbol_id", "path"),
    "code_test_facets": ("path", "facet_kind", "name", "ordinal"),
    "code_contract_facets": ("facet_kind", "name", "path", "ordinal"),
}
# The FixedString columns and their widths: ClickHouse hands them back as padded bytes.
_FIXED = {"indexed_commit": 40, "blob_sha": 40, "content_hash": 64}


class MemoryStore:
    """The repository in memory, with the tables' ReplacingMergeTree semantics: an insert
    adds a version of a key, and a read returns each key's newest version while it is
    live. Reads hand a FixedString back as padded bytes and a chunk id as a UUID, as
    ClickHouse does. It records every insert, every read by name, and the state rows."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {t: {} for t in _KEYS}
        self.inserts: list[tuple[str, list[dict[str, Any]]]] = []
        self.reads: list[str] = []
        self.state: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.batches: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.parts: dict[tuple[str, str, str], dict[int, tuple[str, str]]] = {}
        self.ledger: dict[str, int] = {}  # merge commit -> merge time
        self.refreshed: list[str] = []
        self.fingerprints: list[str] = []
        self.refreshed_sequentially: list[bool] = []
        self.fail_inserts_into = ""  # a table whose next insert raises

    # -- the index tables ------------------------------------------------------------

    async def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        if rows and table == self.fail_inserts_into:
            self.fail_inserts_into = ""
            raise ConnectionError("the insert did not land")
        if rows:
            self.inserts.append((table, [dict(r) for r in rows]))
        for row in rows:
            key = (row["org"], row["namespace"], *(str(row[c]) for c in _KEYS[table]))
            held = self.tables[table].get(key)
            if held is None or row["version"] >= held["version"]:
                self.tables[table][key] = dict(row)

    def written(self, table: str = "") -> list[dict[str, Any]]:
        """Every row inserted so far, into `table` or into any."""
        return [r for t, rows in self.inserts if table in ("", t) for r in rows]

    def live(self, table: str, org: str, ns: str, **equal: Any) -> list[dict[str, Any]]:
        """The live rows of a namespace as the store holds them, text as text."""
        return [
            dict(r)
            for r in self.tables[table].values()
            if (r["org"], r["namespace"]) == (org, ns)
            and r["tombstoned_at"] is None
            and all(r[k] == v for k, v in equal.items())
        ]

    def _read(self, table: str, org: str, ns: str, **equal: Any) -> list[dict[str, Any]]:
        self.reads.append(table)
        out = []
        for row in self.live(table, org, ns, **equal):
            for column, width in _FIXED.items():
                if column in row:
                    row[column] = str(row[column]).encode().ljust(width, b"\x00")
            if "chunk_id" in row:
                row["chunk_id"] = uuid.UUID(row["chunk_id"])
            out.append(row)
        return out

    def _by_path(self, table: str, org: str, ns: str, paths: list[str], **equal: Any) -> Any:
        rows = self._read(table, org, ns, **equal)
        return {p: [r for r in rows if r["path"] == p] for p in paths}

    async def live_chunk_index_for_path(
        self, org: str, ns: str, path: str, embedding_model: str
    ) -> list[dict[str, Any]]:
        return self._read("code_chunks", org, ns, path=path, embedding_model=embedding_model)

    async def live_chunk_index_for_paths(
        self, org: str, ns: str, paths: list[str], embedding_model: str
    ) -> Any:
        return self._by_path("code_chunks", org, ns, paths, embedding_model=embedding_model)

    async def live_chunks_for_path(
        self, org: str, ns: str, path: str, embedding_model: str, *, with_embedding: bool = False
    ) -> list[dict[str, Any]]:
        return self._read("code_chunks", org, ns, path=path, embedding_model=embedding_model)

    async def chunks_full_by_ids(
        self, org: str, ns: str, path: str, embedding_model: str, chunk_ids: list[str]
    ) -> list[dict[str, Any]]:
        rows = self._read("code_chunks", org, ns, path=path, embedding_model=embedding_model)
        return [r for r in rows if str(r["chunk_id"]) in chunk_ids]

    async def live_symbols_for_path(self, org: str, ns: str, path: str, tier: str) -> Any:
        return self._read("code_symbols", org, ns, path=path, tier=tier)

    async def live_symbols_for_paths(self, org: str, ns: str, paths: list[str], tier: str) -> Any:
        return self._by_path("code_symbols", org, ns, paths, tier=tier)

    async def live_edges_for_path(self, org: str, ns: str, path: str, tier: str) -> Any:
        return self._read("code_edges", org, ns, path=path, tier=tier)

    async def live_edges_for_paths(self, org: str, ns: str, paths: list[str], tier: str) -> Any:
        return self._by_path("code_edges", org, ns, paths, tier=tier)

    async def live_call_misses_for_path(self, org: str, ns: str, path: str) -> Any:
        return self._read("code_call_sites_unresolved", org, ns, path=path)

    async def live_call_misses_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
        return self._by_path("code_call_sites_unresolved", org, ns, paths)

    async def live_call_guards_for_path(self, org: str, ns: str, path: str) -> Any:
        return self._read("code_caller_guards", org, ns, path=path)

    async def live_call_guards_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
        return self._by_path("code_caller_guards", org, ns, paths)

    async def live_facets_for_path(self, org: str, ns: str, path: str) -> Any:
        return self._read("code_test_facets", org, ns, path=path)

    async def live_facets_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
        return self._by_path("code_test_facets", org, ns, paths)

    async def live_contracts_for_path(self, org: str, ns: str, path: str) -> Any:
        return self._read("code_contract_facets", org, ns, path=path)

    async def live_contracts_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
        return self._by_path("code_contract_facets", org, ns, paths)

    async def live_files_for_path(self, org: str, ns: str, path: str) -> Any:
        return self._read("code_files", org, ns, path=path)

    async def live_files_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
        return self._by_path("code_files", org, ns, paths)

    async def live_path_set(self, org: str, ns: str) -> set[str]:
        return {str(r["path"]) for r in self._read("code_files", org, ns)}

    async def refresh_table_counts(self, org: str, ns: str, *, fingerprint: str) -> dict[str, int]:
        self.refreshed.append("table_counts")
        self.refreshed_sequentially.append(sequential_reads_active())
        self.fingerprints.append(fingerprint)
        return {}

    async def refresh_coverage(self, org: str, ns: str, *, fingerprint: str) -> Any:
        self.refreshed.append("coverage")
        self.refreshed_sequentially.append(sequential_reads_active())
        self.fingerprints.append(fingerprint)
        return {}, None, None

    async def newest_merge_among(self, org: str, ns: str, shas: list[str]) -> int:
        return max((self.ledger.get(sha, 0) for sha in shas), default=0)

    # -- the state rows --------------------------------------------------------------

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return str(self.state.get((org, ns, key), {}).get("value") or "")

    async def set_state(self, org: str, ns: str, key: str, value: str, detail: str = "") -> None:
        self.state[(org, ns, key)] = {
            "value": value,
            "detail": detail,
            "updated_at": datetime.now(UTC).replace(tzinfo=None),
        }

    async def all_state(self, org: str, ns: str) -> dict[str, dict[str, Any]]:
        return {k: dict(v) for (o, n, k), v in self.state.items() if (o, n) == (org, ns)}

    async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, dict[str, Any]]:
        held = ((key, self.state.get((org, ns, key))) for key in keys)
        return {key: dict(row) for key, row in held if row is not None}

    def state_of(self, org: str, ns: str) -> dict[str, tuple[str, str]]:
        """key -> (value, detail) of a namespace's state rows."""
        return {
            k: (v["value"], v["detail"])
            for (o, n, k), v in sorted(self.state.items())
            if (o, n) == (org, ns)
        }

    # -- the staging tables ------------------------------------------------------------

    async def get_paths_batch(self, org: str, ns: str, batch_id: str) -> dict[str, Any] | None:
        row = self.batches.get((org, ns, batch_id))
        return dict(row) if row is not None else None

    async def write_paths_batch(self, row: dict[str, Any], **changes: Any) -> dict[str, Any]:
        new = {**row, **changes, "version": int(row["version"]) + 1}
        self.batches[(str(new["org"]), str(new["namespace"]), str(new["batch_id"]))] = new
        return dict(new)

    async def paths_parts(
        self, org: str, ns: str, batch_id: str, first_seq: int, limit: int
    ) -> list[dict[str, Any]]:
        self.reads.append("code_paths_parts")
        stored = self.parts.get((org, ns, batch_id), {})
        return [
            {"seq": seq, "payload": stored[seq][0], "payload_hash": stored[seq][1].encode()}
            for seq in sorted(stored)
            if seq >= first_seq
        ][:limit]

    async def paths_parts_named(
        self, org: str, ns: str, batch_id: str, parts: dict[int, str]
    ) -> list[dict[str, Any]]:
        """The stored parts named by (seq, content hash), in order."""
        self.reads.append("code_paths_parts")
        stored = self.parts.get((org, ns, batch_id), {})
        return [
            {"seq": seq, "payload": stored[seq][0], "payload_hash": stored[seq][1].encode()}
            for seq in sorted(parts)
            if seq in stored and stored[seq][1] == parts[seq]
        ]

    async def paths_part_hash(self, org: str, ns: str, batch_id: str, seq: int) -> str:
        return self.parts.get((org, ns, batch_id), {}).get(seq, ("", ""))[1]

    async def insert_paths_part(
        self, org: str, ns: str, batch_id: str, seq: int, payload: str, payload_hash: str
    ) -> None:
        self.parts.setdefault((org, ns, batch_id), {})[seq] = (payload, payload_hash)

    async def later_paths_batch_begun(self, org: str, ns: str, created_at: datetime) -> bool:
        return any(
            (o, n) == (org, ns)
            and b["created_at"] > created_at
            and (b["status"] == "applied" or b["cursor"] != "")
            for (o, n, _), b in self.batches.items()
        )

    async def pending_paths_batches(
        self,
        org: str = "",
        ns: str = "",
        *,
        namespaces: int = 150,
        after: dict[str, Any] | None = None,
        refused: Collection[str] = (),
    ) -> list[dict[str, Any]]:
        """Each namespace's oldest pending batch that has every part stored or a
        cursor, the oldest first; with `org` and `ns`, that namespace's alone. A page
        of `namespaces`, of the ones whose oldest batch comes after the batch `after`.
        The `refused` orgs' batches are left out."""

        def order(b: dict[str, Any]) -> tuple[datetime, str, str, str]:
            return b["created_at"], str(b["batch_id"]), b["org"], b["namespace"]

        ready = [
            dict(b)
            for key, b in self.batches.items()
            if b["status"] == "pending"
            and b["org"] not in refused
            and (b["cursor"] or len(self.parts.get(key, {})) >= b["total_parts"])
        ]
        oldest: dict[tuple[str, str], dict[str, Any]] = {}
        for b in sorted(ready, key=order):
            if not ns or (b["org"], b["namespace"]) == (org, ns):
                oldest.setdefault((b["org"], b["namespace"]), b)
        page = [b for b in oldest.values() if after is None or order(b) > order(after)]
        return sorted(page, key=order)[:namespaces]

    def stage(
        self,
        batch_id: str,
        head: fmt.PathsHeader,
        payloads: list[str],
        *,
        org: str = ORG,
        ns: str = NS,
        at: int = 0,
    ) -> dict[str, Any]:
        """A pending batch with every part stored, as the upload leaves it, created `at`
        seconds after the store's first."""
        key = (org, ns, batch_id)
        self.batches[key] = {
            "org": org,
            "namespace": ns,
            "batch_id": uuid.UUID(batch_id),
            "commit_sha": head.commit_sha.encode(),
            "base_sha": head.base_sha.encode().ljust(40, b"\x00"),
            "complete": head.complete,
            "total_parts": head.total_parts,
            "header": head.canonical(),
            "status": "pending",
            "error": "",
            "cursor": "",
            "paths_applied": 0,
            "applied_at": None,
            "created_at": datetime(2001, 1, 1) + timedelta(seconds=at),
            "version": 1,
        }
        self.parts[key] = {
            seq: (payload, hashlib.sha256(payload.encode()).hexdigest())
            for seq, payload in enumerate(payloads)
        }
        return dict(self.batches[key])

    def batch(self, batch_id: str, org: str = ORG, ns: str = NS) -> dict[str, Any]:
        return self.batches[(org, ns, batch_id)]
