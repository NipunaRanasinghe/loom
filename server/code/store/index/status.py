"""What code.index_status and code.repos report: coverage and its gaps,
index errors, recent indexed commits, live row counts per table (cached
per process on the state fingerprint, and published as shared state), and
chunk embed coverage.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from server.code.domain.extract.lang_reference import UNEMBEDDED_BY_DESIGN
from server.code.domain.extract.lang_text import LANE_EXTENSIONS, TEXT_LANG, TEXT_SOURCE_LANGUAGES
from server.code.domain.index.state import (
    SHIPMENT_KEY,
    SHIPMENT_UNFINISHED_KEY,
    IndexState,
    StateEntry,
)
from server.code.store.index.base import CodeRepoBase
from server.core.ttl_cache import TtlCache
from server.core.vectors.code_tables import code_vector_table
from server.settings import settings

logger = logging.getLogger(__name__)


def counts_kept_s() -> float:
    """How long a namespace's counts are kept: the longer of the two max ages, since a
    reader checks the one for the namespace's stage."""
    return max(settings.code_status_building_counts_ttl_s, settings.code_status_steady_counts_ttl_s)


# (org, ns) -> (state fingerprint, read at, counts). See CodeRepo.table_counts.
_COUNTS_CACHE: TtlCache[tuple[str, str], tuple[str, float, dict[str, int]]] = TtlCache(
    counts_kept_s, name="code.table_counts", maxsize=256
)


# Every compiler tier's watermark moves the symbol and edge
# counts, not only the C++ and Python ones.
_FINGERPRINT_KEYS = (
    "git_head",
    "scip_commit",
    "scip_commit_py",
    "scip_commit_ts",
    "scip_commit_go",
    "pr_cursor",
)


# The counts row's own fingerprint leaves pr_cursor out — the
# PR-history cursor moves every few minutes and only code_pr_history's count
# follows it, which the max-age ceiling covers; busting seven scans on it
# would make every code.repos poll rescan the tables.
_COUNTS_KEYS = ("git_head", "scip_commit", "scip_commit_py", "scip_commit_ts", "scip_commit_go")

# The extensions whose text rows `coverage` counts: the source languages read as text, and
# the lanes' own, whose rows from before their lane stay text until re-read.
_TEXT_SOURCE_EXTS = sorted(set(TEXT_SOURCE_LANGUAGES) | set(LANE_EXTENSIONS))
_MAX_TEXT_EXTS = 100  # not a setting: more distinct text-language extensions than the table names


def parse_shared_coverage(
    row: StateEntry | None, fingerprint: str
) -> tuple[dict[str, Any], dict[str, int]] | None:
    """The published coverage and gap counts when the row's fingerprint is the
    caller's; None otherwise (missing, stale, unparsable, or without its gap counts or its
    text extensions, which a build before them did not publish)."""
    if not row or str(row.get("detail") or "") != fingerprint:
        return None
    try:
        parsed = json.loads(row.get("value") or "")
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict) or not isinstance(parsed.get("cov"), dict):
        return None
    if "text_exts" not in parsed["cov"]:
        return None
    gaps = parsed.get("gaps")
    if not isinstance(gaps, dict):
        return None
    return parsed["cov"], {str(k): int(v) for k, v in gaps.items()}


def _coverage_embedded(raw: str | None) -> int | None:
    """The embedded chunks a published coverage row counts, None without a readable one."""
    try:
        return sum(int(c.get("embedded") or 0) for c in json.loads(raw or "")["cov"]["chunks"])
    except (TypeError, ValueError, KeyError, AttributeError):
        return None


def _json_time(o: Any) -> str:
    """JSON for the published rows: a datetime as ISO text, anything else as str."""
    iso = getattr(o, "isoformat", None)
    return iso() if callable(iso) else str(o)


def counts_fingerprint(state: IndexState, *, shipped: bool = False) -> str:
    """The watermarks whose move changes the code_* row counts (not the PR
    cursor — see _COUNTS_KEYS). `shipped`: an entry another Loom instance indexes,
    whose key also holds its shipment marks: a complete snapshot of the head's own
    commit changes its rows and leaves its head where it was."""
    keys = (*_COUNTS_KEYS, SHIPMENT_KEY, SHIPMENT_UNFINISHED_KEY) if shipped else _COUNTS_KEYS
    return "|".join(str((state.get(k) or {}).get("value") or "") for k in keys)


def state_fingerprint(state: IndexState) -> str:
    """The watermarks that move when a writer changes row counts, joined into
    one comparable string. Any other state key (calibration, cursors of
    read-only jobs) is deliberately excluded so it cannot bust the cache."""
    return "|".join(str((state.get(k) or {}).get("value") or "") for k in _FINGERPRINT_KEYS)


class StatusMixin(CodeRepoBase):
    """Coverage, row counts and index health."""

    async def refresh_coverage(
        self, org: str, ns: str, *, fingerprint: str | None = None, must_land: bool = False
    ) -> tuple[dict[str, Any], dict[str, int] | None, Exception | None]:
        """Compute `coverage` and `coverage_gaps` once
        and publish them as the shared `coverage` state row (value = JSON,
        detail = counts fingerprint), the way `refresh_table_counts` publishes
        the counts. The ingest pass that moved the rows calls this after its
        counts; a reader with no matching row calls it too, so the first cold
        open pays once for every process and colour. A cold computation reads
        about 1.2 GB and takes 4 s on a large repository; the row is a point
        read. A failed gap read publishes nothing, so every process computes
        again rather than serving no gaps until the counts move: the gap counts
        answer None, with the failure third. `must_land`: a failed gap read or
        write raises, for a caller that writes the counts only once this row has
        landed."""
        if fingerprint is None:
            fingerprint = counts_fingerprint(await self.all_state(org, ns))
        cov = await self.coverage(org, ns)
        try:
            gaps = await self.coverage_gaps(org, ns)
        except Exception as e:  # the gap queries are additive; nothing is published
            if must_land:
                raise
            return cov, None, e
        try:
            await self.set_state(
                org,
                ns,
                "coverage",
                json.dumps({"cov": cov, "gaps": gaps}, default=_json_time),
                detail=fingerprint,
            )
        except Exception:  # the answer stands without the row, unless it must land
            if must_land:
                raise
        return cov, gaps, None

    async def coverage_gaps(self, org: str, ns: str) -> dict[str, int]:
        """Counts of what the index does not know (see CodeCoverageGaps).
        Two FINAL aggregates with anti-join subqueries; ~0.1 s each on the
        350k-symbol ClickHouse namespace. File denominators are the languages
        the symbol extractors cover (cpp, python): a .sql or .sh file with no
        symbols is not a gap, it is the design."""
        p = {"org": org, "ns": ns}
        fn = (
            await self._ch.query_one(
                """
            SELECT count() AS scanned,
                   countIf(symbol_id NOT IN (
                       SELECT to_symbol_id FROM loom.code_edges
                       WHERE org = {org:String} AND namespace = {ns:String}
                         AND edge_kind = 'calls' AND tombstoned_at IS NULL)) AS uncalled
            FROM loom.code_symbols FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
              AND kind IN ('function', 'method') AND tier = 'scip'
              AND NOT startsWith(path, 'tests/')
            """,
                p,
            )
            or {}
        )
        files = (
            await self._ch.query_one(
                """
            SELECT countIf(NOT startsWith(path, 'tests/')) AS source_files,
                   countIf(NOT startsWith(path, 'tests/') AND path NOT IN (
                       SELECT src_path FROM loom.code_test_map FINAL
                       WHERE org = {org:String} AND namespace = {ns:String}
                         AND tombstoned_at IS NULL)) AS untested,
                   count() AS code_files,
                   countIf(path NOT IN (
                       SELECT DISTINCT path FROM loom.code_symbols FINAL
                       WHERE org = {org:String} AND namespace = {ns:String}
                         AND tombstoned_at IS NULL)) AS no_symbols
            FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
              AND lang IN ('cpp', 'python')
            """,
                p,
            )
            or {}
        )
        return {
            "functions_scanned": int(fn.get("scanned") or 0),
            "functions_uncalled": int(fn.get("uncalled") or 0),
            "source_files": int(files.get("source_files") or 0),
            "source_files_untested": int(files.get("untested") or 0),
            "code_files": int(files.get("code_files") or 0),
            "code_files_no_symbols": int(files.get("no_symbols") or 0),
        }

    async def coverage(self, org: str, ns: str) -> dict[str, Any]:
        """Per-language + per-tier coverage with LAST-WRITE timestamps — the
        "when was each index done" answer. Languages come from code_files.lang;
        chunks/symbols join to it by path (rows whose file is not in
        code_files — generated headers outside the prefixes — land in '')."""
        p = {"org": org, "ns": ns}
        live_files = """
            SELECT path, lang FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
        """
        files = await self._ch.query_all(
            """
            SELECT lang, count() AS files, countIf(index_error != '') AS errored,
                   max(created_at) AS last_at, min(created_at) AS first_at
            FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
            GROUP BY lang
            """,
            p,
        )
        chunks = await self._ch.query_all(
            f"""
            SELECT f.lang AS lang, count() AS chunks,
                   countIf(c.embedding_dim > 0) AS embedded,
                   countIf(c.context_source = 'llm') AS described,
                   max(c.created_at) AS last_at
            FROM (
                SELECT path, embedding_dim, context_source, created_at
                FROM loom.code_chunks FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}} AND tombstoned_at IS NULL
            ) AS c
            LEFT JOIN ({live_files}) AS f ON f.path = c.path
            GROUP BY lang
            """,
            p,
        )
        symbols = await self._ch.query_all(
            f"""
            SELECT f.lang AS lang, toString(s.tier) AS tier, count() AS symbols,
                   max(s.created_at) AS last_at
            FROM (
                SELECT path, tier, created_at FROM loom.code_symbols FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}} AND tombstoned_at IS NULL
            ) AS s
            LEFT JOIN ({live_files}) AS f ON f.path = s.path
            GROUP BY lang, tier
            """,
            p,
        )
        # The source languages read as text, by extension (`lang_text._ext` lower-cases).
        # The filter repeats the extension expression: a WHERE that names the `ext` alias
        # would resolve to it ahead of any column, which `test_sql_alias_shadow` refuses.
        text_exts = await self._ch.query_all(
            """
            SELECT lower(extract(path, {ext_re:String})) AS ext, count() AS files
            FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
              AND lang = {text_lang:String}
              AND lower(extract(path, {ext_re:String})) IN {exts:Array(String)}
            GROUP BY ext
            ORDER BY files DESC, ext
            LIMIT {max_exts:UInt32}
            """,
            {
                **p,
                "ext_re": r"\.[^./]+$",
                "text_lang": TEXT_LANG,
                "exts": _TEXT_SOURCE_EXTS,
                "max_exts": _MAX_TEXT_EXTS,
            },
        )
        edges = await self._ch.query_all(
            """
            SELECT toString(tier) AS tier, count() AS edges, max(created_at) AS last_at
            FROM loom.code_edges FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
            GROUP BY tier
            """,
            p,
        )
        misc = await self._ch.query_one(
            """
            SELECT
              (SELECT min(merged_at) FROM loom.code_pr_history FINAL
                 WHERE org = {org:String} AND namespace = {ns:String}
                   AND tombstoned_at IS NULL) AS pr_from,
              (SELECT max(merged_at) FROM loom.code_pr_history FINAL
                 WHERE org = {org:String} AND namespace = {ns:String}
                   AND tombstoned_at IS NULL) AS pr_to,
              (SELECT max(created_at) FROM loom.code_pr_history FINAL
                 WHERE org = {org:String} AND namespace = {ns:String}) AS pr_last_at,
              (SELECT max(created_at) FROM loom.code_context_packs FINAL
                 WHERE org = {org:String} AND namespace = {ns:String}
                   AND tombstoned_at IS NULL) AS pack_last_at,
              (SELECT max(created_at) FROM loom.code_summaries FINAL
                 WHERE org = {org:String} AND namespace = {ns:String}) AS summary_last_at
            """,
            p,
        )
        return {
            "files": files,
            "text_exts": text_exts,
            "chunks": chunks,
            "symbols": symbols,
            "edges": edges,
            "misc": misc or {},
        }

    async def index_errors(
        self, org: str, ns: str, *, limit: int
    ) -> tuple[list[dict[str, Any]], int]:
        p = {"org": org, "ns": ns, "lim": limit}
        rows = await self._ch.query_all(
            """
            SELECT path, lang, index_error, indexed_commit, created_at
            FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL AND index_error != ''
            ORDER BY created_at DESC LIMIT {lim:UInt32}
            """,
            p,
        )
        total = await self._ch.query_one(
            """
            SELECT count() AS n FROM loom.code_files FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL AND index_error != ''
            """,
            p,
        )
        return rows, int((total or {}).get("n") or 0)

    async def published_chunks_behind(self, org: str, ns: str) -> bool:
        """Whether the chunk figures readers serve trail the chunk table, as they do
        when an embed backfill's last page landed in a process that died before it
        republished, or when vectors landed between the coverage write and the
        counts write. Each published row is compared when it exists, so a coverage
        row published before its counts write failed still counts. False with no
        row, or rows that match the table, such as the zeros a read writes for a
        namespace with no chunks. Two point reads and one chunk aggregate."""
        published = await self._shared_counts(org, ns)
        embeddable, embedded = await self.chunk_embed_coverage(org, ns)
        if published is not None and (
            published.get("code_chunks_embeddable", 0),
            published.get("code_chunks_embedded", 0),
        ) != (embeddable, embedded):
            return True
        coverage = _coverage_embedded(await self.get_state_or_none(org, ns, "coverage"))
        return coverage not in (None, embedded)

    async def recent_indexed_commits(
        self, org: str, ns: str, *, limit: int
    ) -> list[dict[str, Any]]:
        """Commits the fast tier wrote files at, newest first, with the PR a
        context pack ties them to (0 when none)."""
        return await self._ch.query_all(
            """
            SELECT f.indexed_commit AS commit, count() AS files,
                   max(f.created_at) AS ingested_at,
                   any(ifNull(p.pr_number, 0)) AS pr_number
            FROM (
                SELECT indexed_commit, created_at FROM loom.code_files FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND tombstoned_at IS NULL AND indexed_commit != ''
            ) AS f
            LEFT JOIN (
                SELECT merge_commit_sha, pr_number FROM loom.code_context_packs FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
            ) AS p ON p.merge_commit_sha = f.indexed_commit
            GROUP BY commit ORDER BY ingested_at DESC LIMIT {lim:UInt32}
            """,
            {"org": org, "ns": ns, "lim": limit},
        )

    async def table_counts(
        self,
        org: str,
        ns: str,
        *,
        fingerprint: str | None = None,
        max_age_s: float = 600.0,
        shared_state: StateEntry | None = None,
        keep: bool = True,
    ) -> dict[str, int]:
        """Live row counts per code table for one namespace. `keep` false: nothing is
        remembered or published (a shipment is half applied), and the shared row,
        when there is one, answers; with none no table is counted and the answer is
        empty, the counts not known (an entry's first shipment).

        `shared_state`: the namespace's `table_counts`
        state entry when the caller already holds its state (`all_state_many`),
        so the shared row is not read again.

        Change-driven, not call-driven. Seven `count() ... FINAL` scans per
        namespace are expensive: `code.repos` (the UI's repo panel) runs them
        for every configured namespace on every poll, and the code_edges scan
        alone reads millions of rows per call on a large repository. Counts only move when a writer
        moves a watermark, so the caller passes the namespace's state
        fingerprint (git_head, scip_commit, scip_commit_py, pr_cursor) and a
        cached answer is served while it matches, up to `max_age_s` (heals and
        tombstones that leave watermarks alone are covered by the ceiling).
        Process-local; no fingerprint = compute one from all_state.
        """
        if fingerprint is None:
            fingerprint = counts_fingerprint(await self.all_state(org, ns))
        key = (org, ns)
        hit = _COUNTS_CACHE.get(key) if keep else None
        now = time.monotonic()
        if hit is not None and hit[0] == fingerprint and now - hit[1] < max_age_s:
            return dict(hit[2])
        # The process cache is one of N web workers and dies
        # with every colour; the shared row in code_index_state is written
        # by whoever last computed (the ingest pass after it moved the
        # watermark, or the first reader on a fresh namespace) and read here
        # as a point. A row whose fingerprint lags is still served — a count
        # a few minutes old beats a FINAL scan per table per poll —
        # and the worker refreshes it on its next pass. Only a namespace with
        # no row at all is scanned by a reader.
        shared = (
            self._parse_shared_counts(shared_state.get("value"))
            if shared_state is not None
            else await self._shared_counts(org, ns)
        )
        if shared is not None:
            if keep:
                _COUNTS_CACHE.put(key, (fingerprint, now, dict(shared)))
            return dict(shared)
        if not keep:
            return {}  # counted now, they would be counted again on every call
        return await self.refresh_table_counts(org, ns, fingerprint=fingerprint)

    async def _shared_counts(self, org: str, ns: str) -> dict[str, int] | None:
        try:
            row = await self._ch.query_one(
                """
                SELECT state_value FROM loom.code_index_state FINAL
                WHERE org = {org:String} AND namespace = {ns:String}
                  AND state_key = 'table_counts'
                LIMIT 1
                """,
                {"org": org, "ns": ns},
            )
        except Exception:  # noqa: BLE001 — fall back to the scan
            return None
        return self._parse_shared_counts((row or {}).get("state_value"))

    @staticmethod
    def _parse_shared_counts(raw: Any) -> dict[str, int] | None:
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if not isinstance(parsed, dict) or not parsed:
            return None
        return {str(k): int(v) for k, v in parsed.items()}

    async def refresh_table_counts(
        self,
        org: str,
        ns: str,
        *,
        fingerprint: str | None = None,
        must_land: bool = False,
    ) -> dict[str, int]:
        """Run the seven FINAL scans once and publish the answer as the shared
        `table_counts` row (value = JSON counts, detail = fingerprint) so
        every other process reads a point. Called by the ingest pass after
        it advanced a watermark, and by a reader that found no row.
        `must_land` as in `refresh_coverage`."""
        if fingerprint is None:
            fingerprint = counts_fingerprint(await self.all_state(org, ns))
        out: dict[str, int] = {}
        for table in (
            "code_files",
            "code_symbols",
            "code_edges",
            "code_pr_history",
            "code_summaries",
            "code_context_packs",
        ):
            row = await self._ch.query_one(
                f"""
                SELECT count() AS n FROM loom.{table} FINAL
                WHERE org = {{org:String}} AND namespace = {{ns:String}}
                  AND tombstoned_at IS NULL
                """,
                {"org": org, "ns": ns},
            )
            out[table] = int(row["n"]) if row else 0
        # The chunk count carries its embedding coverage on the
        # same scan (embedded / embeddable), so `code.repos` can say
        # "embedding 41%" without a second read of the namespace's chunks.
        chunks = await self._chunk_embed_row(org, ns)
        out["code_chunks"] = chunks["n"]
        out["code_chunks_embedded"] = chunks["embedded"]
        out["code_chunks_embeddable"] = chunks["embeddable"]
        try:
            await self.set_state(org, ns, "table_counts", json.dumps(out), detail=fingerprint)
        except Exception:  # the local answer is still good, unless it must land
            if must_land:
                raise
            logger.debug("code table_counts: shared row not written for %s/%s", org, ns)
        _COUNTS_CACHE.put((org, ns), (fingerprint, time.monotonic(), dict(out)))
        return out

    async def _chunk_embed_row(self, org: str, ns: str) -> dict[str, int]:
        """Live chunks of one namespace: `n` (all), `embedded` (a vector is
        stored) and `embeddable` (all but the reference fixtures that are
        unembedded by design). One aggregate scan of the
        UInt16 / String columns; the vector is not read."""
        row = await self._ch.query_one(
            """
            SELECT count() AS n,
                   countIf(embedding_dim > 0) AS embedded,
                   countIf(NOT startsWith(embed_last_error, {unembedded:String})) AS embeddable
            FROM loom.code_chunks FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
              AND tombstoned_at IS NULL
            """,
            {"org": org, "ns": ns, "unembedded": UNEMBEDDED_BY_DESIGN},
        )
        if not row:
            return {"n": 0, "embedded": 0, "embeddable": 0}
        return {k: int(row.get(k) or 0) for k in ("n", "embedded", "embeddable")}

    async def chunk_embed_coverage(self, org: str, ns: str) -> tuple[int, int]:
        """(embeddable, embedded) live chunks, uncached — the
        read the bootstrap uses to decide `embedding` vs `ready` and the
        ingest pass uses to move a building entry to ready. The polled
        surfaces read the same numbers through `table_counts`."""
        row = await self._chunk_embed_row(org, ns)
        return row["embeddable"], row["embedded"]

    async def has_embedded_chunk(self, org: str, ns: str, model: str) -> bool:
        """Whether one live chunk carries a vector under `model`, read in the table that
        label's rows live in (`code_vector_table`)."""
        row = await self._ch.query_one(
            f"""
            SELECT 1 AS one FROM {code_vector_table(model)} FINAL
            WHERE org = {{org:String}} AND namespace = {{ns:String}}
              AND embedding_model = {{model:String}}
              AND embedding_dim > 0 AND tombstoned_at IS NULL
            LIMIT 1
            """,
            {"org": org, "ns": ns, "model": model},
        )
        return row is not None
