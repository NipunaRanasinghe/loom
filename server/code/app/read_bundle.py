"""`code.read` with `prefix`: a scope bundle, or with `count_only` its per-directory
token counts. Each is cached per indexed commit and graph stamp (`CommitCache`) and built
at a stable head; `server.code.domain.bundle` plans and fits it."""

from __future__ import annotations

import asyncio
import logging
import math
from dataclasses import replace
from typing import Any

from server.code.api.models_navigation import OUTLINE_DEFAULT_KINDS
from server.code.api.models_read import BundleBlock, CodeReadInput, CodeReadOutput, CountBlock
from server.code.app.commit_cache import CommitCache
from server.code.app.common import (
    answer_args,
    as_of_watch,
    index_as_of,
    new_trace_run_id,
    schedule_code_trace,
)
from server.code.app.index import gitrepo
from server.code.app.index.denylist import under_prefixes
from server.code.app.index.mirrors import history_dir, present_dir
from server.code.app.spans import code_span, set_code_span_attributes
from server.code.app.stable_head import at_stable_head
from server.code.domain import bundle, dir_scope
from server.code.domain.bundle import (
    TRANSPORT_ALLOWANCE,
    Budget,
    FilePlan,
    Fitted,
    Scope,
    Unit,
    largest_budget,
)
from server.code.domain.extract.py_notebooks import is_notebook_path
from server.code.domain.index.graph_stamp import graph_stamp
from server.code.domain.index.repos import RepoConfig, repo_for_namespace
from server.code.domain.spread import round_robin_by_file
from server.code.domain.units import estimate_json_tokens, reply_chars
from server.code.store.index import CodeRepo
from server.code.store.index.edges import CALLER_COUNT_IDS_MAX
from server.code.store.index.symbol_rank import collapse_outline_rows
from server.code.store.index.symbols import FUNCTION_KINDS
from server.core import ch_params
from server.core.errors import LoomServerError, NotFoundError, ValidationError
from server.core.ttl_cache import TtlCache
from server.observability import degradations, invocation
from server.observability.budget_shape import note_budget_shape
from server.settings import settings

logger = logging.getLogger(__name__)

_BUNDLE_L1: TtlCache[tuple[str, str, str, str], str] = TtlCache(
    900, name="code.commit.read_bundle", maxsize=64, weigh=len, maxweight=32 << 20
)
_COUNT_L1: TtlCache[tuple[str, str, str, str], str] = TtlCache(
    900, name="code.commit.read_count", maxsize=256, weigh=len, maxweight=8 << 20
)
BUNDLE_CACHE = CommitCache("read_bundle", version=1, l1=_BUNDLE_L1)
COUNT_CACHE = CommitCache("read_count", version=1, l1=_COUNT_L1)


def normalize_prefix(prefix: str) -> str:
    """`prefix` as `code.diagram kind=module` reads it (`dir_scope.normalize_prefix`); a
    ValidationError when it is no repository-relative path."""
    if (p := dir_scope.normalize_prefix(prefix)) is None:
        raise ValidationError("prefix must be a repository-relative path")
    return p


def _read_cap() -> int:
    """The most bytes a bundle reads of one file: `read_blobs` ends its read at the first
    blob past this, so no such file is read."""
    return min(
        settings.code_ingest_max_file_bytes or gitrepo.SOURCE_BYTES_PER_REQUEST,
        gitrepo.SOURCE_BYTES_PER_REQUEST,
    )


def _file_plan(row: dict[str, Any], cap: int) -> FilePlan:
    """A file row as the plan reads it. Readable when `read_blobs` serves its blob, an id
    within `cap` bytes, and the file is neither a notebook, whose lines in the index are
    its code cells, nor declared without its text (`bundle.declared_only`), which the
    bundle carries as its outline in the room the other files leave (`bundle.plan`).
    `prefix_token_counts` counts the files that are not readable. An empty `__init__.py`
    has no chunks and is read; the range read also needs chunks, so only a readable file
    with chunks is named as the next call."""
    path, size = row["path"], row["size_bytes"]
    declared = bundle.declared_only(row["chunk_count"], row["symbol_count"], size)
    readable = bool(row["blob_sha"]) and size <= cap and not is_notebook_path(path) and not declared
    return FilePlan(
        path=path,
        blob=row["blob_sha"],
        size_bytes=size,
        loc=row["loc"],
        readable=readable,
        ranged=readable and row["chunk_count"] > 0,
        declared_only=declared,
    )


def _empty_scope(prefix: str) -> NotFoundError:
    return NotFoundError(
        f"no indexed file under prefix '{prefix}'; "
        f"code.files path_prefix={prefix} lists what is indexed"
    )


async def handle(input: CodeReadInput, org: str, ns: str, started: float) -> CodeReadOutput:
    """A bundle (or its counts) of the indexed files under `input.prefix`."""
    prefix = normalize_prefix(input.prefix or "")
    count = input.count_only
    route = "prefix_count" if count else "prefix_bundle"
    budget = bundle.budget_for(input.token_budget, mcp=invocation.declared("transport") == "mcp")
    repo, cfg = CodeRepo(), repo_for_namespace(org, ns)
    # For an entry another Loom instance indexes, the block served is made again after
    # the bundle's reads, across them (`as_of_watch`).
    across = await as_of_watch(index_as_of, repo, org, ns)
    state, as_of, git_dir = await asyncio.gather(
        repo.all_state(org, ns), across.after(), present_dir(cfg)
    )
    head = str((state.get("git_head") or {}).get("value") or "")
    if not head:
        raise NotFoundError(f"namespace '{ns}' has no indexed commit; code.index_status says why")
    # What this request adds to a built reply: as_of and the notes recorded so far.
    reserve = bundle.request_reserve(reply_chars(degradations.on_response({"as_of": as_of})))
    stamp, cap = graph_stamp(state), _read_cap()
    scope_build = _ScopeBuild(
        repo, org, ns, prefix, budget, reserve, cfg=cfg, git_dir=git_dir, cap=cap
    )
    parts = {
        "prefix": prefix,
        "budget": budget.budget,
        "fill": budget.fill,
        "reserve": reserve,
        "stamp": stamp,
        "read_cap": cap,  # which files a bundle reads, and so whether a count fits
        "indexed": list(scope_build.indexed),  # which files the scope holds
        # a complete snapshot of the head's own commit leaves the head where it was
        "shipment": across.applied or "",
    }
    if count:  # `fits` answers for this server's bundle, noted when it has no mirror
        parts["mirror"] = bool(git_dir)

    async def build() -> dict[str, Any]:
        async def attempt(_head: str) -> dict[str, Any]:
            return await (scope_build.build_counts() if count else scope_build.build_bundle())

        payload, at, _kept = await at_stable_head(
            repo, org, ns, attempt, what="reading the bundle", head=head
        )
        if at != head or graph_stamp(await repo.all_state(org, ns)) != stamp:
            degradations.unkeepable()  # served, but it answers to another commit or stamp
        # Checked before the cache can keep it, with what the request adds at `reserve`.
        _check(_output(payload, {}), budget, reserve)
        return payload

    cache = COUNT_CACHE if count else BUNDLE_CACHE
    built = True  # until the cache answers: a fill that raised ran a build
    try:
        payload, built = await cache.get_or_build(org, ns, parts, commit=head, build=build)
    finally:
        # A request that ran or waited on a build is priced as one; a hit keeps the base
        # budget. Noted here: `build` runs in the cache's fill task, whose context does not
        # reach this request.
        note_budget_shape(route if built else "")
    if across.watch is not None:
        as_of = await across.after()
    out = _output(payload, as_of)
    _check(out, budget)
    _trace(input, out, org, ns, prefix, budget, route, started, cached=not built)
    return out


def _output(payload: dict[str, Any], as_of: dict[str, Any]) -> CodeReadOutput:
    return CodeReadOutput(results=[], as_of=as_of, trace_run_id=new_trace_run_id(), **payload)


def _check(out: CodeReadOutput, budget: Budget, reserve: int = 0) -> None:
    """The reply as the transport will write it, its `degraded` notes included, and
    `reserve` characters for what the request adds when it is checked in the build: a
    bundle within its effective budget, and over MCP every reply within its characters.
    A miss is a bug, neither sent nor cached."""
    dumped = degradations.on_response(out.model_dump(mode="json"))
    tokens = 0  # a count is bounded in characters only, over MCP
    if out.bundle is not None:
        tokens = bundle.reply_tokens(dumped) + math.ceil(reserve / 4)
    chars = reply_chars(dumped) + reserve
    if tokens <= budget.effective and (budget.max_chars is None or chars <= budget.max_chars):
        return
    files = len(out.bundle.files) if out.bundle is not None else 0
    logger.error(
        "code.read bundle over its budget: %d tokens of %d, %d characters of %s, %d files",
        tokens,
        budget.effective,
        chars,
        budget.max_chars,
        files,
    )
    raise LoomServerError("bundle exceeded its budget; reported")


def _trace(
    input: CodeReadInput,
    out: CodeReadOutput,
    org: str,
    ns: str,
    prefix: str,
    budget: Budget,
    route: str,
    started: float,
    *,
    cached: bool,
) -> None:
    files = out.bundle.files if out.bundle is not None else []
    tokens = (
        out.bundle.total_tokens
        if out.bundle is not None
        else estimate_json_tokens(out.counts.model_dump() if out.counts else {})
    )
    abstain = out.bundle is not None and not files
    schedule_code_trace(
        org=org,
        ns=ns,
        op="code.read",
        query="",
        route=route,
        returned_ids=[f.blob for f in files],
        returned_paths=[f.path for f in files],
        returned_scores=[],
        top_k=len(files) or (out.counts.files if out.counts is not None else 0),
        tokens_returned=tokens,
        abstain=abstain,
        retrieval_risk="abstain" if abstain else "low",
        embedding_model="",
        started_monotonic=started,
        trace_run_id=out.trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        path_prefix=prefix,
        args=answer_args(
            input,
            "token_budget",
            "count_only",
            budget=budget.budget,
            fill=budget.fill,
            cached=cached,
        ),
        as_of=out.as_of,
    )
    set_code_span_attributes(
        route=route,
        source="cache" if cached else "built",
        results=len(files),
        tokens_returned=tokens,
        truncated=bool(out.bundle and out.bundle.left_out_count),
        path_prefix=prefix,
        consumer=input.consumer,
    )


class _ScopeBuild:
    """One namespace's bundle or count build on this server, whose mirror of the
    repository is `git_dir` ('' without one), reading no file past `cap` bytes
    (`_read_cap`)."""

    def __init__(
        self,
        repo: CodeRepo,
        org: str,
        ns: str,
        prefix: str,
        budget: Budget,
        reserve: int,
        *,
        cfg: RepoConfig | None,
        git_dir: str,
        cap: int,
    ) -> None:
        self.repo, self.org, self.ns, self.prefix = repo, org, ns, prefix
        self.budget, self.reserve = budget, reserve
        self.cfg, self.git_dir, self.cap = cfg, git_dir, cap
        self.indexed: tuple[str, ...] = cfg.path_prefixes if cfg is not None else ()

    def skeleton(
        self, *, bundle_block: BundleBlock | None = None, counts: CountBlock | None = None
    ) -> tuple[int, int]:
        """(tokens, characters) of a reply of the `bundle` and `counts` blocks as given,
        each costed with the numbers of the transport's largest budget (its budget, and a
        bundle's total) so it costs the same at every budget (`largest_budget`), with the
        notes this build has recorded, the request's reserve and the transport's
        allowance. Blocks without files, left-out rows or children cost the skeleton the
        fit adds those to; `_over_max` passes its counts with their children, so the cost
        is its whole reply's."""
        largest = largest_budget(self.budget)
        if bundle_block is not None:
            bundle_block = bundle_block.model_copy(
                update={"budget": largest.budget, "total_tokens": largest.effective}
            )
        if counts is not None:
            counts = counts.model_copy(update={"budget": largest.budget})
        reply = _output({"bundle": bundle_block, "counts": counts}, {})
        dumped = degradations.on_response(reply.model_dump(mode="json"))
        reserve = self.reserve
        tokens = estimate_json_tokens(dumped) + math.ceil(reserve / 4) + TRANSPORT_ALLOWANCE
        return tokens, reply_chars(dumped) + reserve

    def _bundle_block(self, summary: str, left_out_count: int = 0) -> BundleBlock:
        """A bundle block without files, its total the effective budget."""
        b = self.budget
        return BundleBlock(
            summary=summary,
            files=[],
            left_out_count=left_out_count,
            total_tokens=b.effective,
            budget=b.budget,
            fill=b.fill,
        )

    def _bound(self, files: int, tokens: int, widest: int) -> BundleBlock:
        """A bundle block without files at its widest for a scope known by its counts
        (`bundle.summary_bound`): a bundle without room for it is refused, and a count
        whose scope leaves none does not fit."""
        said = bundle.summary_bound(
            self.prefix, self.budget, files=files, tokens=tokens, widest=widest
        )
        return self._bundle_block(said, files)

    def _whole_reserve(self) -> int:
        """The reply's tokens besides its files with the summary of every file whole at
        its longest: what a count's `fits` and a bundle's all-whole check both reserve."""
        text = "x" * bundle.whole_summary_reserve(self.prefix, self.budget)
        return self.skeleton(bundle_block=self._bundle_block(text))[0]

    def _too_small(self, tokens: int, chars: int, *, left_out: bool = True) -> ValidationError:
        """The refusal of a budget without room for the reply's own fields (`tokens` and
        `chars`, `bundle.leaves_room`): it names the budgets of the transport with room,
        or that none has."""
        sent = bundle.budgets_with_room(self.budget, tokens, chars, left_out=left_out)
        if sent is None:
            return ValidationError(
                f"no token_budget leaves room for a bundle of '{self.prefix}' beside its own "
                "fields over this transport; read a narrower prefix"
            )
        least, most = sent
        return ValidationError(
            f"token_budget {self.budget.requested} leaves no room for a bundle of "
            f"'{self.prefix}' beside its own fields; send one from {least} to {most}"
        )

    async def build_counts(self) -> dict[str, Any]:
        """The scope's counts, not kept without a mirror: `fits` then costs the note that
        names the mirror's state, which a clone changes."""
        if not self.git_dir:
            degradations.unkeepable()
        return {"counts": (await self._count_block(bundle_block=None)).model_dump()}

    async def _note_no_mirror(self) -> None:
        """Without a mirror, note why: the bundle then holds outlines only. A bundle notes
        it before its own fields are costed, which carry it."""
        if not self.git_dir:
            gap = (await history_dir(self.cfg, clone=False))[1]
            degradations.partial("git_mirror", "source_unread", gap)

    async def _count_block(self, *, bundle_block: BundleBlock | None) -> CountBlock:
        """The counts of the scope, children fitted to the reply: to its characters over
        MCP, and beside an empty bundle to its tokens too."""
        b = self.budget
        with code_span("bundle.counts"):
            children, totals = await self.repo.prefix_token_counts(
                self.org,
                self.ns,
                prefix=self.prefix,
                base=dir_scope.base_dir(self.prefix),
                indexed=self.indexed,
                max_file_bytes=self.cap,
                limit=bundle.CHILDREN_MAX,
            )
        if not children:
            raise _empty_scope(self.prefix)
        block = CountBlock(
            total_tokens=totals["scope_tokens"],
            files=totals["scope_files"],
            children_more=totals["children_total"],
            budget=b.budget,
            fits=await self._fits(totals),
        )
        tokens, chars = self.skeleton(counts=block, bundle_block=bundle_block)
        if bundle_block is not None and not bundle.leaves_room(b, tokens, chars, left_out=False):
            raise self._too_small(tokens, chars, left_out=False)
        # The rows are costed inside the counts block, whose estimate floors their sum with
        # the block's: up to a token more than the two floored apart.
        shown, _, _ = bundle.fit_rows(
            map(bundle.json_lengths, children),
            tokens=b.effective - tokens - 1 if bundle_block is not None else None,
            chars=b.max_chars - chars if b.max_chars is not None else None,
        )
        return CountBlock.model_validate(
            {
                **block.model_dump(),
                "children": children[:shown],
                "children_more": totals["children_total"] - shown,
            }
        )

    async def _fits(self, totals: dict[str, int]) -> bool:
        """Whether a bundle at this budget is every file whole by the estimate: the scope
        within BUNDLE_MAX_FILES files (a larger one is answered with counts), each file one
        a bundle reads (`_file_plan`), every file whole within the budget beside the
        summary of every file whole, and the room a bundle needs for its own fields at
        their widest, without which it is refused. Both checks cost the note a bundle built
        on this server records before them (`_note_no_mirror`), which a count does not
        carry, so it is recorded in a scope of its own."""
        b, files, tokens = self.budget, totals["scope_files"], totals["scope_tokens"]
        if totals["unreadable_files"] or files > bundle.BUNDLE_MAX_FILES:
            return False
        noted = degradations.current()
        with degradations.scoped():
            degradations.restore(noted)
            await self._note_no_mirror()
            if tokens + self._whole_reserve() > b.effective:
                return False
            bound = self._bound(files, tokens, totals["widest_path"])
            return bundle.leaves_room(b, *self.skeleton(bundle_block=bound))

    async def build_bundle(self) -> dict[str, Any]:
        b = self.budget
        with code_span("bundle.files"):
            rows, totals = await self.repo.files_under_prefix(
                self.org,
                self.ns,
                prefix=self.prefix,
                indexed=self.indexed,
                limit=bundle.BUNDLE_MAX_FILES + 1,
            )
        rows = [r for r in rows if under_prefixes(self.indexed, r["path"])]
        if not rows:
            raise _empty_scope(self.prefix)
        if len(rows) > bundle.BUNDLE_MAX_FILES:
            return await self._over_max(totals["scope_files"])
        files = [_file_plan(r, self.cap) for r in rows]
        await self._note_no_mirror()
        tokens = sum(bundle.file_cost_estimate(f.path, f.size_bytes) for f in files)
        widest = max(bundle.escaped_len(f.path) for f in files)
        bound = self._bound(len(files), tokens, widest)
        skeleton = self.skeleton(bundle_block=bound)
        if not bundle.leaves_room(b, *skeleton):  # refused on the file rows alone
            raise self._too_small(*skeleton)
        capped, capped_generated = await self._outlines(files)
        all_whole = await asyncio.to_thread(
            bundle.fits_whole, files, b, skeleton[0], self._whole_reserve()
        )
        scope = Scope(
            prefix=self.prefix,
            files=len(files),
            tokens=tokens,
            expected_output=totals["expected_output_files"],
            no_mirror=not self.git_dir,
            outline_capped=capped,
            outline_capped_generated=capped_generated,
        )
        if not all_whole:  # fan-in ranks outlines and bodies, which a bundle all whole lacks
            scope = replace(scope, fan_in_units=await self._fan_in(files))
            skeleton = self.skeleton(bundle_block=bound)  # with a failed read's note
        await asyncio.to_thread(bundle.plan, files, b, skeleton[0], all_whole=all_whole)
        with code_span("bundle.blobs"):
            await self._sources(files)
        fitted = await self._fit(files, scope, bound)
        if all_whole and any(f.text is not None and f.mode != "full" for f in files):
            # The escaped text ran past the estimate, so the exact pass demoted a file
            # planned whole: fan-in ranks which files go and the bodies an outline
            # carries. The plan and the pass run again over the texts already read.
            scope = replace(scope, fan_in_units=await self._fan_in(files))
            await asyncio.to_thread(bundle.plan, files, b, skeleton[0], all_whole=True)
            fitted = await self._fit(files, scope, bound)
        block = {
            "summary": fitted.summary,
            "files": fitted.files,
            "left_out": fitted.left_out,
            "left_out_count": fitted.left_out_count,
            "total_tokens": fitted.total,
            "budget": b.budget,
            "fill": b.fill,
        }
        return {"bundle": block}

    async def _fit(self, files: list[FilePlan], scope: Scope, bound: BundleBlock) -> Fitted:
        """`bundle.fit` over the texts read, the reply's own fields costed with the notes
        recorded so far, a failed read's among them: with the `summary_bound`, and with
        the summary of every file whole."""
        said = bundle.summary(
            scope,
            self.budget,
            full=len(files),
            outline=0,
            bodies=0,
            left=0,
            unread=0,
            first="",
            child="",
        )
        skeleton = self.skeleton(bundle_block=bound)
        whole = self.skeleton(bundle_block=self._bundle_block(said))
        with code_span("bundle.exact"):
            return await asyncio.to_thread(bundle.fit, files, self.budget, scope, skeleton, whole)

    async def _over_max(self, scope_files: int) -> dict[str, Any]:
        """A scope past BUNDLE_MAX_FILES: its counts, children fitted to the budget, and
        an empty bundle that says to pick one."""
        said = (
            f"{scope_files:,} files under {self.prefix or '(root)'} "
            f"(over {bundle.BUNDLE_MAX_FILES:,}); pick a child below and read it"
        )
        empty = self._bundle_block(said)
        counts = await self._count_block(bundle_block=empty)
        tokens, _ = self.skeleton(bundle_block=empty, counts=counts)
        return {
            "bundle": empty.model_copy(update={"total_tokens": tokens}).model_dump(),
            "counts": counts.model_dump(),
        }

    async def _outlines(self, files: list[FilePlan]) -> tuple[str, bool]:
        """Each file's outline lines and units, from at most the rows the budget could
        carry (`outline_rows_max`): the hand-written files' first, then those of the files
        declared without their text from the rows left, each in path order, so a generated
        file never takes a hand-written one's rows. The file the rows were capped at ('' for
        none), no file read after it having rows, and whether it is one declared without
        its text, which leaves every hand-written file its rows."""
        raw: dict[str, list[dict[str, Any]]] = {}
        left, capped = bundle.outline_rows_max(self.budget), ("", False)
        with code_span("bundle.outlines"):
            for declared in (False, True):
                paths = [f.path for f in files if f.declared_only is declared]
                if capped[0] or not paths:
                    continue
                rows, at = await self.repo.outline_rows_for_paths(
                    self.org, self.ns, paths, kinds=OUTLINE_DEFAULT_KINDS, max_rows=left
                )
                raw.update(rows)
                left -= sum(map(len, rows.values()))
                capped = at, bool(at) and declared
            await asyncio.to_thread(_outline_files, files, raw)
        return capped

    async def _fan_in(self, files: list[FilePlan]) -> tuple[int, int]:
        """Each unit's live call sites (`caller_counts`), for FAN_IN_UNITS_MAX units taken
        round-robin by file; (counted, all) when that left some out, else (0, 0). A
        failed read leaves its units at 0, noted, so the bundle is served but not kept."""
        units = [u for f in files for u in f.units]
        chosen = round_robin_by_file(units, lambda u: u.path)[: bundle.FAN_IN_UNITS_MAX]
        gate = asyncio.Semaphore(4)
        sites: dict[str, int] = {}

        async def read(definitions: dict[str, str]) -> None:
            async with gate:
                try:
                    counts = await self.repo.caller_counts(self.org, self.ns, definitions)
                except Exception as e:  # noqa: BLE001 — fan-in only ranks bodies; 0 serves
                    degradations.partial("code_index", "fan_in_unread", e)
                    return
            sites.update({key: c["call_sites"] for key, c in counts.items()})

        with code_span("bundle.fan_in"):
            await asyncio.gather(*(read(d) for d in _caller_count_batches(chosen)))
        bundle.with_fan_in(files, sites)
        return (len(chosen), len(units)) if len(chosen) < len(units) else (0, 0)

    async def _sources(self, files: list[FilePlan]) -> None:
        """The text of every file the plan carries whole or with bodies, whole files
        first, up to SOURCE_BYTES_PER_REQUEST, none past the read cap (the plan reads no
        such file); a file past the total, or whose blob is missing or not UTF-8, keeps
        its outline only (`bundle.fit`). A missing blob (a mirror behind the indexed head)
        keeps the bundle out of the cache; a blob id addresses its content, so one that is
        not UTF-8 is so on every read. Without a mirror, nothing is read."""
        if not self.git_dir:
            return
        wanted: list[FilePlan] = []
        spent = 0
        for f in bundle.ranked(f for f in files if f.mode == "full") + bundle.ranked(
            f for f in files if f.bodies
        ):
            spent += f.size_bytes
            if spent <= gitrepo.SOURCE_BYTES_PER_REQUEST:
                wanted.append(f)
            else:  # past what one request buffers: its outline only
                f.mode, f.bodies = "outline" if f.outline else "left_out", []
        try:
            blobs = await gitrepo.read_blobs(
                self.git_dir,
                [f.blob for f in wanted],
                max_bytes_each=self.cap,
                max_total=gitrepo.SOURCE_BYTES_PER_REQUEST,
            )
        except gitrepo.GitError as e:
            degradations.partial("git_mirror", "source_unread", e)
            return
        for f in wanted:
            if (raw := blobs.get(f.blob)) is None:
                degradations.unkeepable()
                continue
            try:
                f.text = raw.decode("utf-8")
            except UnicodeDecodeError:
                continue


def _caller_count_batches(units: list[Unit]) -> list[dict[str, str]]:
    """`caller_counts` arguments for `units` (edge target id -> `Unit.key`), in order: at
    most CALLER_COUNT_IDS_MAX ids each, and each of the statement's two list parameters,
    the ids and the definition of each, within `ch_params.FIELD_BYTES` as rendered (a long
    path makes the second the wider). A unit's ids share one batch, so a site both tiers
    record counts once."""
    batches: list[dict[str, str]] = []
    ids_bytes = defs_bytes = 0
    for u in units:
        if not u.ids:
            continue
        add_ids = sum(map(ch_params.rendered_width, u.ids))
        add_defs = ch_params.rendered_width(u.key) * len(u.ids)
        if (
            not batches
            or len(batches[-1]) + len(u.ids) > CALLER_COUNT_IDS_MAX
            or ids_bytes + add_ids > ch_params.FIELD_BYTES
            or defs_bytes + add_defs > ch_params.FIELD_BYTES
        ):
            batches.append({})
            ids_bytes = defs_bytes = 2  # the brackets
        batches[-1].update(dict.fromkeys(u.ids, u.key))
        ids_bytes, defs_bytes = ids_bytes + add_ids, defs_bytes + add_defs
    return batches


def _outline_files(files: list[FilePlan], raw: dict[str, list[dict[str, Any]]]) -> None:
    """Each file's outline lines and units from its declaration rows: work that grows
    with the rows, so it runs in a worker thread. A file declared without its text has
    no units: the bundle never carries its bodies, and their fan-in (a generated file's
    getters, called from everywhere) is not counted."""
    # Here, not at the top: the symbol package imports code.read's range reader.
    from server.code.app.symbol.outline import outline_entry

    for f in files:
        rows = raw.get(f.path, [])
        entries = [outline_entry(r) for r in collapse_outline_rows(rows)]
        f.outline = [bundle.outline_line(e) for e in entries]
        if not f.declared_only:
            f.units = bundle.units_of(f.path, entries, rows, FUNCTION_KINDS)
