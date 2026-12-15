"""code.review_brief handler: a point read of the brief the ingest step built for a merged
PR; on a miss, or for a stored brief that is outdated (`_outdated`, `_rebuild`), build it
from the ledger and the mirror, store it, serve it. A PR the ledger never saw is built from
the merge commit the read or the stored row names, else the one the mirror's first-parent
chain names for the PR number (`source: built_from_mirror`, `ledger: absent`), and the
on-demand store is the caller's `store` flag — never for a measurement consumer.

A merged PR is briefed only when the namespace's indexed head contains it: the ledger and
stored-brief reads carry the head bound, and a merge commit the mirror names is asked of
`history_bound.placement`. One outside the head answers `missing`, as a PR nobody knows. An
open PR (`open: true`) is by definition outside it and is briefed against it.

A served brief lists the runs linked to its PR that the caller reads (`runs`), read beside
the rationale and the reading order, and the rationale adds their decisions as `run_rows`."""

from __future__ import annotations

import asyncio
import functools
import json
import logging
import time
from typing import TYPE_CHECKING, Any, Literal, NamedTuple

from server.code.api.models_common import CodeDecisionRef
from server.code.api.models_conventions import CodeConventionsInput, CodeSettingFactsInput
from server.code.api.models_history import CodeBlameRangeInput, CodeSymbolHistoryInput
from server.code.api.models_review import CodeReviewBriefOutput
from server.code.api.models_symbol import CodeImpactInput
from server.code.api.models_testing import (
    CodeCoverageClaimInput,
    CodeTestGateInput,
    CodeTestHomeInput,
)
from server.code.app import run_links
from server.code.app.common import (
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    schedule_code_trace,
)
from server.code.app.index import history_bound, review_brief_build, review_brief_sources
from server.code.app.index import pr_overlay as po
from server.code.app.index import review_brief as rb
from server.code.app.index.mirrors import history_dir, present_dir
from server.code.app.review_brief_reading import ReadingInputs, add_steps, reading_inputs
from server.code.app.spans import code_span, set_code_span_attributes, span_attrs
from server.code.app.symbol.dispatch import PROBE_ERROR_TTL_S
from server.code.app.symbol.impact import STAGE_READ_TTL_S, placement_held
from server.code.domain.index.blame_range import sha_text
from server.code.domain.index.epistemic import CAUSE_PLACEMENT_PENDING
from server.code.domain.time_window import iso_z
from server.code.store.index import CodeRepo
from server.core.datetimes import to_naive_utc
from server.core.errors import ValidationError
from server.core.ttl_cache import TtlCache
from server.memory.app.recall_credit import is_measurement_label
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.settings import settings
from server.tasks.api.models_run import LinkedRun

if TYPE_CHECKING:
    from server.memory.app.code_plane_reads import DecisionRows

logger = logging.getLogger(__name__)

Source = Literal["precomputed", "built", "built_from_mirror", "missing"]
Ledger = Literal["", "present", "absent"]

# Linked runs a brief lists at most.
BRIEF_RUNS = 10
# Decisions read for each linked run, newest first.
RUN_DECISIONS = 10


class _Served(NamedTuple):
    """A read's brief (None when it has none), its source, and why an open PR has none."""

    payload: dict[str, Any] | None
    source: Source
    no_brief_note: str = ""


async def call_code_op(op: str, body: dict[str, Any]) -> dict[str, Any]:
    """The brief builder's op seam: a code.* op handler invoked in-process as the consumer
    `review_brief` (its trace rows are attributable and filterable). code.impact runs no
    check for the repository groups not searched: its cause asks for a call with
    `repo_group`, which no reader of a stored brief can make. code.conventions starts no
    mirror clone: a stored brief's read serves without the mirror, as `_pr_diff` does."""
    from server.code.app.blame import handle_code_blame_range
    from server.code.app.conventions import handle_code_conventions
    from server.code.app.coverage import handle_code_coverage_claim, handle_code_test_home
    from server.code.app.settings import handle_code_setting_facts
    from server.code.app.symbol import handle_code_impact
    from server.code.app.symbol.gate import handle_code_test_gate
    from server.code.app.symbol_history import handle_code_symbol_history

    table: dict[str, tuple[Any, Any]] = {
        "code.impact": (
            CodeImpactInput,
            functools.partial(handle_code_impact, check_unsearched=False),
        ),
        "code.coverage_claim": (CodeCoverageClaimInput, handle_code_coverage_claim),
        "code.test_home": (CodeTestHomeInput, handle_code_test_home),
        "code.test_gate": (CodeTestGateInput, handle_code_test_gate),
        "code.setting_facts": (CodeSettingFactsInput, handle_code_setting_facts),
        "code.symbol_history": (CodeSymbolHistoryInput, handle_code_symbol_history),
        "code.blame_range": (CodeBlameRangeInput, handle_code_blame_range),
        "code.conventions": (
            CodeConventionsInput,
            functools.partial(handle_code_conventions, clone=False),
        ),
    }
    model, handler = table[op]
    out = await handler(model(**{**body, "consumer": "review_brief"}))
    return out.model_dump() if hasattr(out, "model_dump") else dict(out)


@po.reads_post_image
async def handle_code_review_brief(input: Any) -> Any:
    require_code_intel()
    started = time.monotonic()
    org, ns = resolve_code_identity(input.org, input.namespace)
    repo = CodeRepo()
    pr_number = int(input.pr_number or 0)
    merge_sha = str(input.merge_sha or "").strip().lower()
    is_open = bool(getattr(input, "open", False))
    history_at_merge = bool(input.history_at_merge)
    _check_input(pr_number, merge_sha, is_open, history_at_merge)
    # The store is the caller's, and a measurement label (`eval-*` and the bench sentinels)
    # never fills the cache it measures.
    store = bool(input.store) and not history_at_merge and not is_measurement_label(input.consumer)

    # An open PR is keyed by its head — the point read asks for (pr_number, head); a head
    # the mirror lacks is `missing` with a note.
    overlay_note = ""
    head_sha = ""
    if is_open:
        merge_sha = ""
        with code_span("review_brief.open_head") as sp:
            img = po.posted(pr_number)
            if img is not None:
                head_sha = img.head_sha or f"{po.POSTED_PREFIX}{img.digest()[:12]}"
                # What the caller sent is its own: the brief is served, never stored
                # for other readers.
                store = False
            else:
                head_sha, overlay_note = await _open_head(repo, org, ns, pr_number)
            span_attrs(sp, results=int(bool(head_sha)))

    payload, source, no_brief_note = await _payload_for(
        repo,
        org,
        ns,
        pr_number=pr_number,
        merge_sha=merge_sha,
        is_open=is_open,
        head_sha=head_sha,
        store=store,
        history_at_merge=history_at_merge,
    )
    provenance = dict((payload or {}).get("provenance") or {})

    tier = str(input.tier or rb.DEFAULT_TIER)
    sections: dict[str, dict[str, Any]] = {}
    tokens_used, budget = 0, int(input.token_budget)
    decisions: dict[str, bool] = {}
    order: Literal["stored", "reading"] = "stored"
    runs: list[LinkedRun] = []
    # (verdict, verdict_causes); '' when no brief was found
    answer: tuple[rb.BriefVerdict | Literal[""], list[str]] = ("", [])
    if payload is not None:
        sections, tokens_used, budget, served, order, runs = await _serve(
            repo, org, ns, payload, input, tier=tier, pr_number=pr_number, is_open=is_open
        )
        decisions = dict(payload.get("decisions") or rb.decisions_of(payload.get("sections") or {}))
        # Over every section the brief holds, the tier's or not, and this read's rationale
        answer = rb.brief_verdict(
            served.get("sections") or {},
            overlay_note=str(payload.get("overlay_note") or ""),
            version=int(payload.get("v") or 0),
        )
        pr_number = int(payload.get("pr_number") or pr_number)
        merge_sha = "" if is_open else str(payload.get("merge_sha") or merge_sha)
    overlay_fields: dict[str, Any] = {}
    if is_open:
        overlay_fields = {
            "overlay": bool(payload and payload.get("overlay")),
            "overlay_head_sha": str((payload or {}).get("head_sha") or head_sha or ""),
            "overlay_added": _overlay_added(payload),
            "overlay_note": (overlay_note or no_brief_note)
            if payload is None
            else str(payload.get("overlay_note") or ""),
        }
    trace_run_id = new_trace_run_id()
    schedule_code_trace(
        org=org,
        ns=ns,
        op="code.review_brief",
        query=f"pr:{pr_number}" if pr_number else f"sha:{merge_sha[:12]}",
        route=f"brief_{source}",
        returned_ids=[f"pr:{pr_number}"] if payload is not None else [],
        returned_paths=[],
        returned_scores=[],
        top_k=1,
        tokens_returned=tokens_used,
        abstain=payload is None,
        retrieval_risk="low" if payload is not None else "abstain",
        embedding_model="",
        started_monotonic=started,
        trace_run_id=trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        verdict="" if payload is not None else "no_brief",
    )
    set_code_span_attributes(
        route=f"brief_{source}",
        tier=tier,
        results=len(sections),
        tokens_returned=tokens_used,
        abstain=payload is None,
        consumer=input.consumer,
    )
    return CodeReviewBriefOutput(
        verdict=answer[0],
        verdict_causes=answer[1],
        pr_number=pr_number,
        merge_sha=merge_sha,
        source=source,
        tier=tier,
        built_at=str((payload or {}).get("built_at") or ""),
        indexed_commit=str((payload or {}).get("indexed_commit") or ""),
        build_ms=int((payload or {}).get("build_ms") or 0),
        tokens_used=tokens_used,
        token_budget=budget,
        decisions=decisions,
        sections=sections,
        ledger=_ledger_of(source, provenance),
        provenance=provenance,
        stored=bool(
            payload is not None
            and source != "precomputed"
            and store
            and payload.get("stored", True)
        ),
        # the brief its build would keep, and nothing in `degraded`
        complete=payload is not None
        and not payload.get(rb.HELD_BACK)
        and not degradations.current(),
        trace_run_id=trace_run_id,
        order=order,
        runs=runs,
        **overlay_fields,
    )


class _Sections(NamedTuple):
    """One read of a stored brief: the sections served, their tokens, the budget, the
    payload whose sections the verdict reads (the stored ones and this read's rationale),
    the order the symbols section was served in, and the PR's linked runs."""

    sections: dict[str, dict[str, Any]]
    tokens_used: int
    budget: int
    served: dict[str, Any]
    order: Literal["stored", "reading"]
    runs: list[LinkedRun]


async def _serve(
    repo: CodeRepo,
    org: str,
    ns: str,
    payload: dict[str, Any],
    input: Any,
    *,
    tier: str,
    pr_number: int,
    is_open: bool,
) -> _Sections:
    """The sections `tier` and `input.sections` name, with the rationale read now and served
    beside the stored sections, never written into them. With `order: reading`, the symbols
    section adds its steps, which reuse the rationale's one memory read. The PR's linked
    runs are read beside both, and their decisions join the rationale as `run_rows`."""
    served = payload
    requested = list(input.sections)
    wanted = rb.tier_sections(tier, requested)
    build = rb.RATIONALE in wanted
    # a read that named only `merge_sha` has the PR from the brief
    pr_number = int(payload.get("pr_number") or pr_number)
    rationale: dict[str, Any] | None = None
    trunk = ""
    reading: tuple[RationaleRead, ReadingInputs] | None = None
    runs_read = _linked_runs(org, ns, pr_number)
    if input.order == "reading" and "symbols" in wanted:
        (read, rationale), extras, runs = await asyncio.gather(
            _rationale(org, ns, payload, build=build, pr_number=pr_number, is_open=is_open),
            reading_inputs(repo, org, ns, payload, pr_number=pr_number, is_open=is_open),
            runs_read,
        )
        reading, trunk = (read, extras), read.trunk
    elif build:
        (read, rationale), runs = await asyncio.gather(
            _rationale(org, ns, payload, build=True, pr_number=pr_number, is_open=is_open),
            runs_read,
        )
        trunk = read.trunk
    else:
        runs = await runs_read
    if rationale is not None:
        stored = dict(payload.get("sections") or {})
        served = {**payload, "sections": {**stored, rb.RATIONALE: rationale}}
    budget = int(input.token_budget or 0)
    sections, tokens_used, _ = rb.serve(served, tier=tier, requested=requested, budget=budget)
    if rationale is not None:
        # after the budget: a decision it trimmed from `rows` is cited as a run row; the
        # verdict, which `served` feeds, reads no run row
        cited = sections[rb.RATIONALE]
        cited["run_rows"] = _run_rows(runs, cited["rows"], trunk)
    if reading is None:
        return _Sections(sections, tokens_used, budget, served, "stored", runs)
    # the steps take at most what the sections leave of a budget
    room = budget - tokens_used if budget else None
    tokens_used += add_steps(sections["symbols"], payload, *reading, room=room)
    note_budget_shape("reading")
    return _Sections(sections, tokens_used, budget, served, "reading", runs)


async def _linked_runs(org: str, ns: str, pr_number: int) -> list[LinkedRun]:
    """The runs linked to the briefed PR that the caller reads, each with its summary, its
    requirements' coverage, its checks and its newest decisions. Empty for a narrowed
    token, a namespace with no repository and a failed read (`run_links.linked_runs_in`)."""
    views = await run_links.linked_runs_in(
        org,
        ns,
        [pr_number] if pr_number else [],
        op="code.review_brief",
        with_checks=True,
        with_summary=True,
        decisions_per_run=RUN_DECISIONS,
        per_pr=BRIEF_RUNS,
        most=BRIEF_RUNS,
    )
    return [LinkedRun.model_validate(r) for r in views.by_pr.get(pr_number, ())]


def _run_rows(
    runs: list[LinkedRun], path_rows: list[dict[str, Any]], trunk: str
) -> list[dict[str, Any]]:
    """The decisions of the linked runs as `CodeDecisionRef` dumps (`via: run`), runs in
    their order and each run's newest first, leaving out a (namespace, key) the served path
    rows (of the trunk code namespace) or an earlier run row already cite, at most
    `code_review_brief_rationale_rows` of them. The rationale's verdict does not read them:
    the records plane does not hold a decision's files, so no token check applies."""
    seen = {(trunk, str(r["memory_key"])) for r in path_rows}
    out: list[dict[str, Any]] = []
    for run in runs:
        for d in run.decisions or ():
            if (run.namespace, d.memory_key) in seen:
                continue
            seen.add((run.namespace, d.memory_key))
            line = f"{d.scenario} -> {d.outcome}" if d.outcome else d.scenario
            ref = CodeDecisionRef(
                memory_key=d.memory_key,
                namespace=run.namespace,
                line=line[:300],
                via="run",
                run_id=run.run_id,
            )
            out.append(ref.model_dump())
            if len(out) >= settings.code_review_brief_rationale_rows:
                return out
    return out


def _check_input(pr_number: int, merge_sha: str, is_open: bool, history_at_merge: bool) -> None:
    """The input rules the model does not state, checked after the namespace gate."""
    if is_open and not pr_number:
        raise ValidationError("pr_number is required with open: true")
    if not pr_number and not merge_sha:
        raise ValidationError("pr_number or merge_sha is required")
    if is_open and history_at_merge:
        raise ValidationError("history_at_merge is for a merged PR, not with open: true")


def _ledger_of(source: Source, provenance: dict[str, Any]) -> Ledger:
    """What the ledger said about this PR: `present` when this call built
    from its row, `absent` when the brief (this build or a stored one) came
    from the mirror because the ledger had none, "" when it was not consulted
    (the ingest built the row at merge)."""
    if source == "built":
        return "present"
    if (
        source == "built_from_mirror"
        or provenance.get("ledger") == review_brief_sources.LEDGER_ABSENT
    ):
        return "absent"
    return ""


async def _payload_for(
    repo: CodeRepo,
    org: str,
    ns: str,
    *,
    pr_number: int,
    merge_sha: str,
    is_open: bool,
    head_sha: str,
    store: bool,
    history_at_merge: bool,
) -> _Served:
    """The point read — keyed (pr_number, merge_sha), or (pr_number, head) for an open PR —
    then the build on a miss or of a stored brief that is `_outdated`. With
    `history_at_merge`, the build alone: a stored brief's history is not bounded at the
    merge."""
    with code_span("review_brief.point_read") as sp:
        try:
            if (is_open and not head_sha) or history_at_merge:
                row = None
            else:
                row = await repo.review_brief(
                    org, ns, pr_number=pr_number, merge_sha=head_sha if is_open else merge_sha
                )
        except Exception as e:  # noqa: BLE001 — a failed read is a miss; the build answers
            logger.warning("code.review_brief: point read failed (treated as a miss): %s", e)
            row = None
        span_attrs(sp, results=int(row is not None))
    payload: dict[str, Any] | None = None
    if row is not None:
        try:
            payload = json.loads(str(row.get("payload") or "{}"))
        except ValueError:
            payload = None
        if payload is not None and is_open and not payload.get("overlay"):
            payload = None  # a merged brief under this number is not the open one
        if payload is not None and not is_open:
            if not await _stored_inside_head(repo, org, ns, payload):
                payload = None  # stored while the head held the merge; it no longer does

    if payload is not None and _outdated(payload):
        if not is_open and payload.get("overlay"):
            # an open PR's brief the merged read found by its number: only the open read
            # builds it
            return _stale_served(payload, "an open PR's brief read as merged")
        sha = head_sha if is_open else str(payload.get("merge_sha") or "")
        return await _rebuild(repo, org, ns, payload, sha, is_open=is_open, store=store)
    if payload is not None:
        return _Served(payload, "precomputed")
    with code_span("review_brief.build") as sp:
        built = await _build_at(
            repo,
            org,
            ns,
            is_open=is_open,
            pr_number=pr_number,
            sha=head_sha if is_open else merge_sha,
            store=store,
            history_at_merge=history_at_merge,
        )
        span_attrs(sp, results=int(built.payload is not None))
    return built


async def _build_at(
    repo: CodeRepo,
    org: str,
    ns: str,
    *,
    is_open: bool,
    pr_number: int,
    sha: str,
    store: bool,
    history_at_merge: bool,
) -> _Served:
    """The brief built afresh at `sha` (an open PR's head, or the merge commit)."""
    if not is_open:
        return await _build_on_miss(
            repo,
            org,
            ns,
            pr_number=pr_number,
            merge_sha=sha,
            store=store,
            history_at_merge=history_at_merge,
        )
    if not sha:
        return _Served(None, "missing")
    return await _build_open(repo, org, ns, pr_number=pr_number, head_sha=sha, store=store)


# On an outdated stored brief (`_outdated`): the version of a build that tried to replace
# it and found nothing. A read of such a brief serves `BRIEF_MISSING`.
FOUND_NOTHING_FOR = "found_nothing_for"
# The note of a stale serve whose rebuild found nothing (a marked row).
BRIEF_MISSING = "code.review_brief: brief_missing"
# The note of a stale serve whose held rebuild noted nothing.
BRIEF_UNSTORED = "code.review_brief: brief_unstored"
REBUILD_FAILED = "rebuild failed"
REBUILD_RUNNING = "rebuild running"
PLACEMENT_PENDING = "placement pending"
_HELD_BUILD = review_brief_build.impact_failure(CAUSE_PLACEMENT_PENDING)


def _marked_found_nothing(payload: dict[str, Any]) -> bool:
    """A build of this or a newer version found nothing to replace the stored brief with."""
    return int(payload.get(FOUND_NOTHING_FOR) or 0) >= rb.PAYLOAD_VERSION


class _Hold(NamedTuple):
    """The cause and notes a held row's stored brief is served with."""

    cause: str
    notes: list[str]


# Rows this process is rebuilding, or whose last rebuild may store later: a read serves
# the stored brief with the kept cause and notes. By default a hold lasts `code.impact`'s
# STAGE_READ_TTL_S, which outlasts any build; a failed build's hold is shorter (`_rebuild`).
_HELD_REBUILDS: TtlCache[tuple[str, str, int, str, int], _Hold] = TtlCache(
    STAGE_READ_TTL_S, name="code.held_rebuilds", maxsize=4096
)


async def _rebuild(
    repo: CodeRepo,
    org: str,
    ns: str,
    stale: dict[str, Any],
    sha: str,
    *,
    is_open: bool,
    store: bool,
) -> _Served:
    """Build an `_outdated` stored brief again at `sha` and store it in its place;
    docs/features/code-index/history-and-prs.md says when the stored one is served instead."""
    pr_number = int(stale.get("pr_number") or 0)
    if _marked_found_nothing(stale):
        return _stale_served(stale, REBUILD_FAILED, [BRIEF_MISSING])
    if not store:
        return _stale_served(stale, "not stored by this read")
    held_key = (org, ns, pr_number, sha, int(stale.get("v") or 0))
    held = _HELD_REBUILDS.get(held_key)
    if held is not None:
        return _stale_served(stale, held.cause, held.notes)
    # held before the first await, so a read arriving meanwhile builds nothing
    _HELD_REBUILDS.put(held_key, _Hold(REBUILD_RUNNING, []))
    try:
        served, hold = await _rebuild_under_hold(
            repo, org, ns, stale, sha, pr_number=pr_number, is_open=is_open
        )
    finally:
        _HELD_REBUILDS.pop(held_key)
    if hold is not None:  # replaces the running hold popped above
        # a failed build is held only as long as the namespace probe keeps the failed
        # read a sooner build would read back
        failed = hold.cause == REBUILD_FAILED
        _HELD_REBUILDS.put(held_key, hold, ttl_s=PROBE_ERROR_TTL_S if failed else None)
    return served


async def _rebuild_under_hold(
    repo: CodeRepo,
    org: str,
    ns: str,
    stale: dict[str, Any],
    sha: str,
    *,
    pr_number: int,
    is_open: bool,
) -> tuple[_Served, _Hold | None]:
    """`_rebuild` once it holds the row: the brief served, and what to hold the row with
    after the build (None drops the hold)."""
    from server.code.domain.index.repos import repo_for_namespace

    git_dir = await present_dir(repo_for_namespace(org, ns))
    if not git_dir:
        return _stale_served(stale, "no mirror on this host"), None
    gap = "" if is_open else await _merge_gap(git_dir, sha)
    if gap:  # no build and no marker: a read once a mirror holds the merge builds it
        return _stale_served(stale, gap), None
    # no build while placement is pending on the PR's files
    if await placement_held(repo, org, ns, _brief_paths(stale)):
        return _stale_served(stale, PLACEMENT_PENDING), None
    with code_span("review_brief.rebuild") as sp, degradations.scoped() as own:
        try:
            built = await _build_at(
                repo,
                org,
                ns,
                is_open=is_open,
                pr_number=pr_number,
                sha=sha,
                store=True,
                history_at_merge=False,  # a stored brief is rebuilt as it was stored
            )
        except Exception as e:  # noqa: BLE001 — a rebuild that raises serves the stored brief
            logger.warning("code.review_brief: rebuild at %s raised: %s", sha[:12], e)
            degradations.partial("code.review_brief", "brief_missing", e)
            built = _Served(None, "missing")
        fresh = built.payload
        span_attrs(sp, results=int(fresh is not None))
        found_nothing = fresh is None and degradations.keepable()
        notes = degradations.current()
    if fresh is not None and fresh.get("stored", True):
        degradations.restore(own)  # a stored rebuild keeps its build's notes, as a miss does
        return _Served(fresh, built.source), None
    if not found_nothing:  # a later build may store it: held, unmarked
        symbols = ((fresh or {}).get("sections") or {}).get("symbols") or {}
        if _HELD_BUILD in (symbols.get("failed") or []):
            hold = _Hold(PLACEMENT_PENDING, [])
        else:
            hold = _Hold(REBUILD_FAILED, notes or [BRIEF_UNSTORED])
        return _stale_served(stale, hold.cause, hold.notes), hold
    # only a merged PR's rebuild gets here: an open one that finds nothing notes why
    return await _mark_found_nothing(repo, org, ns, stale, sha, pr_number), None


async def _mark_found_nothing(
    repo: CodeRepo, org: str, ns: str, stale: dict[str, Any], sha: str, pr_number: int
) -> _Served:
    """Mark a row whose merged rebuild found nothing and noted nothing, unless another
    build stored or marked it meanwhile; serve the stored brief."""
    try:
        row = await repo.review_brief(org, ns, pr_number=pr_number, merge_sha=sha)
        if row is None:
            return _stale_served(stale, REBUILD_FAILED, [BRIEF_MISSING])  # deleted meanwhile
        latest = json.loads(str(row.get("payload") or "{}"))
        if not _outdated(latest):
            return _Served(latest, "precomputed")  # another replica stored the rebuilt brief
        if _marked_found_nothing(latest):
            # a build of this or a newer version marked it meanwhile
            return _stale_served(latest, REBUILD_FAILED, [BRIEF_MISSING])
        stale = latest
        marked = review_brief_build.brief_row(
            org, ns, {**latest, FOUND_NOTHING_FOR: rb.PAYLOAD_VERSION}
        )
        # The row it replaces keeps its key and build time, and its version plus one, below
        # any build's, which is stamped with the time it is stored: a rebuild another
        # replica stores after this read wins.
        marked["merge_sha"] = sha_text(row["merge_sha"])
        marked["built_at"] = row["built_at"]
        marked["version"] = int(row["version"]) + 1
        await repo.insert_rows("code_review_briefs", [marked])
    except Exception as e:  # noqa: BLE001 — unmarked, a later read builds it again
        logger.warning(
            "code.review_brief: row of PR %s not read again or marked after its rebuild: %s",
            pr_number,
            e,
        )
    return _stale_served(stale, REBUILD_FAILED, [BRIEF_MISSING])


def _outdated(payload: dict[str, Any]) -> bool:
    """Whether a stored brief is built again on read: one of an older payload version."""
    return int(payload.get("v") or 0) < rb.PAYLOAD_VERSION


def _brief_paths(payload: dict[str, Any]) -> list[str] | None:
    """The changed paths a stored brief lists; None when it lists none or they may be cut
    (the first `PATHS_ROWS` of `rows_total`, or impact's list in a brief of payload
    version 1), so the namespace's state decides."""
    paths_sec = (payload.get("sections") or {}).get("paths") or {}
    rows = paths_sec.get("rows") or []
    cut = len(rows) < int(paths_sec.get("rows_total") or 0)
    if not rows or cut or (int(payload.get("v") or 0) < 2 and len(rows) >= rb.SEED_FILES):
        return None
    return [str(r["path"]) for r in rows if r.get("path")]


async def _merge_gap(git_dir: str, sha: str) -> str:
    """Why this host's mirror cannot build at merge commit `sha`; "" when it holds it."""
    from server.code.app.index import gitrepo

    try:
        held = await gitrepo.holds_commit(git_dir, sha)
    except (gitrepo.GitError, OSError) as e:  # git unreadable or unstarted: the stored brief
        logger.info("code.review_brief: mirror %s unread for %s: %s", git_dir, sha[:12], e)
        return "mirror unreadable"
    return "" if held else "merge not on this host's mirror"


def _stale_served(stale: dict[str, Any], cause: str, notes: list[str] | None = None) -> _Served:
    """The stored brief, served with why it was not rebuilt and then the notes of the build
    that tried, each listed as it was. The stale note goes first: notes are capped, and a
    build that filled the cap must not hide that the brief is stale."""
    degradations.partial("code.review_brief", "stale_brief_served", cause)
    degradations.restore(notes or [])
    return _Served(stale, "precomputed")


async def _stored_inside_head(repo: CodeRepo, org: str, ns: str, payload: dict[str, Any]) -> bool:
    """Whether a stored merged brief is of a change the indexed head contains. The
    point read left out a PR the ledger places after the head; a brief built from the
    mirror has no ledger row to place it, so its merge commit is asked of the mirror.
    A host without the mirror serves what the point read returned."""
    from server.code.domain.index.repos import repo_for_namespace

    provenance = payload.get("provenance") or {}
    if provenance.get("ledger") != review_brief_sources.LEDGER_ABSENT:
        return True
    git_dir = await present_dir(repo_for_namespace(org, ns))
    if not git_dir:
        return True
    return await history_bound.holds(repo, org, ns, git_dir, str(payload.get("merge_sha") or ""))


class RationaleRead(NamedTuple):
    """The rationale's one memory read, which the reading order's steps reuse: the trunk
    code namespace read ('' when no repository is configured for the namespace), the
    changed paths in read order, and the rows, or the failure that left them unread."""

    trunk: str
    paths: list[str]
    rows: DecisionRows | None = None
    error: Exception | None = None


async def _rationale_read(org: str, ns: str, payload: dict[str, Any]) -> RationaleRead:
    """The decisions and constraints the PR's files touch, from the repository's trunk
    code namespace as they are now. Source paths are read first, at most
    `code_review_brief_rationale_paths` of them; rows with something to check are kept
    ahead of the `code_review_brief_rationale_rows` cut."""
    from server.code.app.memory_links import trunk_namespace
    from server.code.domain.index.verdicts import PATH_CLASS_SRC
    from server.memory.app.code_plane_reads import decisions_for_paths

    rows = ((payload.get("sections") or {}).get("paths") or {}).get("rows") or []
    paths = [str(r["path"]) for r in sorted(rows, key=lambda r: r.get("class") != PATH_CLASS_SRC)]
    trunk = ""
    try:
        trunk = trunk_namespace(org, ns)
        if not trunk:
            # no repository is configured for the namespace: no trunk to read decisions from
            return RationaleRead("", paths)
        read = await decisions_for_paths(
            org,
            trunk,
            paths[: settings.code_review_brief_rationale_paths],
            limit=settings.code_review_brief_rationale_rows,
            first=rb.has_check,
        )
    except Exception as e:  # noqa: BLE001 — the stored sections serve without these rows
        degradations.partial("memory", "rationale_unread", e)
        logger.warning("code.review_brief: rationale read failed: %s", e)
        return RationaleRead(trunk, paths, error=e)
    return RationaleRead(trunk, paths, read)


async def _rationale(
    org: str,
    ns: str,
    payload: dict[str, Any],
    *,
    build: bool,
    pr_number: int,
    is_open: bool,
) -> tuple[RationaleRead, dict[str, Any] | None]:
    """The rationale's one memory read and, when `build`, the section over it, both under
    the `review_brief.rationale` span; without `build`, the read alone, for the reading
    order's steps, under `review_brief.rationale_read`."""
    if not build:
        with code_span("review_brief.rationale_read") as sp:
            read = await _rationale_read(org, ns, payload)
            found = read.rows
            span_attrs(sp, results=len(found.served) + len(found.left_out) if found else 0)
        return read, None
    with code_span("review_brief.rationale") as sp:
        read = await _rationale_read(org, ns, payload)
        section = await _rationale_section(
            org, ns, payload, read, pr_number=pr_number, is_open=is_open
        )
        span_attrs(sp, results=int(section["rows_total"]))
    return read, section


async def _rationale_section(
    org: str,
    ns: str,
    payload: dict[str, Any],
    read: RationaleRead,
    *,
    pr_number: int,
    is_open: bool,
) -> dict[str, Any]:
    """The rationale section over `read`, with the token check against the PR's diff (read
    only when a row has a name to check; `_pr_diff` notes its own failure)."""
    if read.error is not None:
        return rb.failed_section("decisions_for_paths", read.error)
    if read.rows is None:
        return rb.rationale_section([], None, no_repo=True, budget_tokens=0)
    most = settings.code_review_brief_rationale_paths
    paths_sec = (payload.get("sections") or {}).get("paths") or {}
    rows = paths_sec.get("rows") or []
    found = read.rows.served
    diff: str | None = ""
    cut = False
    if any(rb.row_names(d) for d in found):
        diff, cut = await _pr_diff(org, ns, payload, pr_number=pr_number, is_open=is_open)
    return rb.rationale_section(
        found,
        diff,
        diff_cut=cut,
        paths_left=max(len(read.paths) - most, 0),
        left_out=read.rows.left_out,
        paths_full=read.rows.paths_full,
        links_skipped=read.rows.links_skipped,
        refused=read.rows.refused,
        # the stored rows are the first `PATHS_ROWS` of `rows_total`; a brief of payload
        # version 1 stored impact's list, which may stop at its seed files
        paths_maybe_cut=len(rows) < int(paths_sec.get("rows_total") or 0)
        or (int(payload.get("v") or 0) < 2 and len(rows) >= rb.SEED_FILES),
        # a brief stored without a diff or a file list says nothing of the PR's paths
        no_paths=not rows,
        budget_tokens=settings.code_review_brief_rationale_tokens,
    )


async def _pr_diff(
    org: str, ns: str, payload: dict[str, Any], *, pr_number: int, is_open: bool
) -> tuple[str | None, bool]:
    """(diff, cut) of the briefed PR, cut at MAX_DIFF_CHARS: the diff the caller posted,
    else the diff of the open head against its merge-base or of the merge commit against
    its first parent, from a mirror already on this host (a read here never starts a
    clone); (None, False), noted as `diff_unread`, when there is none to read."""
    from server.code.app.index import gitrepo
    from server.code.domain.index.repos import repo_for_namespace

    img = po.posted(pr_number) if is_open else None
    if img is not None:
        if not img.diff:
            degradations.partial("code.review_brief", "diff_unread", rb.NO_DIFF_POSTED)
            return None, False
        return img.diff[: rb.MAX_DIFF_CHARS], len(img.diff) > rb.MAX_DIFF_CHARS
    if payload.get("overlay"):
        base, head = str(payload.get("base_sha") or ""), str(payload.get("head_sha") or "")
    else:
        head = str(payload.get("merge_sha") or "")
        base = f"{head}^1" if head else ""
    try:
        git_dir, gap = await history_dir(repo_for_namespace(org, ns), clone=False)
        if not (git_dir and base and head):
            degradations.partial("git_mirror", "diff_unread", gap or "no revision to diff")
            return None, False
        return await gitrepo.run_bounded(
            git_dir, "diff", "--no-renames", base, head, max_bytes=rb.MAX_DIFF_CHARS, check=True
        )
    except Exception as e:  # noqa: BLE001 — a diff that cannot be read leaves the check unknown
        degradations.partial("git_mirror", "diff_unread", e)
        logger.info("code.review_brief: diff for the rationale check of PR %s: %s", pr_number, e)
        return None, False


def _overlay_added(payload: dict[str, Any] | None) -> int:
    """How many functions the PR adds: the `via: added` rows of the symbols section."""
    if payload and "overlay_added" in payload:
        return int(payload["overlay_added"] or 0)
    rows = ((payload or {}).get("sections") or {}).get("symbols", {}).get("rows") or []
    return sum(1 for r in rows if str(r.get("via") or "") == "added")


async def _open_head(repo: CodeRepo, org: str, ns: str, pr_number: int) -> tuple[str, str]:
    """(head sha, reason) for an open PR: the mirror's `refs/pull/N/head` tip, or '' with
    why. A PR merged after the indexed head has no head here (`history_bound.pull_head`)."""
    from server.code.domain.index.repos import repo_for_namespace

    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        return "", po.NO_REPO
    git_dir, gap = await history_dir(cfg)
    if gap:
        return "", gap
    try:
        head = await history_bound.pull_head(repo, org, ns, git_dir, cfg.git_branch, pr_number)
    except Exception as e:  # noqa: BLE001 — a head the mirror or the store cannot place is missing
        logger.warning("code.review_brief: head of open PR %s not placed: %s", pr_number, e)
        degradations.partial("git_mirror", "open_head_unread", e)
        return "", po.LOAD_FAILED
    return head, ("" if head else po.HEAD_NOT_IN_MIRROR)


async def _build_open(
    repo: CodeRepo,
    org: str,
    ns: str,
    *,
    pr_number: int,
    head_sha: str,
    store: bool,
) -> _Served:
    """Build the brief of an open PR's head, the mirror's or a posted post-image, against
    its merge-base, with the title and author of the items ledger's row (`gh_pr_head`)
    unless the ledger records the PR as merged after the indexed head. A host without the
    mirror builds a posted post-image's brief with no git read and no clone started for it,
    and the brief names why (`gap`). A miss names `no_merge_base` when no mirror here
    places the head against its branch."""
    from server.code.app.index import gitrepo
    from server.code.domain.index.repos import repo_for_namespace

    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        return _Served(None, "missing", po.NO_REPO)
    img = po.posted(pr_number)
    git_dir, gap = await history_dir(cfg, clone=img is None)
    if img is not None:
        base, files, diff = img.base_sha, img.changed_paths(), img.diff
    else:
        # every miss below is noted, so a rebuild is held, not marked
        try:
            tip = await gitrepo.branch_tip(git_dir, cfg.git_branch) if git_dir else ""
        except gitrepo.GitError as e:
            degradations.partial("git_mirror", "branch_tip_unread", e)
            return _Served(None, "missing", po.LOAD_FAILED)
        try:
            # a mirror without the branch has no base to read, which is no failed read
            base = await gitrepo.merge_base(git_dir, head_sha, tip) if tip else ""
        except gitrepo.GitError as e:
            degradations.partial("git_mirror", "merge_base_unread", e)
            return _Served(None, "missing", po.LOAD_FAILED)
        if not base:
            degradations.partial("git_mirror", "brief_missing", po.NO_MERGE_BASE)
            return _Served(None, "missing", po.NO_MERGE_BASE)
        files, diff = [], None
    title = author = ""
    try:
        item = await repo.gh_pr_head(org, ns, pr_number)
        title = str((item or {}).get("title") or "")
        author = str((item or {}).get("author") or "")  # the author feeds the revert prior
    except Exception as e:  # noqa: BLE001 — the title and author are decoration
        degradations.partial("code.review_brief", "pr_item_unread", e)
        logger.debug("code.review_brief: items row for PR %s skipped: %s", pr_number, e)
        store = False  # a brief built without its items row is served, not kept
    try:
        if img is None:
            files = await gitrepo.diff_name_only(git_dir, base, head_sha)
        payload = await review_brief_build.build_for_open(
            repo,
            org,
            ns,
            git_dir=git_dir,
            gap=gap,
            pr_number=pr_number,
            title=title,
            head_sha=head_sha,
            base_sha=base,
            changed_paths=files,
            path_prefixes=tuple(cfg.path_prefixes),
            call=call_code_op,
            store=store,
            author=author,
            diff=diff,
        )
        if not store:  # the build sets `stored` only for a store it was asked for
            payload["stored"] = False
        return _Served(payload, "built")
    except Exception as e:  # noqa: BLE001 — a miss that cannot build is a miss
        logger.warning("code.review_brief: open build failed for PR %s: %s", pr_number, e)
        degradations.partial("code.review_brief", "brief_missing", e)
        return _Served(None, "missing")


async def _build_on_miss(
    repo: CodeRepo,
    org: str,
    ns: str,
    *,
    pr_number: int,
    merge_sha: str,
    store: bool,
    history_at_merge: bool,
) -> _Served:
    """The brief for a PR the ingest never briefed (older than the feature,
    or merged while it was off): the ledger's title / file list / merge
    commit and the mirror's diff, through the same builder. Without a
    ledger row (the PR predates the backfill horizon) the files, and the title when the
    tracker record has none, come from the mirror at the named merge commit, else at the
    merge its first-parent chain names for the PR number, and the reviewers from the
    tracker record. A PR the ledger names is briefed on a host without the mirror too,
    from the ledger's facts with no git read: that brief names why and is not stored.
    A miss (source `missing`) when neither names the PR inside the indexed head, or the
    namespace has no mirror. `history_at_merge` bounds the history at the ledger's merge
    time, so a PR the ledger does not hold inside the indexed head is refused."""
    from server.code.domain.index.repos import repo_for_namespace

    cfg = repo_for_namespace(org, ns)
    if cfg is None:
        logger.info("code.review_brief: no repo entry for %s/%s", org, ns)
        return _Served(None, "missing")
    facts = await repo.pr_merge_facts(org, ns, pr_number=pr_number, merge_sha=merge_sha)
    source: Source = "built"
    provenance: dict[str, Any] | None = None
    history_before = ""
    if history_at_merge:
        if facts is None:
            raise ValidationError(
                "history_at_merge needs the PR in the PR ledger inside the indexed head",
                code="NOT_IN_LEDGER",
            )
        history_before = iso_z(to_naive_utc(facts["merged_at"]))
    if not facts or not sha_text(facts.get("merge_sha")):
        facts = await _mirror_facts(repo, org, ns, cfg, pr_number=pr_number, merge_sha=merge_sha)
        if not facts:
            return _Served(None, "missing")
        source = "built_from_mirror"
        provenance = await review_brief_sources.mirror_provenance(org, ns, facts)
    git_dir, gap = await history_dir(cfg, clone=False)
    try:
        payload = await review_brief_build.build_for_merge(
            repo,
            org,
            ns,
            git_dir=git_dir,
            gap=gap,
            pr_number=int(facts["pr_number"]),
            title=str(facts.get("title") or ""),
            merge_sha=sha_text(facts.get("merge_sha")),
            changed_paths=[str(f) for f in (facts.get("files") or [])],
            path_prefixes=tuple(cfg.path_prefixes),
            call=call_code_op,
            store=store,
            provenance=provenance,
            author=str(facts.get("author") or ""),
            history_before=history_before,
        )
    except Exception as e:  # noqa: BLE001 — a miss that cannot build is a miss
        logger.warning("code.review_brief: on-demand build failed for PR %s: %s", pr_number, e)
        degradations.partial("code.review_brief", "brief_missing", e)
        return _Served(None, "missing")
    return _Served(payload, source)


async def merged_pr_facts(
    repo: CodeRepo, org: str, ns: str, cfg: Any, *, pr_number: int
) -> dict[str, Any] | None:
    """The facts of PR `pr_number` merged inside the indexed head, read as `_build_on_miss`
    reads them: the PR ledger's row when it names the merge commit, else the mirror's
    (`_mirror_facts`); None when neither holds it."""
    facts = await repo.pr_merge_facts(org, ns, pr_number=pr_number, merge_sha="")
    if facts and sha_text(facts.get("merge_sha")):
        return facts
    return await _mirror_facts(repo, org, ns, cfg, pr_number=pr_number, merge_sha="")


async def _mirror_facts(
    repo: CodeRepo, org: str, ns: str, cfg: Any, *, pr_number: int, merge_sha: str
) -> dict[str, Any] | None:
    """The facts of the named merge commit, or of the merge the mirror names for the PR
    when no commit is named; None on a miss, a commit whose subject names another PR than
    the one asked for, a merge the indexed head does not contain (the mirror's branch runs
    ahead of an index of an older commit) or that this mirror cannot place under it yet
    (noted), a git failure (a miss, noted) or no mirror here."""
    git_dir, gap = await history_dir(cfg)
    if gap:
        logger.info("code.review_brief: mirror lookup for PR %s skipped: %s", pr_number, gap)
        return None
    try:
        if merge_sha:  # a named commit is the exact key; a PR number is looked up by subject
            facts = await review_brief_sources.mirror_commit_facts(git_dir, merge_sha)
            if facts and pr_number and int(facts["pr_number"]) != pr_number:
                logger.info(
                    "code.review_brief: %s names another PR than %s", merge_sha[:12], pr_number
                )
                return None
            if facts:
                facts["named_commit"] = True  # disclosed: not placed on the first-parent chain
        else:
            facts = await review_brief_sources.mirror_merge_facts(
                git_dir, cfg.git_branch, pr_number
            )
        if facts:
            head = await repo.get_state(org, ns, "git_head")
            inside = await history_bound.placement(git_dir, head, facts["merge_sha"])
            # noted, so a rebuild is held and a read once the mirror places it builds it
            if inside is None:
                degradations.partial(
                    "git_mirror", "ancestry_unread", "merge not placed under the indexed head"
                )
            if not inside:
                return None
        return facts
    except Exception as e:  # noqa: BLE001 — the mirror not answering is a miss
        logger.info(
            "code.review_brief: mirror lookup for PR %s / %s failed: %s",
            pr_number,
            merge_sha[:12],
            e,
        )
        degradations.partial("git_mirror", "brief_missing", e)
        return None
