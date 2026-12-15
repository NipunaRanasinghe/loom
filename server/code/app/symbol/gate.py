"""code.test_gate: the tests the index links to a diff's touched definitions, each row
under its evidence, and the touched definitions no test is linked to.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from typing import Any

from server.code.api.models_testing import CodeTestGateInput, CodeTestGateOutput
from server.code.app import at_commit
from server.code.app.common import (
    answer_args,
    new_trace_run_id,
    require_code_intel,
    resolve_code_identity,
    schedule_code_trace,
)
from server.code.app.spans import code_span, set_code_span_attributes, span_attrs
from server.code.app.symbol.coverage import (
    _coverage_marks_and_stale,
    _declined_safe,
    _graph_paths,
    _unindexed_paths,
)
from server.code.app.symbol.diff import (
    DEFINITION_KINDS,
    _parse_unified_diff_full,
    _touched_rows_for_diff,
)
from server.code.app.symbol.edges import _hop_counts
from server.code.app.symbol.test_links import (
    READ_LIMIT,
    TEST_MAP_ROWS,
    Links,
    gate_of,
    link_tests,
    touched_of,
)
from server.code.domain.index.epistemic import CAUSE_HEAD_LINKS, CAUSE_NO_COVERAGE, CAUSE_UNMAPPED
from server.code.domain.index.epistemic import envelope as _envelope
from server.code.store.index import CodeRepo
from server.core.errors import ValidationError
from server.settings import settings


async def handle_code_test_gate(input: CodeTestGateInput) -> CodeTestGateOutput:
    """Pre-PR obligations for a diff: tests to run (evidence-ordered, with a run command
    when derivable), the touched definitions a coverage run measured unexecuted and the
    ones the index links no test to. See code/domain/index/test_gate.py for the rules."""
    from server.code.domain.index.test_gate import is_test_path

    require_code_intel()
    if not (input.files or input.diff):
        raise ValidationError("code.test_gate needs files and/or a unified diff")
    started = time.monotonic()
    org, ns = resolve_code_identity(input.org, input.namespace)
    repo = CodeRepo()
    at = await at_commit.resolve(repo, org, ns, input.at_commit, op="code.test_gate")
    past = at is not None and at.past

    with code_span("test_gate.diff_parse") as sp:
        hunks, _, changes = _parse_unified_diff_full(input.diff) if input.diff else ({}, {}, {})
        span_attrs(sp, results=len(hunks))
    changed = list(dict.fromkeys([*input.files, *hunks.keys()]))[:200]
    src_paths = [p for p in changed if not is_test_path(p)]

    with code_span("test_gate.functions_for_paths", seeds=len(src_paths)) as sp:
        symbol_rows = (
            await repo.functions_for_paths(org, ns, src_paths, limit=2000, kinds=DEFINITION_KINDS)
            if src_paths
            else []
        )
        span_attrs(sp, results=len(symbol_rows))
    rows, seed_ids, unmapped = _touched_rows_for_diff(symbol_rows, changes)
    touched = touched_of(rows)
    # A changed source file that touches no definition (unindexed, a script module, a
    # document) is a change no definition answers for.
    unseen = set(src_paths) - {t["path"] for t in touched}

    near_rows = settings.code_test_neighbor_rows
    # an older commit reads one row past each cap: a row there says the read was cut
    over = int(past)
    with code_span("test_gate.hop_walk", seeds=len(seed_ids), depth=input.depth) as sp:
        known_paths, bare_paths = _graph_paths(src_paths, symbol_rows)
        (
            links,
            (unresolved_n, ambiguous_n),
            (scip_paths, marked, stale),
            unindexed,
        ) = await asyncio.gather(
            link_tests(
                repo,
                org,
                ns,
                rows,
                symbol_rows,
                depth=input.depth,
                read_limit=READ_LIMIT,
                neighbors=near_rows + over,
            ),
            _declined_safe(repo, org, ns, touched),
            _coverage_marks_and_stale(repo, org, ns, known_paths, symbol_rows),
            _unindexed_paths(repo, org, ns, bare_paths),
        )
        span_attrs(sp, results=len(links.impacted))
    with code_span("test_gate.tests", seeds=len(src_paths)) as sp:
        # at an older commit a coverage run counts only through `gate_inputs`, which keeps
        # the runs the commit contains: this read does not say which run wrote a row
        test_map = (
            await repo.test_map_for(
                org, ns, src_paths, limit=TEST_MAP_ROWS + over, coverage=not past
            )
            if src_paths
            else []
        )
        span_attrs(sp, results=len(test_map))
    seen, cut = at_commit.FilesAt(), False
    if at is not None:
        links, test_map, seen, cut = await _held_at(at, links, test_map, changed, near_rows)

    gate = gate_of(links, changed, touched, test_map, limit=input.limit)
    # a test or unlinked row whose file differs between the commit and the head says so
    gate.tests = seen.flag(gate.tests, "test_path")
    gate.unlinked = seen.flag(gate.unlinked, "path")

    by_hop_counts = _hop_counts(links.impacted)
    env = _envelope(
        unresolved=unresolved_n,
        ambiguous=ambiguous_n,
        seed_paths=[*known_paths, *sorted(unindexed)],
        scip_paths=scip_paths,
        unindexed_paths=unindexed,
        scip_stale=bool(marked or stale),
        truncated=links.capped or cut,
    )
    # The graph is never proof that no test runs a definition: the answer is `measured`
    # only when a coverage run settled every touched definition and every changed line sat
    # in one. The graph's own causes stay beside it: they limit `tests` either way. A
    # change of test files only touches no source definition and is `lower_bound` with no
    # cause: the changed tests are listed, the tests that use a changed helper are not.
    # Read at an older commit, the links and the touched definitions are the head's; a
    # change of test files only reads none of them.
    head_links = past and bool(src_paths)
    causes = [
        *env.causes,
        *([CAUSE_UNMAPPED] if unmapped or unseen else []),
        *([CAUSE_NO_COVERAGE] if gate.unmeasured else []),
        *([CAUSE_HEAD_LINKS] if head_links else []),
    ]
    measured = bool(touched) and not (unmapped or unseen or gate.unmeasured or head_links)
    trace_run_id = new_trace_run_id()
    schedule_code_trace(
        org=org,
        ns=ns,
        op="code.test_gate",
        query=",".join(changed) or "diff",
        route="test_gate",
        returned_ids=[],
        returned_paths=[t["test_path"] for t in gate.tests],
        returned_scores=[],
        top_k=input.limit,
        tokens_returned=0,
        abstain=not gate.obligations,
        retrieval_risk="low",
        embedding_model="",
        started_monotonic=started,
        trace_run_id=trace_run_id,
        consumer=input.consumer,
        agent=input.agent,
        user_id=input.user_id,
        args=answer_args(input, at_commit=at.sha if at is not None else None),
    )
    set_code_span_attributes(
        route="test_gate",
        results=len(gate.tests),
        seeds=len(seed_ids),
        depth=input.depth,
        abstain=not gate.obligations,
        consumer=input.consumer,
    )
    return CodeTestGateOutput(
        tests=gate.tests,
        untested=gate.untested,
        unlinked=gate.unlinked,
        changed_files=changed,
        touched_symbols=seen.flag(
            [{k: v for k, v in t.items() if k != "symbol_id"} for t in touched][:200], "path"
        ),
        obligations=gate.obligations,
        tests_total=gate.tests_total,
        must_run_total=gate.must_run_total,
        tests_unnamed=gate.tests_unnamed,
        untested_total=gate.untested_total,
        unlinked_total=gate.unlinked_total,
        tests_capped=gate.tests_total > len(gate.tests) or cut,
        untested_capped=gate.untested_total > len(gate.untested),
        unlinked_capped=gate.unlinked_total > len(gate.unlinked),
        by_hop_counts=by_hop_counts,
        epistemic="measured" if measured else "lower_bound",
        causes=causes,
        at_commit=seen.block(at) if at is not None else {},
        trace_run_id=trace_run_id,
    )


async def _held_at(
    at: at_commit.AtCommit,
    links: Links,
    test_map: list[dict[str, Any]],
    changed: list[str],
    near_rows: int,
) -> tuple[Links, list[dict[str, Any]], at_commit.FilesAt, bool]:
    """The gate's inputs as `at` holds them, and whether `at` thinned a read that has rows
    past its cap: those rows were never checked, and the commit may hold their tests. At
    an older commit each read takes one row past its cap to tell; it is left out here.
    The gate has read its last index row by now, so `at` is confirmed here
    (`at_commit.confirm`)."""
    map_over, near_over = len(test_map) > TEST_MAP_ROWS, len(links.neighbors) > near_rows
    test_map = test_map[:TEST_MAP_ROWS]
    links = replace(links, neighbors=links.neighbors[:near_rows])
    with code_span("test_gate.at_commit") as sp:
        held, held_map, seen = await at_commit.gate_inputs(
            at, links, test_map, changed, op="code.test_gate"
        )
        span_attrs(sp, at_dropped=seen.dropped)
    await at_commit.confirm(at, op="code.test_gate")
    cut = (map_over and len(held_map) < len(test_map)) or (
        near_over and len(held.neighbors) < len(links.neighbors)
    )
    return held, held_map, seen, cut
