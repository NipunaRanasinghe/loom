"""The `lead` block of code.symbol and code.grep: for the definition an answer resolves,
the three answers a text search cannot give, read beside the answer so an agent does not
have to think of a second call.

- `callers`: code.callers one hop, which walks virtual dispatch (an override's callers
  bind to its base declaration; a base's overrides join the walk, tagged `via_override`).
- `tested`: code.coverage_claim, the test evidence classes and what an imported coverage
  run measured of the definition.
- `changed_by`: code.symbol_history, the merged PRs that touched the definition, function
  level where the bound tracker answers and file level otherwise.

Each leg is its op's own handler, called in-process as the consumer `<op>_lead`
(`symbol_lead`, `grep_lead`) after the history policy gate the transports run for that
op, so the numbers are the ones the op gives and its trace row is attributable. The
callers and history legs read the definition by its symbol id; the callers leg reads a
definition whose row carries several ids by its location, which seeds them all.

The block is best effort, and its share of the request's resources is bounded:

- One definition, so a call runs at most three legs.
- The legs' statements hold at most `lead_slots()` ClickHouse pool slots, process-wide,
  and never wait for a pool slot (`server.core.ch.best_effort`). One call's legs hold at
  most half of them at once (`call_slots`), a statement past that waiting for one of its
  own call's, so two calls fit: a leg reads `unread: busy` when other calls hold the lane
  or the pool has no slot free.
- The legs share one wall: what the op's latency budget for the call's shape leaves
  after the time already spent, less a reserve for the rest of the answer (the `lead`
  shape, or for a code.symbol lookup ranked by the change at hand or with the uses brief,
  that shape, whose budget covers its legs). code.grep reserves its lessons read's own
  bound when that read runs. No leg starts on a wall under `MIN_LEG_WALL_S`. Each
  statement is bounded on the server and in the client by what is left of the wall and a
  margin, so a leg cancelled at the wall does not keep ClickHouse working; a cancelled leg
  reads `unread: deadline`, one that raised `unread: failed`. The history leg's tracker
  reads go through the tracker source's own client: one can keep running on the
  tracker's server after the wall, and the answer does not wait for it.
- A call is priced by its block's shape only when a leg ran (`Block.ran`): held a lane
  slot or ran until the wall. A block whose legs were all refused, denied or unresolved at
  once added no time, and its call keeps the price it has without the block.
- The policy gate runs before its leg enters the lane: its statements hold ordinary
  slots and are not counted in the lane, since an authorization step is never refused for
  best-effort work. The history leg's tracker binding gate runs inside its op, and its
  reads leave the lane the same way (`server.tracker.app.binding._gated`). The policy
  gate runs to its end when the wall cancels its leg, since it may flush the process's
  queued events, which are every request's; a deny is its answer, not an exception, so
  one that comes after the cancel is not left unretrieved. Work a leg does for others (a
  shared load, a deferred write, the fill of a cache whose refused read every request
  would read) runs outside the lane too (`server.core.ch.shared_context`, `shared_work`).
- The legs run their ops' own reads, never under code.grep's caller-shaped ceilings.

With `at_commit` (`pin`), the block answers as of a commit the indexed head contains, from
the head's rows: `changed_by` keeps the PRs whose merge commit it contains, `tested` the
tests whose files the commit holds and `callers` the call sites in files it holds, each
naming how many it left out (`dropped`), and a kept row whose file differs between the
commit and the head carries `changed_since_at`. A coverage run is the head's: `tested`
leaves `measured` out there and the run never makes a definition unexecuted, though a kept
row keeps its head tier, `executed` included. The entry carries `at_commit: {sha, head}`.

A leg that did not answer reads `{"unread": why}` in the entry and is named in the
`lead_unread` trace argument and span attribute. The response's `degraded` names it too
(`code.symbol: lead_tested_unread (busy)`) only when a failure or a fixed server-side
bound left it unread; every other kind is a limit working, not a fallback. The note is
`degradations.partial`, since it is the handler's own step, which provider health does
not count.
The block is small by construction: per leg a few counts and at most `LEAD_ROWS` rows,
each with a path.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from typing import Any, NamedTuple

from pydantic import ValidationError

from server.code.app import at_commit
from server.code.app.spans import code_span, start_stage_wall
from server.code.app.symbol.neighbours import is_doc_path
from server.code.app.symbol.resolve import _parse_location, walk_ids
from server.code.domain.index.coverage_claim import (
    UNKNOWN,
    claim_verdict,
    row_tier,
    strongest,
)
from server.code.domain.index.symbol_history import PR_WINDOW
from server.code.domain.index.test_gate import is_test_path
from server.code.domain.units import estimate_json_tokens
from server.core import ch, request_work
from server.core.errors import NotFoundError
from server.core.logging_config import request_id_var
from server.core.shielded import shielded
from server.observability import degradations
from server.observability.budgets import effective_budget_ms
from server.settings import settings
from server.settings.catalog import OP_SHAPE_BUDGETS_P99_MS

logger = logging.getLogger(__name__)

# The budget shape a request whose legs ran is priced by (OP_SHAPE_BUDGETS_P99_MS).
LEAD_SHAPE = "lead"
# Rows per leg: where to look first; the counts carry the totals.
# not a setting: the block's documented shape (the first three rows of each answer)
LEAD_ROWS = 3
# Callers one hop reads before it says `truncated` (code.callers' `max_nodes`).
_CALLER_NODES = 50
_TITLE_CHARS = 80
# Left of the budget for the answer after the wall: the trims and serialization. code.grep
# leaves `code_enrich_timeout_s` instead when its lessons read runs, that read's bound.
# not a setting: part of the wall each `lead` budget is declared for; raise the budget
RESERVE_S = 0.1
# The least wall the legs start on: under it they would read `deadline` and still price
# the call by its `lead` budget. About the slowest leg's local p50 (50 ms) and a margin.
# not a setting: a floor under which a leg cannot answer, not a tuning knob
MIN_LEG_WALL_S = 0.1
# A leg's statements run at most this long past the wall on the server; the leg is
# cancelled at the wall, so the margin only keeps the server's bound from firing first.
# not a setting: the wall's cancel bounds the leg; this only backs it on the server
_MARGIN_S = 0.25
# Kinds a caller, a test or a PR can reach. Variables, fields, macros and document
# sections are left out, as are definitions in test files and documents.
LEAD_KINDS = frozenset(
    {
        "function",
        "method",
        "constructor",
        "fixture",
        "class",
        "struct",
        "record",
        "interface",
        "trait",
        "enum",
        "union",
        "type",
    }
)
# The `unread` kind `degraded` lists: a fixed server-side bound (the lead's pool slots, or a
# full pool) left the leg unread. A failed leg is noted with the error `_answer` returns;
# every other kind is a limit working, not a fallback.
_DEGRADED = frozenset({"busy"})


def lead_slots() -> int:
    """Pool slots the lead's statements hold at once, process-wide: an eighth of the
    pool (8 of the default 64), so the requests' own reads keep the rest; 8 when the pool
    is unbounded."""
    size = int(settings.ch_pool_maxsize)
    return max(1, size // 8) if size > 0 else 8


def call_slots() -> int:
    """The slots one call's legs hold at once: half the lane, so two calls fit in it. The
    legs gather more reads than that (9 at once for a definition with no callers, tests or
    PRs), so the rest wait for their own call's slots."""
    return max(1, lead_slots() // 2)


@functools.cache
def _slots() -> ch.BestEffortSlots:
    """The lead's pool slots, sized once: the pool's size is read at startup."""
    return ch.BestEffortSlots(limit=lead_slots())


def lead_definition(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The first of `rows` (resolved symbol rows or a grep page's enclosing definitions)
    that a caller, a test or a PR can reach, with its symbol id when the row has one, and
    its location when the callers leg walks it by that (`_walked_by_location`) and the
    location reads back as the row's path and line (a path with a space does not)."""
    for r in rows:
        name = str(r.get("qualified_name") or "")
        path = str(r.get("path") or "")
        kind = str(r.get("kind") or "function")
        if name and kind in LEAD_KINDS and not (is_test_path(path) or is_doc_path(path)):
            line = int(r.get("start_line") or 0)
            picked = {
                "symbol": name,
                "path": path,
                "line": line,
                "symbol_id": str(r.get("symbol_id") or ""),
            }
            location = f"{path}:{line}"
            if _walked_by_location(r, rows) and _parse_location(location) == (path, line):
                picked["location"] = location
            return picked
    return None


def named_first(rows: list[dict[str, Any]], patterns: list[str]) -> list[dict[str, Any]]:
    """`rows` (enclosing definitions, each with its short name as `symbol`) with those a
    pattern names as a whole identifier first: `read_all` for `reader.read_all(`, not
    `read`."""

    def named(r: dict[str, Any]) -> bool:
        name = str(r.get("symbol") or "")
        word = re.compile(rf"(?<![\w$]){re.escape(name)}(?![\w$])")
        return bool(name) and any(word.search(p) for p in patterns)

    return sorted(rows, key=lambda r: not named(r))


class View(NamedTuple):
    """What a leg's answer is checked against at a commit older than the head: the files
    it holds and the merge commits of the answer's PRs that it contains."""

    files: at_commit.FilesAt
    merges: set[str]


async def pin(org: str, ns: str, sha: str, *, op: str, limit_s: float) -> at_commit.AtCommit | None:
    """The block's `at_commit`, None for '': resolved as `code.test_gate` resolves it, with
    the same refusals. Placing it takes at most `limit_s`, what the block's wall leaves;
    past that it raises TimeoutError, which the op notes as `lead_at_commit_deadline`,
    serving no block, never the head's."""
    from server.code.store.index import CodeRepo

    if not sha:
        return None
    async with asyncio.timeout(max(0.0, limit_s)):
        return await at_commit.resolve(CodeRepo(), org, ns, sha, op=op)


def wall_s(
    op_name: str, started: float, shape: str = LEAD_SHAPE, reserve: float = RESERVE_S
) -> float:
    """Seconds the legs may run: the op's effective budget for `shape`, the one the call is
    priced by (runtime and per-consumer overrides and the deployment multiplier applied),
    less the time the request has spent and `reserve`, what the answer after the legs needs.
    `started` is the handler's monotonic start, the clock when no transport bound the
    request."""
    declared = OP_SHAPE_BUDGETS_P99_MS[op_name][shape]
    budget_s = effective_budget_ms(op_name, declared) / 1000.0
    spent = max(request_work.age_s(), time.monotonic() - started)
    return max(0.0, budget_s - spent - reserve)


def callers_entry(out: Any, view: View | None = None) -> dict[str, Any]:
    """The compact callers answer from a code.callers output: call sites, their files, the
    ones reached through an override and the dispatch seeds walked, then the first sites,
    those reached through dispatch first and registrations last. With `view`, the sites in
    files the commit holds."""
    if out.ambiguous:
        return {"unread": "ambiguous"}
    edges = list(out.edges)
    dropped = 0
    if view is not None:
        kept = [e for e in edges if view.files.present(e.path)]
        dropped, edges = len(edges) - len(kept), kept
    through = [e for e in edges if e.via_override]
    ordered = sorted(edges, key=lambda e: (not e.via_override, e.via == "registration"))
    entry: dict[str, Any] = {"count": len(edges), "files": len({e.path for e in edges})}
    if through:
        entry["through_overrides"] = len(through)
    if out.dispatch_seeds:
        entry["dispatch"] = [str(s.get("symbol") or "") for s in out.dispatch_seeds[:LEAD_ROWS]]
    entry["top"] = [_edge_row(e, view) for e in ordered[:LEAD_ROWS]]
    if out.truncated:
        entry["truncated"] = True
    if view is not None:
        entry["dropped"] = dropped
    entry["epistemic"] = out.epistemic
    return entry


def _edge_row(e: Any, view: View | None = None) -> dict[str, Any]:
    row: dict[str, Any] = {"path": e.path, "line": e.line, "caller": e.from_symbol}
    if view is not None and e.path in view.files.changed:
        row[at_commit.CHANGED] = True
    if e.via_override:
        row["via_override"] = e.via_override
    if e.via:
        row["via"] = e.via
    return row


def measured_state(measured: dict[str, Any]) -> str:
    """`executed` when a verified coverage run executed the definition's lines; `unexecuted`
    when a verified run at the index head measured its file and executed none of them (the
    rule code.coverage_claim's `uncovered` reads); '' with no such run."""
    if measured.get("executed"):
        return "executed"
    if (
        measured.get("measured")
        and measured.get("run_current")
        and measured.get("freshness") == "verified"
    ):
        return "unexecuted"
    return ""


def tested_entry(out: Any, view: View | None = None) -> dict[str, Any]:
    """The compact coverage answer from a code.coverage_claim output. With `view`, the
    tests whose files the commit holds: `tests` less the ones left out (`truncated` when
    some were never read), the op's verdict (`claim_verdict`, with the head's run never
    current, and a control a test proved only when the commit holds one that does) and
    strongest tier over those kept, `unknown` when it left out every test read (the head's
    links cannot show that no test the commit held reached the definition), and no
    `measured`."""
    if view is None:
        entry: dict[str, Any] = {"verdict": out.verdict, "tests": out.tests_total}
        if out.strongest_tier:
            entry["strongest_tier"] = out.strongest_tier
        if state := measured_state(out.measured):
            entry["measured"] = state
        entry["top"] = [_test_row(t) for t in out.tests[:LEAD_ROWS]]
        return entry
    tests = view.files.flag(view.files.kept(out.tests, "test_path"), "test_path")
    dropped = len(out.tests) - len(tests)
    if dropped and not tests:
        verdict = UNKNOWN
    else:
        # the run is the head's: it never makes the definition unexecuted at the commit
        measured = {**out.measured, "run_current": False} if out.measured else {}
        control_ok = bool(out.control.get("ok"))
        if out.control.get("via") == "unit_tests":
            from server.code.app.coverage import unit_control

            # the head's control was a test reaching the definition: one the commit holds
            control_ok = unit_control(tests)
        verdict = claim_verdict(tests, control_ok=control_ok, measured=measured)
    entry = {"verdict": verdict, "tests": max(0, out.tests_total - dropped)}
    if out.tests_total > len(out.tests):
        # tests past the rows read were never checked at the commit: `tests` is a ceiling
        entry["truncated"] = True
    if tier := strongest([row_tier(t) for t in tests]):
        entry["strongest_tier"] = tier
    entry["top"] = [_test_row(t) for t in tests[:LEAD_ROWS]]
    entry["dropped"] = dropped
    return entry


def _test_row(t: dict[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = {
        "test_path": str(t.get("test_path") or ""),
        "tier": str(t.get("tier") or ""),
    }
    if t.get(at_commit.CHANGED):
        row[at_commit.CHANGED] = True
    return row


def changed_entry(out: Any, view: View | None = None) -> dict[str, Any]:
    """The compact history answer from a code.symbol_history output: the PRs that touched
    the definition (`level: function` when the tracker read the diffs, `file` otherwise),
    fixes and reverts among them, and the newest PRs, those that name it first. A PR whose
    diff the tracker read and found not naming the definition is left out. With `view`, the
    PRs of the op's window the commit holds, `dropped` the others, and `truncated` when the
    window is full and held a later one."""
    if out.ambiguous:
        return {"unread": "ambiguous"}
    if "symbol_unresolved" in out.causes:
        return {"unread": "unresolved"}
    rows = [p for p in out.prs if p.get("touches_symbol") != "false"]
    level = "function" if out.tracker_namespace and not out.tracker_unavailable else "file"
    if view is None:
        summary = out.summary
        entry: dict[str, Any] = {"prs": int(summary.get("prs_total") or 0), "level": level}
        counts = {
            "fixes": int(summary.get("fix_prs") or 0),
            "reverts": int(summary.get("reverts") or 0),
        }
    else:
        # counted as the op's summary counts them: a revert is not also a fix
        kept = [p for p in rows if _merged_by(p, view.merges)]
        entry = {"prs": len(kept), "level": level, "dropped": len(rows) - len(kept)}
        if len(out.prs) >= PR_WINDOW and any(not _merged_by(p, view.merges) for p in out.prs):
            # later PRs filled the window: ones the commit holds were never read
            entry["truncated"] = True
        rows = kept
        counts = {
            "fixes": sum(1 for p in rows if p.get("is_fix") and not p.get("is_revert")),
            "reverts": sum(1 for p in rows if p.get("is_revert")),
        }
    entry.update({k: n for k, n in counts.items() if n})
    rows.sort(key=lambda p: p.get("touches_symbol") not in ("true", "named"))
    entry["top"] = [_pr_row(p) for p in rows[:LEAD_ROWS]]
    return entry


def _merged_by(p: dict[str, Any], merges: set[str]) -> bool:
    """Whether the commit contains the PR's merge commit; a PR with none recorded, or one
    the mirror lacks, is left out."""
    return str(p.get("merge_sha") or "") in merges


def _pr_row(p: dict[str, Any]) -> dict[str, Any]:
    row: dict[str, Any] = {
        "pr_number": int(p.get("pr_number") or 0),
        "title": str(p.get("title") or "")[:_TITLE_CHARS],
        "merged_at": str(p.get("merged_at") or "")[:10],
    }
    if p.get("touches_symbol") in ("true", "named"):
        row["touches_symbol"] = p["touches_symbol"]
    for flag in ("is_fix", "is_revert"):
        if p.get(flag):
            row[flag] = True
    return row


def _walked_by_location(row: dict[str, Any], rows: list[dict[str, Any]]) -> bool:
    """Whether the callers leg asks for `row` by its location, which seeds every id the
    location read gives it (`walk_ids`: both tiers' ids, an overload's lent compiler ids),
    where its symbol id seeds one. Only for a row read with its revisions
    (`extent_commit`), whose tiers were joined at one commit or by the location read, so
    its location reads it back; a read without revisions can join one definition's
    compiler row to another's parser row. Not when another of `rows` in its file spans its
    first line: that location would seed the enclosing definition too."""
    line = int(row.get("start_line") or 0)
    if not line or "extent_commit" not in row or len(walk_ids(row)) < 2:
        return False
    return not any(
        r is not row
        and r.get("path") == row.get("path")
        and int(r.get("start_line") or 0) <= line <= int(r.get("end_line") or 0)
        for r in rows
    )


def _by_walk(d: dict[str, Any]) -> dict[str, Any]:
    """The seed of a walk: the definition's location (`_walked_by_location`), else
    `_by_id`."""
    return {"name": d["location"]} if d.get("location") else _by_id(d)


def _by_id(d: dict[str, Any]) -> dict[str, Any]:
    """The seed of a leg whose op takes a symbol id: the id when the row had one, so the
    op reads that definition instead of resolving the name again."""
    return {"symbol_id": d["symbol_id"]} if d["symbol_id"] else {"name": d["symbol"]}


# a leg's query fields for a definition, and whether the block answers below the head
Query = Callable[[dict[str, Any], bool], dict[str, Any]]
# code.coverage_claim's largest `limit`.
# not a setting: the op's own input bound
_TESTS_AT_COMMIT = 100
# leg -> (op, its query fields for a definition, the compact answer of its output), in
# the order the block lists them.
LEGS: dict[str, tuple[str, Query, Callable[[Any, View | None], dict[str, Any]]]] = {
    "callers": (
        "code.callers",
        lambda d, past: {**_by_walk(d), "depth": 1, "max_nodes": _CALLER_NODES},
        callers_entry,
    ),
    "tested": (
        "code.coverage_claim",
        # at the op's default `limit`: the op reads three times it per evidence class and
        # counts `tests` over what it read, so a smaller one would undercount. At an older
        # commit at its largest, so the files checked there are most of those it found.
        lambda d, past: {"symbol": d["symbol"], **({"limit": _TESTS_AT_COMMIT} if past else {})},
        tested_entry,
    ),
    "changed_by": (
        "code.symbol_history",
        # every PR of the op's window: `prs` counts those of them that touch the
        # definition, and the newest may not
        lambda d, past: {**_by_id(d), "limit": PR_WINDOW},
        changed_entry,
    ),
}


def _ops() -> dict[str, tuple[Any, Callable[[Any], Awaitable[Any]]]]:
    """op -> (input model, handler) for the legs. code.callers runs no check for the
    repository groups not searched: the compact entry carries no cause that would name
    one, and the check's reads would share the legs' claim and wall."""
    from server.code.api.models_history import CodeSymbolHistoryInput
    from server.code.api.models_symbol import CodeCallersInput
    from server.code.api.models_testing import CodeCoverageClaimInput
    from server.code.app.coverage import handle_code_coverage_claim
    from server.code.app.symbol import handle_code_callers
    from server.code.app.symbol_history import handle_code_symbol_history

    return {
        "code.callers": (
            CodeCallersInput,
            functools.partial(handle_code_callers, check_unsearched=False),
        ),
        "code.coverage_claim": (CodeCoverageClaimInput, handle_code_coverage_claim),
        "code.symbol_history": (CodeSymbolHistoryInput, handle_code_symbol_history),
    }


async def _policy(op: str, query: Any) -> bool:
    """The history policy gate the transports run before `op`'s handler, on the leg's
    identity: False when an enforcing rule denies. The deny is returned, not raised: the
    gate is shielded and may end after the wall cancelled its leg, when nothing awaits it
    (`asyncio.shield` drops its callback once the outer wait is done), and an exception
    there would be left unretrieved."""
    from server.identity.app.policy_gate import PolicyForbiddenError, gate
    from server.operations.registry import OPERATIONS_BY_NAME

    identity = {
        "org": query.org or "-",
        "namespace": query.namespace or "-",
        "agent": query.agent or "-",
        "user_id": query.user_id or "-",
        "session_id": "-",
    }
    raw_args = query.model_dump(exclude_defaults=True)
    try:
        await gate(
            OPERATIONS_BY_NAME[op], identity, raw_args, request_id=request_id_var.get() or ""
        )
    except PolicyForbiddenError:
        return False
    return True


def _leg_paths(name: str, out: Any) -> list[str]:
    """The files a leg's answer names, which an older commit is checked for."""
    if name == "callers":
        return [str(e.path) for e in out.edges]
    if name == "tested":
        return [str(t.get("test_path") or "") for t in out.tests]
    return []


def _merge_shas(name: str, out: Any) -> list[str]:
    """The merge commits of the PRs a history answer lists, which an older commit is checked
    for."""
    return [str(p.get("merge_sha") or "") for p in out.prs] if name == "changed_by" else []


async def _leg(
    name: str,
    base: dict[str, Any],
    d: dict[str, Any],
    claim: ch.BestEffortClaim,
    pin: at_commit.AtCommit | None = None,
) -> dict[str, Any]:
    op, fields, compact = LEGS[name]
    model, handler = _ops()[op]
    try:
        query = model(**base, **fields(d, pin is not None and pin.past))
    except ValidationError as e:
        if all(err["type"] == "string_too_long" for err in e.errors()):
            # a name past the op's own bound, which the op refuses too: a known limit
            return {"unread": "unresolved"}
        raise
    with code_span(f"lead.{name}"):
        # the leg's spans report into a wall of its own, so the op's stage table holds the
        # leg once, as its name
        start_stage_wall()
        try:
            # outside the lane, and to its end if the wall cancels the leg: the gate
            # may flush every request's queued events
            if not await shielded(_policy(op, query), name=f"lead-{name}-policy"):
                return {"unread": "policy"}
            with ch.best_effort(claim):
                out = await handler(query)
        except ch.BusyError:
            return {"unread": "busy"}
        except NotFoundError:
            return {"unread": "unresolved"}
    # An op that swallowed a refused read answers as if the read found nothing (no
    # callers, untested), so its answer is not shown.
    if claim.refused:
        return {"unread": "busy"}
    if name == "callers" and d.get("location") and set(out.seed_symbols) - {d["symbol"]}:
        # the location now holds another name's definition, whose callers are not this one's
        return {"unread": "unresolved"}
    view = None
    if pin is not None and pin.past:
        files, merges = await asyncio.gather(
            at_commit.files_at(pin, _leg_paths(name, out), op=op),
            at_commit.merges_held(pin, _merge_shas(name, out), op=op),
        )
        view = View(files, merges)
    return compact(out, view)


@contextmanager
def _unshaped() -> Iterator[None]:
    """The context the legs start in, which their tasks copy: outside a caller-shaped
    block (code.grep's), since the legs run their ops' own reads, not ones the caller's
    pattern shapes."""
    shaped = ch.caller_shaped_var.set(False)
    try:
        yield
    finally:
        ch.caller_shaped_var.reset(shaped)


def _answer(task: asyncio.Future[dict[str, Any]]) -> tuple[dict[str, Any], str | BaseException]:
    """(the leg's entry, why it did not answer when that is a degradation: the error a
    failed leg raised, which the note shows as a caller may see it, or the `unread` kind;
    else '')."""
    if task.cancelled():
        return {"unread": "deadline"}, ""
    error = task.exception()
    if error is not None:
        logger.info("code lead leg failed", exc_info=error)
        return {"unread": "failed"}, error
    entry = task.result()
    unread = str(entry.get("unread") or "")
    return entry, unread if unread in _DEGRADED else ""


def retrieved(task: asyncio.Future[Any]) -> None:
    # read here, so a leg that raised after its call was cancelled is not logged as lost
    if not task.cancelled():
        task.exception()


def fit(
    lead: list[dict[str, Any]], served_units: list[Any], token_budget: int, spent: int
) -> tuple[list[Any], int]:
    """The block and its tokens when the answer serves its definition (`served`) and the
    block fits what `token_budget` (0 = none) leaves after `spent`: the tokens of the
    definitions served and of the blocks budgeted before it. Else [], withheld whole as the
    uses brief is. The definitions are budgeted first, so the block takes only what they
    leave."""
    lead = served(lead, served_units)
    tokens = estimate_json_tokens(lead) if lead else 0
    if token_budget and spent + tokens > token_budget:
        return [], 0
    return lead, tokens


def served(lead: list[dict[str, Any]], units: list[Any]) -> list[dict[str, Any]]:
    """The block when `units`, the definitions served, hold its definition, else []: the
    legs start with the body reads, before `min_fan_in` and `token_budget` pick them."""
    at = [(e["symbol"], e["path"], e["line"]) for e in lead]
    return lead if any((u.symbol, u.path, u.start_line) in at for u in units) else []


def unread_of(lead: list[dict[str, Any]]) -> str:
    """The legs of `lead` that did not answer, `leg:why` comma-joined in leg order, for the
    trace row and the span; '' when every leg answered."""
    out = []
    for entry in lead:
        for name in LEGS:
            leg = entry.get(name)
            if isinstance(leg, dict) and leg.get("unread"):
                out.append(f"{name}:{leg['unread']}")
    return ",".join(out)


class Block(NamedTuple):
    """The `lead` block's entries, and whether a leg ran: one held a lane slot or ran until
    the wall. Only a block that ran prices its call by the block's shape."""

    entries: list[dict[str, Any]]
    ran: bool


async def definition_leads(
    op_name: str,
    org: str,
    ns: str,
    rows: list[dict[str, Any]],
    *,
    agent: str,
    user_id: str,
    started: float,
    cap_s: float = math.inf,
    shape: str = LEAD_SHAPE,
    reserve: float = RESERVE_S,
    pin: at_commit.AtCommit | None = None,
) -> Block:
    """The block for `rows`: one entry, for their `lead_definition`, with each leg's
    answer; no entry when no leg starts, as on a wall under `MIN_LEG_WALL_S`. The legs
    carry the op's `agent` and `user_id`; `shape` is the budget shape the call is priced
    by; `reserve` is what the answer after the legs needs, and `cap_s` a caller's own
    deadline less it; `pin` the commit the block answers as of. Never raises but on
    cancellation, which cancels every leg, and for a `pin` a shipped index overtook
    while the legs read (`at_commit.confirm`), which refuses the call as a commit that
    does not resolve does."""
    picked = lead_definition(rows)
    wall = min(wall_s(op_name, started, shape, reserve), cap_s)
    if picked is None or wall < MIN_LEG_WALL_S:
        return Block([], ran=False)
    base = {
        "org": org,
        "namespace": ns,
        "agent": agent,
        "user_id": user_id,
        "consumer": f"{op_name.removeprefix('code.')}_lead",
    }
    tasks: dict[str, asyncio.Future[dict[str, Any]]] = {}
    deadline = time.monotonic() + wall + _MARGIN_S
    width = asyncio.Semaphore(call_slots())
    claims = {name: ch.BestEffortClaim(_slots(), deadline=deadline, width=width) for name in LEGS}
    with _unshaped():
        for name in LEGS:
            tasks[name] = asyncio.ensure_future(_leg(name, base, picked, claims[name], pin))
            tasks[name].add_done_callback(retrieved)
    try:
        await asyncio.wait(tasks.values(), timeout=wall)
    finally:
        for task in tasks.values():
            task.cancel()
    await asyncio.gather(*tasks.values(), return_exceptions=True)
    await at_commit.confirm(pin, op=op_name)  # the legs have read their last index row
    entry = {k: picked[k] for k in ("symbol", "path", "line")}
    if pin is not None:
        entry["at_commit"] = {"sha": pin.sha, "head": pin.head}
    for name, task in tasks.items():
        entry[name], why = _answer(task)
        if why != "":
            degradations.partial(op_name, f"lead_{name}_unread", why)
    ran = any(c.held for c in claims.values()) or any(t.cancelled() for t in tasks.values())
    return Block([entry], ran)
