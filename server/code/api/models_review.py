"""Change review: code.pr_check (pre-PR duplicate check) and
code.review_brief.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer

from server.code.api.models_common import _CodeIdentity, _drop_unset_overlay, _PrPostImage
from server.tasks.api.models_run import LinkedRun


class CodePrCheckInput(_CodeIdentity):
    """A PR draft asks whether a PR like it already exists. Every field is
    defaulted; the handler raises ValidationError after the gate when
    neither a title, changed paths nor an issue number is given."""

    # The draft's title; its tokens (with the symbols') are matched against PR titles.
    title: str = Field(default="", max_length=500)
    # The draft's description: `Fixes #N` links and `#N` mentions add issues, and its words
    # (template boilerplate stripped) add match tokens.
    body: str = Field(default="", max_length=20000)
    # repository-relative paths the draft changes
    paths: list[str] = Field(default_factory=list, max_length=200)
    # symbols the draft adds or changes (function / class / method names)
    symbols: list[str] = Field(default_factory=list, max_length=100)
    # issues the draft closes, beside the ones its text names (`Fixes #123`, `#123`)
    issues: list[int] = Field(default_factory=list, max_length=10)
    # the PR already opened for this draft: excluded from the candidates
    pr_number: int = Field(default=0, ge=0)
    # At most this many candidates in `items` (1..20).
    top_k: int = Field(default=5, ge=1, le=20)


class CodePrCheckOutput(BaseModel):
    # duplicate_of | related | none — `none` carries no items (open it)
    verdict: str = "none"
    # [{pr_number, state: open|merged|closed, title, author, opened_at, merged_at,
    #   closed_at, relation: duplicate|related, score, evidence: [str], shared_paths,
    #   files_total, linked_issues, labels, found_by: [leg], features}]
    items: list[dict[str, Any]] = Field(default_factory=list)
    # the top candidate sits in the upper related band: a human should look
    undecided: bool = False
    # heuristic (every leg read) | lower_bound (a leg was unavailable) | unavailable
    epistemic: str = "heuristic"
    # The score cut-offs the verdict used: {duplicate, related}.
    thresholds: dict[str, float] = Field(default_factory=dict)
    # rows read per leg, or "unavailable: <reason>"
    legs: dict[str, Any] = Field(default_factory=dict)
    # what the draft became: title_tokens, paths, symbols, issues
    draft: dict[str, Any] = Field(default_factory=dict)
    # Id of this call's trace row; pass it to `code.outcome`.
    trace_run_id: str = ""


# ============================================================
# code.review_brief
# ============================================================


class CodeReviewBriefInput(_CodeIdentity, _PrPostImage):
    """A merged PR's review brief: the point read of what the ingest built at merge —
    touched symbols with callers and fan-in, coverage verdicts, setting facts,
    regression history, blame of the deleted lines, path classes, the tracker record and
    the calibrated risk priors (`jit_risk` and `author_revert_prior`, ranking signals,
    never a gate) — or a build on the first miss, or again for a brief stored at an older
    payload version. `rationale`, read on every call and never stored, lists the
    repository's design decisions and constraints that govern the PR's files. `tier`
    selects sections (trivial: paths + symbols; standard: + tests, settings, history,
    risk, rationale; full: + blame, qa); `sections` narrows further; a positive
    `token_budget` limits the returned rows; `order: reading` adds the served symbol rows
    as steps in call order. `runs` lists the runs linked to the PR that the caller reads,
    with their checks, requirement coverage and decisions."""

    # The PR to brief; 0 = find it by `merge_sha`. Required with `open`. A PR merged
    # after the commit the namespace indexes answers `missing`, as an unknown PR.
    pr_number: int = Field(default=0, ge=0)
    # The PR's merge commit (hex, up to 40 chars); '' = find it by `pr_number`. A commit
    # the indexed head does not contain answers `missing`.
    merge_sha: str = Field(default="", max_length=40, pattern=r"^[0-9a-fA-F]{0,40}$")
    # Serve only these of the tier's sections; empty = every section the tier carries.
    sections: list[
        Literal[
            "paths",
            "symbols",
            "tests",
            "settings",
            "history",
            "blame",
            "qa",
            "risk",
            "do_not_flag",
            "rationale",
        ]
    ] = Field(default_factory=list)

    # Which sections: trivial (paths, symbols), standard (+ tests,
    # settings, history, risk, rationale) or full (+ blame, qa).
    tier: Literal["trivial", "standard", "full"] = "standard"
    # Estimated-token cap on served sections, the reading order's steps included; 0
    # (default) is unlimited. `runs` and the rationale's `run_rows` are outside it.
    token_budget: int = Field(default=0, ge=0)
    # Whether a brief this call builds on a miss is stored for the next reader (the
    # default), and whether a stored brief of an older payload version is rebuilt: a read
    # that does not store serves it as stored. A measurement consumer (`eval-*`, the bench
    # sentinels) never stores, whatever it passes.
    store: bool = True
    # "pr_number or merge_sha" is checked by the handler, not a model validator: the
    # namespace gate answers a refused principal (403/404) before any shape complaint,
    # as the other code reads do.

    # The PR is OPEN — brief its head (`refs/pull/N/head` on the mirror) diffed against
    # its merge-base with the indexed branch, with the post-image overlay on the impact
    # read (added functions are seeds). Keyed by the head: a pushed head is a miss and a
    # rebuild. `merge_sha` is ignored; `pr_number` is required.
    open: bool = False
    # Build an unstored brief whose `history` reads the record as it stood at the PR's merge
    # in the PR ledger, refusing with NOT_IN_LEDGER a PR the ledger does not hold inside
    # the indexed head; false by default, not with `open`.
    history_at_merge: bool = False
    # `stored` (default) serves the symbols section as built; `reading` adds its rows as
    # `sections.symbols.steps` in call order, then the PR's test files, each file's first
    # step with up to 3 decisions and 3 conventions.
    order: Literal["stored", "reading"] = "stored"


class CodeReviewBriefOutput(BaseModel):
    @model_serializer(mode="wrap")
    def _drop_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data = _drop_unset_overlay(handler(self))
        if data.get("order") == "stored":
            data.pop("order")  # the stored order is the default: the answer names no order
        return data

    # The brief's answer, read off its sections before any of them: gaps (act on
    # `verdict_causes`) | no_source_change | nothing_to_check (each source line it
    # changes is in no function and one the brief exempts: a blank line or a C++ `//`,
    # prose or doxygen comment line, with the limits the code-index history page names)
    # | covered_no_gaps (never on a coverage claim that rests on a co-changed test
    # alone), each only when every check it rests on ran in full | unsettled; '' when no
    # brief was found.
    verdict: Literal[
        "", "gaps", "no_source_change", "nothing_to_check", "covered_no_gaps", "unsettled"
    ] = ""
    # Under gaps, the gap names (`uncovered_symbol`, `symbol_with_regressions`,
    # `randomized_setting`, `rationale_check`), then what the brief did not read in full,
    # then the tests, history and settings causes; under unsettled, what was not read in
    # full, or else each check that did not run in full, decide or rest on more than a
    # co-change, as `<section>:<cause>` (`symbols:not_read:46`, `tests:not_claimed:3`,
    # `tests:cooccurrence_only:2`, `rationale:not_requested`).
    verdict_causes: list[str] = Field(default_factory=list)
    # The PR the brief is of (from the stored brief when the request named only `merge_sha`).
    pr_number: int = 0
    # The PR's merge commit; '' on an open brief or when no brief was found.
    merge_sha: str = ""
    # precomputed (the ingest built it) | built (this call built it from the ledger's
    # row) | built_from_mirror (no ledger row; the files, and the title when the tracker
    # record has none, came from the mirror at the named merge commit, else at the
    # first-parent merge for the PR number, and the reviewers from the tracker record) |
    # missing (neither the ledger nor the mirror names the PR, or no mirror to build
    # from)
    source: Literal["precomputed", "built", "built_from_mirror", "missing"] = "missing"
    # what the ledger said: present (this build read its row) | absent (this or the
    # stored build came from the mirror because the ledger had no row) | "" (not
    # consulted: the ingest built the row)
    ledger: Literal["", "present", "absent"] = ""
    # True when this call built the brief and stored it
    stored: bool = False
    # True when a brief was served that its build would store (no read failed, fell back or
    # may come out differently) and the response has no `degraded` entry; a cap or token
    # cut leaves it true
    complete: bool = False
    # A mirror-built brief's disclosure — source, ledger, merge_commit
    # (mirror_first_parent: placed by PR number on the first-parent chain | named_commit:
    # the commit the read or the stored row named), files, title (tracker | mirror),
    # tracker status, reviewers, author, has_test, is_backport_pr; {} for a ledger- or
    # ingest-built brief
    provenance: dict[str, Any] = Field(default_factory=dict)
    # On the wire only for `open: true`. `overlay` true = the brief is of the PR's head
    # (`overlay_head_sha`) against its merge-base (`overlay_base_sha` in the payload's
    # `base_sha`); `overlay_note` names why it could not be or what its overlay did not
    # fully read (see the field).
    # `merge_sha` is '' on an open brief.
    overlay: bool = False
    # The open PR's head the brief was read or built at; '' when the mirror lacks it.
    overlay_head_sha: str = ""
    # Functions the open PR adds (the symbols section's `via: added` rows).
    overlay_added: int = 0
    # With no brief: why (`head_not_in_mirror`, `no_merge_base`, `no_repo_entry`, a mirror
    # gap such as `no_git_mirror: ...` or `no_git_history: ...`, or `error` for a failed
    # read of the head, the branch tip or the merge base, which `degraded` names), or ''
    # when the head was read and no brief was built from it. With a brief: '', why its
    # overlay was off (the same reasons, or `error` when a failed mirror or store read or a
    # load that raised turned it off), or how many changed files the overlay did not fully
    # read, and `head moved: <12-character sha prefix>` when it parsed a later push than
    # the brief's diff.
    overlay_note: str = ""
    # The tier served.
    tier: str = "standard"
    # When the brief was built (ISO-8601 UTC); '' when `source` is missing.
    built_at: str = ""
    # The fast-tier watermark the brief was built against; '' when it was unread.
    indexed_commit: str = ""
    # How long building the brief took, in milliseconds (at build time, not this call).
    build_ms: int = 0
    # Estimated tokens of the sections served.
    tokens_used: int = 0
    # The budget the sections were cut to: the request's, else the tier's.
    token_budget: int = 0
    # one-bit answers read off the section verdicts: test_only,
    # symbol_with_regressions, uncovered_symbol, randomized_setting,
    # deleted_lines_blamed
    decisions: dict[str, bool] = Field(default_factory=dict)
    # name -> {status, verdict, epistemic, causes, rows, rows_total, tokens, truncated};
    # `rows_total` counts every row, of which `paths` stores the first 200; `failed` names
    # the reads of a section that raised, or the PR's diff when the brief needed it and did
    # not read it (`paths`), among its causes except the advice reads (`code.test_home`,
    # `code.test_gate`). `symbols` adds `not_read`, the touched definitions it did not read
    # ([{path, definitions_left_out, definitions: [[qualified_name, start_line], ...]}]; a
    # budget drops `definitions` and counts each row it trims in its file's group, adding a
    # group without `definitions` for a file not there yet), `collapsed` ({registration |
    # factory | constructor | one_line: count}) for the wiring the PR adds that it lists as
    # counts, not rows, and marks a function an open PR's overlay adds `via: added`. With
    # `order: reading`, `symbols` adds `order: reading`, `steps` ([{step, kind: symbol |
    # test, path, qualified_name, start_line, end_line (0: unknown), depth, role: entry |
    # callee | test, called_by, decisions: [CodeDecisionRef], conventions: [{rule,
    # verdict, line}]}], over the rows served; a file's decisions and conventions are on its
    # first step only) and `reading_causes` (what the order did not read or serve:
    # `ids_unread`, `edges_unread`, `edges_cut`, `conventions_timed_out`,
    # `conventions_failed`, `conventions_unknown:<n>`, `decisions_unread`,
    # `decisions_paths_left:<n>`, `not_ordered:<n>`, `step_refs_cut:<n>`, `steps_cut:<n>`);
    # its `tokens` and `tokens_used` count the steps, which a positive `token_budget`
    # covers. `rationale` adds `run_rows`: the decisions of `runs`, newest first within a
    # run, as [CodeDecisionRef] with `via: run`, leaving out a (namespace, key) its served
    # `rows` (the trunk code namespace) or an earlier run row cite, at most
    # `code_review_brief_rationale_rows`; its verdict does not read them, and neither its
    # `tokens` nor a `token_budget` counts them.
    sections: dict[str, dict[str, Any]] = Field(default_factory=dict)
    # Id of this call's trace row; pass it to `code.outcome`.
    trace_run_id: str = ""
    # The order the symbols section was served in: `reading` when the request asked for it
    # and the section was served (its `steps`), else `stored`, which is left off the wire.
    order: Literal["stored", "reading"] = "stored"
    # The runs linked to the PR (by the run naming it, a `Loom-Run:` trailer, its branch or
    # its head) in namespaces the caller reads, ordered by start, at most 10: each with its
    # summary, its requirements and whether checks cover them, its check results and its
    # 10 newest decisions. Empty when no brief was found, for a token narrowed below the
    # namespace, for a namespace with no repository configured, and when the read failed
    # (`degraded` names `runs_unread`).
    runs: list[LinkedRun] = Field(default_factory=list)
