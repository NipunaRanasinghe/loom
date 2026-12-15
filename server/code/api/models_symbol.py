"""code.symbol, code.callers / code.callees and code.impact: the definition
lookup and the call graph around it, with the edge and candidate-site wire rows.
"""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    SerializerFunctionWrapHandler,
    StringConstraints,
    field_validator,
    model_serializer,
    model_validator,
)

from server.code.api.models_common import (
    _CodeIdentity,
    _drop_empty_lessons,
    _drop_empty_presence_keys,
    _drop_unfired_symbol_blocks,
    _drop_unset_overlay,
    _drop_unset_resolved_by,
    _drop_unset_symbol_context,
    _lead_first,
    _lead_namespaces,
    _LessonsOut,
    _NamedNamespace,
    _PrPostImage,
    _ResultLessons,
    _trim_namespaces,
)
from server.code.api.models_grep import GrepText
from server.code.api.models_repo_groups import CrossRepoBlock
from server.code.domain.units import CodeUnit
from server.operations.base import MCP_HIDDEN

EDIT_TEST_CONTEXT_LINES = 10
# An edit-context batch reads at most this many names, files, git diffs and caller lessons
# at once, and the read sources of this many targets that bring new definitions at a time;
# exact clue batching shares it.
# not a setting: the request schema's `names` limit, and `DIFF_NAMES_LISTED` derives from it.
EDIT_CONTEXT_MAX_NAMES = 8
EDIT_NAME_CHARS = 1024  # the longest name or `path:line` code.edit_context takes
# not a setting: bounds a response field, 32 calls' worth of names, so no diff answers
# with more than about 256 KB of them; `names_not_listed` counts the rest.
DIFF_NAMES_LISTED = 32 * EDIT_CONTEXT_MAX_NAMES
_EditName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=EDIT_NAME_CHARS)
]


class CodeEditContextInput(_CodeIdentity, _ResultLessons):
    name: str = Field(
        default="",
        description="Name, path:symbol, path:line, or file with clues.",
    )
    clues: list[GrepText] = Field(
        default_factory=list,
        max_length=255,
        description="Text fragments or exact declarations.",
    )
    names: list[_EditName] = Field(
        default_factory=list,
        max_length=EDIT_CONTEXT_MAX_NAMES,
        description="Exact names or locations.",
    )
    include_related_source: bool = Field(
        default=True,
        description="Set false after reading extra bodies.",
    )
    # A commit (4 to 40 hex chars) the `path:line` and `path:symbol` names are read at,
    # such as a merged PR's merge commit: each is answered at the indexed head, its file
    # through renames and its line through the changes since (`at_commit` on the output).
    # '' is the indexed head. Below the head a name gives the file's full repository path.
    # A commit the mirror cannot place inside the indexed head, or one that holds no file
    # at a named path, is refused (422), and so is `at_commit` with `clues`; a mirror not
    # ready yet answers 503.
    at_commit: str = Field(
        default="",
        max_length=40,
        pattern=r"^([0-9a-fA-F]{4,40})?$",
        json_schema_extra=MCP_HIDDEN,
    )
    # A unified diff (at most 200,000 chars) in place of `names`: the call takes the runs of
    # changed lines in the first `code_edit_context_diff_reads` files, answers the first
    # `code_edit_context_diff_reads` definitions they reach, and lists in `names_not_read`,
    # up to 256, each definition it did not read by its first run and each run of a later
    # file. Each run is named `path:line` by the file's old path and line, on the revision
    # the index holds or at `at_commit` (for a merged PR's diff, its merge base);
    # docs/features/code-index/operations.md gives the bounds and the files that name no
    # line. Not with `name`, `names` or `clues`.
    diff: str = Field(default="", max_length=200_000, json_schema_extra=MCP_HIDDEN)
    # Estimated-token cap on the definitions and candidates of a `diff` or `names`, but
    # the first read is answered whatever its size; 0 (default) is no cap. The names past
    # the cap are listed in `names_not_read`. Not with `name` or `clues`.
    token_budget: int = Field(default=0, ge=0, json_schema_extra=MCP_HIDDEN)


# ============================================================
# code.symbol
# ============================================================


class CodeSymbolInput(_NamedNamespace):
    # bare, qualified, or partially qualified name — or `path:line` / `path:symbol`
    # ("src/Foo.cpp:123"), which resolves to the innermost function
    # containing that line: a grep hit or review comment becomes the whole
    # function in one call.
    name: str = Field(
        default="",
        description="Definition name, path:line, or path:symbol. A filename constrains the lookup.",
    )
    # An index symbol id (a definition's `unit_id`, an edge's `*_symbol_id`); when set it
    # wins over `name` and resolves exactly that definition.
    symbol_id: str = ""
    # An unavailable complete body is disclosed with an outline or source pointer.
    include_body: bool = Field(
        default=True,
        description="Include retained implementation source when available; "
        "false returns metadata.",
    )
    # Attach `recent_prs` (merged PRs over the definitions' paths) to the first definition.
    include_history: bool = True
    # Attach `examples` (call sites that use the symbol) to the first definition.
    include_examples: bool = True
    test_examples_only: bool = Field(
        default=False,
        description="Restrict usage examples to indexed tests.",
    )
    example_context_lines: int = Field(
        default=0,
        ge=0,
        le=20,
        description="Retained source lines on each side of a usage example. Use 0 to omit text.",
    )
    # Attach `lessons` to the first definition: the memories linked to the symbol from
    # `lesson_namespaces` (over MCP the caller's memory home by default) and the
    # repository's team namespace, each with its `code_state` (`fresh`, `moved`, or
    # `changed` when this branch's body differs from the one the memory was written
    # against), `rev` (the first 12 characters of the commit its link was anchored at),
    # `first_written` (the day it was first written) and, when the memory was written
    # against another path or symbol than the definition has now, `code_moved`: where it
    # is (`path`, `symbol`, `start_line`, `end_line`) and what the memory's text still
    # calls it (`was_path`, `was_symbol`).
    # `lessons_unread: true` when the read, or one matched member's, failed or ran
    # past its bound; the lessons then served may be incomplete.
    include_lessons: bool = True
    # The memory namespaces whose linked memories `lessons` reads besides the repository's
    # team rules (over MCP the caller's memory home by default); one the caller cannot
    # read is skipped.
    lesson_namespaces: list[str] = Field(default_factory=list, max_length=4)
    # Estimated-token cap for definitions, `uses_brief` and the `lead` block; 0 (default)
    # is unlimited.
    token_budget: int = Field(default=0, ge=0)
    # Definitions carry `fan_in` when the weekly stats are enabled; min_fan_in drops the
    # rest, sort_by='fan_in' puts the most-called definition of an overloaded/ambiguous
    # name first.
    min_fan_in: int = Field(default=0, ge=0)
    # `score` keeps the resolver's order; `fan_in` puts the most-called definition first.
    sort_by: Literal["score", "fan_in"] = "score"
    # `uses=true` returns the definition AND the lines that mention its bare name — what
    # a separate code.grep on the name would return, read beside the definition from the
    # same chunk index — minus the definition's own span(s). A qualified name greps its
    # bare tail. `uses_limit` caps the list (the chunk over-fetch is 3× the cap, the
    # same shape code.grep uses); `uses_truncated` says when the cap held. `uses_brief:
    # true` makes a lookup that resolves to ONE definition carry a compact `uses`
    # block: {count, files, top: [{path, line, caller, tier, confidence}] (<= 8),
    # truncated, epistemic}, built from the live call edges into it and the declined
    # sites named like it, budgeted before the bodies (`uses_tokens`). A hub (fan-in at
    # or above `code_symbol_uses_hub_fan_in`, or a capped read) is {count_floor,
    # skipped: "hub"}. `uses: true` returns the full list and takes precedence.
    uses: bool | None = None
    # At most this many `uses` lines (1–200) when `uses` is true.
    uses_limit: int = Field(default=50, ge=1, le=200)
    # Serve the compact `uses` block when the lookup resolves to one definition;
    # ignored when `uses` is true.
    uses_brief: bool = Field(
        default=False,
        description="Include a compact caller summary when one definition resolves.",
    )
    # When several definitions match, rank them by the change at hand — the files in
    # `near_paths` (<= 20) or the merged PR's file list for `pr_number` from the ledger:
    # same file, same directory, co-change in code_pr_history, then path distance.
    # Ranking only; every definition stays in the list; `picked_by` names the key that
    # decided. Neither set: no ranking by context and no `picked_by` on the wire.
    near_paths: list[str] = Field(default_factory=list, max_length=20)
    # A merged PR whose file list (from the PR ledger) ranks several matching
    # definitions; 0 = no PR ranking.
    pr_number: int = Field(default=0, ge=0)
    # Presence on several namespaces: `presence: true` runs the resolve once per entry
    # of `namespaces` (at most 8; `namespace`, when set and absent, leads the list;
    # unset list = the addressed namespace alone), concurrently under
    # `code_search_fanout_timeout_ms`, every entry authorized at VIEWER first (one
    # refusal refuses the request). The answer is `presence`: per namespace present /
    # absent / unknown with the definition's path and span, plus `summary`;
    # `definitions` is empty. Bodies and enrichment are not read. The
    # release-containment question ("is X on 26.4?") in one call instead of one per
    # branch. `namespaces` without `presence` is refused: the rank interleave is
    # code.search's shape, not a definition lookup's.
    namespaces: list[str] = Field(default_factory=list, max_length=8)
    # A repository group (code.repo_group.list), with `presence` only: every indexed
    # member, all of which the caller must read, up to 16 members. Exclusive with
    # `namespaces`; `namespace`, when set, must be one of them.
    repo_group: str = ""
    # Answer per namespace in `namespaces` whether the definition is there (the
    # `presence` / `summary` blocks) instead of returning definitions.
    presence: bool = False
    # The neighbours graph block for the resolved definitions themselves —
    # k callers, callees, tests and citing documents per definition, in the
    # same call. None = off.
    neighbours: bool | None = None
    # How many callers, callees, tests and citing documents (each) the `neighbours`
    # block lists per definition.
    neighbour_k: int = Field(default=5, ge=1, le=20)
    lead: bool = Field(
        default=True,
        description="Lead with the first definition's callers through overrides, test "
        "coverage and changing PRs; default true.",
        json_schema_extra=MCP_HIDDEN,
    )
    # A commit (4 to 40 hex chars) the `lead` block answers as of, such as the merge commit
    # of the reviewed PR: the PRs whose merge it contains, and the tests and callers in
    # files it holds; '' is the indexed head. Read only with `lead`. A commit the mirror
    # cannot place inside the indexed head is refused (422), and a mirror not ready yet
    # answers 503.
    at_commit: str = Field(
        default="",
        max_length=40,
        pattern=r"^([0-9a-fA-F]{4,40})?$",
        json_schema_extra=MCP_HIDDEN,
    )

    @field_validator("namespaces")
    @classmethod
    def _namespaces_trimmed_and_unique(cls, v: list[str]) -> list[str]:
        return _trim_namespaces(v)

    @model_validator(mode="after")
    def _presence_owns_the_list(self) -> CodeSymbolInput:
        if self.namespaces and not self.presence:
            raise ValueError(
                "namespaces on code.symbol requires presence: true — a ranked merge "
                "across namespaces is code.search's shape"
            )
        self.namespaces = _lead_namespaces(self.namespace, self.namespaces)
        return self


class CodeEditContextTarget(BaseModel):
    @model_serializer(mode="wrap")
    def _drop_unset_picked_by(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if not data.get("picked_by"):
            data.pop("picked_by", None)
        return data

    name: str
    status: Literal["resolved", "ambiguous", "dependency", "not_found"]
    # Zero-based offsets into the shared response definitions, in resolver order.
    definition_indices: list[int] = Field(default_factory=list)
    # Near misses of a name that resolved nothing, or the name's other definitions
    # ({path, qualified_name, start_line}, no body) when `picked_by` is set.
    candidates: list[dict[str, Any]] = Field(default_factory=list)
    resolved_by: str = ""
    presence: list[dict[str, Any]] = Field(default_factory=list)
    hierarchy: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    documented_in: list[dict[str, Any]] = Field(default_factory=list)
    trace_run_id: str = ""
    # same_file | same_dir when the files of the batch's other names placed this bare
    # name on one of several definitions. "" and off the wire otherwise.
    picked_by: str = ""


class CodeEditReadSite(BaseModel):
    path: str
    symbol: str
    line: int


class CodeEditReadSource(BaseModel):
    # A member resolved from the receiver's declared type, with retained source.
    qualified_name: str
    path: str
    start_line: int
    end_line: int
    commit: str
    body: str
    sites: list[CodeEditReadSite]


class CodeSymbolOutput(BaseModel):
    @model_serializer(mode="wrap")
    def _drop_empty_presence(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # presence / summary (and the other optional blocks) ride only when
        # their mode fired, so a plain lookup's payload carries none of them
        data = _drop_unfired_symbol_blocks(
            _drop_unset_symbol_context(_drop_empty_presence_keys(handler(self)))
        )
        if not data.get("lessons_left_out"):
            data.pop("lessons_left_out", None)
        if not data.get("edit_targets"):
            data.pop("edit_targets", None)
        if not data.get("read_sources"):
            data.pop("read_sources", None)
        if not data.get("at_commit"):
            data.pop("at_commit", None)
        if not data.get("names_not_read"):
            data.pop("names_not_read", None)
        if not data.get("names_not_listed"):
            data.pop("names_not_listed", None)
        return _lead_first(data)

    # code.symbol only (code.edit_context never reads it), first on the wire: for the
    # first function, method, class or type definition outside test files and documents,
    # what a text search cannot answer. {symbol, path, line, callers, tested, changed_by}:
    # `callers` {count, files, through_overrides, dispatch, top: [{path, line, caller,
    # via_override, via}] (<= 3), truncated, epistemic} is code.callers one hop across
    # virtual dispatch; `tested` {verdict, tests, strongest_tier, measured: executed |
    # unexecuted, top: [{test_path, tier}]} is code.coverage_claim; `changed_by` {prs,
    # level: function | file, fixes, reverts, top: [{pr_number, title, merged_at,
    # touches_symbol, is_fix, is_revert}]} is code.symbol_history. A leg that did not
    # answer is {unread: deadline | busy | failed | policy | ambiguous | unresolved}.
    # With `at_commit` the entry carries `at_commit: {sha, head}`; below the head each leg
    # also carries `dropped`; `changed_by` and `tested` carry `truncated` when they could
    # not check everything, and a kept `top` row of `callers` or `tested` whose file differs
    # carries `changed_since_at`.
    # Absent when `lead` is false, no definition qualifies, the answer does not serve it,
    # no time is left to start a leg, or the block does not fit what the uses brief and
    # the definitions leave of `token_budget`.
    lead: list[dict[str, Any]] = Field(default_factory=list)
    # Up to 10 name matches, or the members matched by file clues, fitted to
    # `token_budget`. Empty when only candidates or presence were found.
    definitions: list[CodeUnit]
    # Whole linked lessons omitted to preserve definitions within an explicit request budget.
    # Absent when none were omitted; the deployment lesson budget is applied separately.
    lessons_left_out: int = 0
    # True when the served definitions carry more than one distinct name/signature pair,
    # not counting, for a `path:line`, a definition around another one in the same file.
    ambiguous: bool = False
    # For a class / struct / interface / enum / trait definition or a Swift extension, its
    # type hierarchy from the `inherits` edges of both tiers, folded by qualified name:
    # {"supertypes": [...], "subtypes": [...]} of {symbol, kind, via (extends | implements),
    # tier, confidence, path, line}. Absent for functions and when the seed has no hierarchy
    # edge.
    hierarchy: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    # Source pointers when nothing resolved, or other hits outside a file-clue target.
    candidates: list[dict[str, Any]] = Field(default_factory=list)
    # Estimated tokens of the answer: lead, definitions, uses, cited documents,
    # neighbours and hierarchy blocks together.
    tokens_returned: int = 0
    # Id of this call's trace row; pass it to `code.outcome`. Empty when no trace
    # row was written (a miss or a presence answer).
    trace_run_id: str = ""
    # The lines mentioning the symbol's bare name for `uses: true`, or the compact block
    # of `uses_brief`; off the wire when no uses read answered, so an empty list says
    # the read found no line. A line is {path, line, text, scope, scope_start_line,
    # scope_end_line, kind}, path/line ordered, the definition span(s) excluded; `kind`
    # is a lexical label of the LINE — `code`, `comment`, `include` — not of the use.
    # The block, for one definition, is {count, files, top, truncated, epistemic}, with a
    # `note` when its read did not answer, or {count_floor, skipped: "hub", epistemic};
    # `uses_tokens` is what it cost out of token_budget (0 and off the wire when no block
    # was built).
    uses: list[dict[str, Any]] | dict[str, Any] | None = None
    # True when `uses_limit` shortened the list or the token cap withheld `uses_brief`.
    uses_truncated: bool = False
    # Why a requested `uses` is off the wire beside a resolved definition:
    # `several_definitions` (`uses_brief` lists the uses of one definition), `read_failed`
    # or `unsearchable_name` (a one-character or lambda name). A block the token cap
    # withheld is `uses_truncated`; "" and off the wire when a read answered, none was
    # asked for, or no definition resolved (the empty `definitions` says so).
    uses_skipped: str = ""
    # Estimated tokens the compact `uses` block cost out of `token_budget`.
    uses_tokens: int = 0
    # Which context key ranked the definitions when `near_paths` / `pr_number` was given
    # — same_file | same_dir | co_change | path_distance | none. "" and off the wire
    # when no context was given.
    picked_by: str = ""
    # Edit context reports `file_clues` or `repository_clues` for literal matches,
    # and `file_argument` or `repository_argument` for recovery from a missing call expression.
    # Empty for an exact symbol name.
    resolved_by: str = ""
    # The document sections that cite the definition (the Markdown lane's `reads` edges)
    # — section qualified name, path, line; at most five distinct sections, first by
    # confidence.
    documented_in: list[dict[str, Any]] = Field(default_factory=list)
    # The neighbours graph block on the definitions (one entry per definition
    # anchor); empty unless `neighbours` ran.
    neighbours: list[dict[str, Any]] = Field(default_factory=list)
    # How many definitions the `neighbours` block was built for; 0 when it is off.
    anchors: int = 0
    # Estimated tokens the `neighbours` block cost (counted in `tokens_returned`).
    neighbour_tokens: int = 0
    # presence=true: one row per requested namespace, in request order — {namespace,
    # verdict: present | absent | unknown, path, start_line, end_line, tier,
    # indexed_commit, index_status, ms, reason, definitions}. `absent` only when the
    # namespace answered with an index behind it (a git_head watermark); `unknown` names
    # why in `reason` (deadline | error:<code> | no_index | shipment_unfinished).
    # `summary` = {present: [...], absent: [...], unknown: [...]}. Both off the wire
    # otherwise.
    presence: list[dict[str, Any]] = Field(default_factory=list)
    # Presence summary: {present, absent, unknown} lists of namespaces; also filled
    # from the entry's `depends_on` namespaces when the name is not defined here.
    summary: dict[str, list[str]] = Field(default_factory=dict)
    # Per-requested-name resolution for batched edit context only. Definitions are shared.
    edit_targets: list[CodeEditContextTarget] = Field(default_factory=list)
    # code.edit_context with `at_commit` below the head: {sha, head, names: [{name,
    # at_head, line_changed_since_at}]} for each name the head reads elsewhere or whose
    # line it rewrote or removed: its file renamed, its line moved, or
    # (`line_changed_since_at`, about the line, not the file) its line rewritten since,
    # which lands it in what replaced it, or removed, which lands it on the line kept
    # before the removal. `at_head` is '' when the head no longer holds the file, or
    # holds it as a submodule or with its type changed between regular file and symlink,
    # whose name is answered not found; in a range with more added and removed files
    # than git's rename limit pairs, a file renamed and edited reads so too. With a `diff`,
    # a run that stands for later runs, of its definition or of a gone file, has a row whose
    # `last` is the last of them. Off the wire otherwise.
    at_commit: dict[str, Any] = Field(default_factory=dict)
    # code.edit_context with a `diff`, or `names` and a `token_budget`: up to 256 names it
    # did not answer, in the diff's or the batch's order, to send as `names`, eight per
    # call, with the same `at_commit` and `token_budget`: one per definition it did not
    # answer, by its first changed line, each run of a file past the ones it took and each
    # run in no definition past `token_budget` (docs/features/code-index/operations.md).
    # Off the wire otherwise.
    names_not_read: list[str] = Field(default_factory=list)
    # code.edit_context with a `diff`: how many names it neither answered nor lists, the
    # runs in no definition past the bound among them; send a smaller diff for them. Off the
    # wire when 0.
    names_not_listed: int = 0
    # Edit context only. Cross-file source for indexed member reads and typed forwarding calls.
    read_sources: list[CodeEditReadSource] | None = None


# ============================================================
# code.callers / code.callees
# ============================================================


class CodeCallersInput(_CodeIdentity, _PrPostImage, _ResultLessons):
    # Bare, qualified or partly qualified name of the seed symbol, or `path:line` for the
    # innermost function containing that line.
    name: str = ""
    # An index symbol id for the seed; wins over `name`.
    symbol_id: str = ""
    # How many hops to walk out from the seed (1–3); 1 = direct callers / callees.
    depth: int = Field(default=1, ge=1, le=3)
    # At most this many edges across all hops (1–500); `truncated` says when it held.
    max_nodes: int = Field(default=200, ge=1, le=500)
    # Drop parser-tier edges below this confidence. Grades: scip 1.0 (compiler
    # resolved); treesitter 1.0 same-file unique definition, 0.8 method of the
    # enclosing class, 0.6 unique match in the repo-wide name table — the grade
    # where a bare `parse`/`check` binds to an unrelated same-named function.
    # 0 (default) keeps every edge; 0.7 keeps compiler + same-file + class
    # edges only. Every returned edge carries its `confidence` regardless.
    min_confidence: float = Field(default=0.0, ge=0.0, le=1.0, json_schema_extra=MCP_HIDDEN)
    # Widen the answer from "what calls it" to "what MAY call it". Callers: the call
    # sites the fast-tier resolver declined that are named like the seed come back as
    # `candidate_sites` — a block apart from `edges`, never merged into it — and, for a
    # virtual method the compiler tier knows, callers of the base declaration and of
    # every override are walked too, each edge tagged `via_override`. Callees: the
    # seed's own declined call sites. Off: neither block is on the wire.
    include_ambiguous: bool | None = None
    # Unset = on; candidates below
    # `candidate_min_confidence` (default the deployment floor, 0.2) are
    # counted in the block's note and not returned. 0 shows every site.
    candidate_min_confidence: float | None = Field(
        default=None, ge=0.0, le=1.0, json_schema_extra=MCP_HIDDEN
    )
    # An OPEN pull request whose head the mirror holds (`refs/pull/N/head`). Its
    # post-image is parsed and merged over the index for this read: a function the PR
    # adds resolves as a seed, and the call sites the PR itself introduces are edges
    # (tier `overlay`). The answer says `overlay: true` and names the head; 0 = the
    # index only.
    pr_number: int = Field(default=0, ge=0)
    # The edge kinds the walk follows — a subset of calls | inherits | overrides |
    # fixture_use | reads | writes. Empty (default) follows them all. `["inherits"]` on
    # a class or interface seed answers "what implements or extends this" in one call,
    # without the constructor calls and method calls that share the seed.
    edge_kinds: list[str] = Field(default_factory=list)
    # A repository group (code.repo_group.list): every indexed member, all of which the
    # caller must read; `namespace` must be a member. code.callers adds `cross_repo`, the
    # callers in the other members through contracts; code.callees refuses it.
    repo_group: str = ""


class CodeEdgeWire(BaseModel):
    @model_serializer(mode="wrap")
    def _drop_empty_via(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        # `via_override` is on the wire only when dispatch put the edge there;
        # `via` only when the caller is a registration function
        data: dict[str, Any] = handler(self)
        if not data.get("via_override"):
            data.pop("via_override", None)
        if not data.get("via"):
            data.pop("via", None)
        return data

    edge_kind: str
    from_symbol: str
    to_symbol: str
    from_symbol_id: str
    to_symbol_id: str
    path: str
    line: int
    tier: str  # scip = compiler-exact; treesitter = name-resolved
    confidence: float
    # Qualified name of the dispatch seed this edge was reached through — the
    # base virtual an override seed binds to, or an override of a base seed —
    # when `include_ambiguous` walked it. "" for a direct edge.
    via_override: str = ""
    # "registration" when the caller is a registration function
    # (`REGISTER_FUNCTION(X)`, `registerAggregateFunctionX`): the class is
    # reached through a registry that constructs it and drives its interface,
    # not through a call site. "" and off the wire otherwise.
    via: str = ""


class CodeCandidateSiteWire(BaseModel):
    """One declined call site that MAY call (callers) or MAY be called by
    (callees) the seed. Not an edge: the resolver did not bind it."""

    path: str
    line: int
    # the enclosing function of the site (callers) / the callee name as
    # written at the site (callees)
    caller: str = ""
    callee_text: str = ""
    # ambiguous_overload | virtual_dispatch | unresolved_name
    reason: str
    # 1/|candidates| floored at 0.1 for an ambiguous site; 0.5 for an
    # unresolved name (the index had no definition of the name when the file
    # was indexed — the seed being the one definition now says something
    # about the table, not about the call)
    confidence: float
    disposition: str
    # how many definitions of the bare name the resolver saw at the site
    candidates: int = 0


class CodeCandidateGroupWire(BaseModel):
    # receiver_scope: the site was written `Scope::name(...)`, key is the
    # written scope; file: an unqualified / member call, key is the path
    # (callers). callee: grouped by the callee name (callees).
    kind: str
    key: str
    n: int
    confidence: float  # max over the group's sites
    sites: list[CodeCandidateSiteWire]


class CodeCandidateSitesWire(BaseModel):
    """The `include_ambiguous` block of code.callers / code.callees. Always `epistemic:
    lower_bound`: these are sites the resolver could not bind, filtered to the seed's
    language and to the qualification the call was written with, minus the sites `edges`
    already hold. `total` counts what passed the filters before `max_nodes` cut the list
    (`truncated`); `read_capped` says the keyed read itself stopped at its row cap, so
    `total` is a floor too."""

    epistemic: str = "lower_bound"
    total: int = 0
    returned: int = 0
    truncated: bool = False
    read_capped: bool = False
    by_reason: dict[str, int] = Field(default_factory=dict)
    groups: list[CodeCandidateGroupWire] = Field(default_factory=list)
    note: str = ""


class CodeCallersOutput(_LessonsOut):
    @model_serializer(mode="wrap")
    def _drop_unrequested_candidates(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        # candidate_sites (without include_ambiguous) and cross_repo (no group to report)
        # are off the wire when unset
        data: dict[str, Any] = handler(self)
        for key in ("candidate_sites", "cross_repo"):
            if data.get(key) is None:
                data.pop(key, None)
        return _drop_empty_lessons(_drop_unset_overlay(_drop_unset_resolved_by(data)))

    # The call-graph edges found, hop by hop; the far end (`from_*` for callers, `to_*`
    # for callees) is the answer. Empty when the seed is ambiguous or nothing was recorded.
    edges: list[CodeEdgeWire]
    # Qualified names of the definitions the walk started from; empty when refused as
    # ambiguous.
    seed_symbols: list[str]
    # On the wire only when `pr_number` was given. `overlay` true = the PR's post-image
    # was merged over the index (edges of tier `overlay` are the PR's own call sites; a
    # seed the PR adds has no index row); `overlay_head_sha` the head parsed;
    # `overlay_added` how many functions the PR adds in its parsed files; `overlay_note`
    # why the overlay is off or how many changed files a live one did not fully read.
    overlay: bool = False
    # The PR head commit whose post-image was parsed; "" when there is no overlay.
    overlay_head_sha: str = ""
    # How many functions the PR adds in its parsed files.
    overlay_added: int = 0
    # Why the overlay is off: `head_not_in_mirror`, `no_merge_base`, `no_repo_entry`, a mirror
    # gap (`no_git_mirror: ...`, `no_git_history: ...`), or `error` when a mirror or store
    # read failed or its load raised, which `degraded` names; when it is on, "" or how many
    # changed files it did not fully read (a file over `code_ingest_max_file_bytes` only when
    # a brief would place its added lines).
    overlay_note: str = ""
    # How a read-side name spelling bound —
    # `anonymous_namespace` (`(anonymous namespace)::` segments stripped) or `tail` (a
    # namespace the definition does not carry dropped; one definition fit), or
    # `registration` when a SQL-level name (`sumMap`, `arrayFold::executeImpl`) bound to
    # the implementing class's methods through its registration statement, or
    # `python_module` for an import spelling of a retained Python name, or
    # `file_symbol` for a name constrained by a filename. "" and off the wire for an exact hit.
    resolved_by: str = ""
    # A bare short name that resolves to many unrelated definitions (setColumns
    # on 60 classes) is not walked: `ambiguous` is set, `candidates` lists the
    # qualified names to pick from, and edges is empty. Qualify the name.
    ambiguous: bool = False
    # With `ambiguous`: up to 20 qualified names to pick from.
    candidates: list[str] = Field(default_factory=list)
    # Virtual dispatch: when the seed is an override, calls in the code go to
    # the BASE declaration, so its callers are included and listed here as
    # {"symbol", "via": "overrides" | "inherits"}. Empty
    # when the seed is not an override or no base could be resolved. With
    # `include_ambiguous` a base seed's overrides join the list as
    # {"symbol", "via": "overridden_by"}.
    dispatch_seeds: list[dict[str, str]] = Field(default_factory=list)
    # Plain-text notes on how the walk ran: dispatch or member folding, the ambiguity
    # refusal, declined call sites, stale compiler-tier files; "" when none apply.
    note: str = ""
    # True when the walk stopped short: `max_nodes` held or a hop's edge read hit its cap.
    truncated: bool = False
    # Epistemic contract: edge counts are FLOORS, never totals. Both tiers
    # miss dynamic dispatch (function pointers, virtual calls bound at
    # runtime), and the treesitter tier drops ambiguous cross-file callers
    # by design. Zero edges means "none recorded", never "none exists".
    counts_floor: bool = True
    # HOW LOW the floor may be (callers direction): call sites in the fast
    # tier's files whose callee is NAMED like the seed but which the resolver
    # declined to bind — `unresolved` (no definition of that name in the
    # index) or `ambiguous` (several same-named definitions, none pinned).
    # Each is a site that MAY call this symbol and is not in `edges`. 0 when
    # none were declined, or when the seed sits in scip-covered files (the
    # compiler tier binds exactly).
    unresolved_calls: int = 0
    # Declined call sites named like the seed with several same-named definitions,
    # none pinned (see `unresolved_calls`).
    ambiguous_calls: int = 0
    # Epistemic envelope. `epistemic` is "exact" when the compiler tier
    # covers every seed file, no call site named like a seed was declined,
    # and no override seed lacks its base — the edges ARE the callers
    # (static dispatch only). Otherwise "lower_bound", and `causes` says
    # why, from {unresolved_calls, ambiguous_calls, dispatch_seeds_missing,
    # treesitter_only_files, external_calls, ctor_edges_absent (a
    # constructor seed with no edge in an index that may lack constructor
    # calls through factories), scip_stale_files (a compiler-tier edge
    # served from a file changed since that tier last ran, or one it skipped; a seed in
    # such a file; for callees past one hop, a symbol the walk expanded that is defined
    # in such a file; for callers, any file the namespace holds marked skipped),
    # truncated (the walk stopped short of the graph), contract_match (`repo_group` was
    # given and the seed carries a contract: callers in other repositories may exist),
    # cross_repo_not_searched:<group> (a group holds the namespace beside another
    # repository and the seed carries a contract; call again with repo_group)}.
    epistemic: str = "lower_bound"
    # Why `epistemic` is `lower_bound`, from the set above; empty when it is `exact`.
    causes: list[str] = Field(default_factory=list)
    # Distinct symbols reached per hop BEFORE any slicing: {1: n, 2: m}.
    # The true size of the radius when `truncated` says the rows are a page.
    by_hop_counts: dict[int, int] = Field(default_factory=dict)
    # Declined call sites as ranked candidates, on request only (`include_ambiguous`).
    # None (and absent from the wire) otherwise. Never merged into `edges`; its own
    # `epistemic` is always lower_bound while the edges block keeps its own label above.
    candidate_sites: CodeCandidateSitesWire | None = None
    # With `repo_group`: callers in the group's other members through HTTP routes, IDL and
    # published packages. Without it, when a group holds the namespace beside another
    # repository and the seed carries a contract: no rows, the
    # `cross_repo_not_searched:<group>` cause and the call that searches it. Off the wire
    # otherwise.
    cross_repo: CrossRepoBlock | None = None
    # Id of this call's trace row; pass it to `code.outcome`.
    trace_run_id: str = ""


# ============================================================
# code.impact
# ============================================================


class CodeImpactInput(_CodeIdentity, _PrPostImage, _ResultLessons):
    """Symbol-shaped (name/symbol_id) or diff-shaped (files/diff) blast
    radius. Diff-shaped is the CI/pre-commit question — "I changed these
    files: what feels it, which tests reach it, and what usually changes
    together that this change left untouched?" Exactly one shape per call."""

    # Symbol shape: the seed's bare, qualified or partly qualified name, or `path:line`.
    name: str = ""
    # Symbol shape: an index symbol id for the seed; wins over `name`.
    symbol_id: str = ""
    # How many caller hops the radius walks from the seeds (1–2).
    depth: int = Field(default=2, ge=1, le=2)
    # Diff shape: repo-relative changed paths, and/or a unified diff whose
    # changed lines narrow the touched set from whole files to the
    # symbols actually edited.
    files: list[str] = Field(default_factory=list, max_length=50)
    # A unified diff (at most 200,000 chars) against the revision the index holds; each
    # changed line seeds the innermost function it sits in.
    diff: str = Field(default="", max_length=200_000)
    # Left out of `owners`: the change's own author(s) are not its reviewers.
    # GitHub logins as recorded on merged PRs.
    exclude_authors: list[str] = Field(default_factory=list, max_length=10)
    # Hub-safe ergonomics. `impacted_symbols` is sliced PER HOP —
    # `per_hop_limit` rows from each hop starting at `offset` within the hop
    # — so a hub's hop-1 fan-out cannot starve hop 2 of the answer. `by_hop_counts` carries the
    # true per-hop totals and `truncated` says whether this page is all of
    # them. `summary_only` drops the impacted rows and keeps counts, risk,
    # tests, co-change and owners: the call a hook makes to decide whether
    # to expand at all.
    summary_only: bool = False
    # At most this many `impacted_symbols` rows from each hop (1–500).
    per_hop_limit: int = Field(default=200, ge=1, le=500)
    # Rows to skip within each hop before `per_hop_limit` applies; pages a hub's radius.
    offset: int = Field(default=0, ge=0, le=100_000)
    # An OPEN pull request whose head the mirror holds. With no `files` / `diff` the
    # PR's own range (merge-base .. head) is the diff; either way its post-image is
    # parsed and merged over the index: the functions the PR ADDS become seeds
    # (`touched_symbols` rows with `via: "added"`, tier `overlay`), the call sites
    # inside the PR count as hop-1 callers, and the lines the diff adds are placed on the
    # head's functions. `overlay: true` on the answer; 0 = the index only.
    pr_number: int = Field(default=0, ge=0)
    # The mirror commit the diff's new side is parsed at when `pr_number` is 0 (an open
    # PR's overlay is its new side), so a line the diff adds sits in the function of the
    # index that spans it there; '' with no `pr_number` places no added line.
    new_side_sha: str = Field(default="", max_length=64, json_schema_extra=MCP_HIDDEN)
    # Adds each `touched_symbols` row's extent end (`end_line`) and ids: `symbol_id`, and
    # on a row both tiers hold `tier_ids`, the ids its callers are read under. The review
    # brief sets it; other callers have no use for them.
    touched_ids: bool = Field(default=False, json_schema_extra=MCP_HIDDEN)
    # A repository group (code.repo_group.list): every indexed member, all of which the
    # caller must read; `namespace` must be a member. Adds `cross_repo`, the consuming
    # sites in the other members through contracts.
    repo_group: str = ""


class CodeImpactOutput(_LessonsOut):
    @model_serializer(mode="wrap")
    def _drop_unset(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if data.get("cross_repo") is None:
            data.pop("cross_repo", None)
        return _drop_empty_lessons(_drop_unset_overlay(_drop_unset_resolved_by(data)))

    # Each row {qualified_name, path, hop, tier}; a row whose function is a
    # registration function (`REGISTER_FUNCTION(X)`, `registerStorageFoo`)
    # carries `via: "registration"` — the seed is reached through a
    # registry; the key is absent otherwise.
    impacted_symbols: list[dict[str, Any]]
    # The test files code.test_gate lists for the same change at its default depth (2,
    # whatever `depth` the radius is walked at), at most 30, strongest evidence first: each
    # row as a code.test_gate `tests` row ({test_path, why, evidence, run, run_unknown,
    # must_run}, with `links_to`, `hop`, `callers`, `via`, `confidence`, `src_path` or
    # `callees` by `why`). A `coverage` or `static_call` row is about a seed definition; a
    # test-map row of a seed or impacted path is `why: "test_map"` ({src_path, confidence});
    # a `file_neighbor` row says nothing about a seed. At most four leads (`static_call`
    # rows whose test uses a touched definition only through another definition, `test_map`
    # and `file_neighbor` rows; the file named after an edited module is never one) are
    # listed beside the other rows; code.test_gate's `tests_unnamed` says how many more
    # there are.
    impacted_tests: list[dict[str, Any]]
    # Files changed in the same merged PRs as the seed paths, most often first
    # ({path, prs}, at most 20): the last 10 PRs for the symbol shape, 50 for the diff shape.
    co_change_files: list[dict[str, Any]]
    # impacted/50 + test-map rows/40, capped at 1. Kept for its consumers; as a
    # predictor of a revert or fix PR it is weak (within noise in a
    # calibration replay).
    blast_radius_score: float = 0.0
    # Diff shape only: the symbols the change touches, at most 200 index rows and 200
    # added functions (the functions its changed lines sit in when a diff was given, and
    # the class or function a C++ or Python member line or a C++ prototype outside every
    # function is placed on; else every function in the files). A list past its cap keeps
    # source rows before test rows, each picked one per file before a second and listed in
    # impact's order. A row is {qualified_name, path, start_line, tier, via}, and with
    # `touched_ids` `end_line`, `symbol_id` and, on a row both tiers hold, `tier_ids`, the
    # definition's ids in the two tiers, the row's own first.
    touched_symbols: list[dict[str, Any]] = Field(default_factory=list)
    # How many source (non-test) definitions `touched_symbols` leaves out past its cap;
    # test rows left out are not counted.
    touched_source_left_out: int = 0
    # Diff shape: co-change files absent from the change ({path, prs, of}, at most 5,
    # support at least 4 PRs and 15%); empty for the symbol shape.
    co_change_missing: list[dict[str, Any]] = Field(default_factory=list)
    # Who to ask: {author, share, prs, reviews, last_merged_at} from merged
    # PRs over the seed paths — the PRs a person AUTHORED (`prs`) and the
    # ones they REVIEWED (`reviews`, inline comments), recency-decayed
    # (120-day half-life), share floor, at most 3, bots and
    # `exclude_authors` removed; `via` is "area" for those rows. When fewer
    # than three clear the floor, the list is topped up with the
    # namespace's busiest reviewers of the last 180 days, `via`
    # "namespace", share 0 (bench/owners_precision.py measures the list).
    # See code/domain/index/owners.py.
    owners: list[dict[str, Any]] = Field(default_factory=list)
    # Merged PRs over the seed paths that were REVERTS ({pr_number, title,
    # merged_at}, newest first, <=5): the one kind of history that says what
    # not to do, invisible to symbol lookups (the code is back) and to
    # co-change (same files as the original). Empty = none in the PR rows
    # considered (a floor, like every count here).
    reverts: list[dict[str, Any]] = Field(default_factory=list)
    # Same epistemic contract as code.callers: radius counts are floors.
    counts_floor: bool = True
    # Symbol shape: call sites named like the seed(s) that the fast tier
    # declined to bind — the size of the floor. See CodeCallersOutput.
    unresolved_calls: int = 0
    # Declined call sites with several same-named definitions (see `unresolved_calls`).
    ambiguous_calls: int = 0
    # Epistemic envelope. `epistemic` is "exact" when the compiler tier
    # covers every seed file, no call site named like a seed was declined,
    # and no override seed lacks its base — the edges ARE the callers
    # (static dispatch only). Otherwise "lower_bound", and `causes` says
    # why, from {unresolved_calls, ambiguous_calls, dispatch_seeds_missing,
    # treesitter_only_files, external_calls, ctor_edges_absent (a
    # constructor seed with no edge in an index that may lack constructor
    # calls through factories), scip_stale_files (a file the namespace holds
    # marked skipped may hold a caller), truncated (the walk or its page stopped short
    # of the graph), unmapped_changes (diff shape: a changed source line sits in
    # no function and is placed on no definition, such as module-level code, a class
    # body line that is no member line, a file with no definition, or a line the diff
    # adds with no new side read or in a function the index holds no row of),
    # new_side_unread (diff shape: the new side of a changed source file was asked for
    # and not read), new_side_failed (with new_side_sha: a read of it failed, and a later
    # call may read it), placement_pending (with unmapped_changes: a file the request
    # reads was held, as the re-extraction has not healed it or the namespace's state was
    # not read; a later call may place the lines), contract_match and
    # cross_repo_not_searched:<group> (as code.callers)}.
    epistemic: str = "lower_bound"
    # Why `epistemic` is `lower_bound`, from the set above; empty when it is `exact`.
    causes: list[str] = Field(default_factory=list)
    # With `repo_group`: the sites in the group's other members that consume the seeds,
    # or the IDL messages, enums and services the change is inside, through HTTP routes,
    # IDL and published packages, as code.callers' `cross_repo`.
    # Without it, when a group holds the namespace beside another repository and a seed
    # carries a contract: no rows and the `cross_repo_not_searched:<group>` cause. Off the
    # wire otherwise.
    cross_repo: CrossRepoBlock | None = None
    # Distinct symbols reached per hop BEFORE any slicing: {1: n, 2: m}.
    # The true size of the radius when `truncated` says the rows are a page.
    by_hop_counts: dict[int, int] = Field(default_factory=dict)
    # True when `impacted_symbols` is a page of the radius (per_hop_limit /
    # offset sliced it, or the per-hop edge read hit its cap).
    truncated: bool = False
    # `anonymous_namespace` | `tail` | `python_module` | `registration` | `file_symbol` when a
    # read-side name form bound; "" and off the wire for an exact hit.
    resolved_by: str = ""
    # Why the radius is empty, '' when it is not. Answers:
    # `no_indexed_paths` (the change names no path the symbol table holds
    # functions for — test-only / data-file diffs; the graph is untouched),
    # `no_seeds_in_hunks` (indexed source, but every hunk falls outside every
    # function), `no_static_callers` (the touched functions resolved and
    # nothing in either tier calls, inherits or overrides them — treat it as
    # the answer; `epistemic`/`causes` say whether it is exact or a floor).
    # Abstains (`abstain: true`): `not_covered` (a source path the index does
    # not hold), `no_match` (the diff parsed to no path — or a request that
    # named no symbol, no files and no diff — a verdict rather than a 404).
    verdict: str = ""
    # Diff shape: every path the request named, with its class — `test` | `doc` |
    # `config` | `unindexed` (outside the indexed prefixes, or a source path the index
    # holds no file row for) | `src` — so the verdict is actionable without re-deriving
    # it: `no_indexed_paths` over paths that are all `test` is a test-only change (skip
    # the gap analyst), and that verdict is `epistemic: exact` whenever no path is
    # `src`. Empty for the symbol shape.
    paths_seen: list[dict[str, str]] = Field(default_factory=list)
    # On the wire only when `pr_number` was given — see CodeCallersOutput.
    # `overlay_added` counts the functions the PR adds in its parsed post-image files;
    # each is a `touched_symbols` seed.
    overlay: bool = False
    # The PR head commit whose post-image was parsed; "" when there is no overlay.
    overlay_head_sha: str = ""
    # How many functions the PR adds in its parsed files, each a `touched_symbols` seed.
    overlay_added: int = 0
    # Why the overlay is off: `head_not_in_mirror`, `no_merge_base`, `no_repo_entry`, a mirror
    # gap (`no_git_mirror: ...`, `no_git_history: ...`), or `error` when a mirror or store
    # read failed or its load raised, which `degraded` names; when it is on, "" or how many
    # changed files it did not fully read (a file over `code_ingest_max_file_bytes` only when
    # a brief would place its added lines).
    overlay_note: str = ""
    # Id of this call's trace row; pass it to `code.outcome`.
    trace_run_id: str = ""
    # The seed's files (the symbol's, or the change's): what its `lessons` are read for
    # first.
    _paths: list[str] = PrivateAttr(default_factory=list)
