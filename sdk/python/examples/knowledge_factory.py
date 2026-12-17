"""Run the knowledge factory loop against a disposable Loom deployment with three tokens:
a weekly report fails on an outdated definition, a scripted person says the definition
is wrong, the reporter files that turn as a problem report against the revision it
read, a writer records its investigation as a correction and
closes it with a change plan that cites the source document, the source document
changes and the accept of that plan is refused as stale, the writer's next attempt cites
the changed document, an administrator accepts that plan by its hash, which publishes
the definition once, and resolves the report with the published revision, and a fresh
run is served the published definition and passes on other numbers. The definition's
runs are then read by revision: the failed run is listed under the reported revision
with its report, and the fresh run under the published one.

    python knowledge_factory.py run --result kf-result.json
    python knowledge_factory.py cleanup --result kf-result.json --accept-org-cache-loss

`run --case NAME` runs another case than this loop: `run --help` lists each case with
its stages, and docs/guides/knowledge-factory-cases.md describes them. `run --transport
mcp` also repeats the fresh run over MCP, by operation name, with the reporter's token,
and in the case `dispute` reads the dispute and searches the name over MCP. With `run
--case two-source --stage revoked-access` it repeats the two replies after the revoke
over MCP. `run --stage NAME` adds an opt-in stage of the case after its own stages, and
may be repeated. `run --agent-cmd CMD` gives the reporter's two turns and the curator's
turn of this loop to a command the operator names, which reads Loom with the role's
token and answers one JSON document: the result then reads `mode: "agent"` and records
the command's models, configuration and usage, and `qualified` is null.

Without that flag the reporter, the curator, the reviewer and the grader are scripted and
no call is answered by a model: a pass shows that Loom keeps its contract, not that an
agent reasons well. A pass of this loop reads `qualified: true`: an approval did not outlive the
evidence it named, and a second accept of the applied plan published nothing. The
inputs, the result document and the limits are in
docs/guides/knowledge-factory-workflow.md. Exit codes: 0 passed, 1 failed, 3 the
operator's setup is not ready, 4 the deployment lacks an op or a request field.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib.util
import json
import os
import re
import secrets
import shlex
import shutil
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from loom import Agent, LoomError

MODE = "deterministic"
REVIEWER, CURATOR, REPORTER = "reviewer", "curator", "reporter"
ROLES = (REVIEWER, CURATOR, REPORTER)
AGENTS = {role: f"kf-{role}" for role in ROLES}
# A run with `--agent-cmd`: the flag, what the result's `mode` then reads, and the file
# beside the entry that holds the child runner, the checks of a turn and the stand-in
# command. The file is loaded only for such a run.
AGENT_FLAG, AGENT_MODE, AGENT_MODULE = "--agent-cmd", "agent", "knowledge_factory_agent.py"
AGENT_HELP = (
    "give the reporter's and the curator's turns to this command;"
    " see the guide, With an agent command"
)
# The checks that judge the command's answer, or what the command was served: in an
# agent run each is recorded under its stage's `agent_observations` and fails no stage.
# Every other check says what Loom did and fails its stage in either mode.
AGENT_OBSERVED = frozenset(
    {
        "run_1_grade_is_fail",
        "run_2_grade_is_pass",
        *(
            f"run_{number}_{name}"
            for number in (1, 2)
            for name in (
                "credit_counts",
                "revision_recorded",
                "served_the_published_copy",
                "evidence_read",
            )
        ),
        "control_unaffected_by_the_correction",
        "problem_recorded_by_the_reporter",
        "run_1_listed_failed_under_the_reported_revision",
        "reported_revision_names_the_report",
        "run_2_listed_passed_under_the_published_revision",
        "reported_and_published_revisions_differ",
    }
)
NOT_RECORDED = "not_recorded"
# The check of the rule the scripted reviewer holds a command's proposal to, and the
# reason it rejects one with: a sentence that holds no word of the proposal.
RULE = "proposal_meets_the_reviewers_rule"
RULE_REASON = "The proposed definition is not the reviewed correction."
# One attempt per call: a call that reached its handler is never resent, so a write that
# is not idempotent is stored once. A call answered 429 is the one the SDK sends again
# (`pacing`): the rate limiter, or a server process at one of its in-flight limits,
# answers before the handler runs, so nothing was written, and the SDK waits the time
# the refusal names, inside its bound for one call.
OPTIONS: dict[str, Any] = {
    "auto_run": False,
    "mentor_brief": False,
    "coalesce_sets": False,
    "retry": {"max_attempts": 1},
    "pacing": True,
}
FIXTURE = Path(__file__).resolve().parent / "knowledge_factory_fixture"
FIXTURE_FILES = (
    "definition.json",
    "procedure.json",
    "data-dictionary.md",
    "numbers/week-1.json",
    "numbers/week-2.json",
    "curation.json",
    "expected.json",
)
DEFINITION_KEY = "definition/active-account"
# The key `procedure.add` derives from the fixture procedure's name.
PROCEDURE_KEY = "procedure_weekly_account_report"
PERSONAL_KEY = "preference/percent-format"
NOTE_KEY = "note/column-names"
REVIEWER_NOTE_KEY = "note/reporting-week"
SOURCE_URI = "urn:loom:example:kf:data-dictionary"
SOURCE_TITLE = "Data dictionary"
QUESTION = "What is an active account?"
GOAL = "Prepare the weekly account report"
CURATION_GOAL = "Prepare the correction of the reported definition"
GRADER = "fixture-grader"
# The two texts `curation.json` holds for the report: what the reporter itself saw, which
# run 1's reflection records, and the turn of a scripted person, which is the report's
# problem text unchanged. Neither names the fix, so neither holds a column name or a figure.
OBSERVATION, PROBLEM_TURN = "observation", "problem_turn"
# The name of the correction plan's one item and of the stage the curator records, and
# the two reasons: sentences that hold no column name and no figure.
PLAN_ITEM = "definition"
INSPECT = "inspect"
PLAN_REASON = "The source document supports a correction of the definition."
CANCEL_REASON = "The author amends the proposed text."
# An id no correction holds: what a reader who may not read a correction is answered.
NO_CORRECTION = "cor-" + "0" * 20 + "-01"
PLAN_HASH = re.compile(r"[0-9a-f]{64}")
OWNER = "kf-example@loom.test"
MARKER = "kf-example-run:"
# The check a run records once the server accepted `role`'s registration: `cleanup`
# reads from it which namespaces the run made.
REGISTERED = "{role}_namespace_registered_with_the_marker"
# A collection a run creates is named from the run's own id and the fixture's name for
# it, so no name is the operator's and none is used twice. The check is recorded once
# the reviewer lists the collection it created: `cleanup` reads from it which exist.
COLLECTION = "col-kf-{run_id}-{name}"
CREATED = "{name}_collection_created_with_the_marker"
RUN_HEADER = "X-Loom-Run-Id"
# The read behind the revision a run stage prints, the one behind a copy, and the one
# behind the revision a report names.
SERVED_READ = "run.reliance: the newest version the run was served"
COPY_READ = "memory.search: scope shared, the term leg off"
REPORTED_READ = "memory.get before the report"
# The read behind a run's control revision: labelled with the run, or, in an agent run,
# the example's own read before the turn.
CONTROL_READ = "memory.get labelled with the run"
CONTROL_READ_UNLABELLED = "memory.get before the turn, not labelled"
# The reads behind a stage's `revision_outcomes`: the listing alone, the listing with
# the report read by its id where the answer serves no reports, and what the first of
# them ends with where the report is under another revision than run 1's.
OUTCOMES_READ = "run.revision_runs: runs_listed, reports"
OUTCOMES_READ_REPORT = "run.revision_runs: runs_listed; knowledge.reports.get: target_version_text"
OUTCOMES_READ_ROW = "; the report under the row's revision"
# As many reports as one `knowledge.reports.list` returns.
REPORT_ROWS = 200
# The audit read of the report stage: pages of 500 rows, at most 20 of them, from the
# client's clock at the start of `setup` less five minutes, which only bounds the read.
AUDIT_ROWS, AUDIT_PAGES, AUDIT_SLACK_S = 500, 20, 300
# The events a memory write leaves in the audit log, each with `memory_key` in its
# subject. Such a row names its writer as kind and subject; an audited op's row holds
# the bare subject.
MEMORY_WRITES = (
    "memory.set",
    "memory.update",
    "memory.update_by_id",
    "memory.bulk_set",
    "memory.revision",
)
# What the proof that the personal request stayed personal covers: a document write
# leaves no audit row of its own.
PERSONAL_COVERS = "reports and memory rows"
NAMESPACE_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,127}")
# What is wrong with a base URL the SDK refuses, which it does when a client is built:
# a value that is no such URL, and one that holds a `user:password@`.
ADDRESS = "not an http or https URL with a host and no user:password@"
# The form of an option's name: the one word of a command line a usage error prints.
OPTION_NAME = re.compile(r"--[a-z][a-z0-9-]*")
# Every search: this namespace only, no reranker and no model call, the whole value of
# a governed hit, and every agent's rows (the SDK identity would narrow to one agent).
# No `memory_type`: the term leg, which serves a governed definition, is off with one.
SEARCH: dict[str, Any] = {
    "agent": "*",
    "session_id": "-",
    "namespace_scope": "this",
    "search_mode": "rrf",
    "rerank": "none",
    "bodies": "unit",
    "retrieval_budget": "fast",
}
# The read of the shared copy a promotion wrote. A governed hit carries no version, and
# a body floor turns the term leg off: the hit is then the copy's search document. Its
# version is the search document's, which a promotion writes at the copy's version, and
# under `bodies: "unit"` its text is the copy's. A floor of one character drops no row
# that holds a text.
COPY: dict[str, Any] = {**SEARCH, "scope": "shared", "min_body_chars": 1}
# A read that must show an earlier write may reach a replica that does not hold the
# write yet: it is repeated for up to 10 s. An erasure is awaited for up to 120 s.
VISIBILITY_READS, VISIBILITY_POLL_S = 21, 0.5
ERASURE_READS, ERASURE_POLL_S = 121, 1.0
# The status of an erasure whose request was sent and whose id is not recorded.
REQUESTED = "requested"
# As many ledger rows as one `erasure.list` returns, newest first.
LEDGER_ROWS = 500
EXIT = {"passed": 0, "completed": 0, "failed": 1, "not_ready": 3, "refused": 3, "unavailable": 4}

# Every op the example calls, with the request fields it sends beside the identity.
# Preflight asks the deployment for each before the first write.
NEEDS: dict[str, list[str]] = {
    "namespace.get": [],
    "grants.list": [],
    "namespace.list_mine": [],
    "namespace.register": ["owner_email", "kind", "tags", "description"],
    "memory.set": [
        "memory_key",
        "value",
        "memory_type",
        "if_match_sha256",
        "proposed",
    ],
    "memory.get": ["memory_key"],
    "memory.promote": ["memory_key", "approved_sha256", "rationale"],
    "memory.definitions.list": [],
    "memory.lineage": ["memory_key", "scope"],
    "memory.history": ["memory_key"],
    "knowledge.upsert": ["source_uri", "title", "content"],
    "knowledge.get": ["source_uri"],
    "knowledge.reports.submit": [
        "run_id",
        "kind",
        "target_kind",
        "target_key",
        "target_version",
        "target_sha256",
        "problem",
        "evidence",
    ],
    "knowledge.reports.get": ["report_id"],
    "knowledge.reports.list": ["limit"],
    "knowledge.reports.update": ["report_id", "action", "resolution_revision"],
    "procedure.add": ["name", "situation", "steps"],
    "run.begin": ["goal"],
    "memory.search": ["query", *(name for name in COPY if name not in ("agent", "session_id"))],
    "run.complete": ["run_id", "status", "outcome", "memories_used", "reflection"],
    "run.get": ["run_id"],
    "run.reliance": ["run_id"],
    "run.grade": ["run_id", "grade", "source", "reason"],
    "run.revision_runs": ["kind", "key"],
    "audit.list": ["event_type", "namespace", "since", "limit", "cursor", "actor"],
    "memory.proposals": [],
    "memory.proposal_decide": ["memory_keys", "decision", "approved_sha256", "reason"],
    "memory.provenance": ["memory_key"],
    "knowledge.corrections.open": ["inputs"],
    "knowledge.corrections.checkpoint": ["correction_id", "stage", "outcome", "inspected"],
    "knowledge.corrections.close": ["correction_id", "result", "reason", "plan"],
    "knowledge.corrections.get": ["correction_id"],
    "knowledge.corrections.list": [],
    "knowledge.corrections.cancel": ["correction_id", "reason"],
    "knowledge.corrections.apply": ["correction_id", "approved_sha256"],
    "erasure.request": ["scope_type", "scope_value", "requester"],
    "erasure.status": ["erasure_id"],
    "erasure.list": ["limit"],
}

# The ops every case sends for preflight, the registration and `cleanup`.
SHARED_NEEDS: dict[str, list[str]] = {
    op: NEEDS[op]
    for op in (
        "namespace.get",
        "grants.list",
        "namespace.list_mine",
        "namespace.register",
        "memory.definitions.list",
        "erasure.request",
        "erasure.status",
        "erasure.list",
    )
}

STAGES = (
    "preflight",
    "setup",
    "run_1",
    "report",
    "investigation",
    "review",
    "publication",
    "run_2",
    "evidence",
)
# The transports `run --transport` takes. Every case runs over HTTP; with `mcp` the
# default loop also runs the stage of the file beside the entry that holds the MCP
# client, after `evidence`: the fresh run repeated over MCP. The case `dispute` also
# reads its dispute and searches its name over MCP in three of its stages, and the
# stage `revoked-access` of the case `two-source` repeats its two replies over MCP.
HTTP, MCP = "http", "mcp"
TRANSPORTS = (HTTP, MCP)
MCP_MODULE, MCP_STAGE = "knowledge_factory_mcp.py", "mcp_run"
# The stages whose calls with the reporter's token the result's `reach` lists for HTTP:
# the fresh run of the default loop, and the three stages of the case `dispute`.
REACH_STAGES = ("run_2", "dispute", "resolution", "reopen")


@dataclass(frozen=True)
class Case:
    """One case `run --case` takes: what it does in one line, its stages in run order,
    the file beside the entry that holds its stages, '' when the entry does, the flags
    `run` takes with this case alone, each with its line of help, and the stages
    `run --stage` adds to it, in run order: each with the name the flag takes, its line
    of help and the file beside the entry that holds it."""

    line: str
    stages: tuple[str, ...]
    module: str = ""
    flags: tuple[tuple[str, str], ...] = ()
    opt_in: tuple[tuple[str, str, str], ...] = ()


DEFAULT_CASE = "correction"
# The opt-in stage of the case `two-source`, and the flag of that case it is not taken
# with: the stage revokes a grant on the collection the flag may have left empty.
REVOKED_STAGE, SOURCE_UNAVAILABLE = "revoked-access", "--source-unavailable"
CASES: dict[str, Case] = {
    DEFAULT_CASE: Case(
        "a correction through report, review and publication",
        STAGES,
        opt_in=(
            # The first: its run must be served the published revision before a later
            # stage confirms, verifies or holds anything.
            (
                "recurrence",
                "grade a run of the published revision fail and file a related report",
                "knowledge_factory_stage_recurrence.py",
            ),
            (
                "use-guidance",
                "check the use guidance on what a search serves, and show a person's review"
                " changing a note's step",
                "knowledge_factory_stage_use_guidance.py",
            ),
            (
                "stewardship",
                "assign a steward to the corrected definition and record a dated review"
                " of its text",
                "knowledge_factory_stage_stewardship.py",
            ),
            (
                "skill",
                "publish a skill revision and read the receipt of a session that fetched it",
                "knowledge_factory_stage_skill.py",
            ),
            (
                "required-suite",
                "show a required suite holding a proposal's acceptance until its exact text"
                " has passing results",
                "knowledge_factory_stage_required_suite.py",
            ),
            # The last: it leaves the policy on, so no stage writes after it.
            (
                "review-policy",
                "turn the review policy on and show the server holding a service account's writes",
                "knowledge_factory_stage_review_policy.py",
            ),
        ),
    ),
    "two-source": Case(
        "a report that needs two collections, with a third outside the reply's audience",
        ("preflight", "setup", "report_run", "wider_reply"),
        "knowledge_factory_two_source.py",
        (
            (
                SOURCE_UNAVAILABLE,
                "create the named collection empty, as a source that did not deliver",
            ),
        ),
        (
            (
                REVOKED_STAGE,
                "revoke the reader's grant on one collection and show its next answer equals"
                " that of a reader who never held the grant",
                "knowledge_factory_two_source.py",
            ),
        ),
    ),
    "dispute": Case(
        "two definitions of one name that disagree, an allow of both and an edit after it",
        ("preflight", "setup", "dispute", "resolution", "reopen"),
        "knowledge_factory_dispute.py",
    ),
}
LOOP = f"--case {DEFAULT_CASE}"
TWO_SOURCE = "--case two-source"
REVOKED_ACCESS = f"{TWO_SOURCE} --stage {REVOKED_STAGE}"
DISPUTE = "--case dispute"
OVER_MCP = f"--transport {MCP}"


def opt_in_of(case: str, typed: list[str]) -> list[str]:
    """The opt-in stages of `case` among the names `typed`, each once, in the order the
    registry holds them: the order of the flags never changes the run order."""
    return [name for name, _, _ in CASES[case].opt_in if name in typed]


def stages_of(case: str, transport: str, selected: list[str] | None = None) -> tuple[str, ...]:
    """The stages of a run of `case` in run order: the case's own, for the default loop
    over MCP the repeat of the fresh run after them, and then the `selected` opt-in
    stages. Every opt-in stage runs after the case's last stage, so the case's own
    stages read the same in every selection."""
    stages = CASES[case].stages
    if (case, transport) == (DEFAULT_CASE, MCP):
        stages = (*stages, MCP_STAGE)
    return (*stages, *(selected or ()))


def _entry(kind: str, by: str = "", gates: bool = True, needs: str = "") -> dict[str, Any]:
    """A coverage entry: `by` is the flag that runs its checks, or `needs` the word for
    what is not built."""
    return {"kind": kind, "gates_qualified": gates, **({"by": by} if by else {"needs": needs})}


# What the example can exercise: the one source for the result's `coverage` and for
# `qualified`. An entry reads exercised in a run whose selection includes the flag it
# names, and otherwise names that flag, or the word for what is not built. An entry
# gains a flag in the change that adds its calls and checks. Only entries of the
# default loop gate. The investigation is a recorded correction that its stopped host
# opens again, so `curation_pass` and `interrupted_pass_retry` are the loop's. The loop
# edits the source document before an accept and accepts the applied plan a second
# time, so `stale_source_refusal` and `duplicate_publication_guard` are too. `mcp_path`,
# `review_policy`, `recurrence`, `skills`, `stewardship`, `required_suite`,
# `use_guidance` and `real_agent_run` each name a flag of the default loop that is no
# case's. `revoked_access`
# names its case with its stage, and its stage adds `transports`, the transports its
# checks were made on. `revision_outcomes` is the loop's read of its runs by revision.
COVERAGE: dict[str, dict[str, Any]] = {
    "run_1": _entry("stage", LOOP),
    "report": _entry("stage", LOOP),
    "investigation": _entry("stage", LOOP),
    "review": _entry("stage", LOOP),
    "publication": _entry("stage", LOOP),
    "run_2": _entry("stage", LOOP),
    "evidence": _entry("stage", LOOP),
    "control_question": _entry("criterion", LOOP),
    "curation_pass": _entry("criterion", LOOP),
    "revision_receipts": _entry("criterion", LOOP),
    "repeated_report": _entry("criterion", LOOP),
    "interrupted_pass_retry": _entry("criterion", LOOP),
    "stale_source_refusal": _entry("criterion", LOOP),
    "duplicate_publication_guard": _entry("criterion", LOOP),
    "real_agent_run": _entry("criterion", AGENT_FLAG, gates=False),
    "mcp_path": _entry("criterion", OVER_MCP, gates=False),
    "two_source_report": _entry("criterion", TWO_SOURCE, gates=False),
    "review_policy": _entry("criterion", "--stage review-policy", gates=False),
    "revoked_access": _entry("criterion", REVOKED_ACCESS, gates=False),
    "revision_outcomes": _entry("criterion", LOOP, gates=False),
    "recurrence": _entry("criterion", "--stage recurrence", gates=False),
    "skills": _entry("extension", "--stage skill", gates=False),
    "stewardship": _entry("extension", "--stage stewardship", gates=False),
    "source_schema_check": _entry("extension", gates=False, needs="registered_database_source"),
    "required_suite": _entry("extension", "--stage required-suite", gates=False),
    "audience": _entry("extension", TWO_SOURCE, gates=False),
    "disputes": _entry("extension", DISPUTE, gates=False),
    "use_guidance": _entry("extension", "--stage use-guidance", gates=False),
}


def coverage(
    case: str, stages: list[str], transport: str = HTTP, agent: bool = False
) -> dict[str, dict[str, Any]]:
    """The result's `coverage` for a run of `case` with the opt-in `stages` over
    `transport`, with an `agent` command or without: an entry reads exercised when the
    selection includes its flag, and otherwise carries `needs`, its flag or the word
    for what is not built. A flag that is no case's is a flag of the default loop: in a
    run of another case it selects nothing, and its entry needs the loop."""
    selection = {f"--case {case}", *(f"--stage {name}" for name in stages)}
    # An opt-in stage of another case than the loop is named with its case.
    selection |= {f"--case {case} --stage {name}" for name in stages}
    if case == DEFAULT_CASE:
        selection.add(f"--transport {transport}")
        selection |= {AGENT_FLAG} if agent else set()
    out: dict[str, dict[str, Any]] = {}
    for name, entry in COVERAGE.items():
        by = entry.get("by", "")
        exercised = by in selection
        out[name] = {"kind": entry["kind"], "exercised": exercised}
        out[name]["gates_qualified"] = entry["gates_qualified"]
        if not exercised:
            of_the_loop = by and not by.startswith("--case ") and case != DEFAULT_CASE
            out[name]["needs"] = LOOP if of_the_loop else by or entry["needs"]
    return out


def merged(*needs: dict[str, list[str]]) -> dict[str, list[str]]:
    """The ops of several lists of needs, each with every field one of them names."""
    out: dict[str, list[str]] = {}
    for found in needs:
        for op, fields in found.items():
            held = out.setdefault(op, [])
            held += [name for name in fields if name not in held]
    return out


def sibling(file_name: str) -> ModuleType:
    """The module `file_name` beside the entry, loaded by path: the command runs as a
    script, so no import path is edited. It is loaded once and stays in `sys.modules`."""
    path = Path(__file__).resolve().parent / file_name
    held = sys.modules.get(path.stem)
    if held is not None and getattr(held, "__file__", "") == str(path):
        return held
    spec = importlib.util.spec_from_file_location(path.stem, path)
    if spec is None or spec.loader is None:
        raise ImportError(file_name)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class Stop(Exception):
    """The run cannot go on: `status` is `failed`, `not_ready` or `unavailable`."""

    def __init__(self, status: str, detail: str, request_id: str = "") -> None:
        super().__init__(detail)
        self.status, self.detail, self.request_id = status, detail, request_id


@dataclass(frozen=True)
class Answer:
    """One call as it ended: the body of a 200, or the status and code of an error.
    `status` is 0 when no response arrived or the client could not read the one that
    did, and `code` then says which."""

    data: dict[str, Any]
    status: int
    code: str = ""
    request_id: str = ""
    detail: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def of(cls, error: LoomError) -> Answer:
        """An SDK error, as `run` and `cleanup` both hold and print it. An error below
        400 is an answer the SDK could not read, such as a proxy's page under a 200: the
        server may have acted, as when no response arrives. The code is the server's
        own: the SDK names a class for a status that carries none."""
        status = error.status if error.status >= 400 else 0
        code = str(error.detail.get("code") or ("" if status else error.code))
        return cls({}, status, code, error.request_id, dict(error.detail))

    @property
    def refused(self) -> bool:
        """Whether the call ended in a refusal, a 4xx: the server did nothing for it.
        After a 5xx, no response, or an answer the client could not read, it may have acted."""
        return 400 <= self.status < 500

    @property
    def denied(self) -> bool:
        """Whether Loom refused the call for the caller's role. Another 403, such as a
        proxy's, is not that refusal."""
        return self.status == 403 and self.code == "AUTH_INSUFFICIENT"

    @property
    def text(self) -> str:
        """How the call ended, as a message names it: the status, when a response
        carried one the client could read, and the code."""
        return f"{self.status or ''} {self.code}".strip()


def classify(status: int, detail: dict[str, Any]) -> str:
    """`unavailable` for an op this build does not route (a 404 that carries no code) and
    for a table the service has not applied; any other refusal is a failure."""
    if status == 404 and "code" not in detail:
        return "unavailable"
    if status == 503 and detail.get("code") == "SCHEMA_PENDING":
        return "unavailable"
    return "failed"


@dataclass
class Held:
    """What a later stage needs from an earlier one."""

    # Setup: the client's clock when it began less the slack, as the audit read's
    # `since`, and the id of the definition's row, whose first write that read starts at.
    since: str = ""
    first_row: str = ""
    # Setup: the hash and the promotion of revision 1.
    first_sha256: str = ""
    first_event: str = ""
    # Setup, then review: the id of the source document, which its edit replaces.
    doc_id: Any = None
    # Setup, then publication: the version of the shared copy the last promotion wrote.
    copy: str = ""
    # Report: its id, the request it was filed with, and what the reviewer hands the
    # curator: the target and the id.
    report_id: str = ""
    filing: dict[str, Any] = field(default_factory=dict)
    handoff: dict[str, Any] = field(default_factory=dict)
    # Investigation: the definition's list entry before the correction, the correction's
    # inputs and the row its plan revises.
    listed_before: dict[str, Any] = field(default_factory=dict)
    inputs: list[str] = field(default_factory=list)
    target: dict[str, Any] = field(default_factory=dict)
    # Investigation, then review: the revision of the document the curator last read.
    document_revision: Any = None
    # Investigation, then review and publication: each attempt of the correction in
    # order, with its id and its plan's hash and state as last read.
    attempts: list[dict[str, str]] = field(default_factory=list)
    # Publication: the accept's promotion and request, the published revision, the
    # plan's author and the approver.
    event: str = ""
    accept_request_id: str = ""
    published: dict[str, Any] = field(default_factory=dict)
    author: Any = None
    promoted_by: Any = None
    # Each run's grader, as the audit row names it.
    graders: dict[str, Any] = field(default_factory=dict)
    # Each run's grade and reported keys as the example sent them, and whether run 1's
    # `run.complete` wrote a reflection.
    sent: dict[str, dict[str, Any]] = field(default_factory=dict)
    reflected: bool = False
    # In an agent run, investigation: the definition and the supporting sentence the
    # command proposed, which every later attempt and the publication use.
    proposed: dict[str, Any] = field(default_factory=dict)


def miss(kind: str, what: str, detail: str) -> dict[str, str]:
    return {"kind": kind, "what": what, "detail": detail}


def without_userinfo(url: str) -> str:
    """`url` as the result file and the output hold it: no `user:password@`. Empty for
    a text that does not parse as a URL."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return ""
    return urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))


def unset(args: argparse.Namespace, names: tuple[str, ...]) -> list[dict[str, str]]:
    """A miss for each input of `names` that is empty. The SDK fills an empty base URL
    or key from its own environment, which may name another server or a stored session."""
    out = []
    for name in names:
        if not getattr(args, name):
            flag = "--" + name.replace("_", "-")
            out.append(miss("input", flag, f"not set; LOOM_{name.upper()} also sets it"))
    return out


def load_fixture(
    module: ModuleType | None = None, more: tuple[str, ...] = ()
) -> tuple[dict[str, Any], list[dict[str, str]]]:
    """The fixture files by name, with the files `more` names beside the default
    case's, and a miss for each that is absent or malformed. For a case with a
    `module`: what its `load_case` returns, under the case file's name, or one miss
    with the loader's message. The default case's files are then not read."""
    data: dict[str, Any] = {}
    misses = []
    if module is not None:
        name = module.FIXTURE_FILES[0]
        try:
            data[name] = module.load_case(module.CASE_FOLDER)
        except module.CaseError as error:
            misses.append(miss("fixture", name, str(error)))
        return data, misses
    for name in (*FIXTURE_FILES, *more):
        try:
            text = (FIXTURE / name).read_text()
            data[name] = text if name.endswith(".md") else json.loads(text)
        except (OSError, ValueError) as error:
            misses.append(miss("fixture", name, type(error).__name__))
    curation = data.get("curation.json")
    for text in (OBSERVATION, PROBLEM_TURN) if isinstance(curation, dict) else ():
        if not (isinstance(curation.get(text), str) and curation[text]):
            misses.append(miss("fixture", "curation.json", f"holds no text under {text}"))
    return data, misses


def weekly_report(
    definition: dict[str, Any] | None,
    procedure: dict[str, Any],
    preference: dict[str, Any],
    numbers: dict[str, int],
) -> dict[str, Any]:
    """The scripted reporter: a function of the definition a governed hit served, the
    procedure and the personal request Loom served, and the week's numbers, and of
    nothing else. Without a governed definition it reports nothing. A definition that
    names a column the numbers lack gives a report without the rate."""
    if definition is None:
        return {"status": "blocked", "report": None}
    accounts = numbers["accounts"]
    report: dict[str, Any] = {"title": procedure["name"], "accounts": accounts, "active_rate": None}
    active = numbers.get(str(definition.get("source_column")))
    if active is not None:
        decimals = int(preference["percent_decimals"])
        report["active_rate"] = f"{100 * active / accounts:.{decimals}f} %"
    return {"status": "produced", "report": report}


def governed_definition(found: dict[str, Any], key: str = DEFINITION_KEY) -> dict[str, Any] | None:
    """The definition `key` a search served, taken only from a first result marked
    governed."""
    results = found.get("results") or []
    first = results[0] if results else {}
    if first.get("governed") is not True or first.get("memory_key") != key:
        return None
    try:
        value = json.loads(first.get("content_excerpt") or "")
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def evidence_of(got: dict[str, Any], grader: Any) -> dict[str, Any]:
    """The three evidence objects of one `run.get` answer, each with its own state: what
    the answer says Loom returned to the run, what the client reported it relied on, and
    the grade. `returned` is `not_recorded` when the answer holds no count: never zero,
    and never filled from another object."""
    run = got.get("run") or {}
    recalled = int(got.get("recalled", -1))
    returned: dict[str, Any] = {"state": "not_recorded"}
    if recalled >= 0:
        keys = list(got.get("recalled_keys") or [])
        returned = {"state": "recorded", "count": recalled, "keys": keys}
    used = list(run.get("memories_used") or [])
    graded: dict[str, Any] = {"state": "not_graded"}
    if run.get("grade"):
        # `source` is text the grading call sent; the grader is the audit row's actor.
        graded = {"state": "graded", "grade": run["grade"], "source": run.get("grade_source")}
        graded["grader"] = grader
    return {
        "returned": returned,
        "client_reported": {"state": "reported", "keys": used} if used else {"state": "none"},
        "graded": graded,
    }


def evidence_shown(got: dict[str, Any], grade: str) -> bool:
    """Whether a `run.get` answer shows the grade and, where it holds what Loom
    returned, the definition among the keys of the run's labelled search: both are
    written after the call that caused them has answered."""
    graded = (got.get("run") or {}).get("grade") == grade
    recorded = int(got.get("recalled", -1)) >= 0
    return graded and (not recorded or DEFINITION_KEY in (got.get("recalled_keys") or []))


def revision(row: dict[str, Any], namespace: str, key: str, read: str) -> dict[str, Any]:
    """The revision of the row `key` as one `memory.get` served it; the answer does not
    repeat the key. The version is the decimal text: as a number it is above 2^53, which
    a reader holding doubles would round."""
    return {
        "kind": "memory",
        "namespace": namespace,
        "key": key,
        "version": str(row.get("version_text") or ""),
        "sha256": str(row.get("content_sha256") or ""),
        "read": read,
    }


def spellings(subject: str, kind: str) -> list[str]:
    """The two actors the audit log names one principal by: the bare subject on the row
    of an audited op, and `kind:subject` on the row of a memory write, where the kind is
    `human` for a person's token and `process` for a service account's."""
    return [subject, f"{kind}:{subject}"]


def written(row: dict[str, Any]) -> dict[str, Any]:
    """What one audit row says a memory write stored: its subject, which holds the
    `memory_key`, the row's `memory_id` and the `content_sha256`, and never the value.
    Empty for a row of another event and for a subject that is no object."""
    if row.get("event_type") not in MEMORY_WRITES:
        return {}
    try:
        subject = json.loads(row.get("subject") or "")
    except ValueError:
        return {}
    return dict(subject) if isinstance(subject, dict) else {}


def served_revision(got: dict[str, Any], namespace: str, key: str) -> dict[str, Any] | str:
    """The newest revision of the memory `key` that one `run.reliance` answer lists: the
    version of the stored row a read under the run held. For a governed hit that row is
    the namespace's shared copy, which a promotion writes at a version of its own, and
    not the source row `memory.get` serves. The answer holds no hash. `not_recorded`
    when it lists no version for the key: nothing is filled in from another read."""
    for item in got.get("items") or []:
        if (item.get("kind"), item.get("key")) != ("memory", key):
            continue
        listed = [v for found in item.get("revisions") or [] for v in found.get("versions") or []]
        if listed:
            names = {"kind": "memory", "namespace": namespace, "key": key}
            return {**names, "version": str(max(listed, key=int)), "read": SERVED_READ}
    return "not_recorded"


def revision_of(got: dict[str, Any], version: str) -> dict[str, Any] | None:
    """The element of one `run.revision_runs` answer whose `versions` hold `version`, as
    decimal text; None when no element does. A revision is found by a version a read
    receipt named, never by its place in the answer."""
    for element in got.get("revisions") or []:
        if version and version in (element.get("versions") or []):
            return dict(element)
    return None


def listed_run(element: dict[str, Any] | None, run_id: str) -> dict[str, Any] | None:
    """The entry of the run `run_id` in the `runs_listed` of one element of a
    `run.revision_runs` answer; None when the element does not list the run."""
    for run in (element or {}).get("runs_listed") or []:
        if run.get("run_id") == run_id:
            return dict(run)
    return None


def listed_outcome(element: dict[str, Any] | None, run_id: str, grade: str) -> tuple[bool, str]:
    """Whether `element` lists the run `run_id` with `grade`, and what it reads
    otherwise: `no_revision` when no element holds the version, `not_listed` when the
    element does not list the run, or the grade it lists."""
    if element is None:
        return False, "no_revision"
    run = listed_run(element, run_id)
    if run is None:
        return False, "not_listed"
    listed = str(run.get("grade") or "not_recorded")
    return listed == grade, "" if listed == grade else listed


def copy_version(found: dict[str, Any], approved: dict[str, Any], key: str = DEFINITION_KEY) -> str:
    """The version of the hit of the definition `key` in a search of the shared scope
    with the term leg off, where the hit holds the approved text: a number in the answer,
    kept as decimal text. The version is the hit's search document's, which a promotion writes
    at the copy's version, and the text is the copy's. The two are read apart, so the
    approved text can come with the version of an earlier promotion's search document.
    Empty when no hit holds the approved text at a version."""
    for hit in found.get("results") or []:
        if hit.get("memory_key") != key or not hit.get("version"):
            continue
        try:
            value = json.loads(hit.get("content_excerpt") or "")
        except ValueError:
            continue
        if value == approved:
            return str(hit["version"])
    return ""


def attempt_of(correction: dict[str, Any]) -> dict[str, str]:
    """One attempt of the correction as the result holds it: its id, and its plan's
    hash and state."""
    names = ("correction_id", "plan_sha256", "plan_state")
    return {name: str(correction.get(name) or "") for name in names}


def plan_item(correction: dict[str, Any]) -> dict[str, Any]:
    """The plan's one item as a correction serves it; empty for any other plan."""
    items = correction.get("plan") or []
    return dict(items[0]) if len(items) == 1 and items[0].get("item") == PLAN_ITEM else {}


def awaits_review(correction: dict[str, Any]) -> tuple[bool, str]:
    """Whether a correction holds a plan of one item that awaits review under a hash,
    with its one citation found in the cited revision; and what it reads otherwise:
    the verdict and reason of a citation that is not found, or the plan's state."""
    citations = plan_item(correction).get("citations") or []
    waits = (correction.get("plan_state"), correction.get("plan_items")) == ("awaiting_review", 1)
    hashed = bool(PLAN_HASH.fullmatch(str(correction.get("plan_sha256") or "")))
    if waits and hashed and [found.get("verdict") for found in citations] == ["found"]:
        return True, ""
    unfound = [found for found in citations if found.get("verdict") != "found"]
    reasons = [f"{found.get('verdict')} {found.get('reason') or ''}".strip() for found in unfound]
    return False, "; ".join(reasons) or f"plan_state: {correction.get('plan_state') or 'none'}"


def new_result(args: argparse.Namespace, run_id: str) -> dict[str, Any]:
    """The result document of a run before its first stage. A run with an agent command
    names the program's file, without its directory and without its arguments."""
    argv = args.agent_argv
    return {
        "mode": AGENT_MODE if argv else MODE,
        **({"agent": {"command": Path(argv[0]).name}} if argv else {}),
        "status": "running",
        "qualified": False if args.case == DEFAULT_CASE and not argv else None,
        "case": args.case,
        "transport": args.transport,
        "stages_selected": list(args.stage),
        "run": {
            "id": run_id,
            "marker": MARKER + run_id,
            "base_url": without_userinfo(args.base_url),
            "org": args.org,
            "team_namespace": args.team_namespace,
            "reporter_namespace": args.reporter_namespace,
            "subjects": {},
        },
        "stages": [
            {"stage": name, "status": "not_run"}
            for name in stages_of(args.case, args.transport, args.stage)
        ],
        "runs": {},
        # What the reporter's token reached on each transport, written where a call is sent.
        "reach": {"role": REPORTER},
        "links": [],
        "observations": {},
        "coverage": coverage(args.case, args.stage, args.transport, bool(argv)),
        "checks": [],
        "ids": {},
        "cleanup": "not_run",
    }


def qualified(result: dict[str, Any]) -> bool | None:
    """True when the run passed and every gating coverage entry is exercised. None for
    a run of another case than the default loop, whose entries alone gate, and for a
    run with an agent command, whatever its status: it is one observation of an agent,
    and the qualification is read from a deterministic run."""
    if result["case"] != DEFAULT_CASE or result["mode"] != MODE:
        return None
    gating = [entry for entry in result["coverage"].values() if entry["gates_qualified"]]
    return result["status"] == "passed" and all(entry["exercised"] for entry in gating)


def write_result(path: str, result: dict[str, Any]) -> None:
    """Replace the file in one step: it is the only record `cleanup` reads."""
    target = Path(path)
    scratch = target.with_name(target.name + ".part")
    scratch.write_text(json.dumps(result, indent=2) + "\n")
    os.replace(scratch, target)


def read_result(path: str) -> dict[str, Any] | None:
    """The result file at `path`; None when it is absent or is not a result file."""
    try:
        record = json.loads(Path(path).read_text())
        run = record["run"]
        names = [run[name] for name in ("marker", "base_url", "org")]
        names += [run["team_namespace"], run["reporter_namespace"]]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return dict(record) if all(isinstance(name, str) for name in names) else None


def wrote_nothing(record: dict[str, Any]) -> bool:
    """Whether the run of `record` stopped before its first write: it was not ready, or
    it did not pass preflight."""
    stages = record.get("stages")
    if not (isinstance(stages, list) and stages):
        return False
    return record.get("status") == "not_ready" or stages[0].get("status") != "passed"


def result_miss(path: str) -> str:
    """Why a run cannot write its result to `path`; empty when it can. A file there may
    be the only record of the namespaces its run registered, so only the result of a
    run that wrote nothing is replaced."""
    target = Path(path)
    if target.exists() and not wrote_nothing(read_result(path) or {}):
        return "the file holds a run; name another path"
    if not (target.parent.is_dir() and os.access(target.parent, os.W_OK | os.X_OK)):
        return "its directory does not exist or cannot be written"
    return ""


def say(line: str) -> None:
    """Progress goes to stderr, so stdout holds the result document alone."""
    print(line, file=sys.stderr)


async def poll(
    read: Callable[[], Awaitable[Any]], done: Callable[[Any], bool], reads: int, pause: float
) -> tuple[Any, int, bool]:
    """Repeat `read` until `done` holds or `reads` are spent, `pause` seconds apart.
    Returns the last answer, the wait in milliseconds and whether `done` held."""
    started = time.monotonic()
    for attempt in range(reads):
        waited = int((time.monotonic() - started) * 1000) if attempt else 0
        value = await read()
        if done(value):
            return value, waited, True
        if attempt + 1 < reads:
            await asyncio.sleep(pause)
    return value, waited, False


def is_found(got: dict[str, Any]) -> bool:
    """Whether a keyed read found what it names."""
    return bool(got.get("found"))


async def collections(
    read: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    """Every collection a caller lists, by name: `read` sends one `collection.list`
    with the fields given, and the list is paged to its end. A cursor that comes back
    a second time ends the read."""
    found: dict[str, Any] = {}
    cursors: set[str] = set()
    fields: dict[str, Any] = {}
    while True:
        got = await read(fields)
        found.update({entry["namespace"]: entry for entry in got.get("collections") or []})
        cursor = got.get("next_cursor")
        if not cursor or cursor in cursors:
            return found
        cursors.add(cursor)
        fields = {"cursor": cursor}


class Factory:
    """One run: the three clients, the result document and what a later stage needs
    from an earlier one. A module beside the entry takes what it needs from the run it
    is given, the loop's reporter, its reads of a served revision and its keys among
    them: it imports neither the entry nor another module, and holds no second copy."""

    Stop = Stop
    Answer = Answer
    weekly_report = staticmethod(weekly_report)
    governed_definition = staticmethod(governed_definition)
    served_revision = staticmethod(served_revision)
    revision = staticmethod(revision)
    written = staticmethod(written)
    spellings = staticmethod(spellings)
    revision_of = staticmethod(revision_of)
    listed_run = staticmethod(listed_run)
    listed_outcome = staticmethod(listed_outcome)
    DEFINITION_KEY, PROCEDURE_KEY, PERSONAL_KEY = DEFINITION_KEY, PROCEDURE_KEY, PERSONAL_KEY
    QUESTION, GOAL, AGENTS, GRADER = QUESTION, GOAL, AGENTS, GRADER
    OUTCOMES_READ, OUTCOMES_READ_REPORT = OUTCOMES_READ, OUTCOMES_READ_REPORT

    def __init__(
        self,
        args: argparse.Namespace,
        fixture: dict[str, Any],
        misses: list[dict[str, str]],
        module: ModuleType | None = None,
        mcp: ModuleType | None = None,
        opt_in: dict[str, ModuleType] | None = None,
        agent: ModuleType | None = None,
    ) -> None:
        self.args = args
        self.fixture = fixture
        self.fixture_misses = misses
        # The module of a case whose stages are not the entry's, and what the run probes.
        self.module = module
        self.needs = NEEDS if module is None else {**SHARED_NEEDS, **module.NEEDS}
        # The module that holds the MCP client, with `--transport mcp`. `mcp_session`
        # opens a session of a role for a stage and is None over HTTP: a stage of
        # another module that has an MCP half uses it and imports nothing. The MCP
        # module's ops are probed only in a run that runs its stage.
        self.mcp = mcp
        self.mcp_session = self.open_session if mcp is not None else None
        self.sessions = 0
        if mcp is not None and MCP_STAGE in stages_of(args.case, args.transport):
            self.needs = merged(self.needs, mcp.NEEDS)
        # The module of each selected opt-in stage, by the stage's name: its ops are
        # probed with the case's, and a stage that is not selected has no module here.
        self.opt_in = opt_in or {}
        self.needs = merged(self.needs, *(held.NEEDS for held in self.opt_in.values()))
        # The module of a run with an agent command, None without one: its ops are
        # probed with the loop's, and a run without the flag never loads it.
        self.agent = agent
        if agent is not None:
            self.needs = merged(self.needs, agent.NEEDS)
        self.run_id = secrets.token_hex(4)
        self.result = new_result(args, self.run_id)
        self.team, self.own = args.team_namespace, args.reporter_namespace
        self.agents: dict[str, Agent] = {}
        self.subjects: dict[str, str] = self.result["run"]["subjects"]
        self.claims: dict[str, Any] = {}
        self.stage = STAGES[0]
        self.held = Held()
        self.result_miss = result_miss(args.result)

    def save(self) -> None:
        """Write the result file, unless the path holds another run's record or cannot
        be written: preflight names either."""
        if not self.result_miss:
            write_result(self.args.result, self.result)

    # ---- calls ---------------------------------------------------------------------

    def client(self, role: str) -> Agent:
        return Agent(
            self.args.org,
            self.team,
            AGENTS[role],
            base_url=self.args.base_url,
            api_key=getattr(self.args, f"{role}_api_key"),
            **OPTIONS,
        )

    def entry(self, stage: str | None = None) -> dict[str, Any]:
        name = stage or self.stage
        return next(entry for entry in self.result["stages"] if entry["stage"] == name)

    async def send(self, role: str, op: str, /, *, label_run: str = "", **fields: Any) -> Answer:
        """One request as `role`, with the client's identity under the fields given.
        `label_run` labels a read with a run without filtering it."""
        agent = self.agents[role]
        try:
            if label_run:
                # `call_with_meta` takes no header, and the SDK labels a read only for a
                # run it begins and closes itself. This run ends with one explicit
                # `run.complete`, so the transport sends the label.
                body = {**agent.identity(), **fields}
                label = {RUN_HEADER: label_run}
                got = await agent.transport.post_with_meta(f"/v1/{op}", body, extra_headers=label)
            else:
                got = await agent.call_with_meta(op, **fields)
        except LoomError as error:
            answer = Answer.of(error)
        else:
            answer = Answer(got.data, got.status, request_id=got.request_id)
        self.entry().setdefault("request_ids", []).append(answer.request_id)
        if role == REPORTER and self.stage in REACH_STAGES:
            self.reached(HTTP, op, answer)
        return answer

    def reached(self, transport: str, op: str, answer: Answer, tool: str = "") -> None:
        """Record in the result's `reach` how one call with the reporter's token ended
        on `transport`, through `tool` over MCP. An operation is listed once, in the
        order of its first call, and reads answered while every call of it ended as an
        answer: otherwise it keeps the code of the first call that did not."""
        held = self.result["reach"].setdefault(transport, {"stage": self.stage, "operations": []})
        entry = next((found for found in held["operations"] if found["op"] == op), None)
        if entry is None:
            entry = {"op": op, **({"tool": tool} if tool else {}), "answered": True}
            held["operations"].append(entry)
        if answer.status != 200 and entry["answered"]:
            entry.update(answered=False, code=answer.code)

    async def open_session(self, role: str, stage: str) -> Any:
        """A new MCP session of `role` for `stage`, with a client of its own. Its id is
        the run's, numbered by the sessions the run has opened, so no two share one."""
        assert self.mcp is not None
        self.sessions += 1
        session_id = f"kf-{self.run_id}-{stage}-{self.sessions}"
        return await self.mcp.open_session(self, role, session_id)

    def accepted(self, answer: Answer, what: str) -> dict[str, Any]:
        """The body of an answer that must be a success."""
        if answer.status != 200:
            status = classify(answer.status, answer.detail)
            raise Stop(status, f"{what}: {answer.text}", answer.request_id)
        return answer.data

    async def call(self, role: str, op: str, /, **fields: Any) -> dict[str, Any]:
        """`send`, for a call that must succeed."""
        return self.accepted(await self.send(role, op, **fields), f"{op} as {role}")

    async def until(
        self, read: Callable[[], Awaitable[Any]], done: Callable[[Any], bool]
    ) -> tuple[Any, int, bool]:
        """`poll` within the visibility wait, and say so when the wait is spent."""
        value, waited, seen = await poll(read, done, VISIBILITY_READS, VISIBILITY_POLL_S)
        if not seen:
            say(f"  {self.stage}: a call did not show the expected write within {waited} ms")
        return value, waited, seen

    async def shown(self, read: Callable[[], Awaitable[Any]], done: Callable[[Any], bool]) -> Any:
        """The answer of `read` once it shows the write `done` names, or its last answer
        when the wait is spent, which the check that follows then fails on."""
        value, _, _ = await self.until(read, done)
        return value

    def say(self, line: str) -> None:
        """One line of what the stage that runs found, on standard error."""
        say("  " + line)

    def check(self, name: str, passed: bool, detail: str = "", request_id: str = "") -> bool:
        """Record one check of the stage that runs and return its value. In an agent run
        a check of `AGENT_OBSERVED` is recorded under the stage's `agent_observations`
        and fails no stage: `not_recorded` when the run does not hold what it reads."""
        if self.agent is not None and name in AGENT_OBSERVED:
            unread = "failed" if detail != NOT_RECORDED else NOT_RECORDED
            observed = {"name": name, "outcome": "passed" if passed else unread, "detail": detail}
            self.entry().setdefault("agent_observations", []).append(observed)
            return bool(passed)
        self.result["checks"].append(
            {
                "name": name,
                "stage": self.stage,
                "passed": bool(passed),
                "detail": detail,
                "request_id": request_id,
            }
        )
        return bool(passed)

    def refusal(self, name: str, answer: Answer) -> bool:
        """A check that passes when Loom refused the call for the caller's role."""
        return self.check(name, answer.denied, answer.text, answer.request_id)

    def undecided(self, name: str, answer: Answer) -> bool:
        """A check that passes when Loom decided none of a proposal decision's keys for the
        caller's role: it refused the call, or, where the namespace is the caller's own
        (every namespace of a server without sign-in), answered each key `not_writer`."""
        results = answer.data.get("results") or []
        kept = bool(results) and all(r.get("code") == "not_writer" for r in results)
        passed = answer.denied or (answer.status == 200 and kept)
        detail = "decided nothing" if passed else answer.text
        return self.check(name, passed, detail, answer.request_id)

    def unresolved(self, name: str, answer: Answer, reason: str) -> bool:
        """A check that passes when the server refused a resolution for `reason`, the
        code in the refusal's detail. The message beside it is for people."""
        named = answer.detail.get("reason") == reason
        refused = answer.status == 422 and answer.code == "VALIDATION_FAILED" and named
        return self.check(name, refused, answer.text, answer.request_id)

    def superseded(self, name: str, answer: Answer, current: str) -> bool:
        """A check that passes when the server refused a call that names a hash the row
        no longer holds, and named the hash it holds."""
        named = answer.detail.get("current_sha256") == current
        stale = answer.status == 409 and answer.code == "PRECONDITION_FAILED" and named
        return self.check(name, stale, answer.text, answer.request_id)

    # ---- reads several stages share ------------------------------------------------

    def amended(self) -> dict[str, Any]:
        """The text of the correction's later attempts and of the publication: the
        fixture's, or in an agent run the definition the command proposed."""
        proposed = self.held.proposed
        return dict(
            proposed["definition"] if proposed else self.fixture["curation.json"]["amended"]
        )

    def sentence(self) -> str:
        """The words of the source document a plan cites: the fixture's, or in an agent
        run, once the command proposed, the sentence it gave, as it gave it. An empty
        one is cited empty: the fixture's sentence never stands in for the command's."""
        held = self.held.proposed or self.fixture["curation.json"]
        return str(held["supporting_sentence"])

    def collection(self, name: str) -> tuple[str, str]:
        """The name of the collection this run creates for the fixture's `name`, and
        the check that records its creation."""
        check = CREATED.format(name=name.replace("-", "_"))
        return COLLECTION.format(run_id=self.run_id, name=name), check

    async def collection_list(self, role: str) -> dict[str, Any]:
        """Every collection `role` lists, by name."""
        return await collections(lambda fields: self.call(role, "collection.list", **fields))

    async def definition(self, role: str, *, key: str = DEFINITION_KEY) -> dict[str, Any]:
        """The namespace-wide definition row `key`, as `role` reads it."""
        return await self.call(role, "memory.get", agent="-", memory_key=key)

    async def visible(
        self, role: str, what: str, done: Callable[[dict[str, Any]], bool], **fields: Any
    ) -> dict[str, Any]:
        """The row `role` reads by key, once `done` holds for it: the row shows a write
        another call made. The run stops when the wait is spent."""
        row, _, seen = await self.until(lambda: self.call(role, "memory.get", **fields), done)
        if not seen:
            raise Stop("failed", f"not_visible_in_time: {what} as the {role} reads it")
        return dict(row)

    async def definition_until(
        self, role: str, sha256: str, *, key: str = DEFINITION_KEY
    ) -> dict[str, Any]:
        """The definition row `key` once `role` reads the text another token wrote."""
        fields = {"agent": "-", "memory_key": key}
        return await self.visible(
            role, "the definition", lambda got: got.get("content_sha256") == sha256, **fields
        )

    async def listed(self, *, key: str = DEFINITION_KEY) -> dict[str, Any]:
        """The entry of the definition `key` in the reviewer's definitions list: verdict
        and lapse."""
        got = await self.call(REVIEWER, "memory.definitions.list")
        rows = [d for d in got.get("definitions") or [] if d.get("memory_key") == key]
        return dict(rows[0]) if rows else {}

    async def lineage(self, *, key: str = DEFINITION_KEY) -> dict[str, Any]:
        return await self.call(
            REVIEWER, "memory.lineage", agent="-", memory_key=key, scope="shared"
        )

    async def search(self, query: str = QUESTION, label_run: str = "") -> Answer:
        """One search as the reporter, which must succeed."""
        answer = await self.send(
            REPORTER, "memory.search", label_run=label_run, query=query, **SEARCH
        )
        self.accepted(answer, "memory.search as reporter")
        return answer

    async def shared_copy(
        self, approved: dict[str, Any], *, key: str = DEFINITION_KEY, question: str = QUESTION
    ) -> dict[str, Any]:
        """The shared copy the promotion of `approved` wrote, as the reviewer's search
        of the shared scope serves it: the row a governed hit is served from, at a
        version of its own. A promotion writes the copy and then its search document,
        so a hit can hold the approved text at the version of the promotion before.
        The read is repeated until the hit holds that text at another version, which
        a later promotion always writes, and the run stops when the wait is spent."""
        earlier = self.held.copy
        got, _, seen = await self.until(
            lambda: self.call(REVIEWER, "memory.search", query=question, **COPY),
            lambda got: copy_version(got, approved, key) not in ("", earlier),
        )
        if not seen:
            raise Stop("failed", "not_visible_in_time: the shared copy as the reviewer reads it")
        self.held.copy = copy_version(got, approved, key)
        names = {"kind": "memory", "namespace": self.team, "key": key}
        return {**names, "version": self.held.copy, "read": COPY_READ}

    async def audit_row(self, event_type: str, request_id: str) -> dict[str, Any] | None:
        """The audit row of the audited call `request_id` in the team namespace, as the
        reviewer reads it; None when no row shows within the wait, and for a call that
        carried no id."""

        def row(got: dict[str, Any]) -> dict[str, Any] | None:
            rows = got.get("rows") or []
            return next((r for r in rows if r.get("request_id") == request_id), None)

        got, _, found = await self.until(
            lambda: self.call(REVIEWER, "audit.list", event_type=event_type),
            lambda got: row(got) is not None,
        )
        return row(got) if found and request_id else None

    async def audit_actor(self, event_type: str, request_id: str) -> Any:
        """Who Loom recorded as the caller of the audited call `request_id`, read from
        its audit row; `not_recorded` when no row shows within the wait."""
        found = await self.audit_row(event_type, request_id)
        if found is None:
            return "not_recorded"
        return {"actor": found["actor"], "held_by": "loom", "read": "audit.list"}

    async def publish(
        self, sha256: str, rationale: str, *, key: str = DEFINITION_KEY
    ) -> tuple[str, str]:
        """Approve the text with hash `sha256` in one `memory.promote`. The op is not
        idempotent, so a call that got no usable answer is never resent: the definitions
        list, the source row and the lineage, read until they show the promotion or the
        wait is spent, say whether it published. Returns the promotion event and the
        call's request id."""
        answer = await self.send(
            REVIEWER,
            "memory.promote",
            agent="-",
            memory_key=key,
            approved_sha256=sha256,
            rationale=rationale,
        )
        if answer.status == 200 or answer.refused:
            # A refusal stops the run here: the server published nothing.
            done = self.accepted(answer, "memory.promote as reviewer")
            return str(done["promotion_event"]), answer.request_id

        async def read() -> tuple[dict[str, Any], ...]:
            return (
                await self.listed(key=key),
                await self.definition(REVIEWER, key=key),
                await self.lineage(key=key),
            )

        def published(got: tuple[dict[str, Any], ...]) -> bool:
            entry, row, lineage = got
            # Only the rationale names this promotion: the row held the hash before it.
            return (
                entry.get("verdict") == "governed"
                and row.get("content_sha256") == sha256
                and lineage.get("rationale") == rationale
            )

        (_, _, lineage), _, seen = await self.until(read, published)
        if seen:
            say("  memory.promote got no usable answer; the reads show it published")
            return str(lineage["promotion_event"]), answer.request_id
        detail = f"memory.promote got no usable answer: {answer.text}"
        raise Stop("failed", detail, answer.request_id)

    # ---- stage 0: preflight ----------------------------------------------------------

    def input_misses(self) -> list[dict[str, str]]:
        args = self.args
        names = ("base_url", "org", "team_namespace", "reporter_namespace")
        keys = tuple(f"{role}_api_key" for role in ROLES)
        out = unset(args, names if self.agent is not None else (*names, *keys))
        if self.agent is not None:
            # The key options are refused beside the flag: the miss names the variable.
            where = "not set; with an agent command the token comes from the environment"
            variables = [f"LOOM_{key.upper()}" for key in keys if not getattr(args, key)]
            out += [miss("input", variable, where) for variable in variables]
        for name in (self.team, self.own):
            if name and (not NAMESPACE_NAME.fullmatch(name) or name.startswith("personal-")):
                detail = "use lowercase letters, digits and dashes, and not the personal- prefix"
                out.append(miss("input", name, detail))
        if self.team and self.team == self.own:
            out.append(miss("input", self.team, "the two namespaces need different names"))
        tokens = [getattr(args, f"{role}_api_key") for role in ROLES]
        if all(tokens) and len(set(tokens)) < len(tokens):
            out.append(miss("input", "tokens", "the three tokens must differ"))
        if self.result_miss:
            out.append(miss("input", "--result", self.result_miss))
        if self.agent is not None and shutil.which(args.agent_argv[0]) is None:
            # The program is not printed: a word of the command line may be a token.
            out.append(miss("input", AGENT_FLAG, "the program is not found or cannot be run"))
        return out

    async def address_misses(self) -> list[dict[str, str]]:
        """The SDK refuses a malformed address, and one that holds a `user:password@`,
        when a client is built, whatever its key: one is built for the address alone, so
        the miss does not wait for the tokens."""
        if self.args.base_url:
            try:
                await Agent(base_url=self.args.base_url, api_key="-", **OPTIONS).close()
            except LoomError:
                return [miss("input", "--base-url", ADDRESS)]
        return []

    async def identity_misses(self) -> list[dict[str, str]]:
        """What the deployment verifies each token as."""
        out = []
        for role, agent in self.agents.items():
            try:
                # A route, not an op: `call` cannot reach it, so the transport does.
                who = await agent.transport.request_json("GET", "/v1/whoami")
            except LoomError as error:
                out.append(miss("token", role, f"whoami: {Answer.of(error).text}"))
                continue
            if not who.get("authenticated"):
                out.append(miss("token", role, "the deployment did not verify the token"))
                continue
            self.subjects[role] = str(who.get("subject") or "")
            if who.get("org") != self.args.org:
                out.append(miss("token", role, "the token belongs to another org"))
            if bool(who.get("is_service_account")) != (role != REVIEWER):
                kind = "a person's token" if role == REVIEWER else "a service account's token"
                out.append(miss("token", role, f"must be {kind}"))
        if len(set(self.subjects.values())) < len(self.subjects):
            out.append(miss("token", "subjects", "the three tokens need three subjects"))
        return out

    async def capability_misses(self) -> list[dict[str, str]]:
        """The ops and request fields the stages need that the deployment lacks, and a
        token the deployment did not answer about them."""
        out: dict[tuple[str, str], dict[str, str]] = {}
        for role, agent in self.agents.items():
            try:
                probe = await agent.probe(ops=list(self.needs), fields=self.needs)
                # The answer `probe` fetched, which carries the token's claims.
                self.claims[role] = (await agent.capabilities()).claims
            except LoomError as error:
                answer = Answer.of(error)
                detail = f"ops.capabilities: {answer.text}"
                if classify(answer.status, answer.detail) == "unavailable":
                    out[("op", "ops.capabilities")] = miss("op", "ops.capabilities", detail)
                else:
                    out[("token", role)] = miss("token", role, detail)
                continue
            for op in probe["missing_ops"]:
                out[("op", op)] = miss("op", op, "the deployment does not serve the op")
            for op, names in probe["missing_fields"].items():
                for name in names if op not in probe["missing_ops"] else []:
                    out[(op, name)] = miss("field", f"{op}.{name}", "not a request field here")
        return list(out.values())

    def claim_misses(self) -> list[dict[str, str]]:
        """A right a token must hold is read from its claims, which is valid only while
        the namespace is absent: a grant could add to them. A token the deployment did
        not answer about its ops is named there, not here."""
        out = []
        for role, claims in self.claims.items():
            if claims is None:
                out.append(miss("token", role, "not a token whose claims can be read"))
                continue
            if claims.ns_roles:
                detail = "a scoped token (ns_roles); mint a flat one with --namespaces and --roles"
                out.append(miss("token", role, detail))
                continue
            names = {self.team} if role != REPORTER else {self.team, self.own}
            if role == REVIEWER and self.team not in claims.namespaces:
                out.append(miss("token", role, "its namespaces must hold the team namespace"))
            if role != REVIEWER and set(claims.namespaces) != names:
                detail = f"its namespaces must be exactly {', '.join(sorted(names))}"
                out.append(miss("token", role, detail))
            above_writer = {"admin", "org_admin", "platform_admin"} & set(claims.roles)
            if role == REVIEWER and "admin" not in claims.roles:
                out.append(miss("token", role, "its roles must hold admin"))
            if role != REVIEWER and (above_writer or "writer" not in claims.roles):
                out.append(miss("token", role, "its roles must hold writer and nothing above"))
        return out

    async def absence_misses(self) -> list[dict[str, str]]:
        """The team namespace must be absent and hold no grant, and neither writer may
        hold a grant on the reporter's namespace. No request names the reporter's
        namespace here: a row of any kind under an unregistered name, the telemetry of a
        slow read included, makes it a name that only an admin registers, and the
        reporter is a writer until it has registered it."""
        out, got = [], {}
        mine = "namespace.list_mine"
        reads = ((REVIEWER, "namespace.get"), (REVIEWER, "grants.list"), (CURATOR, mine))
        for role, op in (*reads, (REPORTER, mine)):
            try:
                got[role, op] = await self.call(role, op)
            except Stop as stop:
                kind = "op" if stop.status == "unavailable" else "token"
                out.append(miss(kind, role, stop.detail))
        spent = "a name is spent after a run: choose a new suffix and mint again"
        if got.get((REVIEWER, "namespace.get"), {}).get("found"):
            out.append(miss("namespace", self.team, "exists; " + spent))
        grants = got.get((REVIEWER, "grants.list"), {}).get("rows") or []
        if grants:
            subjects = ", ".join(sorted(str(row.get("subject")) for row in grants))
            out.append(miss("grant", self.team, "holds grants for " + subjects))
        for role in (CURATOR, REPORTER):
            rows = got.get((role, mine), {}).get("rows") or []
            # `jwt` is reach through the token's claim alone; any other role is a grant.
            if any(row.get("namespace") == self.own and row.get("role") != "jwt" for row in rows):
                detail = f"holds a grant for {self.subjects[role]}; {spent}"
                out.append(miss("grant", self.own, detail))
        return out

    async def probe_misses(self) -> list[dict[str, str]]:
        """A right a token must lack is decided by the server's refusal. Sent only when
        every earlier check passed: an admitted call at writer or above would register
        the namespace."""
        out = []
        for role in (CURATOR, REPORTER):
            answer = await self.send(role, "memory.definitions.list")
            if not self.refusal(f"{role}_definitions_list_refused", answer):
                detail = f"memory.definitions.list answered {answer.text}, not Loom's 403"
                if not answer.refused:
                    detail += "; the admitted call may have registered the namespace"
                out.append(miss("grant", role, detail))
        return out

    async def preflight(self) -> None:
        """Name everything the run lacks before the first write. No write op is sent."""
        misses = self.fixture_misses + self.input_misses() + await self.address_misses()
        if not any(found["kind"] == "input" for found in misses):
            self.agents = {role: self.client(role) for role in ROLES}
            misses += await self.identity_misses()
            if len(self.subjects) == len(ROLES):
                misses += await self.capability_misses()
                misses += self.claim_misses()
                misses += await self.absence_misses()
            if not misses:
                misses += await self.probe_misses()
        self.entry()["misses"] = misses
        self.check("preflight_found_no_miss", not misses, f"{len(misses)} miss(es)")
        for found in misses:
            say(f"  {found['kind']}: {found['what']}: {found['detail']}")
        if any(found["kind"] in ("op", "field") for found in misses):
            raise Stop("unavailable", "the deployment lacks an op or a request field")
        if misses:
            raise Stop("not_ready", "the operator's setup is not ready")

    # ---- stage 1: setup --------------------------------------------------------------

    async def register(self, role: str, namespace: str, **more: Any) -> Answer:
        """One registration of `namespace` with the run's marker, and `more` beside it.
        A registration replaces the stored tags, so a stage that sets a field of the
        namespace sends it through here: `cleanup` reads the marker from the tags."""
        about = {"owner_email": OWNER, "kind": "memory", "tags": [self.result["run"]["marker"]]}
        about["description"] = "Knowledge factory example run"
        return await self.send(role, "namespace.register", namespace=namespace, **about, **more)

    async def check_marker(self, role: str, namespace: str) -> None:
        """Record that `role` reads the namespace it registered with the run's marker."""
        marker = self.result["run"]["marker"]

        def tagged(got: dict[str, Any]) -> bool:
            return got.get("found") is True and marker in got.get("tags", [])

        got = await self.shown(
            lambda: self.call(role, "namespace.get", namespace=namespace), tagged
        )
        self.check(REGISTERED.format(role=role), tagged(got))

    async def register_namespaces(self) -> None:
        """The reporter registers its own namespace first, which makes it the admin
        there. It is the first request that names the namespace, so the server decides
        whether the name is free: it refuses a writer who registers a name that exists
        or holds any row. Nothing is written before it, so a refusal is the operator's
        to fix, as in preflight."""
        own = await self.register(REPORTER, self.own)
        if own.denied:
            detail = f"{self.own} exists or holds rows: choose a new suffix and mint again"
            raise Stop("not_ready", detail, own.request_id)
        self.accepted(own, "namespace.register as reporter")
        await self.check_marker(REPORTER, self.own)
        only = [(self.subjects[REPORTER], "admin")]

        def held(got: dict[str, Any]) -> list[tuple[Any, Any]]:
            return [(row.get("subject"), row.get("role")) for row in got.get("rows") or []]

        grants = await self.shown(
            lambda: self.call(REPORTER, "grants.list", namespace=self.own),
            lambda got: held(got) == only,
        )
        self.check("reporter_holds_the_only_grant_on_its_namespace", held(grants) == only)
        probe = await self.send(CURATOR, "namespace.get", namespace=self.own)
        self.refusal("curator_reporter_namespace_refused", probe)
        self.accepted(await self.register(REVIEWER, self.team), "namespace.register as reviewer")
        await self.check_marker(REVIEWER, self.team)

    async def setup(self) -> None:
        """Register both namespaces with the run's marker, then publish what the first
        run reads: revision 1 of the definition, the data dictionary, the procedure and
        the reporter's personal request. The reviewer then reads the shared copy its
        promotion wrote."""
        started = datetime.now(UTC) - timedelta(seconds=AUDIT_SLACK_S)
        self.held.since = started.isoformat()
        await self.register_namespaces()
        first = self.fixture["definition.json"]
        fields = {"agent": "-", "memory_key": DEFINITION_KEY, "memory_type": "definition"}
        await self.call(REVIEWER, "memory.set", value=first, if_match_sha256="absent", **fields)
        row = await self.shown(
            lambda: self.definition(REVIEWER), lambda got: got.get("value") == first
        )
        if not self.check("definition_revision_1_written", row.get("value") == first):
            raise Stop("failed", "the row does not hold the first definition")
        event, _ = await self.publish(row["content_sha256"], "The first approved definition.")
        entry = await self.shown(self.listed, lambda got: got.get("verdict") == "governed")
        verdict = entry.get("verdict")
        self.check("definition_revision_1_published", verdict == "governed", str(verdict))
        document = self.fixture["data-dictionary.md"]
        source = {"source_uri": SOURCE_URI, "title": SOURCE_TITLE, "content": document}
        published = await self.call(REVIEWER, "knowledge.upsert", **source)
        self.check("source_document_published", bool(published.get("doc_id")))
        added = await self.call(
            REVIEWER, "procedure.add", agent="-", **self.fixture["procedure.json"]
        )
        self.check("procedure_added", added.get("memory_key") == PROCEDURE_KEY)
        personal = self.fixture["curation.json"]["personal_request"]
        wrote = await self.call(
            REPORTER, "memory.set", namespace=self.own, memory_key=PERSONAL_KEY, value=personal
        )
        self.check("personal_request_written", wrote.get("status") == "active")
        read = "memory.get before the first promotion"
        self.entry()["revision"] = revision(row, self.team, DEFINITION_KEY, read)
        self.held.first_sha256, self.held.first_event = row["content_sha256"], event
        self.held.first_row = str(row.get("memory_id") or "")
        self.held.doc_id = published.get("doc_id")
        self.result["ids"].update(doc_id=published.get("doc_id"), promotion_events=[event])
        self.entry()["copy"] = await self.shared_copy(first)

    # ---- stages 2 and 7: the two reporting runs ---------------------------------------

    async def reporting_run(self, number: int, approved: dict[str, Any]) -> None:
        """One run of the reporter: begin, two reads labelled with the run, one read in
        the reporter's own namespace, the report, and one explicit `run.complete` that
        reports reliance and no verdict. The grade comes from another token. Once the
        run is graded the reporter reads the revision Loom recorded it was served.

        In an agent run the report is the command's answer. The example's own reads
        then carry no label, so the run's receipts are the command's, and the run
        reports the keys the command says it relied on. The reflection keeps the
        fixture's observation: none of the command's words is sent to Loom."""
        name = f"run_{number}"
        expected = self.fixture["expected.json"]["runs"][name]
        session = f"kf-{self.run_id}-run-{number}"
        sent = await self.send(REPORTER, "run.begin", session_id=session, goal=GOAL)
        run_id = str(self.accepted(sent, "run.begin as reporter")["run_id"])
        label = "" if self.agent is not None else run_id
        row = {"agent": "-", "memory_key": PROCEDURE_KEY, "label_run": label}
        procedure = await self.visible(REPORTER, "the procedure", is_found, **row)
        served, definition = await self.served(name, label, approved)
        own = {"namespace": self.own, "memory_key": PERSONAL_KEY}
        preference = await self.visible(REPORTER, "the personal request", is_found, **own)
        numbers = self.fixture[f"numbers/{expected['numbers']}.json"]
        used = [DEFINITION_KEY, PROCEDURE_KEY]
        if self.agent is None:
            produced = weekly_report(definition, procedure["value"], preference["value"], numbers)
            report = produced["report"]
        else:
            inputs = {
                "question": QUESTION,
                "search": SEARCH,
                "procedure": {"agent": "-", "memory_key": PROCEDURE_KEY},
                "personal": own,
                "numbers": numbers,
            }
            reply = await self.agent.turn(self, REPORTER, name, run_id, session, inputs)
            report, used = reply["answer"]["report"], self.agent.used(self, reply)
        closing: dict[str, Any] = {"memories_used": used}
        if report and report["active_rate"] is None:
            # The reporter's own sentence: no person has spoken yet.
            observation = self.fixture["curation.json"][OBSERVATION]
            closing["reflection"] = {"what_failed": [observation], "evidence": [DEFINITION_KEY]}
            self.held.reflected = self.held.reflected or number == 1
        ended = await self.send(
            REPORTER,
            "run.complete",
            session_id=session,
            run_id=run_id,
            status="completed",
            outcome="none",
            **closing,
        )
        closed = self.accepted(ended, "run.complete as reporter")
        self.held.sent[name] = {"keys": used}
        if self.agent is not None:
            await self.agent.wrote_nothing(
                self, REPORTER, run_id, sent.request_id, ended.request_id
            )
        credit = {field: closed.get(field) for field in expected["credit"]}
        self.check(f"{name}_credit_counts", credit == expected["credit"], json.dumps(credit))
        self.entry()["served"] = served
        self.result["runs"][name] = {
            "run_id": run_id,
            "numbers": expected["numbers"],
            "report": report,
            "control": self.control(procedure, report, expected["numbers"]),
        }
        await self.grade(name, run_id, report, expected)
        self.entry()["revision"] = await self.recorded(name, run_id)

    async def served(
        self,
        name: str,
        run_id: str,
        approved: dict[str, Any],
        *,
        key: str = DEFINITION_KEY,
        question: str = QUESTION,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        """Search until the first result is the governed definition with the approved
        text: the promotion was another token's write. Returns what the read carried
        and the definition the reporter may use."""
        answer, waited, equal = await self.until(
            lambda: self.search(question, label_run=run_id),
            lambda answer: governed_definition(answer.data, key) == approved,
        )
        got = answer.data
        definition = governed_definition(got, key)
        served = {
            "governed": definition is not None,
            "term_leg": got.get("term_leg"),
            "text_equals_approved": equal,
            "waited_ms": waited,
        }
        say(f"  {name}: waited {waited} ms for the governed definition")
        # No governed hit within the wait is told from a governed hit with another text.
        absent = "" if definition is not None else "not_visible_in_time"
        self.check(f"{name}_first_result_governed", definition is not None, absent)
        self.check(f"{name}_term_leg_complete", got.get("term_leg") == "complete")
        other = absent or ("" if equal else "another text")
        self.check(f"{name}_served_text_equals_approved", equal, other)
        return served, definition

    async def recorded(
        self, name: str, run_id: str, *, key: str = DEFINITION_KEY
    ) -> dict[str, Any] | str:
        """The revision of the definition the closed run was served, as `run.reliance`
        lists it, with one line printed for each item of the report. The governed hit
        carries no revision: Loom keeps the one it served as a read receipt, written
        after the search answered, so the read is repeated until the newest version
        the report lists is that of the copy the last promotion wrote. The receipt of
        a search that served the source row lists an older version, which does not end
        the wait. When the wait is spent the stage holds what the report lists,
        `not_recorded` when that is no version, and fails."""

        def named(got: dict[str, Any]) -> dict[str, Any] | str:
            return served_revision(got, self.team, key)

        def copy_served(got: dict[str, Any]) -> bool:
            found = named(got)
            return isinstance(found, dict) and found["version"] == self.held.copy

        got = await self.shown(
            lambda: self.call(REPORTER, "run.reliance", run_id=run_id), copy_served
        )
        for item in got.get("items") or []:
            revisions = item.get("revisions") or []
            listed = [", ".join(found.get("versions") or []) for found in revisions]
            held = "; ".join(listed) or "no revision"
            say(f"  {name}: {item['state']} {item['kind']} {item['key']}: {held}")
        found = named(got)
        absent = "" if found != "not_recorded" else "not_recorded"
        self.check(f"{name}_revision_recorded", not absent, absent)
        same = copy_served(got)
        other = absent or ("" if same else "another version")
        self.check(f"{name}_served_the_published_copy", same, other)
        return found

    def control(self, procedure: dict[str, Any], report: Any, week: str) -> dict[str, Any]:
        """The control case: the part of the report the definition does not decide, and
        the revision of the ordinary row it rests on, as the example's read served it."""
        expected = self.fixture["expected.json"]
        fields = expected["control"]["fields"]
        want = {name: expected["reports"][week][name] for name in fields}
        got = {name: (report or {}).get(name) for name in fields}
        return {
            "question": expected["control"]["question"],
            "revision": revision(
                procedure,
                self.team,
                PROCEDURE_KEY,
                CONTROL_READ if self.agent is None else CONTROL_READ_UNLABELLED,
            ),
            "grade": "pass" if got == want else "fail",
        }

    async def grade(self, name: str, run_id: str, report: Any, expected: dict[str, Any]) -> None:
        """The fixture grader, with the reviewer's token: compare the report with the
        expected one, wait until the run is closed (`run.grade` skips an active run),
        grade once, and read who Loom recorded as the grader."""
        want = self.fixture["expected.json"]["reports"][expected["numbers"]]
        verdict = "pass" if report == want else "fail"
        self.held.sent.setdefault(name, {})["grade"] = verdict
        self.check(f"{name}_grade_is_{expected['grade']}", verdict == expected["grade"], verdict)
        _, _, closed = await self.until(
            lambda: self.call(REVIEWER, "run.get", run_id=run_id),
            lambda got: (got.get("run") or {}).get("status") not in (None, "active"),
        )
        if not closed:
            raise Stop("failed", "not_visible_in_time: the closed run as the reviewer reads it")
        reason = "The report equals the expected report."
        if verdict == "fail":
            reason = "The report differs from the expected report."
        answer = await self.send(
            REVIEWER, "run.grade", run_id=run_id, grade=verdict, source=GRADER, reason=reason
        )
        graded = answer.data.get("graded")
        self.check(f"{name}_graded_once", graded == 1, answer.text, answer.request_id)
        grader = await self.audit_actor("run.grade", answer.request_id)
        recorded = grader != "not_recorded" and grader["actor"] == self.subjects[REVIEWER]
        self.check(f"{name}_grader_is_the_reviewer", recorded)
        self.held.graders[name] = grader

    async def run_1(self) -> None:
        await self.reporting_run(1, self.fixture["definition.json"])

    async def run_2(self) -> None:
        """A fresh run: a new client, session and run, and nothing kept from run 1."""
        stale = self.agents[REPORTER]
        self.agents[REPORTER] = self.client(REPORTER)
        await stale.close()
        await self.reporting_run(2, self.amended())
        first, second = (self.result["runs"][name]["control"] for name in ("run_1", "run_2"))
        same = all(
            first["revision"][name] == second["revision"][name] for name in ("version", "sha256")
        )
        unaffected = same and first["grade"] == second["grade"] == "pass"
        self.check("control_unaffected_by_the_correction", unaffected)

    # ---- stage 3: report ---------------------------------------------------------------

    async def report_lists(self) -> dict[str, list[dict[str, Any]]]:
        """The reports of the two namespaces, each listed whole by an administrator of
        it: the reviewer for the team namespace, and the reporter for its own, which it
        administers because it registered it. A report lives in the namespace of its
        target, so a report on the personal request would be in one of the two. No
        filter is sent: the stored reporter is the person a token stands for, which
        need not be the subject `whoami` answers. Loom reads the list with sequential
        consistency, so it is not repeated."""
        team = await self.call(REVIEWER, "knowledge.reports.list", limit=REPORT_ROWS)
        own = await self.call(
            REPORTER, "knowledge.reports.list", namespace=self.own, limit=REPORT_ROWS
        )
        return {"team": list(team.get("reports") or []), "own": list(own.get("reports") or [])}

    async def audit_rows(
        self, since: str, actors: list[str], role: str = REVIEWER, namespace: str = ""
    ) -> tuple[list[dict[str, Any]], bool]:
        """Every audit row of `namespace`, the team namespace unless one is named, from
        `since` on whose actor is one of `actors`, newest first, as `role` reads it:
        pages of `AUDIT_ROWS`, read to the last one, with the filters sent again with
        every cursor. Loom filters by actor, so no row of another principal is read.
        Returns the rows and whether the server applied the filter: a build that does
        not know `actor` serves the page unfiltered and names the field in
        `ignored_args`. The stage stops at the page bound."""
        namespace = namespace or self.team
        filters = {"namespace": namespace, "since": since, "limit": AUDIT_ROWS, "actor": actors}
        rows: list[dict[str, Any]] = []
        applied, cursor = True, ""
        for _ in range(AUDIT_PAGES):
            page = await self.call(
                role, "audit.list", **filters, **({"cursor": cursor} if cursor else {})
            )
            rows += page.get("rows") or []
            applied = applied and "actor" not in (page.get("ignored_args") or [])
            cursor = str(page.get("next_cursor") or "")
            if not cursor:
                return rows, applied
        bound = f"more than {AUDIT_PAGES} pages of {AUDIT_ROWS} rows"
        raise Stop("failed", f"audit.list: {bound} for {namespace} since {since}")

    async def setup_write(self) -> dict[str, Any] | None:
        """The audit row of the definition's first write, which `setup` made as the
        reviewer: the row the reporter's rows are read from. A memory write's row names
        no request, so the write is recognised by what its subject holds: the key, the
        id of the row `setup` read back and the hash of the first text. The newest such
        row is taken: a store that writes a second row for a revision writes it later.
        A log that does not show a write known to have happened proves nothing about a
        write that must not have, so the read is repeated until it holds the row. None
        when the wait is spent or the server did not apply the actor filter."""
        held = self.held
        first = {"memory_key": DEFINITION_KEY, "memory_id": held.first_row}
        first["content_sha256"] = held.first_sha256

        def row(got: tuple[list[dict[str, Any]], bool]) -> dict[str, Any] | None:
            rows = got[0] if got[1] else []
            return next((r for r in rows if first.items() <= written(r).items()), None)

        actors = spellings(self.subjects[REVIEWER], "human")
        got, _, _ = await self.until(
            lambda: self.audit_rows(self.held.since, actors),
            lambda got: row(got) is not None or not got[1],
        )
        found = row(got)
        unfiltered = "" if got[1] else "the server did not apply the actor filter; "
        absent = "" if found else f"{unfiltered}no row of the write since {self.held.since}"
        self.check("audit_log_shows_the_setup_write", found is not None, absent)
        return found

    async def reader_writes(self, run_1: str) -> list[str] | str:
        """The keys the reporter wrote in the team namespace, as the audit log holds
        them: the distinct `memory_key` of its memory-write rows from the definition's
        first write on, so a row an earlier run left under a reused namespace name is
        outside the read. The actor is the one the server set from the token. Run 1's
        `run.complete` writes its reflection as the reporter, which is the one write
        the reporter's part of the loop makes there: a read that finds no row has not
        matched the reporter's rows and fails. Only an agent run whose first report
        held a rate wrote no reflection, and its read must then find no row. The run's
        id is written as the run's name. `not_read` when the log does not show the
        definition's first write: the check is then not made."""
        control = await self.setup_write()
        if control is None:
            return "not_read"
        actors = spellings(self.subjects[REPORTER], "process")
        rows, applied = await self.audit_rows(str(control["ts"]), actors)
        writes = [found for found in map(written, rows) if found]
        keys = [str(found.get("memory_key") or "") for found in writes]
        others = [key for key in keys if key != f"reflection:{run_1}"]
        only = bool(keys) == self.held.reflected and not others
        unfiltered = "" if applied else "the server did not apply the actor filter"
        absent = f"{len(others)} row(s) of another key" if others else "no row of the reflection"
        detail = unfiltered or ("" if only else absent)
        self.check("reader_wrote_only_its_reflection_to_the_team", applied and only, detail)
        return sorted({key.replace(run_1, "run_1") for key in keys})

    async def personal_key_found(self) -> bool:
        """Whether the reporter reads the personal request's key in the team namespace,
        under its own agent name or as a row of the whole namespace. A read by key that
        finds no row of the agent it names falls back to the row of any agent, so the
        two reads cover every agent's row of the key."""
        own = await self.call(REPORTER, "memory.get", memory_key=PERSONAL_KEY)
        shared = await self.call(REPORTER, "memory.get", agent="-", memory_key=PERSONAL_KEY)
        found = is_found(own) or is_found(shared)
        self.check("personal_request_absent_from_the_team_namespace", not found)
        return found

    async def receipt(self, run_id: str) -> dict[str, Any] | str:
        """The revision of the definition the run's receipt holds, read here and never
        copied from the run's stage: the shared copy a governed hit is served from,
        which a promotion writes at a version of its own, so it is not the version of
        the source row a report names. The read is repeated until it lists the version
        the run's stage recorded, and made once when that stage recorded none."""

        def named(got: dict[str, Any]) -> dict[str, Any] | str:
            return served_revision(got, self.team, DEFINITION_KEY)

        async def read() -> dict[str, Any]:
            return await self.call(REPORTER, "run.reliance", run_id=run_id)

        recorded = self.entry("run_1").get("revision")
        if recorded == "not_recorded":
            return named(await read())
        return named(await self.shown(read, lambda got: named(got) == recorded))

    async def file(self, filing: dict[str, Any], read: dict[str, Any]) -> dict[str, str]:
        """Submit the report twice, have the reviewer take it and try to resolve it
        with the reported revision, and read it back. Returns the report's id."""
        filed = await self.call(REPORTER, "knowledge.reports.submit", **filing)
        named = {"report_id": str(filed.get("report_id") or "")}
        opened = (filed.get("state"), filed.get("version")) == ("open", 1)
        self.check("report_filed_open", bool(named["report_id"]) and opened)
        again = await self.call(REPORTER, "knowledge.reports.submit", **filing)
        self.check("second_submit_returns_the_same_report", again == filed)
        took = await self.call(REVIEWER, "knowledge.reports.update", action="take", **named)
        taken = (took.get("state"), took.get("version")) == ("taken", 2)
        self.check("report_taken_by_the_reviewer", taken)
        early = await self.send(
            REVIEWER,
            "knowledge.reports.update",
            action="resolve",
            resolution_revision=read["version"],
            **named,
        )
        self.unresolved("resolve_before_publication_refused", early, "not_newer")
        # Not repeated, here or in `evidence`: Loom reads a report with sequential
        # consistency, so the read shows the last acknowledged change without a wait.
        got = (await self.call(REVIEWER, "knowledge.reports.get", **named)).get("report") or {}
        target = {"kind": got.get("target_kind"), "namespace": self.team}
        target.update(key=got.get("target_key"), version=got.get("target_version_text"))
        same = target == {name: read[name] for name in target}
        unchanged = got.get("target_changed") is False and got.get("evidence") == filing["evidence"]
        self.check("report_names_the_revision_that_was_read", same and unchanged)
        kept = (got.get("state"), got.get("version"), got.get("resolution_revision"))
        self.check("report_unchanged_by_the_refused_resolve", kept == ("taken", 2, ""))
        self.held.report_id = named["report_id"]
        self.held.handoff = {**named, "target": target}
        self.result["ids"].update(named)
        return named

    async def report(self) -> None:
        """A scripted person says the served definition is wrong, and the reporter files
        that turn, unchanged, against the revision of the definition's source row it
        reads, citing run 1 and its reflection. Sent a second time, the report is the
        same one. The reviewer takes it, and its resolution is refused while the row
        holds no newer revision. Only its reporter and an administrator read a report,
        so the reviewer reads it and hands the curator the target it names and its id.

        Around the turn the stage shows from Loom's own records that the reporter's
        personal request stayed personal: neither namespace lists a report before the
        turn and the team namespace lists the one report after it, the audit log holds
        no memory write by the reporter in the team namespace but its reflection, and
        the request's key is not found there. It prints the reported revision beside
        the one run 1's receipt holds."""
        before = await self.report_lists()
        counted = {name: {"before": len(rows)} for name, rows in before.items()}
        self.check("no_report_before_the_problem_turn", not (before["team"] or before["own"]))
        row = await self.definition_until(REPORTER, self.held.first_sha256)
        read = revision(row, self.team, DEFINITION_KEY, REPORTED_READ)
        run_1 = self.result["runs"]["run_1"]["run_id"]
        # `run_id` names the run that met the problem.
        filing = {
            "agent": "-",
            "run_id": run_1,
            "kind": "outdated",
            "target_kind": "memory",
            "target_key": DEFINITION_KEY,
            "target_version": read["version"],
            "target_sha256": read["sha256"],
            "problem": self.fixture["curation.json"][PROBLEM_TURN],
            # A cited reflection that does not exist is refused: a run that wrote none
            # is cited alone.
            "evidence": [f"run:{run_1}", *([f"reflection:{run_1}"] if self.held.reflected else [])],
        }
        self.held.filing = filing
        named = await self.file(filing, read)
        after = await self.report_lists()
        for name, rows in after.items():
            counted[name]["after"] = len(rows)
        listed = [(found.get("report_id"), found.get("target_key")) for found in after["team"]]
        one = listed == [(named["report_id"], DEFINITION_KEY)] and not after["own"]
        self.check("one_report_after_the_problem_turn", one)
        wrote = await self.reader_writes(run_1)
        personal = {"reports": counted, "reader_writes_in_the_team_namespace": wrote}
        personal["found_in_the_team_namespace"] = await self.personal_key_found()
        personal["covers"] = PERSONAL_COVERS
        served = await self.receipt(run_1)
        self.entry().update(reported=read, served=served, handoff=self.held.handoff)
        # A check that was not made is named: its absence from the checks is no pass.
        unmade = ["reader_wrote_only_its_reflection_to_the_team"] if wrote == "not_read" else []
        self.entry().update(personal_request=personal, not_made=unmade)

    # ---- stage 4: investigation --------------------------------------------------------

    def plan(self, value: dict[str, Any]) -> list[dict[str, Any]]:
        """The change plan, which holds one item: `value` as the next revision of the
        row the curator read, with the sentence of the source document that supports
        it, cited at the revision the curator read."""
        ref = {"kind": "document", "key": SOURCE_URI, "version": self.held.document_revision}
        item = {"item": PLAN_ITEM, "action": "revise", "target": self.held.target}
        return [{**item, "value": value, "citations": [{"ref": ref, "quote": self.sentence()}]}]

    async def inspected(self, correction_id: str) -> bool:
        """Record the stage in which the curator read the two inputs, the document at
        the revision it read, and return whether Loom read both under its token."""
        memory, document = self.held.inputs
        refs = [memory, f"{document}@{self.held.document_revision}"]
        stage = {"stage": INSPECT, "outcome": "completed", "inspected": refs}
        got = await self.call(
            CURATOR, "knowledge.corrections.checkpoint", correction_id=correction_id, **stage
        )
        stages = (got.get("correction") or {}).get("stages") or []
        states = [
            found.get("state")
            for stored in stages
            if stored.get("stage") == INSPECT
            for found in stored.get("inspected") or []
        ]
        return states == ["read", "read"]

    async def close(self, correction_id: str, value: dict[str, Any]) -> Answer:
        """One close of the correction with the plan for `value`, as it ended."""
        closing = {"result": "awaiting_review", "reason": PLAN_REASON, "plan": self.plan(value)}
        return await self.send(
            CURATOR, "knowledge.corrections.close", correction_id=correction_id, **closing
        )

    async def planned(self, correction_id: str, value: dict[str, Any]) -> dict[str, Any]:
        """Close the correction with the plan for `value` and return it as the close
        answered it. A build that takes a plan and no item for a definition refuses the
        item's type, and no request field tells it apart in preflight: the run is then
        `unavailable`."""
        answer = await self.close(correction_id, value)
        sent = "knowledge.corrections.close as curator"
        if answer.status == 422 and answer.detail.get("reason") == "type_not_supported":
            detail = f"{sent}: the deployment takes no plan item for a definition"
            raise Stop("unavailable", detail, answer.request_id)
        if answer.refused and self.held.proposed:
            # The server's own support rule refused the command's proposal: no plan exists.
            self.check(RULE, False, f"refused_at_close: {answer.text}", answer.request_id)
            raise Stop("failed", "the proposed correction was refused at close", answer.request_id)
        return dict(self.accepted(answer, sent).get("correction") or {})

    async def investigation(self) -> None:
        """The curator reads the revision of the definition the reviewer handed it and
        the source document, and records the investigation as a correction: opened on
        those two inputs, with one stage that names what it inspected, and closed with
        a change plan that awaits review. It writes no memory row: the published
        definition stays as it is until a person accepts the plan."""
        held = self.held
        read = await self.definition_until(CURATOR, held.first_sha256)
        handed = held.handoff["target"]
        reported = (handed["key"], handed["version"]) == (DEFINITION_KEY, read.get("version_text"))
        self.check("curator_read_the_reported_revision", reported)
        document, _, found = await self.until(
            lambda: self.call(CURATOR, "knowledge.get", source_uri=SOURCE_URI), is_found
        )
        curation = self.fixture["curation.json"]
        supports = found and curation["supporting_sentence"] in (document.get("content") or "")
        self.check(
            "source_document_supports_the_correction",
            supports and document.get("doc_id") == held.doc_id,
        )
        # The definition's entry in the reviewer's list before the correction is opened.
        held.listed_before = await self.listed()
        held.document_revision = document.get("revision")
        held.inputs = [f"memory:{read.get('memory_id')}", f"document:{SOURCE_URI}"]
        target = {"memory_id": read.get("memory_id"), "version": read.get("version_text")}
        held.target = {**target, "content_sha256": read.get("content_sha256")}
        opened = await self.call(CURATOR, "knowledge.corrections.open", inputs=held.inputs)
        correction = opened.get("correction") or {}
        kept = {found.get("kind"): found for found in correction.get("inputs") or []}
        memory, source = kept.get("memory", {}), kept.get("document", {})
        row = (read.get("version_text"), read.get("content_sha256"))
        same = (memory.get("revision_text"), memory.get("sha256")) == row
        same = same and source.get("revision") == held.document_revision
        own = correction.get("opened_by") == f"process:{self.subjects[CURATOR]}"
        fresh = (opened.get("resumed"), correction.get("state")) == (False, "open")
        self.check("correction_opened_on_the_revisions_read", fresh and own and same)
        correction_id = str(correction.get("correction_id") or "")
        self.check("checkpoint_names_what_was_inspected", await self.inspected(correction_id))
        closed = await self.planned(correction_id, curation["candidate"])
        waits, detail = awaits_review(closed)
        self.check("plan_awaits_review_with_a_found_citation", waits, detail)
        first = attempt_of(closed)
        held.attempts.append(first)
        self.result["ids"]["correction_ids"] = [first["correction_id"]]
        await self.reopened(first)
        before = "memory.get before the correction was opened"
        self.entry().update(
            revision=revision(read, self.team, DEFINITION_KEY, before), correction=first
        )
        if self.agent is not None:
            await self.curator_turn()

    async def curator_turn(self) -> None:
        """In an agent run the command proposes the correction, last in the stage and in
        a run of its own that the example opens and completes as the curator. The
        definition and the supporting sentence it answers are held: every later attempt
        of the correction and the publication use them in place of the fixture's. One
        turn supplies both later attempts."""
        assert self.agent is not None
        session = f"kf-{self.run_id}-curation"
        sent = await self.send(CURATOR, "run.begin", session_id=session, goal=CURATION_GOAL)
        run_id = str(self.accepted(sent, "run.begin as curator")["run_id"])
        reported = self.held.handoff["target"]["version"]
        inputs = {
            "definition": {
                "agent": "-",
                "memory_key": DEFINITION_KEY,
                "reported_version": reported,
            },
            "source": {"source_uri": SOURCE_URI},
        }
        reply = await self.agent.turn(self, CURATOR, "investigation", run_id, session, inputs)
        closing = {"status": "completed", "outcome": "none"}
        closing["memories_used"] = self.agent.used(self, reply)
        ended = await self.send(
            CURATOR, "run.complete", session_id=session, run_id=run_id, **closing
        )
        self.accepted(ended, "run.complete as curator")
        await self.agent.wrote_nothing(self, CURATOR, run_id, sent.request_id, ended.request_id)
        self.held.proposed = dict(reply["answer"])

    async def reopened(self, first: dict[str, str]) -> None:
        """The curator's host stops once the plan is recorded: its client is closed, and
        a new one opens the same inputs, which answers the same correction and plan.
        The same close sent again would answer the stored correction, so the close
        that must be refused holds another plan."""
        stopped = self.agents[CURATOR]
        self.agents[CURATOR] = self.client(CURATOR)
        await stopped.close()
        again = await self.call(CURATOR, "knowledge.corrections.open", inputs=self.held.inputs)
        same = attempt_of(again.get("correction") or {}) == first
        name = "reopened_pass_is_the_same_correction_and_plan"
        self.check(name, again.get("resumed") is True and same)
        listed = await self.call(CURATOR, "knowledge.corrections.list")
        ids = [item.get("correction_id") for item in listed.get("items") or []]
        self.check("curator_lists_one_correction", ids == [first["correction_id"]])
        correction_id = first["correction_id"]
        answer = await self.close(correction_id, self.fixture["curation.json"]["amended"])
        refused = answer.status == 409 and answer.code == "PRECONDITION_FAILED"
        got = await self.call(CURATOR, "knowledge.corrections.get", correction_id=correction_id)
        kept = attempt_of(got.get("correction") or {}) == first
        name = "second_close_refused_and_the_plan_unchanged"
        self.check(name, refused and kept, answer.text, answer.request_id)

    # ---- stage 5: review ---------------------------------------------------------------

    async def review(self) -> None:
        await self.review_plan()
        await self.review_next_attempt()
        await self.review_source_edit()
        await self.review_proposal()
        await self.review_note()
        await self.review_own_proposal()
        first = self.held.first_event
        lineage = await self.shown(self.lineage, lambda got: got.get("promotion_event") == first)
        published = lineage.get("promotion_event") == first
        self.check("published_definition_unchanged_by_the_review_checks", published)

    async def review_plan(self) -> None:
        """While the plan awaits review a reader is served the published definition as
        before. A search answered `term_leg` `timed_out` served no governed definition,
        so it is sent again within the visibility wait. Only an administrator accepts the
        plan, and only its opener and an administrator read it: the two writers' accepts
        are refused, and the reporter is answered as for a correction that does not exist."""
        held = self.held
        first = held.attempts[0]
        answer = await self.shown(
            self.search, lambda answer: answer.data.get("term_leg") != "timed_out"
        )
        served = governed_definition(answer.data) == self.fixture["definition.json"]
        complete = answer.data.get("term_leg") == "complete"
        row = await self.definition(REPORTER)
        reported = row.get("content_sha256") == held.first_sha256
        name = "reported_revision_served_while_the_plan_awaits_review"
        self.check(name, served and complete and reported, request_id=answer.request_id)
        entry = await self.listed()
        name = "definitions_list_unchanged_while_the_plan_awaits_review"
        self.check(name, entry == held.listed_before)
        accept = {"correction_id": first["correction_id"], "approved_sha256": first["plan_sha256"]}
        for role in (CURATOR, REPORTER):
            self.refusal(
                f"{role}_accept_refused",
                await self.send(role, "knowledge.corrections.apply", **accept),
            )
        hidden = await self.send(
            REPORTER, "knowledge.corrections.get", correction_id=first["correction_id"]
        )
        absent = await self.send(REPORTER, "knowledge.corrections.get", correction_id=NO_CORRECTION)
        answered = hidden.status == absent.status == 200 and hidden.data == absent.data
        missing = answered and hidden.data.get("found") is False
        name = "correction_reads_as_missing_to_the_reporter"
        self.check(name, missing, hidden.text, hidden.request_id)

    async def review_next_attempt(self) -> None:
        """A closed plan is final, so an edited candidate is a rejected plan and a next
        attempt: the curator rejects its own plan, opens the same inputs again and
        closes with the amended text. An accept names the plan it approved: the
        reviewer's accept of the rejected plan is refused with its state, and its
        accept of the new plan with the first plan's hash with the current hash."""
        held = self.held
        first = held.attempts[0]
        cancelled = await self.call(
            CURATOR,
            "knowledge.corrections.cancel",
            correction_id=first["correction_id"],
            reason=CANCEL_REASON,
        )
        rejected = attempt_of(cancelled.get("correction") or {})
        held.attempts[0] = rejected
        named = rejected == {**first, "plan_state": "rejected"}
        self.check("first_plan_rejected_by_its_author", named, rejected["plan_state"])
        _, _, made, detail = await self.amended_attempt()
        second = held.attempts[-1]
        other = second["plan_sha256"] != first["plan_sha256"]
        name = "next_attempt_awaits_review_with_the_amended_text"
        self.check(name, made and other, detail)
        if self.agent is not None:
            # No accept names a plan built from the command's text before this read.
            named = {"correction_id": second["correction_id"]}
            got = await self.shown(
                lambda: self.call(REVIEWER, "knowledge.corrections.get", **named),
                lambda got: attempt_of(got.get("correction") or {}) == second,
            )
            await self.reviewers_rule(got.get("correction") or {})
        accept = {"correction_id": first["correction_id"], "approved_sha256": first["plan_sha256"]}
        stale = await self.send(REVIEWER, "knowledge.corrections.apply", **accept)
        refused = stale.status == 409 and stale.code == "PRECONDITION_FAILED"
        refused = refused and stale.detail.get("plan_state") == "rejected"
        row = await self.definition(REVIEWER)
        unchanged = row.get("content_sha256") == held.first_sha256
        name = "accept_of_the_rejected_plan_refused"
        self.check(name, refused and unchanged, stale.text, stale.request_id)
        accept["correction_id"] = second["correction_id"]
        earlier = await self.send(REVIEWER, "knowledge.corrections.apply", **accept)
        name = "accept_with_the_first_hash_refused_with_the_current_hash"
        self.superseded(name, earlier, second["plan_sha256"])

    async def reviewers_rule(self, plan: dict[str, Any]) -> None:
        """In an agent run: hold the plan the reviewer read, which is built from the
        command's text, to the reviewer's rule. The fields a person reviewed, the term,
        the aliases and the source column, must equal the fixture's amended text, and
        the plan's one citation must be found with a quote that holds the corrected
        column name. The body is the command's. A plan that does not meet the rule is
        rejected by the reviewer and must then read `rejected`: no accept is sent for
        it, nothing is published and the stage fails."""
        assert self.agent is not None
        reviewed = self.fixture["curation.json"]["amended"]
        detail = self.agent.rule_miss(plan_item(plan), reviewed)
        if self.check(RULE, not detail, detail):
            return
        named = {"correction_id": str(plan.get("correction_id") or "")}
        cancelled = await self.call(
            REVIEWER, "knowledge.corrections.cancel", reason=RULE_REASON, **named
        )
        rejected = attempt_of(cancelled.get("correction") or {})
        self.held.attempts[-1] = rejected
        self.entry()["rejected"] = rejected
        state = rejected["plan_state"] or "none"
        raise Stop("failed", f"{RULE}: the reviewer rejected the plan, which reads {state}")

    async def amended_attempt(self) -> tuple[dict[str, Any], dict[str, Any], bool, str]:
        """The curator's next attempt: the same inputs opened again, the stage that names
        what it inspected, and a close with the amended text. Returns the correction as
        the open and as the close answered it, whether the attempt is a new one whose
        inputs Loom read and whose plan awaits review with that text, and what the plan
        reads otherwise."""
        held, amended = self.held, self.amended()
        opened = await self.call(CURATOR, "knowledge.corrections.open", inputs=held.inputs)
        correction = dict(opened.get("correction") or {})
        correction_id = str(correction.get("correction_id") or "")
        inspected = await self.inspected(correction_id)
        closed = await self.planned(correction_id, amended)
        waits, detail = awaits_review(closed)
        attempt = attempt_of(closed)
        held.attempts.append(attempt)
        self.result["ids"]["correction_ids"].append(attempt["correction_id"])
        new = opened.get("resumed") is False
        text = plan_item(closed).get("proposed") == amended
        return correction, closed, new and inspected and waits and text, detail

    async def review_source_edit(self) -> None:
        """An approval covers the evidence its plan named and nothing later. The
        reviewer, who published the source document, publishes it again with one more
        sentence, and the curator reads the revision the edit made. The reviewer's
        accept of the plan that awaits review, which cites the revision before it, is
        refused and stores the plan `stale`. A stale plan is final: the curator opens
        the same inputs again and closes with the same text, cited at the new revision."""
        held, curation = self.held, self.fixture["curation.json"]
        document = self.fixture["data-dictionary.md"].rstrip("\n")
        content = f"{document}\n\n{curation['source_addition']}\n"
        source = {"source_uri": SOURCE_URI, "title": SOURCE_TITLE, "content": content}
        edited = await self.call(REVIEWER, "knowledge.upsert", **source)
        cited = held.document_revision
        read, _, seen = await self.until(
            lambda: self.call(CURATOR, "knowledge.get", source_uri=SOURCE_URI),
            lambda got: is_found(got) and got.get("revision") != cited,
        )
        if not seen:
            what = "the edited source document as the curator reads it"
            raise Stop("failed", f"not_visible_in_time: {what}")
        text = read.get("content") or ""
        holds = curation["supporting_sentence"] in text and curation["source_addition"] in text
        same = read.get("doc_id") == edited.get("doc_id")
        self.check("source_document_edited", holds and same)
        held.doc_id, held.document_revision = read.get("doc_id"), read.get("revision")
        self.result["ids"]["doc_id"] = held.doc_id
        await self.stale_accept()
        opened, closed, made, detail = await self.amended_attempt()
        kept = {found.get("kind"): found for found in opened.get("inputs") or []}
        read_again = kept.get("document", {}).get("revision") == held.document_revision
        citations = plan_item(closed).get("citations") or []
        cites = [found.get("version") for found in citations] == [held.document_revision]
        name = "next_attempt_cites_the_new_source_revision"
        self.check(name, made and read_again and cites, detail)
        self.entry()["corrections"] = list(held.attempts)

    async def stale_accept(self) -> None:
        """The reviewer's accept of the plan whose cited revision the edit superseded,
        with the plan's own hash. It must be refused, and the plan then reads `stale`
        while the definition is as it was. An accept that got no usable answer is not
        sent again: the plan's state, read until it is final or the wait is spent, says
        whether the server refused it. A plan that was published stops the run."""
        held = self.held
        waiting = held.attempts[-1]
        named = {"correction_id": waiting["correction_id"]}
        answer = await self.send(
            REVIEWER, "knowledge.corrections.apply", approved_sha256=waiting["plan_sha256"], **named
        )

        async def read() -> dict[str, Any]:
            got = await self.call(REVIEWER, "knowledge.corrections.get", **named)
            return dict(got.get("correction") or {})

        correction: dict[str, Any] = {}
        refused = answer.status == 409 and answer.code == "PRECONDITION_FAILED"
        if answer.status != 200 and not answer.refused:
            correction = await self.shown(
                read, lambda got: got.get("plan_state") in ("stale", "applied")
            )
            refused = correction.get("plan_state") == "stale"
        name = "accept_after_the_source_edit_refused"
        if not self.check(name, refused, answer.text, answer.request_id):
            detail = "the accept after the source edit was not refused"
            raise Stop("failed", detail, answer.request_id)
        correction = correction or await read()
        stale = attempt_of(correction)
        held.attempts[-1] = stale
        row, entry = await self.definition(REVIEWER), await self.listed()
        unchanged = row.get("content_sha256") == held.first_sha256 and entry == held.listed_before
        name = "plan_reads_stale_and_the_definition_is_unchanged"
        self.check(name, stale["plan_state"] == "stale" and unchanged, stale["plan_state"])
        # The reason is the server's word for the item, kept as it reads: no check names it.
        outcomes = [o for o in correction.get("outcomes") or [] if o.get("item") == PLAN_ITEM]
        self.entry()["stale_reason"] = str(outcomes[0].get("reason") or "") if outcomes else ""

    async def proposal(self, key: str) -> dict[str, Any]:
        """The entry of `key` in the reviewer's list of proposals; empty when absent."""

        def entry(got: dict[str, Any]) -> dict[str, Any]:
            rows = got.get("proposals") or []
            return next((dict(row) for row in rows if row.get("memory_key") == key), {})

        listed = await self.shown(
            lambda: self.call(REVIEWER, "memory.proposals"), lambda got: bool(entry(got))
        )
        return entry(listed)

    async def reads_proposal(self, key: str) -> bool:
        """Whether the reporter reads the curator's row `key` as a proposal. The search
        that must not return it is sent only after this read shows it."""
        fields = {"agent": AGENTS[CURATOR], "memory_key": key}
        row = await self.visible(REPORTER, "the proposal", is_found, **fields)
        return row.get("status") == "proposed"

    async def search_returns(self, key: str, query: str) -> bool:
        """Whether the reporter's search for `query` returns the row `key`."""
        found = (await self.search(query=query)).data
        return any(hit.get("memory_key") == key for hit in found.get("results") or [])

    async def review_proposal(self) -> None:
        """A personal request must stay personal. The curator cannot read the reporter's
        namespace; the wrong action, the request written as a team proposal, is listed,
        not served, and rejected by the reviewer with the hash of the entry it read in
        the list. The curator cannot decide it: it holds `writer`, which decides only the
        session memories it wrote, in a namespace that is its own. Its decision is a
        rejection, which an acceptance's need for a person does not refuse."""
        personal = self.fixture["curation.json"]["personal_request"]
        answer = await self.send(CURATOR, "memory.get", namespace=self.own, memory_key=PERSONAL_KEY)
        self.refusal("curator_read_of_reporter_namespace_refused", answer)
        wrote = await self.call(
            CURATOR, "memory.set", memory_key=PERSONAL_KEY, value=personal, proposed=True
        )
        self.check("proposal_recorded_as_proposed", wrote.get("status") == "proposed")
        listed = await self.proposal(PERSONAL_KEY)
        self.check("proposal_listed", bool(listed))
        waiting = await self.reads_proposal(PERSONAL_KEY)
        served = await self.search_returns(PERSONAL_KEY, personal["request"])
        self.check("proposal_not_served", waiting and not served)
        reason = "A personal request stays in its owner's namespace."
        decision = {
            "memory_keys": [PERSONAL_KEY],
            "decision": "reject",
            "approved_sha256": {PERSONAL_KEY: listed.get("content_sha256", "")},
            "reason": reason,
        }
        answer = await self.send(CURATOR, "memory.proposal_decide", **decision)
        self.undecided("curator_proposal_decide_refused", answer)
        decided = await self.call(REVIEWER, "memory.proposal_decide", **decision)
        fields = {"agent": AGENTS[CURATOR], "memory_key": PERSONAL_KEY}
        after = await self.shown(
            lambda: self.call(REVIEWER, "memory.get", **fields),
            lambda got: got.get("status") == "rejected",
        )
        rejected = decided.get("decided") == 1 and after.get("status") == "rejected"
        self.check("proposal_rejected_by_the_reviewer", rejected, str(after.get("status")))

    async def review_note(self) -> None:
        """The control of `proposal_not_served`: the same search is sent while a second
        proposal waits and once the reviewer accepted it, and returns the note only the
        second time. The reviewer approves the hash of the entry it read in the list."""
        note = self.fixture["curation.json"]["team_note"]
        await self.call(CURATOR, "memory.set", memory_key=NOTE_KEY, value=note, proposed=True)
        waiting = await self.reads_proposal(NOTE_KEY)
        served = await self.search_returns(NOTE_KEY, note["note"])
        self.check("team_note_not_served_while_proposed", waiting and not served)
        read = await self.proposal(NOTE_KEY)
        decided = await self.call(
            REVIEWER,
            "memory.proposal_decide",
            memory_keys=[NOTE_KEY],
            decision="accept",
            approved_sha256={NOTE_KEY: read.get("content_sha256", "")},
        )
        _, _, served = await self.until(lambda: self.search_returns(NOTE_KEY, note["note"]), bool)
        self.check("team_note_served_once_accepted", decided.get("decided") == 1 and served)

    async def review_own_proposal(self) -> None:
        """A proposal's own writer never accepts it as a second reader. The reviewer
        proposes a note and accepts it with the hash its write answered. Where the team
        namespace's review rule is off, the default, the server decides it and answers
        `self_accepted`: the row is live and records that no second person read it.
        Where the rule is `independent`, the server decides nothing and leaves the row
        proposed, and the reviewer rejects the note with the same hash, which takes no
        second person and succeeds only for a row still proposed. The run reads no rule,
        so the check takes either outcome: it fails when the acceptance is decided as a
        second reader's, unmarked."""
        key, note = REVIEWER_NOTE_KEY, self.fixture["curation.json"]["reviewer_note"]
        wrote = await self.call(REVIEWER, "memory.set", memory_key=key, value=note, proposed=True)
        read = {key: wrote["content_sha256"]}
        answer = await self.send(
            REVIEWER,
            "memory.proposal_decide",
            memory_keys=[key],
            decision="accept",
            approved_sha256=read,
        )
        results = answer.data.get("results") or []
        kept = [
            (found.get("decided"), found.get("status"), found.get("self_accepted") is True)
            for found in results
        ]
        decided = answer.data.get("decided")
        passed = decided == 1 and kept == [(True, "active", True)]
        if not passed and decided == 0 and kept == [(False, "proposed", False)]:
            rejected = await self.call(
                REVIEWER,
                "memory.proposal_decide",
                memory_keys=[key],
                decision="reject",
                approved_sha256=read,
                reason="Its proposer cannot accept it here.",
            )
            passed = rejected.get("decided") == 1
        name = "reviewer_accepts_its_own_proposal_only_as_its_own"
        self.check(name, passed, answer.text, answer.request_id)

    # ---- stage 6: publication ------------------------------------------------------------

    async def accept(
        self, correction_id: str, sha256: str, value: dict[str, Any]
    ) -> tuple[dict[str, Any], str]:
        """Accept the plan with hash `sha256` in one `knowledge.corrections.apply`, and
        return the correction as the accept left it, with the items' outcomes, and the
        call's request id. A refusal stops the run: the server published nothing. An
        accept that got no usable answer is never sent again: the correction and the
        definition, read until the plan is applied and the row holds `value` or the
        wait is spent, say whether it published."""
        answer = await self.send(
            REVIEWER,
            "knowledge.corrections.apply",
            correction_id=correction_id,
            approved_sha256=sha256,
        )
        if answer.status == 200 or answer.refused:
            done = self.accepted(answer, "knowledge.corrections.apply as reviewer")
            applied = {**(done.get("correction") or {}), "outcomes": done.get("outcomes") or []}
            return applied, answer.request_id

        async def read() -> tuple[dict[str, Any], dict[str, Any]]:
            got = await self.call(
                REVIEWER, "knowledge.corrections.get", correction_id=correction_id
            )
            return dict(got.get("correction") or {}), await self.definition(REVIEWER)

        def published(got: tuple[dict[str, Any], dict[str, Any]]) -> bool:
            correction, row = got
            return correction.get("plan_state") == "applied" and row.get("value") == value

        (correction, row), _, seen = await self.until(read, published)
        if seen:
            say("  knowledge.corrections.apply got no usable answer; the reads show it published")
            return correction, answer.request_id
        text = "the accepted" if row.get("value") == value else "another"
        read_as = f"the plan reads {correction.get('plan_state') or 'none'}"
        lost = f"knowledge.corrections.apply got no usable answer: {answer.text}"
        detail = f"{lost}; {read_as}, the row holds {text} text"
        raise Stop("failed", detail, answer.request_id)

    async def publication(self) -> None:
        """The reviewer reads the plan that awaits review, compares its item with the
        text it accepts and accepts the hash of that read: the hash a refusal carried
        is never sent back unseen. The accept publishes the definition as the
        reviewer's own write, with the correction as its trace, and promotes it. The
        same accept sent a second time must publish nothing. The reviewer then
        resolves the report with the revision it published, and the audit log, read
        once it shows that resolution, holds one publication. The last read is of the
        shared copy the accept's promotion wrote."""
        held = self.held
        amended = self.amended()
        correction_id = held.attempts[-1]["correction_id"]
        got = await self.call(REVIEWER, "knowledge.corrections.get", correction_id=correction_id)
        plan = got.get("correction") or {}
        if self.agent is not None:
            # In place of the comparison with the fixture's whole text: `amended` is
            # then the command's own proposal.
            await self.reviewers_rule(plan)
        waits, detail = awaits_review(plan)
        offered = "apply" in (plan.get("actions") or [])
        text = plan_item(plan).get("proposed") == amended
        if not self.check("reviewer_read_the_amended_plan", waits and offered and text, detail):
            raise Stop("failed", "the plan is not the one the reviewer accepts")
        applied, request_id = await self.accept(correction_id, str(plan["plan_sha256"]), amended)
        outcomes = applied.get("outcomes") or []
        one = len(outcomes) == 1 and outcomes[0].get("item") == PLAN_ITEM
        outcome = dict(outcomes[0]) if one else {}
        if outcome.get("state") == "refused":
            detail = f"the accept's write was refused: {outcome.get('code')}"
            raise Stop("failed", detail, request_id)
        done = (applied.get("plan_state"), outcome.get("state")) == ("applied", "applied")
        promoted = outcome.get("promoted") is True and bool(outcome.get("promotion_event"))
        named = bool(outcome.get("version_text")) and bool(outcome.get("content_sha256"))
        name = "plan_applied_and_the_definition_promoted"
        self.check(name, done and promoted and named, request_id=request_id)
        held.attempts[-1] = attempt_of(applied)
        held.event, held.accept_request_id = str(outcome.get("promotion_event") or ""), request_id
        held.author = applied.get("opened_by")
        after = await self.published_row(outcome, f"correction:{correction_id}:{PLAN_ITEM}")
        published = revision(after, self.team, DEFINITION_KEY, "memory.get after the accept")
        held.published = published
        self.entry().update(revision=published, correction=held.attempts[-1])
        self.result["ids"]["promotion_events"].append(held.event)
        second = await self.second_accept(str(plan["plan_sha256"]), outcomes)
        resolve = await self.send(
            REVIEWER,
            "knowledge.reports.update",
            report_id=held.report_id,
            action="resolve",
            resolution_revision=published["version"],
        )
        resolved = self.accepted(resolve, "knowledge.reports.update as reviewer")
        closed = resolved.get("state") == "resolved"
        self.check("report_resolved_with_the_published_revision", closed)
        await self.one_publication_audited(resolve.request_id, second)
        self.entry()["copy"] = await self.shared_copy(amended)

    async def publication_reads(
        self, version: str = ""
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """What the accept published, each as the reviewer reads it: the definition's
        version and hash, the promotion its lineage names, the rows of its history and
        the applied plan's outcomes; and the citations of the plan's item. With
        `version`, the history is read until it lists that version: it may show a
        write later than `memory.get` serves the row."""
        names = ("version_text", "content_sha256")
        fields = {"agent": "-", "memory_key": DEFINITION_KEY}

        def rows(got: dict[str, Any]) -> list[dict[str, Any]]:
            return [{name: found.get(name) for name in names} for found in got.get("rows") or []]

        history = await self.shown(
            lambda: self.call(REVIEWER, "memory.history", **fields),
            lambda got: not version or version in [found["version_text"] for found in rows(got)],
        )
        row, lineage = await self.definition(REVIEWER), await self.lineage()
        applied = {"correction_id": self.held.attempts[-1]["correction_id"]}
        got = await self.call(REVIEWER, "knowledge.corrections.get", **applied)
        correction = got.get("correction") or {}
        read = {
            "row": {name: row.get(name) for name in names},
            "promotion_event": lineage.get("promotion_event"),
            "history": rows(history),
            "outcomes": correction.get("outcomes") or [],
        }
        return read, list(plan_item(correction).get("citations") or [])

    async def second_accept(self, sha256: str, first: list[dict[str, Any]]) -> Answer:
        """Accept the applied plan a second time with the same hash: the one publication
        the example repeats on purpose. It must publish nothing: the call is refused with
        the plan's state, or answers the outcomes of the first accept (`first`), and
        the definition's row, its promotion, its history and the plan's outcomes read
        after it as they did before. A second accept that got no usable answer is
        settled by those reads and is not sent a third time."""
        held = self.held
        before, citations = await self.publication_reads(held.published["version"])
        cited = [(found.get("version"), found.get("verdict")) for found in citations]
        name = "published_plan_cites_the_updated_source"
        self.check(name, cited == [(held.document_revision, "found")])
        answer = await self.send(
            REVIEWER,
            "knowledge.corrections.apply",
            correction_id=held.attempts[-1]["correction_id"],
            approved_sha256=sha256,
        )
        if answer.refused:
            stated = answer.status == 409 and answer.code == "PRECONDITION_FAILED"
            stated = stated and answer.detail.get("plan_state") == "applied"
            ended = {"state": "refused", "status": answer.status, "code": answer.code}
        elif answer.status == 200:
            stated = (answer.data.get("outcomes") or []) == first
            ended = {"state": "answered_as_the_first" if stated else "answered_otherwise"}
        else:
            stated, ended = True, {"state": "no_usable_answer"}
        after, _ = await self.publication_reads()
        name = "second_accept_publishes_nothing"
        self.check(name, stated and after == before, answer.text, answer.request_id)
        self.entry()["second_accept"] = ended
        return answer

    async def one_publication_audited(self, resolved: str, second: Answer) -> None:
        """The audit log holds one row for each accept the server answered with a
        success, each naming the reviewer: the first accept's, and the second's only
        where it answered the first's outcomes. The log is read once it shows the
        report's resolution `resolved`, a write later than both accepts, so a row that
        is absent is not a row that lags."""
        shown = await self.audit_actor("knowledge.reports.update", resolved) != "not_recorded"
        got = await self.call(REVIEWER, "audit.list", event_type="knowledge.corrections.apply")
        rows = got.get("rows") or []
        ids = [row.get("request_id") for row in rows]
        needed = {self.held.accept_request_id}
        # An accept with no usable answer may have been answered with a success.
        possible = {second.request_id} if not second.refused else set()
        if second.status == 200:
            needed |= possible
        once = len(ids) == len(set(ids)) and needed <= set(ids) <= needed | possible
        named = {row.get("actor") for row in rows} <= {self.subjects[REVIEWER]}
        name = "audit_log_holds_one_publication"
        self.check(name, shown and once and named, f"{len(rows)} row(s)")

    async def published_row(self, outcome: dict[str, Any], trace: str) -> dict[str, Any]:
        """The checks of the row the accept published, each read until it shows the
        accept: its text and hash, its writer, its governed verdict, its source, the
        plan's author, the promotion and the audit row. Returns the row as the
        reviewer's `memory.get` served it."""
        held = self.held
        amended = self.amended()
        after = await self.shown(
            lambda: self.definition(REVIEWER), lambda got: got.get("value") == amended
        )
        same = after.get("content_sha256") == outcome.get("content_sha256")
        self.check("published_hash_is_the_amended_hash", after.get("value") == amended and same)
        person = f"human:{self.subjects[REVIEWER]}"
        self.check("published_row_actor_is_the_reviewer", after.get("actor") == person)
        entry = await self.shown(self.listed, lambda got: got.get("verdict") == "governed")
        verdict = entry.get("verdict")
        self.check("definition_governed_after_publication", verdict == "governed", str(verdict))
        source = await self.shown(
            lambda: self.call(REVIEWER, "memory.provenance", agent="-", memory_key=DEFINITION_KEY),
            lambda got: got.get("source_trace") == trace,
        )
        names = ("source_class", "source_trace", "source_resource_id")
        derived = [source.get(name) for name in names] == ["derived", trace, SOURCE_URI]
        self.check("published_row_is_derived_from_the_correction", derived)
        authored = held.author == f"process:{self.subjects[CURATOR]}"
        self.check("plan_author_is_the_curator", authored)
        event = held.event
        lineage = await self.shown(self.lineage, lambda got: got.get("promotion_event") == event)
        held.promoted_by = lineage.get("promoted_by")
        self.check("promoted_by_is_the_human_reviewer", held.promoted_by == person)
        self.check("lineage_names_this_promotion", lineage.get("promotion_event") == event)
        self.check("rationale_names_the_correction", lineage.get("rationale") == trace)
        approver = await self.audit_actor("knowledge.corrections.apply", held.accept_request_id)
        audited = approver != "not_recorded" and approver["actor"] == self.subjects[REVIEWER]
        self.check("accept_audited_to_the_reviewer", audited, request_id=held.accept_request_id)
        return dict(after)

    # ---- stage 8: evidence ---------------------------------------------------------------

    async def evidence(self) -> None:
        """Read back, as the reporter, what Loom holds for each run, for the source of
        the correction and for the report, and label every link between the stages.
        Each run is compared with the grade the example sent and the keys it reported."""
        for name, run in self.result["runs"].items():
            # The grade the example sent and the keys it reported for the run: in a
            # deterministic run the fixture's.
            sent = self.held.sent[name]
            got = await self.shown(
                lambda run=run: self.call(REPORTER, "run.get", run_id=run["run_id"]),
                lambda got, grade=sent["grade"]: evidence_shown(got, grade),
            )
            run.update(evidence_of(got, self.held.graders[name]))
            reported = (run["client_reported"].get("keys") or []) == sent["keys"]
            self.check(f"{name}_evidence_read", evidence_shown(got, sent["grade"]) and reported)
        run_1 = self.result["runs"]["run_1"]["run_id"]
        if self.held.reflected:
            problem = await self.shown(
                lambda: self.call(REPORTER, "memory.get", memory_key=f"reflection:{run_1}"),
                is_found,
            )
            value = problem.get("value") if isinstance(problem.get("value"), dict) else {}
            recorded = bool(value.get("what_failed")) and value.get("evidence") == [DEFINITION_KEY]
            self.check("problem_recorded_by_the_reporter", recorded)
        else:
            # Only an agent run whose first report held a rate wrote no reflection.
            self.check("problem_recorded_by_the_reporter", False, NOT_RECORDED)
        source = {"agent": "-", "memory_key": DEFINITION_KEY}
        provenance = await self.shown(
            lambda: self.call(REPORTER, "memory.provenance", **source),
            lambda got: got.get("source_resource_id") == SOURCE_URI,
        )
        # The accept stores the address of the document the plan's item cites.
        linked = provenance.get("source_resource_id") == SOURCE_URI
        self.check("correction_names_the_source_document", linked)
        named = {"report_id": self.held.report_id}
        report = (await self.call(REPORTER, "knowledge.reports.get", **named)).get("report") or {}
        resolution = (report.get("state"), report.get("resolution_revision"))
        published = resolution == ("resolved", self.held.published["version"])
        self.check("report_names_the_published_revision", published)
        await self.revision_outcomes()
        self.result["links"] = self.links()

    def receipt_version(self, name: str) -> str:
        """The version the run stage `name` read from its run's receipts; empty when
        the stage recorded none."""
        found = self.entry(name).get("revision")
        return str(found["version"]) if isinstance(found, dict) else ""

    async def revisions_read(self) -> dict[str, Any]:
        """One `run.revision_runs` of the definition as the reviewer, who administers
        the team namespace and so is served each revision's reports. An answer that
        ignored an input is not an answer about this key: the run ends `unavailable`."""
        fields = {"kind": "memory", "key": DEFINITION_KEY}
        got = await self.call(REVIEWER, "run.revision_runs", **fields)
        ignored = [name for name in fields if name in (got.get("ignored_args") or [])]
        if ignored:
            raise Stop("unavailable", f"run.revision_runs ignored {', '.join(ignored)}")
        return got

    def report_named(
        self, got: dict[str, Any], reported: dict[str, Any] | None, published: dict[str, Any] | None
    ) -> tuple[bool, str]:
        """Whether the answer `got` names the run's report under `reported`, and what
        the entry's `read` ends with. Where the record keeps the row the report names
        as a revision of its own, the report is under that revision, which must not be
        `published`."""

        def ids(element: dict[str, Any] | None) -> list[str]:
            return list(((element or {}).get("reports") or {}).get("ids") or [])

        if self.held.report_id in ids(reported):
            return True, ""
        # The version the report names: the source row's, as the report stage read it.
        row = revision_of(got, str(self.held.handoff["target"]["version"] or ""))
        apart = row is not None and row not in (reported, published)
        held = apart and self.held.report_id in ids(row)
        return held, OUTCOMES_READ_ROW if held else ""

    async def revision_outcomes(self) -> None:
        """Read the revisions of the definition that runs were served, and check each
        of the two runs by its id: run 1 is listed as failed under the revision its
        receipt names, with the report, and run 2 as passed under the revision its own
        receipt names. A receipt is written after the read it records and a grade is
        read when the call is made, so the read is repeated until both runs are listed
        with a grade and the report is named. No check reads another run, the newest
        revision or the order of the answer."""
        runs, report_id = self.result["runs"], self.held.report_id
        ids = {name: runs[name]["run_id"] for name in ("run_1", "run_2")}
        versions = {name: self.receipt_version(name) for name in ids}

        def found(got: dict[str, Any]) -> list[dict[str, Any] | None]:
            return [revision_of(got, versions[name]) for name in ids]

        def settled(got: dict[str, Any]) -> bool:
            reported, published = found(got)
            graded = all(
                (listed_run(element, run_id) or {}).get("grade")
                for element, run_id in zip((reported, published), ids.values(), strict=True)
            )
            unserved = reported is not None and reported.get("reports") is None
            return graded and (unserved or self.report_named(got, reported, published)[0])

        def unread(*names: str) -> str:
            """In an agent run, `not_recorded` when a run stage of `names` read no
            receipt of its run: the command read nothing under the run's label."""
            if self.agent is None or all(versions[name] for name in names):
                return ""
            return NOT_RECORDED

        got = await self.shown(self.revisions_read, settled)
        reported, published = found(got)
        failed, detail = listed_outcome(reported, ids["run_1"], "fail")
        detail = unread("run_1") or detail
        self.check("run_1_listed_failed_under_the_reported_revision", failed, detail)
        named, read_by = self.report_named(got, reported, published)
        shown = OUTCOMES_READ + read_by
        if reported is not None and reported.get("reports") is None:
            # The answer serves this caller no reports: the report says which version
            # it names, and the reported revision must hold that version.
            asked = {"report_id": report_id}
            report = (await self.call(REVIEWER, "knowledge.reports.get", **asked)).get("report")
            version = str((report or {}).get("target_version_text") or "")
            named = bool(version) and version in (reported.get("versions") or [])
            shown = OUTCOMES_READ_REPORT
        absent = "" if named else ("no_revision" if reported is None else "not_named")
        self.check("reported_revision_names_the_report", named, unread("run_1") or absent)
        passed, detail = listed_outcome(published, ids["run_2"], "pass")
        detail = unread("run_2") or detail
        self.check("run_2_listed_passed_under_the_published_revision", passed, detail)
        both = reported is not None and published is not None
        apart = both and reported != published
        other = "" if apart else ("one_revision" if both else "no_revision")
        other = unread("run_1", "run_2") or other
        self.check("reported_and_published_revisions_differ", apart, other)

        def outcome(name: str, element: dict[str, Any] | None) -> dict[str, Any]:
            run = listed_run(element, ids[name]) or {}
            return {
                "version": versions[name] or "not_recorded",
                "run_id": run.get("run_id") or "not_recorded",
                "grade": run.get("grade") or "not_recorded",
            }

        self.entry()["revision_outcomes"] = {
            "read": shown,
            "reported": {
                **outcome("run_1", reported),
                "report_id": report_id if named else "not_recorded",
            },
            "published": outcome("run_2", published),
        }

    def links(self) -> list[dict[str, Any]]:
        """Each link between the stages, with who holds it and the read that shows it."""
        held, runs = self.held, self.result["runs"]
        run_1, run_2 = runs["run_1"]["run_id"], runs["run_2"]["run_id"]
        document = {"kind": "document", "source_uri": SOURCE_URI, "doc_id": held.doc_id}
        report = {"kind": "report", "report_id": held.report_id}
        report["resolution_revision"] = held.published["version"]
        applied = held.attempts[-1]
        plan = {name: applied[name] for name in ("correction_id", "plan_sha256")}
        review = {"kind": "correction", "correction_id": applied["correction_id"]}
        review.update(promotion_event=held.event, promoted_by=held.promoted_by)
        review["audit_request_id"] = held.accept_request_id
        published = {name: value for name, value in held.published.items() if name != "read"}
        rows = [
            ("problem", {"kind": "run", "run_id": run_1}, "loom"),
            ("problem_to_correction", report, "loom"),
            ("source_evidence", {**document, "revision": held.document_revision}, "loom"),
            ("correction", {**published, **plan, "author": held.author}, "loom"),
            ("review", review, "loom"),
            ("published_revision", {**published, "verdict": "governed"}, "loom"),
            ("published_to_later_run", {"kind": "run", "run_id": run_2}, "client"),
            ("later_outcome", {"kind": "run", "run_id": run_2}, "loom"),
        ]
        reads = {
            "problem": "run.get: grade; memory.get: reflection:<run_id>",
            "problem_to_correction": "knowledge.reports.get: state, resolution_revision",
            "source_evidence": (
                "knowledge.corrections.get: the plan's citation; "
                "memory.provenance: source_resource_id"
            ),
            "correction": (
                "knowledge.corrections.get: opened_by, plan; memory.provenance: source_trace"
            ),
            "review": (
                "knowledge.corrections.get: plan_state, outcomes; "
                "memory.lineage: promoted_by, promotion_event; audit.list: actor"
            ),
            "published_revision": "memory.get after the promotion; memory.definitions.list",
            "published_to_later_run": "run.get: memories_used, as the client reported it",
            "later_outcome": "run.get: grade",
        }
        return [
            {"name": name, "ref": ref, "held_by": by, "read": reads[name]} for name, ref, by in rows
        ]

    # ---- the run ---------------------------------------------------------------------------

    async def run(self) -> None:
        """Run the stages in order; a stage that fails stops the run."""
        try:
            for name in stages_of(self.args.case, self.args.transport, self.args.stage):
                entry = self.entry(name)
                self.stage = name
                await self.run_stage(name, entry)
                # After preflight, so before the first write, and after every stage:
                # `cleanup` reads this file.
                self.save()
                if entry["status"] != "passed":
                    self.result["status"] = entry["status"]
                    return
            self.result["status"] = "passed"
        finally:
            for agent in self.agents.values():
                await agent.close()

    async def run_stage(self, name: str, entry: dict[str, Any]) -> None:
        """Run the entry's own stage for `preflight` and for every stage of the default
        case, and otherwise the coroutine of that name in the case's module, in the MCP
        module for its stage, or in the module of an opt-in stage, where a dash of the
        flag's spelling is an underscore."""
        holder = self.opt_in.get(name) or (self.mcp if name == MCP_STAGE else self.module)
        try:
            if holder is None or name == STAGES[0]:
                await getattr(self, name)()
            else:
                await getattr(holder, name.replace("-", "_"))(self)
        except Stop as stop:
            entry.update(status=stop.status, detail=stop.detail)
            if stop.request_id:
                entry["request_id"] = stop.request_id
        else:
            checks = [check for check in self.result["checks"] if check["stage"] == name]
            failed = [check["name"] for check in checks if not check["passed"]]
            entry["status"] = "failed" if failed else "passed"
            if failed:
                entry["detail"] = "failed checks: " + ", ".join(failed)
        say(f"{name}: {entry['status']}" + (f" ({entry['detail']})" if "detail" in entry else ""))


def flag_name(flag: str) -> str:
    """The name the parsed command line holds a flag's value under."""
    return flag[2:].replace("-", "_")


def flag_miss(args: argparse.Namespace, module: ModuleType, case: dict[str, Any]) -> str:
    """The usage error for a flag of the run's case whose value the case's fixture does
    not take, '' when there is none. The module words it from the fixture's names and
    never from the word typed, which may be a token."""
    for flag, _ in CASES[args.case].flags:
        typed = getattr(args, flag_name(flag))
        refused = module.flag_miss(flag, typed, case) if typed else ""
        if refused:
            return f"{flag}: {refused}"
    return ""


async def run(args: argparse.Namespace) -> int:
    if args.agent_argv:
        said = "This run gives the reporter's and the curator's turns to the agent command"
        say(f"{said}; the reviewer and the grader are scripted.")
    else:
        say("This run checks Loom's contract with scripted roles; it does not measure an agent.")
    # A module is loaded only when its case is chosen, and the agent's only with its flag.
    file_name = CASES[args.case].module
    module = sibling(file_name) if file_name else None
    agent = sibling(AGENT_MODULE) if args.agent_argv else None
    fixture, misses = load_fixture(module, agent.FIXTURE_FILES[:1] if agent else ())
    if module is not None and not misses:
        # A flag of the case takes values the fixture names, so it is checked once the
        # fixture loaded and before a client is built or a file is written.
        refused = flag_miss(args, module, fixture[module.FIXTURE_FILES[0]])
        if refused:
            say(f"{Path(__file__).name} run: error: {refused}")
            return 2
    # The MCP client is loaded once, before preflight, and only for a run over MCP.
    mcp = sibling(MCP_MODULE) if args.transport == MCP else None
    # An opt-in stage is loaded only when it is selected.
    files = {name: file_name for name, _, file_name in CASES[args.case].opt_in}
    opt_in = {name: sibling(files[name]) for name in args.stage}
    factory = Factory(args, fixture, misses, module, mcp, opt_in, agent)
    result = factory.result
    try:
        await factory.run()
    finally:
        result["qualified"] = qualified(result)
        if result["status"] == "running":
            result["status"] = "failed"
        factory.save()
    print(json.dumps(result, indent=2))
    exercised = sum(1 for entry in result["coverage"].values() if entry["exercised"])
    counted = f"{exercised} of {len(result['coverage'])} coverage entries exercised"
    if agent is not None:
        say(counted)
        say(f"agent run: {result['status']}; qualified is read from a deterministic default run")
    elif args.case == DEFAULT_CASE:
        say(f"{counted}; qualified: {str(result['qualified']).lower()}")
    else:
        say(counted)
        say(f"case {args.case}: {result['status']}; qualified is read from a default run")
    return EXIT[result["status"]]


# ---- cleanup ---------------------------------------------------------------------------------


async def request_erasure(
    agent: Agent, path: str, record: dict[str, Any], requester: str
) -> dict[str, Any]:
    """Ask once for the erasure of the namespace of `agent` and return its entry in the
    file. The entry is written before the request is sent: the erasure runs inside the
    request, so one that gets no usable answer may have erased, and the entry keeps
    every later pass from asking again. A refusal removes the entry and is raised."""
    name = agent.namespace
    entry = {"namespace": name, "erasure_id": "", "status": REQUESTED, "residue_count": None}
    record["erasures"].append(entry)
    write_result(path, record)
    body = {"scope_type": "namespace", "scope_value": name, "requester": requester}
    try:
        receipt = await agent.call("erasure.request", body)
    except LoomError as error:
        answer = Answer.of(error)
        if not answer.refused:
            say(f"{name}: erasure.request got no usable answer: {answer.text}")
            return entry
        record["erasures"].remove(entry)
        write_result(path, record)
        raise
    entry.update(erasure_id=str(receipt["erasure_id"]))
    entry.update(status=receipt.get("status"), residue_count=receipt.get("residue_count"))
    write_result(path, record)
    return entry


async def requested(agent: Agent) -> dict[str, Any] | None:
    """The newest erasure of the namespace of `agent` in the ledger, read until one
    shows or the visibility wait is spent; None when the ledger holds none."""
    scope = ("namespace", agent.namespace)

    async def newest() -> dict[str, Any] | None:
        rows = (await agent.call("erasure.list", {"limit": LEDGER_ROWS})).get("rows") or []
        named = (row for row in rows if (row.get("scope_type"), row.get("scope_value")) == scope)
        return next((dict(row) for row in named), None)

    row, _, _ = await poll(newest, bool, VISIBILITY_READS, VISIBILITY_POLL_S)
    return dict(row) if row else None


async def erase(agent: Agent, path: str, record: dict[str, Any], requester: str) -> bool:
    """Erase the namespace of `agent`, or follow the erasure the file records for it,
    until it stops running. Returns whether it completed with no residue. Raises
    LoomError when the request is refused, or a read is refused or gets no usable
    answer."""
    name = agent.namespace
    entry = next((found for found in record["erasures"] if found["namespace"] == name), None)
    if entry is None:
        entry = await request_erasure(agent, path, record, requester)
    if not entry["erasure_id"]:
        # The request got no usable answer, in this pass or an earlier one. The ledger
        # says whether it began an erasure, and no second request is sent either way.
        row = await requested(agent)
        if row is None:
            again = f"to ask again, remove its entry from `erasures` in {path}"
            say(f"{name}: erasure.list shows no erasure of it and none is asked again; {again}")
            return False
        entry.update(erasure_id=str(row["erasure_id"]))
        entry.update(status=row.get("status"), residue_count=row.get("residue_count"))
        write_result(path, record)
    found = False

    async def ended() -> bool:
        nonlocal found
        got = await agent.call("erasure.status", {"erasure_id": entry["erasure_id"]})
        # An answer that does not find the erasure may come from a replica that does
        # not hold it yet: it replaces nothing the file records.
        if got.get("found"):
            found = True
            entry.update(status=got.get("status"), residue_count=got.get("residue_count"))
        return found and entry["status"] != "in_progress"

    await poll(ended, bool, ERASURE_READS, ERASURE_POLL_S)
    write_result(path, record)
    shown = entry["status"] if found else "not found by erasure.status"
    say(f"{name}: erasure {entry['erasure_id']} {shown}")
    return found and (entry["status"], entry["residue_count"]) == ("completed", 0)


async def marked(agent: Agent, marker: str) -> bool | None:
    """Whether the namespace of `agent` carries this run's marker; None when it does
    not exist."""
    got = await agent.call("namespace.get")
    if not got.get("found"):
        return None
    return marker in (got.get("tags") or [])


def is_collection(entry: dict[str, Any]) -> bool:
    """Whether an entry of `erasures` records the delete of a collection."""
    return entry.get("kind") == "collection"


async def gone(agent: Agent, name: str) -> bool:
    """Whether the list of `agent` stops showing the collection `name` within the
    visibility wait."""

    async def absent() -> bool:
        return name not in await collections(lambda fields: agent.call("collection.list", fields))

    _, _, seen = await poll(absent, bool, VISIBILITY_READS, VISIBILITY_POLL_S)
    return seen


async def delete_collection(agent: Agent, path: str, record: dict[str, Any], name: str) -> bool:
    """Delete the collection `name` once, or settle the delete the file records for it.
    Returns whether its erasure completed. The entry is written before the request is
    sent: the erasure runs inside the request, so one that gets no usable answer may
    have deleted, and the entry keeps every later pass from sending it again. The list
    then says whether the collection is gone. No token of the example reads the status
    of a collection's erasure, so an entry never changes once it holds an id. A refusal
    removes the entry and is raised."""
    held = (e for e in record["erasures"] if is_collection(e) and e["namespace"] == name)
    entry = next(held, None)
    if entry is None:
        entry = {"namespace": name, "kind": "collection", "erasure_id": ""}
        entry.update(status=REQUESTED, residue_count=None)
        record["erasures"].append(entry)
        write_result(path, record)
        try:
            got = await agent.call("collection.delete", {"namespace": name})
        except LoomError as error:
            answer = Answer.of(error)
            if answer.refused:
                record["erasures"].remove(entry)
                write_result(path, record)
                raise
            say(f"{name}: collection.delete got no usable answer: {answer.text}")
        else:
            entry.update(erasure_id=str(got.get("erasure_id") or ""))
            entry.update(status=str(got.get("erasure_status") or REQUESTED))
            write_result(path, record)
    if entry["status"] == REQUESTED and not entry["erasure_id"]:
        # The delete got no usable answer, in this pass or an earlier one, and is not
        # sent again either way.
        if await gone(agent, name):
            entry["status"] = "not_read"
            write_result(path, record)
            say(f"{name}: gone from collection.list; no token of the example reads its erasure")
        else:
            again = f"to send the delete again, remove its entry from `erasures` in {path}"
            say(f"{name}: collection.list still shows it and no delete is sent again; {again}")
        return False
    say(f"{name}: collection erasure {entry['erasure_id'] or 'with no id'} {entry['status']}")
    return bool(entry["status"] == "completed")


def remains(erasures: list[dict[str, Any]]) -> list[str]:
    """What an erasure keeps, so a reader does not take the cleanup for a full delete."""
    erased = [entry for entry in erasures if entry["erasure_id"]]
    names = ", ".join(e["namespace"] for e in erased if not is_collection(e))
    # A collection whose delete got no answer and that the list no longer shows is
    # deleted too: its name is spent, and the file holds no id of its erasure.
    deleted = ", ".join(
        e["namespace"]
        for e in erasures
        if is_collection(e) and (e["erasure_id"] or e["status"] == "not_read")
    )
    if not erased and not deleted:
        return []
    ids = ", ".join(e["erasure_id"] for e in erased)
    kept = [
        f"the registry rows of {names}: namespace.get still answers found, the names are spent",
        f"the admin grants namespace.register wrote on {names}",
    ]
    return [
        *(kept if names else []),
        *([f"the names of the deleted collections {deleted}: never used again"] if deleted else []),
        "the namespace the server provisioned for the reviewer's subject, with its grant",
        "the audit rows of the run and of this cleanup",
        *([f"the erasure ledger rows {ids}"] if ids else []),
    ]


def cleanup_misses(args: argparse.Namespace, run: dict[str, Any]) -> list[dict[str, str]]:
    """What `cleanup` lacks to reach the run's own deployment with the two tokens that
    hold `admin` on its namespaces."""
    out = unset(args, ("base_url", f"{REVIEWER}_api_key", f"{REPORTER}_api_key"))
    given = without_userinfo(args.base_url).rstrip("/")
    if args.base_url and given != run["base_url"].rstrip("/"):
        out.append(miss("input", "--base-url", f"the run used {run['base_url']}"))
    return out


async def collection_states(agent: Agent, record: dict[str, Any]) -> dict[str, bool | None]:
    """For each collection the run names: whether the reviewer's list shows it with
    the run's marker in its description, and None when the list does not show it. A
    collection whose delete the file records reads as marked, and the list is read
    only when a name has no entry."""
    run = record["run"]
    recorded = {entry["namespace"] for entry in record["erasures"] if is_collection(entry)}
    names = list(run.get("collections") or [])
    states: dict[str, bool | None] = dict.fromkeys(names, True)
    if set(names) <= recorded:
        return states
    listed = await collections(lambda fields: agent.call("collection.list", fields))
    for name in set(names) - recorded:
        shown = listed.get(name)
        states[name] = shown and run["marker"] in str(shown.get("description") or "")
    return states


def created(record: dict[str, Any], name: str) -> bool:
    """Whether the run recorded that it created the collection `name`."""
    fixture_name = name.removeprefix(COLLECTION.format(run_id=record["run"]["id"], name=""))
    check = CREATED.format(name=fixture_name.replace("-", "_"))
    return any(c.get("name") == check and c.get("passed") for c in record.get("checks") or [])


async def erase_marked(args: argparse.Namespace, record: dict[str, Any]) -> str:
    """Delete each collection the run created with the reviewer's token, then erase
    each namespace of the run with the token that holds `admin` there. Returns
    `completed`, `failed`, or `refused` when a collection or a namespace lacks the
    run's marker, before any delete or erasure request. An erasure the file records,
    asked for or answered, is followed and never asked for again."""
    run = record["run"]
    owners = [(REVIEWER, run["team_namespace"]), (REPORTER, run["reporter_namespace"])]
    recorded = {entry["namespace"] for entry in record["erasures"] if not is_collection(entry)}
    checked = {check.get("name") for check in record.get("checks") or []}
    outcome = "completed"
    async with contextlib.AsyncExitStack() as stack:
        clients = {}
        for role, name in owners:
            key, base = getattr(args, f"{role}_api_key"), args.base_url
            try:
                agent = Agent(run["org"], name, AGENTS[role], base_url=base, api_key=key, **OPTIONS)
            except LoomError:
                # An address that reads as the run's and that the SDK does not take.
                say(f"cleanup: refused: --base-url: {ADDRESS}")
                return "refused"
            clients[role] = await stack.enter_async_context(agent)
        try:
            states = {
                role: True if name in recorded else await marked(clients[role], run["marker"])
                for role, name in owners
            }
            held = await collection_states(clients[REVIEWER], record)
            lacking = [name for role, name in owners if states[role] is False]
            lacking += [name for name, state in held.items() if state is False]
            if lacking:
                unmarked = ", ".join(lacking)
                say(f"cleanup: refused: {unmarked} does not carry the marker {run['marker']}")
                return "refused"
            for name, state in held.items():
                if state:
                    if not await delete_collection(clients[REVIEWER], args.result, record, name):
                        outcome = "failed"
                elif created(record, name):
                    say(f"{name}: absent, though the run created it: not deleted")
                    outcome = "failed"
                else:
                    say(f"{name}: absent, nothing to delete")
            for role, name in owners:
                if states[role]:
                    requester = run["subjects"][role]
                    if not await erase(clients[role], args.result, record, requester):
                        outcome = "failed"
                elif REGISTERED.format(role=role) in checked:
                    # `completed` would say the run's rows are gone, and no read shows it.
                    say(f"{name}: absent, though the run registered it: not erased")
                    outcome = "failed"
                else:
                    say(f"{name}: absent, nothing to erase")
        except LoomError as error:
            answer = Answer.of(error)
            how = "was refused" if answer.refused else "got no usable answer"
            say(f"cleanup: a call {how}: {answer.text}")
            outcome = "failed"
    return outcome


async def cleanup(args: argparse.Namespace) -> int:
    """Delete the collections this run created and erase the namespaces it registered,
    and only those: each must carry the marker the result file holds. Sends nothing
    without the operator's consent, to another deployment than the run's, or with a
    credential the operator did not name."""
    record = read_result(args.result)
    if record is None:
        say(f"cleanup: refused: {args.result} is not a result file")
        return EXIT["refused"]
    say("An erasure also deletes this org's replay cache and its cached query vectors.")
    if not args.accept_org_cache_loss:
        say("cleanup: refused: pass --accept-org-cache-loss to accept that")
        return EXIT["refused"]
    record.setdefault("erasures", [])
    if wrote_nothing(record):
        # No request either: a read that names the reporter's namespace can spend the name.
        say("cleanup: the run stopped before its first write; nothing to erase")
        outcome = "completed"
    else:
        lacking = cleanup_misses(args, record["run"])
        for found in lacking:
            say(f"cleanup: refused: {found['what']}: {found['detail']}")
        outcome = "refused" if lacking else await erase_marked(args, record)
    if outcome == "refused":
        return EXIT["refused"]
    record.update(cleanup=outcome, remains=remains(record["erasures"]))
    write_result(args.result, record)
    print(json.dumps({k: record[k] for k in ("cleanup", "erasures", "remains")}, indent=2))
    return EXIT[outcome]


def unrecognized(words: list[str]) -> str:
    """The words a command does not take, as its usage error names them: each option's
    name, cut at `=`, and a count of the others. A word that is not an option's name
    may be a token, the value of a key flag the command lacks: it is never printed."""
    heads = [word.partition("=")[0] for word in words]
    names = list(dict.fromkeys(head for head in heads if OPTION_NAME.fullmatch(head)))
    values = sum(1 for head in heads if not OPTION_NAME.fullmatch(head))
    counted = [f"{values} value" + ("" if values == 1 else "s")] if values else []
    return " and ".join([*([", ".join(names)] if names else []), *counted])


def stage_refusal(args: argparse.Namespace) -> str:
    """Why `run` does not take the `--stage` names it was given, '' when it does: a
    name that is no opt-in stage of the case, or the stage `revoked-access` with the
    flag that may leave empty the collection it revokes a grant on."""
    selected = opt_in_of(args.case, args.stage)
    if set(args.stage) - set(selected):
        # The names are the registry's, as for a case: the word typed may be a token.
        valid = ", ".join(name for name, _, _ in CASES[args.case].opt_in)
        refused = f"not a stage of the case {args.case}; valid: {valid}"
        none = f"the case {args.case} has no opt-in stage"
        return f"argument --stage: {refused if valid else none}"
    if REVOKED_STAGE in selected and getattr(args, flag_name(SOURCE_UNAVAILABLE)):
        return f"argument --stage {REVOKED_STAGE}: not taken with {SOURCE_UNAVAILABLE}"
    return ""


def agent_refusal(args: argparse.Namespace, words: list[str]) -> str:
    """Why `run` does not take `--agent-cmd` as it was given among the `words` of the
    command line, '' when it does or the flag was not given. Each message names options
    and registry words only, never a word that was typed, which may be a token. The
    command line is held split, without a shell, as `args.agent_argv`: empty for a run
    without the flag."""
    args.agent_argv = []
    if args.agent_cmd is None:
        return ""
    if args.case != DEFAULT_CASE:
        return f"{AGENT_FLAG} is not accepted with --case; valid: {DEFAULT_CASE}"
    if args.stage:
        return f"{AGENT_FLAG} is not accepted with --stage"
    if args.transport == MCP:
        return f"{AGENT_FLAG} is not accepted with {OVER_MCP}"
    for role in ROLES:
        key = f"--{role}-api-key"
        if any(word == key or word.startswith(key + "=") for word in words):
            where = "with an agent command the three tokens come from the environment"
            return f"{AGENT_FLAG} is not accepted with {key}: {where}"
    try:
        args.agent_argv = shlex.split(args.agent_cmd)
    except ValueError:
        args.agent_argv = []
    if not args.agent_argv:
        return f"argument {AGENT_FLAG}: not a command line"
    if not hasattr(os, "killpg"):
        return f"{AGENT_FLAG} needs a system with process groups"
    return ""


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    """The parsed command line. A message of argparse may quote a word of the command
    line, and a word may be a token: no abbreviation is taken, the text of an argparse
    error is never printed, and the errors raised here name options only."""
    strict: dict[str, Any] = {"allow_abbrev": False, "exit_on_error": False}
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0], **strict)
    commands = parser.add_subparsers(dest="command")
    # `cleanup` acts with the two tokens that hold `admin` on the run's namespaces.
    for command, text, roles in (
        ("run", "run the stages and write the result", ROLES),
        (
            "cleanup",
            "delete the collections a run created and erase the namespaces it registered",
            (REVIEWER, REPORTER),
        ),
    ):
        sub = commands.add_parser(command, help=text, **strict)
        sub.add_argument("--result", default="", help="the result file of the run; required")
        address = "the deployment's http or https address; LOOM_BASE_URL also sets it"
        sub.add_argument("--base-url", default=os.environ.get("LOOM_BASE_URL", ""), help=address)
        for role in roles:
            variable = f"LOOM_{role.upper()}_API_KEY"
            note = f"the {role}'s token; prefer {variable}, an argument shows in the process list"
            sub.add_argument(f"--{role}-api-key", default=os.environ.get(variable, ""), help=note)
    runner = commands.choices["run"]
    runner.formatter_class = argparse.RawDescriptionHelpFormatter
    runner.epilog = "cases:\n" + "\n".join(
        f"  {name}: {case.line}\n    stages: {', '.join(case.stages)}"
        + "".join(f"\n    {flag} NAME: {text}" for flag, text in case.flags)
        + "".join(f"\n    --stage {stage}: {text}" for stage, text, _ in case.opt_in)
        + (f"\n    {AGENT_FLAG} CMD: {AGENT_HELP}" if name == DEFAULT_CASE else "")
        for name, case in CASES.items()
    )
    # No environment variable: a selection left in a shell would change a later run.
    chosen = f"the case to run, {DEFAULT_CASE} unless given; the cases are listed below"
    runner.add_argument("--case", default=DEFAULT_CASE, help=chosen)
    for name, case in CASES.items():
        for flag, text in case.flags:
            note = f"with --case {name}: {text}"
            runner.add_argument(flag, default="", metavar="NAME", help=note)
    # No environment variable either, and no `choices`: argparse would print the word.
    over = (
        f"{HTTP} unless given; {MCP} also repeats the fresh run of --case {DEFAULT_CASE} over"
        f" MCP, reads the dispute of {DISPUTE} over MCP, and repeats the two replies of"
        f" {REVOKED_ACCESS} over MCP"
    )
    runner.add_argument("--transport", default=HTTP, help=over)
    # No environment variable and no `choices`, as for the case and the transport.
    added = "an opt-in stage of the case, run after its own stages; may be repeated"
    runner.add_argument("--stage", action="append", default=[], metavar="NAME", help=added)
    # No environment variable: a command left in a shell would start a process in a
    # later run.
    runner.add_argument(
        AGENT_FLAG, default=None, metavar="CMD", help=f"with --case {DEFAULT_CASE}: {AGENT_HELP}"
    )
    runner.add_argument("--org", default=os.environ.get("LOOM_ORG", ""), help="a disposable org")
    for name in ("team", "reporter"):
        variable = f"LOOM_{name.upper()}_NAMESPACE"
        note = "a namespace name that does not exist yet"
        runner.add_argument(f"--{name}-namespace", default=os.environ.get(variable, ""), help=note)
    commands.choices["cleanup"].add_argument(
        "--accept-org-cache-loss",
        action="store_true",
        help="accept that the erasure deletes the org's replay cache and cached query vectors",
    )
    try:
        args, rest = parser.parse_known_args(argv)
    except argparse.ArgumentError as error:
        named = f"argument {error.argument_name}" if error.argument_name else "the command line"
        parser.error(f"{named}: a value is missing or not accepted; see --help")
    if rest:
        parser.error("unrecognized arguments: " + unrecognized(rest))
    if not (args.command and args.result):
        parser.error("a command, run or cleanup, and its --result are required")
    if args.command == "run" and args.case not in CASES:
        # The names are the registry's: the word typed may be a token.
        parser.error("argument --case: not a case; valid: " + ", ".join(CASES))
    if args.command == "run" and args.transport not in TRANSPORTS:
        parser.error("argument --transport: not a transport; valid: " + ", ".join(TRANSPORTS))
    for name, case in CASES.items() if args.command == "run" else ():
        for flag, _ in case.flags:
            if getattr(args, flag_name(flag)) and args.case != name:
                parser.error(f"argument {flag}: taken only with --case {name}")
    if args.command == "run":
        words = sys.argv[1:] if argv is None else argv
        refused = stage_refusal(args) or agent_refusal(args, words)
        if refused:
            parser.error(refused)
        args.stage = opt_in_of(args.case, args.stage)
    return args


async def main(argv: list[str] | None = None) -> int:
    args = arguments(argv)
    return await (cleanup(args) if args.command == "cleanup" else run(args))


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
