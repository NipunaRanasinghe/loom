"""`loom runs` (the Python SDK's command): `list` prints a namespace's runs, `show` prints
one with its figures and, with `--served`, what it was served, `grade` records whether a
closed run's result held up and `retract-credit` cancels a run's memory credit.

These tests fail when the listing reads only the command line's own agent, when a flag is
sent under another field or with a default nobody gave, when a token overrides a flag or
names another scope, when a run Loom closed on idle reads as one its agent completed,
when a list by a served item is printed from an answer that did not read the item, when
`show` drops a part of the run or prints a stored control character, when a missing id is
told apart from a run of another namespace, when a grade of an active run exits 0, when
`retract-credit` writes without `--apply`, when a refusal exits 0 or hides the server's
code, and when a note of the answer reaches standard output.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, get_args

import httpx
import pydantic
import pytest
from loom import cli, cli_output, cli_runs

from server.cli.login import SDK_COMMANDS
from server.operations.read_projection import project_rows
from server.tasks.api.models_run import (
    RunGetInput,
    RunGetOutput,
    RunGradeInput,
    RunGradeOutput,
    RunGradeProposal,
    RunListInput,
    RunListOutput,
    RunRelianceInput,
    RunRelianceItem,
    RunRelianceOutput,
    RunRetractCreditInput,
    RunRetractCreditOutput,
    RunRow,
)
from server.tasks.domain.states import RunStatus
from tests.unit.cli_commands import parsed
from tests.unit.test_cli_curator import _wired
from tests.unit.test_cli_history import COVERAGE

AT = "2029-12-30T10:00:00Z"
BEARER = "private-admin-bearer"
SCOPE = {"org": "acme", "namespace": "team"}
# What the session stamps on every call; a body that names another value keeps it.
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}
LIST, GET, RELIANCE = cli_runs.LIST_OP, cli_runs.GET_OP, cli_runs.RELIANCE_OP
GRADE, RETRACT = cli_runs.GRADE_OP, cli_runs.RETRACT_OP
# What a text listing asks for: every agent's runs, projected to the cells it prints.
LISTED = {"agent": "*", "fields": list(cli_runs.LIST_FIELDS)}
NOT_FOUND = "No run you can read has this id\n"
SERVED = {**COVERAGE, "summary": "Receipts as recorded now in namespace team: complete."}
# The command a run given `--org acme` prints for the run's served items.
HISTORY = "loom history run r1 --namespace team --org acme"
REF = "https://ci.example.com/builds/4821"


def _row(run_id: str = "r1", **more: Any) -> dict[str, Any]:
    """A closed run, as its row is stored."""
    fields = {"agent": "support", "status": "completed", "started_at": AT, "goal": "ship", **more}
    return {"run_id": run_id, **fields}


class _Server:
    """A deployment's five run operations. Each body is read through the operation's
    input model and kept without the session's own identity, and each answer is its
    output model's. `figures` are the fields `run.get` adds to a run, `items` what
    `run.reliance` lists, `coverage` the block a list by a served item and a reliance
    answer carry, `graded` and `retracted` the counts of the two writes. `refusals`
    refuses one operation while the others are served, `lacks` names fields this
    deployment serves a call without and reports as ignored, and `extra` lays keys over
    one operation's answer. `stamped` is whether every call must carry the session's
    identity, as each call of `loom runs` does."""

    def __init__(self, runs: list[dict[str, Any]] | None = None) -> None:
        self.runs = runs or []
        self.figures: dict[str, Any] = {}
        self.items: list[dict[str, Any]] = []
        self.truncated = False
        self.coverage: Mapping[str, Any] | None = SERVED
        self.graded: dict[str, Any] = {"graded": 1, "run_ids": ["r1"]}
        self.retracted: dict[str, Any] = {}
        self.refusals: dict[str, tuple[int, Any]] = {}
        self.lacks: set[str] = set()
        self.extra: dict[str, dict[str, Any]] = {}
        self.stamped = True
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.bodies: list[dict[str, Any]] = []
        self.answers: list[dict[str, Any]] = []

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]

    def _held(self, run_id: str) -> RunRow | None:
        return next((RunRow(**r) for r in self.runs if r["run_id"] == run_id), None)

    def _answer(self, op: str, body: dict[str, Any]) -> tuple[pydantic.BaseModel, bool]:
        """The operation's answer, and whether it carries the coverage block."""
        if op == LIST:
            asked = RunListInput.model_validate(body)
            rows = [RunRow(**r) for r in self.runs]
            # The server's own projection: a name the row model lacks is refused.
            project_rows(rows, RunRow, asked.fields, always=frozenset({"run_id"}))
            return RunListOutput(runs=rows, total=len(rows)), bool(asked.served_key)
        if op == GET:
            held = self._held(RunGetInput.model_validate(body).run_id)
            figures = self.figures if held else {}
            return RunGetOutput(found=held is not None, run=held, **figures), False
        if op == RELIANCE:
            asked_run = RunRelianceInput.model_validate(body)
            assert not asked_run.namespaces and not asked_run.include_content
            items = [RunRelianceItem(**i) for i in self.items]
            return RunRelianceOutput(found=True, items=items, truncated=self.truncated), True
        if op == GRADE:
            grade = RunGradeInput.model_validate(body)
            assert grade.run_id and not grade.session_id
            return RunGradeOutput(**self.graded), False
        assert op == RETRACT, op
        retract = RunRetractCreditInput.model_validate(body)
        counts = {**self.retracted, "events_written": 0} if retract.dry_run else self.retracted
        run_id = "" if retract.run_id == "-" else retract.run_id
        return RunRetractCreditOutput(run_id=run_id, dry_run=retract.dry_run, **counts), False

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        if op == "ops.capabilities":
            # The five run operations; `run.active`, which a run id's start is matched
            # through, is served in tests/unit/test_cli_runs_active.py.
            served = [{"name": name} for name in (LIST, GET, RELIANCE, GRADE, RETRACT)]
            return httpx.Response(200, json={"ops": served})
        body = json.loads(request.content)
        assert not self.stamped or set(SESSION) <= set(body), body
        self.bodies.append(body)
        self.calls.append((op, {k: v for k, v in body.items() if SESSION.get(k) != v}))
        if op in self.refusals:
            status, detail = self.refusals[op]
            return httpx.Response(status, json={"detail": detail})
        ignored = sorted(self.lacks & set(body))
        served = {name: value for name, value in body.items() if name not in ignored}
        model, covered = self._answer(op, served)
        answer = model.model_dump(mode="json")
        if covered and self.coverage is not None:
            answer["coverage"] = dict(self.coverage)
        notes = {"ignored_args": ignored} if ignored else {}
        self.answers.append({**answer, **notes, **self.extra.get(op, {})})
        return httpx.Response(200, json=self.answers[-1])


def _run(
    capsys: pytest.CaptureFixture[str], *args: str, tail: tuple[str, ...] = (), org: bool = True
) -> tuple[int, str, str]:
    """Run `loom runs <args> --namespace team --org acme <tail>`; `org` false names no org."""
    scope = ("--namespace", "team", *(("--org", "acme") if org else ()))
    code = cli.main(["runs", *args, *scope, *tail])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _usage(capsys: pytest.CaptureFixture[str], *args: str) -> str:
    """What argparse says on standard error when it refuses `args` with exit 2."""
    with pytest.raises(SystemExit) as refused:
        _run(capsys, *args)
    assert refused.value.code == 2
    return capsys.readouterr().err


def _jwt(subject: str) -> str:
    """An unsigned token of `subject`: the command reads its claims and verifies nothing."""

    def part(value: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    return f"{part({'alg': 'HS256'})}.{part({'sub': subject, 'org': 'acme'})}.sig"


def test_the_command_is_in_both_command_lists() -> None:
    assert "runs" in cli.COMMANDS and "runs" in SDK_COMMANDS
    assert ("runs", cli_runs) in cli.FAMILIES
    assert len(SDK_COMMANDS["runs"]) <= 200
    for named in ("`loom runs --help`", "`loom history run`"):
        assert named in SDK_COMMANDS["runs"]
    # The help of the family names the commands it leaves to others.
    for named in ("loom history run", "loom call run.list --help", "loom call run.grade"):
        assert named in (cli_runs.__doc__ or "")


def test_the_constants_are_the_servers() -> None:
    assert cli_runs.STATUSES == get_args(RunStatus)
    assert cli_runs.SERVED_KINDS == get_args(RunListInput.model_fields["served_kind"].annotation)
    assert cli_runs.GRADES == get_args(RunGradeInput.model_fields["grade"].annotation)
    assert set(cli_runs.LIST_FIELDS) <= set(RunRow.model_fields)
    graded = {**SCOPE, "run_id": "r1", "grade": "pass"}
    RunGradeInput.model_validate({**graded, "source": "s" * cli_runs.SOURCE_CHARS})
    with pytest.raises(pydantic.ValidationError):
        RunGradeInput.model_validate({**graded, "source": "s" * (cli_runs.SOURCE_CHARS + 1)})


def test_list_reads_every_agent_and_sends_each_flag_as_its_field(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "") and out.startswith("r1  completed  support")
    # Without the `agent` the command adds, the session's own would filter the listing
    # to the runs of `loom-cli`. No flag has a default: the op's own decide.
    assert server.calls == [(LIST, {**SCOPE, **LISTED})]
    assert server.bodies[0] == {**SCOPE, **LISTED, "user_id": "-", "session_id": "-", "run_id": "-"}
    flags = ("--status", "failed", "--agent", "support", "--session", "s1", "-q", "deploy")
    code, _, err = _run(capsys, "list", *flags, "--limit", "5")
    assert (code, err) == (0, "")
    sent = {"status": "failed", "agent": "support", "session_id": "s1", "q": "deploy", "limit": 5}
    assert server.calls[-1] == (LIST, {**SCOPE, **sent, "fields": LISTED["fields"]})
    # With `--json` the op serves whole rows: the answer is printed as it came.
    code, out, err = _run(capsys, "list", "--json")
    assert (code, err) == (0, "")
    assert server.calls[-1] == (LIST, {**SCOPE, "agent": "*"})
    assert json.loads(out) == server.answers[-1] and "final_response" in json.loads(out)["runs"][0]


def test_list_takes_the_ops_other_fields_as_tokens(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    before = ("grade=ungraded", "memory_activity=with")
    after = ("order_by=duration_desc", "offset=50")
    code, _, err = _run(capsys, "list", *before, "--limit", "2", tail=after)
    assert (code, err) == (0, "")
    sent = {"grade": "ungraded", "memory_activity": "with", "order_by": "duration_desc"}
    # The offset is the number the op takes, not the text typed.
    assert server.calls == [(LIST, {**SCOPE, "limit": 2, **sent, "offset": 50, **LISTED})]
    code, _, _ = _run(capsys, "list", "agent=support")
    assert code == 0 and server.calls[-1] == (LIST, {**SCOPE, **LISTED, "agent": "support"})
    # A projection the caller names replaces the command's: a cell it leaves out is `-`.
    code, out, _ = _run(capsys, "list", "fields=run_id", "fields=status")
    assert code == 0
    assert server.calls[-1] == (LIST, {**SCOPE, "agent": "*", "fields": ["run_id", "status"]})
    assert out == "r1  completed  -  -  -  -\n"


def test_list_prints_one_line_a_run_and_marks_an_idle_closed_one(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = [
        _row("r1", goal="ship the fix", metadata={"closed_by": "idle"}),
        _row("r2", agent="", goal="", metadata={"implicit": True}),
        _row("r3", goal="deploy the window", grade="pass", metadata={"closed_by": "agent"}),
        # Only a completed run is marked: a failed one reported its outcome.
        _row(
            "r4",
            agent="ci",
            status="failed",
            grade="fail",
            goal="g" * 61,
            metadata={"implicit": True},
        ),
        _row("r5", status="active", goal="tidy\x1b[31m up", metadata={"closed_by": "idle"}),
    ]
    _wired(monkeypatch, tmp_path, _Server(runs))
    code, out, err = _run(capsys, "list")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"r1  completed (idle-closed)  support  {AT}  -     ship the fix",
        f"r2  completed (idle-closed)  -        {AT}  -     -",
        f"r3  completed                support  {AT}  pass  deploy the window",
        f"r4  failed                   ci       {AT}  fail  {'g' * 60}…",
        f"r5  active                   support  {AT}  -     tidy\\x1b[31m up",
        "",
    ]
    # A goal of the longest length a line holds is printed whole.
    assert cli_runs.render_list({"runs": [_row(goal="g" * 60)], "total": 1})[0].endswith("g" * 60)
    for metadata in ({"implicit": "true"}, {"closed_by": "client"}, None, "idle"):
        assert cli_runs.status_text({"status": "completed", "metadata": metadata}) == "completed"
    assert cli_runs.status_text({}) == "-"


def test_an_empty_listing_says_so_and_a_cut_one_names_the_next_offset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, "list", "--status", "failed")
    assert (code, out, err) == (0, "No run in this namespace matches the filters.\n", "")
    server.runs = [_row(f"r{n}") for n in range(50)]
    server.extra[LIST] = {"total": 120}
    code, out, _ = _run(capsys, "list")
    assert code == 0 and len(out.split("\n")) == 52
    assert out.split("\n")[-2] == "70 more match: add offset=50 for the next page"
    # A full page after the first carries no count: the next page may hold a run or none.
    server.extra[LIST] = {"total": None}
    code, out, _ = _run(capsys, "list", "offset=50")
    assert code == 0 and out.split("\n")[-2] == "more may match: add offset=100 for the next page"
    server.extra[LIST] = {"total": 100}
    code, out, _ = _run(capsys, "list", "offset=50")
    assert code == 0 and out.split("\n")[-2].startswith("r49  completed")
    # An empty page past the last run names no further page.
    server.runs, server.extra[LIST] = [], {"total": None}
    code, out, _ = _run(capsys, "list", "offset=100")
    assert (code, out) == (0, "No run in this namespace matches the filters.\n")


def test_a_served_listing_ends_with_the_coverage_sentence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    item = ("--served-key", "doc://runbook", "--served-kind", "document")
    code, out, err = _run(capsys, "list", *item)
    assert (code, err) == (0, "")
    sent = {"served_key": "doc://runbook", "served_kind": "document"}
    assert server.calls == [(LIST, {**SCOPE, **sent, **LISTED})]
    assert out.split("\n") == [f"r1  completed  support  {AT}  -  ship", SERVED["summary"], ""]
    # A server that does not read the field answers every run and no coverage: its runs
    # are not the runs that were served the item.
    server.coverage = None
    server.lacks = {"served_key", "served_kind"}
    for more in ((), ("--json",)):
        code, out, err = _run(capsys, "list", *item, *more)
        assert (code, out) == (1, "")
        assert err.startswith("loom runs: ") and "served_key" in err and "no coverage" in err


def test_a_usage_error_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    for args, name in (
        (("--limit", "5", "limit=6"), "limit"),
        (("--agent", "a", "agent=b"), "agent"),
        (("namespace=other",), "namespace"),
        (("org=other",), "org"),
    ):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert err == f"loom runs list: {name} is set by a flag and by a field; give it once\n"
    for args in (("--served-kind", "document"), ("served_kind=document",)):
        code, out, err = _run(capsys, "list", *args)
        assert (code, out) == (2, "")
        assert err == "loom runs list: --served-kind goes with --served-key\n"
    assert "zzz" in _usage(capsys, "list", "zzz=1")
    # Only `list` takes the fields of its op: a token of another action is a mistake.
    assert "unrecognized arguments: goal=x" in _usage(capsys, "show", "r1", "goal=x")
    assert server.calls == []
    # With no `--org` an `org=` token names the org, as `--org` would.
    code, _, err = _run(capsys, "list", "org=acme", org=False)
    assert (code, err) == (0, "") and server.calls == [(LIST, {**SCOPE, **LISTED})]


WHOLE = _row(
    user_id="u1",
    session_id="s1",
    goal="ship the fix",
    user_request="Fix the deploy window.\nKeep the freeze.",
    expected_outcome="The window holds.",
    environment="prod",
    model="model-x",
    consumer="plugin",
    completed_at="2029-12-30T10:05:00Z",
    duration_ms=300000,
    final_response="Fixed.\nThe freeze\x07 holds.",
    grade="pass",
    grade_source="human:ann",
    grade_reason="the fix held",
    grade_ref=REF,
    graded_at="2030-01-02T08:00:00Z",
    memories_used=[f"k{n}" for n in range(22)],
    memories_written=["w1", "w2"],
    metadata={"store_writes": 3, "closed_by": "idle", "off_record": True, "note": "n" * 200},
    budget_usd=1.5,
    budget_seconds=600,
)
FIGURES = {
    "recalled": -1,
    "observations": 4,
    "turns": 7,
    "unpriced_turns": 2,
    "cost_usd": 2.25,
    "elapsed_seconds": 300,
    "over_budget": ["cost"],
}
# The sections of a run that reported none of them: an SDK run, or one a client closed
# before the live state.
EMPTY_SECTIONS = [
    "  summary",
    "    No summary recorded.",
    "  checks",
    "    No checks reported",
    "  requirements",
    "    No requirements declared for this run.",
    "  commits and PRs",
    "    No commits linked yet",
    "  intents",
    "    No edited or declared paths",
    "  decisions",
    "    No decisions recorded under this run",
    "  questions",
    "    No questions asked",
]
BLOCK = [
    "r1",
    "  goal            ship the fix",
    "  status          completed (idle-closed)",
    "  agent           support",
    "  session         s1",
    "  user            u1",
    f"  started         {AT}",
    "  completed       2029-12-30T10:05:00Z, took 300000 ms",
    "  environment     prod",
    "  model           model-x",
    "  consumer        plugin",
    *EMPTY_SECTIONS,
    "  grade           pass by human:ann at 2030-01-02T08:00:00Z",
    "  grade reason    the fix held",
    f"  grade ref       {REF}",
    f"  relied on       22: {', '.join(f'k{n}' for n in range(20))} and 2 more",
    "  wrote           2: w1, w2",
    "  recalled        not recorded",
    "  observations    4",
    "  turns           7 (2 unpriced)",
    "  cost            $2.2500",
    "  elapsed         300 s",
    "  budget          $1.5000, 600 s",
    "  over budget     cost",
    "  metadata",
    '    closed_by  "idle"',
    f'    note  "{"n" * 119}…',
    "    off_record  true",
    "    store_writes  3",
    "  request",
    "    Fix the deploy window.",
    "    Keep the freeze.",
    "  expected outcome",
    "    The window holds.",
    "  response",
    "    Fixed.",
    "    The freeze\\x07 holds.",
]


def test_show_prints_the_run_with_its_figures_grade_and_metadata(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([WHOLE, _row("r2", status="active")]))
    server.figures = FIGURES
    code, out, err = _run(capsys, "show", "r1")
    assert (code, err) == (0, "")
    assert out.split("\n") == [*BLOCK, ""]
    assert server.calls == [(GET, {**SCOPE, "run_id": "r1"})]
    # A run with no session has no turns to count and no cost to sum; one with no grade,
    # no close and no text says so or leaves the line out.
    server.figures = {"recalled": 3, "elapsed_seconds": 12}
    code, out, _ = _run(capsys, "show", "r2")
    assert code == 0
    assert out.split("\n") == [
        "r2",
        "  goal            ship",
        "  status          active",
        "  agent           support",
        f"  started         {AT}",
        *EMPTY_SECTIONS,
        "  grade           not graded",
        "  relied on       0",
        "  wrote           0",
        "  recalled        3",
        "  observations    0",
        "  turns           no session",
        "  elapsed         12 s",
        "",
    ]
    code, out, err = _run(capsys, "show", "r2", "--json")
    assert (code, err) == (0, "") and json.loads(out) == server.answers[-1]
    assert server.ops() == [GET, GET, GET]


def test_show_of_an_id_that_is_not_found_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    for more in ((), ("--json",), ("--served",), ("--served", "--json")):
        code, out, err = _run(capsys, "show", "absent", *more)
        assert (code, out, err) == (1, "", NOT_FOUND)
    # An answer that says found and holds no run is no run either.
    server.extra[GET] = {"run": None}
    code, out, err = _run(capsys, "show", "r1", "--served")
    assert (code, out, err) == (1, "", NOT_FOUND)
    assert server.ops() == [GET] * 5


def test_show_served_groups_what_the_run_was_served_by_kind(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    server.items = [
        {"kind": "memory", "key": "k1", "state": "reported_and_served", "reported_version": "3"},
        {"kind": "procedure", "key": "p\x1b1", "state": "returned"},
        {"kind": "document", "key": "docs/runbook.md", "state": "returned"},
        {"kind": "memory", "key": "k2", "state": "not_recorded"},
    ]
    server.truncated = True
    code, out, err = _run(capsys, "show", "r1", "--served")
    assert (code, err) == (0, "")
    run = {**SCOPE, "run_id": "r1"}
    assert server.calls == [(GET, run), (RELIANCE, run)]
    lines = out.split("\n")
    assert lines[:3] == ["r1", "  goal            ship", "  status          completed"]
    assert lines[lines.index("  served") :] == [
        "  served",
        "    memory (2)",
        "      k1  reported_and_served  reported version 3",
        "      k2  not_recorded",
        "    document (1)",
        "      docs/runbook.md  returned",
        # A kind this build does not know comes after the three it does.
        "    procedure (1)",
        "      p\\x1b1  returned",
        f"    the list is cut: {HISTORY} --key KEY reaches an item it left out",
        f"    {SERVED['summary']}",
        f"  revisions and text: {HISTORY} --content",
        "",
    ]
    # An empty list is not "nothing was served": the coverage sentence says why.
    server.items, server.truncated = [], False
    code, out, _ = _run(capsys, "show", "r1", "--served")
    assert code == 0
    lines = out.split("\n")
    assert lines[lines.index("  served") :] == [
        "  served",
        "    no item is recorded",
        f"    {SERVED['summary']}",
        f"  revisions and text: {HISTORY} --content",
        "",
    ]
    # One JSON value: the run's answer with what it was served under `served`.
    code, out, err = _run(capsys, "show", "r1", "--served", "--json")
    assert (code, err) == (0, "")
    assert json.loads(out) == {**server.answers[-2], "served": server.answers[-1]}
    assert server.ops()[-2:] == [GET, RELIANCE]
    # A run id is the caller's text: the command it names is quoted for a shell.
    server.runs = [_row("r 1")]
    code, out, _ = _run(capsys, "show", "r 1", "--served")
    assert code == 0
    assert (
        out.split("\n")[-2]
        == "  revisions and text: loom history run 'r 1' --namespace team --org acme --content"
    )


def test_the_history_command_of_a_served_run_carries_the_session_options(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the `loom history run` command a served run names, or its `--content`
    form, leaves out the `--org` and `--server` the run was read with: copied, it reads
    a run of the default session's server and org. Fails too when a run given neither
    prints one."""
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    server.items, server.truncated = [{"kind": "memory", "key": "k1", "state": "returned"}], True
    _, out, _ = _run(capsys, "show", "r1", "--served", tail=("--server", "https://loom.example"))
    cut = next(line for line in out.split("\n") if "the list is cut" in line)
    by_key = parsed(cut.partition(": ")[2].partition(" reaches")[0])
    assert (by_key.run_id, by_key.key) == ("r1", ["KEY"])
    content = parsed(out.split("\n")[-2].partition(": ")[2])
    assert (content.run_id, content.content) == ("r1", True)
    for again in (by_key, content):
        assert (again.org, again.server, again.profile) == ("acme", "https://loom.example", None)
    _, out, _ = _run(capsys, "show", "r1", "--served", org=False)
    assert out.split("\n")[-2] == (
        "  revisions and text: loom history run r1 --namespace team --content"
    )


def test_grade_writes_at_once_and_prints_what_was_stored(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    decided = RunGradeProposal(memory_key="rules/deploy", decision="reject", passes=1, fails=3)
    server.graded |= {"memories_counted": 2, "proposals_decided": [decided.model_dump()]}
    code, out, err = _run(capsys, "grade", "r1", "pass", "--reason", "the fix held", "--ref", REF)
    assert (code, err) == (0, "")
    # The bearer is no JWT: it names no subject, so the server's default source stands.
    grade = {**SCOPE, "run_id": "r1", "grade": "pass"}
    assert server.calls == [(GRADE, {**grade, "reason": "the fix held", "ref": REF})]
    assert out.split("\n") == [
        "graded pass: r1",
        "  memories counted: 2",
        "  proposal rules/deploy: reject, 1 pass, 3 fail",
        "",
    ]
    # The source is who graded: the token's subject, cut to what the op takes.
    subject = "human:" + "a" * 64
    monkeypatch.setenv("LOOM_API_KEY", _jwt(subject))
    code, out, _ = _run(capsys, "grade", "r1", "fail")
    source = subject[: cli_runs.SOURCE_CHARS]
    assert code == 0 and len(subject) == 70
    assert server.calls[-1] == (GRADE, {**grade, "grade": "fail", "source": source})
    assert out.split("\n")[0] == f"graded fail: r1 by {source}"
    code, out, _ = _run(capsys, "grade", "r1", "pass", "--source", "ci")
    assert code == 0 and server.calls[-1] == (GRADE, {**grade, "source": "ci"})
    assert out.split("\n")[0] == "graded pass: r1 by ci"
    server.graded = {"unchanged": 1}
    code, out, err = _run(capsys, "grade", "r1", "pass", "--source", "ci")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "unchanged: r1 already holds this grade, source, reason and ref",
        "  memories counted: 0",
        "",
    ]
    code, out, err = _run(capsys, "grade", "r1", "pass", "--json")
    assert (code, err) == (0, "") and json.loads(out) == server.answers[-1]
    assert server.ops() == [GRADE] * 5


def test_grade_of_an_active_run_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row(status="active")]))
    server.graded = {"skipped_active": 1}
    active = "loom runs grade: r1 is still active; a run is graded after it closes\n"
    code, out, err = _run(capsys, "grade", "r1", "pass")
    assert (code, out, err) == (1, "", active)
    code, out, err = _run(capsys, "grade", "r1", "pass", "--json")
    assert (code, err) == (1, active) and json.loads(out) == server.answers[-1]
    assert "invalid choice: 'maybe'" in _usage(capsys, "grade", "r1", "maybe")
    assert server.ops() == [GRADE, GRADE]


def test_retract_credit_is_a_dry_run_until_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    server.retracted = {"used_retracted": 3, "evidence_retracted": 2, "harm_retracted": 1}
    server.retracted["events_written"] = 6
    counts = ["  used            3", "  evidence        2", "  harm            1"]
    code, out, err = _run(capsys, "retract-credit", "r1")
    assert (code, err) == (0, "")
    retract = {**SCOPE, "run_id": "r1"}
    assert server.calls == [(RETRACT, {**retract, "dry_run": True})]
    would = "would retract the credit of run r1"
    assert out.split("\n") == [would, *counts, cli_runs.DRY_RUN_HINT, ""]
    code, out, _ = _run(capsys, "retract-credit", "r1", "--dry-run")
    assert code == 0 and server.calls[-1] == (RETRACT, {**retract, "dry_run": True})
    code, out, err = _run(capsys, "retract-credit", "r1", "--apply")
    assert (code, err) == (0, "")
    assert server.calls[-1] == (RETRACT, {**retract, "dry_run": False})
    written = "  events written  6"
    assert out.split("\n") == ["retracted the credit of run r1", *counts, written, ""]
    server.retracted["more"] = True
    code, out, _ = _run(capsys, "retract-credit", "r1")
    counted = "more credit is in scope than one call counts"
    assert code == 0 and out.split("\n") == [would, *counts, counted, cli_runs.DRY_RUN_HINT, ""]
    code, out, _ = _run(capsys, "retract-credit", "r1", "--apply")
    again = "more credit is in scope than one call covers: run the command again"
    assert code == 0 and out.split("\n")[-3:] == [written, again, ""]
    # With `--json` standard output is the answer alone: the hint goes beside it.
    code, out, err = _run(capsys, "retract-credit", "r1", "--json")
    assert (code, err) == (0, cli_runs.DRY_RUN_HINT + "\n")
    assert json.loads(out) == server.answers[-1] and json.loads(out)["dry_run"] is True
    code, out, err = _run(capsys, "retract-credit", "r1", "--apply", "--json")
    assert (code, err) == (0, "") and json.loads(out)["events_written"] == 6


def test_retract_credit_takes_a_run_or_a_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    since, until = "2030-01-01T00:00:00Z", "2030-01-08T00:00:00Z"
    code, out, err = _run(capsys, "retract-credit", "--since", since, "--until", until)
    assert (code, err) == (0, "")
    # The times as typed, and no run: the session's `-` is the op's "none".
    assert server.calls == [(RETRACT, {**SCOPE, "since": since, "until": until, "dry_run": True})]
    assert server.bodies[0]["run_id"] == "-"
    assert out.split("\n")[0] == f"would retract your credit from {since} to {until}"
    code, out, _ = _run(capsys, "retract-credit", "--since", since, "--apply")
    assert code == 0 and server.calls[-1] == (RETRACT, {**SCOPE, "since": since, "dry_run": False})
    assert out.split("\n")[0] == f"retracted your credit from {since} to now"
    one = "loom runs retract-credit: name exactly one of RUN_ID and --since\n"
    for args in (("r1", "--since", since), ()):
        code, out, err = _run(capsys, "retract-credit", *args)
        assert (code, out, err) == (2, "", one)
    for args in (("--until", until), ("r1", "--until", until)):
        code, out, err = _run(capsys, "retract-credit", *args)
        assert (code, out, err) == (2, "", "loom runs retract-credit: --until goes with --since\n")
    assert "not allowed with argument" in _usage(
        capsys, "retract-credit", "r1", "--apply", "--dry-run"
    )
    assert len(server.calls) == 2


def test_a_refusal_prints_the_servers_code_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    server.refusals[GRADE] = (403, {"code": "AUTH_INSUFFICIENT", "message": "writer only"})
    code, out, err = _run(capsys, "grade", "r1", "pass")
    assert (code, out, err) == (1, "", "loom runs: [AUTH_INSUFFICIENT] writer only\n")
    server.refusals[RETRACT] = (404, {"code": "RESOURCE_NOT_FOUND", "message": "no such run"})
    code, out, err = _run(capsys, "retract-credit", "r1", "--apply")
    assert (code, out, err) == (1, "", "loom runs: [RESOURCE_NOT_FOUND] no such run\n")
    long = {"loc": ["since"], "msg": "a window is at most 30 days"}
    refused = {"code": "VALIDATION_FAILED", "message": "the window is refused", "errors": [long]}
    server.refusals[RETRACT] = (422, refused)
    code, out, err = _run(capsys, "retract-credit", "--since", "2029-01-01T00:00:00Z")
    assert (code, out) == (1, "")
    assert err.splitlines() == [
        "loom runs: [VALIDATION_FAILED] the window is refused",
        "  since: a window is at most 30 days",
    ]
    # A build that does not serve `run.reliance` answers an unknown route: nothing of
    # the run it did read is printed.
    server.calls.clear()
    server.refusals[RELIANCE] = (404, "Not Found")
    for more in ((), ("--json",)):
        code, out, err = _run(capsys, "show", "r1", "--served", *more)
        assert (code, out) == (1, "") and err.startswith("loom runs: ")
        assert BEARER not in err
    assert server.ops() == [GET, RELIANCE] * 2
    # Without `--served` the run is still read.
    code, out, err = _run(capsys, "show", "r1")
    assert (code, err) == (0, "") and out.startswith("r1\n")


def test_notes_go_to_standard_error_and_json_is_the_answer_unchanged(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row()]))
    server.lacks = {"memory_activity"}
    server.extra[LIST] = {"degraded": ["runs: partial \x1b[31m"]}
    said = "not applied by the server: memory_activity\ndegraded: runs: partial \\x1b[31m\n"
    code, out, err = _run(capsys, "list", "memory_activity=with")
    assert (code, err) == (0, said) and out == f"r1  completed  support  {AT}  -  ship\n"
    assert err.splitlines() == cli_output.notes(server.answers[-1])
    code, out, err = _run(capsys, "list", "memory_activity=with", "--json")
    assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["memory_activity"]
    # The notes of the run's answer, then those of what it was served.
    server.extra[GET] = {"ignored_args": ["zzz"]}
    server.extra[RELIANCE] = {"degraded": ["receipts: partial"]}
    code, out, err = _run(capsys, "show", "r1", "--served")
    assert code == 0 and out.startswith("r1\n")
    assert err == "not applied by the server: zzz\ndegraded: receipts: partial\n"
    code, out, err = _run(capsys, "show", "r1", "--served", "--json")
    assert (code, err) == (0, "") and json.loads(out)["served"]["degraded"] == ["receipts: partial"]
    for op, argv in (
        (GRADE, ("grade", "r1", "pass")),
        (RETRACT, ("retract-credit", "r1", "--apply")),
    ):
        server.extra[op] = {"ignored_args": ["zzz"]}
        code, out, err = _run(capsys, *argv)
        assert code == 0 and out and err == "not applied by the server: zzz\n"
        code, out, err = _run(capsys, *argv, "--json")
        assert (code, err) == (0, "") and json.loads(out)["ignored_args"] == ["zzz"]


def test_history_run_served_key_marks_an_idle_closed_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server([_row(metadata={"closed_by": "idle"})]))
    # `loom history run` lists through the run client, which names no user and no run.
    server.stamped = False
    argv = [
        "history",
        "run",
        "--served-key",
        "doc://runbook",
        "--namespace",
        "team",
        "--org",
        "acme",
    ]
    assert cli.main(argv) == 0
    out = capsys.readouterr().out
    # The coverage a list by a served item carries stays the last line.
    assert out.split("\n") == [f"r1  completed (idle-closed)  {AT}  ship", SERVED["summary"], ""]
    server.runs = [_row()]
    assert cli.main(argv) == 0
    assert capsys.readouterr().out.split("\n")[0] == f"r1  completed  {AT}  ship"
    assert server.ops() == [LIST, LIST]
