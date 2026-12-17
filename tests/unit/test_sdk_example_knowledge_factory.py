"""The knowledge factory example on a scripted server: preflight, the stages, the result
document and the cleanup, with no store."""

from __future__ import annotations

import ast
import copy
import dataclasses
import inspect
import json
import os
import re
import shutil
import sys
import tomllib
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest
from loom.transport import Transport

from server.memory.app.sensitivity_level import detect_level
from server.operations.registry import OPERATIONS_BY_NAME
from tests.knowledge_factory_example import EXAMPLE, comparable, load_example, siblings
from tests.knowledge_factory_scripted import (
    BASE,
    CURATOR,
    LISTS_NO_GRADE,
    MODEL_WRITTEN,
    ONE_REVISION,
    ORG,
    OWN,
    READS,
    REPORTER,
    REPORTS_UNDER_NEWEST,
    REVIEWER,
    RUNS_UNDER_NEWEST,
    SERVES_NO_REPORTS,
    TEAM,
    ScriptedLoom,
    arguments,
    checks,
    cleanup,
    coded,
    follow_stages,
    garbled,
    lost,
    misfiled,
    misses,
    not_routed,
    owners,
    page,
    patched_example,
    rate_limited,
    read,
    recorded_waits,
    refusal,
    refused_for,
    regraded,
    run,
    scripted_server,
    stage,
    token,
    tokens,
    unlisted,
)
from tests.unit.test_sdk_example_knowledge_factory_agent import command as agent_command
from tests.unit.test_sdk_example_knowledge_factory_agent import run_agent

ROOT = EXAMPLE.parents[3]
GUIDE = ROOT / "docs/guides/knowledge-factory-workflow.md"
OPEN, CHECKPOINT, CLOSE, GET, LIST, CANCEL, APPLY = (
    f"knowledge.corrections.{name}"
    for name in ("open", "checkpoint", "close", "get", "list", "cancel", "apply")
)


@pytest.fixture
def kf(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    return patched_example(monkeypatch)


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> ScriptedLoom:
    return scripted_server(monkeypatch)


# ---- the passing run -------------------------------------------------------------------


async def test_the_result_equals_the_expected_document(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    printed = capsys.readouterr()
    expected = json.loads((kf.FIXTURE / "expected.json").read_text())
    assert code == 0 and result["status"] == "passed"
    assert comparable(result) == expected["result"]
    assert json.loads(printed.out) == result
    first, *_, last = printed.err.splitlines()
    assert "checks Loom's contract" in first and "does not measure an agent" in first
    assert last == "15 of 28 coverage entries exercised; qualified: true"
    assert (result["case"], result["stages_selected"]) == ("correction", [])
    assert [entry["stage"] for entry in result["stages"]] == list(kf.STAGES)


async def test_a_default_run_is_qualified(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert (code, result["status"], result["qualified"]) == (0, "passed", True)
    assert capsys.readouterr().err.splitlines()[-1].endswith("qualified: true")
    # Every gating entry is exercised, the two refusals of the accept among them.
    gating = {name for name, entry in result["coverage"].items() if entry["gates_qualified"]}
    assert {"stale_source_refusal", "duplicate_publication_guard"} <= gating
    assert all(result["coverage"][name]["exercised"] for name in gating)
    passed = checks(result)
    assert passed["accept_after_the_source_edit_refused"] is True
    assert passed["second_accept_publishes_nothing"] is True


async def test_a_run_with_one_gating_check_failed_is_not_qualified(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # The second accept publishes the plan again: the last gating check of the loop.
    server.wrong.add("a second accept publishes again")
    code, result = await run(kf, tmp_path / "result.json")
    assert (code, result["status"], result["qualified"]) == (1, "failed", False)
    assert checks(result)["second_accept_publishes_nothing"] is False
    # The entries read exercised: `qualified` is false for the check that failed.
    assert all(e["exercised"] for e in result["coverage"].values() if e["gates_qualified"])
    assert capsys.readouterr().err.splitlines()[-1].endswith("qualified: false")


async def test_coverage_has_one_source_and_qualified_follows_the_gating_entries(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    assert result["coverage"] == kf.coverage("correction", []) and result["qualified"] is True
    assert list(result["coverage"]) == list(kf.COVERAGE)
    # No gating entry is left unexercised by the default loop.
    assert all(e["exercised"] for e in result["coverage"].values() if e["gates_qualified"])
    staged = {entry["stage"] for entry in result["stages"]}
    checked = {check["stage"] for check in result["checks"]}
    for name, entry in result["coverage"].items():
        # The result holds what the run did, and never the flag an entry declares.
        assert "by" not in entry and entry["kind"] == kf.COVERAGE[name]["kind"]
        assert entry["gates_qualified"] == kf.COVERAGE[name]["gates_qualified"]
        if entry["kind"] == "stage":
            # Every stage runs, so its entry reads exercised and it holds checks.
            assert entry["exercised"] and name in staged and name in checked
        # An entry that is not exercised names the flag that runs it, or the word for
        # what is not built.
        declared = kf.COVERAGE[name]
        needs = declared.get("by") or declared["needs"]
        assert entry.get("needs") == (None if entry["exercised"] else needs)
    assert "control_unaffected_by_the_correction" in checks(result)

    # The example reads the revision each run was served from `run.reliance` and checks
    # it, so the entry is exercised and names no need.
    exercised = {"kind": "criterion", "exercised": True, "gates_qualified": True}
    assert result["coverage"]["revision_receipts"] == exercised
    assert {"run_1_revision_recorded", "run_2_revision_recorded"} <= set(checks(result))

    # `qualified` follows the gating entries and the status, and nothing else.
    for entry in result["coverage"].values():
        entry["exercised"] = entry["exercised"] or entry["gates_qualified"]
    assert kf.qualified(result) is True
    # A run without an agent command names the flag that takes one, and the entry
    # does not gate.
    agent = {"kind": "criterion", "exercised": False, "gates_qualified": False}
    assert result["coverage"]["real_agent_run"] == {**agent, "needs": "--agent-cmd"}
    assert kf.coverage("correction", [], agent=True)["real_agent_run"] == {
        **agent,
        "exercised": True,
    }
    assert kf.qualified({**result, "status": "failed"}) is False
    result["coverage"]["report"]["exercised"] = False
    assert kf.qualified(result) is False


async def test_the_stage_order_is_fixed_whatever_the_flag_order(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ran: list[tuple[str, list[str]]] = []

    async def stand_in(run: Any) -> None:
        # What ended before this stage began.
        ended = [entry["stage"] for entry in run.result["stages"] if entry["status"] != "not_run"]
        ran.append((run.stage, ended))
        run.check("stand_in_ran", True)

    # A second opt-in stage, ahead of the one the registry holds: one stage shows no
    # order. Its coroutine is named as the flag spells it, with the dash an underscore.
    held = ModuleType("stand_in")
    held.NEEDS, held.stand_in = {}, stand_in  # type: ignore[attr-defined]
    default = kf.CASES[kf.DEFAULT_CASE]
    added = ("stand-in", "a stage of this test", "stand_in.py")
    registry = dataclasses.replace(default, opt_in=(added, *default.opt_in))
    monkeypatch.setitem(kf.CASES, kf.DEFAULT_CASE, registry)
    sibling = kf.sibling
    monkeypatch.setattr(
        kf, "sibling", lambda name: held if name == "stand_in.py" else sibling(name)
    )
    orders = []
    typed = (["stewardship", "stand-in"], ["stand-in", "stewardship", "stand-in", "stewardship"])
    for number, names in enumerate(typed):
        with monkeypatch.context() as patch:
            loom = scripted_server(patch)
            flags = tuple(word for name in names for word in ("--stage", name))
            code, result = await run(kf, tmp_path / f"result-{number}.json", flags=flags)
            assert code == 0 and result["status"] == "passed"
            assert result["stages_selected"] == ["stand-in", "stewardship"]
            orders.append([entry["stage"] for entry in result["stages"]])
            # A stage named twice runs once.
            assert len(loom.ops("stewardship.review")) == 1
    # Two flag orders, one run order: the registry's, after the last default stage.
    assert orders[0] == orders[1] == [*kf.STAGES, "stand-in", "stewardship"]
    assert ran == [("stand-in", list(kf.STAGES))] * 2
    assert kf.stages_of(kf.DEFAULT_CASE, kf.MCP, ["stand-in"]) == (
        *kf.STAGES,
        kf.MCP_STAGE,
        "stand-in",
    )
    assert kf.opt_in_of(kf.DEFAULT_CASE, ["stewardship", "x", "stand-in"]) == [
        "stand-in",
        "stewardship",
    ]


async def test_the_review_policy_stage_runs_after_every_other_opt_in_stage(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    last = "review-policy"
    registry = kf.CASES[kf.DEFAULT_CASE].opt_in
    names = [name for name, _, _ in registry]
    others = [name for name in names if name != last]
    assert last in names and len(others) >= 2
    files = {file_name: name for name, _, file_name in registry}

    def stand_in(name: str) -> ModuleType:
        """Another opt-in stage as one read and one check: the order is under test, and
        each stage's own ops are played by the server of its own tests."""

        async def stage(run: Any) -> None:
            await run.call("reviewer", "namespace.get")
            run.check("stand_in_ran", True)

        held = ModuleType(name)
        held.NEEDS = {}  # type: ignore[attr-defined]
        setattr(held, name.replace("-", "_"), stage)
        return held

    sibling = kf.sibling
    monkeypatch.setattr(
        kf,
        "sibling",
        lambda file: stand_in(files[file]) if files.get(file, last) != last else sibling(file),
    )
    # Every opt-in stage of the registry, in three flag orders: the registry's
    # reversed, the policy's stage first, and the policy's stage twice among the others.
    orders = (names[::-1], [last, *others], [others[0], last, *others[1:], last])
    for number, typed in enumerate(orders):
        with monkeypatch.context() as patch:
            loom = scripted_server(patch)
            follow_stages(kf, loom, patch)
            flags = tuple(word for name in typed for word in ("--stage", name))
            code, result = await run(kf, tmp_path / f"result-{number}.json", flags=flags)
            assert code == 0 and result["status"] == "passed"
            assert result["stages_selected"] == names
            assert [entry["stage"] for entry in result["stages"]] == [*kf.STAGES, *names]
            # The reviewer sets the policy once, and no call of another stage follows.
            sets = [
                at
                for at, call in enumerate(loom.calls)
                if call["subject"] == REVIEWER and "review_policy" in call["body"]
            ]
            assert len(sets) == 1
            assert {call["stage"] for call in loom.calls[sets[0] :]} == {last}
            # Each other stage sent its call before the set.
            assert set(others) <= {call["stage"] for call in loom.calls[: sets[0]]}


async def test_the_default_stages_read_the_same_with_and_without_an_opt_in_stage(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results = []
    for number, flags in enumerate([(), ("--stage", "stewardship")]):
        with monkeypatch.context() as patch:
            scripted_server(patch)
            code, result = await run(kf, tmp_path / f"result-{number}.json", flags=flags)
            assert code == 0
            results.append(comparable(result))
    plain, selected = results

    def of_the_loop(result: dict[str, Any]) -> dict[str, Any]:
        """What the default stages wrote: their entries, their checks and every field
        of the result but the selection and the selected stage's coverage entry."""
        kept = {name: value for name, value in result.items() if name != "stages_selected"}
        kept["stages"] = [entry for entry in result["stages"] if entry["stage"] in kf.STAGES]
        kept["checks"] = [check for check in result["checks"] if check["stage"] in kf.STAGES]
        kept["coverage"] = {k: v for k, v in result["coverage"].items() if k != "stewardship"}
        return kept

    assert of_the_loop(selected) == of_the_loop(plain) == of_the_loop(of_the_loop(plain))
    assert len(of_the_loop(plain)["stages"]) == len(kf.STAGES) == len(plain["stages"])
    # The run with the flag holds more: the stage's entry and its checks.
    assert len(selected["stages"]) == len(plain["stages"]) + 1
    assert len(selected["checks"]) > len(plain["checks"])


EXTENSIONS = {
    "skills": "--stage skill",
    "stewardship": "--stage stewardship",
    "source_schema_check": "registered_database_source",
    "required_suite": "--stage required-suite",
    "audience": "--case two-source",
    "disputes": "--case dispute",
    "use_guidance": "--stage use-guidance",
}


async def test_coverage_names_the_seven_extensions_and_none_gates(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    named = {name for name, entry in kf.COVERAGE.items() if entry["kind"] == "extension"}
    assert named == set(EXTENSIONS)
    # After the entries of the loop, in the order the guide lists them.
    assert list(kf.COVERAGE)[-len(EXTENSIONS) :] == list(EXTENSIONS)
    for name, needs in EXTENSIONS.items():
        declared = {"kind": "extension", "gates_qualified": False}
        # An extension a case or an opt-in stage runs names its flag, and the others
        # a word.
        by = "by" if needs.startswith("--") else "needs"
        assert kf.COVERAGE[name] == {**declared, by: needs}
        assert result["coverage"][name] == {**declared, "needs": needs, "exercised": False}
        assert list(result["coverage"][name]) == ["kind", "exercised", "gates_qualified", "needs"]


def test_the_guide_coverage_table_equals_the_coverage_constant(kf: ModuleType) -> None:
    lines = GUIDE.read_text().splitlines()
    start = lines.index("## Coverage")
    table = [line for line in lines[start : lines.index("## Clean up, and what remains")]]
    rows = [[cell.strip() for cell in line.strip("|").split("|")] for line in table if "|" in line]
    assert rows[0] == ["Entry", "Exercised by", "Needs"]
    seen: list[str] = []
    for names, by, needs in rows[2:]:
        entries = re.findall(r"`([a-z_0-9]+)`", names)
        assert entries, names
        seen += entries
        for name in entries:
            declared = kf.COVERAGE[name]
            # The flag in backticks, or `nothing yet` and the word for what is not built.
            assert by == (f"`{declared['by']}`" if "by" in declared else "nothing yet"), name
            if "by" in declared:
                assert needs == ("" if declared["gates_qualified"] else "does not gate"), name
            else:
                assert needs.startswith(f"`{declared['needs']}`: "), name
            assert needs.endswith("does not gate") == (not declared["gates_qualified"]), name
    # Every entry is in one row, and a row names nothing else.
    assert sorted(seen) == sorted(kf.COVERAGE) and len(seen) == len(set(seen))


async def test_every_called_op_is_registered_and_is_in_needs(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    await run(kf, tmp_path / "result.json")
    # The cleanup reads the ledger, its one other op, when a request gets no answer.
    server.script[("erasure.request", 1)] = lost
    await cleanup(kf, tmp_path / "result.json")
    called = {call["op"] for call in server.calls}
    assert called - {"ops.capabilities"} == set(kf.NEEDS)
    for op, fields in kf.NEEDS.items():
        assert set(fields) <= set(OPERATIONS_BY_NAME[op].input_model.model_fields), op
    # What every case sends is a part of it, with the same fields.
    assert kf.SHARED_NEEDS == {op: kf.NEEDS[op] for op in kf.SHARED_NEEDS}


def test_the_example_imports_nothing_from_server() -> None:
    def imported(path: Path) -> set[str]:
        found = set()
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                found |= {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom):
                found.add((node.module or "").split(".")[0])
        return found - set(sys.stdlib_module_names)

    assert imported(EXAMPLE) == {"loom"}
    # Neither the entry nor another module of the example: the entry runs as `__main__`,
    # so an import of it by name would run a second copy.
    for path in siblings():
        assert imported(path) <= {"loom"}, path.name


async def test_no_model_written_op_and_every_search_is_fast_and_unreranked(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    await run(kf, tmp_path / "result.json")
    assert MODEL_WRITTEN <= set(OPERATIONS_BY_NAME)
    assert not MODEL_WRITTEN & ({call["op"] for call in server.calls} | set(kf.NEEDS))
    searches = server.ops("memory.search")
    # Run 1's, the one sent while the plan awaits review, one per proposal, the accepted
    # note's, run 2's, and the reviewer's read of the copy each of the two promotions wrote.
    assert len(searches) == 8 and len(server.ops("memory.search", REVIEWER)) == 2
    for call in searches:
        body = call["body"]
        sent = {name: body[name] for name in kf.SEARCH}
        assert sent == kf.SEARCH and "memory_type" not in body
        assert (body["rerank"], body["retrieval_budget"]) == ("none", "fast")
        assert (body["namespace_scope"], body["bodies"]) == ("this", "unit")
        # Only the read of a copy names the shared scope and turns the term leg off.
        leg_off = {"scope": "shared", "min_body_chars": 1} if call["subject"] == REVIEWER else {}
        assert {n: body[n] for n in ("scope", "min_body_chars") if n in body} == leg_off


async def test_every_call_stays_in_the_runs_org_and_its_two_namespaces(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    sessions = {f"kf-{result['run']['id']}-run-{number}" for number in (1, 2)}
    agents = {"-", *kf.AGENTS.values()}
    sent = [call for call in server.calls if call["op"] != "ops.capabilities"]
    for call in sent:
        body, op = call["body"], call["op"]
        # No row is one user's, and only a run's own two calls carry its session.
        assert (body["org"], body["user_id"]) == (ORG, "-"), op
        assert body["namespace"] in (TEAM, OWN), op
        in_a_run = op in ("run.begin", "run.complete")
        assert body["session_id"] in (sessions if in_a_run else {"-"}), op
        # One agent's rows or the namespace-wide ones; every agent's only for a search.
        assert body["agent"] in ({"*"} if op == "memory.search" else agents), op
    # Its owner aside, the reporter's namespace is named only by the curator's two
    # reads that the server must refuse.
    others = [c for c in sent if c["body"]["namespace"] == OWN and c["subject"] != REPORTER]
    assert [(c["op"], c["subject"]) for c in others] == [
        ("namespace.get", CURATOR),
        ("memory.get", CURATOR),
    ]

    # A run labels its two reads in the team namespace and nothing else.
    runs = {run["run_id"] for run in result["runs"].values()}
    labelled = [call for call in server.calls if call["run"]]
    assert {call["run"] for call in labelled} == runs
    read = sorted((c["op"], c["body"].get("memory_key", "")) for c in labelled)
    assert read == sorted([("memory.get", kf.PROCEDURE_KEY), ("memory.search", "")] * 2)
    assert all(call["body"]["namespace"] == TEAM for call in labelled)


async def test_the_problem_and_the_later_outcome_link_to_the_two_runs(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    # The expected document compares every link but for its ids.
    by_name = {link["name"]: link["ref"] for link in result["links"]}
    assert by_name["problem"]["run_id"] == result["runs"]["run_1"]["run_id"]
    assert by_name["later_outcome"]["run_id"] == result["runs"]["run_2"]["run_id"]


async def test_a_refusal_a_grade_and_the_review_search_carry_their_request_id(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    ids = {check["name"]: check["request_id"] for check in result["checks"]}
    # The reporter's second search is the one sent while the plan awaits review, the
    # curator's second close holds another plan, the reviewer's five accepts are of the
    # rejected plan, with the first plan's hash, of the plan the source edit made stale,
    # of the plan it read and of that plan again, and its third decision is the
    # acceptance of its own proposal.
    decided = {
        "second_close_refused_and_the_plan_unchanged": server.ops(CLOSE, CURATOR)[1],
        "reported_revision_served_while_the_plan_awaits_review": server.ops(
            "memory.search", REPORTER
        )[1],
        "curator_accept_refused": server.ops(APPLY, CURATOR)[0],
        "reporter_accept_refused": server.ops(APPLY, REPORTER)[0],
        "correction_reads_as_missing_to_the_reporter": server.ops(GET, REPORTER)[0],
        "accept_of_the_rejected_plan_refused": server.ops(APPLY, REVIEWER)[0],
        "accept_with_the_first_hash_refused_with_the_current_hash": server.ops(APPLY, REVIEWER)[1],
        "accept_after_the_source_edit_refused": server.ops(APPLY, REVIEWER)[2],
        "second_accept_publishes_nothing": server.ops(APPLY, REVIEWER)[4],
        "reviewer_accepts_its_own_proposal_only_as_its_own": server.ops(DECIDE, REVIEWER)[2],
        "run_1_graded_once": server.ops("run.grade")[0],
        "resolve_before_publication_refused": server.ops(UPDATE)[1],
        "plan_applied_and_the_definition_promoted": server.ops(APPLY, REVIEWER)[3],
        "accept_audited_to_the_reviewer": server.ops(APPLY, REVIEWER)[3],
    }
    for name, call in decided.items():
        assert ids[name] == call["request_id"], name
    # A check that rests on more than one call names none.
    assert ids["proposal_not_served"] == ""


async def test_versions_survive_a_reader_that_holds_numbers_as_doubles(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    _, result = await run(kf, tmp_path / "result.json")
    revisions = [entry["revision"] for entry in result["stages"] if "revision" in entry]
    revisions += [entry["copy"] for entry in result["stages"] if "copy" in entry]
    revisions += [run["control"]["revision"] for run in result["runs"].values()]
    revisions += [link["ref"] for link in result["links"] if "version" in link["ref"]]
    filed = stage(result, "report")
    revisions += [filed["handoff"]["target"], filed["reported"], filed["served"]]
    versions = [found["version"] for found in revisions if isinstance(found, dict)]
    by_name = {link["name"]: link["ref"] for link in result["links"]}
    versions.append(by_name["problem_to_correction"]["resolution_revision"])
    # The two a run was served are among them: `run.reliance` answers decimal text. So
    # are the two copies, whose version a search hit holds as a number, the two a
    # report holds, the one it was filed against and the one that resolved it, and the
    # two the report stage prints: the reported revision and the one run 1 was served.
    assert len(versions) == 15 and all(isinstance(version, str) for version in versions)
    as_doubles = json.loads(json.dumps(result), parse_int=float)
    assert as_doubles["stages"] == result["stages"] and as_doubles["links"] == result["links"]
    # As a number, the same version would not survive the round trip.
    assert all(int(float(int(version))) != int(version) for version in versions)


# ---- preflight ---------------------------------------------------------------------------


async def test_preflight_names_every_miss_and_sends_no_write_op(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = tmp_path / "fixture"
    shutil.copytree(kf.FIXTURE, fixture)
    (fixture / "numbers/week-2.json").unlink()
    (fixture / "procedure.json").write_text("{")
    monkeypatch.setattr(kf, "FIXTURE", fixture)
    server.lacks_ops.add("memory.lineage")
    server.lacks_fields.add(("memory.set", "if_match_sha256"))
    server.state["namespaces"][TEAM] = {"tags": []}
    server.state["grants"][OWN] = {CURATOR: "admin"}
    keys = tokens(curator=token(CURATOR, [TEAM], ["admin"]))

    code, result = await run(kf, tmp_path / "result.json", keys)

    assert misses(result) == {
        ("fixture", "numbers/week-2.json"),
        ("fixture", "procedure.json"),
        ("op", "memory.lineage"),
        ("field", "memory.set.if_match_sha256"),
        ("token", "curator"),
        ("namespace", TEAM),
        ("grant", OWN),
    }
    assert (code, result["status"]) == (4, "unavailable")
    assert {call["op"] for call in server.calls} == {
        "ops.capabilities",
        "namespace.get",
        "grants.list",
        "namespace.list_mine",
    }
    assert OWN not in {call["body"].get("namespace") for call in server.calls}
    assert [entry["status"] for entry in result["stages"][1:3]] == ["not_run", "not_run"]

    # Without its inputs the example sends nothing at all.
    server.calls.clear()
    code, result = await run(kf, tmp_path / "other.json", keys={})
    flags = {f"--{role}-api-key" for role in kf.ROLES}
    assert {what for kind, what in misses(result) if kind == "input"} == flags
    assert code == 3 and not server.calls


async def test_preflight_sends_no_refusal_probe_when_claims_fail(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    keys = tokens(curator=token(CURATOR, [TEAM, OWN], ["writer"]))
    code, result = await run(kf, tmp_path / "result.json", keys)
    assert code == 3 and misses(result) == {("token", "curator")}
    assert not server.ops("memory.definitions.list")
    assert OWN not in {call["body"].get("namespace") for call in server.calls}
    assert not server.state["namespaces"]


async def test_preflight_names_a_scoped_token(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    scoped = token(CURATOR, [TEAM], ["writer"], ns_roles={TEAM: "writer", "elsewhere": "admin"})
    code, result = await run(kf, tmp_path / "result.json", tokens(curator=scoped))
    found = [m for m in stage(result, "preflight")["misses"] if m["what"] == "curator"]
    assert code == 3 and len(found) == 1
    assert found[0]["kind"] == "token" and "scoped token" in found[0]["detail"]
    assert not server.ops("memory.definitions.list")


@pytest.mark.parametrize(
    "base",
    ["example.invalid", "localhost:7777", "ftp://example.invalid", " " + BASE, "http://[::1"],
    ids=["no scheme", "a host and a port", "another scheme", "a leading space", "no URL at all"],
)
async def test_a_base_url_the_client_does_not_take_is_a_named_input_miss(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, base: str
) -> None:
    code, result = await run(kf, tmp_path / "result.json", base=base)
    assert (code, result["status"]) == (3, "not_ready")
    [found] = stage(result, "preflight")["misses"]
    assert (found["kind"], found["what"]) == ("input", "--base-url")
    assert found["detail"] == "not an http or https URL with a host and no user:password@"
    assert not server.calls and stage(result, "setup")["status"] == "not_run"


async def test_a_refused_base_url_is_named_beside_an_unset_token(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json", owners(), base="example.invalid")
    assert misses(result) == {("input", "--base-url"), ("input", "--curator-api-key")}
    assert code == 3 and not server.calls


@pytest.mark.parametrize(
    "directory",
    [
        "absent",
        "a file",
        # Root writes to a directory whatever its mode.
        pytest.param("read only", marks=pytest.mark.skipif(os.geteuid() == 0, reason="root")),
    ],
)
async def test_a_result_path_that_cannot_be_written_is_a_named_input_miss(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    directory: str,
) -> None:
    parent = tmp_path / "parent"
    if directory == "a file":
        parent.write_text("")
    if directory == "read only":
        parent.mkdir(mode=0o500)
    names = ["--org", ORG, "--team-namespace", TEAM, "--reporter-namespace", OWN]
    # The run ends with its exit code and prints the result it could not write.
    code = await kf.main(["run", *arguments(parent / "result.json"), *names])
    result = json.loads(capsys.readouterr().out)
    [found] = stage(result, "preflight")["misses"]
    assert (found["kind"], found["what"]) == ("input", "--result")
    assert found["detail"] == "its directory does not exist or cannot be written"
    assert (code, result["status"]) == (3, "not_ready")
    assert not server.calls


@pytest.mark.parametrize(
    "answer,named,code,said",
    [
        (coded(503, "BACKEND_UNAVAILABLE"), ("token", "reviewer"), 3, "503 BACKEND_UNAVAILABLE"),
        (not_routed(), ("op", "ops.capabilities"), 4, "404"),
    ],
    ids=["refused", "not served"],
)
async def test_a_failed_capabilities_read_is_a_named_miss(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    answer: httpx.Response,
    named: tuple[str, str],
    code: int,
    said: str,
) -> None:
    # The first capabilities read is the reviewer's.
    server.script[("ops.capabilities", 1)] = answer
    exit_code, result = await run(kf, tmp_path / "result.json")
    assert exit_code == code and misses(result) == {named}
    found = stage(result, "preflight")["misses"][0]
    # The code is the server's own: an answer that carries none names its status alone.
    assert found["detail"] == f"ops.capabilities: {said}"
    assert stage(result, "setup")["status"] == "not_run"
    assert not server.ops("namespace.register")


async def test_not_ready_and_unavailable_have_their_own_exit_codes(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    assert (await run(kf, tmp_path / "passed.json"))[0] == 0
    # The names are spent: the same run again is the operator's to fix.
    code, result = await run(kf, tmp_path / "spent.json")
    assert (code, result["status"]) == (3, "not_ready")
    assert misses(result) == {("namespace", TEAM), ("grant", TEAM), ("grant", OWN)}
    server.lacks_ops.add("run.grade")
    code, result = await run(kf, tmp_path / "lacking.json")
    assert (code, result["status"]) == (4, "unavailable")
    with pytest.raises(SystemExit) as usage:
        await kf.main(["run"])
    assert usage.value.code == 2


CLASSIFIED: list[tuple[str, Callable[[ScriptedLoom], None], str, int]] = [
    ("the probe lacks an op", lambda s: s.lacks_ops.add("run.grade"), "unavailable", 4),
    (
        "the probe lacks a request field",
        lambda s: s.lacks_fields.add(("memory.promote", "approved_sha256")),
        "unavailable",
        4,
    ),
    ("404", lambda s: s.script.update({("run.begin", 1): not_routed()}), "unavailable", 4),
    (
        "503 SCHEMA_PENDING",
        lambda s: s.script.update({("run.begin", 1): coded(503, "SCHEMA_PENDING")}),
        "unavailable",
        4,
    ),
    (
        "404 RESOURCE_NOT_FOUND",
        lambda s: s.script.update({("run.begin", 1): coded(404, "RESOURCE_NOT_FOUND")}),
        "failed",
        1,
    ),
    (
        "503 OVERLOADED",
        lambda s: s.script.update({("run.begin", 1): coded(503, "OVERLOADED")}),
        "failed",
        1,
    ),
]


@pytest.mark.parametrize("seen,arrange,status,code", CLASSIFIED, ids=[row[0] for row in CLASSIFIED])
async def test_the_classification_table_one_case_per_row(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    seen: str,
    arrange: Callable[[ScriptedLoom], None],
    status: str,
    code: int,
) -> None:
    arrange(server)
    exit_code, result = await run(kf, tmp_path / "result.json")
    assert (exit_code, result["status"]) == (code, status)
    stopped = next(entry for entry in result["stages"] if entry["status"] == status)
    if stopped["stage"] == "run_1":
        # A refusal mid-run is reported with what the server answered.
        assert stopped["detail"] == f"run.begin as reporter: {seen}"
        assert stopped["request_id"] == server.ops("run.begin")[0]["request_id"]
    else:
        assert stopped["stage"] == "preflight" and not server.ops("namespace.register")
    assert result["qualified"] is False and len(server.ops("run.begin")) <= 1


@pytest.mark.parametrize(
    "op,stopped,later,unsent",
    [
        ("knowledge.upsert", "setup", "run_1", "run.begin"),
        (OPEN, "investigation", "review", CLOSE),
    ],
    ids=["a document write in setup", "a correction op in investigation"],
)
async def test_an_op_missing_after_a_passing_probe_is_unavailable(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    op: str,
    stopped: str,
    later: str,
    unsent: str,
) -> None:
    server.script[(op, 1)] = not_routed()
    code, result = await run(kf, tmp_path / "result.json")
    assert (code, result["status"]) == (4, "unavailable")
    assert stage(result, "preflight")["status"] == "passed"
    assert stage(result, stopped)["status"] == "unavailable"
    assert stage(result, later)["status"] == "not_run" and not server.ops(unsent)


@pytest.mark.parametrize(
    "arrange,named",
    [
        (
            lambda s: s.lacks_ops.update({OPEN, CHECKPOINT, CLOSE, GET, LIST, CANCEL, APPLY}),
            {("op", op) for op in (OPEN, CHECKPOINT, CLOSE, GET, LIST, CANCEL, APPLY)},
        ),
        (lambda s: s.lacks_fields.add((CLOSE, "plan")), {("field", f"{CLOSE}.plan")}),
        (lambda s: s.lacks_ops.add("memory.history"), {("op", "memory.history")}),
    ],
    ids=["no correction op", "a close that takes no plan", "no history op"],
)
async def test_a_deployment_without_the_correction_ops_is_unavailable_before_any_write(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    arrange: Callable[[ScriptedLoom], None],
    named: set[tuple[str, str]],
) -> None:
    arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    assert (code, result["status"]) == (4, "unavailable")
    assert misses(result) == named
    assert not [call for call in server.calls if call["op"] not in READS]


# ---- the reporter, the evidence and the control question ----------------------------------


def test_the_reporter_is_a_function_of_what_was_served(kf: ModuleType) -> None:
    fixture, _ = kf.load_fixture()
    expected = fixture["expected.json"]["reports"]
    procedure = fixture["procedure.json"]
    preference = fixture["curation.json"]["personal_request"]
    first, amended = fixture["definition.json"], fixture["curation.json"]["amended"]
    week_1, week_2 = fixture["numbers/week-1.json"], fixture["numbers/week-2.json"]

    def report(definition: Any, numbers: Any) -> Any:
        return kf.weekly_report(definition, procedure, preference, numbers)

    # The definition decides the outcome, whatever the week.
    assert report(first, week_1)["report"] != expected["week-1"]
    assert report(first, week_2)["report"] == {**expected["week-2"], "active_rate": None}
    assert report(amended, week_1)["report"] == expected["week-1"]
    assert report(amended, week_2)["report"] == expected["week-2"]
    assert report(None, week_2) == {"status": "blocked", "report": None}
    served = ["definition", "procedure", "preference", "numbers"]
    assert list(inspect.signature(kf.weekly_report).parameters) == served


def test_run_2_takes_its_definition_only_from_the_governed_hit_function(kf: ModuleType) -> None:
    text = json.dumps({"term": "active account", "source_column": "active_accounts"})
    hit = {"memory_key": kf.DEFINITION_KEY, "content_excerpt": text}
    other = {"memory_key": kf.PROCEDURE_KEY, "content_excerpt": "{}", "governed": True}
    assert kf.governed_definition({"results": [{**hit, "governed": True}]}) == json.loads(text)
    assert kf.governed_definition({"results": [hit]}) is None
    assert kf.governed_definition({"results": [{**hit, "governed": "true"}]}) is None
    assert kf.governed_definition({"results": [other, {**hit, "governed": True}]}) is None
    assert kf.governed_definition({"results": []}) is None


async def test_run_2_takes_its_definition_only_from_the_governed_hit(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    def ungoverned(loom: ScriptedLoom) -> None:
        # The corrected text stays readable as an ordinary row; no hit is governed.
        loom.state["shared"].clear()

    server.script[("run.begin", 2)] = ungoverned
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "run_2")["served"]["governed"] is False
    assert result["runs"]["run_2"]["report"] is None
    amended = server.state["rows"][f"{TEAM}|-|{kf.DEFINITION_KEY}"]["value"]
    assert amended == kf.load_fixture()[0]["curation.json"]["amended"]


async def test_the_reflection_holds_no_correction_and_no_number(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    await run(kf, tmp_path / "result.json")
    first, second = (call["body"] for call in server.ops("run.complete"))
    reflection = first["reflection"]
    assert set(reflection) == {"what_failed", "evidence"}
    assert reflection["evidence"] == [kf.DEFINITION_KEY]
    said = " ".join(reflection["what_failed"])
    assert "active_accounts" not in said and "active_users" not in said
    assert not re.search(r"\d", said)
    assert "reflection" not in second
    for body in (first, second):
        assert (body["status"], body["outcome"]) == ("completed", "none")
        assert body["memories_used"] == [kf.DEFINITION_KEY, kf.PROCEDURE_KEY]
        assert "recalled_keys" not in body and "memories_delivered" not in body


async def test_returned_has_both_branches(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    run_row = {"grade": "pass", "grade_source": "fixture-grader", "memories_used": ["a", "b"]}
    grader = {"actor": REVIEWER, "held_by": "loom", "read": "audit.list"}
    absent = kf.evidence_of({"run": run_row, "recalled": -1, "recalled_keys": []}, grader)
    assert absent["returned"] == {"state": "not_recorded"}
    assert absent["client_reported"] == {"state": "reported", "keys": ["a", "b"]}
    assert absent["graded"]["grader"] == grader and absent["graded"]["source"] == "fixture-grader"
    empty = kf.evidence_of({"run": run_row, "recalled": 0, "recalled_keys": []}, "not_recorded")
    assert empty["returned"] == {"state": "recorded", "count": 0, "keys": []}
    assert empty["graded"]["grader"] == "not_recorded"
    bare = kf.evidence_of({"run": {"memories_used": []}, "recalled": 1, "recalled_keys": ["a"]}, {})
    assert bare["returned"] == {"state": "recorded", "count": 1, "keys": ["a"]}
    assert bare["client_reported"] == {"state": "none"} and bare["graded"] == {
        "state": "not_graded"
    }

    # A server whose `run.get` holds what Loom returned to a run: the labelled search, by key.
    server.trace_log = True
    code, result = await run(kf, tmp_path / "result.json")
    recorded = {"state": "recorded", "count": 2}
    assert code == 0
    for found in result["runs"].values():
        returned = found["returned"]
        assert {name: returned[name] for name in recorded} == recorded
        assert set(returned["keys"]) == {kf.DEFINITION_KEY, kf.PROCEDURE_KEY}
        assert found["client_reported"]["state"] == "reported"


async def test_the_evidence_read_waits_for_the_recorded_search(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    graded = {"run": {"grade": "pass"}}
    served = {"recalled": 1, "recalled_keys": [kf.DEFINITION_KEY]}
    assert kf.evidence_shown({**graded, "recalled": -1}, "pass") is True
    assert kf.evidence_shown({**graded, **served}, "pass") is True
    assert kf.evidence_shown({**graded, "recalled": 0, "recalled_keys": []}, "pass") is False
    # Another key alone is not the run's search for the definition.
    other = {"recalled": 1, "recalled_keys": [kf.PROCEDURE_KEY]}
    assert kf.evidence_shown({**graded, **other}, "pass") is False
    assert kf.evidence_shown({**graded, **served}, "fail") is False

    # The grader's reads of run 1 pass; the evidence reads then lack the trace twice.
    server.trace_log = True
    server.script[("run.grade", 2)] = lambda loom: setattr(loom, "trace_late", 2)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    assert all(found["returned"]["count"] == 2 for found in result["runs"].values())
    evidence = stage(result, "evidence")["request_ids"]
    reads = [c for c in server.ops("run.get", REPORTER) if c["request_id"] in evidence]
    assert len(reads) == 4


async def test_a_recorded_search_that_never_shows_fails_the_evidence_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # A server whose `run.get` holds what Loom returned to a run, and that never shows
    # either run's search.
    never_traced(server)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "evidence")["status"] == "failed"
    passed = checks(result)
    assert not passed["run_1_evidence_read"] and not passed["run_2_evidence_read"]
    for found in result["runs"].values():
        # What the run reports is what the server answered: recorded, and empty.
        assert found["returned"] == {"state": "recorded", "count": 0, "keys": []}
        assert found["graded"]["state"] == "graded"
        assert found["client_reported"]["keys"] == [kf.DEFINITION_KEY, kf.PROCEDURE_KEY]
    evidence = stage(result, "evidence")["request_ids"]
    reads = [c for c in server.ops("run.get", REPORTER) if c["request_id"] in evidence]
    assert len(reads) == 2 * kf.VISIBILITY_READS


# ---- the revision each run was served ------------------------------------------------------


async def test_the_result_names_the_revision_each_run_was_served(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and len(server.copies) == 2
    first, second = (stage(result, name)["revision"] for name in ("run_1", "run_2"))
    # Each run names the copy its governed hit was served: the one the last promotion
    # before it wrote, which no `memory.get` of the source row answers.
    names = {"kind": "memory", "namespace": TEAM, "key": kf.DEFINITION_KEY}
    assert first == {**names, "version": str(server.copies[0]), "read": kf.SERVED_READ}
    assert second == {**names, "version": str(server.copies[1]), "read": kf.SERVED_READ}
    assert first["version"] != second["version"]
    rows = [stage(result, name)["revision"] for name in ("setup", "investigation", "publication")]
    assert not {first["version"], second["version"]} & {row["version"] for row in rows}
    # The stage of each promotion names the copy it wrote, as the reviewer's search of
    # the shared scope answered it, and each run was served that copy.
    written = [stage(result, name)["copy"] for name in ("setup", "publication")]
    assert written == [
        {**names, "version": found["version"], "read": kf.COPY_READ} for found in (first, second)
    ]
    passed = checks(result)
    assert passed["run_1_revision_recorded"] and passed["run_2_revision_recorded"]
    assert passed["run_1_served_the_published_copy"] and passed["run_2_served_the_published_copy"]
    # A copy is read by the reviewer, under no run: the read leaves no run a receipt.
    copies = server.ops("memory.search", REVIEWER)
    assert [call["run"] for call in copies] == ["", ""]
    assert copies[0]["request_id"] in stage(result, "setup")["request_ids"]
    assert copies[1]["request_id"] in stage(result, "publication")["request_ids"]

    # One read per run, the reporter's, once the run is closed and graded, and one
    # more of run 1 in the report stage, which prints what that run's receipt holds.
    reads = server.ops("run.reliance")
    runs = [result["runs"][name]["run_id"] for name in ("run_1", "run_1", "run_2")]
    assert [(c["subject"], c["body"]["run_id"]) for c in reads] == [(REPORTER, run) for run in runs]
    assert reads[1]["request_id"] in stage(result, "report")["request_ids"]
    for sent in reads:
        grades = [
            c for c in server.ops("run.grade") if c["body"]["run_id"] == sent["body"]["run_id"]
        ]
        assert server.calls.index(grades[0]) < server.calls.index(sent)
    # Each item the report lists is printed with the versions it was served at.
    said = capsys.readouterr().err
    for name, found in (("run_1", first), ("run_2", second)):
        assert f"  {name}: reported memory {kf.DEFINITION_KEY}: {found['version']}\n" in said
        assert f"  {name}: reported memory {kf.PROCEDURE_KEY}: " in said


async def test_the_newest_copy_is_named_when_a_lagging_search_served_the_source_row(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The accept writes the row and then promotes it. The reporter's replica holds the
    # row and not yet the promotion for two searches, which serve the amended source row
    # as an ordinary hit: one content under two versions.
    server.script[(APPLY, 6)] = before_the_promotion(2)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    run_2 = result["runs"]["run_2"]["run_id"]
    [versions] = server.served[run_2][kf.DEFINITION_KEY].values()
    published = int(stage(result, "publication")["revision"]["version"])
    assert versions == {published, server.copies[1]}
    assert stage(result, "run_2")["revision"]["version"] == str(server.copies[1])


def before_the_promotion(searches: int) -> Callable[[ScriptedLoom], None]:
    """Scripted after the accept: the reporter's next `searches` searches are answered
    by a replica that holds the row the accept wrote and not yet its promotion."""

    def lag(loom: ScriptedLoom) -> None:
        between = copy.deepcopy(loom.state)
        between["shared"] = copy.deepcopy(loom.before["shared"])
        loom.lagging[(REPORTER, "memory.search")] = [between, searches]

    return lag


def source_row_alone(loom: ScriptedLoom) -> httpx.Response:
    """A report that lists the definition at its source row's version and nowhere else."""
    listed = [{"versions": [str(DEFINITION(loom)["version"])]}]
    item = {"kind": "memory", "key": "definition/active-account", "state": "reported"}
    body = {"found": True, "items": [{**item, "revisions": listed}], "truncated": False}
    return httpx.Response(200, json=body)


async def test_the_wait_for_the_copys_receipt_does_not_end_on_the_source_rows(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The reporter's replica holds the row the accept wrote and not yet its promotion
    # for one search, which serves the amended source row as an ordinary hit. Receipts
    # are written one at a time: the first read of run 2's report lists that row's
    # version alone.
    # `run.reliance` 1 and 2 read run 1, in its own stage and in the report stage.
    server.script[(APPLY, 6)] = before_the_promotion(1)
    server.script[("run.reliance", 3)] = source_row_alone
    code, result = await run(kf, tmp_path / "result.json")
    published = stage(result, "publication")["revision"]["version"]
    served = stage(result, "run_2")["revision"]["version"]
    assert published == str(DEFINITION(server)["version"]) != str(server.copies[1])
    assert code == 0 and served == str(server.copies[1])
    run_2 = result["runs"]["run_2"]["run_id"]
    assert len([c for c in server.ops("run.reliance") if c["body"]["run_id"] == run_2]) == 2


async def test_a_run_that_was_not_served_the_published_copy_fails(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # Run 2's report never lists the copy the correction's promotion wrote: it lists the
    # source row's version, which is above the version run 1 was served. The first two
    # reads are of run 1, in its own stage and in the report stage.
    for number in range(3, 3 + kf.VISIBILITY_READS):
        server.script[("run.reliance", number)] = source_row_alone
    code, result = await run(kf, tmp_path / "result.json")
    run_2 = stage(result, "run_2")
    assert code == 1 and run_2["status"] == "failed"
    assert int(run_2["revision"]["version"]) > int(stage(result, "run_1")["revision"]["version"])
    # The stage names what the report lists, and not the copy the reviewer read.
    assert run_2["revision"]["version"] == stage(result, "publication")["revision"]["version"]
    assert run_2["revision"]["version"] != stage(result, "publication")["copy"]["version"]
    failed = {c["name"]: c["detail"] for c in result["checks"] if not c["passed"]}
    assert failed == {"run_2_served_the_published_copy": "another version"}


async def test_a_copy_the_reviewer_never_reads_stops_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # After the accept's promotion the reviewer's searches still serve the copy of the
    # first one: no version is taken from a copy that holds another text.
    lagging = kf.VISIBILITY_READS + 1
    server.script[(APPLY, 6)] = lambda loom: loom.lag(REVIEWER, "memory.search", lagging)
    code, result = await run(kf, tmp_path / "result.json")
    publication = stage(result, "publication")
    assert code == 1 and publication["status"] == "failed"
    assert publication["detail"] == "not_visible_in_time: the shared copy as the reviewer reads it"
    assert "copy" not in publication and stage(result, "run_2")["status"] == "not_run"
    assert len(server.ops("memory.search", REVIEWER)) == 1 + kf.VISIBILITY_READS


def search_document_lags(loom: ScriptedLoom) -> None:
    """Scripted after a promotion: one search reads its copy and not its search document."""
    loom.search_documents_late = 1


async def test_a_copys_version_is_not_the_search_document_of_an_earlier_promotion(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The reviewer's first search after the accept's promotion reads the copy it wrote
    # and the search document of the first promotion: the amended text at the first
    # copy's version, which does not end the wait.
    server.script[(APPLY, 6)] = search_document_lags
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and all(checks(result).values()), checks(result)
    assert server.search_documents_late == 0
    first, second = (stage(result, name)["copy"]["version"] for name in ("setup", "publication"))
    assert (first, second) == (str(server.copies[0]), str(server.copies[1]))
    assert len(server.ops("memory.search", REVIEWER)) == 3


def test_a_copys_version_is_read_only_from_a_stored_row_with_the_approved_text(
    kf: ModuleType,
) -> None:
    approved = {"term": "active account", "aliases": []}

    def served(**hit: Any) -> dict[str, Any]:
        text = json.dumps(hit.pop("value", approved))
        return {"results": [{"memory_key": kf.DEFINITION_KEY, "content_excerpt": text, **hit}]}

    # The version a hit holds as a number, as decimal text.
    version = 1796381474080645465
    assert kf.copy_version(served(version=version), approved) == str(version)
    # A governed hit carries no version, and neither does a hit that names none.
    assert kf.copy_version(served(version=0, governed=True), approved) == ""
    assert kf.copy_version(served(), approved) == ""
    # Another text is the copy of another promotion, and another key is another row.
    assert kf.copy_version(served(version=version, value={"term": "other"}), approved) == ""
    assert kf.copy_version(served(version=version, memory_key="note/a"), approved) == ""
    assert kf.copy_version({"results": []}, approved) == kf.copy_version({}, approved) == ""
    unread = {"memory_key": kf.DEFINITION_KEY, "content_excerpt": "not JSON", "version": version}
    assert kf.copy_version({"results": [unread]}, approved) == ""


async def test_a_missing_receipt_is_reported_not_guessed(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    def listed(*revisions: list[str], kind: str = "memory", key: str = "a") -> dict[str, Any]:
        held = [{"versions": versions} for versions in revisions]
        return {"found": True, "items": [{"kind": kind, "key": key, "revisions": held}]}

    def named(got: dict[str, Any]) -> Any:
        found = kf.served_revision(got, TEAM, "a")
        return found if isinstance(found, str) else found["version"]

    # The newest version by its number, whatever the order and the length of the text.
    assert named(listed(["9", "10"], ["8"])) == "10" and named(listed(["8"], ["9", "10"])) == "10"
    # No run, no item, a report with no receipt, and a revision held by its hash alone.
    for got in ({"found": False, "items": []}, {"found": True}, listed(), listed([])):
        assert named(got) == "not_recorded"
    # Another key's revision and a document's under the same key are not the memory's.
    assert named(listed(["7"], key="b")) == named(listed(["7"], kind="document")) == "not_recorded"

    # A server that writes a receipt for a keyed read and none for a search: the report
    # lists the procedure's revision and names none for the definition.
    server.wrong.add("a search writes no receipt")
    code, result = await run(kf, tmp_path / "result.json")
    run_1 = stage(result, "run_1")
    assert code == 1 and (run_1["status"], run_1["revision"]) == ("failed", "not_recorded")
    failed = {c["name"]: c["detail"] for c in result["checks"] if not c["passed"]}
    recorded = ("run_1_revision_recorded", "run_1_served_the_published_copy")
    assert failed == dict.fromkeys(recorded, "not_recorded")
    # The read was repeated for the whole wait, and its last answer held a version of the
    # procedure, which the stage does not print in the definition's place.
    assert len(server.ops("run.reliance")) == kf.VISIBILITY_READS
    assert set(server.served[result["runs"]["run_1"]["run_id"]]) == {kf.PROCEDURE_KEY}
    stored = {str(row["version"]) for row in server.state["rows"].values()}
    known = stored | {str(version) for version in server.copies}
    assert server.copies and not known & set(re.findall(r"\d{10,}", json.dumps(run_1)))
    assert stage(result, "run_2")["status"] == "not_run"


async def test_the_reliance_read_waits_for_a_receipt_written_after_the_answer(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The first two reads of run 1's report come before its receipts are written.
    server.receipts_late = 2
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and stage(result, "run_1")["revision"]["version"] == str(server.copies[0])
    run_1 = result["runs"]["run_1"]["run_id"]
    reads = [c for c in server.ops("run.reliance") if c["body"]["run_id"] == run_1]
    # Three in the run's own stage, and the one of the report stage.
    assert len(reads) == 4 and reads[3]["request_id"] in stage(result, "report")["request_ids"]


# ---- the runs by revision ----------------------------------------------------------------

REVISION_RUNS = "run.revision_runs"
LISTED = (
    "run_1_listed_failed_under_the_reported_revision",
    "reported_revision_names_the_report",
    "run_2_listed_passed_under_the_published_revision",
    "reported_and_published_revisions_differ",
)
NOT_GATING = {"kind": "criterion", "exercised": True, "gates_qualified": False}


def failed_checks(result: dict[str, Any]) -> set[str]:
    return {name for name, passed in checks(result).items() if not passed}


def detail_of(result: dict[str, Any], name: str) -> str:
    return next(str(check["detail"]) for check in result["checks"] if check["name"] == name)


async def test_the_evidence_stage_lists_the_failed_run_under_the_reported_revision_with_its_report(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and not failed_checks(result)
    outcomes = stage(result, "evidence")["revision_outcomes"]
    runs = result["runs"]
    # Each revision is the one its run's receipt names: the versions the two run stages
    # read with `run.reliance`, which differ.
    first, fresh = (stage(result, name)["revision"]["version"] for name in ("run_1", "run_2"))
    assert first != fresh
    assert outcomes == {
        "read": "run.revision_runs: runs_listed, reports",
        "reported": {
            "version": first,
            "run_id": runs["run_1"]["run_id"],
            "grade": "fail",
            "report_id": result["ids"]["report_id"],
        },
        "published": {"version": fresh, "run_id": runs["run_2"]["run_id"], "grade": "pass"},
    }
    assert result["coverage"]["revision_outcomes"] == NOT_GATING
    assert set(LISTED) <= set(checks(result))
    # One read, by the reviewer, of the definition in the team namespace, with no window.
    (sent,) = server.ops(REVISION_RUNS)
    assert sent["subject"] == REVIEWER and sent["body"]["namespace"] == TEAM
    assert (sent["body"]["kind"], sent["body"]["key"]) == ("memory", kf.DEFINITION_KEY)
    assert not {"since", "until", "limit", "report_id", "run_namespaces"} & set(sent["body"])
    # A run of another case reads the entry as the default loop's.
    other = kf.coverage("dispute", [])["revision_outcomes"]
    assert other == {**NOT_GATING, "exercised": False, "needs": "--case correction"}


def test_a_revision_is_found_by_a_version_and_a_run_by_its_id(kf: ModuleType) -> None:
    old = {"versions": ["5", "7"], "runs_listed": [{"run_id": "a", "grade": "fail"}]}
    new = {"versions": ["9"], "runs_listed": [{"run_id": "b", "grade": ""}, {"run_id": "a"}]}
    got = {"revisions": [new, old]}
    # By the version alone: not the newest revision and not the first of the answer.
    assert kf.revision_of(got, "7") == old and kf.revision_of(got, "9") == new
    assert kf.revision_of(got, "6") is None and kf.revision_of(got, "") is None
    assert kf.revision_of({}, "7") is None and kf.revision_of({"revisions": None}, "7") is None
    assert kf.listed_run(old, "a") == {"run_id": "a", "grade": "fail"}
    assert kf.listed_run(old, "b") is None and kf.listed_run(None, "a") is None
    assert kf.listed_run({"runs_listed": None}, "a") is None
    # A check passes on the grade alone, and says what the answer holds otherwise.
    assert kf.listed_outcome(old, "a", "fail") == (True, "")
    assert kf.listed_outcome(old, "a", "pass") == (False, "fail")
    assert kf.listed_outcome(new, "b", "pass") == (False, "not_recorded")
    assert kf.listed_outcome(old, "b", "pass") == (False, "not_listed")
    assert kf.listed_outcome(None, "a", "fail") == (False, "no_revision")


@pytest.mark.parametrize(
    "fault,detail,reads",
    [(regraded(2, "fail"), "fail", 1), (misfiled(2), "not_listed", 0)],
    ids=["listed as failed", "under the reported revision and not the published one"],
)
async def test_the_default_fresh_run_listed_as_failed_or_under_the_reported_revision_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, fault: str, detail: str, reads: int
) -> None:
    server.wrong.add(fault)
    code, result = await run(kf, tmp_path / "result.json")
    name = "run_2_listed_passed_under_the_published_revision"
    assert code == 1 and stage(result, "evidence")["status"] == "failed"
    assert failed_checks(result) == {name} and detail_of(result, name) == detail
    # A run that is listed with a grade ends the wait; one that is not is read for all of it.
    assert len(server.ops(REVISION_RUNS)) == (reads or kf.VISIBILITY_READS)
    published = stage(result, "evidence")["revision_outcomes"]["published"]
    held = (result["runs"]["run_2"]["run_id"], "fail") if reads else ("not_recorded",) * 2
    assert (published["run_id"], published["grade"]) == held
    assert result["qualified"] is False


@pytest.mark.parametrize("number", [1, 2])
async def test_a_default_run_listed_under_no_revision_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, number: int
) -> None:
    server.wrong.add(unlisted(number))
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "evidence")["status"] == "failed"
    name = LISTED[0] if number == 1 else LISTED[2]
    assert failed_checks(result) == {name} and detail_of(result, name) == "not_listed"
    held = stage(result, "evidence")["revision_outcomes"][
        "reported" if number == 1 else "published"
    ]
    # Nothing is filled in from another read: the entry says what the answer lacks.
    assert (held["run_id"], held["grade"]) == ("not_recorded", "not_recorded")
    assert len(server.ops(REVISION_RUNS)) == kf.VISIBILITY_READS


def one_more_failed_run(loom: ScriptedLoom) -> None:
    """Scripted after run 2 was graded: another run of the namespace that was served
    the published copy and was graded `fail`."""
    copy = shared(loom)
    run = {"namespace": TEAM, "status": "completed", "grade": "fail", "grade_source": "another"}
    loom.state["runs"]["f" * 32] = {**run, "memories_used": [], "metadata": {}, "searched": []}
    loom.served["f" * 32] = {copy["memory_key"]: {copy["content_sha256"]: {copy["version"]}}}


async def test_another_run_under_the_published_revision_does_not_fail_the_evidence_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    server.script[("run.grade", 2)] = one_more_failed_run
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and not failed_checks(result)
    # The published revision lists both runs, and the checks read run 2 by its id.
    _, got = server.on_run_revision_runs(
        {"sub": REVIEWER, "namespaces": [TEAM], "roles": ["admin"]},
        {"namespace": TEAM, "key": kf.DEFINITION_KEY},
        {},
    )
    newest = got["revisions"][0]
    listed = {found["run_id"]: found["grade"] for found in newest["runs_listed"]}
    assert listed == {"f" * 32: "fail", result["runs"]["run_2"]["run_id"]: "pass"}
    assert newest["grades"] == {"pass": 1, "fail": 1, "ungraded": 0}
    assert stage(result, "evidence")["revision_outcomes"]["published"]["grade"] == "pass"


async def test_a_fresh_run_listed_under_both_revisions_passes(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    def also_the_reported_copy(loom: ScriptedLoom) -> None:
        # A lagging search served run 2 the copy before, under the run's label.
        first = loom.served[next(iter(loom.served))][kf.DEFINITION_KEY]
        loom.served[list(loom.state["runs"])[1]][kf.DEFINITION_KEY].update(
            {content: set(versions) for content, versions in first.items()}
        )

    # After the run stage read its receipts: the stage names the newest version.
    server.script[("run.get", 3)] = also_the_reported_copy
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and not failed_checks(result)
    _, got = server.on_run_revision_runs(
        {"sub": REVIEWER, "namespaces": [TEAM], "roles": ["admin"]},
        {"namespace": TEAM, "key": kf.DEFINITION_KEY},
        {},
    )
    fresh = result["runs"]["run_2"]["run_id"]
    under = [[found["run_id"] for found in element["runs_listed"]] for element in got["revisions"]]
    assert len(under) == 2 and all(fresh in listed for listed in under)
    outcomes = stage(result, "evidence")["revision_outcomes"]
    assert (outcomes["published"]["run_id"], outcomes["published"]["grade"]) == (fresh, "pass")
    assert outcomes["reported"]["run_id"] == result["runs"]["run_1"]["run_id"]


async def test_the_read_by_revision_waits_for_a_receipt_and_a_grade_written_after_the_answer(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        # Two answers lack run 2's receipt and the next lacks its grade.
        loom.listing_receipts_late, loom.listing_grades_late = 2, 1
        code, result = await run(kf, tmp_path / "late.json")
        assert code == 0 and not failed_checks(result)
        assert len(loom.ops(REVISION_RUNS)) == 4
        assert (loom.listing_receipts_late, loom.listing_grades_late) == (0, 0)
    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        loom.listing_receipts_late = 10**6
        code, result = await run(kf, tmp_path / "never.json")
        assert code == 1 and stage(result, "evidence")["status"] == "failed"
        assert failed_checks(result) == {LISTED[2]} and detail_of(result, LISTED[2]) == "not_listed"
        assert len(loom.ops(REVISION_RUNS)) == kf.VISIBILITY_READS
    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        loom.listing_grades_late = 10**6
        code, result = await run(kf, tmp_path / "ungraded.json")
        assert code == 1 and failed_checks(result) == {LISTED[2]}
        assert detail_of(result, LISTED[2]) == "not_recorded"
        assert len(loom.ops(REVISION_RUNS)) == kf.VISIBILITY_READS


async def test_reports_not_served_to_the_reviewer_are_read_from_the_report_and_the_entry_says_so(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gets: list[int] = []
    for number, fault in enumerate(("", SERVES_NO_REPORTS)):
        with monkeypatch.context() as patch:
            loom = scripted_server(patch)
            loom.wrong |= {fault} - {""}
            code, result = await run(kf, tmp_path / f"result-{number}.json")
            assert code == 0 and not failed_checks(result)
            gets.append(len(loom.ops("knowledge.reports.get", REVIEWER)))
    outcomes = stage(result, "evidence")["revision_outcomes"]
    assert outcomes["read"] == (
        "run.revision_runs: runs_listed; knowledge.reports.get: target_version_text"
    )
    # The report is the one the stage filed, read once more by the reviewer, and the
    # reported revision holds the version it names.
    assert outcomes["reported"]["report_id"] == result["ids"]["report_id"]
    assert gets[1] == gets[0] + 1 and len(loom.ops(REVISION_RUNS)) == 1

    def another_version(loom: ScriptedLoom) -> None:
        report(loom)["target_version"] = 1

    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        loom.wrong.add(SERVES_NO_REPORTS)
        # A report that names a version the reported revision does not hold.
        loom.script[("run.grade", 2)] = another_version
        code, result = await run(kf, tmp_path / "another.json")
        assert code == 1 and LISTED[1] in failed_checks(result)
        assert detail_of(result, LISTED[1]) == "not_named"
        held = stage(result, "evidence")["revision_outcomes"]["reported"]
        assert held["report_id"] == "not_recorded"


async def test_a_report_under_the_rows_own_revision_passes_and_the_entry_says_so(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def row_apart(loom: ScriptedLoom) -> None:
        """The record keeps the row the report names as a revision of its own."""
        held, filed = loom.unlabelled[kf.DEFINITION_KEY], report(loom)
        for versions in held.values():
            versions.discard(filed["target_version"])
        held["2" * 64] = {filed["target_version"]}
        filed["target_sha256"] = "2" * 64

    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        loom.script[("run.grade", 2)] = row_apart
        code, result = await run(kf, tmp_path / "apart.json")
        assert code == 0 and not failed_checks(result)
        outcomes = stage(result, "evidence")["revision_outcomes"]
        assert outcomes["read"] == (
            "run.revision_runs: runs_listed, reports; the report under the row's revision"
        )
        assert outcomes["reported"]["report_id"] == result["ids"]["report_id"]
    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        # The report under the published revision is not the report of the reported one.
        loom.wrong.add(REPORTS_UNDER_NEWEST)
        code, result = await run(kf, tmp_path / "published.json")
        assert code == 1 and failed_checks(result) == {LISTED[1]}
        assert detail_of(result, LISTED[1]) == "not_named"
        assert len(loom.ops(REVISION_RUNS)) == kf.VISIBILITY_READS


async def test_an_answer_that_ignored_an_input_ends_unavailable_at_evidence(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    ignoring = {"found": False, "revisions": [], "ignored_args": ["key"]}
    server.script[(REVISION_RUNS, 1)] = httpx.Response(200, json=ignoring)
    path = tmp_path / "result.json"
    code, result = await run(kf, path)
    entry = stage(result, "evidence")
    assert (code, result["status"], entry["status"]) == (4, "unavailable", "unavailable")
    assert entry["detail"] == "run.revision_runs ignored key"
    assert len(server.ops(REVISION_RUNS)) == 1 and "revision_outcomes" not in entry
    assert not set(LISTED) & set(checks(result))


async def test_the_read_by_revision_is_asked_for_in_preflight_and_a_miss_after_it_is_unavailable(
    kf: ModuleType, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lacking = ({("op", REVISION_RUNS)}, {("field", f"{REVISION_RUNS}.key")})
    for number, named in enumerate(lacking):
        with monkeypatch.context() as patch:
            loom = scripted_server(patch)
            if number:
                loom.lacks_fields.add((REVISION_RUNS, "key"))
            else:
                loom.lacks_ops.add(REVISION_RUNS)
            code, result = await run(kf, tmp_path / f"lacking-{number}.json")
            assert (code, result["status"]) == (4, "unavailable") and misses(result) == named
            assert not [call for call in loom.calls if call["op"] not in READS]
    with monkeypatch.context() as patch:
        loom = scripted_server(patch)
        loom.script[(REVISION_RUNS, 1)] = not_routed()
        path = tmp_path / "result.json"
        code, result = await run(kf, path)
        assert (code, result["status"]) == (4, "unavailable")
        assert stage(result, "preflight")["status"] == "passed"
        assert stage(result, "evidence")["status"] == "unavailable"
        # The result file names what the run made, and `cleanup` removes it.
        assert await cleanup(kf, path) == 0 and read(path)["cleanup"] == "completed"
        assert not loom.state["rows"] and not loom.state["runs"]


def test_every_schedule_line_of_the_guide_names_a_registered_operation() -> None:
    lines = GUIDE.read_text().splitlines()
    start = lines.index("## What the agent host runs")
    table = []
    for line in lines[start + 1 :]:
        if line.startswith("|"):
            table.append([cell.strip() for cell in line.strip().strip("|").split("|")])
        elif table:
            break
    assert table[0] == ["Part", "The host", "Loom"] and len(table) > 3
    named: set[str] = set()
    for part, _, loom in table[2:]:
        ops = set(re.findall(r"`([a-z_]+(?:\.[a-z_]+)+)`", loom))
        # A row whose Loom column names no operation says nothing a host can call.
        assert ops and ops <= set(OPERATIONS_BY_NAME), part
        named |= ops
    # The sweep of failed grades by revision is a row, with the read it makes.
    assert REVISION_RUNS in named
    assert any("by revision" in part and REVISION_RUNS in loom for part, _, loom in table[2:])


NUMBER = re.compile(r"(?<![\w.-])\d+(?:\.\d+)?(?![\w-]|\.\d)")


def numbers_in(value: Any) -> set[str]:
    """The numbers in the strings and the JSON numbers of `value`, as whole tokens: the
    digits inside an id, a hash or a version are not one."""
    if isinstance(value, dict):
        value = list(value.values())
    if isinstance(value, list):
        return set().union(*(numbers_in(item) for item in value))
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return set()
    return set(NUMBER.findall(str(value)))


async def test_no_request_holds_a_figure_of_the_numbers_source(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The numbers come from the numbers source on every run and are never saved as
    # knowledge: no request of a whole run holds a count or a rate of a report.
    fixture, _ = kf.load_fixture()
    weeks = [fixture[name] for name in kf.FIXTURE_FILES if name.startswith("numbers/")]
    reports = fixture["expected.json"]["reports"].values()
    figures = {str(count) for week in weeks for count in week.values()}
    figures |= {report["active_rate"].split()[0] for report in reports}
    assert figures == {"1200", "804", "1260", "819", "67.0", "65.0"}
    assert (await run(kf, tmp_path / "result.json"))[0] == 0
    assert not figures & numbers_in([call["body"] for call in server.calls])
    # A number that ends a sentence or starts a line is found, as is a JSON number.
    found = numbers_in({"goal": "A report for 1200.", "content": "Counts:\n804 groups", "n": 65.0})
    assert found == {"1200", "804", "65.0"}
    assert numbers_in(["a1200", "1200-b", "0000-1200", "1200.5", "1.2.3", True]) == {"1200.5"}


# ---- the report ----------------------------------------------------------------------------


async def test_the_report_names_the_revision_that_was_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and result["coverage"]["report"]["exercised"] is True
    filed = stage(result, "report")
    # The reporter reads the source row by key and files against that read: revision 1,
    # which run 1 failed on, with its version as decimal text and the hash the read
    # answered. A governed hit carries neither.
    reads = [
        (c["body"]["agent"], c["body"]["memory_key"])
        for c in server.ops("memory.get", REPORTER)
        if c["request_id"] in filed["request_ids"]
    ]
    # After the report it reads the personal request's key in the team namespace.
    absent = [(agent, kf.PERSONAL_KEY) for agent in (kf.AGENTS["reporter"], "-")]
    assert reads == [("-", kf.DEFINITION_KEY), *absent]
    assert filed["reported"]["read"] == "memory.get before the report"
    read = {name: filed["reported"][name] for name in ("version", "sha256")}
    assert read == {name: stage(result, "setup")["revision"][name] for name in read}
    first = server.ops(SUBMIT)[0]
    sent = first["body"]
    assert (first["subject"], sent["agent"], sent["kind"]) == (REPORTER, "-", "outdated")
    assert (sent["target_kind"], sent["target_key"]) == ("memory", kf.DEFINITION_KEY)
    assert (sent["target_version"], sent["target_sha256"]) == (read["version"], read["sha256"])
    # As a number, the version would not survive a reader that holds doubles.
    assert int(float(int(sent["target_version"]))) != int(sent["target_version"])
    # The evidence is two references, to the run that failed and to its reflection; the
    # problem is what a person said, with no column name and no figure.
    run_1 = result["runs"]["run_1"]["run_id"]
    assert sent["evidence"] == [f"run:{run_1}", f"reflection:{run_1}"]
    # The run is named in the body as well: unset, the SDK sends "-", which names no run.
    assert sent["run_id"] == run_1 and first["run"] == ""
    assert "active_accounts" not in sent["problem"] and "active_users" not in sent["problem"]
    assert not re.search(r"\d", sent["problem"]) and "suggested_correction" not in sent

    # The reviewer takes the report, reads it and hands the curator the target it names
    # and its id. The curator holds `writer`: it calls no report op and reads the row.
    stored = report(server)
    assert result["ids"]["report_id"] == stored["report_id"]
    names = {"kind": "memory", "namespace": TEAM, "key": kf.DEFINITION_KEY}
    handed = {"report_id": stored["report_id"], "target": {**names, "version": read["version"]}}
    assert filed["handoff"] == handed and stored["assignee"] == REVIEWER
    callers = {c["subject"] for c in server.calls if c["op"].startswith("knowledge.reports.")}
    assert callers == {REPORTER, REVIEWER}
    assert {c["subject"] for c in server.ops(UPDATE)} == {REVIEWER}
    assert checks(result)["curator_read_the_reported_revision"] is True

    # The report ends resolved with the revision the promotion published, which Loom
    # holds as the link from the problem to its correction.
    published = stage(result, "publication")["revision"]["version"]
    assert (stored["state"], stored["resolution_revision"]) == ("resolved", published)
    link = next(link for link in result["links"] if link["name"] == "problem_to_correction")
    ref = {"kind": "report", "report_id": stored["report_id"], "resolution_revision": published}
    assert (link["ref"], link["held_by"]) == (ref, "loom")
    last = server.ops("knowledge.reports.get")[-1]
    assert last["subject"] == REPORTER
    assert last["request_id"] in stage(result, "evidence")["request_ids"]


async def test_a_second_submit_returns_the_same_report(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    first, second = server.ops(SUBMIT)
    # The same request under another request id: the report's id alone makes the repeat
    # the same report.
    assert first["body"] == second["body"] and first["request_id"] != second["request_id"]
    assert first["subject"] == second["subject"] == REPORTER
    assert list(server.state["reports"]) == [result["ids"]["report_id"]]
    assert checks(result)["second_submit_returns_the_same_report"] is True
    exercised = {"kind": "criterion", "exercised": True, "gates_qualified": True}
    assert result["coverage"]["repeated_report"] == exercised
    # The repeat precedes the take, so its answer is the first one's.
    assert server.calls.index(second) < server.calls.index(server.ops(UPDATE)[0])


async def test_a_resolve_before_publication_is_refused(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    take, early, resolve = server.ops(UPDATE)
    sent = [c["body"]["action"] for c in (take, early, resolve)]
    assert sent == ["take", "resolve", "resolve"]
    # The early resolution names the only revision there is, the reported one, before
    # the curator opens its correction.
    filed = stage(result, "report")
    assert early["request_id"] in filed["request_ids"]
    assert early["body"]["resolution_revision"] == filed["reported"]["version"]
    assert server.calls.index(early) < server.calls.index(server.ops(OPEN, CURATOR)[0])
    refused = next(c for c in result["checks"] if c["name"] == "resolve_before_publication_refused")
    assert (refused["passed"], refused["detail"]) == (True, "422 VALIDATION_FAILED")
    # The refusal changed nothing: the report the reviewer then read was still taken.
    assert checks(result)["report_unchanged_by_the_refused_resolve"] is True
    # The resolution follows the accept, which wrote and promoted the amended text, and
    # names the revision `memory.get` served after it.
    accepted = server.ops(APPLY, REVIEWER)[3]
    assert server.calls.index(accepted) < server.calls.index(resolve)
    published = stage(result, "publication")["revision"]["version"]
    assert resolve["body"]["resolution_revision"] == published != filed["reported"]["version"]
    assert resolve["request_id"] in stage(result, "publication")["request_ids"]
    assert checks(result)["report_resolved_with_the_published_revision"] is True


# ---- the person's turn and the personal request ------------------------------------------

WRITER = [REPORTER, f"process:{REPORTER}"]
PERSON = [REVIEWER, f"human:{REVIEWER}"]
ONLY_ITS_REFLECTION = "reader_wrote_only_its_reflection_to_the_team"
SETUP_WRITE_SHOWN = "audit_log_shows_the_setup_write"


def audit_reads(loom: ScriptedLoom, result: dict[str, Any]) -> list[dict[str, Any]]:
    """The bodies of the report stage's reads of the audit log, in order."""
    sent = stage(result, "report")["request_ids"]
    return [call["body"] for call in loom.ops("audit.list") if call["request_id"] in sent]


def reader_wrote(key: str, event_type: str = "memory.set") -> Callable[[ScriptedLoom], None]:
    """One more row of the audit log: a memory write of `key` by the reporter in the
    team namespace. No row is stored for it."""

    def change(loom: ScriptedLoom) -> None:
        loom.audit_row(event_type, TEAM, WRITER[1], request_id="", memory_key=key)

    return change


def reported(namespace: str, key: str, by: str = REPORTER) -> Callable[[ScriptedLoom], None]:
    """One more report, about `key` in `namespace`."""

    def change(loom: ScriptedLoom) -> None:
        held = {"report_id": "f" * 32, "version": 1, "state": "open", "kind": "outdated"}
        held.update(namespace=namespace, agent="-", problem="Another report.", reporter=by)
        held.update(target_kind="memory", target_key=key, target_version=1, evidence=[])
        loom.state["reports"]["f" * 32] = {**held, "assignee": "", "resolution_revision": ""}

    return change


def misplaced(agent: str, key: str) -> Callable[[ScriptedLoom], None]:
    """The reporter's personal request, stored under `agent` in the team namespace too."""

    def change(loom: ScriptedLoom) -> None:
        rows = loom.state["rows"]
        own = next(row for name, row in rows.items() if name.startswith(OWN + "|"))
        rows["|".join((TEAM, agent, key))] = {**own, "agent": agent}

    return change


async def test_the_report_problem_is_the_persons_turn(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, _ = await run(kf, tmp_path / "result.json")
    turn = CURATION["problem_turn"]
    # The text a person said is filed unchanged, and Loom holds it as the problem.
    assert code == 0 and [c["body"]["problem"] for c in server.ops(SUBMIT)] == [turn, turn]
    assert report(server)["problem"] == turn
    # A person says the definition is wrong; the turn names no fix.
    assert "The definition of an active account is wrong" in turn
    assert not re.search(r"\d", turn) and "active_accounts" not in turn
    # The example holds no report text of its own.
    assert not hasattr(kf, "PROBLEM")


async def test_run_1s_reflection_holds_the_agents_observation_not_the_persons_turn(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, _ = await run(kf, tmp_path / "result.json")
    closed = server.ops("run.complete")[0]
    said = {"what_failed": [CURATION["observation"]], "evidence": [kf.DEFINITION_KEY]}
    assert code == 0 and closed["body"]["reflection"] == said
    assert CURATION["observation"] != CURATION["problem_turn"]
    # The run closes a stage before the person speaks: no report call precedes it.
    first = next(c for c in server.calls if c["op"].startswith("knowledge.reports."))
    assert server.calls.index(closed) < server.calls.index(first)


@pytest.mark.parametrize("text", ["observation", "problem_turn"])
async def test_a_fixture_without_one_of_the_two_texts_ends_not_ready_before_any_call(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str
) -> None:
    fixture = tmp_path / "fixture"
    shutil.copytree(kf.FIXTURE, fixture)
    kept = {name: value for name, value in CURATION.items() if name != text}
    (fixture / "curation.json").write_text(json.dumps(kept))
    monkeypatch.setattr(kf, "FIXTURE", fixture)
    code, result = await run(kf, tmp_path / "result.json")
    assert (code, result["status"]) == (3, "not_ready")
    found = stage(result, "preflight")["misses"]
    assert found == [kf.miss("fixture", "curation.json", f"holds no text under {text}")]
    assert not [call for call in server.calls if call["op"] not in READS]


@pytest.mark.parametrize(
    "namespace,counted",
    [
        (OWN, {"team": {"before": 0, "after": 1}, "own": {"before": 1, "after": 1}}),
        (TEAM, {"team": {"before": 1, "after": 2}, "own": {"before": 0, "after": 0}}),
    ],
    ids=["in the reporter's namespace", "in the team namespace"],
)
async def test_a_report_filed_on_the_personal_request_fails_the_stage(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    namespace: str,
    counted: dict[str, dict[str, int]],
) -> None:
    # `memory.set` 2 writes the personal request: a report on it is filed with it.
    server.script[("memory.set", 2)] = reported(namespace, kf.PERSONAL_KEY)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    turn = {"no_report_before_the_problem_turn", "one_report_after_the_problem_turn"}
    assert failed_checks(result) == turn
    assert filed["personal_request"]["reports"] == counted
    # Each list is read whole, by an administrator of its namespace, before and after.
    lists = [(c["subject"], c["body"]) for c in server.ops("knowledge.reports.list")]
    assert [(who, body["namespace"]) for who, body in lists] == [
        (REVIEWER, TEAM),
        (REPORTER, OWN),
    ] * 2
    for _, body in lists:
        assert body["limit"] == 200 and not {"reporter", "target_key", "states"} & set(body)


async def test_a_second_report_after_the_problem_turn_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # Another principal files on the definition between the turn and the second list.
    server.script[(SUBMIT, 2)] = reported(TEAM, kf.DEFINITION_KEY, by=CURATOR)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert failed_checks(result) == {"one_report_after_the_problem_turn"}
    assert filed["personal_request"]["reports"]["team"] == {"before": 0, "after": 2}


async def test_a_memory_write_by_the_reader_in_the_team_namespace_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The reporter's write of the personal request also leaves a row in the team
    # namespace. A page holds one row, so the row is on the second page of the read:
    # the reflection's row is newer.
    server.audit_page = 1
    server.script[("memory.set", 2)] = reader_wrote(kf.PERSONAL_KEY)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert failed_checks(result) == {ONLY_ITS_REFLECTION} and filed["not_made"] == []
    wrote = filed["personal_request"]["reader_writes_in_the_team_namespace"]
    assert wrote == [kf.PERSONAL_KEY, "reflection:run_1"]
    # The detail counts the row of the other key and not the reflection's beside it.
    failed = next(check for check in result["checks"] if check["name"] == ONLY_ITS_REFLECTION)
    assert failed["detail"] == "1 row(s) of another key"
    # The key itself is not found there: the audit log alone shows the write.
    assert filed["personal_request"]["found_in_the_team_namespace"] is False


async def test_the_audit_read_is_paged_to_its_end(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # A store that writes a second row for each revision: the reflection has two rows,
    # and a page holds one.
    server.audit_page = 1
    server.script[("run.complete", 1)] = lambda loom: reader_wrote(
        json.loads(loom.state["audit"][-1]["subject"])["memory_key"], "memory.revision"
    )(loom)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 0 and filed["personal_request"]["reader_writes_in_the_team_namespace"] == [
        "reflection:run_1"
    ]
    reads = audit_reads(server, result)
    control = [body for body in reads if body["actor"] == PERSON]
    readers = [body for body in reads if body["actor"] == WRITER]
    # First the reviewer's rows, down to the definition's first write, then the
    # reporter's: each read sends its actors, and no other actor is asked for. The
    # reporter's rows are the two of the reflection and the two of its run, the
    # begin and the completion.
    assert reads == control + readers and len(control) > 1 and len(readers) == 4
    for pages in (control, readers):
        # Every page after the first names the place the page before ended at, and
        # carries the filters again.
        assert [body.get("cursor") for body in pages] == [None, *map(str, range(1, len(pages)))]
        assert len({(body["namespace"], body["since"], body["limit"]) for body in pages}) == 1
        assert all((body["namespace"], body["limit"]) == (TEAM, 500) for body in pages)
        assert not any("event_type" in body for body in pages)
    # The reporter's rows are read from the definition's first write on, which is a
    # row of the log, and not from the client's clock, which only bounds the read.
    first = next(row for row in server.state["audit"] if row["event_type"] == "memory.set")
    assert json.loads(first["subject"])["memory_key"] == kf.DEFINITION_KEY
    assert readers[0]["since"] == first["ts"] != control[0]["since"]
    assert kf.datetime.fromisoformat(control[0]["since"]) < kf.datetime.fromisoformat(first["ts"])


async def test_an_audit_read_past_its_page_bound_stops_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server.audit_page = 1
    monkeypatch.setattr(kf, "AUDIT_PAGES", 2)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert filed["detail"].startswith("audit.list: more than 2 pages of 500 rows")
    # The read stopped at the bound: no third page was asked for.
    assert len(server.ops("audit.list", REVIEWER)) - 1 == 2
    assert SETUP_WRITE_SHOWN not in checks(result)


async def test_an_audit_log_that_does_not_yet_show_the_definitions_write_is_waited_for(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    follow_stages(kf, server, monkeypatch)
    empty = httpx.Response(200, json={"rows": [], "next_cursor": None})
    server.script[("report", "audit.list", 1)] = empty
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and checks(result)[SETUP_WRITE_SHOWN] is True
    # The read that held no row of the write is made again, and only then the reporter's.
    assert [body["actor"] for body in audit_reads(server, result)] == [PERSON, PERSON, WRITER]


async def test_an_audit_log_that_never_shows_the_definitions_write_fails_and_the_next_check_is_not_made(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The log loses the row of the definition's first write, `memory.set` 1.
    server.script[("memory.set", 1)] = lambda loom: loom.state["audit"].clear()
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert failed_checks(result) == {SETUP_WRITE_SHOWN}
    reads = audit_reads(server, result)
    shown = next(check for check in result["checks"] if check["name"] == SETUP_WRITE_SHOWN)
    assert shown["detail"] == f"no row of the write since {reads[0]['since']}"
    # A log that does not show a write that happened proves nothing about one that
    # must not have: the reporter's rows are not read, and the check is named unmade.
    assert [body["actor"] for body in reads] == [PERSON] * kf.VISIBILITY_READS
    assert ONLY_ITS_REFLECTION not in checks(result)
    assert filed["not_made"] == [ONLY_ITS_REFLECTION]
    assert filed["personal_request"]["reader_writes_in_the_team_namespace"] == "not_read"
    # The stage goes on to the read of the key.
    assert checks(result)["personal_request_absent_from_the_team_namespace"] is True


async def test_a_readers_row_older_than_the_setup_write_is_outside_the_window(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # An earlier run under the same namespace name left a row of the reporter for the
    # personal key: `namespace.register` 2 is the reviewer's, just before the
    # definition's first write.
    server.script[("namespace.register", 2)] = reader_wrote(kf.PERSONAL_KEY)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 0 and filed["status"] == "passed"
    assert filed["personal_request"]["reader_writes_in_the_team_namespace"] == ["reflection:run_1"]
    # The row is inside the bound the client's clock sets and before the first write.
    control, readers = audit_reads(server, result)
    older, first = server.state["audit"][:2]
    assert json.loads(older["subject"]) == {"memory_key": kf.PERSONAL_KEY}
    assert control["since"] < older["ts"] < first["ts"] == readers["since"]


async def test_the_readers_reflection_row_is_required_as_the_control(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The log names the reporter's memory write under a spelling the read does not ask
    # for: no row is matched, which is no proof that the reporter wrote nothing.
    def respelled(loom: ScriptedLoom) -> None:
        loom.state["audit"][-1]["actor"] = f"service:{REPORTER}"

    server.script[("run.complete", 1)] = respelled
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert failed_checks(result) == {ONLY_ITS_REFLECTION}
    assert filed["personal_request"]["reader_writes_in_the_team_namespace"] == []
    failed = next(check for check in result["checks"] if check["name"] == ONLY_ITS_REFLECTION)
    assert failed["detail"] == "no row of the reflection"


@pytest.mark.parametrize("read", ["both reads", "the reporter's read"])
async def test_a_page_the_server_did_not_filter_by_actor_fails_its_check(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read: str
) -> None:
    # A build that does not know `actor` serves the page unfiltered and names the field.
    follow_stages(kf, server, monkeypatch)
    forget = "audit.list does not know actor"
    if read == "both reads":
        server.wrong.add(forget)
    else:
        # The second read of the stage is the reporter's, and lands on such a build.
        server.script[("report", "audit.list", 1)] = lambda loom: loom.wrong.add(forget)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    named = SETUP_WRITE_SHOWN if read == "both reads" else ONLY_ITS_REFLECTION
    assert failed_checks(result) == {named}
    failed = next(check for check in result["checks"] if check["name"] == named)
    assert "the server did not apply the actor filter" in failed["detail"]
    # An unfiltered page is never read as proof: the first is not repeated, and the
    # reporter's check is made only on a filtered read.
    assert len(audit_reads(server, result)) == (1 if read == "both reads" else 2)
    assert filed["not_made"] == ([ONLY_ITS_REFLECTION] if read == "both reads" else [])


@pytest.mark.parametrize("agent", ["kf-reporter", "-"])
async def test_the_personal_key_found_in_the_team_namespace_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, agent: str
) -> None:
    # After run 1 is graded the team namespace holds the key, with no audit row for it.
    server.script[("run.grade", 1)] = misplaced(agent, kf.PERSONAL_KEY)
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert code == 1 and filed["status"] == "failed"
    assert failed_checks(result) == {"personal_request_absent_from_the_team_namespace"}
    personal = filed["personal_request"]
    assert personal["found_in_the_team_namespace"] is True
    assert personal["reader_writes_in_the_team_namespace"] == ["reflection:run_1"]


async def test_the_result_prints_the_reported_and_the_served_revision_each_with_its_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    names = {"kind": "memory", "namespace": TEAM, "key": kf.DEFINITION_KEY}
    row = DEFINITION(server)
    first = server.state["history"]["|".join((TEAM, "-", kf.DEFINITION_KEY))][0]
    assert code == 0 and "revision" not in filed
    # The reported revision is the source row's, as `memory.get` served it before the
    # report: the version and the hash the report was filed with.
    reported = {"version": first["version_text"], "sha256": first["content_sha256"]}
    assert filed["reported"] == {**names, **reported, "read": "memory.get before the report"}
    sent = server.ops(SUBMIT)[0]["body"]
    assert (sent["target_version"], sent["target_sha256"]) == tuple(reported.values())
    # The served revision is the one run 1's receipt holds: the shared copy, at a
    # version of its own, read in this stage. It holds no hash.
    served = {**names, "version": str(server.copies[0]), "read": kf.SERVED_READ}
    assert filed["served"] == served == stage(result, "run_1")["revision"]
    assert filed["served"]["version"] != filed["reported"]["version"]
    read = next(c for c in server.ops("run.reliance") if c["request_id"] in filed["request_ids"])
    assert read["body"]["run_id"] == result["runs"]["run_1"]["run_id"]
    # Nothing else is printed for the key, and never the row's latest revision, which
    # the published correction holds by the end of the run.
    assert str(row["version"]) not in json.dumps(filed)
    printed = {name for name, value in filed.items() if kf.DEFINITION_KEY in json.dumps(value)}
    assert printed == {"reported", "served", "handoff"}


async def test_not_recorded_is_printed_when_the_run_holds_no_receipt(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The run's stage found no receipt: the report stage reads once and prints the
    # same, and fills nothing in from another read.
    async def unrecorded(self: Any, name: str, run_id: str, **_: Any) -> str:
        return "not_recorded"

    monkeypatch.setattr(kf.Factory, "recorded", unrecorded)
    server.wrong.add("a search writes no receipt")
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    assert filed["served"] == "not_recorded"
    assert len(server.ops("run.reliance")) == 1
    assert filed["reported"]["version"] and filed["status"] == "passed"
    # No stage before `evidence` fails. A run with no receipt is listed under no
    # revision, so the read by revision fails each check that needs one.
    assert code == 1 and failed_checks(result) == {LISTED[0], LISTED[2], LISTED[3]}
    assert {detail_of(result, name) for name in failed_checks(result)} == {"no_revision"}


async def test_a_receipt_that_no_longer_lists_the_recorded_version_is_printed_as_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Run 1's stage recorded a version; from the report stage on the answer lists none.
    follow_stages(kf, server, monkeypatch)
    late = lambda loom: setattr(loom, "receipts_late", kf.VISIBILITY_READS)  # noqa: E731
    server.script[("report", "knowledge.reports.list", 1)] = late
    code, result = await run(kf, tmp_path / "result.json")
    filed = stage(result, "report")
    # The read is repeated within the wait, and no check is made on what it prints.
    assert code == 0 and filed["served"] == "not_recorded"
    reads = [c for c in server.ops("run.reliance") if c["request_id"] in filed["request_ids"]]
    assert len(reads) == kf.VISIBILITY_READS


# ---- the reporter's namespace ------------------------------------------------------------


async def test_the_reporters_registration_is_the_first_request_that_names_its_namespace(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    named = [c for c in server.calls if c["body"].get("namespace") == OWN]
    assert (named[0]["op"], named[0]["subject"]) == ("namespace.register", REPORTER)
    # It precedes every write, the reviewer's registration included.
    writes = [c for c in server.calls if c["op"] not in READS]
    assert writes[0] is named[0] and writes[1]["body"]["namespace"] == TEAM
    assert server.state["grants"][OWN] == {REPORTER: "admin"}
    passed = checks(result)
    assert passed["reporter_holds_the_only_grant_on_its_namespace"] is True
    assert passed["curator_reporter_namespace_refused"] is True


async def test_a_reporter_namespace_that_holds_a_row_ends_not_ready_before_any_write(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # A row under the name that no preflight read shows: another subject's grant.
    server.state["grants"][OWN] = {"someone-else": "viewer"}
    path = tmp_path / "result.json"
    code, result = await run(kf, path)
    assert (code, result["status"]) == (3, "not_ready")
    assert stage(result, "preflight")["status"] == "passed"
    setup = stage(result, "setup")
    assert setup["status"] == "not_ready" and "choose a new suffix" in setup["detail"]
    assert setup["request_id"] == server.ops("namespace.register")[0]["request_id"]
    assert [c["op"] for c in server.calls if c["op"] not in READS] == ["namespace.register"]
    assert not server.state["namespaces"] and not server.state["rows"]

    # Nothing was written, so the cleanup sends nothing and the file may be replaced.
    sent = len(server.calls)
    assert await cleanup(kf, path) == 0 and len(server.calls) == sent
    del server.state["grants"][OWN]
    server.calls.clear()
    assert (await run(kf, path))[0] == 0


# ---- writes once, reads that wait ---------------------------------------------------------


async def test_writes_are_sent_once(kf: ModuleType, server: ScriptedLoom, tmp_path: Path) -> None:
    assert kf.OPTIONS["retry"] == {"max_attempts": 1}
    await run(kf, tmp_path / "result.json")
    once = {
        "namespace.register": 2,
        # The source document and its edit.
        "knowledge.upsert": 2,
        "procedure.add": 1,
        "run.begin": 2,
        "run.complete": 2,
        "run.grade": 2,
        # The report and its repeat, which files nothing.
        SUBMIT: 2,
        # The take, the resolution refused before the correction, and the resolution.
        UPDATE: 3,
        # The first definition's promotion: the accept makes the correction's.
        PROMOTE: 1,
        # The pass, its repeat by the host that stopped, and the two next attempts.
        OPEN: 4,
        # One stage per attempt.
        CHECKPOINT: 3,
        # The first plan, the other plan that is refused, and each next attempt's.
        CLOSE: 4,
        CANCEL: 1,
        # The two writers' refused accepts, then the reviewer's: of the rejected plan,
        # with the first plan's hash, of the plan the source edit made stale, of the
        # plan it read, and of that plan a second time.
        APPLY: 7,
    }
    assert {op: len(server.ops(op)) for op in once} == once
    edit = [c["body"] for c in server.ops("knowledge.upsert")]
    assert edit[0]["source_uri"] == edit[1]["source_uri"] and edit[0]["title"] == edit[1]["title"]
    assert edit[1]["content"] == f"{edit[0]['content']}\n{CURATION['source_addition']}\n"
    accepts = [c["body"] for c in server.ops(APPLY, REVIEWER)]
    named = [(body["correction_id"], body["approved_sha256"]) for body in accepts]
    # The second accept is the one deliberate repeat: the same request as the fourth.
    # Every other accept names a correction or a hash that no other does.
    assert len(accepts) == 5 and len(set(named)) == 4 and named[3] == named[4]
    assert accepts[3] == accepts[4]
    # The repeat of the open is the same request: the correction's id base makes it the
    # same correction. Every other correction write differs from the ones before it.
    opens = [c["body"] for c in server.ops(OPEN)]
    assert opens[0] == opens[1] == opens[2] == opens[3]
    plans = [json.dumps(c["body"]["plan"], sort_keys=True) for c in server.ops(CLOSE)]
    # The last plan differs from the one before it by the revision it cites.
    assert plans[0] != plans[1] == plans[2] != plans[3]
    closes = [c["body"]["correction_id"] for c in server.ops(CLOSE)]
    assert closes[0] == closes[1] and len(set(closes)) == 3
    assert len({c["body"]["run_id"] for c in server.ops("run.complete")}) == 2
    # One decision per proposal and decider: the curator's refused rejection and the
    # reviewer's rejection of the personal request, the acceptance of the team note, and
    # the reviewer's refused acceptance and rejection of its own note.
    decisions = [(c["subject"], c["body"]["decision"]) for c in server.ops(DECIDE)]
    assert decisions == [
        (CURATOR, "reject"),
        (REVIEWER, "reject"),
        (REVIEWER, "accept"),
        (REVIEWER, "accept"),
        (REVIEWER, "reject"),
    ]
    assert [c["body"]["memory_keys"] for c in server.ops(DECIDE)[3:]] == [
        [kf.REVIEWER_NOTE_KEY],
        [kf.REVIEWER_NOTE_KEY],
    ]


async def test_a_refused_write_is_not_sent_again(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    server.script[("run.complete", 1)] = coded(503, "OVERLOADED")
    code, result = await run(kf, tmp_path / "result.json")
    assert (
        code == 1 and stage(result, "run_1")["detail"] == "run.complete as reporter: 503 OVERLOADED"
    )
    assert len(server.ops("run.complete")) == 1 and not server.ops("run.grade")


# ---- a call the rate limiter refused ------------------------------------------------------


@pytest.mark.parametrize(
    "op,call,sent",
    [
        ("knowledge.upsert", 2, 2),
        (CHECKPOINT, 2, 3),
        ("knowledge.reports.get", 1, 2),
        ("memory.search", 3, 8),
    ],
    ids=["the source edit", "a checkpoint", "a read by id", "a search"],
)
async def test_a_call_a_rate_limit_refused_is_sent_again_after_the_wait_it_names(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    op: str,
    call: int,
    sent: int,
) -> None:
    # Fails for a client that reports the refusal at once: the stage of the call ends
    # `429 RATE_LIMITED` and the run fails.
    server.script[(op, call)] = rate_limited(2)
    waits = recorded_waits(monkeypatch)
    code, result = await run(kf, tmp_path / "result.json")
    expected = json.loads((kf.FIXTURE / "expected.json").read_text())
    # The wait changed no stage, check or count the result holds.
    assert code == 0 and comparable(result) == expected["result"]
    assert waits == [2.0]
    # The refused call ran nothing and the same call followed it, under its request id.
    refused, again = server.ops(op)[call - 1 : call + 1]
    assert (again["body"], again["request_id"]) == (refused["body"], refused["request_id"])
    assert len(server.ops(op)) == sent + 1


async def test_a_rate_limit_that_outlasts_the_waits_fails_the_stage_with_the_refusal(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails for a client that waits without a bound: the edit is sent until the script
    # ends, and the run passes.
    for call in range(2, 60):
        server.script[("knowledge.upsert", call)] = rate_limited()
    waits = recorded_waits(monkeypatch)
    code, result = await run(kf, tmp_path / "result.json")
    entry = stage(result, "review")
    assert code == 1 and entry["status"] == "failed"
    assert entry["detail"] == "knowledge.upsert as reviewer: 429 RATE_LIMITED"
    # One second a wait, as each refusal names, up to the SDK's bound for one call,
    # which the guide states.
    assert waits == [1.0] * int(Transport.DEFAULT_RATELIMIT_MAX_WAIT_S)
    assert f"up to {len(waits)} seconds of waits a call" in GUIDE.read_text()
    assert len(server.ops("knowledge.upsert")) == 1 + len(waits) + 1
    # No edit was stored: the document holds the revision the setup wrote.
    (document,) = server.state["documents"].values()
    assert CURATION["source_addition"] not in document["content"]


@pytest.mark.parametrize(
    "answer,text",
    [
        (lambda: coded(500, "INTERNAL_ERROR"), "500 INTERNAL_ERROR"),
        (
            lambda: httpx.Response(
                503,
                json=refusal("OVERLOADED", retry_after_s=1, retryable=True),
                headers={"Retry-After": "1"},
            ),
            "503 OVERLOADED",
        ),
    ],
    ids=["a 500", "a 503 that names a wait"],
)
@pytest.mark.parametrize(
    "op,call,stopped",
    [("knowledge.upsert", 2, "review"), ("knowledge.reports.get", 1, "report")],
    ids=["a write", "a read"],
)
async def test_a_call_that_reached_its_handler_is_not_sent_again(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    op: str,
    call: int,
    stopped: str,
    answer: Callable[[], httpx.Response],
    text: str,
) -> None:
    # Fails for a client that sends again whatever names a wait: a write the server may
    # have stored is sent twice.
    server.script[(op, call)] = answer()
    waits = recorded_waits(monkeypatch)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, stopped)["detail"] == f"{op} as reviewer: {text}"
    assert len(server.ops(op)) == call and waits == []


@pytest.mark.parametrize(
    "op,call,stopped,what",
    [
        ("memory.set", 1, "setup", "memory.set as reviewer"),
        ("run.complete", 1, "run_1", "run.complete as reporter"),
    ],
    ids=["the first definition", "the close of run 1"],
)
async def test_a_write_answered_by_a_page_is_not_accepted_and_not_sent_again(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    op: str,
    call: int,
    stopped: str,
    what: str,
) -> None:
    # The server wrote, and a 200 that is not its answer came back.
    server.script[(op, call)] = garbled
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, stopped)["status"] == "failed"
    assert stage(result, stopped)["detail"] == f"{what}: INVALID_RESPONSE"
    assert len(server.ops(op)) == call and not server.ops("run.grade")
    later = kf.STAGES[kf.STAGES.index(stopped) + 1 :]
    assert {stage(result, name)["status"] for name in later} <= {"not_run"}


async def test_the_grade_is_sent_once_after_the_run_closed(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The reviewer's first two reads of run 1 still show it active.
    server.script[("run.complete", 1)] = lambda loom: loom.lag(REVIEWER, "run.get", 2)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    run_1 = result["runs"]["run_1"]["run_id"]
    order = [c["op"] for c in server.calls if c["body"].get("run_id") == run_1]
    # The reliance read follows the grade, the report and its repeat name the graded
    # run, the report stage reads the run's receipt, and the evidence stage reads the
    # run last.
    closed = ["run.complete", "run.get", "run.get", "run.get", "run.grade"]
    assert order == [*closed, "run.reliance", SUBMIT, SUBMIT, "run.reliance", "run.get"]
    assert len(server.ops("run.grade")) == 2 and checks(result)["run_1_graded_once"] is True
    graded = server.ops("run.grade")[0]["body"]
    assert (graded["grade"], graded["source"]) == ("fail", "fixture-grader")


async def test_a_positive_read_is_repeated_until_it_shows_the_write(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # After the accept the reporter's replica lags for two searches.
    server.script[(APPLY, 6)] = lambda loom: loom.lag(REPORTER, "memory.search", 2)
    code, result = await run(kf, tmp_path / "result.json")
    served = stage(result, "run_2")["served"]
    assert code == 0 and served["governed"] and served["text_equals_approved"]
    run_2 = result["runs"]["run_2"]["run_id"]
    assert len([c for c in server.ops("memory.search") if c["run"] == run_2]) == 3


# Each read that a check needs to show an earlier write: the write, the call after which
# a replica without that write answers, who reads, and the op. The calls are counted per
# op. `namespace.register` 1 is the reporter's and 2 the reviewer's. `memory.set` 1 is
# revision 1 and 2 the personal request. `memory.promote` 1 is the first publication.
# `knowledge.upsert` 2 is the edit of the source document.
# `knowledge.corrections.apply` 6 is the reviewer's accept of the plan it read.
# `memory.proposal_decide` 2 rejects and 3 accepts. `run.complete` 1 closes run 1 and
# `run.grade` 2 grades run 2. The reads of a correction and the two
# `knowledge.reports.get` reads have no row: Loom reads both records with sequential
# consistency, so a read shows the last acknowledged change without a wait.
REGISTER, SET = "namespace.register", "memory.set"
PROMOTE, DECIDE = "memory.promote", "memory.proposal_decide"
SUBMIT, UPDATE = "knowledge.reports.submit", "knowledge.reports.update"
LAGS: list[tuple[str, tuple[str, int], tuple[str, int], str, str]] = [
    ("own namespace", (REGISTER, 1), (REGISTER, 1), REPORTER, "namespace.get"),
    ("own grant", (REGISTER, 1), (REGISTER, 1), REPORTER, "grants.list"),
    ("team namespace", (REGISTER, 2), (REGISTER, 2), REVIEWER, "namespace.get"),
    ("revision 1", (SET, 1), (SET, 1), REVIEWER, "memory.get"),
    ("first verdict", (PROMOTE, 1), (PROMOTE, 1), REVIEWER, "memory.definitions.list"),
    ("first copy", (PROMOTE, 1), (PROMOTE, 1), REVIEWER, "memory.search"),
    ("personal request", (SET, 2), (SET, 2), REPORTER, "memory.get"),
    ("revision 1 before the report", (SET, 1), ("run.grade", 1), REPORTER, "memory.get"),
    ("rejection", (DECIDE, 2), (DECIDE, 2), REVIEWER, "memory.get"),
    ("edited source", ("knowledge.upsert", 2), ("knowledge.upsert", 2), CURATOR, "knowledge.get"),
    ("first promotion after review", (PROMOTE, 1), (DECIDE, 3), REVIEWER, "memory.lineage"),
    ("published row", (APPLY, 6), (APPLY, 6), REVIEWER, "memory.get"),
    ("source of the published row", (APPLY, 6), (APPLY, 6), REVIEWER, "memory.provenance"),
    ("second lineage", (APPLY, 6), (APPLY, 6), REVIEWER, "memory.lineage"),
    ("history of the published row", (APPLY, 6), (APPLY, 6), REVIEWER, "memory.history"),
    ("resolution in the audit log", (UPDATE, 3), (UPDATE, 3), REVIEWER, "audit.list"),
    ("second copy", (APPLY, 6), (APPLY, 6), REVIEWER, "memory.search"),
    ("reflection", ("run.complete", 1), ("run.grade", 2), REPORTER, "memory.get"),
    ("source of the correction", (APPLY, 6), ("run.grade", 2), REPORTER, "memory.provenance"),
]


@pytest.mark.parametrize(
    "written,since,subject,read", [row[1:] for row in LAGS], ids=[row[0] for row in LAGS]
)
async def test_a_read_that_must_show_a_write_is_repeated_until_it_does(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    written: tuple[str, int],
    since: tuple[str, int],
    subject: str,
    read: str,
) -> None:
    held: dict[str, Any] = {}

    def keep(loom: ScriptedLoom) -> None:
        held["before"] = loom.before

    def lag(loom: ScriptedLoom) -> None:
        if since == written:
            keep(loom)
        loom.lagging[(subject, read)] = [held["before"], 2]

    server.script[written] = keep
    server.script[since] = lag
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and all(checks(result).values()), checks(result)
    # Both answers without the write were served.
    assert server.lagging[(subject, read)][1] == 0


async def test_a_read_that_never_shows_the_write_is_not_visible_in_time(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    lagging = kf.VISIBILITY_READS + 1
    server.script[(APPLY, 6)] = lambda loom: loom.lag(REPORTER, "memory.search", lagging)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "run_2")["status"] == "failed"
    failed = {c["name"]: c["detail"] for c in result["checks"] if not c["passed"]}
    # Every search served the reported definition as governed, from the copy of the
    # first promotion: the report lists that copy's version and holds no rate.
    assert failed == {
        "run_2_served_text_equals_approved": "another text",
        "run_2_grade_is_pass": "fail",
        "run_2_served_the_published_copy": "another version",
    }
    run_2 = result["runs"]["run_2"]
    searched = [c for c in server.ops("memory.search") if c["run"] == run_2["run_id"]]
    assert len(searched) == kf.VISIBILITY_READS and run_2["report"]["active_rate"] is None
    assert "a call did not show the expected write" in capsys.readouterr().err


async def test_negative_checks_confirm_visibility_first(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The reporter's replica shows the personal request's proposal only on its third
    # keyed read: the third `memory.set` writes it.
    server.script[(SET, 3)] = lambda loom: loom.lag(REPORTER, "memory.get", 2)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and checks(result)["proposal_not_served"] is True
    review = [c for c in server.calls if c["request_id"] in stage(result, "review")["request_ids"]]
    reads = [
        (c["op"], c["body"].get("memory_key", ""))
        for c in review
        if c["subject"] == REPORTER and c["op"] in ("memory.get", "memory.search")
    ]
    search, personal = ("memory.search", ""), ("memory.get", kf.PERSONAL_KEY)
    # While the plan awaits review: the search and the keyed read of the definition.
    assert reads[:2] == [search, ("memory.get", kf.DEFINITION_KEY)]
    # Each proposal is read by key before the search that must not return it.
    assert reads[2:8] == [
        personal,
        personal,
        personal,
        search,
        ("memory.get", kf.NOTE_KEY),
        search,
    ]
    # No row is in a review window: the run observes nothing.
    assert result["observations"] == {}


async def test_a_proposal_the_reporter_never_reads_stops_the_review(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The third `memory.set` writes the personal request as a team proposal.
    lagging = kf.VISIBILITY_READS + 1
    server.script[(SET, 3)] = lambda loom: loom.lag(REPORTER, "memory.get", lagging)
    code, result = await run(kf, tmp_path / "result.json")
    review = stage(result, "review")
    assert code == 1 and review["status"] == "failed"
    assert review["detail"] == "not_visible_in_time: the proposal as the reporter reads it"
    # No search is judged before the read shows the proposal it must not return.
    assert "proposal_not_served" not in checks(result)


# How a write that is never resent ends without an answer the client can use, whether
# the server acted, and what the example then says of the call.
UNANSWERED: list[tuple[str, Callable[[], Any], bool, str]] = [
    ("lost after it published", lambda: lost, True, ""),
    ("never arrived", lambda: httpx.ReadError("the connection closed"), False, "NETWORK"),
    ("a page after it published", lambda: garbled, True, ""),
    ("a page and nothing published", page, False, "INVALID_RESPONSE"),
    ("a 503", lambda: coded(503, "BACKEND_UNAVAILABLE"), False, "503 BACKEND_UNAVAILABLE"),
]


@pytest.mark.parametrize(
    "ending,landed,said", [row[1:] for row in UNANSWERED], ids=[row[0] for row in UNANSWERED]
)
async def test_a_promote_without_a_usable_answer_is_settled_by_reads_and_never_resent(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    ending: Callable[[], Any],
    landed: bool,
    said: str,
) -> None:
    # The one promotion the example sends is the first definition's, in `setup`.
    held: dict[str, str] = {}
    end = ending()

    def published(loom: ScriptedLoom) -> Any:
        held["event"] = shared(loom)["promotion_event"]
        return end(loom)

    server.script[("memory.promote", 1)] = published if callable(end) else end
    code, result = await run(kf, tmp_path / "result.json")
    assert len(server.ops("memory.promote")) == 1
    setup = stage(result, "setup")
    if landed:
        assert code == 0 and setup["status"] == "passed"
        assert result["ids"]["promotion_events"][0] == held["event"]
        assert checks(result)["definition_revision_1_published"] is True
        assert "memory.promote got no usable answer; the reads show it" in capsys.readouterr().err
    else:
        assert code == 1 and setup["status"] == "failed"
        assert setup["detail"] == f"memory.promote got no usable answer: {said}"
        assert stage(result, "run_1")["status"] == "not_run"


async def test_a_lost_promote_response_is_recovered_when_the_lineage_lags(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    def lost_to_a_lagging_reader(loom: ScriptedLoom) -> None:
        # The lineage alone names this promotion: the row held the approved hash before.
        loom.lag(REVIEWER, "memory.lineage", 2)
        lost(loom)

    server.script[("memory.promote", 1)] = lost_to_a_lagging_reader
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and all(checks(result).values()), checks(result)
    assert len(server.ops("memory.promote")) == 1
    events = result["ids"]["promotion_events"]
    assert all(events) and len(set(events)) == 2
    assert events[-1] == server.state["shared"][f"{TEAM}|{kf.DEFINITION_KEY}"]["promotion_event"]


@pytest.mark.parametrize(
    "ending,landed,said", [row[1:] for row in UNANSWERED], ids=[row[0] for row in UNANSWERED]
)
async def test_an_accept_without_a_usable_answer_is_settled_by_reads_and_never_resent(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    ending: Callable[[], Any],
    landed: bool,
    said: str,
) -> None:
    # The sixth accept is the reviewer's, of the plan it read. One that published is
    # followed by the second accept, and one that did not by none.
    server.script[(APPLY, 6)] = ending()
    code, result = await run(kf, tmp_path / "result.json")
    assert len(server.ops(APPLY, REVIEWER)) == (5 if landed else 4)
    assert server.ops(APPLY)[-1]["subject"] == REVIEWER
    publication = stage(result, "publication")
    if landed:
        assert code == 0 and publication["status"] == "passed"
        event = server.state["shared"][f"{TEAM}|{kf.DEFINITION_KEY}"]["promotion_event"]
        assert result["ids"]["promotion_events"][-1] == event
        # The outcome is the one the correction holds.
        passed = checks(result)
        assert passed["plan_applied_and_the_definition_promoted"] is True
        assert passed["accept_audited_to_the_reviewer"] is True
        assert passed["audit_log_holds_one_publication"] is True
        assert publication["correction"]["plan_state"] == "applied"
        assert f"{APPLY} got no usable answer; the reads show it" in capsys.readouterr().err
    else:
        assert code == 1 and publication["status"] == "failed"
        states = "the plan reads awaiting_review, the row holds another text"
        assert publication["detail"] == f"{APPLY} got no usable answer: {said}; {states}"
        assert stage(result, "run_2")["status"] == "not_run"


async def test_a_lost_accept_response_is_recovered_when_the_lineage_lags(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    def lost_to_a_lagging_reader(loom: ScriptedLoom) -> None:
        loom.lag(REVIEWER, "memory.lineage", 2)
        lost(loom)

    server.script[(APPLY, 6)] = lost_to_a_lagging_reader
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and all(checks(result).values()), checks(result)
    assert len(server.ops(APPLY, REVIEWER)) == 5
    events = result["ids"]["promotion_events"]
    assert all(events) and len(set(events)) == 2
    assert events[-1] == server.state["shared"][f"{TEAM}|{kf.DEFINITION_KEY}"]["promotion_event"]
    # Both lagging answers were served before the lineage named the accept's promotion.
    assert server.lagging[(REVIEWER, "memory.lineage")][1] == 0


async def test_a_lost_accept_that_published_nothing_ends_failed_with_the_states_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server.script[(APPLY, 6)] = httpx.ReadError("the connection closed")
    code, result = await run(kf, tmp_path / "result.json")
    publication = stage(result, "publication")
    assert code == 1 and publication["status"] == "failed"
    assert publication["detail"] == (
        f"{APPLY} got no usable answer: NETWORK; "
        "the plan reads awaiting_review, the row holds another text"
    )
    assert publication["request_id"] == server.ops(APPLY, REVIEWER)[3]["request_id"]
    # The correction and the row were read for the whole wait, and no accept was resent.
    sent = [c for c in server.calls if c["request_id"] in publication["request_ids"]]
    after = sent[[c["op"] for c in sent].index(APPLY) + 1 :]
    assert [c["op"] for c in after] == [GET, "memory.get"] * kf.VISIBILITY_READS
    assert len(server.ops(APPLY, REVIEWER)) == 4
    # The definition is the reported one, and nothing names the plan as published.
    row = DEFINITION(server)
    assert row["content_sha256"] == stage(result, "setup")["revision"]["sha256"]
    assert "plan_applied_and_the_definition_promoted" not in checks(result)
    assert "a call did not show the expected write" in capsys.readouterr().err


# ---- the correction: a recorded pass, its plan and the accept -------------------------------


def definition_writes(loom: ScriptedLoom, key: str) -> list[tuple[str, str]]:
    """Each direct write, promotion or proposal decision that names the definition."""
    named = []
    for call in loom.calls:
        body = call["body"]
        if call["op"] in (SET, PROMOTE) and body.get("memory_key") == key:
            named.append((call["op"], call["subject"]))
        if call["op"] == DECIDE and key in body.get("memory_keys", []):
            named.append((call["op"], call["subject"]))
    return named


async def test_the_investigation_records_a_pass_and_writes_no_memory_row(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    held: dict[str, Any] = {}

    def at_the_accept(loom: ScriptedLoom) -> None:
        # What was sent for the definition's key before the accept answered.
        held["writes"] = definition_writes(loom, kf.DEFINITION_KEY)

    def at_the_close(loom: ScriptedLoom) -> None:
        held["row"] = dict(DEFINITION(loom))

    server.script[(CLOSE, 1)] = at_the_close
    server.script[(APPLY, 6)] = at_the_accept
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    # Only `setup` writes and promotes the definition: its first revision. The curator
    # sends neither for it, and the accept publishes the correction.
    first = [(SET, REVIEWER), (PROMOTE, REVIEWER)]
    assert held["writes"] == first == definition_writes(server, kf.DEFINITION_KEY)
    setup = stage(result, "setup")["revision"]
    assert held["row"]["content_sha256"] == setup["sha256"]
    assert held["row"]["actor"] == f"human:{REVIEWER}"
    # The pass is a record: opened on the row and the document, with one stage and a
    # plan of one item that cites the document at the revision the curator read.
    opened = server.ops(OPEN, CURATOR)[0]["body"]
    assert opened["inputs"] == [f"memory:{held['row']['memory_id']}", f"document:{kf.SOURCE_URI}"]
    # No limits, and no run: unset, the SDK sends "-", which names none.
    assert "limits" not in opened and opened.get("run_id", "-") == "-"
    recorded = server.ops(CHECKPOINT, CURATOR)[0]["body"]
    assert (recorded["stage"], recorded["outcome"]) == ("inspect", "completed")
    assert recorded["inspected"] == [opened["inputs"][0], f"document:{kf.SOURCE_URI}@1"]
    assert "cost" not in recorded
    closed = server.ops(CLOSE, CURATOR)[0]["body"]
    [item] = closed["plan"]
    assert (closed["result"], item["item"], item["action"]) == (
        "awaiting_review",
        "definition",
        "revise",
    )
    assert item["target"] == {
        "memory_id": held["row"]["memory_id"],
        "version": setup["version"],
        "content_sha256": setup["sha256"],
    }
    assert item["value"] == CURATION["candidate"]
    ref = {"kind": "document", "key": kf.SOURCE_URI, "version": 1}
    assert item["citations"] == [{"ref": ref, "quote": CURATION["supporting_sentence"]}]
    # The two reasons are sentences with no column name and no figure.
    cancelled = server.ops(CANCEL, CURATOR)[0]["body"]
    for reason in (closed["reason"], cancelled["reason"]):
        assert reason.endswith(".") and reason.count(".") == 1
        assert not re.search(r"\d|active_accounts|active_users", reason)
    entry = stage(result, "investigation")
    assert entry["revision"] == {**setup, "read": "memory.get before the correction was opened"}
    stored = next(iter(server.state["corrections"].values()))
    assert entry["correction"] == {
        "correction_id": stored["correction_id"],
        "plan_sha256": stored["plan_sha256"],
        "plan_state": "awaiting_review",
    }
    assert result["ids"]["correction_ids"] == list(server.state["corrections"])
    exercised = {"kind": "criterion", "exercised": True, "gates_qualified": True}
    assert result["coverage"]["curation_pass"] == exercised


def reopened_as(resumed: bool = True, **changed: str) -> Callable[[ScriptedLoom], httpx.Response]:
    """Scripted for the repeat of the open: answer the stored correction with `changed`."""

    def answer(loom: ScriptedLoom) -> httpx.Response:
        held = next(iter(loom.state["corrections"].values()))
        names = ("correction_id", "plan_sha256", "plan_state")
        correction = {**{name: held[name] for name in names}, **changed}
        return httpx.Response(200, json={"correction": correction, "resumed": resumed})

    return answer


REOPENED: list[tuple[str, Change]] = [
    (
        "a second correction id",
        lambda s: s.wrong.add("an open of the same inputs is a new correction"),
    ),
    ("another hash", lambda s: s.script.update({(OPEN, 2): reopened_as(plan_sha256="0" * 64)})),
    ("not resumed", lambda s: s.script.update({(OPEN, 2): reopened_as(resumed=False)})),
]


@pytest.mark.parametrize("arrange", [row[1] for row in REOPENED], ids=[row[0] for row in REOPENED])
async def test_a_reopened_pass_is_the_same_correction_and_plan(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, arrange: Change
) -> None:
    arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "investigation")["status"] == "failed"
    assert checks(result)["reopened_pass_is_the_same_correction_and_plan"] is False
    # The list is read with sequential consistency, so one read is the answer.
    assert len(server.ops(LIST)) == 1
    assert stage(result, "review")["status"] == "not_run"


async def test_the_curators_host_stops_and_a_new_client_opens_the_same_pass(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    built: list[Any] = []
    client = kf.Factory.client

    def counted(self: Any, role: str) -> Any:
        built.append((role, made := client(self, role)))
        return made

    monkeypatch.setattr(kf.Factory, "client", counted)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    # The curator's second client is built after the first close and before the repeat.
    curators = [made for role, made in built if role == "curator"]
    assert len(curators) == 2 and curators[0] is not curators[1]
    first, again = server.ops(OPEN, CURATOR)[:2]
    assert first["body"] == again["body"] and first["request_id"] != again["request_id"]
    closed = server.ops(CLOSE, CURATOR)[0]
    assert server.calls.index(closed) < server.calls.index(again)
    passed = checks(result)
    assert passed["reopened_pass_is_the_same_correction_and_plan"] is True
    assert passed["curator_lists_one_correction"] is True
    assert [c["subject"] for c in server.ops(LIST)] == [CURATOR]
    # A close with another plan is refused, and the plan read after it is the first.
    refused = next(
        c for c in result["checks"] if c["name"] == "second_close_refused_and_the_plan_unchanged"
    )
    assert (refused["passed"], refused["detail"]) == (True, "409 PRECONDITION_FAILED")
    exercised = {"kind": "criterion", "exercised": True, "gates_qualified": True}
    assert result["coverage"]["interrupted_pass_retry"] == exercised


async def test_the_reader_is_served_the_reported_revision_while_the_plan_awaits_review(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    held: dict[str, Any] = {}

    def served(loom: ScriptedLoom) -> None:
        held["plan_state"] = next(iter(loom.state["corrections"].values()))["plan_state"]

    # The third search: the reviewer's of the first copy, run 1's, then the review's.
    server.script[("memory.search", 3)] = served
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0 and held["plan_state"] == "awaiting_review"
    passed = checks(result)
    assert passed["reported_revision_served_while_the_plan_awaits_review"] is True
    assert passed["definitions_list_unchanged_while_the_plan_awaits_review"] is True
    search = server.ops("memory.search", REPORTER)[1]
    assert search["request_id"] in stage(result, "review")["request_ids"]
    assert search["body"]["query"] == kf.QUESTION and search["run"] == ""
    # It follows the plan's close and precedes its rejection.
    assert server.calls.index(server.ops(CLOSE)[1]) < server.calls.index(search)
    assert server.calls.index(search) < server.calls.index(server.ops(CANCEL)[0])
    # Nothing is in a review window, so the run observes nothing.
    assert result["observations"] == {}


async def test_a_review_search_that_did_not_wait_for_its_term_leg_is_sent_again(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Fails when the review judges the first answer: a search that did not wait for its
    # term leg serves no governed hit, so the check fails and the run exits 1.
    _, plain = await run(kf, tmp_path / "plain.json")
    late = scripted_server(monkeypatch)
    # From the plan's close on, two searches answer without their term leg.
    after(CLOSE, 2, lambda loom: setattr(loom, "legs_late", 2))(late)
    code, result = await run(kf, tmp_path / "result.json")
    failed = [name for name, passed in checks(result).items() if not passed]
    assert (code, failed, late.legs_late) == (0, [], 0)
    # The reporter's second search is the review's. It and the next one answered
    # `timed_out`, and the check judged the one after them.
    searches = late.ops("memory.search", REPORTER)
    assert len(searches) == len(server.ops("memory.search", REPORTER)) + 2
    ids = {check["name"]: check["request_id"] for check in result["checks"]}
    name = "reported_revision_served_while_the_plan_awaits_review"
    assert ids[name] == searches[3]["request_id"]
    assert all(found["run"] == "" for found in searches[1:4])
    # The result document is the one of a run with no late leg.
    assert comparable(result) == comparable(plain)


@pytest.mark.parametrize("role,call", [("curator", 1), ("reporter", 2)])
async def test_an_accept_by_a_writer_that_is_admitted_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, role: str, call: int
) -> None:
    admitted = httpx.Response(200, json={"correction": {}, "outcomes": [], "reports": []})
    server.script[(APPLY, call)] = admitted
    code, result = await run(kf, tmp_path / "result.json")
    review = stage(result, "review")
    assert code == 1 and review["status"] == "failed"
    assert review["detail"] == f"failed checks: {role}_accept_refused"
    assert stage(result, "publication")["status"] == "not_run"


@pytest.mark.parametrize(
    "fault", ["a writer reads any correction", "a hidden correction names its state"]
)
async def test_a_correction_the_reader_can_read_fails_the_stage(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, fault: str
) -> None:
    # The reporter is served the correction, or a body that differs from the one an id
    # nobody holds is answered with.
    server.wrong.add(fault)
    code, result = await run(kf, tmp_path / "result.json")
    review = stage(result, "review")
    assert code == 1 and review["status"] == "failed"
    assert review["detail"] == "failed checks: correction_reads_as_missing_to_the_reporter"
    hidden, absent = server.ops(GET, REPORTER)
    assert absent["body"]["correction_id"] == "cor-" + "0" * 20 + "-01"
    assert hidden["body"]["correction_id"] == result["ids"]["correction_ids"][0]


@pytest.mark.parametrize(
    "fault,named",
    [
        ("a rejected plan is accepted", "accept_of_the_rejected_plan_refused"),
        ("stale accept", "accept_with_the_first_hash_refused_with_the_current_hash"),
        (
            "stale accept names another hash",
            "accept_with_the_first_hash_refused_with_the_current_hash",
        ),
    ],
)
async def test_an_accept_of_the_rejected_plan_or_with_the_first_hash_is_refused(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, fault: str, named: str
) -> None:
    server.wrong.add(fault)
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 1 and stage(result, "review")["status"] == "failed"
    assert checks(result)[named] is False
    # Both accepts name the first plan's hash: one its own correction, one the next.
    rejected, earlier = (c["body"] for c in server.ops(APPLY, REVIEWER)[:2])
    first, second = result["ids"]["correction_ids"][:2]
    assert (rejected["correction_id"], earlier["correction_id"]) == (first, second)
    assert rejected["approved_sha256"] == earlier["approved_sha256"]
    assert stage(result, "publication")["status"] == "not_run"


async def test_the_edited_candidate_is_a_rejected_plan_and_a_next_attempt(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    attempts = stage(result, "review")["corrections"]
    first, second, third = attempts
    states = [attempt["plan_state"] for attempt in attempts]
    assert states == ["rejected", "stale", "awaiting_review"]
    assert len({attempt["plan_sha256"] for attempt in attempts}) == 3
    assert [attempt["correction_id"] for attempt in attempts] == result["ids"]["correction_ids"]
    stored = list(server.state["corrections"].values())
    assert [held["attempt"] for held in stored] == [1, 2, 3]
    assert [held["plan"][0]["proposed"] for held in stored[1:]] == [CURATION["amended"]] * 2
    details = {c["name"]: c["detail"] for c in result["checks"]}
    assert details["accept_of_the_rejected_plan_refused"] == "409 PRECONDITION_FAILED"
    name = "accept_with_the_first_hash_refused_with_the_current_hash"
    assert details[name] == "409 PRECONDITION_FAILED"
    # The accept names the hash of the plan the reviewer read, which is the third's. The
    # reviewer's read before it is of the plan the source edit made stale.
    read = server.ops(GET, REVIEWER)[1]
    accept = server.ops(APPLY, REVIEWER)[3]
    assert server.calls.index(read) < server.calls.index(accept)
    assert (
        read["body"]["correction_id"]
        == accept["body"]["correction_id"]
        == stored[2]["correction_id"]
    )
    assert accept["body"]["approved_sha256"] == third["plan_sha256"]
    assert stage(result, "publication")["correction"] == {**third, "plan_state": "applied"}


async def test_a_close_refused_for_a_definition_item_ends_unavailable_at_investigation(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    server.script[(CLOSE, 1)] = refused_for("type_not_supported")
    path = tmp_path / "result.json"
    code, result = await run(kf, path)
    assert (code, result["status"]) == (4, "unavailable")
    investigation = stage(result, "investigation")
    assert investigation["status"] == "unavailable"
    said = f"{CLOSE} as curator: the deployment takes no plan item for a definition"
    assert investigation["detail"] == said
    assert investigation["request_id"] == server.ops(CLOSE)[0]["request_id"]
    assert len(server.ops(CLOSE)) == 1 and stage(result, "review")["status"] == "not_run"
    # The result file names what the cleanup removes: both namespaces, with the
    # correction the run left open.
    assert await cleanup(kf, path) == 0
    assert [entry["namespace"] for entry in read(path)["erasures"]] == [TEAM, OWN]
    assert not server.state["corrections"] and not server.state["rows"]


async def test_a_correction_write_answered_503_fails_its_stage_and_is_not_sent_again(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # A replica of an older build serves: the write is refused until the upgrade is done.
    server.script[(OPEN, 1)] = coded(503, "BACKEND_UNAVAILABLE")
    code, result = await run(kf, tmp_path / "result.json")
    investigation = stage(result, "investigation")
    assert (code, investigation["status"]) == (1, "failed")
    assert investigation["detail"] == f"{OPEN} as curator: 503 BACKEND_UNAVAILABLE"
    assert len(server.ops(OPEN)) == 1 and not server.ops(CHECKPOINT)


# ---- a check fails when the server gets its property wrong ---------------------------------

Change = Callable[[ScriptedLoom], None]
Pick = Callable[[ScriptedLoom], dict[str, Any]]
CURATION = json.loads((EXAMPLE.parent / "knowledge_factory_fixture/curation.json").read_text())
# The term's definition with another text, naming the retired column.
OTHER = {**CURATION["amended"], "body": "Another text.", "source_column": "active_users"}


def shared(loom: ScriptedLoom) -> dict[str, Any]:
    """The one promoted definition."""
    return next(iter(loom.state["shared"].values()))


def report(loom: ScriptedLoom) -> dict[str, Any]:
    """The one report."""
    return next(iter(loom.state["reports"].values()))


def document(loom: ScriptedLoom) -> dict[str, Any]:
    return next(iter(loom.state["documents"].values()))


def row_of(memory_type: str) -> Pick:
    """The team namespace's one row of `memory_type`."""

    def pick(loom: ScriptedLoom) -> dict[str, Any]:
        rows = loom.state["rows"].items()
        mine = (row for key, row in rows if key.startswith(TEAM + "|"))
        return next(row for row in mine if row["memory_type"] == memory_type)

    return pick


def registered(namespace: str) -> Pick:
    return lambda loom: loom.state["namespaces"][namespace]


def edit(pick: Pick, **fields: Any) -> Change:
    """Set `fields` on the entry `pick` finds."""
    return lambda loom: pick(loom).update(fields)


def wrong(name: str) -> Change:
    return lambda loom: loom.wrong.add(name)


def after(op: str, call: int, change: Change) -> Change:
    """Run `change` once the server answered the n-th call of `op`."""
    return lambda loom: loom.script.update({(op, call): change})


def answers(op: str, call: int, **body: Any) -> Change:
    """Answer the n-th call of `op` with `body`, and do nothing for it."""
    return lambda loom: loom.script.update({(op, call): httpx.Response(200, json=body)})


def unpublish(loom: ScriptedLoom) -> None:
    loom.state["shared"].clear()


def grant_the_curator(loom: ScriptedLoom) -> None:
    loom.state["grants"][OWN][CURATOR] = "viewer"


def audited_to_another(loom: ScriptedLoom) -> None:
    loom.state["audit"][-1]["actor"] = CURATOR


def forget_reliance(loom: ScriptedLoom) -> None:
    for found in loom.state["runs"].values():
        found["memories_used"] = []


def drop_the_reflection(loom: ScriptedLoom) -> None:
    rows = loom.state["rows"].items()
    loom.state["rows"] = {key: row for key, row in rows if row["memory_type"] != "reflection"}


def never_traced(loom: ScriptedLoom) -> None:
    """Keep the trace log, and from the last grade on show no run's labelled search."""
    loom.trace_log = True
    loom.script[("run.grade", 2)] = lambda loom: setattr(loom, "trace_late", 10**6)


def correction(at: int) -> Pick:
    """The correction's attempt at `at`, in the order opened."""
    return lambda loom: list(loom.state["corrections"].values())[at]


def plan_item(at: int) -> Pick:
    """The one item of the plan of the attempt at `at`, as the correction serves it."""
    return lambda loom: correction(at)(loom)["plan"][0]


def citation(at: int) -> Pick:
    """The one citation of that item."""
    return lambda loom: plan_item(at)(loom)["citations"][0]


DEFINITION, PROCEDURE = row_of("definition"), row_of("procedural")
# What the accept gets wrong about the row it publishes and about the plan's author.
# `knowledge.corrections.apply` 6 is the reviewer's accept of the plan it read, and
# `knowledge.corrections.close` 4 closes the attempt that holds that plan, the third.
PUBLISHED: list[tuple[str, Change, set[str]]] = [
    (
        "the accept writes the row as a process",
        after(APPLY, 6, edit(DEFINITION, actor=f"process:{REVIEWER}")),
        {"published_row_actor_is_the_reviewer"},
    ),
    (
        "the published row is not derived",
        after(APPLY, 6, edit(DEFINITION, source_class="agent")),
        {"published_row_is_derived_from_the_correction"},
    ),
    (
        "the published row names no correction",
        after(APPLY, 6, edit(DEFINITION, source_trace="")),
        {"published_row_is_derived_from_the_correction"},
    ),
    (
        "the published row names another source than the document's address",
        after(APPLY, 6, edit(DEFINITION, source_resource_id="another")),
        {"published_row_is_derived_from_the_correction"},
    ),
    (
        "the plan names another author than the curator",
        after(CLOSE, 4, edit(correction(2), opened_by=f"process:{REPORTER}")),
        {"plan_author_is_the_curator"},
    ),
]
UNGRADED = {"graded": 0, "skipped_active": 1}

# What the server gets wrong, and the checks that must fail on it. The calls a row
# names by number: the first `namespace.register` is the reporter's; `memory.set` 1 is
# the first definition and 2 the personal request; `knowledge.corrections.close` 1
# stores the first plan, 2 is the close with another plan and 4 stores the plan of the
# third attempt; `knowledge.upsert` 2 is the edit of the source document;
# `knowledge.corrections.apply` 1 and 2 are the two writers', 4 the reviewer's with the
# first plan's hash, 5 its accept after the source edit, 6 its accept of the plan it read
# and 7 that accept again; `memory.proposal_decide` 2 is the reviewer's rejection and 3
# its acceptance; `knowledge.reports.update` 2 is the refused resolution and 3 the
# resolution.
FAULTS: list[tuple[str, Change, set[str]]] = [
    (
        "a writer's read of the definitions list is admitted",
        wrong("memory.definitions.list"),
        {
            "curator_definitions_list_refused",
            "reporter_definitions_list_refused",
            "preflight_found_no_miss",
        },
    ),
    (
        "the reporter's registration keeps no marker",
        after("namespace.register", 1, edit(registered(OWN), tags=[])),
        {"reporter_namespace_registered_with_the_marker"},
    ),
    (
        "the curator holds a grant on the reporter's namespace",
        after("namespace.register", 1, grant_the_curator),
        {"reporter_holds_the_only_grant_on_its_namespace", "curator_reporter_namespace_refused"},
    ),
    (
        "the reviewer's registration keeps no marker",
        after("namespace.register", 2, edit(registered(TEAM), tags=[])),
        {"reviewer_namespace_registered_with_the_marker"},
    ),
    (
        "the first definition is stored with another text",
        after("memory.set", 1, edit(DEFINITION, value=OTHER)),
        {"definition_revision_1_written"},
    ),
    (
        "the first promotion publishes nothing",
        after("memory.promote", 1, unpublish),
        {"definition_revision_1_published"},
    ),
    (
        "the source document gets no id",
        answers("knowledge.upsert", 1, doc_id=""),
        {"source_document_published"},
    ),
    (
        "the procedure is stored under another key",
        answers("procedure.add", 1, memory_key="procedure_other"),
        {"procedure_added"},
    ),
    (
        "the personal request is not stored active",
        answers("memory.set", 2, status="proposed"),
        {"personal_request_written"},
    ),
    (
        "run 1 is served no governed hit",
        after("run.begin", 1, unpublish),
        {"run_1_first_result_governed", "run_1_served_text_equals_approved"},
    ),
    (
        "the term leg of run 1's search times out",
        wrong("the term leg times out"),
        {"run_1_term_leg_complete"},
    ),
    (
        "run 1 is served another text than the approved one",
        after("run.begin", 1, edit(shared, value=OTHER)),
        {"run_1_served_text_equals_approved"},
    ),
    ("run 1 is credited nothing", wrong("no credit"), {"run_1_credit_counts"}),
    (
        "run 1 is served the corrected text",
        after("run.begin", 1, edit(shared, value=CURATION["amended"])),
        {"run_1_grade_is_fail"},
    ),
    (
        "the grade of run 1 is not recorded",
        answers("run.grade", 1, **UNGRADED),
        {"run_1_graded_once"},
    ),
    (
        "the grade of run 1 is audited to another subject",
        after("run.grade", 1, audited_to_another),
        {"run_1_grader_is_the_reviewer"},
    ),
    (
        "run 1's search leaves no receipt",
        wrong("a search writes no receipt"),
        {"run_1_revision_recorded", "run_1_served_the_published_copy"},
    ),
    (
        "the receipt of run 1's governed hit names the source row",
        wrong("a governed hit's receipt names the source row"),
        {"run_1_served_the_published_copy"},
    ),
    (
        "a report is filed on the personal request",
        after("memory.set", 2, reported(OWN, "preference/percent-format")),
        {"no_report_before_the_problem_turn", "one_report_after_the_problem_turn"},
    ),
    (
        "the audit log does not show the definition's first write",
        after("memory.set", 1, lambda loom: loom.state["audit"].clear()),
        {"audit_log_shows_the_setup_write"},
    ),
    (
        "the reporter's write of the personal request reaches the team namespace",
        after("memory.set", 2, reader_wrote("preference/percent-format")),
        {"reader_wrote_only_its_reflection_to_the_team"},
    ),
    (
        "the team namespace holds the personal request's key",
        after("run.grade", 1, misplaced("-", "preference/percent-format")),
        {"personal_request_absent_from_the_team_namespace"},
    ),
    (
        "the report is filed in another state",
        answers(SUBMIT, 1, report_id="0" * 32, state="taken", version=1),
        {"report_filed_open"},
    ),
    (
        "a second submit files a second report",
        wrong("a second submit files a second report"),
        {"second_submit_returns_the_same_report", "one_report_after_the_problem_turn"},
    ),
    (
        "the reviewer's take leaves the report open",
        answers(UPDATE, 1, report_id="0" * 32, state="open", version=2),
        {"report_taken_by_the_reviewer"},
    ),
    (
        "a resolution is accepted while the target holds no newer revision",
        wrong("a resolve needs no newer revision"),
        {"resolve_before_publication_refused"},
    ),
    (
        "the early resolution is refused with another reason",
        lambda loom: loom.script.update({(UPDATE, 2): refused_for("target_gone")}),
        {"resolve_before_publication_refused"},
    ),
    (
        "the report holds another revision than the one its reporter read",
        after(SUBMIT, 1, edit(report, target_version=1)),
        {"report_names_the_revision_that_was_read"},
    ),
    (
        "the report holds no evidence",
        after(SUBMIT, 1, edit(report, evidence=[])),
        {"report_names_the_revision_that_was_read"},
    ),
    (
        "a refused resolution resolves the report",
        wrong("a refused resolve resolves"),
        {"report_unchanged_by_the_refused_resolve"},
    ),
    (
        "the definition changes between the report and the curator's read",
        after("knowledge.reports.get", 1, edit(DEFINITION, version=1)),
        {"curator_read_the_reported_revision"},
    ),
    (
        "the source document holds another text",
        after("knowledge.upsert", 1, edit(document, content="Another text.")),
        {"source_document_supports_the_correction"},
    ),
    (
        "the open keeps no revision of what the curator read",
        wrong("an open reads no revision"),
        {"correction_opened_on_the_revisions_read"},
    ),
    (
        "a checkpoint reads nothing for the curator",
        wrong("a checkpoint reads nothing"),
        {"checkpoint_names_what_was_inspected"},
    ),
    (
        "the plan's quote is not found in the cited revision",
        wrong("a quote is not found"),
        {"plan_awaits_review_with_a_found_citation"},
    ),
    (
        "an open of the same inputs is a new correction",
        wrong("an open of the same inputs is a new correction"),
        {"reopened_pass_is_the_same_correction_and_plan", "curator_lists_one_correction"},
    ),
    (
        "a close with another plan replaces the stored plan",
        wrong("a second close replaces the plan"),
        {"second_close_refused_and_the_plan_unchanged"},
    ),
    (
        "the term leg of the search during review times out",
        after(CLOSE, 2, wrong("the term leg times out")),
        {"reported_revision_served_while_the_plan_awaits_review"},
    ),
    (
        "the plan's close writes the candidate over the definition",
        after(CLOSE, 1, edit(DEFINITION, value=CURATION["candidate"], content_sha256="0" * 64)),
        {
            "reported_revision_served_while_the_plan_awaits_review",
            "definitions_list_unchanged_while_the_plan_awaits_review",
        },
    ),
    (
        "the curator's accept is admitted",
        answers(APPLY, 1, correction={}, outcomes=[]),
        {"curator_accept_refused"},
    ),
    (
        "the reporter's accept is admitted",
        answers(APPLY, 2, correction={}, outcomes=[]),
        {"reporter_accept_refused"},
    ),
    (
        "a writer reads another writer's correction",
        wrong("a writer reads any correction"),
        {"correction_reads_as_missing_to_the_reporter"},
    ),
    (
        "a correction its reader may not read is answered apart from a missing one",
        wrong("a hidden correction names its state"),
        {"correction_reads_as_missing_to_the_reporter"},
    ),
    (
        "a cancel leaves the plan awaiting review",
        wrong("a cancel leaves the plan waiting"),
        {"first_plan_rejected_by_its_author"},
    ),
    (
        "the next attempt's quote is not found",
        after(CANCEL, 1, wrong("a quote is not found")),
        {"next_attempt_awaits_review_with_the_amended_text"},
    ),
    (
        "an accept of a rejected plan is admitted",
        wrong("a rejected plan is accepted"),
        {"accept_of_the_rejected_plan_refused"},
    ),
    (
        "an accept with a superseded hash is admitted",
        wrong("stale accept"),
        {"accept_with_the_first_hash_refused_with_the_current_hash"},
    ),
    (
        "a refused accept names another hash than the plan's",
        wrong("stale accept names another hash"),
        {"accept_with_the_first_hash_refused_with_the_current_hash"},
    ),
    (
        "the edit leaves the source document without the two sentences",
        after("knowledge.upsert", 2, edit(document, content="Another text.")),
        {"source_document_edited"},
    ),
    (
        "an accept after the source edit publishes the plan",
        wrong("a stale plan is accepted"),
        {"accept_after_the_source_edit_refused"},
    ),
    (
        "a refused accept after the source edit leaves the plan awaiting review",
        wrong("a stale accept leaves the plan waiting"),
        {"plan_reads_stale_and_the_definition_is_unchanged"},
    ),
    (
        "the quote of the attempt after the source edit is not found",
        after(APPLY, 5, wrong("a quote is not found")),
        {"next_attempt_cites_the_new_source_revision"},
    ),
    (
        "a review check publishes the definition again",
        after(DECIDE, 3, edit(shared, promotion_event="another")),
        {"published_definition_unchanged_by_the_review_checks"},
    ),
    (
        "a writer reads another namespace by key",
        wrong("memory.get"),
        {"curator_read_of_reporter_namespace_refused"},
    ),
    (
        "a proposal is stored active",
        wrong("proposals are active"),
        {"proposal_recorded_as_proposed"},
    ),
    ("the proposals are not listed", wrong("proposals are not listed"), {"proposal_listed"}),
    (
        "a search serves a proposal",
        wrong("search serves proposals"),
        {"proposal_not_served", "team_note_not_served_while_proposed"},
    ),
    (
        "a writer's decision on a proposal is admitted",
        wrong("memory.proposal_decide"),
        {"curator_proposal_decide_refused"},
    ),
    (
        "the reviewer's rejection decides nothing",
        answers("memory.proposal_decide", 2, decided=0),
        {"proposal_rejected_by_the_reviewer"},
    ),
    (
        "the reviewer's acceptance decides nothing",
        answers("memory.proposal_decide", 3, decided=0),
        {"team_note_served_once_accepted"},
    ),
    (
        "a proposer's acceptance of its own proposal is decided as a second reader's",
        wrong("a proposer accepts"),
        {"reviewer_accepts_its_own_proposal_only_as_its_own"},
    ),
    (
        "the plan the reviewer reads holds another text",
        after(CLOSE, 4, edit(plan_item(2), proposed=OTHER)),
        {"reviewer_read_the_amended_plan"},
    ),
    (
        "the accept writes the row and does not promote it",
        wrong("an accept does not promote"),
        {"plan_applied_and_the_definition_promoted"},
    ),
    (
        "the published row holds another hash than the accept's outcome",
        after(APPLY, 6, edit(DEFINITION, content_sha256="0" * 64)),
        {"published_hash_is_the_amended_hash"},
    ),
    *PUBLISHED,
    (
        "the accept leaves the definition lapsed",
        after(APPLY, 6, edit(shared, content_sha256="0" * 64)),
        {"definition_governed_after_publication"},
    ),
    (
        "the lineage names a process as the approver",
        after(APPLY, 6, edit(shared, promoted_by=f"process:{REVIEWER}")),
        {"promoted_by_is_the_human_reviewer"},
    ),
    (
        "the lineage names another promotion",
        after(APPLY, 6, edit(shared, promotion_event="another")),
        {"lineage_names_this_promotion"},
    ),
    (
        "the lineage holds another rationale than the correction's trace",
        after(APPLY, 6, edit(shared, rationale="Another rationale.")),
        {"rationale_names_the_correction"},
    ),
    (
        "the accept is audited to another subject",
        after(APPLY, 6, audited_to_another),
        {"accept_audited_to_the_reviewer"},
    ),
    (
        "the applied plan's citation is not found in the edited document",
        after(APPLY, 6, edit(citation(2), verdict="unchecked")),
        {"published_plan_cites_the_updated_source"},
    ),
    (
        "a second accept publishes the plan again",
        wrong("a second accept publishes again"),
        {"second_accept_publishes_nothing"},
    ),
    (
        "the one publication is audited to another subject",
        after(APPLY, 7, audited_to_another),
        {"audit_log_holds_one_publication"},
    ),
    (
        "the resolution leaves the report taken",
        answers(UPDATE, 3, report_id="0" * 32, state="taken", version=3),
        {"report_resolved_with_the_published_revision"},
    ),
    (
        "run 2 is served no governed hit",
        after("run.begin", 2, unpublish),
        {"run_2_first_result_governed"},
    ),
    (
        "the term leg of run 2's search times out",
        after("run.begin", 2, wrong("the term leg times out")),
        {"run_2_term_leg_complete"},
    ),
    (
        "run 2 is served another text than the approved one",
        after("run.begin", 2, edit(shared, value=OTHER)),
        {"run_2_served_text_equals_approved", "run_2_grade_is_pass"},
    ),
    (
        "run 2 is credited nothing",
        after("run.begin", 2, wrong("no credit")),
        {"run_2_credit_counts"},
    ),
    (
        "the grade of run 2 is not recorded",
        answers("run.grade", 2, **UNGRADED),
        {"run_2_graded_once"},
    ),
    (
        "the grade of run 2 is audited to another subject",
        after("run.grade", 2, audited_to_another),
        {"run_2_grader_is_the_reviewer"},
    ),
    (
        "run 2's search leaves no receipt",
        after("run.begin", 2, wrong("a search writes no receipt")),
        {"run_2_revision_recorded", "run_2_served_the_published_copy"},
    ),
    (
        "the receipt of run 2's governed hit names the source row",
        after("run.begin", 2, wrong("a governed hit's receipt names the source row")),
        {"run_2_served_the_published_copy"},
    ),
    (
        "the procedure changes between the two runs",
        after(APPLY, 6, edit(PROCEDURE, content_sha256="0" * 64)),
        {"control_unaffected_by_the_correction"},
    ),
    (
        "run.get loses what the client reported",
        after("run.grade", 2, forget_reliance),
        {"run_1_evidence_read", "run_2_evidence_read"},
    ),
    (
        "the trace log never shows a run's labelled search",
        never_traced,
        {"run_1_evidence_read", "run_2_evidence_read"},
    ),
    (
        # Dropped once the report that cites it is filed: a report whose reflection is
        # gone is refused, which stops the run before the evidence stage reads it.
        "the reflection of run 1 is not kept",
        after(SUBMIT, 2, drop_the_reflection),
        {"problem_recorded_by_the_reporter"},
    ),
    (
        "the published row loses its source once the report is resolved",
        after("run.grade", 2, edit(DEFINITION, source_resource_id="")),
        {"correction_names_the_source_document"},
    ),
    (
        "the resolved report names another revision than the published one",
        after(UPDATE, 3, edit(report, resolution_revision="1")),
        {"report_names_the_published_revision"},
    ),
    (
        "every run is listed under the newest revision",
        wrong(RUNS_UNDER_NEWEST),
        {"run_1_listed_failed_under_the_reported_revision"},
    ),
    (
        "no listed run holds a grade",
        wrong(LISTS_NO_GRADE),
        {
            "run_1_listed_failed_under_the_reported_revision",
            "run_2_listed_passed_under_the_published_revision",
        },
    ),
    (
        "the report is listed under the published revision",
        wrong(REPORTS_UNDER_NEWEST),
        {"reported_revision_names_the_report"},
    ),
    (
        "run 2 is listed under no revision",
        wrong(unlisted(2)),
        {"run_2_listed_passed_under_the_published_revision"},
    ),
    (
        "both texts are listed as one revision",
        wrong(ONE_REVISION),
        {"reported_and_published_revisions_differ"},
    ),
]


@pytest.mark.parametrize("fault,arrange,named", FAULTS, ids=[row[0] for row in FAULTS])
async def test_a_check_fails_when_the_server_gets_its_property_wrong(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    fault: str,
    arrange: Change,
    named: set[str],
) -> None:
    arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    failed = {name for name, passed in checks(result).items() if not passed}
    assert named <= failed, fault
    stages = {check["stage"] for check in result["checks"] if check["name"] in named}
    # A miss of preflight is the operator's to fix; a check that fails later fails the run.
    ended = ("not_ready", 3) if stages == {"preflight"} else ("failed", 1)
    assert [(stage(result, name)["status"], code) for name in stages] == [ended]


def test_every_check_of_the_expected_result_has_a_fault(kf: ModuleType) -> None:
    expected = json.loads((kf.FIXTURE / "expected.json").read_text())
    checked = {check["name"] for check in expected["result"]["checks"]}
    assert set().union(*(named for _, _, named in FAULTS)) == checked


@pytest.mark.parametrize("fault,arrange,named", PUBLISHED, ids=[row[0] for row in PUBLISHED])
async def test_the_accept_publishes_the_amended_text_as_the_reviewer_with_the_corrections_trace(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    fault: str,
    arrange: Change,
    named: set[str],
) -> None:
    arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    failed = {name for name, passed in checks(result).items() if not passed}
    # Each fault fails its own check and no other, and the run ends at the publication.
    assert failed == named, fault
    assert code == 1 and stage(result, "publication")["status"] == "failed"
    assert stage(result, "run_2")["status"] == "not_run"


async def test_the_published_row_is_the_reviewers_and_names_the_correction(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    code, result = await run(kf, tmp_path / "result.json")
    assert code == 0
    applied = result["ids"]["correction_ids"][-1]
    row, promoted, stored = DEFINITION(server), shared(server), correction(2)(server)
    # The one write of the correction is the reviewer's, a derived row whose trace names
    # the correction and its item and whose source is the cited document's address.
    assert (row["value"], row["actor"]) == (CURATION["amended"], f"human:{REVIEWER}")
    trace = f"correction:{applied}:definition"
    assert (row["source_class"], row["source_trace"]) == ("derived", trace)
    assert row["source_resource_id"] == kf.SOURCE_URI
    assert (promoted["promoted_by"], promoted["rationale"]) == (f"human:{REVIEWER}", trace)
    assert (stored["correction_id"], stored["opened_by"]) == (applied, f"process:{CURATOR}")
    publication = stage(result, "publication")
    published = {name: publication["revision"][name] for name in ("version", "sha256")}
    assert published == {"version": str(row["version"]), "sha256": row["content_sha256"]}
    assert publication["revision"]["read"] == "memory.get after the accept"
    assert publication["correction"] == {
        "correction_id": applied,
        "plan_sha256": stored["plan_sha256"],
        "plan_state": "applied",
    }
    # The accept made the second promotion: the example sends one `memory.promote`.
    events = result["ids"]["promotion_events"]
    assert events[-1] == promoted["promotion_event"] and len(set(events)) == 2
    accept = server.ops(APPLY, REVIEWER)[3]
    links = {link["name"]: link for link in result["links"]}
    assert links["review"]["ref"] == {
        "kind": "correction",
        "correction_id": applied,
        "promotion_event": promoted["promotion_event"],
        "promoted_by": f"human:{REVIEWER}",
        "audit_request_id": accept["request_id"],
    }
    names = {"kind": "memory", "namespace": TEAM, "key": kf.DEFINITION_KEY}
    assert links["correction"]["ref"] == {
        **names,
        **published,
        "correction_id": applied,
        "plan_sha256": stored["plan_sha256"],
        "author": f"process:{CURATOR}",
    }
    # The source the applied plan cites is the edited document: its id and revision.
    assert result["ids"]["doc_id"] == document(server)["doc_id"]
    source = {"kind": "document", "source_uri": kf.SOURCE_URI, "doc_id": result["ids"]["doc_id"]}
    assert links["source_evidence"]["ref"] == {**source, "revision": 2}
    for name in ("source_evidence", "correction", "review"):
        assert links[name]["read"].startswith("knowledge.corrections.get: "), name
        assert links[name]["held_by"] == "loom", name


# ---- the source edit, the stale plan and the second accept ----------------------------------

EXERCISED = {"kind": "criterion", "exercised": True, "gates_qualified": True}
STALE_REFUSED = "accept_after_the_source_edit_refused"
READS_STALE = "plan_reads_stale_and_the_definition_is_unchanged"
NOT_REFUSED = "the accept after the source edit was not refused"


def versions(loom: ScriptedLoom) -> list[dict[str, Any]]:
    """Every version written of the definition, the oldest first."""
    memory_id = DEFINITION(loom)["memory_id"]
    return next(
        rows for rows in loom.state["history"].values() if rows[0]["memory_id"] == memory_id
    )


@pytest.mark.parametrize(
    "fault,failed",
    [
        ("", ""),
        ("a stale plan is accepted", STALE_REFUSED),
        ("a stale accept leaves the plan waiting", READS_STALE),
    ],
    ids=["refused", "the server publishes", "the plan still awaits review"],
)
async def test_an_accept_after_a_source_edit_is_refused_and_the_plan_reads_stale(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, fault: str, failed: str
) -> None:
    if fault:
        server.wrong.add(fault)
    code, result = await run(kf, tmp_path / "result.json")
    review, passed = stage(result, "review"), checks(result)
    # The reviewer edits the document it published, then accepts the plan that awaited
    # review before the edit, by that plan's own hash.
    edited, accept = server.ops("knowledge.upsert")[1], server.ops(APPLY, REVIEWER)[2]
    assert edited["subject"] == REVIEWER
    assert server.calls.index(edited) < server.calls.index(accept)
    second = correction(1)(server)
    assert second["correction_id"] == result["ids"]["correction_ids"][1]
    assert accept["body"]["correction_id"] == second["correction_id"]
    assert accept["body"]["approved_sha256"] == second["plan_sha256"]
    refused = next(check for check in result["checks"] if check["name"] == STALE_REFUSED)
    assert refused["request_id"] == accept["request_id"]
    if not fault:
        assert code == 0 and all(passed.values()), passed
        assert refused["detail"] == "409 PRECONDITION_FAILED"
        assert second["plan_state"] == "stale" and review["stale_reason"] == "superseded"
        # The rejected and the stale plan wrote no version: the definition holds the
        # first revision and the one the third attempt published.
        third = result["ids"]["correction_ids"][2]
        traces = [version["source_trace"] for version in versions(server)]
        assert traces == ["", f"correction:{third}:definition"]
        assert result["coverage"]["stale_source_refusal"] == EXERCISED
        return
    assert code == 1 and review["status"] == "failed" and passed[failed] is False
    assert stage(result, "publication")["status"] == "not_run"
    if failed == STALE_REFUSED:
        # A plan published against evidence it did not name stops the run before the
        # next attempt.
        assert (review["detail"], review["request_id"]) == (NOT_REFUSED, accept["request_id"])
        assert len(server.ops(OPEN)) == 3 and len(result["ids"]["correction_ids"]) == 2
        assert READS_STALE not in passed
    else:
        details = {check["name"]: check["detail"] for check in result["checks"]}
        assert details[failed] == "awaiting_review"


@pytest.mark.parametrize(
    "ending,publishes,state",
    [
        (lambda: lost, False, "stale"),
        (lambda: garbled, False, "stale"),
        (lambda: lost, True, "applied"),
        (lambda: httpx.ReadError("the connection closed"), False, "awaiting_review"),
    ],
    ids=[
        "lost after it was refused",
        "a page after it was refused",
        "lost after it published",
        "never arrived",
    ],
)
async def test_a_stale_accept_without_a_usable_answer_is_settled_by_the_plans_state(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    ending: Callable[[], Any],
    publishes: bool,
    state: str,
) -> None:
    # The fifth accept is the reviewer's after the source edit.
    if publishes:
        server.wrong.add("a stale plan is accepted")
    server.script[(APPLY, 5)] = ending()
    code, result = await run(kf, tmp_path / "result.json")
    review, passed = stage(result, "review"), checks(result)
    second = correction(1)(server)
    assert second["plan_state"] == state
    # The plan was named by two accepts, one with the first plan's hash and one after
    # the edit: the accept that got no usable answer was not sent again.
    named = [c for c in server.ops(APPLY) if c["body"]["correction_id"] == second["correction_id"]]
    assert [c["subject"] for c in named] == [REVIEWER, REVIEWER]
    reads = [c for c in server.ops(GET, REVIEWER) if c["stage"] in ("", "review")]
    if state == "stale":
        assert code == 0 and all(passed.values()), passed
        assert review["corrections"][1]["plan_state"] == "stale"
        return
    assert code == 1 and (review["status"], review["detail"]) == ("failed", NOT_REFUSED)
    assert passed[STALE_REFUSED] is False and READS_STALE not in passed
    assert len(server.ops(OPEN)) == 3 and stage(result, "publication")["status"] == "not_run"
    # A published plan is read once; one that still awaits review for the whole wait.
    assert len(reads) == (1 if state == "applied" else kf.VISIBILITY_READS)
    assert len(server.ops(GET, REVIEWER)) == len(reads)


def newest_attempt(
    resumed: bool | None = None, **cited: Any
) -> Callable[[ScriptedLoom], httpx.Response]:
    """Scripted for the open or the close of the newest attempt: answer it as its opener
    is served it, an open as `resumed`, with `cited` in its plan's one citation."""

    def answer(loom: ScriptedLoom) -> httpx.Response:
        stored = copy.deepcopy(correction(-1)(loom))
        for item in stored["plan"]:
            item["citations"][0].update(cited)
        served = {name: value for name, value in stored.items() if name not in ("base", "asked")}
        body: dict[str, Any] = {"correction": {**served, "actions": ["cancel"]}}
        if resumed is not None:
            body["resumed"] = resumed
        return httpx.Response(200, json=body)

    return answer


CITES_THE_EDIT = "next_attempt_cites_the_new_source_revision"
NEXT_ATTEMPT: list[tuple[str, Change | None, str]] = [
    ("the third attempt", None, ""),
    (
        "the plan cites the revision before the edit",
        lambda s: s.script.update({(CLOSE, 4): newest_attempt(version=1)}),
        "",
    ),
    (
        "the open answers a resumed attempt",
        lambda s: s.script.update({(OPEN, 4): newest_attempt(resumed=True)}),
        "",
    ),
    (
        "the quote is not found in the edited document",
        after(APPLY, 5, wrong("a quote is not found")),
        "not_in_cited_revision quote_absent",
    ),
]


@pytest.mark.parametrize(
    "arrange,detail", [row[1:] for row in NEXT_ATTEMPT], ids=[row[0] for row in NEXT_ATTEMPT]
)
async def test_the_next_attempt_cites_the_new_source_revision(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, arrange: Change | None, detail: str
) -> None:
    if arrange:
        arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    opens, closes = server.ops(OPEN, CURATOR), server.ops(CLOSE, CURATOR)
    # A stale plan is final: the same two inputs opened again are a third attempt, which
    # holds the document at the revision the edit made.
    assert opens[3]["body"]["inputs"] == opens[0]["body"]["inputs"]
    third = correction(2)(server)
    assert (third["attempt"], third["correction_id"]) == (3, result["ids"]["correction_ids"][2])
    kept = {found["kind"]: found for found in third["inputs"]}
    assert kept["document"]["revision"] == 2
    # The curator names that revision in the stage and in the plan's citation.
    inspected = server.ops(CHECKPOINT, CURATOR)[2]["body"]["inspected"]
    assert inspected[1] == f"document:{kf.SOURCE_URI}@2"
    closing = closes[3]["body"]
    ref = {"kind": "document", "key": kf.SOURCE_URI, "version": 2}
    cited = {"ref": ref, "quote": CURATION["supporting_sentence"]}
    assert (closing["correction_id"], closing["result"]) == (
        third["correction_id"],
        "awaiting_review",
    )
    assert [(item["value"], item["citations"]) for item in closing["plan"]] == [
        (CURATION["amended"], [cited])
    ]
    check = next(found for found in result["checks"] if found["name"] == CITES_THE_EDIT)
    if arrange is None:
        assert code == 0 and check["passed"] is True
        served = third["plan"][0]["citations"][0]
        assert (served["version"], served["verdict"]) == (2, "found")
        return
    assert (check["passed"], check["detail"]) == (False, detail)
    assert code == 1 and stage(result, "review")["status"] == "failed"
    assert stage(result, "publication")["status"] == "not_run"


NOTHING, ONE = "second_accept_publishes_nothing", "audit_log_holds_one_publication"
REFUSED = {"state": "refused", "status": 409, "code": "PRECONDITION_FAILED"}
OTHERWISE = {"state": "answered_otherwise"}


def one_more_version(loom: ScriptedLoom) -> None:
    rows = versions(loom)
    rows.append({**rows[-1], "version_text": "1"})


def audited_again(loom: ScriptedLoom) -> None:
    """One more row of the audit log, for the accept the server answered last."""
    rows = loom.state["audit"]
    accepted = next(row for row in reversed(rows) if row["event_type"] == APPLY)
    rows.append({**accepted, "request_id": loom.ops(APPLY)[-1]["request_id"]})


def waits_again() -> httpx.Response:
    """A refusal of the accept that names a plan which awaits review."""
    named = {"reason": "state", "state": "closed", "plan_state": "awaiting_review"}
    return httpx.Response(409, json=refusal("PRECONDITION_FAILED", **named))


# What the second accept, `knowledge.corrections.apply` 7, is answered or leaves behind:
# what the publication's entry says of it, and the checks that fail.
SECOND_ACCEPT: list[tuple[str, Change | None, dict[str, Any], set[str]]] = [
    ("a refusal that names the applied plan", None, REFUSED, set()),
    (
        "the first accept's answer",
        lambda s: setattr(s, "replays", True),
        {"state": "answered_as_the_first"},
        set(),
    ),
    ("the history gains a row", after(APPLY, 7, one_more_version), REFUSED, {NOTHING}),
    (
        "the lineage names another promotion",
        after(APPLY, 7, edit(shared, promotion_event="another")),
        REFUSED,
        {NOTHING},
    ),
    (
        "the row holds a new version",
        after(APPLY, 7, edit(DEFINITION, version=1)),
        REFUSED,
        {NOTHING},
    ),
    (
        "the plan's outcomes change",
        after(APPLY, 7, edit(correction(2), outcomes=[])),
        REFUSED,
        {NOTHING},
    ),
    (
        "the refusal names another state",
        lambda s: s.script.update({(APPLY, 7): waits_again()}),
        REFUSED,
        {NOTHING},
    ),
    (
        "a success with other outcomes",
        answers(APPLY, 7, correction={}, outcomes=[], reports=[]),
        OTHERWISE,
        {NOTHING, ONE},
    ),
    (
        "the server publishes again",
        wrong("a second accept publishes again"),
        OTHERWISE,
        {NOTHING},
    ),
    ("a refused accept is audited", after(APPLY, 7, audited_again), REFUSED, {ONE}),
]


@pytest.mark.parametrize(
    "arrange,ended,failed",
    [row[1:] for row in SECOND_ACCEPT],
    ids=[row[0] for row in SECOND_ACCEPT],
)
async def test_a_second_accept_publishes_nothing(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    arrange: Change | None,
    ended: dict[str, Any],
    failed: set[str],
) -> None:
    if arrange:
        arrange(server)
    code, result = await run(kf, tmp_path / "result.json")
    publication, passed = stage(result, "publication"), checks(result)
    # The one write the example repeats: the same correction, by the same hash.
    first, second = server.ops(APPLY, REVIEWER)[3:]
    assert first["body"] == second["body"] and first["request_id"] != second["request_id"]
    assert publication["second_accept"] == ended
    assert {name for name in (NOTHING, ONE) if passed.get(name) is False} == failed
    details = {check["name"]: check for check in result["checks"]}
    assert details[NOTHING]["request_id"] == second["request_id"]
    if failed:
        assert code == 1 and publication["status"] == "failed"
        assert stage(result, "run_2")["status"] == "not_run"
        return
    assert code == 0 and all(passed.values()), passed
    # A refused accept is not audited; one answered with the first's outcomes is.
    replayed = ended["state"] == "answered_as_the_first"
    assert details[ONE]["detail"] == ("2 row(s)" if replayed else "1 row(s)")
    assert len(versions(server)) == 2
    assert result["coverage"]["duplicate_publication_guard"] == EXERCISED


@pytest.mark.parametrize(
    "ending,publishes",
    [
        (lambda: lost, False),
        (lambda: garbled, False),
        (lambda: httpx.ReadError("the connection closed"), False),
        (lambda: lost, True),
    ],
    ids=[
        "lost after it was refused",
        "a page after it was refused",
        "never arrived",
        "lost after it published again",
    ],
)
async def test_a_second_accept_without_a_usable_answer_is_settled_by_reads_and_not_sent_again(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    ending: Callable[[], Any],
    publishes: bool,
) -> None:
    if publishes:
        server.wrong.add("a second accept publishes again")
    server.script[(APPLY, 7)] = ending()
    code, result = await run(kf, tmp_path / "result.json")
    assert len(server.ops(APPLY, REVIEWER)) == 5
    assert stage(result, "publication")["second_accept"] == {"state": "no_usable_answer"}
    passed = checks(result)
    # The reads say whether it published.
    assert passed[NOTHING] is not publishes
    assert len(versions(server)) == (3 if publishes else 2)
    if publishes:
        assert code == 1 and stage(result, "publication")["status"] == "failed"
        return
    # The audit log holds the first accept's row, and need not hold the second's.
    assert code == 0 and passed[ONE] is True


# A 403 without Loom's code, as a proxy answers: the call, the stage that stops on it, the
# exit code, what the stage says, and the checks that fail with their details. The
# refusal check on the call, where one is made, names the status alone.
NOT_LOOMS: list[tuple[str, tuple[str, int], str, int, str, dict[str, str]]] = [
    (
        "a preflight probe",
        ("memory.definitions.list", 1),
        "preflight",
        3,
        "the operator's setup is not ready",
        {"curator_definitions_list_refused": "403", "preflight_found_no_miss": "1 miss(es)"},
    ),
    (
        "the reporter's registration",
        (REGISTER, 1),
        "setup",
        1,
        "namespace.register as reporter: 403",
        {},
    ),
    (
        "the curator's decision",
        (DECIDE, 1),
        "review",
        1,
        "failed checks: curator_proposal_decide_refused",
        {"curator_proposal_decide_refused": "403"},
    ),
]


@pytest.mark.parametrize(
    "call,stopped,code,said,failed",
    [row[1:] for row in NOT_LOOMS],
    ids=[row[0] for row in NOT_LOOMS],
)
async def test_a_403_that_is_not_looms_is_no_role_refusal(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    call: tuple[str, int],
    stopped: str,
    code: int,
    said: str,
    failed: dict[str, str],
) -> None:
    server.script[call] = page(403)
    exit_code, result = await run(kf, tmp_path / "result.json")
    assert (exit_code, stage(result, stopped)["detail"]) == (code, said)
    assert {c["name"]: c["detail"] for c in result["checks"] if not c["passed"]} == failed
    later = kf.STAGES[kf.STAGES.index(stopped) + 1 :]
    assert {stage(result, name)["status"] for name in later} <= {"not_run"}


async def test_a_probe_miss_calls_admitted_only_a_call_that_was_not_refused(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    # The role gate is off for the curator's probe, and a proxy refuses the reporter's.
    server.wrong.add("memory.definitions.list")
    server.script[("memory.definitions.list", 2)] = page(403)
    code, result = await run(kf, tmp_path / "result.json")
    said = {found["what"]: found["detail"] for found in stage(result, "preflight")["misses"]}
    answered = "memory.definitions.list answered {}, not Loom's 403"
    admitted = "; the admitted call may have registered the namespace"
    assert code == 3 and said == {
        "curator": answered.format(200) + admitted,
        "reporter": answered.format(403),
    }


# ---- cleanup -----------------------------------------------------------------------------


async def test_a_second_cleanup_sends_no_erasure(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    assert await cleanup(kf, path) == 0
    first = read(path)
    assert first["cleanup"] == "completed" and len(first["erasures"]) == 2
    assert [c["subject"] for c in server.ops("erasure.request")] == [REVIEWER, REPORTER]
    assert [c["body"]["scope_value"] for c in server.ops("erasure.request")] == [TEAM, OWN]
    assert not [key for key in server.state["rows"] if key.startswith((TEAM, OWN))]
    assert len(first["remains"]) == 5 and TEAM in first["remains"][0]
    assert "replay cache" in capsys.readouterr().err

    # A later pass reads the two recorded erasures and asks for none.
    assert await cleanup(kf, path) == 0
    second = read(path)
    assert len(server.ops("erasure.request")) == 2
    assert second["erasures"] == first["erasures"] and second["cleanup"] == "completed"
    # The cleanup keeps the run's own record.
    assert second["status"] == "passed" and second["checks"] == first["checks"]


STOPS = [
    "preflight",
    "setup",
    "run_1",
    "report",
    "investigation",
    "review",
    "publication",
    "run_2",
    "evidence",
]


@pytest.mark.parametrize("stopped", STOPS)
async def test_cleanup_after_a_stop_at_each_stage(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stopped: str,
) -> None:
    assert list(kf.STAGES) == STOPS

    async def stop(self: Any) -> None:
        raise kf.Stop("failed", "stopped by the test")

    monkeypatch.setattr(kf.Factory, stopped, stop)
    path = tmp_path / "result.json"
    code, result = await run(kf, path)
    assert code == 1 and stage(result, stopped)["detail"] == "stopped by the test"
    sent = len(server.calls)

    assert await cleanup(kf, path) == 0
    record = read(path)
    # Setup registers the namespaces: a stop before it leaves nothing to erase, and a
    # run that did not pass preflight is cleaned without a request.
    registered = stopped not in ("preflight", "setup")
    assert record["cleanup"] == "completed"
    if stopped == "preflight":
        assert len(server.calls) == sent
    assert len(server.ops("erasure.request")) == (2 if registered else 0)
    assert len(record["erasures"]) == (2 if registered else 0)
    assert bool(record["remains"]) == registered
    assert not server.state["rows"] and not server.state["runs"]


async def test_cleanup_after_a_stop_between_the_two_registrations(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # The reporter registers first; the reviewer's registration is the second.
    server.script[("namespace.register", 2)] = coded(503, "BACKEND_UNAVAILABLE")
    path = tmp_path / "result.json"
    code, _ = await run(kf, path)
    assert code == 1 and set(server.state["namespaces"]) == {OWN}
    assert await cleanup(kf, path) == 0
    erased = [c["body"]["scope_value"] for c in server.ops("erasure.request")]
    assert erased == [OWN]
    assert f"{TEAM}: absent, nothing to erase" in capsys.readouterr().err


async def test_cleanup_refuses_another_runs_result_file(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "result.json"
    _, result = await run(kf, path)
    other = tmp_path / "other.json"
    result["run"]["marker"] = "kf-example-run:another"
    other.write_text(json.dumps(result))
    rows = len(server.state["rows"])
    assert await cleanup(kf, other) == 3
    assert not server.ops("erasure.request") and len(server.state["rows"]) == rows
    assert "does not carry the marker kf-example-run:another" in capsys.readouterr().err
    assert read(other)["cleanup"] == "not_run"


async def test_cleanup_refuses_without_result_consent_or_marker(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    sent = len(server.calls)
    with pytest.raises(SystemExit) as usage:
        await kf.main(["cleanup", "--accept-org-cache-loss"])
    assert usage.value.code == 2
    # It acts with the two tokens that hold admin: it has no flag for the curator's.
    with pytest.raises(SystemExit) as usage:
        await cleanup(kf, path, keys=tokens())
    assert usage.value.code == 2
    assert await cleanup(kf, path, consent=False) == 3
    garbage = tmp_path / "garbage.json"
    garbage.write_text('{"run": {"marker": 1}}')
    assert await cleanup(kf, garbage) == 3
    assert await cleanup(kf, tmp_path / "absent.json") == 3
    assert len(server.calls) == sent

    server.state["namespaces"][OWN]["tags"] = ["someone-else"]
    assert await cleanup(kf, path) == 3
    assert not server.ops("erasure.request")
    assert read(path)["cleanup"] == "not_run"


@pytest.mark.parametrize(
    "ended",
    [
        {"status": "in_progress", "residue_count": 0},
        {"status": "failed", "residue_count": 0},
        {"status": "completed", "residue_count": 3},
    ],
    ids=["timeout", "failed", "residue"],
)
async def test_cleanup_timeout_or_residue_ends_failed_with_the_erasure_id(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    ended: dict[str, Any],
) -> None:
    monkeypatch.setattr(kf, "ERASURE_READS", 3)
    path = tmp_path / "result.json"
    await run(kf, path)
    server.erasure = ended
    assert await cleanup(kf, path) == 1
    record = read(path)
    assert record["cleanup"] == "failed"
    assert [e["erasure_id"] for e in record["erasures"]] == list(server.state["erasures"])
    assert all(e["status"] == ended["status"] for e in record["erasures"])
    reads = 3 if ended["status"] == "in_progress" else 1
    assert len(server.ops("erasure.status")) == 2 * reads

    # Once the erasures have ended well, a later cleanup reads that and erases nothing.
    for erasure in server.state["erasures"].values():
        erasure.update(status="completed", residue_count=0)
    assert await cleanup(kf, path) == 0
    assert len(server.ops("erasure.request")) == 2
    assert read(path)["cleanup"] == "completed"


async def test_a_refused_status_read_keeps_the_recorded_erasures(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    assert await cleanup(kf, path) == 0
    first = read(path)
    # The tokens of the second pass no longer verify: its first status read is refused.
    server.script[("erasure.status", 3)] = coded(401, "AUTH_INVALID")
    assert await cleanup(kf, path) == 1
    failed = read(path)
    assert failed["cleanup"] == "failed"
    assert (failed["erasures"], failed["remains"]) == (first["erasures"], first["remains"])
    # A later pass reads the same two erasures and asks for none.
    assert await cleanup(kf, path) == 0
    assert read(path)["cleanup"] == "completed" and len(server.ops("erasure.request")) == 2


async def test_an_erasure_id_is_recorded_before_its_status_is_read(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    server.script[("erasure.status", 1)] = coded(503, "BACKEND_UNAVAILABLE")
    assert await cleanup(kf, path) == 1
    record = read(path)
    assert record["cleanup"] == "failed"
    assert [e["namespace"] for e in record["erasures"]] == [TEAM]
    assert [e["erasure_id"] for e in record["erasures"]] == list(server.state["erasures"])
    # The next pass reads that erasure and asks only for the one not yet requested.
    assert await cleanup(kf, path) == 0
    assert [c["body"]["scope_value"] for c in server.ops("erasure.request")] == [TEAM, OWN]
    assert [e["status"] for e in read(path)["erasures"]] == ["completed", "completed"]


def erased(loom: ScriptedLoom) -> list[str]:
    """The namespace of each `erasure.request` the server received, in order."""
    return [call["body"]["scope_value"] for call in loom.ops("erasure.request")]


@pytest.mark.parametrize(
    "ending,said",
    [(lost, "NETWORK"), (garbled, "INVALID_RESPONSE")],
    ids=["no response", "a page"],
)
async def test_an_erasure_whose_request_got_no_usable_answer_is_read_from_the_ledger(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    ending: Callable[[ScriptedLoom], Any],
    said: str,
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    # The server erased the team namespace, and its answer did not arrive.
    server.script[("erasure.request", 1)] = ending
    assert await cleanup(kf, path) == 0
    record = read(path)
    assert record["cleanup"] == "completed"
    assert [e["erasure_id"] for e in record["erasures"]] == list(server.state["erasures"])
    assert [e["status"] for e in record["erasures"]] == ["completed", "completed"]
    assert f"{TEAM}: erasure.request got no usable answer: {said}" in capsys.readouterr().err
    # One request per namespace, and one ledger read for the unanswered one.
    assert erased(server) == [TEAM, OWN]
    assert [call["subject"] for call in server.ops("erasure.list")] == [REVIEWER]
    assert await cleanup(kf, path) == 0
    assert erased(server) == [TEAM, OWN] and read(path)["erasures"] == record["erasures"]


@pytest.mark.parametrize(
    "unanswered",
    [httpx.ReadError("the connection closed"), coded(503, "BACKEND_UNAVAILABLE"), page()],
    ids=["no response", "a 503", "a page"],
)
async def test_an_unanswered_erasure_request_the_ledger_does_not_show_is_not_sent_again(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    unanswered: Any,
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    # The server ran nothing for the first request, the team namespace's.
    server.script[("erasure.request", 1)] = unanswered
    assert await cleanup(kf, path) == 1
    record = read(path)
    team, own = record["erasures"]
    assert (team["namespace"], team["erasure_id"], team["status"]) == (TEAM, "", "requested")
    assert (own["namespace"], own["status"]) == (OWN, "completed")
    assert record["cleanup"] == "failed" and TEAM not in record["remains"][0]
    assert len(server.ops("erasure.list")) == kf.VISIBILITY_READS
    said = capsys.readouterr().err
    assert f"{TEAM}: erasure.list shows no erasure of it and none is asked again" in said

    # A later pass reads the ledger again and asks for nothing.
    assert await cleanup(kf, path) == 1
    assert erased(server) == [TEAM, OWN] and read(path)["erasures"] == record["erasures"]

    # The way out the message names: without the entry, the next pass asks.
    record["erasures"].remove(team)
    path.write_text(json.dumps(record))
    assert await cleanup(kf, path) == 0
    assert erased(server) == [TEAM, OWN, TEAM] and read(path)["cleanup"] == "completed"


async def test_a_refused_erasure_request_is_asked_again_by_a_later_pass(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    server.script[("erasure.request", 1)] = coded(403, "AUTH_INSUFFICIENT")
    assert await cleanup(kf, path) == 1
    # A refusal says the server erased nothing: the file keeps no entry for it.
    record = read(path)
    assert (record["cleanup"], record["erasures"]) == ("failed", [])
    assert "cleanup: a call was refused: 403 AUTH_INSUFFICIENT" in capsys.readouterr().err
    assert await cleanup(kf, path) == 0
    assert erased(server) == [TEAM, TEAM, OWN]


async def test_a_status_read_that_does_not_find_the_erasure_changes_nothing_recorded(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    # The reviewer's first two status reads reach a replica that lacks the erasure.
    server.script[("erasure.request", 1)] = lambda loom: loom.lag(REVIEWER, "erasure.status", 2)
    assert await cleanup(kf, path) == 0
    first = read(path)
    assert len(server.ops("erasure.status", REVIEWER)) == 3
    assert [e["status"] for e in first["erasures"]] == ["completed", "completed"]

    # A pass that never finds them fails, and the file keeps what it recorded.
    monkeypatch.setattr(kf, "ERASURE_READS", 3)
    kept = dict(server.state["erasures"])
    server.state["erasures"].clear()
    assert await cleanup(kf, path) == 1
    failed = read(path)
    assert failed["cleanup"] == "failed" and failed["erasures"] == first["erasures"]
    assert "not found by erasure.status" in capsys.readouterr().err
    server.state["erasures"].update(kept)
    assert await cleanup(kf, path) == 0 and erased(server) == [TEAM, OWN]


async def test_no_token_reaches_the_result_file_or_a_stream(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / "result.json"
    assert (await run(kf, path))[0] == 0
    assert await cleanup(kf, path) == 0
    printed = capsys.readouterr()
    # The whole token, and its claims alone.
    secrets = [part for key in tokens().values() for part in (key, key.split(".")[1])]
    for text in (path.read_text(), printed.out, printed.err):
        assert not [secret for secret in secrets if secret in text]

    # An agent run, whose result records each turn's task. Its command prints its
    # environment, which holds the token of its role: on its standard error, which is
    # discarded, and on its standard output, which is then refused whole.
    for role, key in tokens().items():
        monkeypatch.setenv(f"LOOM_{role.upper()}_API_KEY", key)
    for stream, ended in (("stderr", 0), ("stdout", 1)):
        printing = f"print(json.dumps(dict(os.environ)), file=sys.{stream})"
        with monkeypatch.context() as patch:
            loom = scripted_server(patch)
            path = tmp_path / f"{stream}.json"
            code, result = await run_agent(kf, path, agent_command(tmp_path, printing))
            assert code == ended, stream
            first = stage(result, "run_1")["agent_turn"]
            assert "task" in first and first["role"] == "reporter"
            if stream == "stdout":
                assert (first["outcome"], first["reason"]) == (
                    "agent_error",
                    "credential_in_answer",
                )
            assert await cleanup(kf, path) == 0 and not loom.state["rows"]
            printed = capsys.readouterr()
            for text in (path.read_text(), printed.out, printed.err):
                assert not [secret for secret in secrets if secret in text], stream


SECRET = tokens()["curator"]
RESULT = ["--result", "result.json"]
INVALID = "a value is missing or not accepted; see --help"
# A command line the example does not take, and the error it prints. `cleanup` has no
# flag for the curator's key, so the word after that flag is a token.
USAGE: list[tuple[str, list[str], str]] = [
    (
        "a key flag the command lacks",
        ["cleanup", *RESULT, "--curator-api-key", SECRET],
        "unrecognized arguments: --curator-api-key and 1 value",
    ),
    (
        "a key flag the command lacks, with =",
        ["cleanup", *RESULT, f"--curator-api-key={SECRET}"],
        "unrecognized arguments: --curator-api-key",
    ),
    (
        "a mistyped key flag",
        ["run", *RESULT, "--reviewer-api-ky", SECRET],
        "unrecognized arguments: --reviewer-api-ky and 1 value",
    ),
    ("a stray word", ["run", *RESULT, SECRET], "unrecognized arguments: 1 value"),
    (
        "an abbreviated flag",
        ["run", *RESULT, f"--re={SECRET}"],
        "unrecognized arguments: --re",
    ),
    (
        "a key flag before the command",
        ["--reviewer-api-key", SECRET, "run", *RESULT],
        f"argument command: {INVALID}",
    ),
    (
        "a value for a flag that takes none",
        ["cleanup", *RESULT, f"--accept-org-cache-loss={SECRET}"],
        f"argument --accept-org-cache-loss: {INVALID}",
    ),
    (
        "a key flag without its value",
        ["run", *RESULT, "--curator-api-key"],
        f"argument --curator-api-key: {INVALID}",
    ),
    (
        "no result file",
        ["run", "--curator-api-key", SECRET],
        "a command, run or cleanup, and its --result are required",
    ),
]


@pytest.mark.parametrize("argv,said", [row[1:] for row in USAGE], ids=[row[0] for row in USAGE])
async def test_a_usage_error_names_options_and_prints_no_other_word(
    kf: ModuleType,
    server: ScriptedLoom,
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    said: str,
) -> None:
    with pytest.raises(SystemExit) as usage:
        await kf.main(argv)
    printed = capsys.readouterr()
    # The whole token, and its claims alone.
    for text in (printed.out, printed.err):
        assert SECRET not in text and SECRET.split(".")[1] not in text
    assert usage.value.code == 2 and printed.err.rstrip().endswith(f"error: {said}")
    assert not server.calls


def test_an_unrecognized_word_is_named_only_when_it_has_the_form_of_an_option(
    kf: ModuleType,
) -> None:
    assert kf.unrecognized(["--curator-api-key", SECRET]) == "--curator-api-key and 1 value"
    assert kf.unrecognized(["--a=1", "--a", "--b-c", "v", "w"]) == "--a, --b-c and 2 values"
    assert kf.unrecognized(["--only"]) == "--only"
    # None of these has the form: each is counted, and none is printed.
    assert kf.unrecognized(["-x", "--Upper", "--9", "--", "--a_b=1", SECRET]) == "6 values"


async def test_a_password_in_the_base_url_reaches_neither_the_file_nor_a_stream(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    held = "http://operator:a-password@example.invalid"
    names = ["--org", ORG, "--team-namespace", TEAM, "--reporter-namespace", OWN]
    refused = "--base-url: not an http or https URL with a host and no user:password@"
    # The client takes no address that holds a `user:password@`, so no call is sent.
    path = tmp_path / "result.json"
    assert await kf.main(["run", *arguments(path, base=held), *names]) == 3
    result = read(path)
    assert result["run"]["base_url"] == BASE
    [found] = stage(result, "preflight")["misses"]
    assert f"{found['what']}: {found['detail']}" == refused
    assert not server.calls

    # A run's deployment is the same one with or without the userinfo.
    passed = tmp_path / "passed.json"
    assert (await run(kf, passed))[0] == 0
    sent = len(server.calls)
    assert await cleanup(kf, passed, base=held) == 3
    assert await cleanup(kf, passed, base="http://operator:a-password@another.invalid") == 3
    printed = capsys.readouterr()
    assert f"--base-url: the run used {BASE}" in printed.err
    assert f"cleanup: refused: {refused}" in printed.err
    assert len(server.calls) == sent
    for text in (path.read_text(), passed.read_text(), printed.out, printed.err):
        assert "a-password" not in text


@pytest.mark.parametrize(
    "changed,said",
    [
        ({"base": ""}, "--base-url: not set"),
        ({"base": "http://another.invalid"}, f"--base-url: the run used {BASE}"),
        ({"base": "http://[::1"}, f"--base-url: the run used {BASE}"),
        # It reads as the run's address, and the client does not take it.
        (
            {"base": " " + BASE},
            "--base-url: not an http or https URL with a host and no user:password@",
        ),
        ({"keys": owners(reviewer="")}, "--reviewer-api-key: not set"),
        ({"keys": owners(reporter="")}, "--reporter-api-key: not set"),
    ],
    ids=[
        "no base URL",
        "another base URL",
        "no URL at all",
        "the run's URL after a space",
        "no reviewer key",
        "no reporter key",
    ],
)
async def test_cleanup_refuses_a_server_or_a_credential_it_was_not_given(
    kf: ModuleType,
    server: ScriptedLoom,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    changed: dict[str, Any],
    said: str,
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    sent = len(server.calls)
    # What the SDK would use in place of an input left empty.
    monkeypatch.setenv("LOOM_BASE_URL", BASE)
    monkeypatch.setenv("LOOM_API_KEY", tokens()["reviewer"])
    capsys.readouterr()
    assert await cleanup(kf, path, **changed) == 3
    assert f"cleanup: refused: {said}" in capsys.readouterr().err
    assert len(server.calls) == sent and read(path)["cleanup"] == "not_run"


async def test_cleanup_fails_when_a_namespace_the_run_registered_is_absent(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "result.json"
    await run(kf, path)
    # A deployment that answers at the run's address and does not hold its namespaces.
    server.state["namespaces"].clear()
    assert await cleanup(kf, path) == 1
    record = read(path)
    assert (record["cleanup"], record["erasures"], record["remains"]) == ("failed", [], [])
    assert not server.ops("erasure.request")
    said = capsys.readouterr().err
    assert all(f"{name}: absent, though the run registered it" in said for name in (TEAM, OWN))


async def test_a_result_file_that_holds_a_run_is_not_replaced(
    kf: ModuleType, server: ScriptedLoom, tmp_path: Path
) -> None:
    path = tmp_path / "result.json"
    # A run that stopped in preflight registered nothing: its file may be replaced.
    code, _ = await run(kf, path, tokens(curator=token(CURATOR, [TEAM], ["admin"])))
    assert code == 3
    code, held = await run(kf, path)
    assert code == 0
    sent = len(server.calls)
    code, after = await run(kf, path)
    assert code == 3 and after == held and len(server.calls) == sent


# ---- the fixture -------------------------------------------------------------------------


def test_the_fixture_is_in_the_source_distribution(kf: ModuleType) -> None:
    project = tomllib.loads((ROOT / "sdk/python/pyproject.toml").read_text())
    assert "/examples" in project["tool"]["hatch"]["build"]["targets"]["sdist"]["include"]
    assert kf.FIXTURE == ROOT / "sdk/python/examples/knowledge_factory_fixture"
    listed = [*kf.FIXTURE_FILES]
    for path in siblings():
        listed += getattr(load_example(path.name), "FIXTURE_FILES", ())
    assert len(listed) == len(set(listed))
    shipped = {p.relative_to(kf.FIXTURE).as_posix() for p in kf.FIXTURE.rglob("*") if p.is_file()}
    assert shipped == set(listed)


def test_every_example_module_is_in_the_source_distribution() -> None:
    project = tomllib.loads((ROOT / "sdk/python/pyproject.toml").read_text())
    build = project["tool"]["hatch"]["build"]
    assert "/examples" in build["targets"]["sdist"]["include"]
    # No exclude at all: one is matched as an ignore file's line, which this test cannot
    # reproduce. The build's own listing is the check once an exclude is needed.
    assert "exclude" not in build and "exclude" not in build["targets"]["sdist"]


def test_the_fixture_definition_has_no_null_field(kf: ModuleType) -> None:
    fixture, found = kf.load_fixture()
    assert not found

    def nulls(value: Any) -> bool:
        if isinstance(value, dict):
            return any(nulls(item) for item in value.values())
        if isinstance(value, list):
            return any(nulls(item) for item in value)
        return value is None

    curation = fixture["curation.json"]
    for value in (fixture["definition.json"], curation["candidate"], curation["amended"]):
        assert set(value) == {"term", "aliases", "body", "source_column"} and not nulls(value)
    assert fixture["definition.json"]["source_column"] not in fixture["numbers/week-1.json"]
    assert curation["amended"]["source_column"] in fixture["numbers/week-2.json"]
    assert curation["supporting_sentence"] in fixture["data-dictionary.md"]


async def test_the_fixture_definition_promotes(kf: ModuleType) -> None:
    fixture, _ = kf.load_fixture()
    curation = fixture["curation.json"]
    for value in (fixture["definition.json"], curation["candidate"], curation["amended"]):
        assert value["term"] == "active account"
        assert await detect_level(json.dumps(value)) in ("", "low")
