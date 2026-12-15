"""code.review_brief lists the runs linked to its PR that the caller reads, with their
summaries, requirement coverage, checks and decisions, on merged and open briefs alike.
The rationale cites their decisions as `run_rows`, deduplicated against its path rows and
among themselves, and neither its verdict nor a token budget reads them; the reading
order's steps carry path rows only. The runs are read beside the rationale and the reading
order; a narrowed token, an unreadable run, an unread repository registry and a failed
read add nothing."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

import server.code.app.review_brief as h
import server.code.app.review_brief_reading as reading
from server.code.api.models_review import CodeReviewBriefInput
from server.code.app import run_links
from server.code.app.index import review_brief as rb
from server.code.domain.index import repos
from server.identity.domain.read_scope import ReadFilters, read_filters_bound
from server.observability import degradations
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings import settings
from server.tasks.app import linked_runs
from server.transport.arg_check import response_body
from tests.unit.principals import acting_as, principal
from tests.unit.test_linked_runs import Reads, _head, _link

ORG, NS = "acme", "code-widgets"
REPO_ID = "0a1b2c3d4e"
OP = OPERATIONS_BY_NAME["code.review_brief"]
HEAD = "f" * 40


def _payload(**over: Any) -> dict[str, Any]:
    return {
        "v": rb.PAYLOAD_VERSION,
        "pr_number": 7,
        "merge_sha": "ab" * 20,
        "built_at": "2026-01-01T00:00:00Z",
        "sections": {
            "paths": rb.section(rb.SERVED, verdict="src", rows=[{"path": "src/a.py"}]),
            "symbols": rb.section(rb.SERVED, verdict="touched", rows=[]),
        },
        **over,
    }


class _Repo:
    def __init__(self, payload: dict[str, Any]) -> None:
        self.payload = payload

    async def review_brief(self, org: str, ns: str, **kw: Any) -> dict[str, Any]:
        return {"payload": json.dumps(self.payload)}

    # the reading order's call graph: no definition read, so the steps go in file order
    async def functions_for_paths(self, *a: Any, **kw: Any) -> list[dict[str, Any]]:
        return []

    async def call_edges_among(self, *a: Any, **kw: Any) -> list[dict[str, str]]:
        return []


def _path_row(key: str) -> dict[str, Any]:
    return {
        "memory_key": key,
        "tags": ["decision"],
        "pinned": False,
        "code_state": "",
        "line": f"- {key} [decision]: Keep it simple.",
        "text": "Keep it simple.",
        "found_on": ["src/a.py"],
    }


def _decision(key: str, ns: str, run_id: str, **over: Any) -> dict[str, Any]:
    return {
        "memory_key": key,
        "namespace": ns,
        "scenario": f"How to {key}",
        "outcome": "chose A",
        "run_id": run_id,
        **over,
    }


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """A stored brief of PR 7 in a namespace whose trunk is itself, one decision on its
    file (`design/a`), and runs `r1` (in `team`) and `r2` (in `ops`) linked to the PR."""
    from server.code.app import memory_links
    from server.memory.app import code_plane_reads

    state: dict[str, Any] = {"repo": _Repo(_payload()), "path_rows": [_path_row("design/a")]}
    monkeypatch.setattr(h, "require_code_intel", lambda: None)
    monkeypatch.setattr(h, "resolve_code_identity", lambda o, n: (ORG, NS))
    monkeypatch.setattr(h, "schedule_code_trace", lambda **kw: None)
    monkeypatch.setattr(h, "set_code_span_attributes", lambda **kw: None)
    monkeypatch.setattr(h, "CodeRepo", lambda: state["repo"])
    monkeypatch.setattr(run_links, "namespace_repo_tag", lambda o, n: f"repo:{REPO_ID}")
    monkeypatch.setattr(memory_links, "trunk_namespace", lambda org, ns: NS)

    async def _no_conventions(op: str, body: dict[str, Any]) -> dict[str, Any]:
        return {"rules": []}

    monkeypatch.setattr(h, "call_code_op", _no_conventions)
    monkeypatch.setattr(reading, "_CONVENTIONS_RUNNING", {})

    async def _paths(org: str, trunk: str, paths: Any, **kw: Any) -> Any:
        return code_plane_reads.DecisionRows(state["path_rows"], [])

    monkeypatch.setattr(code_plane_reads, "decisions_for_paths", _paths)
    state["reads"] = Reads(monkeypatch, [_head("team", "r1", 0), _head("ops", "r2", 1)])
    decisions = {
        "r1": [_decision("deploy/order", "team", "r1"), _decision("deploy/flag", "team", "r1")],
        "r2": [_decision("deploy/order", "ops", "r2")],
    }

    async def _decisions(org: str, ns: str, run_ids: list[str], *, per_run: int) -> Any:
        return {rid: decisions.get(rid, [])[:per_run] for rid in run_ids}

    monkeypatch.setattr(linked_runs, "decisions_for_runs", _decisions)
    state["links"] = [_link(7, "team", "r1"), _link(7, "ops", "r2")]
    state["link_reads"] = []

    async def _for_prs(org: str, repo_id: str, prs: Any) -> list[dict[str, Any]]:
        state["link_reads"].append((org, repo_id, list(prs)))
        if "links" in state.get("fail", ()):
            raise RuntimeError("links down")
        return [link for link in state["links"] if link["pr_number"] in set(prs)]

    monkeypatch.setattr(run_links, "for_prs", _for_prs)
    degradations.begin()
    return state


async def _brief(**inp: Any) -> tuple[Any, dict[str, Any]]:
    out = await h.handle_code_review_brief(CodeReviewBriefInput(pr_number=7, **inp))
    return out, response_body(OP, {}, out)


@pytest.mark.asyncio
@pytest.mark.parametrize("is_open", [False, True])
async def test_merged_and_open_briefs_list_runs_with_checks_and_coverage(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch, is_open: bool
) -> None:
    if is_open:
        wired["repo"] = _Repo(_payload(overlay=True, head_sha=HEAD, merge_sha=""))

        async def _head_of(*a: Any) -> tuple[str, str]:
            return HEAD, ""

        monkeypatch.setattr(h, "_open_head", _head_of)
    out, body = await _brief(open=is_open)
    assert out.source == "precomputed"
    assert [r["run_id"] for r in body["runs"]] == ["r1", "r2"]  # by start
    assert wired["link_reads"] == [(ORG, REPO_ID, [7])]
    first = body["runs"][0]
    assert first["summary"] == {"done": "Shipped", "dropped": []}
    assert first["requirements"] == [
        {"id": "R1", "covered": True, "text": "It ships"},
        {"id": "R2", "covered": False, "text": "It is tested"},
    ]
    assert [(c["name"], c["latest"]) for c in first["checks"]] == [("pytest", "pass")]
    assert [d["memory_key"] for d in first["decisions"]] == ["deploy/order", "deploy/flag"]
    assert (first["pr_number"], first["outcome"], first["goal"]) == (
        7,
        "completed",
        "Ship the widget",
    )


@pytest.mark.asyncio
async def test_run_rows_cite_each_runs_decisions_once_and_leave_the_verdict_alone(
    wired: dict[str, Any],
) -> None:
    before, _ = await _brief(tier="standard")
    rationale = before.sections["rationale"]
    assert rationale["run_rows"] == [
        {
            "memory_key": "deploy/order",
            "namespace": "team",
            "kind": "decision",
            "line": "How to deploy/order -> chose A",
            "via": "run",
            "run_id": "r1",
        },
        {
            "memory_key": "deploy/flag",
            "namespace": "team",
            "kind": "decision",
            "line": "How to deploy/flag -> chose A",
            "via": "run",
            "run_id": "r1",
        },
        # the same key in another namespace is another decision
        {
            "memory_key": "deploy/order",
            "namespace": "ops",
            "kind": "decision",
            "line": "How to deploy/order -> chose A",
            "via": "run",
            "run_id": "r2",
        },
    ]
    # a decision of a run in the trunk that a path row already cites is not cited twice
    wired["path_rows"] = [_path_row("design/a"), _path_row("deploy/order")]
    wired["links"] = [_link(7, NS, "r1")]
    wired["reads"].heads = [_head(NS, "r1")]
    deduped, _ = await _brief()
    cited = deduped.sections["rationale"]
    assert [r["memory_key"] for r in cited["rows"]] == ["design/a", "deploy/order"]
    assert [(r["namespace"], r["memory_key"]) for r in cited["run_rows"]] == [(NS, "deploy/flag")]

    # no run: the same rationale verdict and brief verdict
    wired["path_rows"] = [_path_row("design/a")]
    wired["links"] = []
    alone, _ = await _brief()
    assert alone.sections["rationale"]["run_rows"] == []
    assert alone.sections["rationale"]["verdict"] == rationale["verdict"]
    assert (alone.verdict, alone.verdict_causes) == (before.verdict, before.verdict_causes)
    assert alone.sections["rationale"]["rows"] == rationale["rows"]


@pytest.mark.asyncio
async def test_a_token_budget_neither_counts_nor_cuts_the_run_rows(wired: dict[str, Any]) -> None:
    full, _ = await _brief()
    budget = full.tokens_used - 1
    linked, _ = await _brief(token_budget=budget)
    assert any(sec.get("truncated") for sec in linked.sections.values())
    assert linked.sections["rationale"]["run_rows"] == full.sections["rationale"]["run_rows"]
    assert len(linked.sections["rationale"]["run_rows"]) == 3
    wired["links"] = []
    alone, _ = await _brief(token_budget=budget)
    assert linked.tokens_used == alone.tokens_used <= budget


@pytest.mark.asyncio
async def test_a_decision_the_budget_trims_from_rows_is_cited_as_a_run_row(
    wired: dict[str, Any],
) -> None:
    wired["path_rows"] = [_path_row("deploy/order")]
    wired["links"] = [_link(7, NS, "r1")]
    wired["reads"].heads = [_head(NS, "r1")]
    served, _ = await _brief()
    cited = served.sections["rationale"]
    assert [r["memory_key"] for r in cited["rows"]] == ["deploy/order"]
    assert [r["memory_key"] for r in cited["run_rows"]] == ["deploy/flag"]
    trimmed, _ = await _brief(token_budget=1)
    cited = trimmed.sections["rationale"]
    assert cited["rows"] == [] and cited["truncated"]
    assert [(r["namespace"], r["memory_key"]) for r in cited["run_rows"]] == [
        (NS, "deploy/order"),
        (NS, "deploy/flag"),
    ]


@pytest.mark.asyncio
async def test_reading_steps_carry_path_rows_and_the_runs_decisions_stay_in_run_rows(
    wired: dict[str, Any],
) -> None:
    payload = _payload()
    symbol = {"qualified_name": "a", "path": "src/a.py", "start_line": 1, "tier": "treesitter"}
    payload["sections"]["symbols"] = rb.section(rb.SERVED, verdict="touched", rows=[symbol])
    wired["repo"] = _Repo(payload)
    wired["path_rows"][0]["found_on"] = ["src/a.py"]
    out, _ = await _brief(order="reading")
    steps = out.sections["symbols"]["steps"]
    assert [s["path"] for s in steps] == ["src/a.py"]
    assert [(d["memory_key"], d["via"]) for s in steps for d in s["decisions"]] == [
        ("design/a", "path")
    ]
    assert [r["via"] for r in out.sections["rationale"]["run_rows"]] == ["run"] * 3


@pytest.mark.asyncio
async def test_run_rows_stop_at_the_rationale_row_cap(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "code_review_brief_rationale_rows", 2)
    out, _ = await _brief()
    assert [(r["namespace"], r["memory_key"]) for r in out.sections["rationale"]["run_rows"]] == [
        ("team", "deploy/order"),
        ("team", "deploy/flag"),
    ]


@pytest.mark.asyncio
async def test_a_tier_without_rationale_lists_runs_and_cites_none(wired: dict[str, Any]) -> None:
    out, body = await _brief(tier="trivial")
    assert "rationale" not in out.sections
    assert [r["run_id"] for r in body["runs"]] == ["r1", "r2"]


@pytest.mark.asyncio
async def test_an_unreadable_run_adds_nothing(wired: dict[str, Any]) -> None:
    wired["reads"].readable = {"ops": False}
    out, body = await _brief()
    assert [r["run_id"] for r in body["runs"]] == ["r1"]
    assert {r["run_id"] for r in out.sections["rationale"]["run_rows"]} == {"r1"}
    assert "ops" not in json.dumps(body)


@pytest.mark.asyncio
async def test_a_narrowed_token_gets_no_runs_and_no_run_rows(wired: dict[str, Any]) -> None:
    auth = principal("viewer", org=ORG, namespaces=(NS, "team", "ops"))
    with acting_as(auth), read_filters_bound(auth, ReadFilters("own_user", "u1", None)):
        out, body = await _brief()
    assert body["runs"] == [] and out.sections["rationale"]["run_rows"] == []
    assert wired["link_reads"] == []


@pytest.mark.asyncio
async def test_a_failed_link_read_serves_the_brief_without_runs(wired: dict[str, Any]) -> None:
    wired["fail"] = {"links"}
    out, body = await _brief()
    assert out.source == "precomputed" and body["runs"] == []
    assert out.sections["rationale"]["run_rows"] == []
    assert any("runs_unread" in note for note in degradations.current())
    assert out.complete is False


@pytest.mark.asyncio
async def test_an_unread_repository_registry_is_a_failed_read(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # `namespace_repo_tag` answers '' while the registry is unread, as for no repository
    monkeypatch.setattr(repos, "_registry_loaded", False)
    out, body = await _brief()
    assert body["runs"] == [] and wired["link_reads"] == []
    assert "code.review_brief: runs_unread" in " ".join(degradations.current())
    assert out.complete is False


@pytest.mark.asyncio
async def test_no_brief_lists_no_runs(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _missing(*a: Any, **kw: Any) -> Any:
        return h._Served(None, "missing")

    monkeypatch.setattr(h, "_payload_for", _missing)
    out, body = await _brief()
    assert out.source == "missing" and body["runs"] == []
    assert wired["link_reads"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("order", ["stored", "reading"])
async def test_the_runs_are_read_beside_the_rationale(
    wired: dict[str, Any], monkeypatch: pytest.MonkeyPatch, order: str
) -> None:
    """The link read waits for the rationale read to start and the rationale read for the
    link read: read one after the other, neither would finish."""
    from server.memory.app import code_plane_reads

    started = {"links": asyncio.Event(), "rationale": asyncio.Event()}
    for_prs, paths = run_links.for_prs, code_plane_reads.decisions_for_paths

    async def _links(*a: Any) -> Any:
        started["links"].set()
        await started["rationale"].wait()
        return await for_prs(*a)

    async def _rationale(*a: Any, **kw: Any) -> Any:
        started["rationale"].set()
        await started["links"].wait()
        return await paths(*a, **kw)

    monkeypatch.setattr(run_links, "for_prs", _links)
    monkeypatch.setattr(code_plane_reads, "decisions_for_paths", _rationale)
    out, body = await asyncio.wait_for(_brief(order=order), timeout=10)
    assert [r["run_id"] for r in body["runs"]] == ["r1", "r2"]
    assert out.sections["rationale"]["run_rows"]
