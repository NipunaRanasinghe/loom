"""PR history rows and review briefs list the runs linked to their PR, against a live
ClickHouse: `acme/widgets` is registered under a fresh org; a run in an agent namespace,
begun in that repository with two requirements, reports a passing check that covers one,
records a decision that names no file, and names a merged PR and an open one. The merged
PR is in the PR ledger and has a stored brief, the open one a stored brief of its head.

`code.history` by path lists the run on the merged PR's row; both briefs list it with its
checks and an uncovered requirement, and the merged brief's rationale cites its decision
in `run_rows`. A caller who reads the code namespace but not the run's gets no run and
nothing of its text. Handlers run in this process; skips without LOOM_CH_HOST."""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from tests.integration._eventually import eventually
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

REMOTE = "https://github.com/acme/widgets.git"
PATH = "src/widgets.py"
MERGED, OPEN = 812, 813
HEAD = "e" * 40


@pytest.fixture
async def widgets(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[dict[str, Any]]:
    """`acme/widgets` registered under a fresh org with its trunk code namespace (no git
    mirror), and the namespace a run of it works in."""
    from server.code.domain.index.repos import RepoConfig, set_registry_repos
    from server.core.ch import get_client
    from server.settings import settings

    await get_client().connect()
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    org = unique_org("linked-runs")
    trunk, mem = f"code-widgets-{uuid.uuid4().hex[:6]}", f"agent-{uuid.uuid4().hex[:6]}"
    entry = RepoConfig(
        org=org,
        namespace=trunk,
        repo="acme/widgets",
        git_dir="",
        git_remote=REMOTE,
        git_branch="main",
        path_prefixes=("",),
        github_token="",
        source="registry",
    )
    set_registry_repos([entry], frozenset())
    yield {"org": org, "trunk": trunk, "mem": mem, "nonce": f"nonce-{uuid.uuid4().hex}"}
    set_registry_repos([], frozenset())


async def _linked_run(w: dict[str, Any]) -> str:
    """A run of the repository with requirements R1 and R2, a passing pytest that covers
    R1, a decision naming no file, and links to the merged and the open PR."""
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record
    from server.tasks.api.models_run import RunBeginInput, RunProgressInput
    from server.tasks.app.run import handle_run_begin
    from server.tasks.app.run_progress import handle_run_progress

    run_id = f"run-{uuid.uuid4().hex[:8]}"
    await handle_run_begin(
        RunBeginInput(
            org=w["org"],
            namespace=w["mem"],
            agent="claude",
            goal=f"Fix the widget export {w['nonce']}",
            run_id=run_id,
            repo=REMOTE,
            branch="feat/export",
            requirements=[
                {"id": "R1", "text": "Exports keep their order"},
                {"id": "R2", "text": "Exports are tested"},
            ],
        )
    )
    for pr in (MERGED, OPEN):
        out = await handle_run_progress(
            RunProgressInput(
                org=w["org"],
                namespace=w["mem"],
                run_id=run_id,
                pr_number=pr,
                checks=[{"name": "pytest", "result": "pass", "requirement": "R1"}]
                if pr == MERGED
                else [],
            )
        )
        assert out.skipped == [], out.skipped
    await handle_decision_record(
        DecisionRecordInput(
            org=w["org"],
            namespace=w["mem"],
            agent="claude",
            run_id=run_id,
            category="design",
            scenario="Which order does the export keep",
            reasoning=f"Readers diff exports line by line {w['nonce']}",
            outcome=f"Keep the insertion order {w['nonce']}",
        )
    )
    return run_id


async def _ledger_and_briefs(w: dict[str, Any]) -> None:
    """The merged PR in the ledger with its stored brief, and a stored brief of the open
    PR's head."""
    from server.code.app.index import review_brief as rb
    from server.code.app.index.review_brief_build import brief_row
    from server.code.store.index import CodeRepo
    from server.code.store.index.rows import pr_history_row

    merged_at = datetime.now(UTC).replace(microsecond=0, tzinfo=None) - timedelta(hours=1)
    repo = CodeRepo()
    await repo.insert_rows(
        "code_pr_history",
        [
            pr_history_row(
                org=w["org"],
                namespace=w["trunk"],
                pr_number=MERGED,
                title="Keep the export's order",
                body_excerpt="",
                author="dana",
                files=[PATH],
                target_branch="main",
                head_ref="feat/export",
                opened_at=merged_at - timedelta(hours=2),
                merged_at=merged_at,
                merge_commit_sha="a" * 40,
            )
        ],
    )

    def payload(pr: int, **over: Any) -> dict[str, Any]:
        return {
            "v": rb.PAYLOAD_VERSION,
            "pr_number": pr,
            "built_at": "2026-01-01T00:00:00Z",
            "sections": {
                "paths": rb.section(
                    rb.SERVED, verdict="src", rows=[{"path": PATH, "class": "src"}]
                ),
                "symbols": rb.section(rb.SERVED, verdict="touched", rows=[]),
            },
            **over,
        }

    await repo.insert_rows(
        "code_review_briefs",
        [
            brief_row(w["org"], w["trunk"], payload(MERGED, merge_sha="a" * 40)),
            brief_row(
                w["org"], w["trunk"], payload(OPEN, merge_sha=HEAD, overlay=True, head_sha=HEAD)
            ),
        ],
    )


@contextmanager
def _reading(w: dict[str, Any], *namespaces: str) -> Iterator[None]:
    """Calls made as a person who reads `namespaces` of the org."""
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    set_current_auth(
        AuthInfo(
            subject="reviewer@example.com",
            org=w["org"],
            namespaces=namespaces,
            roles=(Role.VIEWER,),
            is_service_account=False,
        )
    )
    try:
        yield
    finally:
        set_current_auth(None)


async def _brief(w: dict[str, Any], pr: int, **inp: Any) -> dict[str, Any]:
    from server.code.api.models_review import CodeReviewBriefInput
    from server.code.app.review_brief import handle_code_review_brief
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport.arg_check import response_body

    out = await handle_code_review_brief(
        CodeReviewBriefInput(org=w["org"], namespace=w["trunk"], pr_number=pr, **inp)
    )
    return response_body(OPERATIONS_BY_NAME["code.review_brief"], {}, out)


async def _history(w: dict[str, Any]) -> list[dict[str, Any]]:
    from server.code.api.models_history import CodeHistoryInput
    from server.code.app.symbol.history import handle_code_history

    out = await handle_code_history(
        CodeHistoryInput(org=w["org"], namespace=w["trunk"], path=PATH, reviews_per_pr=0)
    )
    return out.prs


def _open(w: dict[str, Any]) -> dict[str, Any]:
    """The open PR's head as a CI job posts it: the brief is read by that head."""
    diff = (
        f"diff --git a/{PATH} b/{PATH}\n--- a/{PATH}\n+++ b/{PATH}\n@@ -1 +1 @@\n-x = 1\n+x = 2\n"
    )
    return {"open": True, "pr_head_sha": HEAD, "pr_diff": diff}


async def test_history_and_briefs_list_the_linked_run_with_its_evidence(
    widgets: dict[str, Any],
) -> None:
    w = widgets
    run_id = await _linked_run(w)
    await _ledger_and_briefs(w)

    rows = await _history(w)
    (row,) = [r for r in rows if r["pr_number"] == MERGED]
    (listed,) = row["runs"]
    assert (listed["run_id"], listed["namespace"], listed["link_source"]) == (
        run_id,
        w["mem"],
        "explicit",
    )
    assert listed["goal"].startswith("Fix the widget export")
    assert not {"summary", "requirements", "checks", "decisions"} & set(listed)

    async def decided() -> dict[str, Any] | None:
        body = await _brief(w, MERGED)
        return body if body["sections"]["rationale"]["run_rows"] else None

    merged = await eventually(decided, description="the run's decision in run_rows")
    (run,) = merged["runs"]
    assert run["run_id"] == run_id and run["pr_number"] == MERGED
    assert [(c["name"], c["latest"]) for c in run["checks"]] == [("pytest", "pass")]
    assert [(r["id"], r["covered"]) for r in run["requirements"]] == [("R1", True), ("R2", False)]
    # FR-2.7: a decision that names no file reaches the brief through its run
    (cited,) = merged["sections"]["rationale"]["run_rows"]
    assert cited["via"] == "run" and cited["run_id"] == run_id and cited["namespace"] == w["mem"]
    assert cited["line"].startswith("Which order does the export keep -> Keep the insertion order")
    assert [d["memory_key"] for d in run["decisions"]] == [cited["memory_key"]]

    # the open PR's link is no merged PR's: its brief lists the run all the same
    opened = await _brief(w, OPEN, **_open(w))
    assert opened["source"] == "precomputed" and opened["overlay"] is True
    (run,) = opened["runs"]
    assert (run["run_id"], run["pr_number"]) == (run_id, OPEN)
    assert [(c["name"], c["latest"]) for c in run["checks"]] == [("pytest", "pass")]
    assert [(r["id"], r["covered"]) for r in run["requirements"]] == [("R1", True), ("R2", False)]


async def test_a_caller_who_cannot_read_the_run_gets_none_of_it(widgets: dict[str, Any]) -> None:
    from server.observability import degradations

    w = widgets
    await _linked_run(w)
    await _ledger_and_briefs(w)
    degradations.begin()
    with _reading(w, w["trunk"]):
        rows = await _history(w)
        merged = await _brief(w, MERGED)
        opened = await _brief(w, OPEN, **_open(w))
    # left out, not unread
    assert degradations.current() == []
    assert [r["runs"] for r in rows if r["pr_number"] == MERGED] == [[]]
    for body in (merged, opened):
        assert body["source"] == "precomputed" and body["runs"] == []
        assert body["sections"]["rationale"]["run_rows"] == []
    seen = json.dumps([rows, merged, opened], default=str)
    assert w["nonce"] not in seen and w["mem"] not in seen
