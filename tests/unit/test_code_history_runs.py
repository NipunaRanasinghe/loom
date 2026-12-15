"""code.history rows list the runs linked to their PR that the caller reads: one link read
and one run read for the page, in the summary form, on path, symbol and number lookups. A
narrowed token reads no link and gets none; an unreadable run leaves no trace on the row;
a failed read, an unread repository registry included, serves the rows without runs and
says so."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

import server.code.app.history as number_history
import server.code.app.symbol.history as hs
from server.code.api.models_history import CodeHistoryInput
from server.code.app import run_links
from server.code.domain.index import repos
from server.identity.domain.read_scope import ReadFilters, read_filters_bound
from server.observability import degradations
from tests.unit.principals import acting_as, principal
from tests.unit.test_linked_runs import Reads, _head, _link

ORG, NS, PATH = "acme", "code-widgets", "src/widgets.py"
REPO_ID = "0a1b2c3d4e"
T = datetime(2030, 3, 1, 12, 0, 0)
# The keys of a run on a history row: no summary, requirements, checks or decisions.
SUMMARY_FORM = {
    "run_id",
    "namespace",
    "pr_number",
    "agent",
    "client",
    "started_by",
    "started_at",
    "outcome",
    "presence_only",
    "link_source",
    "goal",
}


class _Repo:
    async def pr_history_for(self, org: str, ns: str, **kw: Any) -> list[dict[str, Any]]:
        return [
            {"pr_number": n, "title": f"PR {n}", "author": "x", "merged_at": T, "labels": []}
            for n in (30, 20)
        ]


class _Links:
    """`for_prs` over fixed link rows, each call recorded."""

    def __init__(self, links: list[dict[str, Any]], *, fail: bool = False) -> None:
        self.links = links
        self.fail = fail
        self.calls: list[tuple[str, str, list[int]]] = []

    async def __call__(self, org: str, repo_id: str, prs: Any) -> list[dict[str, Any]]:
        self.calls.append((org, repo_id, list(prs)))
        if self.fail:
            raise RuntimeError("links down")
        return [link for link in self.links if link["pr_number"] in set(prs)]


async def _numbers(repo: Any, org: str, ns: str, numbers: list[int], **kw: Any) -> Any:
    rows = [{"pr_number": n, "title": f"PR {n}", "files": [PATH]} for n in numbers]
    return {"prs": rows, "items": []}


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    monkeypatch.setattr(hs, "CodeRepo", _Repo)
    monkeypatch.setattr(number_history, "history_for_numbers", _numbers)
    monkeypatch.setattr(hs, "require_code_intel", lambda: None)
    monkeypatch.setattr(hs, "resolve_code_identity", lambda o, n: (ORG, NS))
    monkeypatch.setattr(hs, "schedule_code_trace", lambda **kw: None)
    monkeypatch.setattr(run_links, "namespace_repo_tag", lambda o, n: f"repo:{REPO_ID}")
    degradations.begin()
    return monkeypatch


def _links(monkeypatch: pytest.MonkeyPatch, *links: dict[str, Any], fail: bool = False) -> _Links:
    fake = _Links(list(links), fail=fail)
    monkeypatch.setattr(run_links, "for_prs", fake)
    return fake


async def _history(**inp: Any) -> list[dict[str, Any]]:
    return (await hs.handle_code_history(CodeHistoryInput(reviews_per_pr=0, **inp))).prs


def _runs(rows: list[dict[str, Any]]) -> dict[int, list[str]]:
    return {r["pr_number"]: [v["run_id"] for v in r["runs"]] for r in rows}


@pytest.mark.asyncio
async def test_path_symbol_and_number_lookups_each_list_the_runs_of_their_prs(
    wired: pytest.MonkeyPatch,
) -> None:
    Reads(wired, [_head("team", "r1", 1), _head("team", "r2", 0), _head("team", "r3")])
    links = _links(wired, _link(20, "team", "r1"), _link(20, "team", "r2"), _link(30, "team", "r3"))

    # Each PR's runs ordered by start, from one link read for the page.
    assert _runs(await _history(path=PATH)) == {30: ["r3"], 20: ["r2", "r1"]}
    assert links.calls == [(ORG, REPO_ID, [30, 20])]

    async def _seeds(*a: Any, **k: Any) -> list[dict[str, Any]]:
        return [{"path": PATH}]

    wired.setattr(hs, "_resolve_symbols", _seeds)
    assert _runs(await _history(name="Widget.make")) == {30: ["r3"], 20: ["r2", "r1"]}
    assert _runs(await _history(numbers=[20])) == {20: ["r2", "r1"]}


@pytest.mark.asyncio
async def test_a_run_the_caller_cannot_read_leaves_the_row_as_if_unlinked(
    wired: pytest.MonkeyPatch,
) -> None:
    Reads(wired, [_head("private", "r9")], readable={"private": False})
    _links(wired, _link(20, "private", "r9"))
    hidden = await _history(path=PATH)
    _links(wired)
    assert hidden == await _history(path=PATH)
    assert all(r["runs"] == [] for r in hidden)


@pytest.mark.asyncio
async def test_a_narrowed_token_reads_no_link_and_lists_no_run(wired: pytest.MonkeyPatch) -> None:
    Reads(wired, [_head("team", "r1")])
    links = _links(wired, _link(20, "team", "r1"))
    auth = principal("viewer", org=ORG, namespaces=(NS, "team"))
    with acting_as(auth), read_filters_bound(auth, ReadFilters("own_user", "u1", None)):
        rows = await _history(path=PATH)
        numbered = await _history(numbers=[20])
    assert [r["runs"] for r in rows] == [[], []]
    assert all(r["runs"] == [] for r in numbered)
    assert links.calls == []


@pytest.mark.asyncio
async def test_a_failed_link_read_serves_the_rows_without_runs(wired: pytest.MonkeyPatch) -> None:
    Reads(wired, [_head("team", "r1")])
    _links(wired, _link(20, "team", "r1"), fail=True)
    rows = await _history(path=PATH)
    assert [r["pr_number"] for r in rows] == [30, 20]
    assert all(r["runs"] == [] for r in rows)
    assert any("runs_unread" in note for note in degradations.current())


@pytest.mark.asyncio
async def test_an_unread_repository_registry_is_a_failed_read(wired: pytest.MonkeyPatch) -> None:
    # `namespace_repo_tag` answers '' while the registry is unread, as for no repository
    wired.setattr(repos, "_registry_loaded", False)
    links = _links(wired, _link(20, "team", "r1"))
    rows = await _history(path=PATH)
    numbered = await _history(numbers=[20])
    assert all(r["runs"] == [] for r in [*rows, *numbered]) and links.calls == []
    assert "code.history: runs_unread" in " ".join(degradations.current())


@pytest.mark.asyncio
async def test_a_namespace_with_no_repository_reads_no_link(wired: pytest.MonkeyPatch) -> None:
    wired.setattr(run_links, "namespace_repo_tag", lambda o, n: "")
    links = _links(wired, _link(20, "team", "r1"))
    rows = await _history(path=PATH)
    assert all(r["runs"] == [] for r in rows) and links.calls == []


@pytest.mark.asyncio
async def test_a_run_on_a_row_carries_the_summary_form_only(wired: pytest.MonkeyPatch) -> None:
    reads = Reads(wired, [_head("team", "r1")])
    _links(wired, _link(20, "team", "r1"))
    rows = await _history(path=PATH)
    (run,) = next(r for r in rows if r["pr_number"] == 20)["runs"]
    assert set(run) == SUMMARY_FORM
    assert run == {
        "run_id": "r1",
        "namespace": "team",
        "pr_number": 20,
        "agent": "claude",
        "client": "claude-code",
        "started_by": "human:ana@x.io",
        "started_at": "2030-03-01T12:00:00.000Z",
        "outcome": "completed",
        "presence_only": False,
        "link_source": "branch",
        "goal": "Ship the widget",
    }
    # no decisions are read for a history row
    assert reads.decision_reads == []
