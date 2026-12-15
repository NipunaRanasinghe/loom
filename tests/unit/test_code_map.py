"""code.map: the rendered repo map stops at its token budget, is cached per
(org, namespace, prefix, budget, commit) for its TTL, degrades to the include-graph
map when the call-graph read fails, and abstains when no card matches."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import ValidationError

from server.code.api.models_context import CodeContextPackInput, CodeMapInput
from server.code.app import context as hc
from server.core.errors import OverloadedError
from server.settings import Settings, settings
from server.settings.catalog import CodeSettings


def _summary(path: str, in_degree: int = 3) -> dict[str, Any]:
    return {"scope_path": path, "in_degree": in_degree, "pagerank": 0.1, "summary": f"{path} card"}


class _Repo:
    def __init__(
        self,
        summaries: list[dict[str, Any]],
        callers: list[dict[str, Any]] | None = None,
        *,
        callers_fail: bool = False,
    ) -> None:
        self.summaries, self.callers, self.callers_fail = summaries, callers or [], callers_fail
        self.summary_reads: list[tuple[str, str, str]] = []
        self.head = "abc123"
        self.head_reads = 0

    async def top_summaries(
        self, org: str, ns: str, model: str, *, module_prefix: str, limit: int
    ) -> list[dict[str, Any]]:
        self.summary_reads.append((ns, model, module_prefix))
        return [r for r in self.summaries if r["scope_path"].startswith(module_prefix)]

    async def top_files_by_callers(
        self, org: str, ns: str, *, path_prefix: str, limit: int
    ) -> list[dict[str, Any]]:
        if self.callers_fail:
            raise RuntimeError("code_edges unavailable")
        return self.callers

    async def cards_for_paths(
        self, org: str, ns: str, model: str, paths: list[str]
    ) -> dict[str, str]:
        return {p: f"{p} called card" for p in paths}

    async def get_state(self, org: str, ns: str, key: str) -> str:
        assert key == "git_head"
        self.head_reads += 1
        return self.head


@pytest.fixture(autouse=True)
def _isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.code.app import fan_in as code_fan_in
    from server.embedding import embedder

    monkeypatch.setattr(embedder, "get_embedder", lambda: SimpleNamespace(model_name="m1"))

    async def _no_hubs(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
        return []

    # the most-called-symbols section is `top_under`'s subject, not this file's
    monkeypatch.setattr(code_fan_in, "top_under", _no_hubs)


def _rendered(repo: _Repo, prefix: str = "", budget: int = 2000, ns: str = "n") -> Any:
    return asyncio.run(hc._render_map(repo, "o", ns, prefix, budget))  # type: ignore[arg-type]


def _render(repo: _Repo, prefix: str = "", budget: int = 2000, ns: str = "n") -> str:
    return str(_rendered(repo, prefix, budget, ns).text)


def test_the_map_reads_with_the_embedder_model_and_lists_the_hubs() -> None:
    repo = _Repo([_summary("src/a"), _summary("src/b")])
    text = _render(repo)
    assert text.splitlines() == [
        "# Repo map (include-graph and call-graph hubs; per-merge fresh)",
        "- **src/a** (included by 3) — src/a card",
        "- **src/b** (included by 3) — src/b card",
    ]
    assert repo.summary_reads == [("n", "m1", "")]


def test_the_map_stops_before_the_entry_that_would_pass_the_budget() -> None:
    from server.code.app.index.packs import estimate_tokens

    repo = _Repo([_summary(f"src/module_{i:02d}") for i in range(40)])
    budget = 120
    text = _render(repo, budget=budget)
    assert estimate_tokens(text) <= budget
    entries = text.count("\n- **")
    assert 0 < entries < 40
    # the next entry would have crossed the budget
    nxt = f"\n- **src/module_{entries:02d}** (included by 3) — src/module_{entries:02d} card"
    assert estimate_tokens(text + nxt) > budget


def test_a_repeat_inside_the_ttl_is_served_from_the_cache() -> None:
    repo = _Repo([_summary("src/a")])
    first = _render(repo)
    repo.summaries = [_summary("src/changed")]
    assert _render(repo) == first
    assert len(repo.summary_reads) == 1


@pytest.mark.parametrize(
    "other",
    [
        {"prefix": "src/"},
        {"budget": 999},
        {"ns": "other-ns"},
    ],
)
def test_the_cache_key_separates_prefix_budget_and_namespace(other: dict[str, Any]) -> None:
    repo = _Repo([_summary("src/a")])
    _render(repo)
    _render(repo, **other)
    assert len(repo.summary_reads) == 2


def test_an_entry_past_the_ttl_is_rebuilt(monkeypatch: pytest.MonkeyPatch) -> None:
    import time

    repo = _Repo([_summary("src/a")])
    _render(repo)
    real = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real() + hc._MAP_CACHE.ttl_s + 1)
    repo.summaries = [_summary("src/changed")]
    assert "src/changed" in _render(repo)
    assert len(repo.summary_reads) == 2


def test_a_failing_call_graph_read_leaves_the_include_graph_map() -> None:
    repo = _Repo([_summary("src/a")], callers_fail=True)
    assert "- **src/a** (included by 3) — src/a card" in _render(repo)


def test_call_graph_hubs_alternate_with_include_hubs() -> None:
    repo = _Repo([_summary("src/a")], callers=[{"path": "src/hub.py", "callers": 9}])
    lines = _render(repo).splitlines()[1:]
    assert lines == [
        "- **src/a** (included by 3) — src/a card",
        "- **src/hub.py** (called from 9 files) — src/hub.py called card",
    ]


def _handle(monkeypatch: pytest.MonkeyPatch, repo: _Repo, **kw: Any) -> tuple[Any, list[Any]]:
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    monkeypatch.setattr(hc, "CodeRepo", lambda: repo)
    traces: list[dict[str, Any]] = []
    monkeypatch.setattr(hc, "schedule_code_trace", lambda **t: traces.append(t))
    out = asyncio.run(hc.handle_code_map(CodeMapInput(org="o", namespace="n", **kw)))
    return out, traces


def test_the_handler_returns_the_head_it_read_and_a_non_abstaining_trace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out, (trace,) = _handle(monkeypatch, _Repo([_summary("src/a")]))
    assert out.commit_sha == "abc123" and "src/a" in out.map
    assert out.tokens_used > 0
    assert trace["op"] == "code.map" and trace["abstain"] is False


def test_a_prefix_no_card_matches_abstains(monkeypatch: pytest.MonkeyPatch) -> None:
    out, (trace,) = _handle(monkeypatch, _Repo([_summary("src/a")]), module_prefix="docs/")
    assert out.map.splitlines() == [
        "# Repo map (include-graph and call-graph hubs; per-merge fresh)"
    ]
    assert trace["abstain"] is True and trace["returned_ids"] == []


@pytest.mark.parametrize("initial_head", ["abc123", ""])
def test_an_index_advance_rebuilds_a_warm_map(
    monkeypatch: pytest.MonkeyPatch, initial_head: str
) -> None:
    repo = _Repo([_summary("src/a")])
    repo.head = initial_head
    first, _ = _handle(monkeypatch, repo)
    assert first.commit_sha == initial_head and "src/a" in first.map

    repo.head = "def456"
    repo.summaries = [_summary("src/b")]
    second, _ = _handle(monkeypatch, repo)
    assert second.commit_sha == "def456" and "src/b" in second.map
    assert "src/a" not in second.map
    assert len(repo.summary_reads) == 2
    repeated, _ = _handle(monkeypatch, repo)
    assert repeated.map == second.map and repeated.commit_sha == second.commit_sha
    assert len(repo.summary_reads) == 2


def test_a_cache_hit_keeps_its_commit_when_the_index_advances_after_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _Repo([_summary("src/a")])
    first, _ = _handle(monkeypatch, repo)

    async def _advance_after_head(org: str, ns: str, key: str) -> str:
        head = await _Repo.get_state(repo, org, ns, key)
        repo.head = "def456"
        repo.summaries = [_summary("src/b")]
        return head

    monkeypatch.setattr(repo, "get_state", _advance_after_head)
    reads = repo.head_reads
    cached, _ = _handle(monkeypatch, repo)
    assert cached.map == first.map and cached.commit_sha == first.commit_sha
    assert repo.head_reads == reads + 1
    assert len(repo.summary_reads) == 1

    latest, _ = _handle(monkeypatch, repo)
    assert latest.commit_sha == "def456" and "src/b" in latest.map


@pytest.mark.parametrize("advances", [1, 2])
def test_a_head_change_during_render_discards_the_map_and_retries(
    monkeypatch: pytest.MonkeyPatch, advances: int
) -> None:
    repo = _Repo([_summary("src/a")])
    top_summaries = repo.top_summaries

    async def _advancing_summaries(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        rows = await top_summaries(*args, **kwargs)
        if len(repo.summary_reads) <= advances:
            repo.head = f"commit-{len(repo.summary_reads)}"
            repo.summaries = [_summary(f"src/revision-{len(repo.summary_reads)}")]
        return rows

    monkeypatch.setattr(repo, "top_summaries", _advancing_summaries)
    out, _ = _handle(monkeypatch, repo)
    assert out.commit_sha == f"commit-{advances}"
    assert f"src/revision-{advances}" in out.map and "src/a" not in out.map
    assert len(repo.summary_reads) == advances + 1
    assert len(hc._MAP_CACHE) == 1
    repeated, _ = _handle(monkeypatch, repo)
    assert repeated.map == out.map and repeated.commit_sha == out.commit_sha
    assert len(repo.summary_reads) == advances + 1


@pytest.mark.parametrize("attempts", [1, 3, 5])
def test_continuous_index_advances_fail_without_caching_an_unstable_map(
    monkeypatch: pytest.MonkeyPatch,
    attempts: int,
) -> None:
    monkeypatch.setattr(settings, "code_map_render_attempts", attempts)
    repo = _Repo([_summary("src/a")])
    top_summaries = repo.top_summaries

    async def _always_advancing(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        rows = await top_summaries(*args, **kwargs)
        repo.head = f"commit-{len(repo.summary_reads)}"
        repo.summaries = [_summary(repo.head)]
        return rows

    monkeypatch.setattr(repo, "top_summaries", _always_advancing)
    with pytest.raises(OverloadedError, match="index changed") as caught:
        _handle(monkeypatch, repo)
    assert caught.value.status_code == 503
    assert len(repo.summary_reads) == attempts
    assert len(hc._MAP_CACHE) == 0

    monkeypatch.setattr(repo, "top_summaries", top_summaries)
    recovered, _ = _handle(monkeypatch, repo)
    assert recovered.commit_sha == repo.head and repo.head in recovered.map
    assert len(hc._MAP_CACHE) == 1


def test_a_cache_hit_reads_the_head_once_and_does_not_put_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A hit keeps the TTL its build gave it. The miss reads the head for the lookup,
    builds at it, and reads it again after the build (`at_stable_head`)."""
    repo = _Repo([_summary("src/a")])
    puts: list[Any] = []
    put = hc._MAP_CACHE.put
    monkeypatch.setattr(hc._MAP_CACHE, "put", lambda *a, **k: (puts.append(a), put(*a, **k)))
    _render(repo)
    assert len(puts) == 1 and repo.head_reads == 2
    _render(repo)
    assert len(puts) == 1, "a hit is not put again"
    assert repo.head_reads == 3, "a hit reads the head once"


def test_the_overloaded_text_names_the_map(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "code_map_render_attempts", 1)
    repo = _Repo([_summary("src/a")])
    top_summaries = repo.top_summaries

    async def _advancing(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        repo.head = f"commit-{len(repo.summary_reads)}"
        return await top_summaries(*args, **kwargs)

    monkeypatch.setattr(repo, "top_summaries", _advancing)
    with pytest.raises(OverloadedError) as caught:
        _render(repo)
    assert (
        caught.value.message == "Repository index changed while rendering the map; retry shortly."
    )


class _ShippedRepo(_Repo):
    """The store of an entry another Loom instance indexes: the head, the row that names
    an unfinished shipment and the shipment last applied come from one read."""

    unfinished = ""
    applied = "batch-1"

    async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        assert sorted(keys) == ["git_head", "index_shipment", "index_shipment_unfinished"]
        self.head_reads += 1
        return {
            "git_head": {"value": self.head},
            "index_shipment_unfinished": {"value": self.unfinished},
            "index_shipment": {"value": self.applied},
        }


@pytest.fixture
def shipped(monkeypatch: pytest.MonkeyPatch) -> _ShippedRepo:
    entry = {"org": "o", "namespace": "n", "repo": "acme/x", "indexer": "external"}
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
    }.items():
        monkeypatch.setattr(settings, name, value)
    return _ShippedRepo([_summary("src/half")])


def test_a_map_of_a_half_applied_shipment_is_not_the_repaired_indexs_map(
    shipped: _ShippedRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A shipment fails part way, and a complete snapshot of the commit the index is at
    repairs it: the head never moves. The map is cached by the head, so a render over
    the half-applied rows, kept there, would be served for the repaired index. While
    the entry's state names the shipment the map is rendered on every call and not
    kept, and it names no commit: its rows are of two. With no shipment unfinished the
    cache works as it did, and the map names the head."""
    repo = shipped
    repo.unfinished = "batch-2"
    half = _rendered(repo)
    assert "src/half" in half.text and half.commit_sha == "" and len(hc._MAP_CACHE) == 0
    assert "src/half" in _render(repo) and len(repo.summary_reads) == 2  # rendered again

    repo.unfinished, repo.summaries = "", [_summary("src/whole")]  # repaired, at the same head
    repaired = _rendered(repo)
    whole = repaired.text
    assert "src/whole" in whole and "src/half" not in whole and repaired.commit_sha == repo.head
    assert len(hc._MAP_CACHE) == 1 and len(repo.summary_reads) == 3
    assert _render(repo) == whole and len(repo.summary_reads) == 3  # from the cache

    # the next shipment begins: the map kept under the head is not served over its rows
    repo.unfinished, repo.summaries = "batch-3", [_summary("src/next")]
    assert "src/next" in _render(repo) and len(repo.summary_reads) == 4
    assert len(hc._MAP_CACHE) == 0  # that render is not kept, and the kept map is dropped
    out, _ = _handle(monkeypatch, repo)  # the operation's answer leaves the commit unknown
    assert "src/next" in out.map and out.commit_sha == ""


def test_a_map_kept_before_a_shipment_is_not_the_map_after_it(shipped: _ShippedRepo) -> None:
    """A map is kept under the head, then a shipment begins and a complete snapshot of
    the same commit ends it: the head never moves. The kept map is of that commit, so it
    should hold the rows the snapshot leaves, but nothing here relies on it. A render
    that finds the shipment unfinished drops every map kept for the head, of any prefix
    and budget, so the first render after the index is whole reads the rows and is
    kept."""
    repo = shipped
    repo.summaries = [_summary("src/before"), _summary("lib/before")]
    before = _render(repo)
    assert "src/before" in before and "src/before" in _render(repo, prefix="src/")
    assert len(hc._MAP_CACHE) == 2 and len(repo.summary_reads) == 2

    repo.unfinished, repo.summaries = "batch-2", [_summary("src/half")]
    assert "src/half" in _render(repo) and len(hc._MAP_CACHE) == 0  # both are dropped

    repo.unfinished, repo.summaries = "", [_summary("src/whole")]  # whole again, at the same head
    whole = _render(repo)
    assert "src/whole" in whole and "src/before" not in whole and len(repo.summary_reads) == 4
    assert len(hc._MAP_CACHE) == 1 and _render(repo) == whole and len(repo.summary_reads) == 4
    assert "src/whole" in _render(repo, prefix="src/") and len(repo.summary_reads) == 5


def test_a_shipment_that_begins_while_the_map_is_rendered_is_not_kept(
    shipped: _ShippedRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The state names a shipment before its first row of the index is written, so the
    read after the render finds it: the map is served without a commit and not kept,
    and a map kept for the head before is dropped."""
    repo = shipped
    assert "src/half" in _render(repo) and len(hc._MAP_CACHE) == 1  # kept before it began
    top_summaries = repo.top_summaries

    async def begins(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        repo.unfinished = "batch-2"
        return await top_summaries(*args, **kwargs)

    monkeypatch.setattr(repo, "top_summaries", begins)
    across = _rendered(repo, prefix="src/")
    assert "src/half" in across.text and len(hc._MAP_CACHE) == 0
    assert across.commit_sha == ""  # the read after the render found the shipment


def test_a_map_rendered_across_a_whole_shipment_is_rendered_again(
    shipped: _ShippedRepo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A complete snapshot of the head's own commit begins and ends while the map is
    rendered. The state names no shipment before the render nor after it, and the head
    is where it was: only the shipment last applied differs. The map read rows from
    before that snapshot, so it is neither served nor kept: the index advanced, and the
    map is rendered again from the rows the snapshot left."""
    repo = shipped
    top_summaries, ends = repo.top_summaries, ["batch-2"]

    async def applied_meanwhile(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        rows = await top_summaries(*args, **kwargs)  # read before the snapshot's rows
        if ends:
            repo.applied, repo.summaries = ends.pop(), [_summary("src/whole")]
        return rows

    monkeypatch.setattr(repo, "top_summaries", applied_meanwhile)
    whole = _render(repo)
    assert "src/whole" in whole and "src/half" not in whole and len(repo.summary_reads) == 2
    assert len(hc._MAP_CACHE) == 1 and _render(repo) == whole and len(repo.summary_reads) == 2


def test_a_map_kept_before_a_snapshot_no_render_saw_is_not_served_after_it(
    shipped: _ShippedRepo,
) -> None:
    """A map is kept, and a complete snapshot of the same commit is applied to its end
    with no render in between to find it unfinished and drop the map. A kept map names
    the shipment it was rendered under, so the first render after the snapshot reads the
    rows it left and takes the kept map's place."""
    repo = shipped
    assert "src/half" in _render(repo) and len(hc._MAP_CACHE) == 1
    repo.applied, repo.summaries = "batch-2", [_summary("src/whole")]
    whole = _render(repo)
    assert "src/whole" in whole and "src/half" not in whole and len(repo.summary_reads) == 2
    assert _render(repo) == whole and len(repo.summary_reads) == 2 and len(hc._MAP_CACHE) == 1


def test_map_render_attempts_defaults_to_three() -> None:
    assert CodeSettings().code_map_render_attempts == 3


def test_map_render_attempts_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOOM_CODE_MAP_RENDER_ATTEMPTS", "5")
    assert Settings(_env_file=None).code_map_render_attempts == 5  # type: ignore[call-arg]


@pytest.mark.parametrize("attempts", [0, -1])
def test_map_render_attempts_rejects_a_nonpositive_bound(attempts: int) -> None:
    with pytest.raises(ValidationError, match="code_map_render_attempts"):
        CodeSettings(code_map_render_attempts=attempts)


def test_orientation_uses_the_map_cache_and_rebuilds_after_an_index_advance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = _Repo([_summary("src/a")])
    _handle(monkeypatch, repo)

    async def _no_docs(org: str, ns: str, text: str, token_budget: int) -> str:
        return text

    monkeypatch.setattr(hc, "_with_repo_docs", _no_docs)
    request = CodeContextPackInput(org="o", namespace="n")
    first = asyncio.run(hc.handle_code_context_pack(request))
    assert first.source == "orientation" and "src/a" in first.context
    assert len(repo.summary_reads) == 1

    repo.head = "def456"
    repo.summaries = [_summary("src/b")]
    second = asyncio.run(hc.handle_code_context_pack(request))
    assert second.source == "orientation" and "src/b" in second.context
    assert "src/a" not in second.context
    assert len(repo.summary_reads) == 2
