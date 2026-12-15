"""The next page is a point read of what was ranked: the
cursor round-trips and rejects tampering, an expired cursor falls back to
a disclosed re-search, the seen-set prunes the fused list before
diversification, and a continuation page never touches the embedder."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import pytest

from server.code.api.models_grep import CodeGrepInput
from server.code.api.models_search import CodeSearchInput
from server.code.app import grep
from server.code.app import search_cursor as paging
from server.code.app.search import handler as h
from server.code.app.search import shared
from server.code.domain.search_scope import SearchScope
from server.code.domain.units import CodeUnit
from server.core.errors import ValidationError
from server.settings import settings
from tests.unit.clock_fake import ManualClock


@pytest.fixture(autouse=True)
def _intel_on(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(settings, "code_intel_enabled", True)
    monkeypatch.setattr(settings, "code_org", "o")
    monkeypatch.setattr(settings, "code_namespace", "n")
    monkeypatch.setattr(settings, "code_trace_log_enabled", False)
    monkeypatch.setattr(settings, "code_risk_annotations", False)
    monkeypatch.setattr(settings, "code_search_cursor_enabled", True)


def _inp(**kw: Any) -> CodeSearchInput:
    base: dict[str, Any] = dict(query="how are background merges scheduled", top_k=2)
    base.update(kw)
    return CodeSearchInput(**base)


def _ph(inp: CodeSearchInput) -> str:
    return paging.params_hash(inp, rerank="", embedding_model="m")


# ---- cursor encoding -------------------------------------------------------


def test_cursor_round_trips_and_binds_kind_and_params() -> None:
    inp = _inp()
    c = paging.encode(kind="s", run_id="r1", offset=5, params=_ph(inp), indexed_commit="a" * 40)
    f = paging.decode(c, kind="s", params=_ph(inp))
    assert (f["r"], f["o"], f["c"]) == ("r1", 5, "a" * 12)
    assert not paging.expired(f)
    with pytest.raises(paging.CursorError):
        paging.decode(c, kind="g", params=_ph(inp))  # another operation
    with pytest.raises(paging.CursorError):
        paging.decode(c, kind="s", params=_ph(_inp(query="something else")))
    # page size and body fill are not ranking: the same cursor serves them
    assert _ph(_inp(top_k=10, token_budget=8000, bodies="none")) == _ph(inp)
    assert _ph(_inp(path_prefix="src/")) != _ph(inp)
    assert paging.params_hash(inp, rerank="builtin:openai", embedding_model="m") != _ph(inp)


def test_tampered_cursor_is_rejected() -> None:
    import base64
    import json

    inp = _inp()
    c = paging.encode(kind="s", run_id="r1", offset=5, params=_ph(inp), indexed_commit="")
    raw = json.loads(base64.urlsafe_b64decode(c + "=" * (-len(c) % 4)))
    raw["o"] = 50  # move the offset without re-signing
    forged = base64.urlsafe_b64encode(json.dumps(raw).encode()).decode().rstrip("=")
    with pytest.raises(paging.CursorError, match="checksum"):
        paging.decode(forged, kind="s", params=_ph(inp))
    with pytest.raises(paging.CursorError):
        paging.decode("not-a-cursor", kind="s", params=_ph(inp))


def test_cursors_are_signed_with_the_root_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every process holds the root secret, so a cursor one issues decodes on
    another whatever key signs tokens; a changed root secret retires it."""
    from datetime import datetime

    from server.auth import keyring

    inp = _inp()

    def _cursor() -> str:
        return paging.encode(kind="s", run_id="r1", offset=5, params=_ph(inp), indexed_commit="")

    monkeypatch.setattr(settings, "jwt_secret", "root-secret")
    issued = _cursor()
    monkeypatch.setattr(
        keyring,
        "_view",
        keyring._View(
            loaded=True, keys={"k2": keyring.SigningKey("k2", "HS256", "new-key", "", datetime.min)}
        ),
    )
    for cursor in (issued, _cursor()):
        assert paging.decode(cursor, kind="s", params=_ph(inp))["o"] == 5
    monkeypatch.setattr(settings, "jwt_secret", "another-root-secret")
    with pytest.raises(paging.CursorError, match="checksum"):
        paging.decode(issued, kind="s", params=_ph(inp))


def test_expiry_is_anchored_at_issue_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "code_search_memo_ttl_s", 60)
    f = {"t": int(time.time()) - 120}
    assert paging.expired(f)
    assert not paging.expired({"t": int(time.time())})


# ---- paging over a pool ----------------------------------------------------


def _pool(n: int) -> list[dict[str, Any]]:
    return [{"id": f"c{i}", "path": f"src/f{i}.cpp", "score": 1.0 - i / 100} for i in range(n)]


def test_take_page_skips_excluded_and_keeps_pool_positions() -> None:
    entries, nxt, more = paging.take_page(_pool(10), offset=2, size=3, exclude={"c3"})
    assert [e["id"] for e in entries] == ["c2", "c4", "c5"]
    assert nxt == 6 and more
    entries, nxt, more = paging.take_page(_pool(10), offset=8, size=5, exclude=set())
    assert [e["id"] for e in entries] == ["c8", "c9"] and nxt == 10 and not more


def test_rebuild_drops_units_whose_chunk_is_gone() -> None:
    entries = _pool(3)
    rows = [
        {
            "chunk_id": "c0",
            "path": "src/f0.cpp",
            "content": "int a;",
            "start_line": 1,
            "end_line": 2,
            "scope": "a",
            "kind": "function",
        },
        {
            "chunk_id": "c2",
            "path": "src/f2.cpp",
            "content": "int c;",
            "start_line": 5,
            "end_line": 6,
            "scope": "",
            "kind": "other",
        },
    ]
    units = paging.rebuild_units(entries, rows)
    assert [u.unit_id for u in units] == ["c0", "c2"]
    assert units[0].score == 1.0 and units[0].body == "int a;" and units[1].symbol == ""


def test_disclose_marks_drift_and_fallback() -> None:
    d = paging.disclose({"commit": "b" * 40}, page_commit="a" * 40, offset=5, fallback="")
    assert d["page_stale"] is True and d["page_offset"] == 5 and "page_fallback" not in d
    d = paging.disclose({"commit": "a" * 40}, page_commit="a" * 40, offset=0, fallback="expired")
    assert d["page_stale"] is False and d["page_fallback"] == "expired"
    # a shipment applied since the pool was ranked moved the index, at whatever commit
    at_a = {"commit": "a" * 40}
    d = paging.disclose(at_a, page_commit="a" * 40, offset=0, fallback="", applied_since=True)
    assert d["page_stale"] is True
    # and so it did for a pool that holds no commit (a grep pool); none applied: no mark
    d = paging.disclose(at_a, page_commit="", offset=0, fallback="", applied_since=True)
    assert d["page_stale"] is True and "page_commit" not in d
    assert "page_stale" not in paging.disclose(at_a, page_commit="", offset=0, fallback="")


# ---- exclude_unit_ids in the search service -------------------------------


def test_exclude_filters_before_diversify() -> None:
    from server.code.app.search.window import _exclude

    units = [CodeUnit(unit_id=f"c{i}", path="p", score=1.0) for i in range(5)]
    work: dict[str, int] = {}
    kept = _exclude(units, ["c1", "c3", "zzz"], work)
    assert [u.unit_id for u in kept] == ["c0", "c2", "c4"]
    assert work["excluded_units"] == 2


# ---- handler: page 2 is a point read with zero embeddings ------------------


class _Repo:
    def __init__(self) -> None:
        self.key_reads: list[list[tuple[str, str]]] = []

    async def chunks_by_keys(self, org, ns, model, keys):
        self.key_reads.append(list(keys))
        return [
            {
                "chunk_id": cid,
                "path": path,
                "content": f"body of {cid}",
                "start_line": 1,
                "end_line": 3,
                "scope": f"fn_{cid}",
                "kind": "function",
            }
            for path, cid in keys
        ]

    async def all_state(self, org, ns):
        return {}


class _Embedder:
    model_name = "m"
    calls = 0

    async def embed(self, text):
        _Embedder.calls += 1
        return [0.0]


def _payload(n: int) -> dict[str, Any]:
    return {
        "v": 1,
        "kind": "s",
        "query": "q",
        "route": "hybrid",
        "model": "m",
        "params": "x",
        "served": 2,
        "pool": _pool(n),
        "calib": {
            "retrieval_risk": "medium",
            "retrieval_confidence": 0.7,
            "route_agreement": 0.5,
            "calibration_explanation": "e",
            "top_similarity": 0.61,
            "score_explanation": "rrf",
        },
    }


def _drive(monkeypatch: pytest.MonkeyPatch, inp: CodeSearchInput, row: dict[str, Any] | None):
    repo = _Repo()
    monkeypatch.setattr(h, "CodeRepo", lambda: repo)
    monkeypatch.setattr(h, "_embedding_model_name", lambda: "m")

    async def _as_of(repo_, org, ns):
        return {"commit": "b" * 40}

    async def _get_pool(org, ns, key):
        _get_pool.keys.append((org, ns, key))  # type: ignore[attr-defined]
        return row

    _get_pool.keys = []  # type: ignore[attr-defined]
    monkeypatch.setattr(h, "index_as_of", _as_of)
    monkeypatch.setattr(paging, "get_pool", _get_pool)

    async def _no_search(*a, **k):
        raise AssertionError("a continuation page must not run the legs")

    import server.code.app.search as svc

    monkeypatch.setattr(svc, "search", _no_search)
    from server.embedding import embedder as emb

    monkeypatch.setattr(emb, "get_embedder", lambda: _Embedder())
    _Embedder.calls = 0
    return repo, _get_pool


def _fixture_pool_id(inp: CodeSearchInput, run_id: str) -> str:
    return f"{run_id}.{paging.search_scope_digest(shared._scope_of(inp))}"


def _fixture_search_cursor(
    inp: CodeSearchInput, *, offset: int, run_id: str = "run1", commit: str = ""
) -> str:
    return paging.encode(
        kind="s",
        run_id=_fixture_pool_id(inp, run_id),
        offset=offset,
        params=_ph(inp),
        indexed_commit=commit,
    )


def test_page_two_is_a_point_read_with_zero_embedding_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    inp = _inp(top_k=2, exclude_unit_ids=["c3"])
    ph = paging.params_hash(inp, rerank="", embedding_model="m")
    cursor = _fixture_search_cursor(inp, offset=2, commit="a" * 40)
    row = {"payload": _payload(6), "indexed_commit": "a" * 40, "created_at": None}
    repo, get_pool = _drive(monkeypatch, inp.model_copy(update={"cursor": cursor}), row)

    out = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))

    assert get_pool.keys == [("o", "n", paging.pool_key("s", _fixture_pool_id(inp, "run1")))]
    assert repo.key_reads == [[("src/f2.cpp", "c2"), ("src/f4.cpp", "c4")]]  # by full key
    assert [u.unit_id for u in out.results] == ["c2", "c4"]
    assert out.results[0].body == "body of c2" and out.results[0].score == 0.98
    assert out.route == "hybrid+page" and out.retrieval_risk == "medium"
    assert out.retrieval_work["embedding_calls"] == 0 and _Embedder.calls == 0
    assert out.as_of["page_offset"] == 2 and out.as_of["page_stale"] is True
    assert out.as_of["page_commit"] == "a" * 40
    assert out.has_more and out.next_cursor
    nxt = paging.decode(out.next_cursor, kind="s", params=ph)
    assert nxt["o"] == 5 and nxt["r"] == _fixture_pool_id(inp, "run1")


def test_a_pool_row_without_notes_serves_its_page_whole(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pool row a previous build parked has no `degraded` key: its page is served and
    names no note."""
    from server.observability import degradations

    inp = _inp(top_k=2)
    cursor = _fixture_search_cursor(inp, offset=2)
    payload = _payload(6)
    assert "degraded" not in payload
    _drive(monkeypatch, inp, {"payload": payload, "indexed_commit": "", "created_at": None})
    degradations.begin()
    out = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))
    assert [u.unit_id for u in out.results] == ["c2", "c3"]
    assert degradations.current() == []


def test_last_page_has_no_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    inp = _inp(top_k=5)
    cursor = _fixture_search_cursor(inp, offset=4)
    row = {"payload": _payload(6), "indexed_commit": "", "created_at": None}
    _drive(monkeypatch, inp, row)
    out = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))
    assert [u.unit_id for u in out.results] == ["c4", "c5"]
    assert not out.has_more and out.next_cursor == "" and "page_stale" not in out.as_of


@pytest.mark.parametrize("budget,top_k", [(300, 5), (500, 10)])
@pytest.mark.parametrize("use_default", [False, True])
def test_small_page_budget_keeps_results_before_optional_annotations(
    monkeypatch: pytest.MonkeyPatch, budget: int, top_k: int, use_default: bool
) -> None:
    monkeypatch.setattr(settings, "code_risk_annotations", True)
    monkeypatch.setattr(settings, "code_search_token_budget", budget if use_default else 0)
    inp = _inp(top_k=top_k, token_budget=None if use_default else budget)
    cursor = _fixture_search_cursor(inp, offset=1)
    row = {"payload": _payload(12), "indexed_commit": "", "created_at": None}
    _drive(monkeypatch, inp, row)
    out = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))
    assert out.results and not out.abstain
    assert out.tokens_returned <= budget


@pytest.mark.parametrize("default", [0, 2400])
def test_page_plan_uses_the_deployment_budget_and_honours_the_request(
    monkeypatch: pytest.MonkeyPatch, default: int
) -> None:
    monkeypatch.setattr(settings, "code_search_token_budget", default)
    assert shared.page_plan(_inp(query="MergeTreeData::loadDataParts")).token_budget == default
    assert shared.page_plan(_inp()).token_budget == default
    assert shared.page_plan(_inp(query="MergeTreeData::loadDataParts", token_budget=500)) == (
        shared.PagePlan(token_budget=500, bodies="auto", annotate=False, reserve=0)
    )
    assert shared.page_plan(_inp(token_budget=0)).token_budget == 0
    assert shared.page_plan(_inp(token_budget=20000)).token_budget == 20000


@pytest.mark.parametrize("default", [0, 1400])
def test_page_two_of_a_symbol_query_is_budgeted_as_page_one(
    monkeypatch: pytest.MonkeyPatch, default: int
) -> None:
    """A continuation uses the same deployment budget as the first page."""
    from server.code.domain import units as units_mod

    monkeypatch.setattr(settings, "code_search_token_budget", default)
    inp = _inp(query="MergeTreeData::loadDataParts", top_k=2)
    cursor = _fixture_search_cursor(inp, offset=2)
    row = {"payload": _payload(6), "indexed_commit": "", "created_at": None}
    _drive(monkeypatch, inp, row)
    budgets: list[int] = []
    real = units_mod.budget_units

    def spy(units: Any, token_budget: int, **kw: Any) -> Any:
        budgets.append(token_budget)
        return real(units, token_budget, **kw)

    monkeypatch.setattr(units_mod, "budget_units", spy)
    asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))
    assert budgets == [shared.page_plan(inp).token_budget] == [default]


def test_cursor_for_another_query_is_a_400(monkeypatch: pytest.MonkeyPatch) -> None:
    other = _inp(query="something else entirely")
    cursor = paging.encode(
        kind="s",
        run_id="run1",
        offset=2,
        params=paging.params_hash(other, rerank="", embedding_model="m"),
        indexed_commit="",
    )
    inp = _inp(cursor=cursor)
    _drive(monkeypatch, inp, {"payload": _payload(6), "indexed_commit": "", "created_at": None})
    with pytest.raises(ValidationError, match="invalid cursor"):
        asyncio.run(h.handle_code_search(inp))


@pytest.mark.parametrize(
    "changed",
    [
        {"path_globs": ["other/**"]},
        {"exclude_globs": ["src/**"]},
        {"langs": ["go"]},
        {"pattern": "other"},
        {"regex": True},
        {"case_sensitive": True},
    ],
)
@pytest.mark.parametrize("state", ["live", "missing", "expired"])
def test_search_cursor_rejects_changed_filters_before_pool_or_research(
    monkeypatch: pytest.MonkeyPatch, changed: dict[str, Any], state: str
) -> None:
    clock = ManualClock(100)
    monkeypatch.setattr(paging, "time", clock)
    monkeypatch.setattr(settings, "code_search_memo_ttl_s", 60)
    inp = _inp(path_globs=["src/**"], exclude_globs=["test/**"], langs=["cpp"], pattern="needle")
    cursor = _issue_fixture_search_cursor(monkeypatch, inp)
    clock.advance(61 if state == "expired" else 4)
    row = {"payload": _payload(6), "indexed_commit": "", "created_at": None}
    repo, get_pool = _drive(monkeypatch, inp, None if state == "missing" else row)

    with pytest.raises(ValidationError, match="different search filters"):
        asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor, **changed})))
    assert get_pool.keys == [] and repo.key_reads == []


def _issue_fixture_search_cursor(monkeypatch: pytest.MonkeyPatch, inp: CodeSearchInput) -> str:
    from server.code.app.search import CodeSearchResult

    units = [CodeUnit(unit_id=f"c{i}", path=f"src/f{i}.cpp", score=1.0) for i in range(6)]
    result = CodeSearchResult(units=units[:2], pool=units, route="hybrid")
    monkeypatch.setattr(paging, "put_pool", lambda *args, **kw: None)
    return h._issue_search_cursor(
        inp,
        "o",
        "n",
        result,
        run_id="run1",
        embedding_model="m",
        indexed_commit="",
        scope=shared._scope_of(inp),
    )


def test_search_cursor_continues_with_equivalent_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    inp = _inp(
        path_globs=["src/**", "test/**"], exclude_globs=["generated/**"], langs=["python", "cpp"]
    )
    cursor = _issue_fixture_search_cursor(monkeypatch, inp)
    row = {"payload": _payload(6), "indexed_commit": "", "created_at": None}
    repo, get_pool = _drive(monkeypatch, inp, row)
    continuation = inp.model_copy(
        update={
            "cursor": cursor,
            "path_globs": ["test/**", " src/** ", "test/**"],
            "exclude_globs": [" generated/** ", "generated/**"],
            "langs": [" CPP ", ".PY"],
            "regex": True,
            "case_sensitive": True,
            "top_k": 1,
            "token_budget": 300,
            "bodies": "none",
            "exclude_unit_ids": ["c2"],
        }
    )
    out = asyncio.run(h.handle_code_search(continuation))
    assert [u.unit_id for u in out.results] == ["c3"]
    assert out.results[0].elided and out.results[0].body == ""
    assert out.as_of["page_offset"] == 2 and "page_fallback" not in out.as_of
    assert get_pool.keys == [("o", "n", paging.pool_key("s", _fixture_pool_id(inp, "run1")))]
    assert repo.key_reads == [[("src/f3.cpp", "c3")]] and _Embedder.calls == 0


@pytest.mark.parametrize("state", ["legacy", "missing", "expired"])
def test_search_cursor_research_preserves_verified_offset(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    from server.code.app import search as service

    clock = ManualClock(100)
    monkeypatch.setattr(paging, "time", clock)
    monkeypatch.setattr(settings, "code_search_memo_ttl_s", 60)
    inp = _inp(path_globs=["src/**"], pattern="needle", bodies="none")
    cursor = (
        paging.encode(kind="s", run_id="legacy", offset=2, params=_ph(inp), indexed_commit="")
        if state == "legacy"
        else _issue_fixture_search_cursor(monkeypatch, inp)
    )
    clock.advance(4 if state == "missing" else 61)
    _, get_pool = _drive(monkeypatch, inp, None)
    searched: list[SearchScope] = []

    async def search(*args, top_k, scope, **kwargs):
        searched.append(scope)
        units = [CodeUnit(unit_id=f"c{i}", path=f"src/f{i}.cpp", score=1.0) for i in range(6)]
        return service.CodeSearchResult(units=units[:top_k], pool=units, route="hybrid")

    async def thresholds(*args):
        return (0, 0, 0)

    async def coverage_note(*args):
        return "Index coverage note."

    monkeypatch.setattr(h, "resolve_code_thresholds", thresholds)
    monkeypatch.setattr(h, "embedding_coverage_note", coverage_note)
    monkeypatch.setattr(h, "_search_embedder", lambda inp: (None, "m"))
    monkeypatch.setattr(paging, "put_pool", lambda *args, **kw: None)
    monkeypatch.setattr(service, "search", search)
    out = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": cursor})))
    offset = 0 if state == "legacy" else 2
    expected_fallback = {
        "legacy": "search_scope_unrecorded",
        "missing": "pool_not_found",
        "expired": "expired",
    }
    assert out.as_of["page_offset"] == offset
    assert out.as_of["page_fallback"] == expected_fallback[state]
    assert [u.unit_id for u in out.results] == [f"c{offset}", f"c{offset + 1}"]
    assert searched == [shared._scope_of(inp)]
    assert len(get_pool.keys) == (1 if state == "missing" else 0)
    assert out.note.startswith("Index coverage note.")
    assert ("Pagination restarted" in out.note) is (state == "legacy")
    assert out.next_cursor
    reissued = paging.decode(out.next_cursor, kind="s", params=_ph(inp))
    assert reissued["o"] == offset + 2
    assert reissued["r"].endswith(f".{paging.search_scope_digest(shared._scope_of(inp))}")


def test_what_a_search_of_a_shipped_index_keeps_is_kept_under_its_last_shipment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A search keeps two things for a later call: its memo and its ranked pool. Both
    name the commit the index was at, and a complete snapshot of that same commit ends
    with the head where it was. So for an entry another Loom instance indexes the memo
    is looked up under the shipment the entry had applied last when the search began,
    and the pool carries it: after the next shipment's end the memo is not found, and
    a page of the pool says `page_stale` although its commit is the head."""
    from server.code.app import search as service
    from server.code.app import search_memo as memo

    entry = {"org": "o", "namespace": "n", "repo": "acme/x", "indexer": "external"}
    for name, value in {
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
        "code_search_memo_enabled": True,
    }.items():
        monkeypatch.setattr(settings, name, value)
    inp = _inp(bodies="none")
    repo, get_pool = _drive(monkeypatch, inp, None)
    head, applied = "b" * 40, ["batch-1"]
    probed: list[str] = []
    keyed: list[str] = []
    pools: list[tuple[str, dict[str, Any]]] = []
    key_for = memo.key_for

    def key_under(inp: CodeSearchInput, *, shipment: str, **shaping: Any) -> str:
        keyed.append(shipment)
        return key_for(inp, shipment=shipment, **shaping)

    async def state_rows(org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {"git_head": {"value": head}, "index_shipment": {"value": applied[0]}}

    async def as_of(repo_: Any, org: str, ns: str, *, since: Any) -> dict[str, Any]:
        return {"commit": head}

    async def search(*args: Any, top_k: int, **kwargs: Any) -> Any:
        units = [CodeUnit(unit_id=f"c{i}", path=f"src/f{i}.cpp", score=1.0) for i in range(6)]
        return service.CodeSearchResult(units=units[:top_k], pool=units, route="hybrid")

    async def thresholds(*args: Any) -> tuple[float, float, float]:
        return (0, 0, 0)

    async def no_note(*args: Any) -> str:
        return ""

    async def no_memo(org: str, ns: str, key: str) -> None:
        probed.append(key)

    repo.state_rows = state_rows  # type: ignore[attr-defined]
    monkeypatch.setattr(h, "index_as_of", as_of)
    monkeypatch.setattr(h, "resolve_code_thresholds", thresholds)
    monkeypatch.setattr(h, "embedding_coverage_note", no_note)
    monkeypatch.setattr(h, "_search_embedder", lambda inp: (None, "m"))
    monkeypatch.setattr(service, "search", search)
    monkeypatch.setattr(memo, "key_for", key_under)
    monkeypatch.setattr(memo, "get", no_memo)
    monkeypatch.setattr(memo, "put", lambda *args, **kw: None)
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: pools.append((key, payload))
    )
    first = asyncio.run(h.handle_code_search(inp))
    assert first.next_cursor and pools[0][1]["shipment"] == "batch-1"

    applied[0] = "batch-2"  # a complete snapshot of the same commit was applied since
    asyncio.run(h.handle_code_search(inp))
    assert keyed == ["batch-1", "batch-2"]
    assert len(set(probed)) == 2  # the memo of the index before is not looked up

    async def pool_row(org: str, ns: str, key: str) -> dict[str, Any]:
        payload = json.loads(json.dumps(pools[0][1]))
        return {"payload": payload, "indexed_commit": head, "created_at": None}

    monkeypatch.setattr(paging, "get_pool", pool_row)
    page = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": first.next_cursor})))
    assert [u.unit_id for u in page.results] == ["c2", "c3"]
    assert (page.as_of["page_commit"], page.as_of["page_stale"]) == (head, True)
    applied[0] = "batch-1"  # the page of a pool no shipment was applied since
    page = asyncio.run(h.handle_code_search(inp.model_copy(update={"cursor": first.next_cursor})))
    assert (page.as_of["page_commit"], page.as_of["page_stale"]) == (head, False)

    # an entry this deployment indexes itself names no shipment: its key and its pool
    # are what they were
    monkeypatch.setattr(settings, "code_repos_json", "[]")
    keyed.clear()
    pools.clear()

    async def as_of_here(repo_: Any, org: str, ns: str) -> dict[str, Any]:
        return {"commit": head}

    monkeypatch.setattr(h, "index_as_of", as_of_here)
    asyncio.run(h.handle_code_search(inp))
    assert "shipment" not in pools[0][1] and keyed == [""]


def test_a_page_read_while_a_snapshot_of_the_head_reached_its_end_says_page_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A continuation takes the entry's marks, reads the pool and the bodies of its
    page, and then makes its block. A complete snapshot of the head's own commit
    reaches its end while the bodies are read. The marks taken before the read still
    name the shipment the pool was ranked under, and the head never moves, so neither
    tells the page from one no shipment touched. The page is held to the marks its
    block is made from, after its reads: it says `page_stale`, beside a block that is
    stale with the reason. A page no shipment was applied across says false."""
    from server.code.app import common

    entry = {"org": "o", "namespace": "n", "repo": "acme/x", "indexer": "external"}
    for name, value in {
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
    }.items():
        monkeypatch.setattr(settings, name, value)
    inp, head = _inp(top_k=2), "a" * 40
    paged = inp.model_copy(update={"cursor": _fixture_search_cursor(inp, offset=2, commit=head)})
    pool = {**_payload(6), "shipment": "batch-1"}
    repo, _ = _drive(
        monkeypatch, paged, {"payload": pool, "indexed_commit": head, "created_at": None}
    )
    monkeypatch.setattr(h, "index_as_of", common.index_as_of)  # the block as the server makes it
    applied, ends = ["batch-1"], []
    bodies = repo.chunks_by_keys

    async def state(org: str, ns: str, keys: Any = None) -> dict[str, Any]:
        return {"git_head": {"value": head}, "index_shipment": {"value": applied[0]}}

    async def chunks_by_keys(org: str, ns: str, model: str, keys: Any) -> Any:
        if ends:
            applied[0] = ends.pop()  # the snapshot's end, on the process that applies it
        return await bodies(org, ns, model, keys)

    repo.state_rows = repo.all_state = state  # type: ignore[attr-defined]
    repo.chunks_by_keys = chunks_by_keys  # type: ignore[method-assign]
    common.invalidate_index_as_of("o", "n")
    try:
        page = asyncio.run(h.handle_code_search(paged))
        assert (page.as_of["page_commit"], page.as_of["page_stale"]) == (head, False)
        assert page.as_of["commit"] == head and "stale_reason" not in page.as_of

        ends.append("batch-2")
        page = asyncio.run(h.handle_code_search(paged))
        assert [u.unit_id for u in page.results] == ["c2", "c3"]
        assert (page.as_of["page_commit"], page.as_of["page_stale"]) == (head, True)
        assert (page.as_of["commit"], page.as_of["stale_reason"]) == (head, "shipment_unfinished")
    finally:
        common.invalidate_index_as_of("o", "n")


@pytest.mark.parametrize("budget", [None, 0, 3000, 20000])
def test_missing_pool_row_falls_back_to_a_disclosed_research(
    monkeypatch: pytest.MonkeyPatch, budget: int | None
) -> None:
    monkeypatch.setattr(settings, "code_search_token_budget", 0)
    inp = _inp(top_k=2, token_budget=budget)
    cursor = _fixture_search_cursor(inp, offset=2, run_id="gone")
    _drive(monkeypatch, inp, None)
    seen: list[CodeSearchInput] = []

    async def _fresh(fresh_inp: CodeSearchInput):
        from server.code.api.models_search import CodeSearchOutput

        seen.append(fresh_inp)
        units = [
            CodeUnit(unit_id=f"c{i}", path="p", score=1.0, body="b" * (10000 if i >= 2 else 1))
            for i in range(4)
        ]
        return CodeSearchOutput(
            results=units,
            route="hybrid",
            next_cursor="n",
            has_more=True,
            as_of={"commit": "b" * 40},
        )

    monkeypatch.setattr(h, "handle_code_search", _fresh)
    out = asyncio.run(
        h._page_by_research(
            inp.model_copy(update={"cursor": cursor}), offset=2, reason="pool_not_found"
        )
    )
    assert seen[0].cursor == "" and seen[0].top_k == 4 and seen[0].fresh is True
    assert seen[0].token_budget == (budget or 0) * 2  # scaled with the depth
    assert [u.unit_id for u in out.results] == ["c2", "c3"]
    if budget:
        assert out.tokens_returned <= budget
    else:
        assert all(u.body and not u.elided for u in out.results)
    assert out.route == "hybrid+page_fallback"
    assert out.as_of["page_fallback"] == "pool_not_found" and out.as_of["page_offset"] == 2
    assert out.next_cursor == "n"


def test_issue_skips_abstain_symbol_routes_and_exhausted_pools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app.search import CodeSearchResult

    puts: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: puts.append((key, payload))
    )
    units = [CodeUnit(unit_id=f"c{i}", path=f"p{i}", score=1.0, body="b") for i in range(6)]
    res = CodeSearchResult(units=units[:2], pool=units, route="hybrid")
    inp = _inp(top_k=2)
    scope = shared._scope_of(inp)
    c = h._issue_search_cursor(
        inp, "o", "n", res, run_id="r", embedding_model="m", indexed_commit="a" * 40, scope=scope
    )
    assert c and puts[0][0] == paging.pool_key("s", _fixture_pool_id(inp, "r"))
    assert [e["id"] for e in puts[0][1]["pool"]] == [f"c{i}" for i in range(6)]
    assert all("body" not in e for e in puts[0][1]["pool"])  # ids and headers, never bodies
    f = paging.decode(
        c,
        kind="s",
        params=paging.params_hash(inp, rerank="", embedding_model="m"),
    )
    assert f["o"] == 2
    # nothing past the page / abstained / symbol route (no pool) / tier off
    assert (
        h._issue_search_cursor(
            inp,
            "o",
            "n",
            CodeSearchResult(units=units, pool=units),
            run_id="r",
            embedding_model="m",
            indexed_commit="",
            scope=scope,
        )
        == ""
    )
    assert (
        h._issue_search_cursor(
            inp,
            "o",
            "n",
            CodeSearchResult(units=[], pool=units, abstain=True),
            run_id="r",
            embedding_model="m",
            indexed_commit="",
            scope=scope,
        )
        == ""
    )
    assert (
        h._issue_search_cursor(
            inp,
            "o",
            "n",
            CodeSearchResult(units=units[:2], route="symbol_exact"),
            run_id="r",
            embedding_model="m",
            indexed_commit="",
            scope=scope,
        )
        == ""
    )
    monkeypatch.setattr(settings, "code_search_cursor_enabled", False)
    assert (
        h._issue_search_cursor(
            inp, "o", "n", res, run_id="r", embedding_model="m", indexed_commit="", scope=scope
        )
        == ""
    )
    assert len(puts) == 1


# ---- grep ------------------------------------------------------------------


class _GrepRepo:
    def __init__(self, chunks: list[dict[str, Any]]) -> None:
        self._chunks = chunks

    async def grep_chunks(self, org, ns, pattern, **kw):
        return self._chunks

    async def symbols_by_ids(self, org, ns, ids):
        return []

    async def all_state(self, org, ns):
        return {}


def _chunk(path: str, n_lines: int, start: int = 1) -> dict[str, Any]:
    return {
        "path": path,
        "start_line": start,
        "end_line": start + n_lines - 1,
        "scope": "",
        "symbol_ids": [],
        "content": "\n".join(f"needle {i}" for i in range(n_lines)),
    }


@pytest.mark.parametrize("unmapped", [False, True])
def test_grep_excludes_paths_and_issues_a_cursor_for_the_extracted_tail(
    monkeypatch: pytest.MonkeyPatch,
    unmapped: bool,
) -> None:
    chunks = [_chunk("a.cpp", 3), _chunk("skip.cpp", 3), _chunk("b.cpp", 3)]
    if unmapped:
        chunks.append({**_chunk("container.cpp", 2), "kind": "class_skeleton", "end_line": 100})
    repo = _GrepRepo(chunks)
    monkeypatch.setattr(grep, "CodeRepo", lambda: repo)

    async def _as_of(repo_, org, ns):
        return {}

    monkeypatch.setattr(grep, "index_as_of", _as_of)
    puts: list[dict[str, Any]] = []
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: puts.append(payload)
    )

    inp = CodeGrepInput(pattern="needle", limit=4, exclude_unit_ids=["skip.cpp"])
    out = asyncio.run(grep.handle_code_grep(inp))
    assert len(out.matches) == 4 and {m["path"] for m in out.matches} == {"a.cpp", "b.cpp"}
    assert out.has_more and out.next_cursor and out.truncated
    assert out.partial is unmapped
    assert len(puts) == 1 and len(puts[0]["matches"]) == 6  # every extracted line, none skipped

    # page 2 from the stored lines: one point read, no chunk scan
    async def _get_pool(org, ns, key):
        assert key.startswith("cursor:g:")
        return {"payload": puts[0], "indexed_commit": "", "created_at": None}

    monkeypatch.setattr(paging, "get_pool", _get_pool)

    async def _no_grep(*a, **k):
        raise AssertionError("a grep page must not rescan chunks")

    repo.grep_chunks = _no_grep  # type: ignore[method-assign]
    page = asyncio.run(grep.handle_code_grep(inp.model_copy(update={"cursor": out.next_cursor})))
    assert [m["line"] for m in page.matches] == [2, 3] and page.matches[0]["path"] == "b.cpp"
    assert not page.has_more and page.as_of["page_offset"] == 4
    assert page.chunks_matched == len(chunks)
    assert page.partial is unmapped
    assert page.partial_reason == out.partial_reason


@pytest.mark.parametrize("indexer", ["external", "local"])
def test_a_grep_page_after_a_shipment_says_page_stale_though_its_pool_holds_no_commit(
    monkeypatch: pytest.MonkeyPatch, indexer: str
) -> None:
    """A grep pool holds the matched lines and no commit. For an entry another Loom
    instance indexes it carries the shipment the entry had applied last before the scan,
    and a later page compares it with the marks its block is made from: after a shipment
    was applied it says `page_stale`, since the lines it serves may be gone, and with no
    shipment between the pages it says nothing of it, as before. An entry this
    deployment indexes itself keeps a pool without a shipment and pages as before."""
    entry = {"org": "o", "namespace": "n", "repo": "acme/x"}
    if indexer == "external":
        entry["indexer"] = "external"
    for name, value in {
        "code_self_service_enabled": False,
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
    }.items():
        monkeypatch.setattr(settings, name, value)
    repo = _GrepRepo([_chunk("a.cpp", 3), _chunk("b.cpp", 3)])
    head, applied = "a" * 40, ["batch-1"]

    async def state_rows(org: str, ns: str, keys: list[str]) -> dict[str, Any]:
        return {"git_head": {"value": head}, "index_shipment": {"value": applied[0]}}

    async def _as_of(repo_: Any, org: str, ns: str, **kw: Any) -> dict[str, Any]:
        return {"commit": head}

    repo.state_rows = state_rows  # type: ignore[attr-defined]
    monkeypatch.setattr(grep, "CodeRepo", lambda: repo)
    monkeypatch.setattr(grep, "index_as_of", _as_of)
    puts: list[dict[str, Any]] = []
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: puts.append(payload)
    )
    inp = CodeGrepInput(org="o", namespace="n", pattern="needle", limit=2)
    out = asyncio.run(grep.handle_code_grep(inp))
    assert out.next_cursor and len(puts) == 1
    assert puts[0].get("shipment") == ("batch-1" if indexer == "external" else None)

    async def _get_pool(org: str, ns: str, key: str) -> dict[str, Any]:
        return {
            "payload": json.loads(json.dumps(puts[0])),
            "indexed_commit": "",
            "created_at": None,
        }

    monkeypatch.setattr(paging, "get_pool", _get_pool)
    paged = inp.model_copy(update={"cursor": out.next_cursor})
    page = asyncio.run(grep.handle_code_grep(paged))
    assert page.matches and "page_stale" not in page.as_of  # no shipment between the pages

    applied[0] = "batch-2"  # a complete shipment was applied since the scan
    page = asyncio.run(grep.handle_code_grep(paged))
    assert page.as_of.get("page_stale") is (True if indexer == "external" else None)
    assert "page_commit" not in page.as_of


def test_grep_cursor_for_another_pattern_is_a_400(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(grep, "CodeRepo", lambda: _GrepRepo([]))
    c = paging.encode(
        kind="g",
        run_id="r",
        offset=4,
        params=grep._grep_params_hash(CodeGrepInput(pattern="other")),
        indexed_commit="",
    )
    with pytest.raises(ValidationError, match="invalid cursor"):
        asyncio.run(grep.handle_code_grep(CodeGrepInput(pattern="needle", cursor=c)))


def test_grep_cursor_validates_saved_path_filters(monkeypatch: pytest.MonkeyPatch) -> None:
    repo = _GrepRepo([_chunk("src/main.py", 3)])
    monkeypatch.setattr(grep, "CodeRepo", lambda: repo)
    pools: dict[str, dict[str, Any]] = {}
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: pools.update({key: payload})
    )

    async def _get_pool(org, ns, key):
        return {"payload": pools[key], "indexed_commit": "", "created_at": None}

    async def _as_of(*args):
        return {}

    monkeypatch.setattr(paging, "get_pool", _get_pool)
    monkeypatch.setattr(grep, "index_as_of", _as_of)
    initial = CodeGrepInput(
        pattern="needle", limit=1, include_body=False, path_globs=["src/*.py", "other/**"]
    )
    first = asyncio.run(grep.handle_code_grep(initial))
    assert first.next_cursor
    params = grep._grep_params_hash(initial)
    fields = paging.decode(first.next_cursor, kind="g", params=params)
    trace_id, _, scope_digest = fields["r"].partition(".")
    assert trace_id == first.trace_run_id and len(scope_digest) == 64
    same_scope = initial.model_copy(
        update={"cursor": first.next_cursor, "path_globs": ["other/**", "src/*.py"], "limit": 2}
    )
    page = asyncio.run(grep.handle_code_grep(same_scope))
    assert [hit["line"] for hit in page.matches] == [2, 3]
    assert page.as_of["page_offset"] == 1
    for filters in (
        {"path_globs": ["other/**"]},
        {"path_globs": []},
        {"exclude_globs": ["src/main.py"]},
        {"langs": ["go"]},
    ):
        changed = initial.model_copy(update={"cursor": first.next_cursor, **filters})
        with pytest.raises(ValidationError, match="different path filters"):
            asyncio.run(grep.handle_code_grep(changed))

    # An old pool identifier cannot prove the scope that made its offset meaningful.
    legacy = paging.encode(kind="g", run_id=trace_id, offset=1, params=params, indexed_commit="")
    for filters in (initial.path_globs, []):
        request = same_scope.model_copy(update={"cursor": legacy, "path_globs": filters})
        restarted = asyncio.run(grep.handle_code_grep(request))
        assert [hit["line"] for hit in restarted.matches] == [1, 2]
        assert restarted.as_of["page_offset"] == 0
        assert restarted.as_of["page_fallback"] == "path_scope_unrecorded"


@pytest.mark.parametrize("expired", [False, True])
def test_grep_cursor_rerun_keeps_the_exact_path(
    monkeypatch: pytest.MonkeyPatch, expired: bool
) -> None:
    path = "src/main.py"

    class _ExactRepo(_GrepRepo):
        async def grep_chunks(self, org, ns, pattern, **kw):
            assert kw["scope"].exact_path == path
            return self._chunks

    async def _as_of(*args):
        return {}

    async def _no_pool(*args):
        return None

    repo = _ExactRepo([_chunk(path, 3)])
    monkeypatch.setattr(grep, "CodeRepo", lambda: repo)
    monkeypatch.setattr(grep, "index_as_of", _as_of)
    monkeypatch.setattr(grep, "_read_pool_settling", _no_pool)
    monkeypatch.setattr(paging, "put_pool", lambda *args, **kw: None)
    monkeypatch.setattr(paging, "expired", lambda fields: expired)
    initial = CodeGrepInput(pattern="needle", limit=1, include_body=False, path_prefix=path)
    first = asyncio.run(grep.handle_code_grep(initial, exact_path=path))
    assert first.next_cursor
    followup = initial.model_copy(update={"cursor": first.next_cursor})
    with pytest.raises(ValidationError, match="different path filters"):
        asyncio.run(grep.handle_code_grep(followup))
    second = asyncio.run(grep.handle_code_grep(followup, exact_path=path))
    assert [(hit["path"], hit["line"]) for hit in second.matches] == [(path, 2)]
    assert second.as_of["page_fallback"] == ("expired" if expired else "pool_not_found")


@pytest.mark.parametrize("related_fails", [False, True])
def test_grep_cursor_retains_exact_evidence_after_optional_scan(
    monkeypatch: pytest.MonkeyPatch, related_fails: bool
) -> None:
    old_commit = "a" * 40
    old_text = "label = consume(obj.attr, 1)"
    exact = [
        {**_chunk("a.py", 1), "content": "label = 1", "indexed_commit": old_commit},
        {**_chunk("b.py", 1), "content": old_text, "indexed_commit": old_commit},
    ]

    class _RelatedRepo(_GrepRepo):
        async def grep_chunks(self, org, ns, pattern, **kw):
            if isinstance(pattern, list):
                return exact
            if related_fails:
                raise RuntimeError("related scan unavailable")
            return [
                {**exact[1], "content": "label = consume(obj.attr, 2)", "indexed_commit": "b" * 40}
            ]

    async def _as_of(*args):
        return {}

    monkeypatch.setattr(grep, "CodeRepo", lambda: _RelatedRepo(exact))
    monkeypatch.setattr(grep, "index_as_of", _as_of)
    puts: list[dict[str, Any]] = []
    monkeypatch.setattr(
        paging, "put_pool", lambda org, ns, key, payload, **kw: puts.append(payload)
    )

    async def _get_pool(*args):
        return {"payload": puts[0], "indexed_commit": "", "created_at": None}

    monkeypatch.setattr(paging, "get_pool", _get_pool)
    request = CodeGrepInput(
        pattern=["consume(obj.attr", "label"], related_on_prefix=True, include_body=False, limit=1
    )
    first = asyncio.run(grep.handle_code_grep(request))
    assert first.next_cursor and first.partial
    assert first.related is None or not first.related.matches
    assert puts[0]["match_commits"] == [old_commit, old_commit]
    second = asyncio.run(
        grep.handle_code_grep(request.model_copy(update={"cursor": first.next_cursor}))
    )
    assert not second.partial and second.related is None
    assert [hit["text"] for hit in second.matches] == [old_text]


@pytest.mark.parametrize(
    "line_mapping",
    [None, 0, grep._GREP_LINE_MAPPING_VERSION - 1, grep._GREP_LINE_MAPPING_VERSION + 1],
)
def test_grep_reruns_pools_without_the_current_source_mapping(
    monkeypatch: pytest.MonkeyPatch,
    line_mapping: int | None,
) -> None:
    repo = _GrepRepo([_chunk("a.cpp", 3, start=10)])
    monkeypatch.setattr(grep, "CodeRepo", lambda: repo)

    async def _as_of(*args):
        return {}

    monkeypatch.setattr(grep, "index_as_of", _as_of)
    inp = CodeGrepInput(pattern="needle", limit=2)
    payload = {
        "matches": [{"path": "a.cpp", "line": n, "text": "old needle"} for n in range(900, 903)],
        "chunks_matched": 1,
        "truncated": False,
    }
    if line_mapping is not None:
        payload["line_mapping"] = line_mapping

    async def _get_pool(*args):
        return {"payload": payload, "indexed_commit": "", "created_at": None}

    monkeypatch.setattr(paging, "get_pool", _get_pool)
    cursor = grep._issue_grep_cursor(
        inp,
        "o",
        "n",
        payload["matches"],
        served=1,
        run_id="old",
        chunks_matched=1,
        truncated=False,
        match_commits={},
        scope=SearchScope(),
    )
    out = asyncio.run(grep.handle_code_grep(inp.model_copy(update={"cursor": cursor})))
    assert [hit["line"] for hit in out.matches] == [11, 12]
    assert out.as_of["page_fallback"] == "source_line_mapping_changed"
    assert out.partial and "restart pagination" in out.note
