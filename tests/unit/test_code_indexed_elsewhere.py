"""An entry another Loom instance indexes (`indexer: external`): this deployment starts no
git for it. The mirror gates answer that the entry is indexed elsewhere on every host,
no loop of the host names its mirror, the ingest pass and the compiler tiers leave it
alone, and the operations and commands that would move its index or read its mirror
refuse."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from server.code.app.index import bootstrap, mirrors
from server.code.domain.index import repos
from server.observability import degradations
from server.settings import settings

ORG, NS = "acme", "code-x"
HEAD = "d" * 40
ELSEWHERE = "is indexed by another Loom instance"
GAP = f"no_git_mirror: {ORG}/{NS} {ELSEWHERE}"

# The fixture below replaces `bootstrap.clone_mirror` with a recorder; these are the
# functions themselves.
_clone_mirror, _fetch_mirror = bootstrap.clone_mirror, bootstrap.fetch_mirror


@pytest.fixture(autouse=True)
def _an_entry_indexed_elsewhere(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    """The one entry of LOOM_CODE_REPOS_JSON, acme/code-x, with `indexer: external`, a
    remote this host could clone and no mirror directory. A subprocess or a clone the
    test starts is recorded and fails it."""
    started: list[Any] = []

    async def spawn(*argv: Any, **kw: Any) -> Any:
        started.append(argv)
        raise AssertionError(f"a subprocess started: {argv}")

    def run(*argv: Any, **kw: Any) -> Any:
        started.append(argv)
        raise AssertionError(f"a subprocess started: {argv}")

    async def clone(cfg: Any, **kw: Any) -> str:
        started.append(("clone", cfg.git_dir))
        return "refused: a test"

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(bootstrap, "clone_mirror", clone)
    monkeypatch.setattr(bootstrap, "_MIRROR_JOBS", {})
    entry = {
        "org": ORG,
        "namespace": NS,
        "repo": "acme/x",
        "git_dir": str(tmp_path / "x.git"),
        "git_remote": "https://example.invalid/acme/x.git",
        "git_branch": "main",
        "scip_producer": "python",
        "scip_checkout_dir": str(tmp_path / "checkout-code-x"),
        "indexer": "external",
    }
    for name, value in {
        "code_intel_enabled": True,
        "code_self_service_enabled": False,  # the operator's entries alone
        "code_repos_json": json.dumps([entry]),
        "code_repo": "",
        "code_github_token": "",
    }.items():
        monkeypatch.setattr(settings, name, value)
    degradations.begin()
    yield
    assert not started, f"started for an entry indexed elsewhere: {started}"


def _entry() -> Any:
    cfg = repos.repo_for_namespace(ORG, NS)
    assert cfg is not None
    return cfg


@pytest.fixture(params=["absent", "none", "leftover", "mirror_here"])
def host(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """The hosts the gates answer alike on: one without the mirror directory, one that
    keeps no mirrors (LOOM_GIT_HISTORY=none), one with a directory left from the time
    the entry was local, and one whose every mirror a test counts as present."""
    if request.param == "none":
        monkeypatch.setattr(settings, "git_history", "none")
    elif request.param == "leftover":
        os.makedirs(_entry().git_dir)
    elif request.param == "mirror_here":
        request.getfixturevalue("mirror_here")
    return str(request.param)


async def test_the_gates_answer_the_entrys_reason(host: str) -> None:
    from server.code.app import memory_links

    cfg = _entry()
    assert await mirrors.history_dir(cfg) == ("", GAP)
    assert await mirrors.history_dir(cfg, clone=False) == ("", GAP)
    assert await mirrors.history_dir(cfg, op="code.read", head=HEAD) == ("", GAP)
    assert await mirrors.present_dir(cfg) == ""
    assert await mirrors.dir_on_disk(cfg) == ""
    assert not mirrors.clones_here(cfg)  # a read turned away is not one to retry
    # the memory link pass leaves the repository alone, and a lesson read finds no mirror
    assert await memory_links.mirror_gap(ORG, NS) == GAP
    assert await memory_links.mirror_here(ORG, NS, HEAD) is False
    assert await memory_links.descends(ORG, NS, "a" * 40, HEAD) is False


async def test_no_memory_link_is_stamped_at_the_head_of_an_entry_indexed_elsewhere(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A memory's code link is stamped as checked at the indexed head by the link pass
    and by the recheck, and each asks for the repository's mirror before it reads
    anything. An entry another Loom instance indexes has no mirror on any host: its
    memories wait behind the `*` marker, which names no commit, and its links are not
    rechecked. So nothing is stamped at the head of such an entry, whether a shipped
    index is half applied or applied to its end, and no check of it is there to defer."""
    from server.memory.app import code_link_pass, code_link_recheck, code_links

    async def never(*_a: Any, **_kw: Any) -> Any:
        raise AssertionError("the index of an entry indexed elsewhere was read for a link")

    monkeypatch.setattr(code_links, "_link", never)
    monkeypatch.setattr(code_links, "_insert_at_head", never)
    memory = {
        "mid": "m1",
        "org": ORG,
        "namespace": NS,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "m1",
        "status": "active",
        "tombstoned_at": None,
        "tags": [],
        "files": ["src/a.py"],
        "value": "claim",
        "inputs": "i",
    }
    result = code_link_pass.PassResult()
    waiting, linked = await code_links._link_repository(ORG, NS, [memory], {}, result)
    assert linked == [] and result.skipped == [f"link {ORG}/{NS}: {GAP}"]
    assert [(r["qualified_name"], r["state"], r["checked_commit"]) for r in waiting] == [
        ("*", "pending", "")
    ]
    assert await code_link_recheck._no_mirror(ORG, NS, result) is True
    assert result.skipped[-1] == f"recheck {ORG}/{NS}: {GAP}" and not result.errors


async def test_a_read_that_serves_without_the_mirror_says_the_entry_is_indexed_elsewhere(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.code.api.models_read import CodeReadInput
    from server.code.api.models_status import CodeRecentCommitsInput
    from server.code.app import index_status, read

    class Repo:
        async def recent_indexed_commits(self, org: str, ns: str, *, limit: int) -> list[Any]:
            return [{"commit": "a" * 40, "ingested_at": None, "files": 2, "pr_number": 7}]

        async def file_rows_for_paths(self, org: str, ns: str, paths: list[str]) -> Any:
            row = {"indexed_commit": HEAD, "blob_sha": "b" * 40, "chunk_count": 1, "lang": "py"}
            return {"src/a.py": row}

        async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
            return {"git_head": {"value": HEAD}}  # the marks a read of such an entry takes

    async def as_of(*_: Any, since: Any) -> dict[str, Any]:
        assert since.head == HEAD  # the block is handed the marks taken before the read
        return {}

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(read, "CodeRepo", Repo)
    monkeypatch.setattr(read, "index_as_of", as_of)
    monkeypatch.setattr(read, "schedule_code_trace", lambda **row: None)
    index_status.reset_repo_status_cache()
    try:
        commits = await index_status.handle_code_recent_commits(
            CodeRecentCommitsInput(org=ORG, namespace=NS, limit=5)
        )
    finally:
        index_status.reset_repo_status_cache()
    [row] = commits.rows
    assert (row.commit, row.subject, row.committed_at, row.files) == ("a" * 40, "", "", 2)
    assert degradations.current() == [f"git_mirror: commit_meta_unread ({GAP})"]

    degradations.begin()
    out = await read.handle_code_read(CodeReadInput(org=ORG, namespace=NS, ranges=["src/a.py:1-2"]))
    [indexed] = out.results
    assert (indexed.status, indexed.windows, indexed.indexed_commit) == ("unavailable", [], HEAD)
    assert degradations.current() == [f"git_mirror: source_unread ({GAP})"]


async def test_no_mirror_loop_names_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The entry is indexed (`git_head`), so the warm-up would clone a local entry's
    mirror; a directory left at its `git_dir` is one the host loop would fetch and gc."""
    from server.code.store import index as store

    class Repo:
        async def get_state(self, org: str, ns: str, key: str) -> str:
            return HEAD

        async def registry_rows(self) -> list[dict[str, Any]]:
            return []

    monkeypatch.setattr(store, "CodeRepo", Repo)
    cfg = _entry()
    assert await mirrors._clone_candidates() == []
    counted = {"ready": 0, "cloning": 0, "failed": {}, "absent": {}, "unpinned_merges": 0}
    assert mirrors.mirror_status() == counted
    assert mirrors.doctor_checks() == [("code_mirrors", "PASS", "0 mirrors present")]
    assert await mirrors._named_paths() == (set(), set())

    os.makedirs(cfg.git_dir)
    await mirrors.host_round()
    assert mirrors.mirror_status() == counted
    # no fetch lock, no gc lock, no mark: the round did not touch the directory
    assert os.listdir(tmp_path) == ["x.git"] and os.listdir(cfg.git_dir) == []


async def test_clone_and_fetch_refuse_an_externally_indexed_entry(tmp_path: Path) -> None:
    cfg = _entry()
    assert await _clone_mirror(cfg) == ELSEWHERE
    assert await _clone_mirror(cfg, pin=True) == ELSEWHERE
    assert await _fetch_mirror(cfg) == ELSEWHERE
    assert os.listdir(tmp_path) == []  # no lock file, no directory


class _State:
    """The entry state a pass reads and writes, keyed as `code_index_state` is."""

    def __init__(self, **values: str) -> None:
        self.values = {(ORG, NS, key): value for key, value in values.items()}
        self.written: list[tuple[str, str, str, str]] = []

    async def get_state(self, org: str, ns: str, key: str) -> str:
        return self.values.get((org, ns, key), "")

    async def set_state(self, org: str, ns: str, key: str, value: str, detail: str = "") -> None:
        self.values[(org, ns, key)] = value
        self.written.append((org, ns, key, value))


async def test_the_ingest_pass_registers_and_skips_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The pass gives the entry its directory row, so that roles can be granted on the
    namespace, and drops the fetch record a time this deployment indexed it left. It
    fetches and walks only the entry beside it."""
    from server.code.app.index import erasing, ingest_pass, registry
    from server.code.store import index as store
    from tests.unit.code_fixtures import repo_config

    external = _entry()
    local = repo_config(org=ORG, namespace="code-y", git_dir=str(tmp_path / "y.git"))
    state = _State(**{"tier_health:fetch": '{"state": "failing"}'})
    seen: dict[str, list[str]] = {"registered": [], "prefetched": [], "ran": []}

    async def registered(cfg: Any, **kw: Any) -> bool:
        seen["registered"].append(cfg.namespace)
        return True

    async def prefetched(cfgs: list[Any], result: Any) -> None:
        seen["prefetched"] += [c.namespace for c in cfgs]

    async def ran(cfg: Any, result: Any, budget: Any = None) -> None:
        seen["ran"].append(cfg.namespace)

    async def inactive() -> set[tuple[str, str]]:
        return set()

    monkeypatch.setattr(store, "CodeRepo", lambda: state)
    monkeypatch.setattr(registry, "ensure_registered", registered)
    monkeypatch.setattr(ingest_pass, "prefetch_mirrors", prefetched)
    monkeypatch.setattr(ingest_pass, "_run_repo", ran)
    monkeypatch.setattr(ingest_pass, "_inactive_namespaces", inactive)
    monkeypatch.setattr(
        ingest_pass, "selected_repos", lambda org="", namespace="": [external, local]
    )
    result = await ingest_pass.run_pass()
    assert seen == {"registered": [NS], "prefetched": ["code-y"], "ran": ["code-y"]}
    assert state.written == [(ORG, NS, "tier_health:fetch", "")] and result.errors == []

    async def erased(org: str, ns: str) -> bool:
        return ns == NS

    # while the namespace is being erased, the pass writes nothing of it
    monkeypatch.setattr(erasing, "being_erased", erased)
    state.values[(ORG, NS, "tier_health:fetch")] = '{"state": "failing"}'
    await ingest_pass.run_pass()
    assert seen["registered"] == [NS] and len(state.written) == 1
    assert seen["ran"] == ["code-y", "code-y"]


async def test_a_compiler_tier_skips_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The entry names the Python tier and holds that tier's failing record from a time
    this deployment indexed it: the tier's pass leaves the entry alone and drops the
    record, so it does not read as failing for ever."""
    from server.code.app.index import compiler_tier
    from server.code.store import index as store

    state = _State(**{"tier_health:python": '{"state": "failing"}'})
    ran: list[str] = []

    class Result:
        repos_checked = deltas_applied = 0

        def __init__(self) -> None:
            self.skipped: list[str] = []
            self.errors: list[str] = []

    async def run_repo(repo: Any, cfg: Any, result: Any) -> bool:
        ran.append(cfg.namespace)
        return True

    monkeypatch.setattr(store, "CodeRepo", lambda: state)
    result = await compiler_tier.run_tier(
        "code_scip_py_delta", "python", "scip_commit_py", Result(), run_repo
    )
    assert ran == [] and (result.repos_checked, result.skipped, result.errors) == (0, [], [])
    assert state.written == [(ORG, NS, "tier_health:python", "")]


async def test_an_externally_indexed_entry_owes_no_repository_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No pass of this deployment is owed to the entry: it is not counted among the
    repositories a job can be owed for, among those nothing indexes after a push, or
    among those whose memory links trail their indexed head."""
    from server.code.app import memory_links
    from server.code.app.index import ingest_trigger, sandbox

    class Stores:
        def __init__(self, ch: Any = None) -> None:
            pass

        async def state_values_for_keys(self, keys: list[str]) -> dict[str, dict[Any, str]]:
            return {key: ({(ORG, NS): HEAD} if key == "git_head" else {}) for key in keys}

    async def no_passes(prefix: str, days: int, *, ch: Any = None) -> list[Any]:
        return []

    assert [c.namespace for c in repos.configured_repos()] == [NS]
    assert repos.known_repo_count() == 0 and repos.local_repos() == []
    monkeypatch.setattr(settings, "code_sandbox_required", False)
    assert not sandbox.job_owed()

    # the poller is off and no pass or refresh is on record
    monkeypatch.setattr(settings, "code_ingest_enabled", False)
    monkeypatch.setattr("server.workers.status_store.pass_summaries", no_passes)
    monkeypatch.setattr("server.code.store.index.CodeRepo", Stores)
    ingest_trigger.reset_for_tests()
    try:
        await ingest_trigger.refresh()
        assert ingest_trigger.untriggered() == 0
    finally:
        ingest_trigger.reset_for_tests()

    # its indexed head is past the mark of its memory links
    monkeypatch.setattr(memory_links, "CodeRepo", Stores)
    assert await memory_links.unchecked_heads() == {}

    # before the self-service registry is first read too
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    monkeypatch.setattr(repos, "_registry_loaded", False)
    assert repos.registry_unread() and repos.known_repo_count() == 0


def test_the_lag_gauges_count_no_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The lag probe counts the entries this deployment indexes itself. The entry is
    not among them, so its state rows add to no count and no stale-files read runs."""
    from server.observability import otel_probes
    from server.observability.state_inputs import state_inputs

    assert list(state_inputs().code_repos()) == []
    reads: list[str] = []

    class _Client:
        def query(self, sql: str, parameters: Any = None) -> Any:
            reads.append(sql)
            rows = [(ORG, NS, "git_head", HEAD, None), (ORG, NS, "clone_head", HEAD, None)]
            return type("Res", (), {"result_rows": rows})()

    monkeypatch.setattr(otel_probes, "_probe_client", _Client)
    out = otel_probes._probe_code_state()
    assert reads == [otel_probes._CODE_STATE_SQL]
    assert all(value == 0.0 for points in out.values() for value, _ in points), out


async def test_the_head_fill_reads_no_mirror_of_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A directory left at the entry's `git_dir` is not read for the heads of its open
    pull requests. The forge still fills them when the entry has a token."""
    import dataclasses

    from server.code.app.index import gitrepo
    from server.code.workers import pr_history

    cfg = _entry()
    os.makedirs(cfg.git_dir)
    row = {"number": 7, "head_sha": "", "base_sha": "", "files": []}
    asked: list[str] = []
    written: list[Any] = []

    async def local_pull_heads(git_dir: str) -> dict[int, str]:
        asked.append(git_dir)
        return {7: "7" * 40}

    async def from_the_forge(entry: Any, rows: list[Any], *, limit: int) -> list[Any]:
        return [{**r, "head_sha": "8" * 40} for r in rows]

    class Repo:
        async def open_prs_for_head_fill(self, org: str, ns: str, *, limit: int) -> list[Any]:
            return [row]

        async def insert_rows(self, table: str, rows: list[Any]) -> None:
            written.extend(rows)

    monkeypatch.setattr(gitrepo, "local_pull_heads", local_pull_heads)
    monkeypatch.setattr(pr_history, "_fill_from_github", from_the_forge)
    monkeypatch.setattr(settings, "code_gh_items_enabled", True)
    result = pr_history.CodePrHistoryResult()
    await pr_history._fill_pr_heads(cfg, Repo(), result)
    assert (asked, written, result.heads_filled, result.errors) == ([], [], 0, [])

    await pr_history._fill_pr_heads(dataclasses.replace(cfg, github_token="t"), Repo(), result)
    assert asked == [] and [r["head_sha"] for r in written] == ["8" * 40]
    assert result.heads_filled == 1


async def test_refresh_reindex_and_add_branch_refuse_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each answers a 422 that names the entry's indexer, before it writes a state row,
    starts a pass or asks the remote. This host has no repository-job sandbox, which an
    added branch needs: the refusal still names the indexer."""
    from server.code.api.models_ingest import CodeRefreshInput, CodeReindexInput
    from server.code.api.models_repos import CodeRepoAddBranchInput
    from server.code.app import admin, ingest, repo_admin
    from server.code.app.index import ingest_pass, repo_registry
    from server.code.store import index as store
    from server.core.errors import ValidationError

    state = _State()
    started: list[str] = []

    async def refreshed(**kw: Any) -> list[Any]:
        return []

    async def a_pass(org: str = "", namespace: str = "") -> None:
        started.append("pass")

    async def a_remote_job(*args: Any, **kw: Any) -> str:
        started.append("remote")
        return HEAD

    for module in (ingest, admin, store):
        monkeypatch.setattr(module, "CodeRepo", lambda: state)
    monkeypatch.setattr(ingest_pass, "run_pass", a_pass)
    monkeypatch.setattr(repo_registry, "remote_has_branch", a_remote_job)
    monkeypatch.setattr(repo_registry, "refresh_db_repos", refreshed)
    monkeypatch.setattr(repos, "_registry_repos", [])
    monkeypatch.setattr(repos, "_page_namespaces", frozenset())
    # a branch is added from the page
    monkeypatch.setattr(settings, "code_self_service_enabled", True)
    calls: list[tuple[Any, Any, str]] = [
        (
            ingest.handle_code_refresh,
            CodeRefreshInput(org=ORG, namespace=NS),
            f"{ORG}/{NS} {ELSEWHERE}: this deployment runs no ingest pass for it",
        ),
        (
            admin.handle_code_reindex,
            CodeReindexInput(org=ORG, namespace=NS, git_head=HEAD),
            f"{ORG}/{NS} {ELSEWHERE}: its indexed commit moves only when that instance ships",
        ),
        (
            repo_admin.handle_code_repo_add_branch,
            CodeRepoAddBranchInput(org=ORG, namespace=NS, branch="release/1"),
            f"{NS} {ELSEWHERE}: this deployment cannot fetch a branch of it",
        ),
    ]
    for handler, request, message in calls:
        with pytest.raises(ValidationError) as refused:
            await handler(request)
        detail = refused.value.to_detail()
        assert (refused.value.status_code, detail["code"]) == (422, "INDEXED_ELSEWHERE")
        assert detail["message"] == message
    assert state.written == [] and started == []


async def test_repos_and_status_name_the_indexer(monkeypatch: pytest.MonkeyPatch) -> None:
    """`code.index_status` and each `code.repos` row of the entry, the request-only one
    too, say that another instance builds its index. Until an index of it arrives that is
    the one gap its status names: no first pass, mirror fetch or compiler tier of this
    deployment is owed to it."""
    from server.code.api.models_repos import CodeReposInput
    from server.code.app import index_status
    from server.code.app import repos as listing

    indexed = {"head": ""}

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            head = {"value": indexed["head"], "detail": "", "updated_at": None}
            return {"git_head": head} if indexed["head"] else {}

        async def all_state_many(self, pairs: list[tuple[str, str]]) -> dict[Any, Any]:
            return {pair: await self.all_state(*pair) for pair in pairs}

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return {"pyproject.toml"}  # the tree calls for the Python tier, which has not run

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    readable = {"gate": True}

    async def gate(auth: Any, cfg: Any, state: Any) -> bool:
        return readable["gate"]

    async def directory(auth: Any) -> Any:
        key = (ORG, NS)
        return listing._DirectoryState({key: "approval"}, {key: "code"}, {}, {}, None)

    for module in (index_status, listing):
        monkeypatch.setattr(module, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    monkeypatch.setattr(listing, "_listing_gate", gate)
    monkeypatch.setattr(listing, "_repo_directory_state", directory)
    monkeypatch.setattr(listing, "_bound_trackers", nothing)
    cfg = _entry()
    index_status.reset_repo_status_cache()
    try:
        status = await index_status._repo_status(cfg)
        assert status.quality_warnings == [
            "No index of this entry has been received from its indexer yet."
        ]
        assert (status.indexer, status.compiler_candidates) == ("external", ["python"])
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.readable, row.indexer) == (True, "external")
        readable["gate"] = False
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.readable, row.indexer) == (False, "external")

        indexed["head"] = HEAD  # an index of the entry has arrived
        assert (await index_status._repo_status(cfg)).quality_warnings == []
    finally:
        index_status.reset_repo_status_cache()


async def test_a_commit_is_not_ready_while_a_shipment_is_half_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One round of a shipment to B has been applied over the index at A, whose state
    still names A as its head. `code.index_status` for A answers not ready and names the
    shipment, where it said ready with no path changed. Once the shipment has reached
    its end, B is ready. The state is read sequentially consistent, in the statement
    that reads the head."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status
    from server.code.app.index import commit_coverage as cc
    from server.core.ch import sequential_reads_active

    a, b = "a" * 40, "b" * 40
    state: dict[str, Any] = {
        "git_head": {"value": a, "detail": "", "updated_at": None},
        "index_shipment_unfinished": {"value": "batch-2", "detail": b},
    }
    reads: list[bool] = []

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            reads.append(sequential_reads_active())
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    index_status.reset_repo_status_cache()
    try:
        asked = CodeIndexStatusInput(org=ORG, namespace=NS, commit=a)
        cov = (await index_status.handle_code_index_status(asked)).commit_coverage
        assert cov is not None and not cov.ready
        assert (cov.waiting_on, cov.paths_changed_count) == ([cc.SHIPMENT_UNFINISHED], -1)

        state["git_head"] = {"value": b, "detail": "", "updated_at": None}
        del state["index_shipment_unfinished"]  # the shipment has reached its end
        asked = CodeIndexStatusInput(org=ORG, namespace=NS, commit=b)
        cov = (await index_status.handle_code_index_status(asked)).commit_coverage
        assert cov is not None and cov.ready and cov.paths_changed_count == 0
        # the read a commit is judged on, once per call; the cached status reads its own
        assert reads.count(True) == 2
    finally:
        index_status.reset_repo_status_cache()


async def test_a_commit_is_unknown_when_the_state_read_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The status holds A as its head, from a read before a shipment to B began. One
    round of that shipment has been applied, and the state read a commit is judged on
    fails. The cached heads cannot say whether a shipment is half applied: A is not
    ready, its coverage is not checked and claims no changed path, where it was ready
    with none changed, and the fast tier's lag is unknown, not the 0 the cached status
    counted."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status
    from server.code.app.index import commit_coverage as cc
    from server.core.ch import sequential_reads_active

    a, tip = "a" * 40, "e" * 40
    shipped = {"commit": a, "remote_head": tip, "ahead": 0, "complete": True}
    state: dict[str, Any] = {
        "git_head": {"value": a, "detail": "", "updated_at": None},
        "clone_head": {"value": tip, "detail": "main", "updated_at": None},
        "index_shipment": {"value": "batch-1", "detail": json.dumps(shipped)},
        "tier_health:ingest": {"value": '{"state": "failing"}'},
    }
    down = {"read": False}

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            if down["read"] and sequential_reads_active():
                raise RuntimeError("the replica did not answer")
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    index_status.reset_repo_status_cache()
    asked = CodeIndexStatusInput(org=ORG, namespace=NS, commit=a)
    try:
        out = await index_status.handle_code_index_status(asked)
        cov = out.commit_coverage
        assert cov is not None and cov.ready  # the status is cached with A as its head
        assert out.fast_tier_lag == 0  # and at the remote tip of its last shipment

        state["index_shipment_unfinished"] = {"value": "batch-2", "detail": "b" * 40}
        down["read"] = True
        out = await index_status.handle_code_index_status(asked)
        cov = out.commit_coverage
        assert cov is not None and not cov.ready and cov.fast is None
        assert (cov.waiting_on, cov.paths_changed_count) == ([cc.STATE_UNREAD], -1)
        assert out.fast_tier_lag == -1  # not the lag the cached status counted
        [row] = [t for t in out.tier_health if t.tier == "ingest"]
        assert row.lag_commits == -1  # the tier that advances the head, alike
        # the full map leaves out the kept shipment rows, which would pass for current
        whole = await index_status.handle_code_index_status(
            CodeIndexStatusInput(org=ORG, namespace=NS)
        )
        shipped_rows = {"index_shipment", "index_shipment_unfinished", "index_shipment_chain"}
        assert whole.state and not shipped_rows & set(whole.state)
        assert whole.state["git_head"]["value"] == a and whole.fast_tier_lag == -1
    finally:
        index_status.reset_repo_status_cache()


async def test_the_coverage_report_names_no_commit_while_a_shipment_is_half_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`code.coverage` counts the rows the index holds. While a shipment to B is half
    applied over A those rows are of two commits, so the report is as of no commit;
    once the shipment has reached its end it is as of B. The marks are read again after
    the counts: a shipment that begins while they are read leaves the report as of no
    commit too. Every read is sequentially consistent."""
    from server.code.api.models_status import CodeCoverageInput
    from server.code.app import index_status
    from server.core.ch import sequential_reads_active

    b = "b" * 40
    state: dict[str, Any] = {
        "git_head": {"value": "a" * 40},
        "index_shipment_unfinished": {"value": "batch-2", "detail": b},
    }
    reads: list[bool] = []

    begins: list[str] = []

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            reads.append(sequential_reads_active())
            return dict(state)

        async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
            reads.append(sequential_reads_active())
            return {key: state[key] for key in keys if key in state}

    async def counted(repo: Any, org: str, ns: str, state_read: Any, **kw: Any) -> Any:
        if begins:  # a shipment begins while the counts are read
            state["index_shipment_unfinished"] = {"value": begins.pop(), "detail": "c" * 40}
        empty = {"files": [], "chunks": [], "symbols": [], "edges": [], "misc": {}, "text_exts": []}
        return empty, None

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_coverage_cached", counted)
    asked = CodeCoverageInput(org=ORG, namespace=NS)
    assert (await index_status.handle_code_coverage(asked)).as_of_commit == ""
    state.pop("index_shipment_unfinished")
    state["git_head"] = {"value": b}  # the shipment has reached its end
    assert (await index_status.handle_code_coverage(asked)).as_of_commit == b
    # the state before the counts, then the marks after them, each sequentially consistent
    assert reads == [True, True, True]
    begins.append("batch-3")
    assert (await index_status.handle_code_coverage(asked)).as_of_commit == ""
    assert reads[3:] == [True, True]


async def test_the_fast_tier_lag_is_unknown_while_a_shipment_is_half_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The last shipment left the index at the remote tip it saw: the fast tier's lag is
    0. While the next shipment is half applied the rows are of two commits, so how far
    behind the index is cannot be told: the lag is -1, in the status a call computes and
    in `code.index_status` over a status cached from before. Once the shipment has
    reached its end it is counted again."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status

    tip = "e" * 40
    shipped = {"commit": HEAD, "remote_head": tip, "ahead": 0, "complete": True}
    state: dict[str, Any] = {
        "git_head": {"value": HEAD, "detail": "snapshot", "updated_at": None},
        "clone_head": {"value": tip, "detail": "main", "updated_at": None},
        "index_shipment": {"value": "batch-1", "detail": json.dumps(shipped)},
        "tier_health:ingest": {"value": '{"state": "failing"}'},
    }

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    spans: list[dict[str, Any]] = []
    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    monkeypatch.setattr(index_status, "set_code_span_attributes", lambda **kw: spans.append(kw))
    asked = CodeIndexStatusInput(org=ORG, namespace=NS)

    def ingest_lag(out: Any) -> int:
        [row] = [t for t in out.tier_health if t.tier == "ingest"]
        return int(row.lag_commits)

    index_status.reset_repo_status_cache()
    try:
        out = await index_status.handle_code_index_status(asked)
        assert (out.fast_tier_lag, ingest_lag(out), spans[-1]["stale"]) == (0, 0, False)
        state["index_shipment_unfinished"] = {"value": "batch-2", "detail": "b" * 40}
        # over the status cached from before: the headline, the tier's row and the span
        out = await index_status.handle_code_index_status(asked)
        assert (out.fast_tier_lag, ingest_lag(out), spans[-1]["stale"]) == (-1, -1, True)
        cached = await index_status._repo_status_cached(_entry())
        assert ingest_lag(cached) == 0  # the cached row itself is left as it was
        # the shipment rows of the `state` map are this call's, which names the shipment
        assert "index_shipment_unfinished" not in cached.state
        assert out.state["index_shipment_unfinished"]["value"] == "batch-2"
        assert out.state["index_shipment"]["value"] == "batch-1"
        assert (await index_status._repo_status(_entry(), state=state)).fast_tier_lag == -1
        state["index_shipment_unfinished"]["value"] = ""  # the shipment has reached its end
        assert (await index_status._repo_status(_entry(), state=state)).fast_tier_lag == 0
    finally:
        index_status.reset_repo_status_cache()


async def test_the_coverage_counts_move_with_a_shipment_of_the_head_s_own_commit() -> None:
    """The coverage counts are remembered and published under a key. For an entry
    another Loom instance indexes it holds the shipment marks: after a complete snapshot
    of the head's own commit the counts are computed again, though the head did not
    move. While a shipment is half applied nothing is remembered or published, and the
    row the last applied batch published answers."""
    import json as _json

    from server.code.app import index_status
    from server.code.store.index import counts_fingerprint

    cov = {"files": [], "chunks": [], "symbols": [], "edges": [], "misc": {}, "text_exts": []}
    refreshed: list[str] = []

    class Repo:
        async def refresh_coverage(self, org: str, ns: str, *, fingerprint: str) -> Any:
            refreshed.append(fingerprint)
            return cov, {"code_files": len(refreshed)}, None

    def state(applied: str, unfinished: str = "", published: str = "") -> dict[str, Any]:
        row = {"value": _json.dumps({"cov": cov, "gaps": {"code_files": 0}}), "detail": published}
        return {
            "git_head": {"value": HEAD},
            "index_shipment": {"value": applied},
            "index_shipment_unfinished": {"value": unfinished},
            "coverage": row,
        }

    index_status._coverage_cache.clear()
    try:
        first = state("batch-1")
        first["coverage"]["detail"] = counts_fingerprint(first, shipped=True)
        assert await index_status._coverage_cached(Repo(), ORG, NS, first, shipped=True) == (
            cov,
            {"code_files": 0},
        )
        # a complete snapshot of the same commit has reached its end: computed again
        again = state("batch-2", published=first["coverage"]["detail"])
        got = await index_status._coverage_cached(Repo(), ORG, NS, again, shipped=True)
        assert got == (cov, {"code_files": 1})
        assert refreshed == [counts_fingerprint(again, shipped=True)]
        kept = index_status._coverage_cache.get((ORG, NS))

        half = state("batch-2", unfinished="batch-3", published=refreshed[0])
        got = await index_status._coverage_cached(Repo(), ORG, NS, half, shipped=True)
        assert got == (cov, {"code_files": 0})  # the row the last applied batch published
        assert len(refreshed) == 1 and index_status._coverage_cache.get((ORG, NS)) == kept
    finally:
        index_status._coverage_cache.clear()


async def test_the_search_coverage_note_keys_a_shipped_entry_s_counts_by_its_marks() -> None:
    """The note a `code.search` answer carries reads the table counts. For an entry
    another Loom instance indexes their key holds the shipment marks and its state is
    read sequentially consistent. While a shipment is half applied nothing counted is
    kept or published: the counts row published with the state makes the note, and
    during a first shipment, which has none, the answer carries no note and no table is
    counted. A namespace indexed here keeps the key it had."""
    from server.code.app import common
    from server.code.store.index import counts_fingerprint, state_fingerprint
    from server.core.ch import sequential_reads_active

    low = {"code_chunks": 10, "code_chunks_embedded": 2, "code_chunks_embeddable": 10}
    state: dict[str, Any] = {
        "git_head": {"value": HEAD},
        "index_shipment": {"value": "batch-1"},
        "index_shipment_unfinished": {"value": "batch-2"},
    }
    reads: list[bool] = []
    asked: list[dict[str, Any]] = []

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            reads.append(sequential_reads_active())
            return state

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            asked.append(kw)
            shared = kw.get("shared_state")
            return json.loads(shared["value"]) if shared else low

    # a first shipment half applied: no counts row, no note, nothing counted
    assert await common._coverage_note(Repo(), ORG, NS) == ("", "")  # type: ignore[arg-type]
    assert asked == [] and reads == [True]

    # a later shipment half applied: the row the last applied batch published
    state["table_counts"] = {"value": json.dumps(low), "detail": "an earlier key"}
    note, failed = await common._coverage_note(Repo(), ORG, NS)  # type: ignore[arg-type]
    assert note.startswith("lexical only until embeddings finish") and failed == ""
    [shipped] = asked
    assert not shipped["keep"] and shipped["shared_state"] == state["table_counts"]
    assert shipped["fingerprint"] == counts_fingerprint(state, shipped=True)
    assert shipped["fingerprint"].endswith("|batch-1|batch-2")

    # a namespace indexed here: the key it had, kept, no row handed in, as before
    del state["table_counts"]
    note, _ = await common._coverage_note(Repo(), ORG, "code-here")  # type: ignore[arg-type]
    here = asked[-1]
    assert note.startswith("lexical only") and reads[-1] is False
    assert here == {
        "fingerprint": state_fingerprint(state),
        "max_age_s": here["max_age_s"],
        "keep": True,
    }


async def test_the_stats_command_keys_a_shipped_entry_s_counts_by_its_marks(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`loom code stats` prints the table counts. For an entry another Loom instance
    indexes it asks them under the key with the shipment marks, and keeps and publishes
    nothing while a shipment is half applied; a namespace indexed here asks under the key
    it had."""
    import argparse

    from server.cli import code_maintenance
    from server.code.store import index as code_store
    from server.code.store.index import counts_fingerprint

    state: dict[str, Any] = {
        "git_head": {"value": HEAD, "updated_at": None},
        "index_shipment": {"value": "batch-1", "updated_at": None},
        "index_shipment_unfinished": {"value": "batch-2", "updated_at": None},
    }
    asked: list[dict[str, Any]] = []
    namespace = {"ns": NS}

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return state

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            asked.append(kw)
            return {"code_files": 1}

    async def connected(*args: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(code_maintenance, "connect_declared", connected)
    monkeypatch.setattr(code_maintenance, "_identity", lambda args: (ORG, namespace["ns"]))
    monkeypatch.setattr(code_store, "CodeRepo", Repo)
    assert await code_maintenance._stats(argparse.Namespace()) == 0
    namespace["ns"] = "code-here"
    assert await code_maintenance._stats(argparse.Namespace()) == 0
    shipped, here = asked
    assert shipped == {"fingerprint": counts_fingerprint(state, shipped=True), "keep": False}
    assert here == {"fingerprint": counts_fingerprint(state), "keep": True}
    assert "code_files" in capsys.readouterr().out


def test_no_published_lag_is_filled_in_while_a_shipment_is_half_applied() -> None:
    """A host without the mirror reads the lag another process published, and for an
    entry another Loom instance indexes the last shipment's `ahead` when that lag is
    unknown. While the state names an unfinished shipment the lag is -1 for the status
    and an answer's block, whatever a snapshot from before counted. The tier health
    reads -1 for such an entry, since no ingest pass here counts a lag for it. After the
    shipment's end the lag is counted again, and an entry indexed here reads the snapshot
    as before."""
    from server.code.app import index_status
    from server.code.app.index import tier_health as health_reads

    tip = "e" * 40
    shipped = {"commit": HEAD, "remote_head": tip, "ahead": 2, "complete": False}
    snapshot = {"git_head": HEAD, "clone_head": tip, "fast_tier_lag": 2, "compiler_tiers": []}
    state: dict[str, Any] = {
        "git_head": {"value": HEAD},
        "index_shipment": {"value": "batch-1", "detail": json.dumps(shipped)},
        "status_snapshot": {"value": json.dumps(snapshot)},
        "index_shipment_unfinished": {"value": "batch-2"},
    }
    marks = {"git_head": HEAD}
    assert index_status.published_lags(state, marks, tip, shipped=True) == {"git_head": -1}
    assert health_reads._published_lag(state, "ingest") == -1  # no ingest pass counted one
    # an entry indexed here leaves such a row inert: the snapshot's lag, as before
    assert index_status.published_lags(state, marks, tip) == {"git_head": 2}
    state["index_shipment_unfinished"]["value"] = ""  # the shipment has reached its end
    assert index_status.published_lags(state, marks, tip, shipped=True) == {"git_head": 2}
    del state["status_snapshot"]  # no snapshot: the last shipment's own count
    assert index_status.published_lags(state, marks, tip, shipped=True) == {"git_head": 2}


async def test_a_block_made_stale_by_a_shipment_to_another_namespace_says_stale() -> None:
    """An answer that reads a second namespace (the base namespace of
    `code.verify_citations`) takes that namespace's marks before its rows, and its own
    block is stale when a shipment moved there since. That block says `stale`, the word
    every block with the reason `shipment_unfinished` says, also when its own lag is
    unknown."""
    from server.code.app import common

    state: dict[str, Any] = {"git_head": {"value": HEAD}, "index_shipment": {"value": "b-1"}}

    class Repo:
        async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
            return {key: state[key] for key in keys if key in state}

    async def own_block(repo: Any, org: str, ns: str, **kw: Any) -> dict[str, Any]:
        return {"commit": "c" * 40, "lag_commits": -1, "stale": False, "status": "unknown"}

    across = common.AsOfAcross(own_block, Repo(), ORG, "code-lead", None)  # type: ignore[arg-type]
    await across.also(NS)
    state["index_shipment_unfinished"] = {"value": "b-2"}  # a shipment there began
    block = await across.after()
    assert (block["stale"], block["stale_reason"], block["status"]) == (
        True,
        "shipment_unfinished",
        "stale",
    )


async def test_the_status_s_heads_and_lag_are_of_the_call_s_own_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`code.index_status` without a commit serves a status cached for a while. For an
    entry another Loom instance indexes, a shipment applied since moved the head, the
    tip, the time of the last shipment and its lag: the answer takes all of them from
    the call's own state read, which it makes anyway, beside the shipment rows of that
    read. Nothing else is read."""
    from datetime import datetime as _dt

    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status

    a0, a1, tip0, tip1 = "a" * 40, "b" * 40, "e" * 40, "f" * 40
    t0, t1 = _dt(2026, 1, 1, 9), _dt(2026, 1, 1, 10)

    def shipped_at(head: str, tip: str, ahead: int, at: Any, batch: str) -> dict[str, Any]:
        row = {"commit": head, "remote_head": tip, "ahead": ahead, "complete": True}
        return {
            "git_head": {"value": head, "detail": "snapshot", "updated_at": at},
            "clone_head": {"value": tip, "detail": "main", "updated_at": at},
            "index_shipment": {"value": batch, "detail": json.dumps(row), "updated_at": at},
        }

    state = shipped_at(a0, tip0, 3, t0, "batch-1")
    reads: list[str] = []

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            reads.append(ns)
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    asked = CodeIndexStatusInput(org=ORG, namespace=NS)
    index_status.reset_repo_status_cache()
    try:
        out = await index_status.handle_code_index_status(asked)
        assert (out.git_head, out.clone_head, out.fast_tier_lag) == (a0, tip0, 3)
        state = shipped_at(a1, tip1, 0, t1, "batch-2")  # applied since the status was cached
        state["tier_health:ingest"] = {"value": '{"state": "failing"}'}  # recorded since
        reads.clear()
        out = await index_status.handle_code_index_status(asked)
        assert (out.git_head, out.clone_head, out.fast_tier_lag) == (a1, tip1, 0)
        assert out.clone_fetched_at.startswith("2026-01-01T10:00")
        assert out.state["index_shipment"]["value"] == "batch-2"
        # every row of the map, and the tier health, of that same read
        assert sorted(out.state) == sorted(state)
        assert (out.state["git_head"]["value"], out.state["clone_head"]["value"]) == (a1, tip1)
        assert [(t.tier, t.lag_commits) for t in out.tier_health] == [("ingest", 0)]
        assert reads == [NS]  # the one state read the call makes anyway
        cached = await index_status._repo_status_cached(_entry())
        assert (cached.git_head, cached.fast_tier_lag) == (a0, 3)  # left as it was
    finally:
        index_status.reset_repo_status_cache()


async def test_the_status_of_a_shipped_entry_is_built_from_the_call_s_own_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`code.index_status` keeps a status for a while. For an entry another Loom instance
    indexes whose state read succeeds, the answer is built from that one read, not from
    the kept status with fields replaced. Over a status kept from before the first
    shipment there is no warning that no index arrived. When the Python compiler
    watermark then advances, the tier card, the tier health and the headline
    (`scip_commit`, `scip_lag`, `fast_tier_lag`, the warnings) are all of the new read.
    The kept status is left as it was, and each call makes one store read: the state."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status

    tip, p1, p2 = "e" * 40, "1" * 40, "2" * 40

    def shipped(py_commit: str, py_lag: int) -> dict[str, Any]:
        snap = {
            "git_head": HEAD,
            "clone_head": tip,
            "fast_tier_lag": 0,
            "compiler_tiers": [
                {"watermark_key": "scip_commit_py", "commit": py_commit, "lag": py_lag}
            ],
        }
        row = {"commit": HEAD, "remote_head": tip, "ahead": 0, "complete": True}
        return {
            "git_head": {"value": HEAD, "detail": "snapshot", "updated_at": None},
            "clone_head": {"value": tip, "detail": "main", "updated_at": None},
            "index_shipment": {"value": "batch-1", "detail": json.dumps(row)},
            "scip_commit_py": {"value": py_commit, "detail": "", "updated_at": None},
            "status_snapshot": {"value": json.dumps(snap)},
            "table_counts": {"value": json.dumps({"code_files": 4})},
            "tier_health:python": {"value": '{"state": "failing"}'},
        }

    state: dict[str, Any] = {}  # before the first shipment
    calls: list[str] = []

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            calls.append("all_state")
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            calls.append("table_counts")  # kept by its key, or the row in the state
            return dict(json.loads((kw.get("shared_state") or {}).get("value") or "{}"))

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            calls.append("live_paths_present")
            return {"pyproject.toml"}

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            calls.append("live_paths_named")
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    asked = CodeIndexStatusInput(org=ORG, namespace=NS)
    received = "No index of this entry has been received from its indexer yet."
    index_status.reset_repo_status_cache()
    try:
        before = await index_status.handle_code_index_status(asked)
        assert before.quality_warnings == [received] and before.git_head == ""
        kept = await index_status._repo_status_cached(_entry())
        kept_dump = kept.model_dump()

        for py_commit, py_lag in ((p1, 3), (p2, 0)):
            state = shipped(py_commit, py_lag)
            calls.clear()
            out = await index_status.handle_code_index_status(asked)
            [card] = [t for t in out.compiler_tiers if t.producer == "python"]
            [health] = [t for t in out.tier_health if t.tier == "python"]
            assert (card.commit, card.lag, health.lag_commits) == (py_commit, py_lag, py_lag)
            assert (out.scip_commit, out.scip_lag) == (py_commit, py_lag)  # the headline
            assert (out.scip_commit_py, out.scip_py_lag) == (py_commit, py_lag)
            assert (out.git_head, out.fast_tier_lag, out.quality_warnings) == (HEAD, 0, [])
            assert out.state["scip_commit_py"]["value"] == py_commit
            assert out.compiler_candidates == kept.compiler_candidates  # not read again
            assert out.counts == {"code_files": 4}
            # one statement: the state read; the counts are a kept lookup, the tree unread
            assert calls == ["all_state", "table_counts"]
        assert kept.model_dump() == kept_dump  # the kept status is not mutated
    finally:
        index_status.reset_repo_status_cache()


async def test_the_status_of_a_first_shipment_half_applied_counts_no_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """While an entry's first shipment is half applied no counts row is published yet,
    and nothing counted then is kept: the status counts no table, its counts are empty
    and the fields derived from them read as for counts that do not carry them."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status
    from server.code.store.index import status as code_status

    state: dict[str, Any] = {"index_shipment_unfinished": {"value": "batch-1"}}
    scans: list[str] = []

    class CH:
        async def query_one(self, sql: str, params: Any = None, **kw: Any) -> Any:
            scans.append(sql)
            return {"n": 9}

    class Repo(code_status.StatusMixin):
        def __init__(self) -> None:
            super().__init__(ch=CH())  # type: ignore[arg-type]

        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return dict(state)

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    code_status._COUNTS_CACHE.clear()
    index_status.reset_repo_status_cache()
    try:
        out = await index_status.handle_code_index_status(
            CodeIndexStatusInput(org=ORG, namespace=NS)
        )
        assert out.counts == {} and not [q for q in scans if "count()" in q]
        assert (out.chunks_total, out.chunks_embedded, out.embedding_coverage) == (0, 0, 1.0)
    finally:
        index_status.reset_repo_status_cache()


async def test_an_entry_is_not_searchable_while_its_first_shipment_is_half_applied(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """While an entry's first shipment is half applied it has no published head, and
    its counts are either not known (left empty) or all zero, from a status read before
    the first upload: either way the coverage derived from them is full. `code.repos`
    does not call an entry another Loom instance indexes searchable before it has a
    head; after the shipment's end the counts decide, as before."""
    from server.code.api.models_repos import CodeReposInput
    from server.code.app import index_status
    from server.code.app import repos as listing

    # a status read before the first upload published all-zero counts, with the
    # embedding columns: zero embeddable chunks read as full coverage
    zero = {"code_chunks": 0, "code_chunks_embedded": 0, "code_chunks_embeddable": 0}
    state: dict[str, Any] = {
        "index_shipment_unfinished": {"value": "batch-1"},
        "table_counts": {"value": json.dumps(zero)},
    }

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return dict(state)

        async def all_state_many(self, pairs: list[tuple[str, str]]) -> dict[Any, Any]:
            return {pair: dict(state) for pair in pairs}

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            shared = kw.get("shared_state")
            return dict(json.loads(shared["value"])) if shared else {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    async def gate(auth: Any, cfg: Any, state: Any) -> bool:
        return True

    async def directory(auth: Any) -> Any:
        key = (ORG, NS)
        return listing._DirectoryState({key: "approval"}, {key: "code"}, {}, {}, None)

    for module in (index_status, listing):
        monkeypatch.setattr(module, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    monkeypatch.setattr(listing, "_listing_gate", gate)
    monkeypatch.setattr(listing, "_repo_directory_state", directory)
    monkeypatch.setattr(listing, "_bound_trackers", nothing)
    index_status.reset_repo_status_cache()
    try:
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.git_head, row.counts, row.searchable) == ("", zero, False)
        assert row.embedding_coverage == 1.0  # the coverage alone would say searchable
        state.pop("table_counts")  # and with no counts row at all
        index_status.reset_repo_status_cache()
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.git_head, row.counts, row.searchable) == ("", {}, False)

        counted = {"code_chunks": 4, "code_chunks_embedded": 4, "code_chunks_embeddable": 4}
        state.clear()  # the shipment has reached its end, and its counts are published
        state["git_head"] = {"value": HEAD, "detail": "snapshot", "updated_at": None}
        state["table_counts"] = {"value": json.dumps(counted)}
        index_status.reset_repo_status_cache()
        [row] = (await listing.handle_code_repos(CodeReposInput(org=ORG))).repos
        assert (row.git_head, row.searchable) == (HEAD, True)
    finally:
        index_status.reset_repo_status_cache()


async def test_a_shipped_entry_s_status_names_no_note_of_the_kept_status_s_reads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The answer of a shipped entry whose state read succeeds takes only the compiler
    candidates of the kept status: a read that failed while that status was built is
    not named by an answer that did not make it, except the manifest read the candidates
    come from. When it failed, the empty list is a fallback, and the answer says so."""
    from server.code.api.models_status import CodeIndexStatusInput
    from server.code.app import index_status

    state: dict[str, Any] = {"git_head": {"value": HEAD, "detail": "", "updated_at": None}}

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return dict(state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            raise ConnectionError("the tree did not answer")  # the kept status's read

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def ledger_unread(*args: Any, **kw: Any) -> Any:
        degradations.partial("code_index", "workers_unread", "the ledger did not answer")
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    monkeypatch.setattr(index_status, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", ledger_unread)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    asked = CodeIndexStatusInput(org=ORG, namespace=NS)
    index_status.reset_repo_status_cache()
    try:
        await index_status._repo_status_cached(_entry())  # kept, with both notes
        monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
        for _ in range(2):  # the kept status served from the cache
            degradations.begin()
            out = await index_status.handle_code_index_status(asked)
            assert out.git_head == HEAD and out.compiler_candidates == []
            noted = degradations.current()
            assert [n for n in noted if "compiler_inference_unread" in n]  # with the list
            assert not [n for n in noted if "workers_unread" in n]  # the kept status's own
    finally:
        index_status.reset_repo_status_cache()


async def test_a_mirror_command_refuses_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each `loom code` command that reads or writes the entry's mirror exits with where
    to run it, before it connects. `backfill --phase embed` reads the database alone and
    still runs."""
    import argparse

    from server.cli import code_backfill, code_maintenance, code_run, code_scip

    sentence = f"{ORG}/{NS} {ELSEWHERE}: run this command on that instance"

    def args(**more: Any) -> argparse.Namespace:
        return argparse.Namespace(org=ORG, namespace=NS, **more)

    connected: list[str] = []

    async def connect(*given: Any, **kw: Any) -> None:
        connected.append("connected")

    for module in (code_maintenance, code_scip, code_backfill):
        monkeypatch.setattr(module, "connect_code_plane", connect)
    for module in (code_maintenance, code_scip):
        monkeypatch.setattr(module, "connect_declared", connect)
    commands: list[tuple[Any, tuple[Any, ...]]] = [
        (code_maintenance._init, (args(),)),
        (code_maintenance._reconcile, (args(),)),
        (code_maintenance._lint_instructions, (args(),)),
        (code_maintenance._repack, (args(),)),
        (code_scip._scip_full, (args(),)),
        (code_backfill._backfill, (args(phase="index", workers=None),)),
        (code_backfill.worker_run, (args(), HEAD, 1)),
    ]
    for command, given in commands:
        with pytest.raises(SystemExit) as refused:
            await command(*given)
        assert str(refused.value) == sentence
    assert connected == []
    with pytest.raises(SystemExit) as refused:
        code_run._local_entry(_entry())
    assert str(refused.value) == sentence

    embedded: list[tuple[str, str]] = []

    async def embed(repo: Any, org: str, ns: str, args: Any) -> int:
        embedded.append((org, ns))
        return 0

    monkeypatch.setattr(code_backfill, "_backfill_embed", embed)
    assert await code_backfill._backfill(args(phase="embed", workers=None)) == 0
    assert embedded == [(ORG, NS)]


async def test_retire_keeps_no_mirror_for_an_externally_indexed_entry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A directory at the entry's `git_dir` is not its mirror: it keeps no other entry's
    mirror alive, and retiring the entry removes nothing (the sweep takes what no entry
    names)."""
    from server.code.app.index import retire

    cfg = _entry()
    monkeypatch.setattr(settings, "code_repos_root", str(tmp_path))
    os.makedirs(cfg.git_dir)
    assert retire.mirror_still_used(cfg.git_dir, ORG, "code-other", [cfg]) is False
    assert await retire.remove_mirror_if_orphaned(cfg, [cfg]) is False
    assert os.listdir(tmp_path) == ["x.git"]


async def test_an_externally_indexed_entry_is_stale_by_its_shipments_lag_not_by_age(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """This deployment fetches nothing for the entry, and a quiet repository ships
    nothing: the last shipment may be a day old with the index at the tip. Its freshness
    is how far the remote tip was ahead when that shipment was built, which the
    `index_shipment` row keeps; no host counts commits for it."""
    import dataclasses
    from datetime import UTC, datetime, timedelta

    from server.code.app import common, index_status, memory_links, prose_candidates
    from server.code.domain.index import state as index_state
    from server.core.ch import sequential_reads_active

    many_reads: list[tuple[list[str], bool]] = []

    tip = "e" * 40
    day_old = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=1)
    shipped = {"commit": HEAD, "remote_head": tip, "ahead": 2, "complete": False}
    state: dict[str, Any] = {
        "git_head": {"value": HEAD, "detail": "snapshot", "updated_at": day_old},
        "clone_head": {"value": tip, "detail": "main", "updated_at": day_old},
        "index_shipment": {
            "value": "batch-1",
            "detail": json.dumps(shipped),
            "updated_at": day_old,
        },
        "index_shipment_chain": {
            "value": HEAD,
            "detail": json.dumps([[HEAD, 1_700_000_300], ["c" * 40, 1_700_000_200]]),
            "updated_at": day_old,
        },
    }

    class Repo:
        async def all_state(self, org: str, ns: str) -> dict[str, Any]:
            return state

        async def state_rows(self, org: str, ns: str, keys: list[str]) -> dict[str, Any]:
            return {key: state[key] for key in keys if key in state}

        async def all_state_many(self, pairs: list[tuple[str, str]]) -> dict[Any, Any]:
            many_reads.append(([ns for _, ns in pairs], sequential_reads_active()))
            return dict.fromkeys(pairs, state)

        async def table_counts(self, org: str, ns: str, **kw: Any) -> dict[str, int]:
            return {}

        async def live_paths_present(self, org: str, ns: str, paths: list[str]) -> set[str]:
            return set()

        async def live_paths_named(self, org: str, ns: str, name: str, *, limit: int) -> list[str]:
            return []

    async def nothing(*args: Any, **kw: Any) -> Any:
        return {}

    async def calibrated(org: str, ns: str) -> list[str]:
        return []

    for module in (index_status, memory_links):
        monkeypatch.setattr(module, "CodeRepo", Repo)
    monkeypatch.setattr(index_status, "_worker_passes_from_ledger", nothing)
    monkeypatch.setattr(index_status, "_calibration_warnings", calibrated)
    monkeypatch.setattr(settings, "code_stale_after_commits", 5)
    cfg = _entry()

    # the rule: a mirror nobody fetched for a day is overdue, an entry with none never is
    assert common.mirror_fetch_overdue(day_old) is True
    assert common.mirror_fetch_overdue(day_old, external=True) is False
    assert common.fetch_freshness(day_old, external=True) == (f"{day_old.isoformat()}+00:00", False)

    # the lag is the shipment's, while the row is of this commit and this tip
    marks = {"git_head": HEAD}
    assert index_status.published_lags(state, marks, tip) == {"git_head": 2}
    assert index_status.published_lags(state, marks, "f" * 40) == {"git_head": -1}
    assert index_status.published_lags(state, {"git_head": tip}, tip) == {"git_head": -1}
    assert index_status.published_lags({}, marks, tip) == {"git_head": -1}

    def as_of(ahead: int) -> Any:
        state["index_shipment"]["detail"] = json.dumps({**shipped, "ahead": ahead})
        common.invalidate_index_as_of(ORG, NS)
        return common.index_as_of(Repo(), ORG, NS)  # type: ignore[arg-type]

    block = await as_of(2)
    assert (block["commit"], block["lag_commits"], block["stale"]) == (HEAD, 2, False)
    assert block["status"] == "behind" and "stale_reason" not in block
    block = await as_of(6)  # further behind than `code_stale_after_commits`
    assert (block["lag_commits"], block["stale"], block["status"]) == (6, True, "stale")
    assert "stale_reason" not in block and "fetched_at" not in block
    block = await as_of(-1)  # the indexer could not count: unknown, not stale
    assert (block["lag_commits"], block["stale"], block["status"]) == (-1, False, "unknown")
    common.invalidate_index_as_of(ORG, NS)

    state["index_shipment"]["detail"] = json.dumps(shipped)
    index_status.reset_repo_status_cache()
    try:
        status = await index_status._repo_status(cfg, state=state)
    finally:
        index_status.reset_repo_status_cache()
    assert (status.clone_head, status.fast_tier_lag, status.fetch_overdue) == (tip, 2, False)
    assert status.clone_fetched_at == f"{day_old.isoformat()}+00:00"
    assert status.state["index_shipment"] == {
        "value": "batch-1",
        "detail": json.dumps(shipped),
        "updated_at": str(day_old),
    }
    # the chain the apply keeps for the history bound is its own record: not shown
    assert status.state["index_shipment_chain"] == {
        "value": HEAD,
        "detail": "",
        "updated_at": str(day_old),
    }
    assert status.quality_warnings == []

    # an index at the remote tip of its last shipment is caught up, however old that is
    assert await memory_links.caught_up_heads(ORG, [NS]) == {}
    state["clone_head"]["value"] = HEAD
    assert await memory_links.caught_up_heads(ORG, [NS]) == {NS: HEAD}
    # and settled; the same rows of an entry this deployment indexes itself are overdue
    assert prose_candidates._settled_head(state, cfg) == HEAD
    assert prose_candidates._settled_head(state, dataclasses.replace(cfg, indexer="local")) == ""

    # a shipment at another commit is half applied: the head and the tip still name
    # this one, and the index is neither caught up nor settled
    state["index_shipment_unfinished"] = {"value": "batch-2", "detail": tip}
    assert index_state.shipment_unfinished(state, external=True) is True
    many_reads.clear()
    assert await memory_links.caught_up_heads(ORG, [NS]) == {}
    # another process writes that row: the read is sequentially consistent when a
    # namespace asked is indexed elsewhere, and the read it was when none is
    assert await memory_links.caught_up_heads(ORG, ["no-entry", NS]) == {}
    assert await memory_links.caught_up_heads(ORG, ["no-entry"]) == {}
    assert many_reads == [([NS], True), (["no-entry", NS], True), (["no-entry"], False)]
    assert prose_candidates._settled_head(state, cfg) == ""
    # the row is inert on an entry that is indexed here
    assert index_state.shipment_unfinished(state, external=False) is False
    # emptied at the shipment's end
    state["index_shipment_unfinished"]["value"] = ""
    assert index_state.shipment_unfinished(state, external=True) is False
    assert await memory_links.caught_up_heads(ORG, [NS]) == {NS: HEAD}
    assert prose_candidates._settled_head(state, cfg) == HEAD
