"""`loom decisions extract-pr` (server/cli/decisions.py): what it checks before it calls the
extractor over one merged PR's description; and the repository `loom decisions extract
--repo` names, read without the user info of a URL, and refused before the command
connects when the wire type of a repository reference refuses it."""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime
from typing import Any

import pytest

from server.cli import decisions as cli
from server.clients.github import MergedPR
from server.code.app import repo_scope
from server.code.app.index import repo_registry
from server.code.domain.index import repos
from server.code.store.index import pr_decision_reads
from server.code.store.index.pr_decision_reads import Head
from server.code.workers import pr_history
from server.memory.app import decision_extract, pr_decision_extract
from server.memory.domain import pr_block
from server.settings import settings
from tests.unit.code_fixtures import repo_config

ORG, TRUNK = "o", "code-shop"
# A description that is only the Loom decisions block, longer than the minimum.
BLOCK = pr_block.render(
    [
        pr_block.BlockEntry(
            key="decision:" + "a" * 16,
            stage="decided",
            outcome="Retry with backoff",
            scenario="Writes to the store fail under load",
            reasoning="A fixed delay overloaded the store when every client retried at once. " * 3,
            alternatives=("A fixed delay",),
        )
    ],
    [],
    more=0,
    private=0,
    run_ids=["r1"],
).text


def _args(*extra: str) -> Any:
    parser = argparse.ArgumentParser()
    cli.register_decisions_cli(parser.add_subparsers(dest="cmd"))
    return parser.parse_args(
        ["decisions", "extract-pr", "--org", ORG, "--namespace", TRUNK, "--pr", "7", *extra]
    )


def _merged(body: str) -> MergedPR:
    return MergedPR(
        number=7,
        title="Retry",
        author="ana",
        labels=[],
        merge_commit_sha="a" * 40,
        merged_at=datetime(2026, 9, 22, 12),
        updated_at=datetime(2026, 9, 22, 12),
        files=["src/a.py"],
        body=body,
        author_association="MEMBER",
    )


class _Cli:
    """The CLI's reads, stubbed: the registry, the trunk check, the forge, the read-back
    queue's bodies of the PR (none unless a test adds some) and the extractor, which
    records each call and raises unless a test lets it run."""

    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        trunk: str = TRUNK,
        remote: str = "",
        forge: str = "",
    ) -> None:
        self.extracted: list[Any] = []
        self.forge_reads = 0
        self.body = BLOCK
        self.queued: list[Head] = []
        self.report: Any = None
        cfg = repo_config(
            org=ORG,
            namespace=TRUNK,
            repo="acme/shop",
            git_remote=remote,
            forge=forge,
            github_token="tok",
        )

        async def refresh(**_: Any) -> list[Any]:
            return [cfg]

        async def merged_pr(_cfg: Any, number: int) -> MergedPR:
            self.forge_reads += 1
            return _merged(self.body)

        async def extract_pr(*a: Any, **kw: Any) -> Any:
            self.extracted.append((a, kw))
            if self.report is None:
                raise AssertionError("the extractor must not run")
            return self.report

        async def heads(ch: Any, org: str, ns: str, prs: list[int]) -> dict[int, list[Head]]:
            assert (org, ns, prs) == (ORG, TRUNK, [7])
            return {7: self.queued} if self.queued else {}

        monkeypatch.setattr(cli, "run_connected", lambda fn, **_: asyncio.run(fn(None)))
        monkeypatch.setattr(repo_registry, "refresh_db_repos", refresh)
        monkeypatch.setattr(repos, "repo_for_namespace", lambda org, ns: cfg)
        monkeypatch.setattr(repo_scope, "trunk_namespace_of", lambda org, ns: trunk)
        monkeypatch.setattr(pr_history, "merged_pr", merged_pr)
        monkeypatch.setattr(pr_decision_extract, "extract_pr", extract_pr)
        monkeypatch.setattr(pr_decision_reads, "heads", heads)


def test_extract_pr_too_short_calls_no_model(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A description that is only its Loom decisions block is too short: read-back would
    call no model, and neither does the command."""
    stub = _Cli(monkeypatch)
    monkeypatch.setattr(settings, "code_pr_decisions_min_chars", 280)
    assert len(BLOCK) > 280 and isinstance(pr_block.find_block(BLOCK), pr_block.Found)
    assert cli._cmd_extract_pr(_args()) == 0
    out = capsys.readouterr().out
    assert "pr:github.com/acme/shop#7: too short" in out
    assert "read-back calls no model" in out
    assert stub.forge_reads == 1 and stub.extracted == []


def test_a_short_edit_after_read_back_read_the_pr_is_read(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command skips a description cut below the minimum after read-back
    read an earlier text of the PR: the worker reads it, so the dry run would not show
    what read-back retires."""
    from server.memory.app.decision_extract import ExtractReport

    stub = _Cli(monkeypatch)
    monkeypatch.setattr(settings, "code_pr_decisions_min_chars", 280)
    stub.queued = [Head("a" * 64, 0, datetime(2026, 9, 22, 12), 1)]
    stub.report = ExtractReport("pr:github.com/acme/shop#7", True)
    assert cli._cmd_extract_pr(_args()) == 0
    assert "too short" not in capsys.readouterr().out
    ((_a, kw),) = stub.extracted
    assert kw["dry_run"] is True


def test_extract_pr_branch_namespace_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A branch's code namespace is not where read-back writes: the command refuses before
    it reads the forge."""
    stub = _Cli(monkeypatch, trunk="code-shop-trunk")
    assert cli._cmd_extract_pr(_args("--apply")) == 1
    assert "is not a repository's trunk code namespace" in capsys.readouterr().err
    assert stub.forge_reads == 0 and stub.extracted == []


@pytest.mark.parametrize(
    ("remote", "forge"),
    [("https://gitlab.com/acme/shop.git", ""), ("https://git.example.org/acme/shop.git", "git")],
)
def test_extract_pr_off_github_and_forgejo_exits_1(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], remote: str, forge: str
) -> None:
    """A GitLab trunk has no PR source: its `owner/name` would name another repository on
    GitHub. A `forge: git` trunk's PRs come from its mirror's history, which holds no
    description. The command refuses both before it reads any forge."""
    stub = _Cli(monkeypatch, remote=remote, forge=forge)
    assert cli._cmd_extract_pr(_args("--apply")) == 1
    assert "acme/shop's PRs are on neither GitHub nor a Forgejo host" in capsys.readouterr().err
    assert stub.forge_reads == 0 and stub.extracted == []


def test_extract_reads_a_repo_url_without_its_user_info_and_quotes_it_so(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `loom decisions extract --repo` hands the extractor the user info of a
    URL, or quotes it in the refusal for a repository that is not configured."""
    parser = argparse.ArgumentParser()
    cli.register_decisions_cli(parser.add_subparsers(dest="cmd"))
    typed = "https://ci:made-up@git.example/acme/api.git"
    scope = ["--org", "made-up-org", "--namespace", "docs", "--source-uri", "handbook/a.md"]
    args = parser.parse_args(["decisions", "extract", *scope, "--repo", typed])
    assert args.repo == "https://git.example/acme/api.git"

    async def may(org: str, namespace: str, role: Any) -> bool:
        return True

    asked: list[str] = []

    def no_trunk(org: str, repo: str) -> tuple[str, str]:
        asked.append(repo)
        return "", ""

    monkeypatch.setattr(decision_extract, "no_model_error", lambda: "")
    monkeypatch.setattr(decision_extract, "_may", may)
    monkeypatch.setattr(repo_scope, "repo_trunk", no_trunk)
    monkeypatch.setattr(cli, "run_connected", lambda run, **_: asyncio.run(run(None)))
    assert cli._cmd_extract(args) == 1
    printed = capsys.readouterr()
    assert printed.err == (
        "error: no repository 'https://git.example/acme/api.git' you may read is configured "
        "in made-up-org\n"
    )
    assert asked == ["https://git.example/acme/api.git"] and "made-up@" not in printed.out


@pytest.mark.parametrize(
    ("typed", "refusal"),
    [
        (
            "ci:made-up@git.example/acme/api",
            "a repository reference that may hold user info is written as a URL that starts "
            "with its scheme, such as ssh://login@host/path",
        ),
        (
            "https://ci:" + "made-up" * 150 + "@git.example/acme/api",
            "a repository reference is at most 1024 characters",
        ),
    ],
    ids=["not-a-url-with-user-info", "over-the-cap"],
)
def test_extract_refuses_a_repo_that_may_hold_user_info(
    capsys: pytest.CaptureFixture[str], typed: str, refusal: str
) -> None:
    """Fails when `loom decisions extract --repo` takes a value the wire type of a
    repository reference refuses (one that is not read as a URL and may hold user info,
    or one over the cap), or when what it prints holds a part of the value. The option's
    type refuses when the arguments are parsed, before any command function runs."""
    parser = argparse.ArgumentParser(prog="loom")
    cli.register_decisions_cli(parser.add_subparsers(dest="cmd"))
    scope = ["--org", "made-up-org", "--namespace", "docs", "--source-uri", "handbook/a.md"]
    with pytest.raises(SystemExit) as stopped:
        parser.parse_args(["decisions", "extract", *scope, "--repo", typed])
    assert stopped.value.code == 2
    printed = capsys.readouterr()
    assert printed.err.endswith(f"error: argument --repo: {refusal}\n")
    assert "made-up@" not in printed.err and "git.example" not in printed.err
    assert printed.out == ""


def test_extract_pr_parses_dry_run_by_default() -> None:
    assert _args().dry_run is True and _args().pr == 7
    assert _args("--apply").dry_run is False


def test_a_pr_report_names_its_own_repair(capsys: pytest.CaptureFixture[str]) -> None:
    """Only a later run on the PR writes an edge its run left missing: the lineage worker
    reads documents' citations alone."""
    from server.memory.app.decision_extract import ExtractReport

    report = ExtractReport(
        "pr:github.com/acme/shop#7",
        False,
        retired=["decision:b"],
        edges_unwritten=["decision:a: failed: TimeoutError"],
    )
    cli.print_report(report)
    out = capsys.readouterr().out
    assert "decision:a: failed: TimeoutError; a later run with --apply writes a missing one" in out
    assert "lineage worker" not in out
    assert "- deleted decision:b: the source no longer states it" in out
