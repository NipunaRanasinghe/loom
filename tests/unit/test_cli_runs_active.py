"""`loom runs` with no action, `--pr`, `--watch`, and the run `loom runs show` opens by its
id, the start of its id or its worktree.

The server is an `httpx.MockTransport` holding `run.active` rows and `run.get` answers.
Every body is read through its operation's input model, and every row and answer through
its output model. The caller's token names `team`; its memberships add `billing` and a
code namespace, which holds no runs.

These tests fail when the listing reads another namespace than the fleet's or sends a
filter nobody gave, when it prints another person's run without `--all` or loses the
count of them, when a filter that leaves none of your runs says you have none, when a
run's short id does not tell it apart from another of the answer or `show` does not take
it back, when a row passes the terminal's width or a piped row is cut, when `--pr` sends
a URL's credential or lists runs a server did not filter by the pull request, when an
action takes an option of the listing, when one failed poll ends `--watch`, an older
server's answer after the first list included, or a refused token does not, when a
failed poll does not say why, when `show .` opens a run of another worktree, when `show`
misses a run of a namespace past the first or reads a refusal that can pass as no run,
and when `show` prints its sections in another order or other words than the
dashboard's."""

from __future__ import annotations

import base64
import json
import os
import sys
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from loom import cli, cli_runs_active
from loom.cli_person import AGENT_MARKERS, UNREAD_QUESTION

from server.identity.api.models import NamespaceListMineInput
from server.tasks.api.models_run import (
    ActiveRun,
    RunActiveInput,
    RunActiveOutput,
    RunGetInput,
    RunGetOutput,
)
from tests.unit.test_cli_curator import _wired

ME = "human:sam"
NOW = datetime(2026, 1, 10, 12, 0, tzinfo=UTC)
INPUTS: dict[str, Any] = {
    "namespace.list_mine": NamespaceListMineInput,
    "run.active": RunActiveInput,
    "run.get": RunGetInput,
}
SERVED = ("run.active", "run.get", "run.reliance")
MEMBERSHIPS = [
    {"namespace": "team", "role": "writer"},
    {"namespace": "billing", "role": "viewer"},
    {"namespace": "code-acme", "role": "viewer", "kind": "code"},
]
CLOSED = ("completed", "failed", "cancelled")
PLUGIN_RUN, CODEX_RUN, SDK_RUN = "cc-1a2b3c4d5e6f7a8b", "cx-99887766aabbccdd", "0123456789abcdef"
MAYAS_RUN = "cc-77665544332211"
HOME = "/home/sam"


def _ago(minutes: float) -> str:
    return (NOW - timedelta(minutes=minutes)).isoformat().replace("+00:00", "Z")


def active(run_id: str, **over: Any) -> dict[str, Any]:
    """An active run of yours as `run.active` lists it: working in acme/api from ~/wt/api."""
    row = {
        "run_id": run_id,
        "namespace": "team",
        "agent": "claude-code",
        "client": "claude-code",
        "actor": ME,
        "repo": "acme/api",
        "repo_id": "a1b2c3d4e5",
        "branch": "main",
        "state": "working",
        "reason": "",
        "state_since": _ago(30),
        "last_activity_at": _ago(0.5),
        "started_at": _ago(120),
        "checks": [],
        "own": True,
        "cwd": f"{HOME}/wt/api",
        "goal": "ship the retry fix",
        "doing": "editing billing/retry.py",
        **over,
    }
    return ActiveRun.model_validate(row).model_dump(mode="json")


def others(run_id: str = MAYAS_RUN, **over: Any) -> dict[str, Any]:
    """maya's active run in acme/api: no worktree, as a run of another reads."""
    return active(run_id, actor="human:maya", own=False, cwd=None, **over)


def held(run_id: str, *, status: str = "active", **more: Any) -> dict[str, Any]:
    """What `run.get` answers of a run of yours, as its output model serializes it."""
    run = {"run_id": run_id, "agent": "claude-code", "status": status, "started_at": _ago(120)}
    run["goal"] = "ship the retry fix"
    answer = {"found": True, "run": run, "own": True, **more}
    return RunGetOutput.model_validate(answer).model_dump(mode="json")


class _Server:
    """A deployment that lists `runs` through `run.active` as the op does: 403 for a body
    namespace the caller does not read, as the transport answers, else the readable
    namespaces of the body, the filters it names, closed runs only inside a window,
    presence rows only with `my_repos` or `repos` and never for a pull request. `got`
    holds the `run.get` answer of each `(namespace, run_id)`, and `get_replies` what
    `run.get` answers in a namespace in its place. `replies` answers the next
    `run.active` requests before the runs (None: the runs), `lacks` names fields served
    as ignored, `extra` lays keys over each listing, `down` how many requests of an
    operation answer 503 before it is served, and `ops` the operations
    `ops.capabilities` names."""

    def __init__(
        self,
        runs: list[dict[str, Any]] | None = None,
        *,
        ops: tuple[str, ...] = SERVED,
        memberships: list[dict[str, Any]] | None = None,
    ) -> None:
        self.runs = runs or []
        self.ops = ops
        self.memberships = MEMBERSHIPS if memberships is None else memberships
        self.readable = {"team", *(row["namespace"] for row in self.memberships)}
        self.got: dict[tuple[str, str], dict[str, Any]] = {}
        self.get_replies: dict[str, httpx.Response] = {}
        self.replies: list[httpx.Response | None] = []
        self.lacks: set[str] = set()
        self.truncated = False
        self.extra: dict[str, Any] = {}
        self.down: Counter[str] = Counter()
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def sent(self, op: str) -> list[dict[str, Any]]:
        return [body for name, body in self.calls if name == op]

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        if self.down[op]:
            self.down[op] -= 1
            return DOWN[0]
        if op == "ops.capabilities":
            return httpx.Response(200, json={"ops": [{"name": name} for name in self.ops]})
        body = json.loads(request.content)
        self.calls.append((op, body))
        INPUTS[op].model_validate(body)
        if op == "namespace.list_mine":
            return httpx.Response(200, json={"rows": self.memberships})
        if op == "run.get":
            return self._get(body)
        if self.replies and (reply := self.replies.pop(0)) is not None:
            return reply
        return self._active(body)

    def _listed(self, row: dict[str, Any], asked: RunActiveInput, read: list[str]) -> bool:
        presence = asked.my_repos and "my_repos" not in self.lacks or bool(asked.repos)
        if row.get("presence_only"):
            if not presence or asked.pr_number:
                return False
        elif row["namespace"] not in read:
            return False
        repos = asked.repos
        pr = asked.pr_number if "pr_number" not in self.lacks else 0
        return (
            (row["state"] not in CLOSED or asked.closed_within_seconds > 0)
            and (not asked.states or row["state"] in asked.states)
            and (not asked.mine or row.get("own") is True)
            and (not repos or any(ref.endswith(row["repo"]) for ref in repos if row["repo"]))
            and (not pr or pr in (row.get("pr_numbers") or []))
        )

    def _active(self, body: dict[str, Any]) -> httpx.Response:
        asked = RunActiveInput.model_validate(body)
        if asked.namespace not in self.readable:
            return REFUSED
        named = dict.fromkeys([asked.namespace, *asked.namespaces])
        read = [ns for ns in named if ns in self.readable]
        rows = [row for row in self.runs if self._listed(row, asked, read)]
        answer = RunActiveOutput.model_validate(
            {
                "runs": rows[: asked.limit],
                "truncated": self.truncated or len(rows) > asked.limit,
                "namespaces_read": read,
                "presence_scope": "maintainers",
                "generated_at": NOW.isoformat(),
            }
        ).model_dump(mode="json", exclude_none=True)
        ignored = sorted(self.lacks & set(body))
        notes = {"ignored_args": ignored} if ignored else {}
        return httpx.Response(200, json={**answer, **notes, **self.extra})

    def _get(self, body: dict[str, Any]) -> httpx.Response:
        asked = RunGetInput.model_validate(body)
        if asked.namespace in self.get_replies:
            return self.get_replies[asked.namespace]
        if asked.namespace not in self.readable:
            return REFUSED
        answer = self.got.get((asked.namespace, asked.run_id), {"found": False})
        return httpx.Response(200, json=answer)


# What the transport answers a call whose namespace the caller does not read; a refusal
# the server calls retryable, a role check that could not run, for which the caller may be
# allowed; and what a server that does not serve an op answers.
REFUSED = httpx.Response(
    403, json={"detail": {"code": "AUTH_INSUFFICIENT", "message": "role viewer required"}}
)
UNCHECKED = httpx.Response(
    403,
    json={
        "detail": {
            "code": "AUTH_INSUFFICIENT",
            "message": "the role check could not run",
            "category": "dependency",
            "retryable": True,
        }
    },
)
UNCHECKED_SAID = "loom runs: the role check could not run (AUTH_INSUFFICIENT)\n"
NOT_SERVED = httpx.Response(404, json={"detail": "Not Found"})


@pytest.fixture(autouse=True)
def _at_noon(monkeypatch: pytest.MonkeyPatch) -> None:
    """No agent's shell around the command, and the clock at the fixture's noon."""
    for name in (*AGENT_MARKERS, "LOOM_CLIENT_ID", "LOOM_WORKLOAD_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(cli_runs_active, "clock", lambda: NOW)


def _token(claims: dict[str, Any]) -> str:
    """An unsigned token: the command reads its claims and verifies nothing."""

    def part(value: dict[str, Any]) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    return f"{part({'alg': 'HS256'})}.{part(claims)}.sig"


def _serve(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, server: _Server) -> _Server:
    """`server` behind the command, with a token of sam's that names `team`."""
    _wired(monkeypatch, tmp_path, server)
    claims = {"sub": ME.removeprefix("human:"), "org": "acme", "namespaces": ["team"]}
    monkeypatch.setenv("LOOM_API_KEY", _token(claims))
    return server


def _loom(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["runs", *args])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def _width(monkeypatch: pytest.MonkeyPatch, columns: int) -> None:
    monkeypatch.setattr(cli_runs_active, "terminal_width", lambda: columns)


# ---------------------------------------------------------------- the listing


FLEET_RUNS = [
    active(
        PLUGIN_RUN,
        state="waiting_on_person",
        reason="permission",
        state_since=_ago(5),
        branch="fix/retry",
        checks=[
            {"name": "pytest", "latest": "fail", "streak": 3, "last_ran_at": _ago(6)},
            {"name": "ruff", "latest": "pass", "streak": 2, "last_ran_at": _ago(6)},
            {"name": "mypy", "latest": "skipped", "streak": 1, "last_ran_at": _ago(6)},
        ],
    ),
    # A run in another namespace of the fleet than the token's.
    active(CODEX_RUN, namespace="billing", client="codex", cwd=f"{HOME}/wt/api-2"),
    others(),
    active(
        SDK_RUN,
        repo="",
        repo_id="",
        client="sdk-python",
        agent="nightly",
        state="unknown",
        reason="no_live_signal",
        started_at=_ago(2),
        cwd="/srv/jobs/nightly",
        branch="",
    ),
]
API_HEADER = "RUN          WORKTREE    STATE                                              CLIENT"
API_LINES = [
    "acme/api",
    API_HEADER + "       BRANCH     CHECKS",
    "cc-1a2b3c4d  ~/wt/api    Waiting on you: permission prompt shown 5 min ago  claude-code"
    "  fix/retry  pytest failing, 3 in a row; ruff passing",
    "cx-99887766  ~/wt/api-2  Working: last activity just now                    codex"
    "        main       -",
]
OTHER_LINES = [
    "Other repositories",
    "RUN           WORKTREE           STATE                                           CLIENT"
    "      BRANCH  CHECKS",
    "0123456789ab  /srv/jobs/nightly  No live status: this client does not report it  sdk-python"
    "  -       -",
]


def test_your_runs_of_every_namespace_you_read_are_listed_by_repository(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server(FLEET_RUNS))
    code, out, err = _loom(capsys)
    assert (code, err) == (0, "")
    assert len(server.sent("namespace.list_mine")) == 1
    (body,) = server.sent("run.active")
    # The fleet: the token's namespace first, then the rest by name; no code namespace,
    # and no filter nobody gave.
    sent = {k: v for k, v in body.items() if k in RunActiveInput.model_fields}
    assert sent == {
        "org": "acme",
        "namespace": "team",
        "namespaces": ["team", "billing"],
        "my_repos": True,
        "limit": 200,
    }
    # maya's run is counted under its repository, not listed.
    assert out.split("\n") == [
        *API_LINES,
        "",
        *OTHER_LINES,
        "1 run by others on acme/api: --all shows them",
        "",
    ]


def test_all_lists_the_runs_of_others_with_their_person(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = [
        active(PLUGIN_RUN),
        active(CODEX_RUN, client="codex", cwd=f"{HOME}/wt/api-2"),
        others(),
        # A run of a namespace you do not read, in a repository of yours: its presence.
        active(
            "cc-feedfacecafe",
            namespace="factory",
            actor="process:sa:factory-a1b2c3",
            own=False,
            cwd=None,
            goal=None,
            doing=None,
            presence_only=True,
            state="stuck",
            reason="idle",
            last_activity_at=_ago(35),
        ),
    ]
    _serve(monkeypatch, tmp_path, _Server(runs))
    code, out, err = _loom(capsys)
    assert (code, err) == (0, "")
    # A presence row is counted with the runs of others.
    assert out.endswith("\n2 runs by others on acme/api: --all shows them\n")
    code, out, err = _loom(capsys, "--all")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "acme/api",
        "RUN          PERSON             WORKTREE        STATE                            CLIENT"
        "       BRANCH  CHECKS",
        "cc-1a2b3c4d  you                ~/wt/api        Working: last activity just now  "
        "claude-code  main    -",
        "cx-99887766  you                ~/wt/api-2      Working: last activity just now  "
        "codex        main    -",
        "cc-77665544  maya               -               Working: last activity just now  "
        "claude-code  main    -",
        "cc-feedface  sa:factory-a1b2c3  Details hidden  Stuck: last activity 35 min ago  "
        "claude-code  main    -",
        "",
    ]
    # Nothing a presence row withholds is printed, nor the goal of any run.
    assert "ship the retry fix" not in out and "editing" not in out


def test_each_empty_listing_says_why_in_one_line(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server())
    assert _loom(capsys) == (0, "No active runs in the namespaces you read.\n", "")
    server.runs = [others()]
    assert _loom(capsys) == (
        0,
        "You have no active runs.\n1 run by others on acme/api: --all shows them\n",
        "",
    )
    for given in (("--state", "stuck"), ("--repo", "acme/web")):
        assert _loom(capsys, *given) == (0, "No active runs match these filters.\n", "")
    # Your run works in acme/web and maya's waits in acme/api: the filter left none of
    # yours, not you.
    waiting = others(state="waiting_on_person", reason="permission", state_since=_ago(5))
    server.runs = [active(PLUGIN_RUN, repo="acme/web"), waiting]
    for given in (("--state", "waiting"), ("--repo", "acme/api")):
        assert _loom(capsys, *given) == (
            0,
            "None of your runs match these filters.\n1 run by others on acme/api: --all shows them\n",
            "",
        )


def test_state_takes_the_words_a_person_types_and_sends_the_servers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    closed = active("r-closed", state="completed", reason="completed", state_since=_ago(20))
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN), closed]))
    code, out, _ = _loom(capsys, "--state", "waiting", "--state", "waiting_on_person")
    assert code == 0
    assert server.sent("run.active")[-1]["states"] == ["waiting_on_person"]
    assert "closed_within_seconds" not in server.sent("run.active")[-1]
    code, out, _ = _loom(capsys, "--state", "closed")
    assert code == 0
    body = server.sent("run.active")[-1]
    assert (body["states"], body["closed_within_seconds"]) == (list(CLOSED), 3600)
    assert "r-closed  ~/wt/api  Ended 20 min ago" in out
    # A run of yours closed in the last hour opens with `show` by the id printed.
    with pytest.raises(SystemExit) as refused:
        cli.main(["runs", "--state", "paused"])
    assert refused.value.code == 2
    assert "invalid choice: 'paused'" in capsys.readouterr().err
    assert len(server.sent("run.active")) == 2
    # "ended", the word a completed run reads, asks for the completed ones of the last hour.
    code, out, _ = _loom(capsys, "--state", "ended")
    body = server.sent("run.active")[-1]
    assert (code, body["states"], body["closed_within_seconds"]) == (0, ["completed"], 3600)


def test_a_terminal_cuts_the_rows_to_its_width_and_a_pipe_never_does(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    checks = [
        {"name": "pytest", "latest": "fail", "streak": 3, "last_ran_at": _ago(6)},
        {"name": "ruff", "latest": "pass", "streak": 2, "last_ran_at": _ago(6)},
    ]
    waiting = active(
        PLUGIN_RUN,
        state="waiting_on_person",
        reason="permission",
        state_since=_ago(5),
        cwd=f"{HOME}/work/acme-api-feature-x",
        branch="feature/long-branch-name",
        checks=checks,
    )
    # An SDK run of the same group: its "No live status" lead does not raise STATE's floor.
    sdk = active(SDK_RUN, client="sdk-python", state="unknown", started_at=_ago(2))
    _serve(monkeypatch, tmp_path, _Server([waiting, sdk]))
    _width(monkeypatch, 80)
    code, out, err = _loom(capsys)
    assert (code, err) == (0, "")
    # No CLIENT; CHECKS, BRANCH, WORKTREE, then STATE cut, STATE keeping its lead.
    assert out.split("\n") == [
        "acme/api",
        "RUN           WORKTREE      STATE                     BRANCH        CHECKS",
        "cc-1a2b3c4d   ~/work/acme…  Waiting on you: permiss…  feature/lon…  pytest fail…",
        "0123456789ab  ~/wt/api      No live status: this cl…  main          -",
        "",
    ]
    assert max(map(len, out.split("\n"))) <= 80
    _width(monkeypatch, 120)
    code, out, _ = _loom(capsys)
    lines = out.rstrip("\n").split("\n")
    assert "CLIENT" in lines[1].split() and max(map(len, lines)) <= 120
    # Piped: every cell whole, however long the line.
    _width(monkeypatch, 0)
    code, out, _ = _loom(capsys)
    whole = out.split("\n")[2]
    assert "Waiting on you: permission prompt shown 5 min ago" in whole
    assert "~/work/acme-api-feature-x" in whole and "feature/long-branch-name" in whole
    assert whole.endswith("pytest failing, 3 in a row; ruff passing") and len(whole) > 120


def test_two_ids_that_share_their_short_form_are_lengthened(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = [active("cc-1a2b3c4d5e"), active("cc-1a2b3c4d6f", cwd=f"{HOME}/wt/web")]
    server = _serve(monkeypatch, tmp_path, _Server(runs))
    code, out, _ = _loom(capsys)
    assert code == 0
    assert [line.split()[0] for line in out.split("\n")[2:4]] == ["cc-1a2b3c4d5", "cc-1a2b3c4d6"]
    # A run of another, which the list leaves out, is told apart too: `show` matches the
    # short id against it, and opens yours by the id printed.
    server.runs = [active("deploy-job-001"), others("deploy-job-002")]
    server.got[("team", "deploy-job-001")] = held("deploy-job-001")
    code, out, _ = _loom(capsys)
    assert code == 0 and out.split("\n")[2].split()[0] == "deploy-job-001"
    code, out, err = _loom(capsys, "show", "deploy-job-001")
    assert (code, err) == (0, "") and out.startswith("deploy-job-001\n")


def test_the_fleet_names_what_it_did_not_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [{"namespace": f"ns-{n:02d}", "role": "viewer"} for n in range(24)]
    held_runs = [active(PLUGIN_RUN, namespace="ns-00"), active(CODEX_RUN)]
    server = _serve(monkeypatch, tmp_path, _Server(held_runs, memberships=rows))
    server.truncated = True
    code, out, err = _loom(capsys)
    assert (code, err) == (0, "")
    body = server.sent("run.active")[-1]
    # Without a membership the token's namespace is left out; the first 20 by name.
    assert body["namespace"] == "ns-00" and len(body["namespaces"]) == 20
    assert out.split("\n")[-3:] == [
        "More runs match than the 1 read: --namespace, --repo or --state narrows them.",
        "Showing 20 of 24 namespaces",
        "",
    ]
    # `--namespace` names them instead; one the caller does not read is said on stderr.
    code, out, err = _loom(capsys, "--namespace", "team", "--namespace", "secret")
    assert code == 0
    body = server.sent("run.active")[-1]
    assert (body["namespace"], body["namespaces"]) == ("team", ["team", "secret"])
    assert err == "Could not read secret\n"


def test_a_first_namespace_you_cannot_read_is_left_out_not_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN, namespace="billing")]))
    code, out, err = _loom(capsys, "--namespace", "secret", "--namespace", "billing")
    assert (code, err) == (0, "Could not read secret\n") and out.startswith("acme/api\n")
    # The transport refuses a body namespace the caller does not read, where `namespaces`
    # leaves it out: the next name of the fleet asks.
    named = ["secret", "billing"]
    asked = [(body["namespace"], body["namespaces"]) for body in server.sent("run.active")]
    assert asked == [("secret", named), ("billing", named)]
    # The token's namespace, when the fleet holds it, asks first.
    server.calls.clear()
    code, _, err = _loom(capsys, "--namespace", "secret", "--namespace", "team")
    assert (code, err) == (0, "Could not read secret\n")
    assert [body["namespace"] for body in server.sent("run.active")] == ["team"]
    # No namespace read: the server's refusal.
    refused = "loom runs: role viewer required (AUTH_INSUFFICIENT)\n"
    assert _loom(capsys, "--namespace", "secret") == (2, "", refused)


def test_json_prints_the_answer_as_it_came(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _serve(monkeypatch, tmp_path, _Server(FLEET_RUNS))
    code, out, err = _loom(capsys, "--json")
    assert (code, err) == (0, "")
    assert [row["run_id"] for row in json.loads(out)["runs"]] == [
        PLUGIN_RUN,
        CODEX_RUN,
        MAYAS_RUN,
        SDK_RUN,
    ]


def test_a_server_without_presence_is_asked_again_without_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)]))
    server.lacks = {"my_repos"}
    code, out, err = _loom(capsys)
    assert (code, err) == (0, "") and out.startswith("acme/api\n")
    assert [body.get("my_repos") for body in server.sent("run.active")] == [True, None]
    # Under `--watch` one older replica's answer does not drop presence from the polls
    # after it.
    server.lacks = set()
    server.calls.clear()
    monkeypatch.setattr(cli_runs_active, "_sleep", _Sleeps(2))
    ignored = {"runs": [], "truncated": False, "namespaces_read": [], "ignored_args": ["my_repos"]}
    server.replies = [httpx.Response(200, json=ignored)]
    _clock(monkeypatch, 0, 10)
    code, _, _ = _loom(capsys, "--watch")
    assert code == 0
    assert [body.get("my_repos") for body in server.sent("run.active")] == [True, None, True]


def test_a_server_that_does_not_serve_the_op_refuses_with_2(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)], ops=("run.get",)))
    not_served = "loom runs: the server does not serve run.active\n"
    assert _loom(capsys) == (2, "", not_served)
    assert _loom(capsys, "--watch") == (2, "", not_served)
    assert _loom(capsys, "show", ".") == (2, "", not_served)
    assert server.sent("run.active") == []
    # A full id is still read through `run.get`.
    server.got[("team", PLUGIN_RUN)] = held(PLUGIN_RUN)
    code, out, err = _loom(capsys, "show", PLUGIN_RUN)
    assert (code, err) == (0, "") and out.startswith(f"{PLUGIN_RUN}\n")


# ---------------------------------------------------------------- --pr


def test_pr_lists_every_run_linked_to_the_pull_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = [
        active(PLUGIN_RUN, pr_numbers=[812]),
        others(
            state="completed",
            reason="completed",
            state_since=_ago(60 * 47),
            closed_at=_ago(60 * 47),
            pr_numbers=[812],
        ),
        active(CODEX_RUN, client="codex"),
    ]
    server = _serve(monkeypatch, tmp_path, _Server(runs))
    remote = "https://sam:secret-token@github.com/acme/api.git"
    code, out, err = _loom(capsys, "--pr", "812", "--repo", remote)
    assert (code, err) == (0, "")
    (body,) = server.sent("run.active")
    # The repository as its canonical name: the URL's credential is never sent.
    assert "secret-token" not in json.dumps(body)
    sent = {k: body[k] for k in ("repos", "pr_number", "closed_within_seconds")}
    assert sent == {
        "repos": ["github.com/acme/api"],
        "pr_number": 812,
        "closed_within_seconds": 2_592_000,
    }
    assert "my_repos" not in body
    assert out.split("\n") == [
        "acme/api",
        "RUN          PERSON  WORKTREE  STATE                            CLIENT       BRANCH  CHECKS",
        "cc-1a2b3c4d  you     ~/wt/api  Working: last activity just now  claude-code  main    -",
        "cc-77665544  maya    -         Ended 1 d ago                    claude-code  main    -",
        "",
    ]
    # No run: the sentence the dashboard and `loom why` print.
    code, out, err = _loom(capsys, "--pr", "999", "--repo", "github.com/acme/api")
    assert (code, err) == (0, "")
    assert out == (
        "No run you can read is linked. Runs are shared through a team namespace or a grant.\n"
    )


def test_pr_takes_the_repository_of_the_checkout_or_refuses_with_2(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN, pr_numbers=[812])]))
    monkeypatch.setattr("loom._checkout.find", lambda: None)
    outside = "loom runs: pass --repo; this directory is not a checkout of a repository\n"
    assert _loom(capsys, "--pr", "812") == (2, "", outside)
    no_origin = SimpleNamespace(remote="")
    monkeypatch.setattr("loom._checkout.find", lambda: no_origin)
    code, out, err = _loom(capsys, "--pr", "812")
    assert (code, out) == (2, "")
    assert err == "loom runs: pass --repo; this checkout has no origin that names a repository\n"
    assert server.calls == []
    monkeypatch.setattr(
        "loom._checkout.find", lambda: SimpleNamespace(remote="github.com/acme/api")
    )
    code, out, _ = _loom(capsys, "--pr", "812")
    assert code == 0 and out.startswith("acme/api\n")
    assert server.sent("run.active")[-1]["repos"] == ["github.com/acme/api"]
    # A URL is sent as its host/owner/name, whatever its user info holds.
    url = "https://sam@corp.example:s3cret@github.com/Acme/Other.git"
    code, _, err = _loom(capsys, "--pr", "812", "--repo", url)
    assert (code, err) == (0, "")
    assert server.sent("run.active")[-1]["repos"] == ["github.com/acme/other"]
    # A URL that names no repository is refused before it is sent: it may hold a token.
    code, out, err = _loom(capsys, "--pr", "812", "--repo", "https://sam:tok@github.com/acme")
    assert (code, out) == (2, "")
    assert err == ("loom runs: --repo names no repository: owner/name, host/owner/name or a URL\n")
    assert "tok" not in json.dumps(server.calls)
    for bad in ("0", "x", "-3"):
        with pytest.raises(SystemExit) as refused:
            cli.main(["runs", "--pr", bad, "--repo", "acme/api"])
        assert refused.value.code == 2
    capsys.readouterr()


def test_pr_refuses_a_server_that_does_not_filter_by_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)]))
    server.lacks = {"pr_number"}
    # Its answer would list every run as though it were the pull request's.
    code, out, err = _loom(capsys, "--pr", "812", "--repo", "github.com/acme/api")
    assert (code, out) == (2, "")
    assert err == "this server does not support pr_number; nothing was listed\n"


def test_an_action_refuses_the_options_of_the_listing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)]))
    for given, action in (
        (("--watch",), ("show", PLUGIN_RUN)),
        (("--watch", "--interval", "30"), ("show", PLUGIN_RUN)),
        (("--pr", "5"), ("show", PLUGIN_RUN)),
        (("--state", "stuck"), ("list", "--namespace", "team")),
        (("--all",), ("list", "--namespace", "team")),
        (("--repo", "acme/api"), ("grade", PLUGIN_RUN, "pass", "--namespace", "team")),
    ):
        said = (
            f"loom runs {action[0]}: {given[0]} goes with the listing alone, not with an action\n"
        )
        assert _loom(capsys, *given, *action) == (2, "", said)
    assert server.calls == []


# ---------------------------------------------------------------- --watch


class _Sleeps:
    """The waits of a watch; Ctrl-C after `polls` of them."""

    def __init__(self, polls: int) -> None:
        self.polls, self.waits = polls, []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
        if len(self.waits) >= self.polls:
            raise KeyboardInterrupt


def _clock(monkeypatch: pytest.MonkeyPatch, *seconds: int) -> None:
    """The clock at noon plus each of `seconds`, one a poll."""
    times: Iterator[datetime] = iter(NOW + timedelta(seconds=s) for s in seconds)
    monkeypatch.setattr(cli_runs_active, "clock", lambda: next(times))


def _watching(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, polls: int
) -> tuple[_Server, _Sleeps]:
    # Its last activity at noon: "just now" through every poll.
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN, last_activity_at=_ago(0))]))
    sleeps = _Sleeps(polls)
    monkeypatch.setattr(cli_runs_active, "_sleep", sleeps)
    return server, sleeps


# A poll no attempt of which the server answered: three attempts of 503, and what the
# watch says of it on standard error.
DOWN = [httpx.Response(503, json={"detail": "upstream down"})] * 3
UPSTREAM_DOWN = "loom runs: upstream down (BACKEND_UNAVAILABLE)\n"
LISTED = [
    "acme/api",
    "RUN          WORKTREE  STATE                            CLIENT       BRANCH  CHECKS",
    "cc-1a2b3c4d  ~/wt/api  Working: last activity just now  claude-code  main    -",
]


def test_watch_keeps_the_last_list_through_a_failed_poll(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=3)
    server.replies = [None, *DOWN, None]
    server.extra = {"degraded": ["run_active: checks_failed"]}
    _clock(monkeypatch, 0, 10, 30)
    code, out, err = _loom(capsys, "--watch")
    # Ctrl-C ends it with 0; the failed poll did not. Each listing's notes go beside it,
    # and the failed poll's error beside its line.
    degraded = "degraded: run_active: checks_failed\n"
    assert (code, err) == (0, f"{degraded}{UPSTREAM_DOWN}{degraded}")
    assert sleeps.waits == [10, 20, 10]
    assert out.split("\n") == [
        "--- 12:00:00",
        *LISTED,
        "--- Could not reach Loom at 12:00:10; showing the list from 12:00:00; retrying in 20 s",
        "--- 12:00:30",
        *LISTED,
        "",
    ]


def test_watch_on_a_terminal_redraws_each_frame(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=3)
    server.replies = [*DOWN, None, *DOWN]
    _clock(monkeypatch, 0, 20, 30)
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
    _width(monkeypatch, 120)
    code, out, err = _loom(capsys, "--watch", "--interval", "15")
    # The wait doubles from `--interval`, and is `--interval` after a listing. Each failed
    # frame says why under it: the next frame clears the screen.
    assert code == 0 and sleeps.waits == [30, 15, 30]
    assert err == UPSTREAM_DOWN * 2
    redraw = cli_runs_active.REDRAW
    assert out.split("\n") == [
        f"{redraw}Could not reach Loom at 12:00:00; retrying in 30 s",
        f"{redraw}Loom runs at 12:00:20, every 15 s (Ctrl-C stops)",
        *LISTED,
        f"{redraw}Could not reach Loom at 12:00:30; showing the list from 12:00:20; "
        "retrying in 30 s",
        *LISTED,
        "",
    ]


def test_watch_started_while_loom_is_out_of_reach_waits_for_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=2)
    # Three attempts of the first poll's check of the server are refused.
    server.down["ops.capabilities"] = 3
    _clock(monkeypatch, 0, 20)
    code, out, err = _loom(capsys, "--watch")
    assert (code, err) == (0, UPSTREAM_DOWN) and sleeps.waits == [20, 10]
    assert out.split("\n") == [
        "--- Could not reach Loom at 12:00:00; retrying in 20 s",
        "--- 12:00:20",
        *LISTED,
        "",
    ]
    # Without `--watch` the same failure is the command's: 2.
    server.down["ops.capabilities"] = 3
    _clock(monkeypatch, 0)
    code, out, err = _loom(capsys)
    assert (code, out) == (2, "") and err.startswith("loom runs: ")


def test_watch_reads_your_namespaces_again_after_that_read_failed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=2)
    server.down["namespace.list_mine"] = 3
    _clock(monkeypatch, 0, 20)
    code, out, err = _loom(capsys, "--watch")
    assert (code, err) == (0, UPSTREAM_DOWN) and sleeps.waits == [20, 10]
    assert out.split("\n")[0] == "--- Could not reach Loom at 12:00:00; retrying in 20 s"
    # The next poll reads every namespace of the fleet, never the token's alone for good.
    (body,) = server.sent("run.active")
    assert body["namespaces"] == ["team", "billing"]
    # Without `--watch` the token's namespace alone is read, as the rule says.
    server.calls.clear()
    server.down["namespace.list_mine"] = 3
    _clock(monkeypatch, 0)
    code, _, _ = _loom(capsys)
    assert code == 0 and server.sent("run.active")[0]["namespaces"] == ["team"]


def test_watch_asks_where_it_was_answered_and_names_the_unread_each_frame(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=2)
    _clock(monkeypatch, 0, 10)
    code, out, err = _loom(capsys, "--watch", "--namespace", "secret", "--namespace", "billing")
    assert (code, err) == (0, "Could not read secret\n" * 2)
    # The refused namespace is asked once: the second poll starts where the first was read.
    asked = [body["namespace"] for body in server.sent("run.active")]
    assert asked == ["secret", "billing", "billing"]


def test_watch_passes_a_refusal_the_server_calls_retryable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=3)
    server.replies = [None, UNCHECKED, None]
    _clock(monkeypatch, 0, 10, 30)
    code, out, err = _loom(capsys, "--watch")
    assert (code, err) == (0, UNCHECKED_SAID) and sleeps.waits == [10, 20, 10]
    assert out.split("\n")[4] == (
        "--- Could not reach Loom at 12:00:10; showing the list from 12:00:00; retrying in 20 s"
    )
    # The other namespaces of the fleet are not asked in its place: the refusal says
    # nothing of what the caller reads.
    assert [body["namespace"] for body in server.sent("run.active")] == ["team"] * 3


def test_watch_passes_an_older_server_after_its_first_list(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """During a rolling upgrade a poll may reach an older replica, one without the op or a
    field the list sends; the next poll may reach a newer one."""
    server, sleeps = _watching(monkeypatch, tmp_path, polls=3)
    server.replies = [None, NOT_SERVED, None]
    _clock(monkeypatch, 0, 10, 30)
    code, out, err = _loom(capsys, "--watch")
    assert (code, err) == (0, "loom runs: Not Found (RESOURCE_NOT_FOUND)\n")
    assert sleeps.waits == [10, 20, 10]
    assert out.split("\n")[4] == (
        "--- Could not reach Loom at 12:00:10; showing the list from 12:00:00; retrying in 20 s"
    )
    # A server that ignores the pull request lists every run as though it were its own:
    # that poll fails too.
    server.runs = [active(PLUGIN_RUN, pr_numbers=[812], last_activity_at=_ago(0))]
    unfiltered = server._active(RunActiveInput(org="acme", namespace="team").model_dump())
    ignored = {**json.loads(unfiltered.content), "ignored_args": ["pr_number"]}
    server.replies = [None, httpx.Response(200, json=ignored), None]
    _clock(monkeypatch, 0, 10, 30)
    sleeps.waits.clear()
    pr = ("--pr", "812", "--repo", "github.com/acme/api")
    code, out, err = _loom(capsys, "--watch", *pr)
    assert code == 0 and sleeps.waits == [10, 20, 10] and "(NOT_APPLIED)" in err
    assert out.split("\n")[4].startswith("--- Could not reach Loom at 12:00:10; showing")
    # Before the first list, which follows the check that the server serves the op,
    # either ends the watch.
    for first, said in (
        (NOT_SERVED, "loom runs: Not Found (RESOURCE_NOT_FOUND)\n"),
        (
            httpx.Response(200, json=ignored),
            "this server does not support pr_number; nothing was listed\n",
        ),
    ):
        server.replies = [first]
        _clock(monkeypatch, 0)
        assert _loom(capsys, "--watch", *pr) == (2, "", said)


def test_watch_waits_longer_after_each_failure_in_a_row(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=5)
    server.replies = [*DOWN, *DOWN, *DOWN, *DOWN, None]
    _clock(monkeypatch, 0, 20, 60, 120, 180)
    code, _, err = _loom(capsys, "--watch")
    assert code == 0 and sleeps.waits == [20, 40, 60, 60, 10]
    # Piped, the error is said once for the failures in a row.
    assert err == UPSTREAM_DOWN


def test_watch_json_prints_one_line_a_poll(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=3)
    server.replies = [None, *DOWN, None]
    _clock(monkeypatch, 0, 10, 30)
    code, out, err = _loom(capsys, "--watch", "--json")
    assert (code, err) == (0, "")
    lines = out.rstrip("\n").split("\n")
    assert len(lines) == 3
    first, failed, last = map(json.loads, lines)
    assert first["runs"][0]["run_id"] == PLUGIN_RUN == last["runs"][0]["run_id"]
    assert failed == {"error": "upstream down", "at": "2026-01-10T12:00:10+00:00", "retry_in_s": 20}


def test_watch_ends_with_2_on_a_refusal_and_a_misused_interval(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server, sleeps = _watching(monkeypatch, tmp_path, polls=9)
    refused = {"code": "AUTH_INVALID", "message": "token expired"}
    server.replies = [None, httpx.Response(401, json={"detail": refused})]
    _clock(monkeypatch, 0, 10)
    code, out, err = _loom(capsys, "--watch")
    assert code == 2 and out.startswith("--- 12:00:00\n")
    assert err == "loom runs: Loom refused the token; run loom login\n"
    # A role the token lacks in every namespace of the fleet is the server's refusal: a
    # new login would not lift it.
    server.replies = [None, REFUSED, REFUSED]
    _clock(monkeypatch, 0, 10)
    code, out, err = _loom(capsys, "--watch")
    assert code == 2 and out.startswith("--- 12:00:00\n")
    assert err == "loom runs: role viewer required (AUTH_INSUFFICIENT)\n"
    # The login it names signs in at the server the watch asked.
    server.replies = [httpx.Response(401, json={"detail": refused})]
    _clock(monkeypatch, 0)
    code, _, err = _loom(capsys, "--watch", "--server", "https://loom.example")
    assert (code, err) == (
        2,
        "loom runs: Loom refused the token; run loom login --server https://loom.example\n",
    )
    polled = len(server.sent("run.active"))
    assert _loom(capsys, "--interval", "30") == (2, "", "loom runs: --interval goes with --watch\n")
    for wrong in ("4", "3601", "ten"):
        with pytest.raises(SystemExit) as stopped:
            cli.main(["runs", "--watch", "--interval", wrong])
        assert stopped.value.code == 2
        assert "seconds from 5 to 3600" in capsys.readouterr().err
    assert len(server.sent("run.active")) == polled


# ---------------------------------------------------------------- show


def _opened(run_id: str, ref: str) -> str:
    """What `show` says on standard error of the run the start of its id opened."""
    return (
        f"Opened {run_id}, the one run active or closed in the last day whose id starts "
        f"with {ref}.\n"
    )


def test_show_opens_a_run_by_the_start_of_its_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    closed = active(
        SDK_RUN, namespace="billing", state="failed", reason="failed", closed_at=_ago(300)
    )
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN), closed]))
    server.got[("team", PLUGIN_RUN)] = held(PLUGIN_RUN)
    server.got[("billing", SDK_RUN)] = held(SDK_RUN, status="failed")
    code, out, err = _loom(capsys, "show", "cc-1a2b3c4d")
    # The run's whole id is named: a whole id of an older run could start this one's.
    assert (code, err) == (0, _opened(PLUGIN_RUN, "cc-1a2b3c4d"))
    assert out.startswith(f"{PLUGIN_RUN}\n")
    lookup = server.sent("run.active")[-1]
    assert (lookup["closed_within_seconds"], "mine" in lookup, "states" in lookup) == (
        86_400,
        False,
        False,
    )
    assert server.sent("run.get")[-1]["run_id"] == PLUGIN_RUN
    # A run closed in the last day, in another namespace, opens where it is held.
    code, out, err = _loom(capsys, "show", "0123")
    assert (code, err) == (0, _opened(SDK_RUN, "0123")) and out.startswith(f"{SDK_RUN}\n")
    assert server.sent("run.get")[-1]["namespace"] == "billing"
    # A whole id says nothing of it.
    code, out, err = _loom(capsys, "show", PLUGIN_RUN)
    assert (code, err) == (0, "") and out.startswith(f"{PLUGIN_RUN}\n")


def test_an_ambiguous_start_lists_the_runs_and_exits_2(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    runs = [active("cc-1a2b3c4d5e"), active("cc-1a2b3c4d6f", branch="fix/web", state="stuck")]
    server = _serve(monkeypatch, tmp_path, _Server(runs))
    code, out, err = _loom(capsys, "show", "cc-1a2b")
    assert (code, out) == (2, "")
    assert err.split("\n") == [
        "RUN           STATE                            BRANCH",
        "cc-1a2b3c4d5  Working: last activity just now  main",
        "cc-1a2b3c4d6  Stuck                            fix/web",
        "Pass more characters of the id.",
        "",
    ]
    assert server.sent("run.get") == []
    # An id one run has whole wins over the runs it starts.
    runs.append(active("cc-1a2b"))
    server.runs = runs
    server.got[("team", "cc-1a2b")] = held("cc-1a2b")
    code, out, err = _loom(capsys, "show", "cc-1a2b")
    assert (code, err) == (0, "") and out.startswith("cc-1a2b\n")


def test_a_run_seen_only_by_its_presence_is_not_opened(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    presence = active(
        "cc-feedfacecafe",
        namespace="factory",
        own=False,
        cwd=None,
        goal=None,
        doing=None,
        presence_only=True,
    )
    server = _serve(monkeypatch, tmp_path, _Server([presence]))
    code, out, err = _loom(capsys, "show", "cc-feed")
    assert (code, out, err) == (1, "", "No run you can read has this id\n")
    # The value is read as a whole id in every namespace of the fleet; none holds it.
    assert [body["namespace"] for body in server.sent("run.get")] == ["team", "billing"]


def test_a_start_matched_against_a_cut_read_says_so(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)]))
    server.truncated = True
    server.got[("team", PLUGIN_RUN)] = held(PLUGIN_RUN)
    first_only = (
        "The start of the id was matched against the first 200 runs read: pass the whole id, "
        "or fewer namespaces with --namespace.\n"
    )
    # A run past the 200 may start with it too.
    code, out, err = _loom(capsys, "show", "cc-1a2b")
    assert (code, err) == (0, _opened(PLUGIN_RUN, "cc-1a2b") + first_only)
    assert out.startswith(f"{PLUGIN_RUN}\n")
    code, out, err = _loom(capsys, "show", PLUGIN_RUN)
    assert (code, err) == (0, "") and out.startswith(f"{PLUGIN_RUN}\n")
    code, out, err = _loom(capsys, "show", "cc-ffff")
    assert (code, out, err) == (1, "", f"No run you can read has this id\n{first_only}")


def _worktrees(tmp_path: Path, *names: str) -> dict[str, Path]:
    made = {}
    for name in names:
        made[name] = tmp_path / name
        made[name].mkdir(parents=True, exist_ok=True)
    return made


def test_show_dot_opens_your_run_whose_worktree_holds_this_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dirs = _worktrees(
        tmp_path, "wt/api", "wt/api/docs", "wt/api/server/src", "wt/api-2/server", "elsewhere"
    )
    runs = [
        active("cc-api0000001", cwd=str(dirs["wt/api"])),
        active("cc-server00001", cwd=str(tmp_path / "wt/api/server")),
        # Another's run in the same worktree is never yours.
        others(),
    ]
    server = _serve(monkeypatch, tmp_path, _Server(runs))
    for run_id in ("cc-api0000001", "cc-server00001"):
        server.got[("team", run_id)] = held(run_id)
    for where, opened in (
        ("wt/api", "cc-api0000001"),
        ("wt/api/docs", "cc-api0000001"),
        ("wt/api/server/src", "cc-server00001"),
    ):
        monkeypatch.chdir(tmp_path / where)
        code, out, err = _loom(capsys, "show", ".")
        assert (code, err) == (0, "") and out.startswith(f"{opened}\n"), where
        assert server.sent("run.active")[-1]["mine"] is True
    # A directory given by its path, from elsewhere.
    monkeypatch.chdir(dirs["elsewhere"])
    code, out, _ = _loom(capsys, "show", str(tmp_path / "wt/api/server"))
    assert code == 0 and out.startswith("cc-server00001\n")
    # ~/wt/api holds nothing of ~/wt/api-2.
    monkeypatch.chdir(dirs["wt/api-2/server"])
    code, out, err = _loom(capsys, "show", ".")
    here = os.path.realpath(dirs["wt/api-2/server"])
    assert (code, out, err) == (1, "", f"No active run of yours in {here}.\n")


def test_show_reads_a_whole_id_namespace_by_namespace(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    rows = [{"namespace": f"ns-{n}", "role": "viewer"} for n in range(1, 8)]
    server = _serve(monkeypatch, tmp_path, _Server(memberships=[*MEMBERSHIPS, *rows]))
    # Closed more than a day ago: `run.active` no longer lists it.
    server.got[("ns-7", "old-run-1")] = held("old-run-1", status="completed")
    code, out, err = _loom(capsys, "show", "old-run-1")
    assert (code, err) == (0, "") and out.startswith("old-run-1\n")
    # The token's namespace first, then the rest by name, five at a time.
    asked = [body["namespace"] for body in server.sent("run.get")]
    assert asked[:5] == ["team", "billing", "ns-1", "ns-2", "ns-3"]
    assert sorted(asked[5:]) == ["ns-4", "ns-5", "ns-6", "ns-7"]
    # `--namespace` names where to read; one the caller cannot read holds none.
    server.calls.clear()
    code, out, err = _loom(
        capsys, "show", "old-run-1", "--namespace", "secret", "--namespace", "ns-7"
    )
    assert (code, err) == (0, "") and out.startswith("old-run-1\n")
    assert sorted(body["namespace"] for body in server.sent("run.get")) == ["ns-7", "secret"]
    code, out, err = _loom(capsys, "show", "never-was")
    assert (code, out, err) == (1, "", "No run you can read has this id\n")


def test_show_says_why_a_namespace_could_not_be_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A refusal the server calls retryable or a 5xx is no "no run": `show` exits 1 with
    the error, not that no run you can read has the id."""
    rows = [{"namespace": f"ns-{n}", "role": "viewer"} for n in range(1, 4)]
    fleet = [*MEMBERSHIPS, *rows]
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)], memberships=fleet))
    server.got[("team", PLUGIN_RUN)] = held(PLUGIN_RUN)
    server.replies = [UNCHECKED]
    code, out, err = _loom(capsys, "show", "cc-1a2b")
    assert (code, out) == (1, "") and "the role check could not run" in err
    assert "No run you can read" not in err
    # Nor is the next namespace asked in its place.
    assert [body["namespace"] for body in server.sent("run.active")] == ["team"]
    # A whole id: a namespace read before the one that holds the run fails, so the run
    # may be there; one read after it does not matter.
    server.got[("ns-2", "old-run-1")] = held("old-run-1", status="completed")
    for failing in (UNCHECKED, DOWN[0]):
        server.get_replies = {"ns-1": failing}
        code, out, err = _loom(capsys, "show", "old-run-1")
        assert (code, out) == (1, "") and "No run you can read" not in err
    server.get_replies = {"ns-3": DOWN[0]}
    code, out, err = _loom(capsys, "show", "old-run-1")
    assert (code, err) == (0, "") and out.startswith("old-run-1\n")


SECTIONS = held(
    PLUGIN_RUN,
    cwd=f"{HOME}/wt/api",
    state={
        "state": "waiting_on_person",
        "reason": "question",
        "state_since": _ago(180),
        "branch": "fix/retry",
        "client": "claude-code",
        "actor": ME,
        "last_activity_at": _ago(170),
    },
    visible_to=[{"kind": "you"}, {"kind": "namespace_readers", "name": "team"}],
    summary={"done": "Added backoff to the retry.", "dropped": ["the jitter knob"]},
    checks=[
        {"name": "pytest", "latest": "fail", "streak": 2, "last_ran_at": _ago(10)},
        {"name": "ruff", "latest": "pass", "streak": 1, "last_ran_at": _ago(10)},
    ],
    requirements=[
        {"id": "R1", "text": "retries back off", "covered": True},
        {"id": "R2", "covered": False},
    ],
    code={
        "prs": [
            {"repo_id": "a1b2c3d4e5", "pr_number": 812, "source": "branch"},
            {
                "repo_id": "a1b2c3d4e5",
                "pr_number": 799,
                "source": "explicit",
                "merged": True,
                "merged_at": "2025-12-03T10:00:00Z",
            },
        ],
        "commits": [
            {
                "sha": "abcdef1234567",
                "repo_id": "a1b2c3d4e5",
                "branch": "fix/retry",
                "subject": "Back off the retry",
                "state": "linked",
                "pr_number": 812,
                "source": "trailer",
            },
            {"sha": "1234567abcdef", "repo_id": "a1b2c3d4e5", "state": "direct"},
            {"sha": "fedcba7654321", "repo_id": "a1b2c3d4e5", "state": "pending"},
        ],
        "pending": [{"sha": "fedcba7654321", "repo_id": "a1b2c3d4e5", "cause": "not_merged"}],
    },
    intents=[
        {
            "repo_id": "a1b2c3d4e5",
            "path": "billing/retry.py",
            "source": "edited",
            "kind": "path",
            "first_seen": _ago(100),
            "last_seen": _ago(15),
        },
        {
            "repo_id": "a1b2c3d4e5",
            "path": "billing/jobs.py",
            "source": "edited",
            "kind": "radius",
            "first_seen": _ago(100),
            "last_seen": _ago(15),
        },
    ],
    decisions=[
        {
            "memory_key": "q-retry",
            "outcome": "Exponential backoff",
            "alternatives": ["Fixed 30 s", "No retry"],
            "decision_maker": "human:maya",
            "run_id": "cc-77665544",
            "answered_via": "mcp",
        }
    ],
    questions=[],
)


def test_show_prints_the_sections_of_a_run_in_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _serve(monkeypatch, tmp_path, _Server([active(PLUGIN_RUN)]))
    server.got[("team", PLUGIN_RUN)] = SECTIONS
    code, out, err = _loom(capsys, "show", PLUGIN_RUN)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[: lines.index("  grade           not graded")] == [
        PLUGIN_RUN,
        "  goal            ship the retry fix",
        "  state           Waiting on you: question, asked 3 h ago",
        "  person          you",
        "  client          claude-code",
        "  branch          fix/retry",
        "  worktree        ~/wt/api",
        "  visible to      you, readers of team",
        "  status          active",
        "  agent           claude-code",
        f"  started         {_ago(120)}",
        "  summary",
        "    Added backoff to the retry.",
        "    dropped: the jitter knob",
        "  checks",
        "    pytest failing, 2 in a row, last ran 10 min ago",
        "    ruff passing, last ran 10 min ago",
        "  requirements",
        "    R1 covered: retries back off",
        "    R2 no passing check",
        "  commits and PRs",
        "    PR #812 open, by branch",
        "    PR #799 merged Dec 3, 2025, by PR number",
        "    abcdef1  Back off the retry  fix/retry  PR #812 by trailer",
        "    1234567  pushed to trunk",
        "    fedcba7  Not merged yet",
        "  intents",
        "    billing/retry.py  edited, last 15 min ago",
        "  decisions",
        "    Exponential backoff",
        "      alternatives: Fixed 30 s; No retry",
        "      answered by an agent (maya, run cc-77665544)",
        "  questions",
        f"    {UNREAD_QUESTION}",
    ]


def test_show_names_the_questions_the_run_asked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    question = {
        "question_id": "q1",
        "title": "Which retry policy?",
        "inbox": "questions-team",
        "inbox_namespace": "team",
        "addressed_to": "human:maya",
        "asked_at": _ago(180),
    }
    answered = {
        **question,
        "question_id": "q0",
        "title": "Keep the freeze?",
        "status": "answered",
        "addressed_to": "",
        "answer": {"choice": "a", "label": "Keep it", "answered_via": "cli"},
    }
    # Settled: its answer is the decision's outcome.
    settled = {
        **answered,
        "question_id": "q2",
        "title": "Retry the upload?",
        "status": "settled_by_precedent",
        "answer": {"label": "Retry three times"},
    }
    asked = {**SECTIONS, "questions": [{**question, "status": "open"}, answered, settled]}
    server = _serve(monkeypatch, tmp_path, _Server())
    server.got[("team", PLUGIN_RUN)] = RunGetOutput.model_validate(asked).model_dump(mode="json")
    code, out, _ = _loom(capsys, "show", PLUGIN_RUN)
    lines = out.split("\n")
    start = lines.index("  questions")
    # A question the reader can read is open: the run waits on it, not on an unread one.
    assert lines[start : start + 10] == [
        "  questions",
        "    Which retry policy?",
        "      open, asked 3 h ago, for maya",
        "    Keep the freeze?",
        "      answered, asked 3 h ago, for anyone",
        "      answer: Keep it, answered in a terminal",
        "    Retry the upload?",
        "      settled by precedent, asked 3 h ago, for anyone",
        "      answer: Retry three times",
        "  grade           not graded",
    ]
    assert code == 0 and UNREAD_QUESTION not in out
