"""`loom holds` (the Python SDK's command): what each subcommand sends and prints, the
command a dry run prints to apply itself, the confirm and hash of a change that lets
something run, and a refusal's exit."""

from __future__ import annotations

import argparse
import json
import shlex
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_holds

from server.cli.login import SDK_COMMANDS
from tests.unit.test_cli_curator import _wired

HOLD = {
    "hold_id": "H-7",
    "namespace": "legal",
    "state": "active",
    "reason": "Matter 2026-14",
    "targets": [
        {"kind": "source", "value": "weekly-planning", "source_state": "live", "title": ""},
        {"kind": "document", "value": "docs://acme-msa.pdf", "title": "Acme MSA"},
    ],
    "placed_by": "human:ana@acme.com",
    "placed_at": "2026-12-03T09:30:00Z",
    "released_by": "",
    "released_at": None,
    "coverage": [
        {"target": "source:weekly-planning", "documents": 31},
        {"target": "document:docs://acme-msa.pdf", "documents": 1},
    ],
    "documents": 32,
}
NOTHING = {
    "deferred_deletions": {},
    "erasures": [],
    "documents_let_go": 32,
    "let_go_kept": [],
    "preview_sha256": "",
}
WAITING = {
    "deferred_deletions": {"retention": 3, "source_retired": 2},
    "erasures": [],
    "documents_let_go": 32,
    "let_go_kept": [{"hold_id": "H-9", "documents": 2}],
    "preview_sha256": "c" * 64,
}


class _Wire:
    """A server that answers each op from a queue of (status, body) and keeps what it got."""

    def __init__(self, *replies: tuple[int, Any]) -> None:
        self.replies = list(replies)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.url.path.removeprefix("/v1/"), json.loads(request.content)))
        status, body = self.replies.pop(0)
        return httpx.Response(status, json=body)


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["holds", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    def wire(*replies: tuple[int, Any]) -> _Wire:
        return _wired(monkeypatch, tmp_path, _Wire(*replies))

    return wire


def test_holds_is_listed_among_the_sdk_commands() -> None:
    assert "holds" in SDK_COMMANDS
    assert ("holds", cli_holds) in cli.FAMILIES


def test_show_prints_the_hold_and_how_to_list_its_documents(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired((200, {"hold": HOLD, "documents": [], "next_cursor": None}))
    code, out, err = _run(capsys, "show", "h-7", "--namespace", "legal", "--org", "acme")
    assert (code, err) == (0, "")
    assert out.splitlines() == [
        "H-7 · legal · Matter 2026-14 · active · placed by ana@acme.com on 2026-12-03 09:30 UTC",
        "Targets: source weekly-planning (live) · 31 documents; "
        "document Acme MSA (docs://acme-msa.pdf) · 1 document",
        "Covers 32 documents",
        "List the documents with: loom holds show H-7 --namespace legal --documents",
    ]
    op, body = wire.calls[0]
    assert op == "knowledge.legal_hold.get" and body["hold_id"] == "h-7"


def test_show_prints_what_the_server_left_out_after_the_hold(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """The text goes to stdout and the answer's notes to stderr after it; under --json
    the notes stay in the answer."""
    degraded = ["identity: holds_unverified"]
    answer = {"hold": HOLD, "documents": [], "next_cursor": None, "degraded": degraded}
    wired((200, answer), (200, answer))
    code, out, err = _run(capsys, "show", "h-7", "--namespace", "legal")
    assert code == 0 and out.startswith("H-7 · legal · Matter 2026-14")
    assert err.splitlines() == ["degraded: identity: holds_unverified"]
    code, out, err = _run(capsys, "show", "h-7", "--namespace", "legal", "--json")
    assert (code, err) == (0, "") and json.loads(out)["degraded"] == degraded


def test_a_release_with_nothing_waiting_applies_at_once(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired((200, {"released": True, "would_run": NOTHING, "hold": HOLD}))
    code, out, _ = _run(capsys, "release", "H-7", "--namespace", "legal")
    assert code == 0
    assert (
        out.strip()
        == "Released H-7 in legal. It no longer preserves its 32 documents. Nothing waited on it."
    )
    assert "confirm" not in wire.calls[0][1]


def test_a_dry_run_prints_the_command_that_applies_it(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired((200, {"released": False, "would_run": WAITING, "hold": HOLD}))
    code, out, _ = _run(
        capsys, "release", "H-7", "--namespace", "legal", "--dry-run", "--org", "acme"
    )
    assert code == 0
    lines = out.splitlines()
    assert lines[0] == (
        "Releasing H-7 (legal, Matter 2026-14) stops preserving its 32 documents; "
        "H-9 still preserves 2 of them."
    )
    assert "  5 documents deleted (retention passed 3, source retired 2)" in lines
    assert "    2 of them can be restored for 89 days; the other 3 are deleted for good" in lines
    command = lines[-1].strip()
    assert command == (
        f"loom holds release H-7 --namespace legal --org acme --confirm H-7 --preview-sha256 {'c' * 64}"
    )
    assert "--dry-run" not in shlex.split(command)


def test_confirm_and_hash_go_together(wired: Any, capsys: pytest.CaptureFixture[str]) -> None:
    wire = wired()
    code, _, err = _run(capsys, "release", "H-7", "--namespace", "legal", "--confirm", "H-7")
    assert code == 2 and "go together" in err and wire.calls == []


def test_off_a_terminal_a_change_that_needs_confirming_changes_nothing(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    refusal = {
        "detail": {
            "code": "CONFIRM_REQUIRED",
            "message": "confirm",
            "would_run": {**WAITING, "preview_sha256": ""},
        }
    }
    wire = wired((422, refusal))
    code, out, _ = _run(capsys, "release", "H-7", "--namespace", "legal")
    assert code == 1 and out.splitlines()[-1] == cli_holds._OFF_TERMINAL
    assert len(wire.calls) == 1


def test_at_a_terminal_the_person_types_the_hold_id(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda prompt: "h-7")
    refusal = {"detail": {"code": "CONFIRM_REQUIRED", "message": "confirm", "would_run": WAITING}}
    wire = wired(
        (422, refusal),
        (200, {"released": False, "would_run": WAITING, "hold": HOLD}),
        (200, {"released": True, "would_run": WAITING, "hold": HOLD}),
    )
    code, out, _ = _run(capsys, "release", "H-7", "--namespace", "legal")
    assert code == 0
    sent = wire.calls[2][1]
    assert sent["confirm"] == "H-7" and sent["preview_sha256"] == "c" * 64
    assert out.splitlines()[-1] == "Released H-7 in legal. The deletions start within 15 minutes."


def test_at_a_terminal_the_previews_notes_come_before_the_prompt(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the server could not read for the preview is shown before the person types
    the hold id, not only after the change is applied."""
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", _typed("H-7"))
    refusal = {"detail": {"code": "CONFIRM_REQUIRED", "message": "confirm", "would_run": WAITING}}
    preview = {
        "released": False,
        "would_run": WAITING,
        "hold": HOLD,
        "degraded": ["example: preview_part_unread"],
    }
    wired(
        (422, refusal),
        (200, preview),
        (200, {"released": True, "would_run": WAITING, "hold": HOLD}),
    )
    code, out, err = _run(capsys, "release", "H-7", "--namespace", "legal", "--json")
    assert code == 0 and json.loads(out)["released"] is True
    # Under --json every line for a person is on stderr, in the order it was printed.
    assert err.index("degraded: example: preview_part_unread") < err.index("Type H-7")


STALE = {
    "detail": {
        "code": "PRECONDITION_FAILED",
        "reason": "preview_stale",
        "message": "stale",
        "would_run": WAITING,
    }
}


def test_at_a_terminal_a_stale_confirm_prints_the_new_counts(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda prompt: "H-7")
    refusal = {"detail": {"code": "CONFIRM_REQUIRED", "message": "confirm", "would_run": WAITING}}
    wired(
        (422, refusal),
        (200, {"released": False, "would_run": WAITING, "hold": HOLD}),
        (409, STALE),
    )
    code, out, err = _run(capsys, "release", "H-7", "--namespace", "legal")
    fresh = [*cli_holds.run_lines(WAITING), cli_holds._STALE]
    assert (code, err) == (1, "") and out.splitlines()[-len(fresh) :] == fresh


def _typed(answer: str) -> Any:
    """`input` as Python runs it off a console: the prompt written to sys.stdout."""

    def typed(prompt: str = "") -> str:
        sys.stdout.write(prompt)
        return answer

    return typed


def test_at_a_terminal_json_prints_the_answer_alone_on_stdout(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", _typed("H-7"))
    refusal = {"detail": {"code": "CONFIRM_REQUIRED", "message": "confirm", "would_run": WAITING}}
    done = {"released": True, "would_run": WAITING, "hold": HOLD}
    wired(
        (422, refusal), (200, {"released": False, "would_run": WAITING, "hold": HOLD}), (200, done)
    )
    code, out, err = _run(capsys, "release", "H-7", "--namespace", "legal", "--json")
    assert code == 0 and json.loads(out) == done
    assert "Type H-7 to release it: " in err and cli_holds.run_lines(WAITING)[0] in err


@pytest.mark.parametrize("tty", [True, False], ids=["terminal", "script"])
def test_json_keeps_a_refusals_lines_off_stdout(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tty: bool
) -> None:
    """At a terminal a stale confirm, off one a change that needs confirming: the lines
    for a person go to stderr, and stdout stays empty."""
    monkeypatch.setattr("sys.stdin.isatty", lambda: tty)
    monkeypatch.setattr("builtins.input", _typed("H-7"))
    refusal = {"detail": {"code": "CONFIRM_REQUIRED", "message": "confirm", "would_run": WAITING}}
    wired(
        (422, refusal), (200, {"released": False, "would_run": WAITING, "hold": HOLD}), (409, STALE)
    )
    code, out, err = _run(capsys, "release", "H-7", "--namespace", "legal", "--json")
    last = cli_holds._STALE if tty else cli_holds._OFF_TERMINAL
    assert (code, out) == (1, "") and err.splitlines()[-1] == last


def test_the_help_names_where_the_sources_are(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as e:
        cli.main(["holds", "--help"])
    assert e.value.code == 0
    assert "loom knowledge source list --namespace" in capsys.readouterr().out


def test_a_stale_preview_prints_the_new_counts(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired((409, STALE))
    code, out, _ = _run(
        capsys,
        "release",
        "H-7",
        "--namespace",
        "legal",
        "--confirm",
        "H-7",
        "--preview-sha256",
        "d" * 64,
    )
    assert code == 1 and out.splitlines()[-1] == cli_holds._STALE


def test_a_refusal_exits_1_with_the_servers_code(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    refusal = {
        "detail": {
            "code": "PRECONDITION_FAILED",
            "reason": "holds_not_in_release",
            "message": "not placed here",
        }
    }
    wire = wired((409, refusal))
    code, _, err = _run(
        capsys,
        "place",
        "--namespace",
        "legal",
        "--reason",
        "Matter 2026-14",
        "--source",
        "weekly-planning",
    )
    assert code == 1 and err.strip() == "loom holds: PRECONDITION_FAILED: not placed here"
    op, body = wire.calls[0]
    assert op == "knowledge.legal_hold.place"
    assert body["targets"] == [{"kind": "source", "value": "weekly-planning"}]


def test_list_every_namespace_says_when_some_were_left_out(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired(
        (
            200,
            {"holds": [HOLD], "next_cursor": None, "partial": True, "placement": "not_in_release"},
        )
    )
    code, out, _ = _run(capsys, "list", "--namespace", "legal", "--all-namespaces")
    assert code == 0 and out.splitlines()[-1] == cli_holds._PARTIAL
    assert wire.calls[0][1]["namespaces"] == ["*"]


def test_list_pages_by_cursor_and_prints_the_next_page(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    page = {"holds": [HOLD], "next_cursor": "abc=", "placement": "not_in_release"}
    wire = wired((200, page), (200, {**page, "next_cursor": None}))
    code, out, _ = _run(
        capsys, "list", "--namespace", "legal", "--include-released", "--limit", "1"
    )
    assert code == 0
    more = "loom holds list --namespace legal --include-released --limit 1 --cursor abc="
    assert out.splitlines()[-1] == f"More: {more}"
    assert wire.calls[0][1]["limit"] == 1 and "cursor" not in wire.calls[0][1]
    code, out, _ = _run(capsys, *shlex.split(more)[2:])
    assert code == 0 and "More:" not in out
    sent = wire.calls[1][1]
    assert (sent["cursor"], sent["limit"], sent["include_released"]) == ("abc=", 1, True)


def test_apply_command_keeps_the_typed_order_and_quotes() -> None:
    args = argparse.Namespace(
        holds_cmd="update",
        hold_id="h-7",
        given=[
            ("--namespace", "legal"),
            ("--remove-source", "weekly planning"),
            ("--dry-run", None),
        ],
        org=None,
        server=None,
        profile=None,
    )
    assert (
        cli_holds.apply_command(args)
        == 'loom holds update h-7 --namespace legal --remove-source "weekly planning"'
    )


def test_cause_words_match_the_server() -> None:
    from server.knowledge.domain import hold_causes

    assert dict(cli_holds.CAUSE_WORDS) == dict(hold_causes.CAUSE_WORDS)
    assert cli_holds.cause_words("store_deleted", "slack") == "deleted at Slack"
    assert cli_holds.cause_by("unknown") == "for privacy"
