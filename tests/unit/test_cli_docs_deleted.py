"""`loom docs deleted` over a scripted server: the body it sends, each reason's line, the
note of a source that may delete a restored copy again, what a restore brings back of the
retired decisions, the restore and let-back-in commands that a shell and `loom call` read
back as the op and fields they name, the line that lists the next page, the `--org`,
`--server` and `--profile` of the run on each printed command, and exits 0, 1 and 2."""

from __future__ import annotations

import json
import shlex
import time
from pathlib import Path
from typing import Any

import pytest
from loom import cli
from loom.cli_docs import CLI_TEXT

from tests.unit.cli_commands import parsed
from tests.unit.docs_cli import ScriptedServer, Wire, docs, wiring

URI = "drive://Plans/Q3 plan's draft.md"
SERVER = "https://other.example"
# Where each command is printed for a page of a deleted document, an excluded one and a
# cursor: the line's number and what stands before the command.
PRINTED = ((1, "  restore: "), (3, "  let back in: "), (4, "more: "))


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Wire:
    return wiring(monkeypatch, tmp_path)


def _row(reason: str = "", **more: Any) -> dict[str, Any]:
    return {
        "source_uri": URI,
        "title": "Q3 plan",
        "deleted_at": "2026-12-03T14:12:09Z",
        "deleted_reason": reason,
        "deleted_by": "",
        "deleted_source": "",
        "decisions_restorable": 0,
        "decisions_retired": 0,
        "decisions_restorable_until": None,
        **more,
    }


def _page(*rows: dict[str, Any], cursor: str | None = None) -> dict[str, Any]:
    return {"rows": list(rows), "next_cursor": cursor}


def _deleted(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    *replies: dict[str, Any],
    args: tuple[str, ...] = (),
) -> tuple[ScriptedServer, int, list[str], str]:
    server = wired(ScriptedServer(knowledge_list=list(replies)))
    code, out, err = docs(capsys, "deleted", *args, "--namespace", "team")
    return server, code, out.splitlines(), err


def test_it_asks_for_the_deleted_documents_under_the_prefix(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server, code, _, _ = _deleted(
        wired, capsys, _page(_row()), args=("drive://Plans/", "--limit", "5", "--cursor", "c1")
    )
    assert code == 0
    (sent,) = server.sent("knowledge.list")
    assert {
        k: v for k, v in sent.items() if k not in ("agent", "user_id", "session_id", "run_id")
    } == {
        "org": "acme",
        "namespace": "team",
        "deleted_only": True,
        "limit": 5,
        "uri_prefix": ["drive://Plans/"],
        "cursor": "c1",
    }


@pytest.mark.parametrize(
    "row,words",
    [
        (_row(), "deleted"),
        (_row(deleted_by="dana"), "deleted by dana"),
        (_row("moved", deleted_by="dana"), "moved to another namespace by dana"),
        (
            _row("source_retired", deleted_by="dana", deleted_source="drive"),
            "deleted by dana; source retired: drive was removed",
        ),
        (
            _row("store_retired", deleted_source="drive"),
            "deleted; gone from the source: drive no longer lists it",
        ),
        (
            _row("copy_expired", deleted_source="drive"),
            "deleted; copy expired: drive's connection expired or lost access",
        ),
    ],
)
def test_each_reason_reads_as_its_words_after_the_time_address_and_title(
    wired: Wire, capsys: pytest.CaptureFixture[str], row: dict[str, Any], words: str
) -> None:
    _, code, lines, _ = _deleted(wired, capsys, _page(row))
    assert code == 0
    assert lines[0] == f"2026-12-03 14:12 UTC  {URI}  Q3 plan  {words}"


@pytest.mark.parametrize(
    "reason,note",
    [("store_retired", "cli.deleted.note_store"), ("copy_expired", "cli.deleted.note_copy")],
)
def test_a_source_that_may_delete_a_restored_copy_again_says_so(
    wired: Wire, capsys: pytest.CaptureFixture[str], reason: str, note: str
) -> None:
    _, _, lines, _ = _deleted(wired, capsys, _page(_row(reason, deleted_source="drive")))
    assert lines[1] == CLI_TEXT[note].format(source="drive")
    assert lines[2].startswith("  restore: ")


@pytest.mark.parametrize("reason", ["", "source_retired"])
def test_no_note_for_a_reason_whose_source_cannot_delete_it_again(
    wired: Wire, capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    _, _, lines, _ = _deleted(wired, capsys, _page(_row(reason, deleted_source="drive")))
    assert len(lines) == 2 and lines[1].startswith("  restore: ")


def test_the_restore_command_reads_back_as_the_restore_of_that_address_in_that_place(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the printed command is split by a shell into other words than it was
    built from (the address holds a space and a quote), or names no namespace: `loom call`
    would restore at its own default namespace."""
    _, _, lines, _ = _deleted(wired, capsys, _page(_row()))
    command = lines[1].removeprefix("  restore: ")
    assert command.isprintable()
    again = parsed(command)
    assert (again.cmd, again.target) == ("call", "knowledge.restore")
    assert again.body == {"source_uri": URI}
    assert (again.namespace, again.org) == ("team", "acme")


def test_an_excluded_document_is_let_back_in_through_its_source(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when an excluded document is offered a restore: the source's next sync
    deletes the restored copy again."""
    row = _row("excluded", deleted_by="dana", deleted_source="drive", decisions_restorable=2)
    _, code, lines, _ = _deleted(wired, capsys, _page(row))
    assert code == 0
    assert lines[0].endswith("  excluded from drive by dana")
    assert len(lines) == 2 and "restore:" not in lines[1]
    again = parsed(lines[1].removeprefix("  let back in: "))
    assert (again.cmd, again.target) == ("call", "knowledge.source.exclude")
    assert again.body == {"name": "drive", "remove": [URI]}
    assert (again.namespace, again.org) == ("team", "acme")


@pytest.mark.parametrize(
    "counts,tail",
    [
        (
            {"decisions_restorable": 3, "decisions_restorable_until": "2027-01-02T10:00:00Z"},
            "  3 decisions come back if restored by 2027-01-02",
        ),
        (
            {"decisions_restorable": 1, "decisions_restorable_until": "2027-01-02T10:00:00Z"},
            "  1 decision comes back if restored by 2027-01-02",
        ),
        ({"decisions_retired": 2}, "  its decisions won't come back"),
        ({}, ""),
    ],
)
def test_the_line_says_what_a_restore_brings_back_of_the_retired_decisions(
    wired: Wire, capsys: pytest.CaptureFixture[str], counts: dict[str, Any], tail: str
) -> None:
    _, _, lines, _ = _deleted(wired, capsys, _page(_row(**counts)))
    assert lines[0] == f"2026-12-03 14:12 UTC  {URI}  Q3 plan  deleted{tail}"


def test_the_next_page_line_runs_as_the_same_listing_from_the_cursor(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    server, code, lines, _ = _deleted(
        wired, capsys, _page(_row(), cursor="n; x=1"), _page(_row()), args=("drive://",)
    )
    assert code == 0
    more = lines[-1].removeprefix("more: ")
    assert shlex.split(more)[:3] == ["loom", "docs", "deleted"]
    again = parsed(more)
    assert (again.prefix, again.cursor, again.namespace, again.org) == (
        "drive://",
        "n; x=1",
        "team",
        "acme",
    )
    code, out, _ = docs(capsys, *shlex.split(more)[2:])
    assert code == 0 and "more:" not in out
    assert server.sent("knowledge.list")[1]["cursor"] == "n; x=1"


def _commands(
    wired: Wire,
    capsys: pytest.CaptureFixture[str],
    *given: str,
    address: str = URI,
    source: str = "drive",
    cursor: str = "n; x=1",
) -> list[str]:
    """The restore, let-back-in and next-page commands `loom docs deleted drive://
    --namespace team <given>` prints for a page of a deleted document at `address`, the
    same document excluded from `source`, and `cursor`."""
    excluded = _row("excluded", source_uri=address, deleted_source=source)
    wired(ScriptedServer(knowledge_list=[_page(_row(source_uri=address), excluded, cursor=cursor)]))
    assert cli.main(["docs", "deleted", "drive://", "--namespace", "team", *given]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 5 and all(lines[at].startswith(head) for at, head in PRINTED)
    return [lines[at].removeprefix(head) for at, head in PRINTED]


def test_each_printed_command_names_the_server_profile_and_org_of_its_run(
    wired: Wire, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Fails when a printed command leaves out the `--server`, `--profile` or `--org` the
    listing was given: run as printed, it restores at the default session's server."""
    login = {"server": SERVER, "access_token": "t", "expires_at": int(time.time()) + 3600}
    (tmp_path / "credentials").write_text(json.dumps({"profiles": {"work": login}}))
    session = ["--org", "acme", "--server", SERVER, "--profile", "work"]
    for command in _commands(wired, capsys, *session):
        assert shlex.split(command)[-8:] == ["--namespace", "team", *session]
        again = parsed(command)
        assert (again.namespace, again.org, again.server, again.profile) == (
            "team",
            "acme",
            SERVER,
            "work",
        )


@pytest.mark.parametrize(
    "given,tail", [((), ""), (("--org", "acme"), " --org acme")], ids=["no option", "an org"]
)
def test_a_run_given_no_server_or_profile_prints_the_commands_written_here(
    wired: Wire, capsys: pytest.CaptureFixture[str], given: tuple[str, ...], tail: str
) -> None:
    """Fails when a command of a run given no session option changes by one character, or
    when the org of a run given one is printed twice or not at all."""
    quoted = "drive://Plans/Q3 plan'\"'\"'s draft.md"
    assert _commands(wired, capsys, *given) == [
        f"loom call knowledge.restore 'source_uri={quoted}' --namespace team{tail}",
        "loom call knowledge.source.exclude name=drive "
        f"'remove:=[\"{quoted}\"]' --namespace team{tail}",
        f"loom docs deleted drive:// --cursor 'n; x=1' --namespace team{tail}",
    ]


def test_a_character_that_is_not_printable_is_printed_as_its_escape(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a tab or an escape character of a stored address, source name or cursor
    is printed as sent: a copied command then holds a terminal's control sequence. Fails
    too when the restore command, run as printed, names another address than the stored
    one."""
    printed = _commands(
        wired, capsys, address="drive://a\tb\x1b[2J.md", source="dr\x1bive", cursor="n\x1b1"
    )
    # The address is sent as JSON, which writes both characters in its own form.
    assert printed == [
        "loom call knowledge.restore 'source_uri:=\"drive://a\\tb\\u001b[2J.md\"' --namespace team",
        "loom call knowledge.source.exclude 'name=dr\\x1bive' "
        "'remove:=[\"drive://a\\tb\\u001b[2J.md\"]' --namespace team",
        "loom docs deleted drive:// --cursor 'n\\x1b1' --namespace team",
    ]
    assert parsed(printed[0]).body == {"source_uri": "drive://a\tb\x1b[2J.md"}


def test_the_next_page_line_names_the_prefix_as_typed(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a character of the typed prefix that is not printable is printed as its
    escape: a shell passes the escape as its own characters, so the next page lists under
    another prefix."""
    prefix = "drive://Q3\xa0plans/"
    _, code, lines, _ = _deleted(wired, capsys, _page(_row(), cursor="c2"), args=(prefix,))
    assert code == 0
    assert parsed(lines[-1].removeprefix("more: ")).prefix == prefix


def test_a_cursor_that_starts_with_a_dash_is_not_read_as_an_option(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the cursor is printed as a word of its own: the parser reads a word
    that starts with `-` as an option and refuses the printed command."""
    more = _commands(wired, capsys, cursor="-Zk3")[2]
    assert parsed(more).cursor == "-Zk3"


def test_json_prints_the_answer_and_no_command(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    answer = _page(_row(), cursor="c2")
    _, code, lines, _ = _deleted(wired, capsys, answer, args=("--json",))
    assert code == 0
    assert json.loads("\n".join(lines)) == answer


def test_no_deleted_document_exits_1(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    _, code, lines, _ = _deleted(wired, capsys, _page())
    assert (code, lines) == (1, [])


def test_a_server_that_does_not_apply_deleted_only_exits_2(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a server a release behind, which answers its ordinary listing and names
    `deleted_only` in `ignored_args`, is printed as a list of deleted documents."""
    answer = {**_page(_row()), "ignored_args": ["deleted_only"]}
    _, code, lines, err = _deleted(wired, capsys, answer)
    assert code == 2
    assert URI not in "\n".join(lines)
    assert "deleted_only" in err


def test_a_refused_listing_exits_2(wired: Wire, capsys: pytest.CaptureFixture[str]) -> None:
    refused = (422, {"error": {"code": "VALIDATION_FAILED", "message": "no"}})
    server = wired(ScriptedServer(knowledge_list=[refused]))
    code, out, _ = docs(capsys, "deleted", "--namespace", "team")
    assert code == 2 and out == ""
    assert len(server.sent("knowledge.list")) == 1


def test_a_moved_document_prints_no_restore_command(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a moved document is offered a restore: the server refuses it, which would
    leave the document live in both places."""
    row = _row("moved", deleted_by="dana", decisions_retired=2)
    _, code, lines, _ = _deleted(wired, capsys, _page(row))
    assert code == 0
    assert lines[0].endswith("  moved to another namespace by dana")
    assert lines[1:] == ["  not restorable here: restore it, or move it back, from where it went"]
    # Where it went, when the caller reads it: the one place it is restored from.
    row = _row("moved", deleted_by="dana", moved_to="col-q3")
    _, _, lines, _ = _deleted(wired, capsys, _page(row))
    assert lines[0].endswith("  moved to col-q3 by dana")
    assert lines[1:] == ["  not restorable here: restore it, or move it back, from col-q3"]


def test_a_copy_past_its_sources_retention_prints_no_restore_command(
    wired: Wire, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a copy the source's next pass would delete again is offered a restore,
    or the line names another source or retention than the server judged."""
    # Two sources hold the copy: the server and the line both name the first by name.
    row = _row(
        "",
        tags=["source:board-calls", "source:archive"],
        past_retention=True,
        retention_days=30,
    )
    _, code, lines, _ = _deleted(wired, capsys, _page(row))
    assert code == 0
    assert lines[0].endswith("  past archive's 30-day retention")
    assert lines[1:] == [CLI_TEXT["cli.deleted.not_restorable"].format(source="archive")]
    assert not any("knowledge.restore" in line for line in lines)
