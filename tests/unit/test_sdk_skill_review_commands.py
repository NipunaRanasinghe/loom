"""`loom skill diff | publish | reject | archive`, against the handlers.

Without `--apply` a decision only reads and asks the server to judge it (a dry run).
With it, the fields a publish sends are the flags given. These tests fail when a run
without `--apply` decides, when `--apply` reads the skill or fills the hash from a read,
when a plan the server would refuse exits 0 or does not say why, when the command a plan prints reads back as another note, when a diff ends
with a command for another revision or hash than the one it showed or says no file
differs of files whose text differs, or when a read these commands make is not marked
as an inspection.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_skill

from server.auth.jwt import AuthInfo
from server.core.errors import LoomServerError
from server.identity.api.models_skills import (
    SkillCheckInput,
    SkillDecideInput,
    SkillGetInput,
    SkillListInput,
    SkillSaveInput,
)
from server.identity.app.skill_decide import handle_skill_decide
from server.identity.app.skill_save import handle_skill_save
from server.identity.app.skills import handle_skill_check, handle_skill_get, handle_skill_list
from server.observability.consumer import CLI_INSPECT_CONSUMER
from tests.unit import skill_store
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES, noted
from tests.unit.principals import acting_as, over_http, principal
from tests.unit.skill_store import Skills

HANDLERS = {
    "skill.check": (SkillCheckInput, handle_skill_check),
    "skill.list": (SkillListInput, handle_skill_list),
    "skill.get": (SkillGetInput, handle_skill_get),
    "skill.save": (SkillSaveInput, handle_skill_save),
    "skill.decide": (SkillDecideInput, handle_skill_decide),
}
SCOPE = {"org": "dev", "namespaces": ("team",), "service_account": False}
ALICE = principal("admin", subject="alice@example.com", **SCOPE)
BOB = principal("admin", subject="bob@example.com", **SCOPE)
SKILL = "team/deploy-notes"
SKILL_MD = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n{body}\n"
WRONG = "0" * 64


class _Server:
    """A deployment that serves the skill ops to `caller`."""

    def __init__(self, store: Skills) -> None:
        self.store = store
        self.caller: AuthInfo = BOB
        self.calls: list[tuple[str, dict[str, Any]]] = []
        # Request fields the capabilities leave out, as a server one release behind.
        self.unserved_fields: set[str] = set()
        # Request fields the ops ignore while the capabilities name them: a replica one
        # release behind answered, as during a rolling upgrade.
        self.ignored_fields: set[str] = set()

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        op = request.url.path.removeprefix("/v1/")
        if op == "ops.capabilities":
            ops = [
                {
                    "name": n,
                    "required_role": "VIEWER",
                    "request_fields": sorted(
                        set(HANDLERS[n][0].model_fields) - self.unserved_fields
                    ),
                }
                for n in sorted(HANDLERS)
            ]
            return httpx.Response(
                200, json={"build_commit": "abc1234", "schema_version": "1", "ops": ops}
            )
        self.calls.append((op, body))
        model, handler = HANDLERS[op]
        ignored = sorted(self.ignored_fields & set(body))
        try:
            # Over the HTTP op transport, as the transport binds it.
            with acting_as(self.caller), over_http():
                answer = await handler(model(**{k: v for k, v in body.items() if k not in ignored}))
        except LoomServerError as refused:
            return httpx.Response(refused.status_code, json={"detail": refused.to_detail()})
        if not ignored:
            return httpx.Response(200, content=answer.model_dump_json())
        # The older build answers without the fields it does not know, and names them.
        dumped = json.loads(answer.model_dump_json())
        kept = {k: v for k, v in dumped.items() if k not in ignored}
        return httpx.Response(200, json={**kept, "ignored_args": ignored})

    def ops(self) -> list[str]:
        return [op for op, _ in self.calls]


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    wire = _Server(skill_store.install(monkeypatch))
    for name in ("LOOM_PROFILE", "LOOM_MENTOR_BRIEF", "LOOM_AUTO_RUN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_BASE_URL", "http://example.invalid")
    monkeypatch.setenv("LOOM_API_KEY", "private-pipeline-bearer")
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    real_client = httpx.AsyncClient

    def client(*args: Any, **kwargs: Any) -> httpx.AsyncClient:
        kwargs["transport"] = httpx.MockTransport(wire)
        kwargs.pop("http2", None)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return wire


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    root = tmp_path / "deploy-notes"
    root.mkdir()
    (root / "SKILL.md").write_text(SKILL_MD.format(body="Roll back with the last tag."))
    (root / "reference.md").write_text("# Reference\n")
    return root


def _saved(server: _Server, folder: Path, body: str, expected: int) -> str:
    """Alice saves the folder with `body` as the next revision; its hash."""
    (folder / "SKILL.md").write_text(SKILL_MD.format(body=body))
    server.caller = ALICE
    flags = ["--apply", "--expected-revision", str(expected)]
    assert cli.main(["skill", "save", str(folder), "--namespace", "team", *flags]) == 0
    server.caller = BOB
    server.calls.clear()
    return str(server.store.rows[-1]["content_sha256"])


def _acts(server: _Server) -> list[tuple[str, int]]:
    return [(r["act"], r["revision"]) for r in server.store.rows]


def test_save_says_who_the_draft_waits_for(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the save does not print the server's sentence of what happens next:
    under the review rule, who else may publish the draft."""
    server.store.review_rule = "independent"
    _saved(server, folder, "First.", 0)
    assert capsys.readouterr().out.endswith(
        "as a draft (content_sha256 " + server.store.rows[0]["content_sha256"] + ")\n"
        "The draft is not served until it is published. second-admin@example.com can "
        "publish it from the dashboard, the CLI or an SDK; an agent's tool connection "
        "does not publish.\n"
    )


def test_publish_without_apply_reads_and_prints_the_plan(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sha = _saved(server, folder, "First.", 0)
    capsys.readouterr()
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1\n"
        f"  content_sha256  {sha}\n"
        "  author          human:alice@example.com\n"
        "  state now       draft\n"
        "  state after     published\n"
        "nothing was decided. To publish:\n"
        f"  loom skill publish {SKILL} --revision 1 --sha256 {sha} --apply\n"
    )
    # One read, marked as an inspection, the server's dry run of the publish, and no
    # decision.
    (op, sent), (judged, asked) = server.calls
    assert (op, sent["revision"], sent["consumer"]) == ("skill.get", 1, CLI_INSPECT_CONSUMER)
    assert (judged, asked["dry_run"], asked["approved_sha256"]) == ("skill.decide", True, sha)
    assert _acts(server) == [("save", 1)]


def test_publish_sends_the_flags_given_and_reads_nothing(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `--apply` fills the revision or the hash from a read: a publish
    approves the files its caller saw, which only the caller can name."""
    sha = _saved(server, folder, "First.", 0)
    # The hash of other files: the server refuses, and the command asked for no read
    # that could have corrected it.
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", WRONG, "--apply"])
    ((op, sent),) = server.calls
    assert (op, sent["decision"], sent["revision"]) == ("skill.decide", "publish", 1)
    assert sent["approved_sha256"] == WRONG and "note" not in sent
    assert _acts(server) == [("save", 1)]

    server.calls.clear()
    capsys.readouterr()
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha, "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is published; the skill is published: revision 1 is served\n"
    )
    assert server.ops() == ["skill.decide"] and server.calls[0][1]["approved_sha256"] == sha
    assert _acts(server) == [("save", 1), ("publish", 1)]


@pytest.mark.parametrize("flags", [["--revision", "1"], ["--sha256", WRONG], []])
def test_publish_takes_no_run_without_its_revision_and_hash(
    server: _Server, flags: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `publish` runs without `--revision` or `--sha256`."""
    with pytest.raises(SystemExit) as stopped:
        cli.main(["skill", "publish", SKILL, *flags, "--apply"])
    assert stopped.value.code == 2 and server.calls == []
    assert "the following arguments are required" in capsys.readouterr().err


def test_a_plan_the_server_would_refuse_exits_1(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sha = _saved(server, folder, "First.", 0)
    capsys.readouterr()
    # A hash that is not the revision's: the server's own words.
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", WRONG]) == 1
    assert "`approved_sha256` is not the hash of this revision's files" in capsys.readouterr().out
    # A revision nobody saved, and a skill nobody saved.
    assert cli.main(["skill", "publish", SKILL, "--revision", "9", "--sha256", sha]) == 1
    assert cli.main(["skill", "archive", "team/no-such-skill"]) == 1
    assert capsys.readouterr().err.count("no such skill or revision") == 2
    # Nothing is served, so there is nothing to archive.
    assert cli.main(["skill", "archive", SKILL]) == 1
    out = capsys.readouterr().out
    assert "state now       unpublished" in out and "`archive` would be refused" in out
    assert "nothing to archive" in out
    assert _acts(server) == [("save", 1)]
    assert all(sent.get("dry_run") for op, sent in server.calls if op == "skill.decide")
    # Not named <namespace>/<name>.
    assert cli.main(["skill", "archive", "deploy-notes"]) == 2
    # A revision that is not the latest: the server publishes only the latest revision
    # and rejects only the open draft, whatever state the older one is in.
    first = ["--revision", "1", "--note", "Names the wrong tag."]
    assert cli.main(["skill", "reject", SKILL, *first, "--apply"]) == 0
    second = _saved(server, folder, "Second.", 1)
    _saved(server, folder, "Third.", 2)
    capsys.readouterr()
    refused = [
        ("rejected", ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]),
        ("draft", ["skill", "publish", SKILL, "--revision", "2", "--sha256", second]),
        ("draft", ["skill", "reject", SKILL, "--revision", "2", "--note", "Replaced."]),
    ]
    for state, decide in refused:
        assert cli.main(decide) == 1, decide
        out = capsys.readouterr().out
        assert f"state now       {state}\n" in out, decide
        assert f"`{decide[1]}` would be refused" in out and "--apply" not in out, decide
        # The server refuses what the plan said it would.
        assert cli.main([*decide, "--apply"]), decide
        assert "[PRECONDITION_FAILED]" in capsys.readouterr().err, decide
    # A reject of the older rejected revision changes nothing, and the server agrees.
    assert cli.main(["skill", "reject", SKILL, *first]) == 0
    assert "nothing would change" in capsys.readouterr().out
    assert cli.main(["skill", "reject", SKILL, *first, "--apply"]) == 0
    assert _acts(server) == [("save", 1), ("reject", 1), ("save", 2), ("save", 3)]


def test_reject_and_archive_plan_then_decide(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sha = _saved(server, folder, "First.", 0)
    capsys.readouterr()
    reject = ["skill", "reject", SKILL, "--revision", "1", "--note", "Names the wrong tag."]
    assert cli.main(reject) == 0
    out = capsys.readouterr().out
    assert "state now       draft\n  state after     rejected\n" in out
    assert out.endswith(
        f"  loom skill reject {SKILL} --revision 1 --note 'Names the wrong tag.' --apply\n"
    )
    assert _acts(server) == [("save", 1)]
    assert cli.main([*reject, "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is rejected; the skill is unpublished: no revision is served\n"
    )
    assert server.store.rows[-1]["note"] == "Names the wrong tag."

    # A rejected revision is published later; then the skill is archived.
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha, "--apply"]) == 0
    capsys.readouterr()
    server.calls.clear()
    assert cli.main(["skill", "archive", SKILL]) == 0
    out = capsys.readouterr().out
    assert out.startswith(f"{SKILL} revision 1\n  content_sha256  {sha}\n")
    assert "state now       published\n  state after     archived\n" in out
    assert out.endswith(f"  loom skill archive {SKILL} --apply\n")
    assert server.ops() == ["skill.get", "skill.decide"]
    assert cli.main(["skill", "archive", SKILL, "--note", "Retired.", "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is withdrawn; the skill is archived: no revision is served\n"
    )
    assert _acts(server) == [("save", 1), ("reject", 1), ("publish", 1), ("archive", 1)]
    # Archived already: the plan says nothing would change, and exits 0.
    assert cli.main(["skill", "archive", SKILL]) == 0
    assert "nothing would change" in capsys.readouterr().out


@pytest.mark.parametrize(
    "note",
    [
        'Costs $5 more: `tag` isn\'t "v2", née v1.',
        "Names the wrong tag.\n\tThe runbook's last line has the right one.",
    ],
    ids=["expansions", "line-feed-and-tab"],
)
def test_the_command_a_plan_prints_reads_back_as_the_note_given(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str], note: str
) -> None:
    """Fails when a shell reads the printed command as another note than the one given:
    a `$` or a backtick it expands, or a line feed or a tab printed as an escape it
    keeps."""
    _saved(server, folder, "First.", 0)
    capsys.readouterr()
    assert cli.main(["skill", "reject", SKILL, "--revision", "1", "--note", note]) == 0
    # The command is what follows its heading: a line feed in the note is one in it.
    printed = capsys.readouterr().out.partition("To reject:\n")[2].strip()
    assert printed.startswith("loom skill reject ")
    # The words a POSIX shell makes of the line, in place of running `loom`.
    shell = subprocess.run(
        ["sh", "-c", "printf '%s\\0' " + printed.removeprefix("loom ")],
        capture_output=True,
        check=True,
    )
    words = shell.stdout.decode().split("\0")[:-1]
    assert words == ["skill", "reject", SKILL, "--revision", "1", "--note", note, "--apply"]


def test_the_commands_of_a_plan_and_of_a_diff_carry_the_session_options(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command of a publish, reject or archive plan, or the publish line
    of a diff, leaves out the `--org` and `--server` the run was given: copied, it decides
    the skill in the org and on the server of the default session. Fails too when the
    note a shell reads from the reject line is not the one given."""
    session = ["--org", "dev", "--server", "https://loom.example"]
    given = ("dev", "https://loom.example", None)
    tail = " --apply --org dev --server https://loom.example"
    first = _saved(server, folder, "Roll back with the last tag.", 0)
    capsys.readouterr()
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", first]
    assert cli.main([*publish, *session]) == 0
    line = capsys.readouterr().out.splitlines()[-1].strip()
    assert line == f"loom skill publish {SKILL} --revision 1 --sha256 {first}{tail}"
    assert session_of(line) == given

    note = "Names the wrong tag.\nIt isn't the last."
    assert cli.main(["skill", "reject", SKILL, "--revision", "1", "--note", note, *session]) == 0
    reject = parsed(capsys.readouterr().out.partition("To reject:\n")[2].strip())
    assert (reject.action, reject.revision, reject.note, reject.apply) == ("reject", 1, note, True)
    assert (reject.org, reject.server, reject.profile) == given

    assert cli.main([*publish, "--apply"]) == 0
    second = _saved(server, folder, "Roll back with the tag before the last.", 1)
    capsys.readouterr()
    assert cli.main(["skill", "diff", SKILL, *session]) == 0
    line = capsys.readouterr().out.splitlines()[-1].strip()
    assert line == f"loom skill publish {SKILL} --revision 2 --sha256 {second}{tail}"
    assert session_of(line) == given

    assert cli.main(["skill", "archive", SKILL, *session]) == 0
    line = capsys.readouterr().out.splitlines()[-1].strip()
    assert line == f"loom skill archive {SKILL}{tail}"
    assert session_of(line) == given


def test_diff_compares_the_published_revision_with_the_open_draft(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the diff's last command names another revision or hash than the side
    it showed, or when its reads are not marked as inspections."""
    first = _saved(server, folder, "Roll back with the last tag.", 0)
    assert (
        cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", first, "--apply"]) == 0
    )
    second = _saved(server, folder, "Roll back with the tag before the last.", 1)
    capsys.readouterr()
    assert cli.main(["skill", "diff", SKILL]) == 0
    out = capsys.readouterr().out
    assert f"--- {SKILL}@1/SKILL.md\n+++ {SKILL}@2/SKILL.md\n" in out
    assert "-Roll back with the last tag.\n+Roll back with the tag before the last.\n" in out
    assert "reference.md" not in out  # the file that did not change
    assert out.endswith(
        f"revision 2 (draft)  content_sha256 {second}\n"
        "To publish the revision this diff showed:\n"
        f"  loom skill publish {SKILL} --revision 2 --sha256 {second} --apply\n"
    )
    assert [(op, sent["revision"], sent["include_files"]) for op, sent in server.calls] == [
        ("skill.get", 0, True),
        ("skill.get", 2, True),
    ]
    assert {sent["consumer"] for _, sent in server.calls} == {CLI_INSPECT_CONSUMER}

    # Named revisions, the other way round.
    assert cli.main(["skill", "diff", SKILL, "--from", "2", "--to", "1", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert (report["from"], report["revision"]) == (f"{SKILL}@2", 1)
    assert (report["content_sha256"], report["revision_state"]) == (first, "published")
    assert "+Roll back with the last tag." in report["diff"]


def test_diff_compares_a_folder_with_the_revision_under_review(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sha = _saved(server, folder, "Roll back with the last tag.", 0)
    capsys.readouterr()
    # The folder as saved: no file differs, and the command names the draft.
    assert cli.main(["skill", "diff", SKILL, str(folder)]) == 0
    assert capsys.readouterr().out == (
        "no file differs\n\n"
        f"revision 1 (draft)  content_sha256 {sha}\n"
        "To publish the revision this diff showed:\n"
        f"  loom skill publish {SKILL} --revision 1 --sha256 {sha} --apply\n"
    )
    # A folder that moved on, and one with a file the revision lacks.
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="Edited here."))
    (folder / "extra.md").write_text("Only here.\n")
    assert cli.main(["skill", "diff", SKILL, str(folder)]) == 0
    out = capsys.readouterr().out
    assert f"--- {folder}/SKILL.md\n+++ {SKILL}@1/SKILL.md\n" in out
    assert "-Edited here.\n+Roll back with the last tag.\n" in out
    assert f"--- {folder}/extra.md\n+++ /dev/null\n" in out


def test_diff_names_a_file_whose_text_differs_with_no_line_to_show(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the diff says no file differs above a publish command whose hash is
    not the folder's: files equal line by line (other line endings, no final newline)
    and an empty file one side lacks."""
    sha = _saved(server, folder, "Roll back with the last tag.", 0)
    capsys.readouterr()
    crlf = (folder / "SKILL.md").read_bytes().replace(b"\n", b"\r\n")
    (folder / "SKILL.md").write_bytes(crlf)
    (folder / "reference.md").write_bytes(b"# Reference")
    (folder / "empty.md").write_bytes(b"")
    assert cli.main(["skill", "diff", SKILL, str(folder)]) == 0
    endings = "\\ The files differ only in line endings or the final newline.\n"
    assert capsys.readouterr().out == (
        f"--- {folder}/SKILL.md\n+++ {SKILL}@1/SKILL.md\n{endings}"
        f"--- {folder}/empty.md\n+++ /dev/null\n\\ The file is empty.\n"
        f"--- {folder}/reference.md\n+++ {SKILL}@1/reference.md\n{endings}"
        "\n"
        f"revision 1 (draft)  content_sha256 {sha}\n"
        "To publish the revision this diff showed:\n"
        f"  loom skill publish {SKILL} --revision 1 --sha256 {sha} --apply\n"
    )


def test_diff_exits_without_a_diff_when_a_side_is_missing(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["skill", "diff", "team/no-such-skill"]) == 1
    sha = _saved(server, folder, "First.", 0)
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha, "--apply"]) == 0
    capsys.readouterr()
    # Published, and no draft waits: the revision under review must be named.
    assert cli.main(["skill", "diff", SKILL]) == 1
    assert "no open draft; name the revision with --to" in capsys.readouterr().err
    assert cli.main(["skill", "diff", SKILL, "--to", "7"]) == 1
    assert "there is no revision 7" in capsys.readouterr().err
    assert cli.main(["skill", "diff", SKILL, str(folder), "--from", "1"]) == 2
    assert cli.main(["skill", "diff", SKILL, str(folder / "missing"), "--to", "1"]) == 2
    assert cli.main(["skill", "diff", "deploy-notes"]) == 2


def test_diff_prints_the_notes_of_both_reads_once(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails if a diff is printed without what its two reads say the server did not apply
    or could not read, in text or under `--json`, whose object is built from the reads
    and holds neither key; if a line both reads carry is printed twice; if the notes
    change the diff; or if a side that is missing is said without them or before them."""
    first = _saved(server, folder, "Roll back with the last tag.", 0)
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", first, "--apply"]
    assert cli.main(publish) == 0
    _saved(server, folder, "Roll back with the tag before the last.", 1)
    capsys.readouterr()
    diff = ["skill", "diff", SKILL]
    plain = []
    for flags in ((), ("--json",)):
        assert cli.main([*diff, *flags]) == 0
        plain.append(capsys.readouterr())
        assert plain[-1].err == ""
    noted(monkeypatch, HANDLERS, "skill.get")
    for flags, before in zip(((), ("--json",)), plain, strict=True):
        assert cli.main([*diff, *flags]) == 0
        printed = capsys.readouterr()
        assert (printed.out, printed.err) == (before.out, NOTES)
    # The first read finds no such skill; then the second finds no such revision.
    assert cli.main(["skill", "diff", "team/no-such-skill"]) == 1
    missing = "loom skill diff: no such skill or revision; name the revision with --to\n"
    assert capsys.readouterr().err == NOTES + missing
    assert cli.main([*diff, "--to", "7"]) == 1
    assert capsys.readouterr().err == (
        f"{NOTES}loom skill diff: there is no revision 7 of {SKILL}\n"
    )


@pytest.mark.parametrize("decision", ["publish", "reject", "archive"])
def test_a_decision_prints_the_servers_notes_on_standard_error(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    decision: str,
) -> None:
    """Fails if the plan of a decision is printed without the notes of the read it was
    made from, in text or under `--json`, whose object is the plan and holds neither
    key; if the line that says there is no such skill comes without them or before them;
    if a decision prints its text without the notes of its answer; or if `--apply
    --json`, whose answer holds both keys, prints them a second time."""
    sha = _saved(server, folder, "First.", 0)
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]
    flags = {
        "publish": publish[3:],
        "reject": ["--revision", "1", "--note", "Names the wrong tag."],
        "archive": [],
    }[decision]
    if decision == "archive":
        assert cli.main([*publish, "--apply"]) == 0
    run = ["skill", decision, SKILL, *flags]
    capsys.readouterr()
    plain = []
    for more in ((), ("--json",)):
        assert cli.main([*run, *more]) == 0
        plain.append(capsys.readouterr())
        assert plain[-1].err == ""
    noted(monkeypatch, HANDLERS, "skill.get")
    noted(monkeypatch, HANDLERS, "skill.decide")
    for more, before in zip(((), ("--json",)), plain, strict=True):
        assert cli.main([*run, *more]) == 0
        printed = capsys.readouterr()
        assert (printed.out, printed.err) == (before.out, NOTES)
    assert cli.main(["skill", decision, "team/no-such-skill", *flags]) == 1
    assert capsys.readouterr().err == (f"{NOTES}loom skill {decision}: no such skill or revision\n")
    assert cli.main([*run, "--apply"]) == 0
    printed = capsys.readouterr()
    assert printed.out.startswith(SKILL) and printed.err == NOTES
    # Decided already: the server answers the same state again.
    assert cli.main([*run, "--apply", "--json"]) == 0
    printed = capsys.readouterr()
    answer = json.loads(printed.out)
    assert printed.err == "" and {name: answer[name] for name in NOTED} == NOTED


# A text that names an operation the server serves, one it does not, and a tool no
# listing holds.
UNSERVED = "Save with `memory.set`, then call `tracker.no_such` or the tool `loom_missing_tool`."
UNSERVED_LINES = (
    "Names 2 operations this server does not serve:\n  tracker.no_such\n  loom_missing_tool\n"
)


def test_publish_plan_names_unknown_operations(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plan of a publish leaves out the operations the revision names
    that the server does not serve, prints them after the lines that say nothing was
    decided, exits other than 0 over them, or names them for another decision."""
    sha = _saved(server, folder, UNSERVED, 0)
    capsys.readouterr()
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]
    assert cli.main(publish) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1\n"
        f"  content_sha256  {sha}\n"
        "  author          human:alice@example.com\n"
        "  state now       draft\n"
        "  state after     published\n"
        f"{UNSERVED_LINES}"
        "nothing was decided. To publish:\n"
        f"  loom skill publish {SKILL} --revision 1 --sha256 {sha} --apply\n"
    )
    assert cli.main([*publish, "--json"]) == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["unknown_operations"] == ["tracker.no_such", "loom_missing_tool"]
    # One name reads as one.
    one = cli_skill.render_decision_plan(SKILL, {**plan, "unknown_operations": ["a.b"]}, "run")
    assert (
        "  state after     published\nNames 1 operation this server does not serve:\n  a.b\n" in one
    )

    # A reject stops the revision: its plan names none.
    reject = ["skill", "reject", SKILL, "--revision", "1", "--note", "Not yet."]
    assert cli.main([*reject, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["unknown_operations"] == []
    assert cli.main(reject) == 0
    assert "does not serve" not in capsys.readouterr().out
    assert _acts(server) == [("save", 1)]
    assert all(sent["dry_run"] for op, sent in server.calls if op == "skill.decide")


def test_publish_result_names_them(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the result of a publish leaves out the operations its answer says the
    server does not serve, or a repeat of the publish prints another list."""
    sha = _saved(server, folder, UNSERVED, 0)
    capsys.readouterr()
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha, "--apply"]
    result = (
        f"{SKILL} revision 1 is published; the skill is published: revision 1 is served\n"
        f"{UNSERVED_LINES}"
    )
    assert cli.main(publish) == 0
    assert capsys.readouterr().out == result
    assert cli.main(publish) == 0
    assert capsys.readouterr().out == result
    assert _acts(server) == [("save", 1), ("publish", 1)]
    # An archive answers no operations and prints none.
    assert cli.main(["skill", "archive", SKILL, "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is withdrawn; the skill is archived: no revision is served\n"
    )


def test_a_plan_with_no_unknown_operation_prints_no_line(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a revision that names only operations the server serves gets the
    sentence in its plan or in its result."""
    sha = _saved(server, folder, "Save with `memory.set`.", 0)
    assert server.store.rows[-1]["op_names"] == ["memory.set"]
    capsys.readouterr()
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]
    assert cli.main(publish) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1\n"
        f"  content_sha256  {sha}\n"
        "  author          human:alice@example.com\n"
        "  state now       draft\n"
        "  state after     published\n"
        "nothing was decided. To publish:\n"
        f"  loom skill publish {SKILL} --revision 1 --sha256 {sha} --apply\n"
    )
    assert cli.main([*publish, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["unknown_operations"] == []
    assert cli.main([*publish, "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is published; the skill is published: revision 1 is served\n"
    )


class _WithoutOperations:
    """An answer as a server one release behind sends it: with no `operations`."""

    def __init__(self, answer: Any) -> None:
        self.answer = answer

    def model_dump_json(self) -> str:
        return str(self.answer.model_dump_json(exclude={"operations"}))


def test_an_answer_without_the_field_prints_no_line(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a read or a publish answer that holds no `operations` breaks the plan
    or the result, or prints the sentence."""
    sha = _saved(server, folder, UNSERVED, 0)
    capsys.readouterr()
    for op in ("skill.get", "skill.decide"):
        model, handler = HANDLERS[op]

        async def behind(body: Any, handler: Any = handler) -> _WithoutOperations:
            return _WithoutOperations(await handler(body))

        monkeypatch.setitem(HANDLERS, op, (model, behind))
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]
    assert cli.main(publish) == 0
    out = capsys.readouterr().out
    assert "does not serve" not in out and out.endswith("--apply\n")
    assert cli.main([*publish, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["unknown_operations"] == []
    assert cli.main([*publish, "--apply"]) == 0
    assert capsys.readouterr().out == (
        f"{SKILL} revision 1 is published; the skill is published: revision 1 is served\n"
    )


def test_show_is_an_inspection(server: _Server, folder: Path) -> None:
    _saved(server, folder, "First.", 0)
    assert cli.main(["skill", "show", SKILL, "--revision", "1"]) == 0
    ((_, sent),) = server.calls
    assert sent["consumer"] == cli_skill.INSPECT_CONSUMER == CLI_INSPECT_CONSUMER


def test_the_plan_of_an_authors_publish_says_what_the_server_will_do(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plan tells a revision's author the publish would land while the
    namespace requires independent review, exits 0 for it, or does not print the
    server's refusal; or when, where the namespace does not require it, the plan does
    not say the publish is the author's own."""
    sha = _saved(server, folder, "First.", 0)
    server.caller = ALICE
    publish = ["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]
    server.store.review_rule = "independent"
    capsys.readouterr()
    assert cli.main(publish) == 1
    out = capsys.readouterr().out
    assert "  state after     unchanged: the server would refuse\n" in out
    assert (
        "`publish` would be refused:\n  You contributed to this revision (alice@example.com)" in out
    )
    assert "--apply" not in out
    assert cli.main([*publish, "--apply"]) == 1
    assert "[AUTH_INSUFFICIENT]" in capsys.readouterr().err
    server.store.review_rule = ""
    assert cli.main(publish) == 0
    out = capsys.readouterr().out
    assert "  state after     published\n" in out
    assert "You contributed to this revision: the publish is recorded as yours.\n" in out
    assert _acts(server) == [("save", 1)]
    assert cli.main([*publish, "--apply"]) == 0
    assert _acts(server) == [("save", 1), ("publish", 1)]
    assert server.store.audit[-1]["subject"]["self_published"] is True


def test_a_server_that_does_not_judge_a_decision_is_not_asked_to_make_it(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when, against a server whose `skill.decide` takes no `dry_run`, a plan sends
    the decision, which that server would make, or exits other than 2."""
    sha = _saved(server, folder, "First.", 0)
    server.unserved_fields = {"dry_run"}
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]) == 2
    assert "does not judge a decision before it is made" in capsys.readouterr().err
    assert "skill.decide" not in server.ops() and _acts(server) == [("save", 1)]


def test_a_plan_a_replica_of_an_older_build_decided_says_so(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a plan whose dry run a replica one release behind made for real, as
    during a rolling upgrade, says nothing was decided or exits 0."""
    sha = _saved(server, folder, "First.", 0)
    server.caller = BOB
    server.ignored_fields = {"dry_run"}
    assert cli.main(["skill", "publish", SKILL, "--revision", "1", "--sha256", sha]) == 2
    captured = capsys.readouterr()
    assert "made the decision instead of judging it" in captured.err
    assert "nothing was decided" not in captured.out
    assert _acts(server) == [("save", 1), ("publish", 1)]
