"""`loom skill save` and `loom skill delete`, and the draft flags of `list` and `show`,
against the handlers.

Without `--apply` either command only reads. With it, the `expected_revision` a save
sends is the one given on the command line, 0 when none is. These tests fail when a run
without `--apply` saves or deletes, when `--apply` fills `expected_revision` from a read,
when a conflict or a refusal exits 0, when the text of a draft is printed without the
line that says it was not reviewed, when a delete says the text is gone while its
removal is running, when `--revision 0` is sent as a delete of the whole skill, when
`--evidence` flags are not sent as given, or when a save whose evidence the server
ignored exits 0. They also fail when `--source-class` is not sent and stored as given,
takes a class a caller may not declare, or is missing from the plan and the command it
prints, when `show --path` prints a draft's file without the line that says it was not
reviewed, or when what the server did not apply or could not read is not printed on
standard error.
"""

from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import Any

import pytest
from loom import cli, cli_skill

from server.core.paths import REPO_ROOT
from server.identity.api.models_skills import SkillCheckInput, SkillGetInput, SkillSaveInput
from server.identity.app.skill_save import handle_skill_save
from server.identity.app.skills import handle_skill_check, handle_skill_get
from server.identity.domain import skill_drafts
from server.memory.domain.provenance import CALLER_DECLARABLE
from tests.unit.cli_commands import parsed, session_of
from tests.unit.cli_notes import NOTED, NOTES, noted
from tests.unit.skill_cli_server import HANDLERS, wired
from tests.unit.skill_cli_server import Server as _Server

SKILL_MD = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n{body}\n"
# The description writes out `team`, the namespace the folder is saved to: every save of
# it answers this finding, and a save that wrote prints it first.
# What a written save answers comes next: the namespace's one other administrator publishes.
NEXT = (
    "The draft is not served until it is published. second-admin@example.com can publish "
    "it from the dashboard, the CLI or an SDK; an agent's tool connection does not publish."
)
NAMED = (
    "finding    literal_namespace        SKILL.md line 3: the checked namespace's own name; "
    "`{{loom.skill_namespace}}` in its place names the namespace that holds the skill, in a "
    "copy saved elsewhere too"
)


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> _Server:
    return wired(monkeypatch, tmp_path)


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    root = tmp_path / "deploy-notes"
    root.mkdir()
    (root / "SKILL.md").write_text(SKILL_MD.format(body="Roll back with the last tag."))
    (root / "reference.md").write_text("# Reference\n")
    return root


def _save(folder: Path, *flags: str) -> int:
    return cli.main(["skill", "save", str(folder), "--namespace", "team", *flags])


def test_without_apply_a_new_skill_is_checked_and_nothing_is_saved(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder) == 0
    out = capsys.readouterr().out
    assert "ok: the package rules pass" in out
    assert "next revision: 1 (a new skill)\nreplaces: nothing\n" in out
    assert out.endswith(
        f"nothing was saved. To save this folder as a draft:\n"
        f"  loom skill save {folder} --namespace team --apply\n"
    )
    assert server.ops() == ["skill.check", "skill.list"]
    assert server.store.rows == []


def test_without_apply_the_revision_a_save_would_replace_is_named(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply") == 0
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="A second cut."))
    server.calls.clear()
    capsys.readouterr()
    assert _save(folder) == 0
    out = capsys.readouterr().out
    saved_at = server.store.rows[0]["at"].isoformat()
    assert "next revision: 2\n" in out
    assert f"replaces: revision 1 (draft), saved by human:alice@example.com at {saved_at}\n" in out
    assert out.endswith("--namespace team --apply --expected-revision 1\n")
    # Reads only, each under the namespace named.
    assert server.ops() == ["skill.check", "skill.list", "skill.get"]
    assert {sent["namespace"] for _, sent in server.calls} == {"team"}
    assert len(server.store.rows) == 1


def test_the_plan_finds_the_skill_among_every_skill_a_namespace_may_hold(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The listing keeps each skill whose name or description holds the name, so the
    skill itself can be the last of them."""
    for i in range(skill_drafts.SKILLS_MAX - 1):
        row = {"org": "dev", "namespace": "team", "description": "Read before deploy-notes."}
        server.store.add(f"a-{i:03}", 1, "save", 1, "a" * 64, **row)
    assert _save(folder, "--apply") == 0
    capsys.readouterr()
    assert _save(folder) == 0
    out = capsys.readouterr().out
    assert "next revision: 2\n" in out
    assert out.endswith("--namespace team --apply --expected-revision 1\n")


def test_apply_sends_zero_when_no_revision_is_given_and_prints_the_conflict(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply") == 0
    first = capsys.readouterr().out
    sha = server.store.rows[0]["content_sha256"]
    assert first == (
        f"{NAMED}\nsaved team/deploy-notes revision 1 as a draft (content_sha256 {sha})\n{NEXT}\n"
    )
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="A second cut."))
    server.calls.clear()
    # The skill holds revision 1. No read fills the number in: the save conflicts.
    assert _save(folder, "--apply") == 1
    out = capsys.readouterr().out
    assert out == (
        f"conflict: team/deploy-notes is at revision 1 (content_sha256 {sha}), and this "
        "save was made from revision 0. Nothing was saved.\n"
    )
    ((op, sent),) = server.calls
    assert (op, sent["expected_revision"]) == ("skill.save", 0)
    assert len(server.store.rows) == 1


def test_apply_sends_the_revision_the_note_and_the_source_given(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply") == 0
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="A second cut."))
    server.calls.clear()
    capsys.readouterr()
    flags = ["--apply", "--expected-revision", "1", "--note", "second cut"]
    flags += ["--source-repo", "https://example.test/team/skills", "--source-commit", "c0ffee"]
    assert _save(folder, *flags, "--json") == 0
    answer = json.loads(capsys.readouterr().out)
    assert (answer["written"], answer["revision"], answer["revision_state"]) == (True, 2, "draft")
    ((_, sent),) = server.calls
    assert (sent["expected_revision"], sent["note"]) == (1, "second cut")
    assert sent["source"] == {"repo": "https://example.test/team/skills", "commit": "c0ffee"}
    assert [f["path"] for f in sent["files"]] == ["SKILL.md", "reference.md"]
    assert server.store.rows[-1]["note"] == "second cut"


def test_a_source_repo_url_is_sent_stored_and_printed_without_its_user_info(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the plan or the command it prints, the `source.repo` a save sends or
    the `origin` the saved revision holds carries the user info of the URL
    `--source-repo` was given. The printed command is read as a shell splits it, not
    through the parser, whose reading of the option would hide a printed user info."""
    typed = ("--source-repo", "https://ci:made-up@example.test/team/skills")
    named = "https://example.test/team/skills"
    assert _save(folder, *typed) == 0
    plan = capsys.readouterr().out
    words = shlex.split(plan.splitlines()[-1])
    assert words[words.index("--source-repo") + 1] == named
    server.calls.clear()
    assert _save(folder, "--apply", *typed) == 0
    ((_, sent),) = server.calls
    assert sent["source"] == {"repo": named}
    assert json.loads(server.store.rows[-1]["origin"])["source"]["repo"] == named
    said = (plan, capsys.readouterr().out, json.dumps(sent), server.store.rows[-1]["origin"])
    assert not any(mark in text for text in said for mark in ("ci:", "ci@", "made-up"))


def test_apply_of_the_latest_revisions_files_says_unchanged_and_exits_0(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply") == 0
    capsys.readouterr()
    assert _save(folder, "--apply") == 0
    assert capsys.readouterr().out == (
        "unchanged: revision 1 of team/deploy-notes already holds these files. Nothing was saved.\n"
    )
    assert len(server.store.rows) == 1


@pytest.mark.parametrize("flags", [(), ("--apply",)], ids=["plan", "apply"])
def test_a_refused_folder_exits_1_and_saves_nothing(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str], flags: tuple[str, ...]
) -> None:
    (folder / "run.sh").write_text("echo hi\n")
    assert _save(folder, *flags) == 1
    out = capsys.readouterr().out
    assert "file_type" in out and "refused: 1 rules broken" in out
    assert "next revision" not in out
    assert server.ops() == (["skill.save"] if flags else ["skill.check"])
    assert server.store.rows == []


def test_a_folder_that_cannot_be_read_exits_2_and_sends_nothing(
    server: _Server, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(tmp_path / "no-such-folder", "--apply") == 2
    assert "nothing was sent" in capsys.readouterr().err
    assert server.calls == []


@pytest.mark.parametrize(
    ("flags", "missing"),
    [(("--apply",), "skill.save"), ((), "skill.check"), ((), "skill.list")],
)
def test_a_server_without_an_op_the_action_needs_exits_2(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    flags: tuple[str, ...],
    missing: str,
) -> None:
    server.serves.discard(missing)
    assert _save(folder, *flags) == 2
    assert f"loom skill save: this server does not serve {missing}" in capsys.readouterr().err
    assert server.store.rows == []


def test_save_needs_a_namespace(server: _Server, folder: Path) -> None:
    with pytest.raises(SystemExit) as refused:
        cli.main(["skill", "save", str(folder)])
    assert refused.value.code == 2 and server.calls == []


LABELS = ["--name", "deploy-rules", "--description", "Rules to read before a deploy"]


def _refused(server: _Server, capsys: pytest.CaptureFixture[str], *flags: str) -> str:
    """The reason a `save` invoked with `flags` gave, before any request."""
    for apply in ((), ("--apply",)):
        assert cli.main(["skill", "save", *flags, "--namespace", "team", *apply]) == 2
        err = capsys.readouterr().err
        assert err.startswith("loom skill save: ") and err.endswith("; nothing was sent\n")
    assert server.calls == []
    return err.removeprefix("loom skill save: ").removesuffix("; nothing was sent\n")


def test_from_memory_with_a_folder_exits_2(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    said = _refused(server, capsys, str(folder), "--from-memory", "team/a", *LABELS)
    assert said == "give a skill folder or --from-memory, not both"


def test_save_with_neither_exits_2(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    assert _refused(server, capsys) == "give a skill folder, or --from-memory <namespace>/<key>"


def test_a_fifty_first_memory_exits_2(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    """Fails if a 51st memory is cut and not refused, or if the `--evidence` flags are
    not counted with the memories."""
    fifty = [part for n in range(50) for part in ("--from-memory", f"team/k{n}")]
    said = _refused(server, capsys, *fifty, "--from-memory", "team/k50", *LABELS)
    assert said == "a draft cites at most 50 entries"
    said = _refused(server, capsys, *fifty, "--evidence", "run:team:r1", *LABELS)
    assert said == "a draft cites at most 50 entries"


def test_name_without_from_memory_exits_2(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for label in (LABELS[:2], LABELS[2:]):
        assert _refused(server, capsys, str(folder), *label) == (
            "--name and --description go with --from-memory: a folder's are in its SKILL.md"
        )
    for label in (LABELS[:2], LABELS[2:], []):
        assert _refused(server, capsys, "--from-memory", "team/a", *label) == (
            "--from-memory needs --name and --description: the draft's frontmatter"
        )


def test_a_memory_named_twice_exits_2(server: _Server, capsys: pytest.CaptureFixture[str]) -> None:
    twice = ["--from-memory", "team/a", "--from-memory", "team/b", "--from-memory", "team/a"]
    assert _refused(server, capsys, *twice, *LABELS) == "team/a is named twice"


@pytest.mark.parametrize("value", ["team", "team/", "/key"])
def test_a_malformed_memory_exits_2(
    server: _Server, capsys: pytest.CaptureFixture[str], value: str
) -> None:
    said = _refused(server, capsys, "--from-memory", value, *LABELS)
    assert said == "name a memory <namespace>/<key>"


def test_a_source_with_from_memory_exits_2(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The text comes from memories: a repository is no source of it."""
    said = _refused(server, capsys, "--from-memory", "team/a", *LABELS, "--source-commit", "c0")
    assert said == "--source-repo, --source-path and --source-commit go with a folder"


def test_a_source_class_with_from_memory_exits_2(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    """The text is built from stored rows: its class is not the caller's to choose.
    Fails if the flag is sent, or dropped without a word."""
    declared = ("--source-class", "external")
    said = _refused(server, capsys, "--from-memory", "team/a", *LABELS, *declared)
    assert said == (
        "--source-class goes with a folder: a draft built from memories is saved as derived"
    )


def test_a_folder_save_is_unchanged(server: _Server, folder: Path) -> None:
    """The requests of a folder's plan and of its save carry no field of a draft built
    from memories."""
    assert _save(folder) == 0
    assert _save(folder, "--apply") == 0
    (_, checked), (_, listed), (_, saved) = server.calls
    assert server.ops() == ["skill.check", "skill.list", "skill.save"]
    identity = {"org", "namespace", "agent", "user_id", "session_id", "run_id"}
    assert set(checked) - identity == {"files"}
    assert set(listed) - identity == {"namespace_scope", "kind", "state", "query", "limit"}
    assert set(saved) - identity == {"files", "expected_revision"}


def test_list_sends_the_state_and_the_draft_filter_and_marks_a_team_row(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply") == 0
    server.calls.clear()
    capsys.readouterr()
    argv = ["skill", "list", "--namespace", "team", "--kind", "team"]
    assert cli.main([*argv, "--state", "all", "--open-drafts"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].split()[:2] == ["team", "team/deploy-notes"]
    assert lines[0].endswith("How this team deploys.  [unpublished, draft revision 1]")
    assert lines[1:] == ["1 skills"]
    ((_, sent),) = server.calls
    assert (sent["state"], sent["open_draft_only"]) == ("all", True)
    # Neither flag given: neither field sent, so the op's defaults decide.
    server.calls.clear()
    assert cli.main(argv) == 0
    assert capsys.readouterr().out == "0 skills\n"
    assert not {"state", "open_draft_only"} & set(server.calls[0][1])


def test_show_of_a_draft_says_the_text_was_not_reviewed_before_it_prints_it(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _save(folder, "--apply", "--note", "first cut") == 0
    server.calls.clear()
    capsys.readouterr()
    assert cli.main(["skill", "show", "team/deploy-notes", "--revision", "1", "--history"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("Revision 1 is a draft: not reviewed.")
    assert out.index(cli_skill._UNSERVED) < out.index("Roll back with the last tag.")
    assert "\nfiles:\n  reference.md  12 bytes" in out
    saved_at = server.store.rows[0]["at"].isoformat()
    assert out.endswith(
        f"history:\n  {saved_at}  save     revision 1  human:alice@example.com  first cut\n"
    )
    ((_, sent),) = server.calls
    assert (sent["revision"], sent["history"]) == (1, True)
    # With no revision named and nothing published, the state and the open draft.
    assert cli.main(["skill", "show", "team/deploy-notes"]) == 0
    assert capsys.readouterr().out == (
        "unpublished: no revision is published.\n"
        "Revision 1 is an open draft: --revision shows it.\n"
    )
    # The read of the skill names neither; the read of its open draft follows it.
    (_, first), (_, second) = server.calls[-2:]
    assert not {"revision", "history"} & set(first)
    assert second["revision"] == 1 and "history" not in second


def test_show_path_of_a_draft_says_the_text_was_not_reviewed(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if one file of a draft is printed without the notice or without the line
    that says it was not reviewed, `SKILL.md` is printed with it, the revision or the
    path is not sent, or a skill with nothing published and no revision named is told
    it holds no such file."""
    assert _save(folder, "--apply") == 0
    server.calls.clear()
    capsys.readouterr()
    argv = ["skill", "show", "team/deploy-notes", "--path", "reference.md"]
    assert cli.main([*argv, "--revision", "1"]) == 0
    out = capsys.readouterr().out
    ((_, sent),) = server.calls
    assert (sent["revision"], sent["path"]) == (1, "reference.md")
    assert out.startswith("Revision 1 is a draft: not reviewed.")
    assert out.endswith(f"\n\n{cli_skill._UNSERVED}\n\n# Reference\n")
    assert "Roll back with the last tag." not in out
    assert cli.main(argv) == 1
    printed = capsys.readouterr()
    assert (printed.out, printed.err) == (
        "",
        "loom skill show: no revision of team/deploy-notes is published; name one with "
        "--revision N\n",
    )


def _delete(*flags: str) -> int:
    return cli.main(["skill", "delete", "team/deploy-notes", *flags])


def _two_revisions(server: _Server, folder: Path) -> None:
    assert _save(folder, "--apply") == 0
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="A second cut."))
    assert _save(folder, "--apply", "--expected-revision", "1") == 0
    server.calls.clear()


def test_delete_without_apply_only_reads_and_names_what_would_go(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _two_revisions(server, folder)
    before = [dict(r) for r in server.store.rows]
    capsys.readouterr()
    assert _delete() == 0
    assert capsys.readouterr().out == (
        "would delete: every revision of team/deploy-notes (1, 2), and the skill\n"
        "no revision is published\n"
        "the audit rows stay\n"
        "nothing was deleted. To delete:\n"
        "  loom skill delete team/deploy-notes --apply\n"
    )
    assert _delete("--revision", "2") == 0
    out = capsys.readouterr().out
    assert out.startswith("would delete: revision 2 of team/deploy-notes\n")
    assert out.endswith("  loom skill delete team/deploy-notes --apply --revision 2\n")
    # One read each, and nothing written, recorded or removed.
    assert server.ops() == ["skill.get", "skill.get"]
    assert all(sent["history"] is True for _, sent in server.calls)
    assert server.store.rows == before
    assert server.store.audit == [] and server.store.removals == []


def test_the_delete_plan_command_carries_the_session_options(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the command a delete plan prints leaves out the `--org` and `--server`
    the plan was read with: copied, it deletes the skill in the org and on the server of
    the default session. Fails too when `--revision` is lost from it."""
    _two_revisions(server, folder)
    capsys.readouterr()
    session = ["--org", "dev", "--server", "https://loom.example"]
    assert _delete(*session) == 0
    whole = capsys.readouterr().out.splitlines()[-1].strip()
    assert whole == (
        "loom skill delete team/deploy-notes --apply --org dev --server https://loom.example"
    )
    assert session_of(whole) == ("dev", "https://loom.example", None)
    assert _delete("--revision", "2", *session) == 0
    one = parsed(capsys.readouterr().out.splitlines()[-1].strip())
    assert (one.skill, one.revision, one.apply) == ("team/deploy-notes", 2, True)
    assert (one.org, one.server, one.profile) == ("dev", "https://loom.example", None)
    assert server.store.audit == [] and server.store.removals == []


def test_the_delete_plan_says_when_the_published_revision_goes(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _two_revisions(server, folder)
    sha = server.store.rows[0]["content_sha256"]
    server.store.add("deploy-notes", 3, "publish", 1, sha, org="dev", namespace="team")
    capsys.readouterr()
    served = (
        "revision 1 is the published one: the skill stops being served, and no older "
        "revision is served in its place\n"
    )
    assert _delete() == 0
    assert served in capsys.readouterr().out
    assert _delete("--revision", "1") == 0
    assert served in capsys.readouterr().out
    assert _delete("--revision", "2") == 0
    assert "\nthe published revision is not among them\n" in capsys.readouterr().out
    assert _delete("--revision", "2", "--json") == 0
    assert json.loads(capsys.readouterr().out) == {"revisions": [2], "published_revision": 1}


def test_a_delete_plan_for_nothing_exits_1(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _delete() == 1
    assert "loom skill delete: there is no team/deploy-notes\n" in capsys.readouterr().err
    _two_revisions(server, folder)
    assert _delete("--revision", "7") == 1
    assert "there is no revision 7 of team/deploy-notes\n" in capsys.readouterr().err
    assert server.store.audit == []


def test_delete_apply_says_whether_the_text_has_left_the_table(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _two_revisions(server, folder)
    sha = server.store.rows[0]["content_sha256"]
    server.store.add("deploy-notes", 3, "publish", 1, sha, org="dev", namespace="team")
    capsys.readouterr()
    assert _delete("--apply", "--revision", "2") == 0
    assert capsys.readouterr().out == (
        "deleted revision 2 of team/deploy-notes\n"
        "removal started; run the command again to confirm\n"
    )
    ((op, sent),) = server.calls
    assert (op, sent["name"], sent["revision"], sent["namespace"]) == (
        "skill.delete",
        "deploy-notes",
        2,
        "team",
    )
    # The repeat while the removal runs, then after it.
    again = (
        "nothing was deleted: there is no revision 2 of team/deploy-notes, or it was "
        "deleted before\n"
    )
    assert _delete("--apply", "--revision", "2") == 0
    assert capsys.readouterr().out == again + "removal started; run the command again to confirm\n"
    server.store.finish()
    assert _delete("--apply", "--revision", "2") == 0
    assert capsys.readouterr().out == again + "no text of this revision is left in the table\n"
    # The whole skill, whose revision 1 is served.
    assert _delete("--apply") == 0
    assert capsys.readouterr().out == (
        "deleted team/deploy-notes: 1 revision\n"
        "the skill is archived: no revision is served\n"
        "removal started; run the command again to confirm\n"
    )
    several = cli_skill.render_deleted("team/deploy-notes", 0, {"deleted_revisions": 2})
    assert several.startswith("deleted team/deploy-notes: 2 revisions\n")
    server.store.finish()
    assert _delete("--apply", "--json") == 0
    assert json.loads(capsys.readouterr().out) == {
        "deleted_revisions": 0,
        "archived": False,
        "text_removed": True,
    }


def test_a_delete_the_server_cannot_run_exits_2(
    server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["skill", "delete", "deploy-notes", "--apply"]) == 2
    assert "name the skill <namespace>/<name>" in capsys.readouterr().err
    # The op reads revision 0 as the whole skill: the command never sends a number
    # below 1, with --apply or without it.
    for flags in (
        ("--revision", "0", "--apply"),
        ("--revision", "0"),
        ("--revision=-1", "--apply"),
    ):
        assert _delete(*flags) == 2
        assert "--revision takes a number from 1" in capsys.readouterr().err
    server.serves.discard("skill.delete")
    assert _delete("--apply") == 2
    assert "this server does not serve skill.delete" in capsys.readouterr().err
    assert server.calls == []


RUN = "run:team:run-2f4d8f0c"
# A run id may hold a colon: the id is everything after the second.
SPLIT_RUN = "run:team:batch:7"
MEMORY = "memory:team:0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11"


def _cited(server: _Server) -> None:
    server.store.runs |= {("team", "run-2f4d8f0c"), ("team", "batch:7")}
    server.store.memories.add(("team", "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11"))


def test_evidence_flags_are_sent_in_order(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a flag is dropped, reordered or split at a colon of its id, if the plan
    does not list the entries or the command it prints loses them, or if a run without
    `--apply` sends them."""
    _cited(server)
    flags = ["--evidence", MEMORY, "--evidence", SPLIT_RUN, "--evidence", RUN]
    assert _save(folder, *flags) == 0
    out = capsys.readouterr().out
    assert (
        f"evidence: 3 entries\n  {MEMORY}\n  {SPLIT_RUN}\n  {RUN}\n"
        "The server checks at the save that each exists and that this token reads it.\n"
    ) in out
    assert out.endswith(
        f"--namespace team --apply --evidence {MEMORY} --evidence {SPLIT_RUN} --evidence {RUN}\n"
    )
    assert server.ops() == ["skill.check", "skill.list"] and server.store.rows == []
    server.calls.clear()
    assert _save(folder, *flags, "--apply") == 0
    ((op, sent),) = server.calls
    assert op == "skill.save"
    assert sent["evidence"] == [
        {"kind": "memory", "namespace": "team", "id": "0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11"},
        {"kind": "run", "namespace": "team", "id": "batch:7"},
        {"kind": "run", "namespace": "team", "id": "run-2f4d8f0c"},
    ]
    assert json.loads(server.store.rows[-1]["origin"])["evidence"] == sent["evidence"]
    # Without the flag the field is not sent.
    server.calls.clear()
    (folder / "SKILL.md").write_text(SKILL_MD.format(body="A second cut."))
    assert _save(folder, "--apply", "--expected-revision", "1") == 0
    assert "evidence" not in server.calls[0][1]


@pytest.mark.parametrize(
    "value", ["run:team", "run", "document:team:d1", "run::r1", "memory:team:", ":team:r1"]
)
def test_a_malformed_evidence_flag_exits_2(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str], value: str
) -> None:
    """Fails if a value with fewer than three parts or another kind is sent, with or
    without `--apply`."""
    for apply in ((), ("--apply",)):
        assert _save(folder, "--evidence", value, *apply) == 2
        assert capsys.readouterr().err == (
            "loom skill save: name evidence as run:<namespace>:<run id> or "
            "memory:<namespace>:<memory id>; nothing was sent\n"
        )
    assert server.calls == []


def test_a_fifty_first_evidence_flag_exits_2(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if more entries than a draft may cite are sent."""
    flags = [part for n in range(51) for part in ("--evidence", f"run:team:run-{n}")]
    assert _save(folder, *flags, "--apply") == 2
    assert capsys.readouterr().err == (
        "loom skill save: a draft cites at most 50 entries; nothing was sent\n"
    )
    assert server.calls == []


def test_an_unreadable_evidence_entry_is_printed_as_a_refusal(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a save the server refused for its evidence exits 0 or hides the note."""
    assert _save(folder, "--evidence", "run:team:run-missing", "--apply") == 1
    out = capsys.readouterr().out
    assert "evidence_unreadable" in out and "evidence entry 1 names no row" in out
    assert out.endswith("refused: 1 rules broken. Nothing was saved.\n")
    assert server.store.rows == []


def test_command_says_when_the_server_ignored_evidence(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A server one release behind serves the save, stores no evidence and names the
    field in `ignored_args`. Fails if the command exits 0, or says nothing."""
    _cited(server)

    async def behind(input: SkillSaveInput) -> Any:
        saved = await handle_skill_save(input.model_copy(update={"evidence": []}))
        return _Ignored(saved.model_dump() | {"ignored_args": ["evidence"]})

    class _Ignored:
        def __init__(self, body: dict[str, Any]) -> None:
            self.body = body

        def model_dump_json(self) -> str:
            return json.dumps(self.body)

    monkeypatch.setitem(HANDLERS, "skill.save", (SkillSaveInput, behind))
    assert _save(folder, "--evidence", RUN, "--apply") == 1
    streams = capsys.readouterr()
    assert streams.err == (
        "not applied by the server: evidence\n"
        "This server did not record the evidence: it is one release behind. Save again "
        "after the upgrade.\n"
    )
    named, saved, _ = streams.out.splitlines()
    assert named == NAMED
    assert saved.startswith("saved team/deploy-notes revision 1 as a draft")
    assert json.loads(server.store.rows[-1]["origin"]) == {}


FOUR = [
    "run:team:run-2f4d8f0c",
    "run:team:batch:7",
    "run:team:run-third",
    "memory:team:0b0e7a52-3c1d-4f6e-9a57-2f4d8f0c6a11",
]


def _flags(values: list[str]) -> list[str]:
    return [part for value in values for part in ("--evidence", value)]


def _four_cited(server: _Server, folder: Path) -> None:
    """Revision 1 of the folder's skill, a draft that cites four entries."""
    _cited(server)
    server.store.runs.add(("team", "run-third"))
    assert _save(folder, *_flags(FOUR), "--apply") == 0
    server.calls.clear()


def test_plan_names_evidence_the_save_drops(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A folder save over a draft that cites four entries. Fails if the plan is silent,
    its read of the revision it replaces does not ask for the evidence, the line counts
    a repeated flag twice, or `--json` leaves the count out of `replaces`."""
    _four_cited(server, folder)
    capsys.readouterr()

    assert _save(folder) == 0
    out = capsys.readouterr().out
    assert (
        "replaces: revision 1 (draft), saved by human:alice@example.com at "
        f"{server.store.rows[0]['at'].isoformat()}\n"
        "Revision 1 cites 4 entries; this save cites none.\n"
    ) in out
    asked = [sent.get("include_evidence") for op, sent in server.calls if op == "skill.get"]
    assert asked == [True]

    # Two of the four, one of them twice.
    assert _save(folder, *_flags([FOUR[0], FOUR[3], FOUR[0]])) == 0
    assert "Revision 1 cites 4 entries; this save cites 2.\n" in capsys.readouterr().out

    assert _save(folder, "--json") == 0
    assert json.loads(capsys.readouterr().out)["replaces"]["evidence_count"] == 4
    assert len(server.store.rows) == 1


class _Answer:
    """An answer a handler of another build gives, as the wire carries it."""

    def __init__(self, body: dict[str, Any]) -> None:
        self.body = body

    def model_dump_json(self) -> str:
        return json.dumps(self.body)


def test_plan_is_silent_when_the_save_cites_the_same_entries(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails if the plan prints the line for a save that cites the same set, in another
    order or with a memory's id in another case, or against a server that ignores the
    flag and answers no count."""
    _four_cited(server, folder)
    capsys.readouterr()
    same = [FOUR[3].replace("0b0e7a52", "0B0E7A52"), FOUR[1], FOUR[0], FOUR[2]]
    assert _save(folder, *_flags(same)) == 0
    assert "cites" not in capsys.readouterr().out

    # A server one release behind: no count, and nothing said.
    async def behind(input: SkillGetInput) -> Any:
        got = await handle_skill_get(input.model_copy(update={"include_evidence": False}))
        left = got.model_dump(
            mode="json", exclude={"evidence", "evidence_count", "evidence_withheld"}
        )
        return _Answer(left | {"ignored_args": ["include_evidence"]})

    monkeypatch.setitem(HANDLERS, "skill.get", (SkillGetInput, behind))
    assert _save(folder) == 0
    assert "cites" not in capsys.readouterr().out
    assert _save(folder, "--json") == 0
    assert "evidence_count" not in json.loads(capsys.readouterr().out)["replaces"]


def test_a_revision_without_evidence_adds_no_line_to_the_plan(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a save over a revision that cites nothing prints the line, whatever
    this save cites."""
    _cited(server)
    assert _save(folder, "--apply") == 0
    capsys.readouterr()
    assert _save(folder, "--evidence", RUN) == 0
    assert "cites" not in capsys.readouterr().out
    assert _save(folder, "--json") == 0
    assert json.loads(capsys.readouterr().out)["replaces"]["evidence_count"] == 0


def test_plan_counts_a_withheld_entry_as_dropped() -> None:
    """Fails if the plan is silent when this save cites every entry the token was
    answered and the revision cites one more in a namespace the token cannot read."""
    kept = {"kind": "run", "namespace": "team", "id": "run-2f4d8f0c"}
    got = {
        "revision": 2,
        "evidence_count": 2,
        "evidence": [{"position": 1, **kept, "available": True}],
        "evidence_withheld": True,
    }
    assert cli_skill.evidence_drop_line(got, [kept]) == (
        "Revision 2 cites 2 entries; this save cites 1."
    )


@pytest.mark.parametrize("declared", ["derived", "external", "imported", ""])
def test_source_class_is_sent_and_stored_only_when_given(
    server: _Server, folder: Path, declared: str
) -> None:
    """Fails if a class given is not the one sent and stored, or a save without the
    flag sends one: the server then records the text as the writer's own."""
    flags = ["--source-class", declared] if declared else []
    assert _save(folder, "--apply", *flags) == 0
    ((op, sent),) = server.calls
    assert op == "skill.save" and sent.get("source_class") == (declared or None)
    assert ("source_class" in sent) == bool(declared)
    assert server.store.rows[-1]["source_class"] == (declared or "asserted")


def test_a_save_of_files_the_revision_holds_keeps_the_class_recorded(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a second save of the same folder under another class writes a row or
    exits non-zero: the class is recorded with the files, once."""
    assert _save(folder, "--apply", "--source-class", "external") == 0
    capsys.readouterr()
    assert _save(folder, "--apply", "--source-class", "derived") == 0
    assert capsys.readouterr().out.startswith("unchanged: revision 1 of team/deploy-notes")
    (row,) = server.store.rows
    assert row["source_class"] == "external"


def test_the_source_classes_are_the_ones_a_caller_may_declare(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if the flag takes a class the server refuses, lacks one it takes, or sends
    a request for a class that is the server's to set."""
    assert set(cli_skill.DECLARED_SOURCE_CLASSES) == CALLER_DECLARABLE
    for refused in ("asserted", "extracted"):
        with pytest.raises(SystemExit) as stopped:
            _save(folder, "--apply", "--source-class", refused)
        assert stopped.value.code == 2
        assert f"argument --source-class: invalid choice: '{refused}'" in capsys.readouterr().err
    assert server.calls == []


def test_the_plan_names_the_source_class_and_its_command_carries_it(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a plan made with the flag does not name the class, prints a command
    without it (the save run from the plan would record the text as the writer's own),
    puts the flag anywhere but before the evidence, sends the class without `--apply`,
    or names a class for a run without the flag."""
    assert _save(folder, "--source-class", "external") == 0
    out = capsys.readouterr().out
    assert "replaces: nothing\nsource class: external\nnothing was saved. To save" in out
    assert out.endswith("--namespace team --apply --source-class external\n")
    # Over a saved revision that cites four entries, with one entry of this save.
    _four_cited(server, folder)
    before = [dict(row) for row in server.store.rows]
    capsys.readouterr()
    assert _save(folder, "--source-class", "external", "--evidence", RUN) == 0
    out = capsys.readouterr().out
    assert (
        "Revision 1 cites 4 entries; this save cites 1.\n"
        "source class: external\n"
        f"evidence: 1 entries\n  {RUN}\n"
    ) in out
    assert out.endswith(f"--apply --expected-revision 1 --source-class external --evidence {RUN}\n")
    assert _save(folder, "--source-class", "external", "--json") == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["source_class"] == "external" and plan["replaces"]["revision"] == 1
    # Reads only: no request carries the class and no row is written.
    assert server.ops() == ["skill.check", "skill.list", "skill.get"] * 2
    assert not [sent for _, sent in server.calls if "source_class" in sent]
    assert server.store.rows == before
    # Without the flag neither the text nor the object names a class.
    assert _save(folder) == 0
    out = capsys.readouterr().out
    assert "source class" not in out and out.endswith("--apply --expected-revision 1\n")
    assert _save(folder, "--json") == 0
    assert "source_class" not in json.loads(capsys.readouterr().out)


def test_save_prints_the_servers_notes_on_standard_error(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails if what the check of a plan or the save itself could not read is not
    printed, is printed on standard output or with `--json`, or changes the text."""
    assert _save(folder) == 0
    plain = capsys.readouterr()
    assert plain.err == ""

    async def partial_check(input: SkillCheckInput) -> Any:
        checked = await handle_skill_check(input)
        return _Answer(checked.model_dump(mode="json") | {"degraded": ["check: partial"]})

    monkeypatch.setitem(HANDLERS, "skill.check", (SkillCheckInput, partial_check))
    assert _save(folder) == 0
    plan = capsys.readouterr()
    assert (plan.out, plan.err) == (plain.out, "degraded: check: partial\n")
    assert _save(folder, "--json") == 0
    printed = capsys.readouterr()
    assert printed.err == ""
    assert json.loads(printed.out)["check"]["degraded"] == ["check: partial"]

    async def partial_save(input: SkillSaveInput) -> Any:
        saved = await handle_skill_save(input)
        return _Answer(saved.model_dump(mode="json") | {"degraded": ["save: partial"]})

    monkeypatch.setitem(HANDLERS, "skill.save", (SkillSaveInput, partial_save))
    assert _save(folder, "--apply") == 0
    saved = capsys.readouterr()
    sha = server.store.rows[0]["content_sha256"]
    assert saved.out == (
        f"{NAMED}\nsaved team/deploy-notes revision 1 as a draft (content_sha256 {sha})\n{NEXT}\n"
    )
    assert saved.err == "degraded: save: partial\n"
    assert _save(folder, "--apply", "--json") == 0
    printed = capsys.readouterr()
    assert printed.err == "" and json.loads(printed.out)["degraded"] == ["save: partial"]


def test_check_prints_the_servers_notes_on_standard_error(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails if `loom skill check` prints its findings without what the answer says the
    server did not apply or could not read, if the notes change the findings, or if
    `--json`, whose object holds both keys, prints them a second time."""
    check = ["skill", "check", str(folder), "--namespace", "team"]
    assert cli.main(check) == 0
    plain = capsys.readouterr()
    noted(monkeypatch, HANDLERS, "skill.check")
    assert cli.main(check) == 0
    printed = capsys.readouterr()
    assert (printed.out, printed.err) == (plain.out, NOTES)
    assert cli.main([*check, "--json"]) == 0
    printed = capsys.readouterr()
    answer = json.loads(printed.out)
    assert printed.err == "" and {name: answer[name] for name in NOTED} == NOTED


def test_delete_prints_the_servers_notes_on_standard_error(
    server: _Server,
    folder: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails if a delete plan is printed without the notes of the read it was made from,
    in text or under `--json`, whose object is the plan and holds neither key; if the
    line that says there is no such skill comes without them or before them; if a delete
    prints its text without the notes of its answer; or if `--apply --json`, whose answer
    holds both keys, prints them a second time."""
    _two_revisions(server, folder)
    capsys.readouterr()
    assert _delete() == 0
    plan = capsys.readouterr()
    assert _delete("--json") == 0
    plan_json = capsys.readouterr()
    assert (plan.err, plan_json.err) == ("", "")
    noted(monkeypatch, HANDLERS, "skill.get")
    noted(monkeypatch, HANDLERS, "skill.delete")
    assert _delete() == 0
    printed = capsys.readouterr()
    assert (printed.out, printed.err) == (plan.out, NOTES)
    assert _delete("--json") == 0
    printed = capsys.readouterr()
    assert (printed.out, printed.err) == (plan_json.out, NOTES)
    for flags in ((), ("--json",)):
        assert _delete("--revision", "7", *flags) == 1
        printed = capsys.readouterr()
        assert printed.out == ""
        assert printed.err == (
            f"{NOTES}loom skill delete: there is no revision 7 of team/deploy-notes\n"
        )
    assert _delete("--apply", "--revision", "2") == 0
    printed = capsys.readouterr()
    assert printed.out.startswith("deleted revision 2 of team/deploy-notes\n")
    assert printed.err == NOTES
    assert _delete("--apply", "--revision", "1", "--json") == 0
    printed = capsys.readouterr()
    answer = json.loads(printed.out)
    assert printed.err == "" and {name: answer[name] for name in NOTED} == NOTED


def test_the_plan_command_carries_the_note_the_source_and_the_session_options(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if the command a save plan prints leaves out a flag the run was given that
    the save sends (the note, the declared source) or the server and org the plan was
    read on: run as printed, it would save less than the plan showed, or save it
    elsewhere. Fails too if a value is not quoted for a shell, or if a plan given none of
    them prints another line than before."""
    given = [
        "--namespace",
        "team",
        "--org",
        "dev",
        "--server",
        "http://example.invalid",
        "--note",
        "why it changed",
        "--source-repo",
        "acme/widgets",
        "--source-path",
        "skills/deploy",
        "--source-commit",
        "abc123",
    ]
    run = ["skill", "save", str(folder), *given]
    assert cli.main(run) == 0
    printed = capsys.readouterr().out.splitlines()[-1]
    assert printed == (
        f"  loom skill save {folder} --namespace team --apply --note 'why it changed' "
        "--source-repo acme/widgets --source-path skills/deploy --source-commit abc123 "
        "--org dev --server http://example.invalid"
    )
    # The words come in another order than the run's, so the parsed arguments are compared.
    parser = cli.build_parser()
    again = vars(parser.parse_args(shlex.split(printed)[1:]))
    assert again == {**vars(parser.parse_args(run)), "apply": True}
    assert _save(folder) == 0
    assert capsys.readouterr().out.splitlines()[-1] == (
        f"  loom skill save {folder} --namespace team --apply"
    )
    assert server.store.rows == []


def test_the_plan_command_keeps_a_line_feed_and_a_tab_of_the_note(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a line feed or a tab of the note is printed as its escape inside the
    quoted word of the plan's command: a shell would send the escape, and the save run
    as printed would store another note than the plan was run with. Fails too if a
    character a terminal acts on is printed as it is."""
    note = "first line\n\tsecond line"
    assert _save(folder, "--note", note) == 0
    out = capsys.readouterr().out
    command = out[out.index("  loom skill save") :]
    again = cli.build_parser().parse_args(shlex.split(command)[1:])
    assert (again.note, again.apply) == (note, True)
    assert _save(folder, "--note", "a\x1bb") == 0
    out = capsys.readouterr().out
    assert "\x1b" not in out and "--note 'a\\x1bb'" in out
    assert server.store.rows == []


def _saved(**fields: Any) -> dict[str, Any]:
    """A written save as `skill.save` answers it."""
    answer = {"written": True, "namespace": "team", "name": "deploy-notes", "revision": 1}
    return {**answer, "content_sha256": "a" * 64, **fields}


# What a save prints next from a server one release behind, which answers no `next`.
WAITS = "The draft is not served until an administrator of team publishes it."


def test_saved_line_names_cause_and_remedy(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if the command prints the fixed waiting line in place of the server's
    sentence, "Nobody can publish" for a namespace whose only fault is a missing second
    grant, or the sentence of one code for the other."""
    # The author is the namespace's only administrator.
    server.store.admins = ["Alice@Example.com"]
    assert _save(folder, "--apply") == 0
    named, saved, reason = capsys.readouterr().out.splitlines()
    assert named == NAMED
    assert saved.startswith("saved team/deploy-notes revision 1 as a draft")
    assert reason == (
        "The draft is not served until it is published. No other administrator of team "
        "holds a grant, so it may have nobody to publish it: grant the admin role to a "
        "second person. An org administrator, or a token that carries the admin role, can "
        "publish it now."
    )
    assert "Nobody can publish" not in reason and WAITS not in reason
    off = cli_skill.render_saved(_saved(no_publisher="sign_in_off"), 0).splitlines()[1]
    assert off == (
        "Nobody can publish this draft: the server runs without sign-in, so no caller is a "
        "person. Turn sign-in on."
    )


@pytest.mark.parametrize("fields", [{}, {"no_publisher": ""}, {"no_publisher": "a_later_code"}])
def test_saved_line_is_unchanged_without_a_code_or_with_an_unknown_one(
    fields: dict[str, str],
) -> None:
    """Fails if a server that answers no field, an empty one or a code this build has
    no words for changes what a save prints, or the unknown code reaches the terminal."""
    lines = cli_skill.render_saved(_saved(**fields), 0).splitlines()
    assert lines[1:] == [WAITS] and "a_later_code" not in lines[0]
    # A save that wrote nothing prints no waiting line, whatever the field holds.
    unchanged = cli_skill.render_saved(_saved(written=False, no_publisher="sign_in_off"), 0)
    assert unchanged.startswith("unchanged: ") and "Nobody" not in unchanged


def test_a_written_save_prints_its_findings(
    server: _Server, folder: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails if a save that wrote prints no line for a finding of its answer, prints it
    after the lines of the save, exits non-zero, changes what `--json` prints, or a fork
    prints a finding twice."""
    call = '`loom_op {op: "memory.update", arguments: {memory_key: "a", pinned: true}}`'
    (folder / "SKILL.md").write_text(SKILL_MD.format(body=call))
    assert _save(folder, "--apply") == 0
    named, finding, saved, waits = capsys.readouterr().out.splitlines()
    assert named == NAMED
    assert finding == (
        "finding    unknown_argument         "
        "SKILL.md line 6: `memory.update` takes no argument `pinned`"
    )
    assert saved.startswith("saved team/deploy-notes revision 1 as a draft")
    assert waits == NEXT

    (folder / "reference.md").write_text("# Reference, second cut\n")
    assert _save(folder, "--apply", "--expected-revision", "1", "--json") == 0
    answer = json.loads(capsys.readouterr().out)
    assert answer["written"]
    assert [f["code"] for f in answer["findings"]] == ["literal_namespace", "unknown_argument"]

    # A save that wrote nothing prints no finding, and a fork prints each once.
    assert "finding" not in cli_skill.render_saved({**answer, "written": False}, 2)
    from loom import cli_skill_fork

    assert cli_skill_fork.render_forked(answer, 1).count("unknown_argument") == 1


def test_the_command_and_the_dashboard_print_the_same_sentences() -> None:
    """Fails if a sentence the command prints for a code is not the one the skill's
    page prints for it, or either surface has words for a code the other lacks."""
    page = (REPO_ROOT / "frontend/src/views/skills/revision.ts").read_text(encoding="utf-8")
    assert sorted(cli_skill._NO_PUBLISHER) == ["no_other_admin", "sign_in_off"]
    for code, sentence in cli_skill._NO_PUBLISHER.items():
        # The page's template names the namespace as `${namespace}`.
        assert f"{code}: " in page, code
        assert sentence.replace("{namespace}", "${namespace}") in page, code
