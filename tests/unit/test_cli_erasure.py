"""`loom erasure speaker preview` (the Python SDK's command): what it sends, the lines it
prints in their order, the file `--save` writes and `--from-preview` reads back, and a
refusal's exit."""

from __future__ import annotations

import json
import os
import shlex
import stat
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_erasure

from server.cli.login import SDK_COMMANDS
from tests.unit.test_cli_curator import _wired

HASH = "5cf46cd89515601e0d2a3cc601e9b853074d1908a938141a9ba650a02614079a"


def _doc(uri: str, **kw: Any) -> dict[str, Any]:
    return {
        "source_uri": uri,
        "title": "Weekly planning",
        "item_time": "2026-10-02T15:00:00",
        "item_type": "meeting_transcript",
        "source_name": "Weekly",
        "revision": 1,
        "matched_names": ["Ana Ruiz"],
        "selected_names": ["Ana Ruiz"],
        "match_basis": "email",
        "turns": 3,
        "turn_sha256s": ["a" * 64],
        "participant_only": False,
        "on_hold": False,
        "hold_ids": [],
        "deleted": False,
        "deleted_at": None,
        **kw,
    }


def _block(**kw: Any) -> dict[str, Any]:
    return {
        "namespace": "eng",
        "documents": [],
        "documents_more": 0,
        "unchecked": [],
        "resolved": [],
        "name_suggestions": [],
        "titles_naming": [],
        "held": [],
        "decisions_quoting": [],
        "decisions_naming": [],
        "decisions_outside_scope": 0,
        "mentions": 0,
        "changes": [],
        **kw,
    }


def _answer(*blocks: dict[str, Any], **kw: Any) -> dict[str, Any]:
    return {
        "namespaces": list(blocks),
        "preview_sha256": HASH,
        "leads_with_unchecked": False,
        "as_of": "2026-12-01T00:00:00",
        "truncated": False,
        "unchecked_namespaces": [],
        **kw,
    }


DOCS = [
    _doc("zoom://1/rest"),
    _doc("zoom://1/held", on_hold=True, hold_ids=["H-7"], item_time="2026-11-04T00:00:00"),
    _doc("zoom://1/gone", deleted=True, deleted_at="2026-12-03T10:00:00"),
    _doc(
        "zoom://1/name",
        match_basis="name_only",
        matched_names=["Ana R."],
        selected_names=["Ana R."],
    ),
    _doc(
        "zoom://1/name-held",
        match_basis="name_only",
        matched_names=["Ana R."],
        selected_names=[],
        on_hold=True,
        hold_ids=["H-7"],
        item_time="2026-09-25T00:00:00",
    ),
]
FULL = _block(
    documents=DOCS,
    unchecked=[
        {
            "source_name": "Weekly",
            "documents": 412,
            "reason": "no_participant_emails",
            "hint": "Weekly (Zoom): 412 transcripts have no attendee emails",
        }
    ],
    resolved=[{"email": "ana@acme.com", "workspace": "acme", "member_ids": ["U0123\x1b[2J"]}],
    name_suggestions=[
        {"label": "Ana R.", "sources": [{"name": "Weekly", "items": 37}], "sample_turn": "hi"}
    ],
    titles_naming=[
        {
            "source_uri": "zoom://1/rest",
            "title": "Interview: Ana Ruiz\x1b[2J",
            "matched_text": "Ana Ruiz",
            "can_retitle": True,
            "decisions_citing": 2,
        },
        {
            "source_uri": "slack://T1/C1",
            "title": "ana-ruiz-onboarding",
            "matched_text": "ana-ruiz",
            "can_retitle": False,
            "decisions_citing": 0,
        },
    ],
    held=[
        {"source_uri": "zoom://1/held", "hold_ids": ["H-7"]},
        {"source_uri": "zoom://1/name-held", "hold_ids": ["H-7"]},
    ],
    decisions_quoting=[
        {
            "memory_id": f"m{i}",
            "namespace": "eng",
            "memory_key": f"k{i}",
            "outcome": "",
            "frozen": i < 2,
            "frozen_by": "pinned" if i < 2 else "",
            "source_uri": "",
        }
        for i in range(9)
    ],
    decisions_naming=[{"memory_id": f"n{i}", "namespace": "eng", "outcome": ""} for i in range(3)],
    decisions_outside_scope=2,
    mentions=27,
    documents_more=12,
    changes=["1 thread has new replies, none by this person"],
)


class _Wire:
    def __init__(self, *replies: tuple[int, Any]) -> None:
        self.replies = list(replies)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append((request.url.path.removeprefix("/v1/"), json.loads(request.content)))
        status, body = self.replies.pop(0)
        return httpx.Response(status, json=body)


@pytest.fixture
def wired(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    def wire(*replies: tuple[int, Any]) -> _Wire:
        return _wired(monkeypatch, tmp_path, _Wire(*replies))

    return wire


def _run(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["erasure", "speaker", "preview", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_erasure_is_listed_among_the_sdk_commands() -> None:
    assert "erasure" in SDK_COMMANDS
    assert ("erasure", cli_erasure) in cli.FAMILIES


def test_the_preview_sends_the_namespaces_and_identifiers(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired((200, _answer(_block())))
    code, _, err = _run(
        capsys,
        "--namespace",
        "eng",
        "--email",
        "ana@acme.com",
        "--speaker-name",
        "Ana R.",
        "--org",
        "acme",
    )
    assert (code, err) == (0, "")
    [(op, body)] = wire.calls
    assert op == "erasure.speaker_preview"
    assert body["namespaces"] == ["eng"]
    assert body["identifiers"] == {
        "emails": ["ana@acme.com"],
        "slack_user_ids": [],
        "speaker_names": ["Ana R."],
    }
    assert body["org"] == "acme"


def test_the_lines_put_what_could_not_be_checked_first_and_documents_after_the_summary(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired((200, _answer(FULL, unchecked_namespaces=["sales", "support"])))
    code, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    lines = out.splitlines()
    assert code == 0
    assert lines[0].startswith(
        "Not checked: 2 namespaces (sales, support). Preview them with --namespace"
    )
    assert lines[1] == "Not checked: Weekly (Zoom): 412 transcripts have no attendee emails"
    assert lines[2] == "Resolved: ana@acme.com -> U0123\\x1b[2J (acme)"
    assert lines[3] == 'Names this person may appear under: "Ana R." (37 documents of Weekly)'
    summary = lines[4]
    assert summary.startswith("eng: 5 documents (3 by email, 2 by name only), ")
    assert "9 decisions quote the person (2 kept by a person)" in summary
    assert "3 decisions name the person without quoting them" in summary
    assert "27 mentions by other speakers stay (never erased)" in summary
    assert "2 on legal hold (H-7)" in summary
    assert lines[5] == "eng: 1 deleted transcript still restorable (erasing removes them for good)"
    assert lines[6].startswith(
        "eng: 12 more documents match than Loom lists (1,000 per namespace)."
    )
    assert lines[7] == (
        "2 decisions that quote or name this person are in namespaces you don't administer: "
        "only an org admin's erasure can change them."
    )
    assert "--skip-document NS/ADDRESS" in lines[8]
    # A document line ends with its NS/ADDRESS; a title line starts with it.
    docs = [line for line in lines if line.rsplit("  ", 1)[-1].startswith("eng/zoom://")]
    assert [d.rsplit("  ", 1)[1] for d in docs] == [
        "eng/zoom://1/name",
        "eng/zoom://1/name-held",
        "eng/zoom://1/gone",
        "eng/zoom://1/held",
        "eng/zoom://1/rest",
    ]
    assert docs[1].split("  ")[1:4] == ["name only", "on legal hold H-7", "skipped"]
    assert docs[2].split("  ")[1:3] == ["email", "deleted 2026-12-03, still restorable"]


def test_title_lines_say_what_an_erasure_would_do_and_escape_the_title(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired((200, _answer(FULL)))
    _, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    assert "\x1b" not in out
    titles = [
        line for line in out.splitlines() if "Ana Ruiz\\x1b[2J" in line or "onboarding" in line
    ]
    assert titles == [
        '  eng/zoom://1/rest  "Interview: Ana Ruiz\\x1b[2J"  would be retitled · 2 other decisions cite it',
        '  eng/slack://T1/C1  "ana-ruiz-onboarding"  kept: Slack owns the channel name',
    ]
    assert "Changes since the earlier preview: 1 thread has new replies, none by this person" in out


def test_one_more_document_reads_in_the_singular(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired(
        (200, _answer(_block(documents=DOCS, documents_more=1))),
        (200, _answer(_block(documents=DOCS, documents_more=4005))),
    )
    _, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    assert "eng: 1 more document matches than Loom lists (1,000 per namespace)." in out
    _, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    assert "eng: 4,005 more documents match than Loom lists (1,000 per namespace)." in out


def test_limit_cuts_the_document_lines(wired: Any, capsys: pytest.CaptureFixture[str]) -> None:
    wired((200, _answer(_block(documents=DOCS))))
    _, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com", "--limit", "2")
    lines = out.splitlines()
    at = lines.index("  3 more documents; see --json")
    assert all("eng/zoom://" in line for line in lines[at - 2 : at])


def test_no_match_says_what_could_not_be_checked(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    unchecked = FULL["unchecked"]
    wired((200, _answer(_block(unchecked=unchecked), leads_with_unchecked=True)))
    _, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    assert out.splitlines() == [
        "Not checked: Weekly (Zoom): 412 transcripts have no attendee emails",
        "No match by these identifiers in the documents Loom could check. 412 documents could "
        "not be checked (above).",
    ]


def test_save_writes_a_private_file_and_prints_the_whole_hash(
    wired: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    saved = tmp_path / "ana.json"
    wired((200, _answer(FULL, unchecked_namespaces=["sales"])))
    code, out, _ = _run(
        capsys,
        "--namespace",
        "eng",
        "--namespace",
        "sales",
        "--email",
        "ana@acme.com",
        "--save",
        str(saved),
    )
    assert code == 0
    assert stat.S_IMODE(os.stat(saved).st_mode) == 0o600
    data = json.loads(saved.read_text())
    assert (data["v"], data["server"]) == (1, "http://example.invalid")
    assert data["request"]["namespaces"] == ["eng"]
    # Only the document left out: one the selection does not name erases every name.
    assert data["request"]["selection"] == {"eng": {"zoom://1/name-held": []}}
    assert data["answer"]["preview_sha256"] == HASH
    lines = out.splitlines()
    assert f"(sha256 {HASH})" in lines[-2]
    assert lines[-1] == (
        f"Add a suggested name with: loom erasure speaker preview --from-preview {saved} "
        f"--speaker-name 'Ana R.' --save {saved}"
    )


def test_saving_over_a_readable_file_makes_it_private(
    wired: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    saved = tmp_path / "ana.json"
    saved.write_text("{}")
    saved.chmod(0o644)
    wired((200, _answer(FULL)))
    _run(capsys, "--namespace", "eng", "--email", "ana@acme.com", "--save", str(saved))
    assert stat.S_IMODE(os.stat(saved).st_mode) == 0o600
    assert json.loads(saved.read_text())["v"] == 1


def test_from_preview_merges_the_saved_request_and_skip_document_deselects(
    wired: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    saved = tmp_path / "ana.json"
    wire = wired((200, _answer(FULL)), (200, _answer(FULL)))
    _run(capsys, "--namespace", "eng", "--email", "ana@acme.com", "--save", str(saved))
    printed_token = "eng/zoom://1/rest"
    code, _, err = _run(
        capsys,
        "--from-preview",
        str(saved),
        "--speaker-name",
        "Ana R.",
        "--skip-document",
        printed_token,
    )
    assert (code, err) == (0, "")
    body = wire.calls[1][1]
    assert body["namespaces"] == ["eng"]
    assert body["identifiers"]["emails"] == ["ana@acme.com"]
    assert body["identifiers"]["speaker_names"] == ["Ana R."]
    # A document the earlier answer selected whole is not named, so the name added now
    # is selected wherever it matches; the skipped ones stay out.
    assert body["selection"] == {"eng": {"zoom://1/rest": [], "zoom://1/name-held": []}}
    assert body["earlier"]["eng"]["zoom://1/rest"] == ["a" * 64]
    assert body["earlier_revisions"]["eng"]["zoom://1/rest"] == 1


def test_a_refusal_exits_1_with_the_servers_words(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    refusal = {
        "detail": {
            "code": "AUTH_INSUFFICIENT",
            "message": "Previewing an erasure needs admin on eng.",
        }
    }
    wired((403, refusal))
    code, out, err = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com")
    assert (code, out) == (1, "")
    assert (
        err.strip() == "loom erasure: AUTH_INSUFFICIENT: Previewing an erasure needs admin on eng."
    )


def test_json_prints_the_answer_and_no_lines(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired((200, _answer(FULL)))
    code, out, _ = _run(capsys, "--namespace", "eng", "--email", "ana@acme.com", "--json")
    assert code == 0
    assert json.loads(out)["preview_sha256"] == HASH


def test_a_preview_names_the_person_and_where_to_look(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(capsys, "--email", "ana@acme.com")[0] == 2
    assert _run(capsys, "--namespace", "eng")[0] == 2
    assert _run(capsys, "--namespace", "eng", "--email", "a@b.c", "--skip-document", "nope")[0] == 2


# ============================================================
# loom erasure speaker erase, status and list
# ============================================================


def _saved(tmp_path: Path, answer: dict[str, Any]) -> Path:
    path = tmp_path / "ana.json"
    request = {"namespaces": ["eng"], "identifiers": {"emails": ["ana@acme.com"]}}
    path.write_text(
        json.dumps({"v": 1, "server": "", "org": "acme", "request": request, "answer": answer})
    )
    return path


class _Spy:
    def __init__(self, answer: dict[str, Any] | Exception) -> None:
        self.answer = answer
        self.calls: list[dict[str, Any]] = []

    async def __call__(self, client: Any, preview: Any, **kw: Any) -> dict[str, Any]:
        self.calls.append({"preview": preview, **kw})
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture
def erase_spy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    from loom.erasure import ErasureClient

    _wired(monkeypatch, tmp_path, _Wire())

    def install(answer: dict[str, Any] | Exception) -> _Spy:
        spy = _Spy(answer)

        async def method(self: Any, preview: Any, **kw: Any) -> dict[str, Any]:
            return await spy(self, preview, **kw)

        monkeypatch.setattr(ErasureClient, "request_speaker_from_preview", method)
        return spy

    return install


def _erase(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["erasure", "speaker", "erase", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_erase_sends_the_saved_preview_with_the_flags(
    erase_spy: Any,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = _saved(tmp_path, _answer(FULL))
    spy = erase_spy({"erasure_id": "3f1c", "status": "in_progress"})
    asked: list[str | None] = []
    monkeypatch.setattr(
        "loom.credentials.whoami",
        lambda profile=None, server=None: asked.append(server) or {"subject": "dana@acme.com"},
    )
    code, out, err = _erase(
        capsys,
        "--server",
        "https://loom.example",
        "--preview-file",
        str(path),
        "--keep-title",
        "eng/zoom://1/rest",
        "--delete-naming-decisions",
        "--no-retitle-later",
        "--reference",
        "PRIV-4411",
        "--confirm",
        "erase",
    )
    assert (code, err) == (0, "")
    [call] = spy.calls
    assert call["keep_titles"] == ["eng/zoom://1/rest"]
    assert call["include_naming_decisions"] is True
    assert call["retitle_later"] is False
    assert call["requester"] == "dana@acme.com"
    # The requester is who the server the erasure goes to verifies the caller as.
    assert asked == ["https://loom.example"]
    assert call["reference"] == "PRIV-4411"
    assert out.splitlines()[-1] == (
        f"Erasure 3f1c (PRIV-4411) started. Deleted {path}. Follow it with: "
        "loom erasure status 3f1c --server https://loom.example"
    )
    assert not path.exists()


def test_erase_sends_the_removal_request_it_answers(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = _saved(tmp_path, _answer(FULL))
    spy = erase_spy({"erasure_id": "3f1c", "status": "in_progress"})
    argv = ("--preview-file", str(path), "--requester", "r", "--report", "rep-9")
    code, out, err = _erase(capsys, *argv, "--confirm", "erase", "--keep-preview")
    assert (code, err) == (0, "")
    [call] = spy.calls
    assert call["report_id"] == "rep-9"
    assert out.splitlines()[-1] == (
        "Erasure 3f1c for removal request rep-9 started. Follow it with: loom erasure status 3f1c"
    )
    # Without --report, none is named: the body the call posts holds no report_id.
    from loom.erasure import speaker_request_from_preview

    unnamed = erase_spy({"erasure_id": "3f1d"})
    code, _, _ = _erase(
        capsys, "--preview-file", str(path), "--requester", "r", "--confirm", "erase"
    )
    assert code == 0
    [call] = unnamed.calls
    preview = call.pop("preview")
    assert "report_id" not in speaker_request_from_preview(preview, **call)


class _RecordingTransport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def post(self, op_path: str, payload: dict[str, Any], *a: Any, **k: Any) -> Any:
        self.calls.append((op_path, dict(payload)))
        return {}

    async def close(self) -> None:
        pass


async def test_request_sends_the_preview_hash_only_when_given() -> None:
    """Fails when `ErasureClient.request` drops `preview_sha256`, which a speaker request
    needs, or sends the key empty."""
    from loom import Agent

    agent = Agent(org="o", namespace="n", agent="a", api_key="x")
    transport = _RecordingTransport()
    agent.transport = transport  # type: ignore[assignment]
    digest = "ab" * 32
    await agent.erasure.request(
        scope_type="speaker", scope_value="{}", requester="r", preview_sha256=digest
    )
    await agent.erasure.request(scope_type="user_id", scope_value="ana", requester="r")
    (path, speaker), (_, plain) = transport.calls
    assert path == "/v1/erasure.request"
    assert speaker["preview_sha256"] == digest
    assert "preview_sha256" not in plain


def test_erase_names_the_session_of_its_run_and_prints_the_notes(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Fails when the status command it prints acts on the default session's org, or when
    what the server did not apply goes unsaid."""
    path = _saved(tmp_path, _answer(FULL))
    erase_spy({"erasure_id": "3f1c", "ignored_args": ["report_id"]})
    argv = ("--preview-file", str(path), "--requester", "r", "--keep-preview")
    code, out, err = _erase(capsys, *argv, "--org", "acme", "--confirm", "erase")
    assert code == 0
    assert out.splitlines()[-1].endswith("Follow it with: loom erasure status 3f1c --org acme")
    assert "report_id" in err


def test_erase_refuses_a_keep_title_the_preview_does_not_list(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = _saved(tmp_path, _answer(FULL))
    spy = erase_spy({"erasure_id": "x"})
    code, _, err = _erase(
        capsys,
        "--preview-file",
        str(path),
        "--keep-title",
        "eng/zoom://nope",
        "--requester",
        "dana@acme.com",
        "--confirm",
        "erase",
    )
    assert code == 2
    assert "keep_titles names no title of this preview: eng/zoom://nope" in err
    assert spy.calls == []


def test_erase_warns_of_unchecked_namespaces_and_name_only_documents_first(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    many = [
        _doc(
            f"zoom://n/{i:02}",
            match_basis="name_only",
            matched_names=["Ana R."],
            selected_names=["Ana R."],
        )
        for i in range(60)
    ]
    spaced = tmp_path / "saved previews"
    spaced.mkdir()
    path = _saved(spaced, _answer(_block(documents=many), unchecked_namespaces=["a", "b"]))
    erase_spy({"erasure_id": "x"})
    code, out, _ = _erase(
        capsys,
        "--preview-file",
        str(path),
        "--requester",
        "r",
        "--confirm",
        "erase",
        "--keep-preview",
        "--org",
        "acme",
    )
    lines = out.splitlines()
    assert code == 0
    assert (
        lines[0]
        == "2 namespaces were not checked and are not erased: preview them with --namespace"
    )
    assert lines[1].startswith("These match by name only and can be other people")
    assert sum(1 for line in lines if "eng/zoom://n/" in line) == 50
    see = ["loom", "erasure", "speaker", "preview", "--from-preview", str(path), "--json"]
    assert lines[52] == f"10 more name-only documents; see {shlex.join([*see, '--org', 'acme'])}"
    assert path.exists()


def test_erase_needs_the_confirm_word(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = _saved(tmp_path, _answer(FULL))
    spy = erase_spy({"erasure_id": "x"})
    code, _, err = _erase(capsys, "--preview-file", str(path), "--requester", "r")
    assert code == 2
    assert "erase needs --confirm erase" in err
    code, _, _ = _erase(capsys, "--preview-file", str(path), "--requester", "r", "--confirm", "yes")
    assert code == 2
    assert spy.calls == []
    assert path.exists()


def test_a_stale_preview_keeps_the_file_and_says_to_preview_again(
    erase_spy: Any, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    from loom.errors import LoomError

    spaced = tmp_path / "saved previews"
    spaced.mkdir()
    path = _saved(spaced, _answer(FULL))
    stale = LoomError("stale")
    stale.code = "PRECONDITION_FAILED"
    stale.detail = {"code": "PRECONDITION_FAILED", "reason": "preview_stale", "message": "x"}
    erase_spy(stale)
    code, _, err = _erase(
        capsys,
        "--preview-file",
        str(path),
        "--requester",
        "r",
        "--confirm",
        "erase",
        "--org",
        "acme",
    )
    again = ["loom", "erasure", "speaker", "preview", "--from-preview", str(path)]
    assert code == 1
    assert err.strip() == (
        "This person's words in a selected document changed since the preview. Preview again: "
        + shlex.join([*again, "--save", str(path), "--org", "acme"])
    )
    assert path.exists()


STATUS = {
    "found": True,
    "erasure_id": "3f1c2b7e",
    "scope_type": "speaker",
    "scope_value": json.dumps(
        {
            "namespaces": ["eng"],
            "identifiers": {"emails": 2, "slack_user_ids": 0, "speaker_names": 1},
        }
    ),
    "requester": "human:dana@acme.com",
    "status": "completed",
    "requested_at": "2026-12-03T10:12:00",
    "completed_at": "2026-12-03T10:24:00",
    "failure_reason": "",
    "residue": {},
    "reference": "PRIV-4411",
    "documents_rewritten": 22,
    "turns_removed": 312,
    "titles_rewritten": 3,
    "titles_kept": 1,
    "decisions_purged": 9,
    "decisions_outside_scope": 2,
    "found_after_preview": 1,
    "name_only_not_erased": 2,
    "deleted_documents_purged": 2,
    "waiting_on_holds": [{"hold_id": "H-7", "namespace": "eng", "documents": 1, "turns": 14}],
}


def test_status_prints_the_speaker_counts_and_names_the_requester_through_actor_text(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from loom import cli_text

    seen: list[str] = []
    real = cli_text.actor_text

    def spy(actor: str) -> str:
        seen.append(actor)
        return real(actor)

    monkeypatch.setattr(cli_text, "actor_text", spy)
    wired((200, STATUS))
    code = cli.main(["erasure", "status", "3f1c2b7e"])
    out = capsys.readouterr().out
    assert code == 0
    assert seen == ["human:dana@acme.com"]
    assert "human:" not in out
    assert out.splitlines() == [
        "Erasure 3f1c2b7e speaker · a person (2 emails, 1 name) · PRIV-4411",
        "Status: completed 2026-12-03 10:24 UTC (requested 2026-12-03 10:12 UTC by dana@acme.com)",
        "Documents rewritten 22 · turns removed 312 · titles rewritten 3 · titles kept 1 · "
        "decisions deleted 9",
        "Found after the preview: 1 · not erased (name only, preview again to include): 2",
        "Deleted documents purged for good: 2",
        "Decisions in namespaces this erasure could not reach: 2 (an org admin's erasure "
        "deletes them)",
        "Left behind: nothing outside legal holds · 1 document waits on H-7 (14 turns)",
    ]


def test_status_of_a_hashed_requester_reads_the_person(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired(
        (
            200,
            {
                **STATUS,
                "requester": "person:abc",
                "deleted_documents_purged": 0,
                "waiting_on_holds": [],
            },
        )
    )
    cli.main(["erasure", "status", "3f1c2b7e"])
    out = capsys.readouterr().out
    assert "by the person (hashed)" in out
    assert "Deleted documents purged" not in out
    assert out.splitlines()[-1] == "Left behind: nothing"


def test_list_by_email_refuses_an_answer_that_did_not_filter_by_it(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    """A replica a release behind names `person_email` in `ignored_args` and answers every
    erasure the caller may see: none of them is printed as the person's."""
    row = {"erasure_id": "3f1c2b7e", "scope_type": "user_id", "scope_value": "ben@acme.com"}
    wired((200, {"rows": [row], "ignored_args": ["person_email"]}))
    code = cli.main(["erasure", "list", "--email", "ana@acme.com"])
    captured = capsys.readouterr()
    assert code == 1
    assert captured.out == ""
    assert captured.err == (
        "loom erasure: Not every Loom replica can find erasures by email yet; retry in a minute.\n"
    )


def test_list_prints_two_lines_a_row_and_sends_the_email(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    row = {
        "erasure_id": "3f1c2b7e-0d4e-4c55-9a7b-2f1e8c0d9a11",
        "scope_type": "speaker",
        "scope_value": STATUS["scope_value"],
        "requester": "human:dana@acme.com",
        "status": "completed",
        "requested_at": "2026-12-03T10:12:00",
        "reference": "PRIV-4411",
        "documents_rewritten": 22,
        "turns_removed": 312,
        "decisions_purged": 9,
    }
    wire = wired((200, {"rows": [row], "next_cursor": None, "truncated": False}))
    code = cli.main(["erasure", "list", "--email", "ana@acme.com"])
    out = capsys.readouterr().out
    assert code == 0
    [(op, body)] = wire.calls
    assert (op, body["person_email"]) == ("erasure.list", "ana@acme.com")
    first, second = out.splitlines()
    assert first.split("  ") == [row["erasure_id"], "completed", "2026-12-03 10:12 UTC", "speaker"]
    assert second == (
        "    a person (2 emails, 1 name) · PRIV-4411 · 22 documents, 312 turns, 9 decisions · "
        "by dana@acme.com"
    )


# ============================================================
# loom erasure suppressions list and remove
# ============================================================

ENTRY = {
    "entry_id": "sx_41a2c9e0b7d1",
    "identifiers": {"emails": 2, "slack_user_ids": 0, "speaker_names": 1},
    "erasure_id": "3f1c2b7e-0d4e-4c55-9a7b-2f1e8c0d9a11",
    "reference": "PRIV-4411",
    "created_at": "2026-12-03T10:12:00Z",
    "requester": "human:dana@acme.com",
    "turns_dropped": 14,
    "documents_dropped": 3,
    "last_dropped_at": "2026-12-09T08:00:00Z",
    "retitle_later": True,
}
RETURNS = (
    "Documents already rewritten stay as they are. Later syncs of meetings and threads "
    "that Zoom, Google Drive or Slack still has, and new uploads, will include this "
    "person's turns again."
)


def _suppressions(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli.main(["erasure", "suppressions", *argv])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_suppressions_list_prints_two_lines_an_entry_and_sends_the_email(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    quiet = {**ENTRY, "entry_id": "sx_0b7d141a2c9e", "requester": "", "reference": ""}
    quiet |= {"turns_dropped": 1, "documents_dropped": 1, "last_dropped_at": None}
    wire = wired((200, {"entries": [ENTRY, quiet], "next_cursor": None}))
    code, out, _ = _suppressions(
        capsys, "list", "--namespace", "eng", "--email", "ana@acme.com", "--limit", "20"
    )
    assert code == 0
    [(op, body)] = wire.calls
    assert op == "erasure.suppressions_list"
    assert (body["namespace"], body["person_email"], body["limit"]) == ("eng", "ana@acme.com", 20)
    assert out.splitlines() == [
        "sx_41a2c9e0b7d1  2026-12-03  14 turns kept out of 3 documents, last 2026-12-09",
        "    a person (2 emails, 1 name) · PRIV-4411 · erasure "
        "3f1c2b7e-0d4e-4c55-9a7b-2f1e8c0d9a11 · requested by dana@acme.com",
        "sx_0b7d141a2c9e  2026-12-03  1 turn kept out of 1 document",
        "    a person (2 emails, 1 name) · erasure 3f1c2b7e-0d4e-4c55-9a7b-2f1e8c0d9a11",
    ]


def test_suppressions_list_says_when_nothing_is_kept_out(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wired(
        (200, {"entries": [], "next_cursor": None}),
        (200, {"entries": [], "next_cursor": None}),
        (200, {"entries": [], "next_cursor": None}),
    )
    assert _suppressions(capsys, "list", "--namespace", "eng")[1] == (
        "No words are kept out in eng.\n"
    )
    assert _suppressions(capsys, "list", "--namespace", "eng", "--email", "ana@acme.com")[1] == (
        "No entry in eng matches this email.\n"
    )
    # A page after the last: its entries were removed since the cursor was printed.
    assert _suppressions(capsys, "list", "--namespace", "eng", "--cursor", "c1")[1] == (
        "No more entries.\n"
    )


def test_suppressions_list_prints_the_command_for_the_next_page(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired(
        # A cursor that starts with '-' is printed joined to its flag.
        (200, {"entries": [ENTRY], "next_cursor": "-c 1"}),
        (200, {"entries": [ENTRY], "next_cursor": None}),
    )
    argv = ("list", "--namespace", "eng", "--email", "ana@acme.com", "--limit", "1")
    out = _suppressions(capsys, *argv, "--org", "acme")[1]
    assert out.splitlines()[-1] == (
        "More: loom erasure suppressions list --namespace eng --email ana@acme.com --limit 1"
        " --org acme '--cursor=-c 1'"
    )
    out = _suppressions(capsys, *argv, "--cursor=-c 1")[1]
    assert not out.splitlines()[-1].startswith("More:")
    assert [body.get("cursor") for _, body in wire.calls] == [None, "-c 1"]


def test_suppressions_list_refuses_a_limit_out_of_range(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    wire = wired()
    code, _, err = _suppressions(capsys, "list", "--namespace", "eng", "--limit", "500")
    assert (code, err, wire.calls) == (2, "loom erasure: --limit takes 1 to 200\n", [])


def test_suppressions_remove_needs_confirm_off_a_terminal(
    wired: Any, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import io

    monkeypatch.setattr("sys.stdin", io.StringIO(""))
    wire = wired()
    code, _, err = _suppressions(capsys, "remove", ENTRY["entry_id"], "--namespace", "eng")
    assert (code, err, wire.calls) == (2, "loom erasure: remove needs --confirm ID\n", [])


def test_suppressions_remove_sends_the_confirm_and_prints_what_returns(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    entry_id = str(ENTRY["entry_id"])
    wire = wired(
        (200, {"removed": True, "returns": RETURNS}),
        (200, {"removed": False, "returns": RETURNS}),
    )
    argv = ("remove", entry_id, "--namespace", "eng", "--confirm", entry_id)
    assert _suppressions(capsys, *argv)[:2] == (0, RETURNS + "\n")
    op, body = wire.calls[0]
    assert op == "erasure.suppressions_remove"
    assert (body["namespace"], body["entry_id"], body["confirm"]) == ("eng", entry_id, entry_id)
    assert _suppressions(capsys, *argv)[:2] == (0, f"Entry {entry_id} was already removed.\n")


def test_suppressions_remove_of_an_unknown_entry_exits_1(
    wired: Any, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = {"detail": {"code": "RESOURCE_NOT_FOUND", "message": "entry not found"}}
    wired((404, missing))
    code, out, err = _suppressions(
        capsys, "remove", "sx_000000000000", "--namespace", "eng", "--confirm", "sx_000000000000"
    )
    assert (code, out, err) == (1, "", "loom erasure: no entry sx_000000000000 in eng\n")
