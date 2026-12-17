"""`loom corrections` (the Python SDK's command): `list` prints a namespace's corrections,
`show` prints one with its inputs, its change plan and review calls, and `cancel` ends
an open one or rejects a plan.

These tests fail when a cancel is sent without `--apply` or sends anything but the id,
the namespace and the reason, when the listing loses the `interrupted` mark, the applied
count or the next cursor, when `show` prints an unreadable input's reference or drops a
revision or a review call, when a plan's diff, a citation's verdict or the plan hash is
missing, when a withheld document is named or a passage is printed outside `--json`, and
when a refusal exits 0 or hides the server's message.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from loom import cli, cli_corrections, cli_proposals

from server.cli.login import SDK_COMMANDS
from server.knowledge.api.models_corrections import (
    Correction,
    CorrectionInput,
    CorrectionLimits,
    CorrectionListItem,
    KnowledgeCorrectionsApplyInput,
    KnowledgeCorrectionsApplyOutput,
    KnowledgeCorrectionsCancelInput,
    KnowledgeCorrectionsCancelOutput,
    KnowledgeCorrectionsGetInput,
    KnowledgeCorrectionsGetOutput,
    KnowledgeCorrectionsListInput,
    KnowledgeCorrectionsListOutput,
)
from tests.unit.cli_notes import NOTED, NOTES
from tests.unit.clock_fake import ManualClock
from tests.unit.test_cli_curator import _wired

NOW = datetime(2027, 1, 15, 12, tzinfo=UTC).timestamp()
CID = "cor-0123456789abcdef0123-01"
HINT = "dry run: nothing was sent; re-run with --apply to send it"
AT = "2027-01-15 09:00:00.000"
SESSION = {"agent": "loom-cli", "user_id": "-", "session_id": "-", "run_id": "-"}


def _item(correction_id: str, **more: Any) -> dict[str, Any]:
    fields = {
        "version": 1,
        "state": "open",
        "opened_by": "human:ann",
        "attempt": 1,
        "opened_at": AT,
        "updated_at": AT,
        **more,
    }
    return CorrectionListItem(correction_id=correction_id, **fields).model_dump(mode="json")


def _correction(**more: Any) -> dict[str, Any]:
    fields = {
        "correction_id": CID,
        "version": 1,
        "namespace": "team",
        "agent": "cli",
        "user_id": "-",
        "session_id": "-",
        "opened_by": "human:ann",
        "attempt": 2,
        "state": "open",
        "limits": CorrectionLimits(max_stages=5, max_refs=12, max_usd=1.5, max_idle_s=600),
        "inputs": [
            CorrectionInput(ref="report:r1", kind="report", revision=3),
            CorrectionInput(ref="", kind="memory"),
        ],
        "actions": ["cancel"],
        "opened_at": AT,
        "updated_at": AT,
        **more,
    }
    return Correction(**fields).model_dump(mode="json")


class _Server:
    """A deployment's three correction operations. Each body is kept and read through
    the operation's input model, and each answer is its output model's."""

    def __init__(
        self,
        items: list[dict[str, Any]] | None = None,
        correction: dict[str, Any] | None = None,
        next_cursor: str = "",
        refusal: tuple[int, dict[str, Any]] | None = None,
        accepted: dict[str, Any] | None = None,
    ) -> None:
        # What an accept changes of the correction it answers.
        self.accepted = accepted or {}
        self.items = items or []
        self.correction = correction
        self.next_cursor = next_cursor
        self.refusal = refusal
        # The keys every answer carries beside its fields.
        self.noted: dict[str, Any] = {}
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        op = request.url.path.removeprefix("/v1/")
        body = json.loads(request.content)
        # The session's own identity rides every call; the rest is what the command sent.
        session = {name: body.pop(name) for name in SESSION}
        assert session == SESSION, session
        self.calls.append((op, body))
        if self.refusal:
            return httpx.Response(self.refusal[0], json={"detail": self.refusal[1]})
        answer: Any
        if op == "knowledge.corrections.list":
            KnowledgeCorrectionsListInput.model_validate(body)
            answer = KnowledgeCorrectionsListOutput(
                items=[CorrectionListItem(**i) for i in self.items], next_cursor=self.next_cursor
            )
        elif op == "knowledge.corrections.get":
            KnowledgeCorrectionsGetInput.model_validate(body)
            answer = KnowledgeCorrectionsGetOutput(
                found=self.correction is not None,
                correction=Correction(**self.correction) if self.correction else None,
            )
        elif op == "knowledge.corrections.apply":
            asked_plan = KnowledgeCorrectionsApplyInput.model_validate(body)
            assert asked_plan.approved_sha256 == (self.correction or {})["plan_sha256"]
            held = {**(self.correction or _correction()), **self.accepted}
            answer = KnowledgeCorrectionsApplyOutput(
                correction=Correction(**held),
                outcomes=held["outcomes"],
                reports=held.get("reports", []),
            )
        else:
            assert op == "knowledge.corrections.cancel", op
            asked = KnowledgeCorrectionsCancelInput.model_validate(body)
            held = self.correction or _correction()
            # A closed correction with a plan keeps its state and reason: its plan is rejected.
            ended = (
                {
                    "plan_state": "rejected",
                    "decided_by": "mia",
                    "decision_reason": asked.reason.strip(),
                }
                if held["state"] == "closed"
                else {"state": "cancelled", "reason": asked.reason.strip()}
            )
            answer = KnowledgeCorrectionsCancelOutput(correction=Correction(**{**held, **ended}))
        return httpx.Response(200, json={**answer.model_dump(mode="json"), **self.noted})


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_proposals.time, "time", ManualClock(NOW).time)


def _run(capsys: pytest.CaptureFixture[str], *args: str) -> tuple[int, str, str]:
    code = cli.main(["corrections", *args, "--namespace", "team", "--org", "acme"])
    printed = capsys.readouterr()
    return code, printed.out, printed.err


def test_the_command_is_in_both_command_lists() -> None:
    assert "corrections" in cli.COMMANDS and "corrections" in SDK_COMMANDS


def test_cancel_is_a_dry_run_without_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The host stopped.")
    assert (code, err) == (0, "")
    assert out.split("\n") == [f"would cancel {CID}: The host stopped.", HINT, ""]
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The host stopped.", "--json")
    assert (code, err) == (0, HINT + "\n")
    assert json.loads(out) == {"correction_id": CID, "reason": "The host stopped."}
    assert server.calls == []
    # With --apply one call carries the id, the namespace and the reason, and no more.
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The host stopped.", "--apply")
    assert (code, err) == (0, "")
    assert out == f"cancelled: {CID} (The host stopped.)\n"
    assert server.calls == [
        (
            "knowledge.corrections.cancel",
            {
                "org": "acme",
                "namespace": "team",
                "correction_id": CID,
                "reason": "The host stopped.",
            },
        )
    ]
    # A cancel names its reason, and both flags at once are refused.
    for argv in (("cancel", CID), ("cancel", CID, "--reason", "x", "--apply", "--dry-run")):
        with pytest.raises(SystemExit) as refused:
            _run(capsys, *argv)
        assert refused.value.code == 2
    capsys.readouterr()
    assert len(server.calls) == 1


def test_list_prints_interrupted_and_the_applied_count(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    items = [
        _item("cor-a-01", interrupted=True, updated_at="2027-01-13 12:00:00.000"),
        _item(
            "cor-b-01",
            state="closed",
            result="plan",
            plan_state="partly_applied",
            plan_items=5,
            applied_items=2,
            opened_by="process:sa:host",
        ),
    ]
    server = _wired(monkeypatch, tmp_path, _Server(items=items, next_cursor="bmV4dA"))
    code, out, err = _run(
        capsys,
        "list",
        "--state",
        "open",
        "--state",
        "closed",
        "--plan-state",
        "partly_applied",
        "--interrupted",
        "--report",
        "r1",
        "--limit",
        "2",
        "--cursor",
        "cHJldg",
    )
    assert (code, err) == (0, "")
    lines = out.split("\n")
    # Columns are padded to one width and parted by two spaces or more.
    assert [re.split(r" {2,}", line) for line in lines[:2]] == [
        ["cor-a-01", "open, interrupted", "-", "-", "human:ann", "2d"],
        ["cor-b-01", "closed", "plan", "partly_applied 2/5", "process:sa:host", "3h"],
    ]
    assert lines[2:] == ["more: --cursor bmV4dA", ""]
    assert server.calls == [
        (
            "knowledge.corrections.list",
            {
                "org": "acme",
                "namespace": "team",
                "states": ["open", "closed"],
                "plan_states": ["partly_applied"],
                "interrupted": True,
                "report_id": "r1",
                "limit": 2,
                "cursor": "cHJldg",
            },
        )
    ]
    # Without a filter the body names none, and --json prints the answer.
    code, out, _ = _run(capsys, "list", "--json")
    assert code == 0 and [i["correction_id"] for i in json.loads(out)["items"]] == [
        "cor-a-01",
        "cor-b-01",
    ]
    assert server.calls[-1][1] == {"org": "acme", "namespace": "team"}


def test_an_empty_listing_says_so_and_exits_0(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, "list", "--interrupted")
    assert (code, err) == (0, "")
    assert out == "No correction in this namespace matches the filters.\n"


def test_an_empty_page_with_a_cursor_says_the_list_goes_on(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A page the server's scan cap cut short can hold no row and still name the next."""
    _wired(monkeypatch, tmp_path, _Server(next_cursor="c2"))
    code, out, _ = _run(capsys, "list", "--interrupted")
    assert code == 0
    assert out.split("\n") == [
        "No correction on this page matches the filters.",
        "more: --cursor c2",
        "",
    ]


def test_show_prints_each_input_with_its_revision_and_the_actions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(correction=_correction(interrupted=True)))
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        CID,
        "  state           open, interrupted",
        "  result          -",
        "  reason          -",
        "  opened by       human:ann (attempt 2)",
        "  last write      2027-01-15T09:00:00 (3h ago)",
        "  cost            $0.00",
        "  limits          5 stages, 12 references, 1.5 USD, idle after 600 s",
        "  inputs",
        "    report      report:r1  revision 3",
        "    memory      not readable by you",
        "  review calls",
        "    cancel      offered",
        "",
    ]
    assert server.calls == [
        ("knowledge.corrections.get", {"org": "acme", "namespace": "team", "correction_id": CID})
    ]
    # A cancelled one names who cancelled it and why the call is not offered.
    server.correction = _correction(
        state="cancelled",
        reason="The host stopped.",
        decided_by="mia",
        actions=[],
        action_reasons={"cancel": "state"},
    )
    code, out, _ = _run(capsys, "show", CID)
    lines = out.split("\n")
    assert code == 0 and lines[1:4] == [
        "  state           cancelled",
        "  result          -",
        "  reason          The host stopped.",
    ]
    assert lines[-4:] == [
        "  cancelled by    mia",
        "  review calls",
        "    cancel      not offered: state",
        "",
    ]


def test_show_of_an_id_that_is_not_found_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Server())
    code, out, err = _run(capsys, "show", CID)
    assert (code, out) == (1, "")
    assert err == "loom corrections show: no correction you can read has this id\n"


def test_a_refusal_prints_the_servers_message_and_exits_1(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    refusal = {
        "code": "PRECONDITION_FAILED",
        "message": "a closed correction cannot be cancelled",
        "reason": "state",
        "state": "closed",
    }
    server = _wired(monkeypatch, tmp_path, _Server(refusal=(409, refusal)))
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The host stopped.", "--apply")
    assert (code, out) == (1, "")
    assert err.startswith("loom corrections: ") and "a closed correction cannot be cancelled" in err
    assert "  reason: state" in err and "private-admin-bearer" not in err
    assert len(server.calls) == 1
    # A missing id and one the caller may not read are the same refusal.
    server.refusal = (404, {"code": "RESOURCE_NOT_FOUND", "message": "no such correction"})
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The host stopped.", "--apply")
    assert (code, out) == (1, "") and "no such correction" in err


def test_show_prints_one_line_a_stage_with_its_cost_and_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def inspected(ref: str, state: str) -> dict[str, Any]:
        return {"ref": ref, "kind": ref.partition(":")[0], "state": state}

    stages = [
        {
            "stage": "read.sources",
            "outcome": "completed",
            "inspected": [
                inspected("report:r1", "read"),
                inspected("document:docs/a.md", "missing"),
                inspected("memory:m1", "unreadable"),
            ],
            "external": [{"label": "The vendor's page", "state": "read"}],
            "cost": {"usd": 0.42, "input_tokens": 1200, "model": "model-1", "source": "reported"},
            "at": AT,
        },
        {
            "stage": "draft",
            "outcome": "failed",
            "reason": "The page\nwas down.",
            "cost": {"usd": 1.5, "source": "metered"},
            "at": AT,
        },
    ]
    closed = _correction(
        state="closed",
        result="budget_exhausted",
        reason="Reported spend is above the limit.",
        cost_usd=1.92,
        stages=stages,
        actions=[],
        action_reasons={"cancel": "state"},
    )
    _wired(monkeypatch, tmp_path, _Server(correction=closed))
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[2:4] == [
        "  result          budget_exhausted",
        "  reason          Reported spend is above the limit.",
    ]
    # The correction's whole cost is the sum of its stages'.
    assert lines[6] == "  cost            $1.92"
    # One line a stage, under the inputs: a gap is a reference that is missing or not
    # readable, and a line break in a reason stays on the stage's line.
    assert lines[11:17] == [
        "  stages",
        "    1. read.sources  completed  1 read, 2 gaps  1 external  $0.42 reported",
        "    2. draft  failed  0 read, 0 gaps  0 external  $1.50 metered  The page\\nwas down.",
        "  review calls",
        "    cancel      not offered: state",
        "",
    ]
    code, out, _ = _run(capsys, "show", CID, "--json")
    assert code == 0 and json.loads(out)["correction"]["stages"][1]["cost"]["source"] == "metered"


HASH = "ab" * 32
PASSAGE = "Every seat on the standard plan costs twelve dollars a month, billed yearly."


def _planned(**more: Any) -> dict[str, Any]:
    """A correction closed with a plan of two changes: a revise with a found and a
    withheld citation, and an add of a structured value that rests on a report."""
    target = {"memory_id": "m-1", "version": 1765000000000000001, "content_sha256": "c" * 64}
    target |= {"memory_key": "pricing/plan", "agent": "cli"}
    counts = {"found": 1, "not_in_cited_revision": 0, "unchecked": 1}
    revise = {
        "item": "price",
        "action": "revise",
        "target": target,
        "proposed": "The plan is $12 a month.\nSeats are billed yearly.",
        "existing": {
            "value": "The plan is $10 a month.\nSeats are billed yearly.",
            "version": 1765000000000000001,
            "content_sha256": "c" * 64,
        },
        "target_changed": False,
        "citations": [
            {
                "namespace": "team",
                "key": "docs/handbook.md",
                "version": 4,
                "verdict": "found",
                "passage": PASSAGE,
                "quote_spans": [[32, 59]],
            },
            {"verdict": "unchecked", "reason": "unreadable"},
        ],
        "verdict_counts": counts,
        "supports": [{"ref": "report:r1", "kind": "report", "readable": True}],
        "conflicting": [{"ref": None, "kind": "memory", "readable": False}],
        "resolves": ["r1"],
        "readers": "namespace",
    }
    add = {
        "item": "refunds",
        "action": "add",
        "target": {"memory_key": "pricing/refunds", "agent": "cli", "user_id": "u1"},
        "proposed": {"window_days": 30, "by": "card"},
        "supports": [{"ref": "report:r1", "kind": "report", "readable": True}],
        "readers": "user",
    }
    fields = {
        "state": "closed",
        "result": "awaiting_review",
        "reason": "The handbook has the new price.",
        "plan": [revise, add],
        "plan_sha256": HASH,
        "plan_state": "awaiting_review",
        "plan_items": 2,
    }
    return _correction(**{**fields, **more})


def test_show_prints_the_diff_the_verdicts_and_the_hash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(correction=_planned()))
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[lines.index("  plan") : lines.index("  review calls")] == [
        "  plan",
        "    price  revise  pricing/plan  version 1765000000000000001  readers: namespace",
        "      --- existing",
        "      +++ proposed",
        "      @@ -1,2 +1,2 @@",
        "      -The plan is $10 a month.",
        "      +The plan is $12 a month.",
        "       Seats are billed yearly.",
        "      citations     1 found, 0 not_in_cited_revision, 1 unchecked",
        "        docs/handbook.md@4  found",
        "        a document not named to you  unchecked [unreadable]",
        "      supports      report:r1",
        "      conflicting   a memory you cannot read",
        "      resolves      r1",
        "    refunds  add  pricing/refunds  a new key  readers: user",
        "      --- existing",
        "      +++ proposed",
        "      @@ -0,0 +1,4 @@",
        "      +{",
        '      +  "by": "card",',
        '      +  "window_days": 30',
        "      +}",
        "      supports      report:r1",
        "      conflicting   -",
        "      resolves      -",
        "  plan state      awaiting_review 0/2",
        f"  Plan hash: {HASH}",
    ]
    # A plan an accept left published names who accepted it.
    outcome = {"item": "price", "state": "applied", "memory_id": "m-1", "version": 7}
    server.correction = _planned(
        plan_state="partly_applied", applied_items=1, outcomes=[outcome], decided_by="dan"
    )
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and "  accepted by     dan\n" in out
    assert "reject reason" not in out
    # A row the reader cannot read, a row that moved, and who rejected the plan and why,
    # on one line: a rejecter of a plan that was applied in part accepted nothing.
    hidden = _planned(
        plan_state="rejected",
        decided_by="mia",
        decision_reason="The handbook is old.\nSee the review.",
        outcomes=[outcome],
    )
    hidden["plan"][0] |= {"existing": None, "target_changed": None}
    hidden["plan"][1]["target_changed"] = True
    server.correction = hidden
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0
    assert "      the row is not readable by you\n      --- existing" in out
    assert "      the row has changed since the plan was written" in out
    assert "  plan state      rejected 0/2" in out
    assert (
        "  rejected by     mia\n  reject reason   The handbook is old.\\nSee the review.\n" in out
    )
    assert "accepted by" not in out
    # A reason the rejecter's erasure or a redaction removed, and an answer of a server
    # that does not serve the field, each print a dash.
    server.correction = {**hidden, "decision_reason": ""}
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and "  rejected by     mia\n  reject reason   -\n" in out
    older = {k: v for k, v in hidden.items() if k != "decision_reason"}
    assert "  rejected by     mia\n  reject reason   -\n" in cli_corrections.render_show(older)


def test_a_passage_is_printed_only_as_json(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _wired(monkeypatch, tmp_path, _Server(correction=_planned()))
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and PASSAGE not in out and "twelve dollars" not in out
    code, out, _ = _run(capsys, "show", CID, "--json")
    found = json.loads(out)["correction"]["plan"][0]["citations"][0]
    assert code == 0 and (found["passage"], found["quote_spans"]) == (PASSAGE, [[32, 59]])


def test_cancel_prints_rejected_for_a_plan(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    server = _wired(monkeypatch, tmp_path, _Server(correction=_planned()))
    code, out, err = _run(capsys, "cancel", CID, "--reason", "The handbook is old.", "--apply")
    assert (code, err, out) == (0, "", f"rejected: {CID}\n")
    assert server.calls[0][1]["reason"] == "The handbook is old."


APPLIED = {"state": "applied", "memory_id": "m-1", "content_sha256": "d" * 64}
OUTCOMES = [
    {"item": "price", "version": 1765000000000000009, **APPLIED},
    {"item": "refunds", "state": "refused", "code": "BLACKLISTED"},
]


def test_accept_is_a_dry_run_without_apply(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `accept` without `--apply` calls the accept, hides a hash that is not
    the plan's, or hides why the caller may not accept."""
    held = _planned(actions=["cancel"], action_reasons={"apply": "actor"})
    server = _wired(monkeypatch, tmp_path, _Server(correction=held))
    code, out, err = _run(capsys, "accept", CID, "--sha256", "0" * 64)
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        f"would accept {CID}",
        "  price  revise  pricing/plan",
        "  refunds  add  pricing/refunds",
        f"--sha256 is not the plan's hash ({HASH}); read the plan again",
        "you may not accept this plan: actor",
        HINT,
        "",
    ]
    assert [op for op, _ in server.calls] == ["knowledge.corrections.get"]
    for argv in (("accept", CID), ("accept", CID, "--sha256", HASH, "--apply", "--dry-run")):
        with pytest.raises(SystemExit) as refused:
            _run(capsys, *argv)
        assert refused.value.code == 2


def test_accept_without_apply_prints_the_items_alone_for_a_plan_the_caller_may_accept(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    offered = _planned(actions=["cancel", "apply"])
    server = _wired(monkeypatch, tmp_path, _Server(correction=offered))
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH)
    assert code == 0 and out.split("\n")[3:] == [HINT, ""]
    assert [op for op, _ in server.calls] == ["knowledge.corrections.get"]


def test_accept_sends_the_hash_named_by_sha256(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the accept carries another hash than `--sha256`, more than the id and
    the hash, or exits non-zero for an applied plan."""
    done = {"plan_state": "applied", "applied_items": 2}
    done["outcomes"] = [OUTCOMES[0], {**OUTCOMES[0], "item": "refunds", "memory_id": "m-2"}]
    server = _wired(monkeypatch, tmp_path, _Server(correction=_planned(), accepted=done))
    code, out, err = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert (code, err) == (0, "")
    assert out.split("\n") == [
        "price  applied  pricing/plan at version 1765000000000000009",
        "refunds  applied  pricing/refunds at version 1765000000000000009",
        "plan state: applied 2/2",
        "",
    ]
    assert server.calls == [
        (
            "knowledge.corrections.apply",
            {"org": "acme", "namespace": "team", "correction_id": CID, "approved_sha256": HASH},
        )
    ]


def test_accept_exits_nonzero_on_a_partly_applied_plan(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a script cannot tell a plan with a refused item from an applied one."""
    partly = {"plan_state": "partly_applied", "applied_items": 1, "outcomes": OUTCOMES}
    _wired(monkeypatch, tmp_path, _Server(correction=_planned(), accepted=partly))
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert code == 1
    assert out.split("\n")[1:] == [
        "refunds  refused  BLACKLISTED",
        "plan state: partly_applied 1/2",
        "",
    ]


def test_each_action_prints_the_servers_notes_on_standard_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `list`, `show`, a cancel sent or an accept, with `--apply` or without,
    prints its text without what the answer says the server did not apply or could not
    read, when the notes change standard output or the exit code, when `--json`, whose
    answer holds both keys, prints them a second time, or when `show` or `accept` says no
    correction has the id without the notes of that read or before them."""
    done = {"plan_state": "applied", "applied_items": 2}
    done["outcomes"] = [OUTCOMES[0], {**OUTCOMES[0], "item": "refunds", "memory_id": "m-2"}]
    held = _planned(actions=["cancel", "apply"])
    server = _wired(
        monkeypatch,
        tmp_path,
        _Server(items=[_item("cor-a-01")], correction=held, accepted=done),
    )
    runs = [
        ("list",),
        ("show", CID),
        ("cancel", CID, "--reason", "The handbook is old.", "--apply"),
        ("accept", CID, "--sha256", HASH),
        ("accept", CID, "--sha256", HASH, "--apply"),
    ]
    plain = [(_run(capsys, *argv), _run(capsys, *argv, "--json")) for argv in runs]
    server.noted = NOTED
    for argv, (text, as_json) in zip(runs, plain, strict=True):
        assert (text[0], text[2]) == (0, "")
        assert _run(capsys, *argv) == (0, text[1], NOTES)
        code, out, err = _run(capsys, *argv, "--json")
        # The answer holds both keys; standard error is what it was without them.
        assert (code, err) == (0, as_json[2])
        assert json.loads(out) == {**json.loads(as_json[1]), **NOTED}
    server.correction = None
    for action, more in (("show", ()), ("accept", ("--sha256", HASH))):
        for flags in ((), ("--json",)):
            code, out, err = _run(capsys, action, CID, *more, *flags)
            assert (code, out) == (1, "")
            assert (
                err == f"{NOTES}loom corrections {action}: no correction you can read has this id\n"
            )
    # A cancel without `--apply` sends nothing, so there is no answer to print notes of.
    code, _, err = _run(capsys, "cancel", CID, "--reason", "The handbook is old.")
    assert (code, err) == (0, "")


def test_show_and_accept_print_one_line_a_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `show` or `accept` hides a report the plan resolves, the revision it
    was resolved on, the code that holds it open or the item that code names, or when
    `accept` exits 0 while a report is open."""
    reports = [
        {"report_id": "r1", "state": "resolved", "resolution_revision": "1765000000000000009"},
        {"report_id": "r2", "state": "dismissed"},
        {"report_id": "r3", "state": "open", "reason": "item_refused", "item": "refunds"},
        {"report_id": "r4", "state": "open", "reason": "awaits_promotion"},
    ]
    partly = {"plan_state": "partly_applied", "applied_items": 1, "outcomes": OUTCOMES}
    partly |= {"reports": reports}
    server = _wired(monkeypatch, tmp_path, _Server(correction=_planned(), accepted=partly))
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert code == 1
    assert out.split("\n")[1:] == [
        "refunds  refused  BLACKLISTED",
        "report r1: resolved on revision 1765000000000000009",
        "report r2: dismissed",
        "report r3: open (item_refused, item refunds)",
        "report r4: open (awaits_promotion)",
        "plan state: partly_applied 1/2",
        "",
    ]
    server.correction = _planned(**partly)
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    at = lines.index("  plan state      partly_applied 1/2")
    assert lines[at - 4 : at] == [
        "    report r1: resolved on revision 1765000000000000009",
        "    report r2: dismissed",
        "    report r3: open (item_refused, item refunds)",
        "    report r4: open (awaits_promotion)",
    ]
    # A plan whose items are applied stays open while a report is: the exit code says so.
    held = {"plan_state": "partly_applied", "applied_items": 2, "reports": reports[3:]}
    held |= {"outcomes": [OUTCOMES[0], {"item": "refunds", "version": 9, **APPLIED}]}
    server.correction, server.accepted = _planned(), held
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert code == 1 and out.split("\n")[2:4] == [
        "report r4: open (awaits_promotion)",
        "plan state: partly_applied 2/2",
    ]
    # `--json` prints the op's answer, lines included.
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply", "--json")
    assert json.loads(out)["reports"] == [
        {**reports[3], "resolution_revision": "", "item": ""},
    ]
    # A correction no accept reached prints no report line.
    server.correction = _planned()
    _, out, _ = _run(capsys, "show", CID)
    assert not [line for line in out.split("\n") if line.startswith("    report r")]


def test_show_prints_what_the_accept_did_with_each_item(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when `show` hides which item of an accepted plan was published, promoted,
    put under test, refused or found stale, prints the outcomes out of the order served
    or away from the plan, or when `accept --apply` prints other lines than `show`."""

    def item(name: str, key: str, **target: Any) -> dict[str, Any]:
        row = {"item": name, "action": "add", "proposed": "Text.", "readers": "namespace"}
        return {**row, "target": {"memory_key": key, "agent": "cli", **target}}

    plan = [
        item("seats", "pricing/seats"),
        item("price", "definition/price", memory_type="definition"),
        {**item("onboarding", "procedures/onboard"), "action": "procedure"},
        item("refunds", "pricing/refunds"),
        item("faq", "pricing/faq"),
    ]
    published = {"version": 1765000000000000009, **APPLIED}
    onboarded = {"item": "onboarding", "state": "applied", "memory_key": "procedures/onboard"}
    outcomes = [
        {"item": "seats", **published},
        {"item": "price", **published, "promoted": True},
        {**onboarded, "revision": 3, "digest": "1" * 16, "under_test": True},
        {"item": "refunds", "state": "refused", "code": "BLACKLISTED"},
        {"item": "faq", "state": "stale", "reason": "target_changed"},
    ]
    resolved = {"report_id": "r1", "state": "resolved"}
    reports = [{**resolved, "resolution_revision": "1765000000000000009"}]
    partly = {"plan_state": "partly_applied", "applied_items": 3, "plan_items": 5}
    accepted = {**partly, "outcomes": outcomes, "reports": reports}
    said = [
        "seats  applied  pricing/seats at version 1765000000000000009",
        "price  applied  definition/price v1765000000000000009 (promoted)",
        "onboarding  applied  procedures/onboard revision 3 (under test)",
        "refunds  refused  BLACKLISTED",
        "faq  stale  - (target_changed)",
    ]
    held = _planned(plan=plan, plan_items=5)
    server = _wired(monkeypatch, tmp_path, _Server(correction=held, accepted=accepted))
    # A plan no accept reached has no outcome to print.
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and "outcomes" not in out
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    report = "report r1: resolved on revision 1765000000000000009"
    assert code == 1
    assert out.split("\n") == [*said, report, "plan state: partly_applied 3/5", ""]
    # A later reader of the same correction sees the same lines under the plan's items.
    server.correction = _planned(plan=plan, **accepted)
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    at = lines.index("  outcomes")
    assert lines[at - 1] == "      resolves      -"
    assert lines[at + 1 : at + 8] == [
        *(f"    {line}" for line in said),
        f"    {report}",
        "  plan state      partly_applied 3/5",
    ]
    # An answer of a server that serves neither field prints no block and no cost.
    older = {k: v for k, v in server.correction.items() if k not in ("outcomes", "cost_usd")}
    shown = cli_corrections.render_show(older).split("\n")
    assert "  outcomes" not in shown and shown[6] == "  cost            $0.00"
    assert cli_corrections.render_show({**older, "cost_usd": "n/a"}).split("\n")[6] == (
        "  cost            $?"
    )


def _two_kinds() -> dict[str, Any]:
    """A plan of a procedure item and a definition item, as `get` serves them."""
    procedure = {
        "item": "steps",
        "action": "procedure",
        "target": {"memory_key": "procedure_refund", "agent": "cli", "graph_digest": "0" * 16},
        "proposed": {"nodes": [], "edges": []},
        "proposed_steps": ["Check the order", "Ask a manager", "Refund the card"],
        "existing": {
            "graph": {"nodes": [], "edges": []},
            "revision": 2,
            "digest": "0" * 16,
            "steps": ["Check the order", "Refund the card"],
        },
        "target_changed": False,
        "supports": [{"ref": "report:r1", "kind": "report", "readable": True}],
        "readers": "namespace",
    }
    target = {"memory_key": "definition/arr", "memory_type": "definition", "agent": "-"}
    definition = {
        "item": "term",
        "action": "add",
        "target": target,
        "proposed": "Yearly revenue.",
        "supports": [{"ref": "report:r1", "kind": "report", "readable": True}],
        "readers": "namespace",
    }
    return _planned(plan=[procedure, definition])


def test_show_prints_a_procedure_items_step_diff(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a procedure item prints without its key, the digest it was written
    against or the diff of the serving and the proposed steps, when a definition item
    does not say who it is served to, or when `accept` hides the revision under test
    or the promotion."""
    server = _wired(monkeypatch, tmp_path, _Server(correction=_two_kinds()))
    code, out, err = _run(capsys, "show", CID)
    assert (code, err) == (0, "")
    lines = out.split("\n")
    assert lines[lines.index("  plan") : lines.index("  plan state      awaiting_review 0/2")] == [
        "  plan",
        "    steps  procedure  procedure_refund  digest 0000000000000000  readers: namespace",
        "      --- serving steps",
        "      +++ proposed steps",
        "      @@ -1,2 +1,3 @@",
        "       Check the order",
        "      +Ask a manager",
        "       Refund the card",
        "      supports      report:r1",
        "      conflicting   -",
        "      resolves      -",
        "    term  add  definition/arr  a new key  readers: namespace",
        "      served to every reader of the namespace after promotion",
        "      --- existing",
        "      +++ proposed",
        "      @@ -0,0 +1 @@",
        "      +Yearly revenue.",
        "      supports      report:r1",
        "      conflicting   -",
        "      resolves      -",
    ]
    hidden = _two_kinds()
    hidden["plan"][0] |= {"existing": None, "target_changed": None}
    server.correction = hidden
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and "      the procedure is not readable by you\n" in out
    moved = _two_kinds()
    moved["plan"][0]["target_changed"] = True
    server.correction = moved
    code, out, _ = _run(capsys, "show", CID)
    assert code == 0 and "      the procedure has changed since the plan was written\n" in out
    revised = {"item": "steps", "state": "applied", "memory_key": "procedure_refund"}
    revised |= {"revision": 3, "digest": "1" * 16, "under_test": True}
    promoted = {"item": "term", "version": 1765000000000000009, **APPLIED, "promoted": True}
    done = {"plan_state": "applied", "applied_items": 2, "outcomes": [revised, promoted]}
    server.correction, server.accepted = _two_kinds(), done
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert code == 0 and out.split("\n") == [
        "steps  applied  procedure_refund revision 3 (under test)",
        "term  applied  definition/arr v1765000000000000009 (promoted)",
        "plan state: applied 2/2",
        "",
    ]
    # The accepted graph proposed again leaves no revision under test.
    done["outcomes"] = [{**revised, "under_test": False}, promoted]
    code, out, _ = _run(capsys, "accept", CID, "--sha256", HASH, "--apply")
    assert out.split("\n")[0] == "steps  applied  procedure_refund revision 3"
