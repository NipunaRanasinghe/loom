"""A report or correction writer carries a name or words the user erasure's scrub clears
(`_REPORT_SCRUB`, `_CORRECTION_SCRUB`) only when the write waits for that person's erasure:
its people set names the person the clause's predicate reads on the row it read. A write
landing after that person's erasure would otherwise store again what the erasure cleared,
in either mode: the ClickHouse scrub clears the versions it finds and the Postgres one the
head, and neither runs again.

The test reads each `<column> = if(<predicate>, <cleared>, <column>)` of a scrub, the
person column its predicate names and its other conditions, and drives the writers from
each first version (a filing, a removal request, an open) through every sequence of up to
four changes, each by a person of its own. For each version written, each scrubbed column
whose other conditions hold is restamped, set by the write, cleared, or carried from a
read row whose person the write's set names (or names no one).

It fails on a new scrub clause it cannot read and on a writer that carries a name its set
leaves out. Run on broken writers (a report update that leaves `reason_by` out, a rejected
plan accepted again, a correction write that leaves out its decider), it sees each fail."""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from server.core.errors import LoomServerError
from server.core.hashing import served_content_sha256
from server.erasure.store import steps_ledgers
from server.knowledge.api.models_corrections import Correction
from server.knowledge.api.models_reports import KnowledgeReportsEvidenceInput
from server.knowledge.app import correction_plan as plans
from server.knowledge.app import corrections as corrections_app
from server.knowledge.app import corrections_apply, record_writes
from server.knowledge.app import removal_requests as removals
from server.knowledge.app import reports as reports_app
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import corrections as correction_rules
from server.knowledge.domain import reports as rules
from server.operations.base import Role
from tests.unit import test_corrections as corrections_t
from tests.unit.test_knowledge_reports import _as, _erasures, _submit, _target, _update
from tests.unit.test_knowledge_reports import store as store
from tests.unit.test_removal_requests import ANA, ERASURE, NS, ORG, OTHER_ERASURE, _ask, _World
from tests.unit.test_removal_requests import _update as _update_request
from tests.unit.test_removal_requests import world as world

# The other conditions a clause may hold, as each reads a version.
_CONDITIONS: dict[str, Callable[[dict[str, Any]], bool]] = {
    "target_kind = ''": lambda r: r["target_kind"] == "",
    "resolution_kind = ''": lambda r: r["resolution_kind"] == "",
    "JSONExtractString(resolution_action, 'kind') = 'declined'": lambda r: (
        json.loads(r["resolution_action"] or "{}").get("kind") == "declined"
    ),
    "state = 'cancelled'": lambda r: r["state"] == "cancelled",
}
DEPTH = 4  # changes after the first version


def _top_level(text: str) -> list[str]:
    """`text` split at its commas outside parentheses and quotes."""
    parts, depth, quoted, start = [], 0, False, 0
    for i, ch in enumerate(text):
        if ch == "'":
            quoted = not quoted
        elif not quoted and ch in "()":
            depth += 1 if ch == "(" else -1
        elif not quoted and ch == "," and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
    return [*parts, text[start:].strip()]


class _Clause:
    def __init__(self, person: str, conditions: list[str], cleared: str) -> None:
        self.person, self.conditions, self.cleared = person, conditions, cleared

    def holds(self, row: dict[str, Any]) -> bool:
        return all(_CONDITIONS[c](row) for c in self.conditions)


def _clauses(mutation: str, person_columns: tuple[str, ...]) -> dict[str, _Clause]:
    """Each scrubbed column: the person column of `person_columns` its predicate names,
    its other conditions and the value it is cleared to."""
    out: dict[str, _Clause] = {}
    for assignment in _top_level(mutation.removeprefix("UPDATE ")):
        column, expr = (p.strip() for p in assignment.split(" = ", 1))
        assert expr.startswith("if(") and expr.endswith(")"), assignment
        predicate, cleared, kept = _top_level(expr[3:-1])
        assert kept == column, assignment
        named = [p for p in person_columns if f"lowerUTF8({p}))" in predicate]
        assert len(named) == 1, f"{column}: its predicate names no one person column"
        reads = f"has({{spellings:Array(String)}}, lowerUTF8({named[0]}))"
        conditions = [c for c in predicate.replace(reads, "").split(" AND ") if c.strip()]
        unknown = [c for c in conditions if c.strip() not in _CONDITIONS]
        assert not unknown, f"{column}: teach this test the condition {unknown}"
        out[column] = _Clause(named[0], [c.strip() for c in conditions], cleared.strip("'"))
    return out


CLAUSES = _clauses(steps_ledgers._REPORT_SCRUB, rules.PERSON_COLUMNS)
CORRECTION_CLAUSES = _clauses(steps_ledgers._CORRECTION_SCRUB, ("decided_by",))


def test_the_test_reads_every_clause_of_the_scrub() -> None:
    assert {c: (k.person, k.conditions) for c, k in CLAUSES.items()} == {
        "assignee": ("assignee", []),
        "reason": ("reason_by", []),
        "resolution_action": (
            "reason_by",
            ["JSONExtractString(resolution_action, 'kind') = 'declined'"],
        ),
        "resolution_revision": ("reason_by", ["target_kind = ''", "resolution_kind = ''"]),
        "reason_by": ("reason_by", []),
        "actor": ("written_by", []),
        "written_by": ("written_by", []),
    }


def _carried(
    clauses: dict[str, _Clause],
    read: dict[str, Any] | None,
    version: dict[str, Any],
    people: set[str],
    writer: str | None = None,
) -> str:
    """The first scrubbed value `version` carries from `read` whose person `people` leaves
    out, or ''. `writer` is the person a report version restamps as `written_by`."""
    for column, clause in clauses.items():
        value = version[column]
        if value in ("", clause.cleared) or not clause.holds(version):
            continue
        if clause.person == "written_by" and version["written_by"] == writer:
            continue  # restamped by this write
        if read is None or value != read[column]:
            continue  # set by this write
        if read[clause.person] in ("", "-", *people):
            continue  # no erasure names no one
        return f"{column} carried from {read[clause.person]!r}, who is not in {sorted(people)}"
    return ""


def _broken_rule(
    read: dict[str, Any] | None, version: dict[str, Any], writer: str, people: set[str]
) -> str:
    return _carried(CLAUSES, read, version, people, writer)


class _Checked:
    """`write_version` wrapped: each version is checked against the rule, then written."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.broken: list[str] = []
        self.written = 0
        real = reports_app.write_version

        async def write(
            row: dict[str, Any], writer: str, started_s: int, people: set[str], **kw: Any
        ) -> None:
            version = record_writes.stamped(row, writer)
            if found := _broken_rule(kw["read"], version, writer, people):
                self.broken.append(f"{row['state']} version {row['version']}: {found}")
            self.written += 1
            await real(row, writer, started_s, people, **kw)

        monkeypatch.setattr(reports_app, "write_version", write)


class _Refused(Exception):
    """A step that wrote nothing."""


_REFUSED = (LoomServerError, _Refused)


def _explore(rows: dict[str, Any], steps: dict[str, Callable[[str], None]], depth: int) -> int:
    """Every sequence of `steps` up to `depth` from the stored `rows`, step n by its own
    person `p<n>`, a refused step ending its sequence. Answers the sequences run."""
    if depth == 0:
        return 1
    ran = 1
    for step in steps.values():
        before = copy.deepcopy(rows)
        try:
            step(f"p{DEPTH - depth + 1}")
        except _REFUSED:
            pass
        else:
            ran += _explore(rows, steps, depth - 1)
        rows.clear()
        rows.update(before)
    return ran


async def _explore_async(
    rows: dict[str, Any], steps: dict[str, Callable[[str], Awaitable[None]]], depth: int
) -> int:
    """`_explore` over steps that are coroutines."""
    if depth == 0:
        return 1
    ran = 1
    for step in steps.values():
        before = copy.deepcopy(rows)
        try:
            await step(f"p{DEPTH - depth + 1}")
        except _REFUSED:
            pass
        else:
            ran += await _explore_async(rows, steps, depth - 1)
        rows.clear()
        rows.update(before)
    return ran


def _report_steps(
    monkeypatch: pytest.MonkeyPatch, rid: str, linked: str
) -> dict[str, Callable[[str], None]]:
    """Each change of a filed report: a maintainer's action, a link, the reporter's
    evidence."""

    def action(name: str, **kw: Any) -> Callable[[str], None]:
        def step(person: str) -> None:
            _as(monkeypatch, person, Role.ADMIN)
            _target(monkeypatch, (7, "b" * 64))
            _update(report_id=rid, action=name, **kw)

        return step

    def link(person: str) -> None:
        _as(monkeypatch, person, Role.ADMIN)
        _update(report_id=rid, related=[linked])

    def evidence(person: str) -> None:
        _as(monkeypatch, "alice")  # only its reporter adds evidence
        asyncio.run(
            reports_app.handle_knowledge_reports_evidence(
                KnowledgeReportsEvidenceInput(
                    org="o", namespace="ns", report_id=rid, evidence=[f"run:{person}"]
                )
            )
        )

    return {
        "take": action("take"),
        "release": action("release"),
        "ask": action("request_evidence", reason="Which invoice?"),
        "resolve": action("resolve", resolution_revision="7"),
        "dismiss": action("dismiss", reason="Duplicate."),
        "reopen": action("reopen", reason="Still wrong."),
        "link": link,
        "evidence": evidence,
    }


def _report_sequences(store: Any, monkeypatch: pytest.MonkeyPatch) -> _Checked:
    _erasures(monkeypatch, [])
    checked = _Checked(monkeypatch)
    _as(monkeypatch, "alice")
    _target(monkeypatch, (3, "a" * 64))
    rid = _submit().report_id
    linked = _submit(problem="Also the currency.").report_id
    ran = _explore(store.rows, _report_steps(monkeypatch, rid, linked), DEPTH)
    assert ran > 100 and checked.written > 100
    return checked


def test_every_report_writer_names_whom_its_version_carries(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert _report_sequences(store, monkeypatch).broken == []


def test_a_writer_that_leaves_the_reason_s_author_out_fails_the_rule(
    store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    def without_reason_by(row: dict[str, Any]) -> set[str]:
        return {row["reporter"], row["user_id"], row["assignee"]}

    monkeypatch.setattr(reports_app, "people_named", without_reason_by)
    broken = _report_sequences(store, monkeypatch).broken
    assert any("reason carried from 'p" in b for b in broken)


def _request_steps(world: _World, rid: str) -> dict[str, Callable[[str], Awaitable[None]]]:
    """Each change of a removal request: a maintainer's action, a speaker erasure taking it
    and finishing, an erasure's take and hand-back, and the requester asking again."""

    def action(name: str, **kw: Any) -> Callable[[str], Awaitable[None]]:
        async def step(person: str) -> None:
            world.person = person
            await _update_request(rid, action=name, **kw)

        return step

    async def erasure_takes(person: str) -> None:
        world.person = person
        world.erasure(ERASURE, "in_progress", [NS])
        await _update_request(
            rid, action="resolve", resolution_action={"kind": "speaker_erasure", "ref": ERASURE}
        )

    async def erasure_finishes(person: str) -> None:
        world.person = person
        world.erasure(ERASURE, "completed", [NS])
        if not await removals.finish_by_erasure(ORG, ERASURE):
            raise _Refused

    async def take_and_hand_back(person: str) -> None:
        world.person = person
        report = await removals.report_for_erasure(ORG, [NS], rid)
        await removals.take_for_erasure(report, OTHER_ERASURE)
        world.person = f"{person}-later"
        await removals.release_for_erasure(report, OTHER_ERASURE)

    async def asked_again(person: str) -> None:
        world.person = ANA
        await _ask(note=f"Again, after {person}.")

    return {
        "take": action("take"),
        "release": action("release"),
        "decline": action(
            "dismiss", resolution_action={"kind": "declined", "reason": "kept for the audit"}
        ),
        "reopen": action("reopen", reason="The copy came back."),
        "erasure_takes": erasure_takes,
        "erasure_finishes": erasure_finishes,
        "take_and_hand_back": take_and_hand_back,
        "asked_again": asked_again,
    }


async def test_every_removal_request_writer_names_whom_its_version_carries(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    checked = _Checked(monkeypatch)
    rid = (await _ask(note="Please.")).report_id
    ran = await _explore_async(world.rows, _request_steps(world, rid), DEPTH)
    assert ran > 100 and checked.written > 100
    assert checked.broken == []


def test_the_test_reads_every_clause_of_the_corrections_scrub() -> None:
    assert {c: (k.person, k.conditions) for c, k in CORRECTION_CLAUSES.items()} == {
        "decision_reason": ("decided_by", []),
        "reason": ("decided_by", ["state = 'cancelled'"]),
        "actor": ("decided_by", []),
        "decided_by": ("decided_by", []),
    }


VALUE = "The refund window is 30 days."
_ITEMS = [
    {
        "item": name,
        "action": "set",
        "value": value,
        "conflicting": [],
        "supports": [],
        "resolves": [],
        "citations": [],
    }
    for name, value in (("a", VALUE), ("b", "Refunds go to the card."))
]
PLAN = json.dumps(_ITEMS)


class _CorrectionsChecked:
    """`corrections.write_version` wrapped: each version is checked against the rule, then
    written. `leave_out` drops the version's decider from the set it is checked with."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, leave_out: bool = False) -> None:
        self.broken: list[str] = []
        self.written = 0
        real = corrections_app.write_version

        async def write(row: dict[str, Any], started_s: int, people: set[str], **kw: Any) -> None:
            checked = people - {row["decided_by"]} if leave_out else people
            if found := _carried(CORRECTION_CLAUSES, kw["read"], row, checked):
                self.broken.append(f"{row['state']}/{row['plan_state']} v{row['version']}: {found}")
            self.written += 1
            await real(row, started_s, people, **kw)

        monkeypatch.setattr(corrections_app, "write_version", write)


def _correction_steps(
    monkeypatch: pytest.MonkeyPatch, store: Any, cid: str, wrote: set[str]
) -> dict[str, Callable[[str], None]]:
    """Each change of an open correction: its opener's stage, close and close with a plan,
    an admin's cancel (a reject once a plan waits), an accept of part and of all of the
    plan, and the redaction of an item's published text. A step that writes nothing ends
    its sequence; `wrote` collects the names of the steps that wrote."""

    def writes(name: str, step: Callable[[str], None]) -> Callable[[str], None]:
        def run(person: str) -> None:
            before = len(store.inserts)
            step(person)
            if len(store.inserts) == before:
                raise _Refused
            wrote.add(name)

        return run

    def stage(person: str) -> None:
        corrections_t._as(monkeypatch, "alice")
        corrections_t._stage(cid, stage=f"read-{person}")

    def close(person: str) -> None:
        corrections_t._as(monkeypatch, "alice")
        corrections_t._close(cid, "no_correction_needed", reason=f"Done, {person}.")

    def close_with_plan(person: str) -> None:
        if store.rows[cid]["state"] != "open":
            raise _Refused
        corrections_t._as(monkeypatch, "alice")
        caller = asyncio.run(
            corrections_app.token_caller(corrections_t.ORG, corrections_t.NS, reads=False)
        )
        asked = plans.Asked(items=copy.deepcopy(_ITEMS), citations=[[], []], namespaces=[[], []])
        asyncio.run(
            corrections_app.close_correction(
                corrections_t.ORG,
                corrections_t.NS,
                cid,
                plan_rules.RESULT,
                f"Plan, {person}.",
                caller,
                asked,
            )
        )

    def cancel(person: str) -> None:
        corrections_t._as(monkeypatch, person, Role.ADMIN)
        corrections_t._cancel(cid, f"Stopped, {person}.")

    def accept(full: bool) -> Callable[[str], None]:
        def step(person: str) -> None:
            row = dict(store.rows[cid])
            if not correction_rules.decidable(row):
                raise _Refused
            done = plan_rules.applied_names(json.loads(row["outcomes"]))
            todo = [i for i in plan_rules.stored_items(row["plan"]) if i["item"] not in done]
            results = [
                plan_rules.outcome(i["item"], plan_rules.ITEM_APPLIED, memory_id="m", version=1)
                for i in (todo if full else todo[:1])
            ]
            corrections_t._as(monkeypatch, person, Role.ADMIN)
            caller = corrections_app.Caller(f"human:{person}", person, True)
            asyncio.run(corrections_apply._store(row, caller, 0, results))

        return step

    def redact(person: str) -> None:
        asyncio.run(
            corrections_app.redact_item(
                corrections_t.ORG, corrections_t.NS, cid, "a", served_content_sha256(VALUE)
            )
        )

    steps = {
        "stage": stage,
        "close": close,
        "close_with_plan": close_with_plan,
        "cancel": cancel,
        "accept_part": accept(False),
        "accept_all": accept(True),
        "redact": redact,
    }
    return {name: writes(name, step) for name, step in steps.items()}


def _correction_sequences(
    store: Any, monkeypatch: pytest.MonkeyPatch, *, leave_out: bool = False
) -> _CorrectionsChecked:
    async def checked(*_: Any, **__: Any) -> plans.Submitted:
        return plans.Submitted(PLAN, 2, {"filer"}, ["r9"], [[], []])

    async def served(*_: Any, **__: Any) -> Correction:
        return Correction.model_construct()

    checked_writes = _CorrectionsChecked(monkeypatch, leave_out=leave_out)
    corrections_t._as(monkeypatch, "alice")
    cid = corrections_t._open().correction.correction_id
    monkeypatch.setattr(plans, "checked", checked)
    monkeypatch.setattr(corrections_app, "served_to", served)
    wrote: set[str] = set()
    steps = _correction_steps(monkeypatch, store, cid, wrote)
    ran = _explore(store.rows, steps, DEPTH)
    # Every writer wrote at least once, over every sequence the steps reach.
    assert wrote == set(steps) and ran > 50 and checked_writes.written > 50
    return checked_writes


@pytest.fixture
def correction_store(monkeypatch: pytest.MonkeyPatch) -> Any:
    return corrections_t.installed_store(monkeypatch)


def test_every_correction_writer_names_whom_its_version_carries(
    correction_store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert _correction_sequences(correction_store, monkeypatch).broken == []


def test_a_rejected_plan_accepted_again_fails_the_rule(
    correction_store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The accept carries `decision_reason`, empty on every row it can read; a new way
    into an accept from a rejected plan would carry the rejecter's words without them."""
    decidable = correction_rules.decidable
    monkeypatch.setattr(
        correction_rules,
        "decidable",
        lambda row: decidable(row) or row.get("plan_state") == plan_rules.REJECTED,
    )
    broken = _correction_sequences(correction_store, monkeypatch).broken
    assert any("decision_reason carried from 'p" in b for b in broken)


def test_a_correction_write_that_leaves_out_its_decider_fails_the_rule(
    correction_store: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = _correction_sequences(correction_store, monkeypatch, leave_out=True).broken
    assert any("actor carried from 'p" in b for b in broken)
