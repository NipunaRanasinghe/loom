"""`memory.copy_rule.run` with `dry_run: false` against a running server and real rows:
the rule's owner proposes each new match, another administrator decides it, and a copy a
person removed or rejected is not proposed again.

Each test reads the rows back from ClickHouse. A test's calls stay inside the namespace's
rate bucket, and a 429 fails it.

Skips without LOOM_BASE_URL (tests/integration/conftest.py).
"""

from __future__ import annotations

import json
import threading
from typing import Any

import httpx
import pytest

from tests.integration._eventually import acl_change_adopted, wait_until
from tests.integration._resources import decided_nothing_for_a_writer, require_independent_review
from tests.integration.test_copy_rule_preview import _Pair, ok, person, post

_COPIES = """
SELECT memory_key, toString(memory_id) AS memory_id, status, requires_review, actor,
       source_class, source_trace, verified_by, user_id, session_id, version,
       ifNull(toString(cross_promoted_from_memory_id), '') AS from_id,
       cross_promoted_from_namespace AS from_namespace,
       toString(content_sha256) AS content_sha256, tombstoned_at IS NOT NULL AS deleted
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String} AND agent = '-'
ORDER BY memory_key
"""
# The ids the stored versions of each key carry, under the identity a copy is filed at.
_IDS = """
SELECT memory_key, uniqExact(memory_id) AS ids
FROM loom.memory
WHERE org = {org:String} AND namespace = {ns:String} AND agent = '-'
GROUP BY memory_key
"""
_AUDIT = """
SELECT event_type, actor, subject FROM loom.audit_log
WHERE org = {org:String} AND namespace = {ns:String} AND event_type = {kind:String}
ORDER BY ts
"""


class _Run(_Pair):
    """The pair of `test_copy_rule_preview.py` with an enabled rule. `alice` owns the
    rule and administers both namespaces, so only the independence rule refuses her own
    accept where the destination requires it; `bob` is another person who administers
    the destination."""

    def __init__(self, base: str, ch: Any) -> None:
        super().__init__(base)
        self.ch = ch
        self.alice = person(self.org, [self.team, self.source], "alice", "admin")
        self.bob = person(self.org, [self.team], "bob", "admin")

    def enable(self, rule_id: str = "shared", **conditions: Any) -> int:
        """Save the rule enabled; its revision."""
        body = {
            "rule_id": rule_id,
            "from_namespace": self.source,
            "conditions": conditions or self.conditions,
            "enabled": True,
        }
        saved = ok(self.base, self.alice, "memory.copy_rule.set", {**self.scope, **body})
        return int(saved["rule"]["revision"])

    def real(self, revision: int = 1, **over: Any) -> dict[str, Any]:
        r = self.run(dry_run=False, revision=revision, **over)
        assert r.status_code == 200, r.text
        return dict(r.json())

    def copies(self, namespace: str | None = None) -> dict[str, dict[str, Any]]:
        """What the destination holds at the copy identity, deleted rows included."""
        scope = {"org": self.org, "ns": namespace or self.team}
        rows = self.ch.query(_COPIES, parameters=scope).named_results()
        return {str(row["memory_key"]): dict(row) for row in rows}

    def read_hash(self, memory_id: str) -> str:
        """The hash a reviewer binds a decision to: the one a full read serves."""
        body = {"org": self.org, "memory_id": memory_id}
        return str(ok(self.base, self.bob, "memory.get_by_id", body)["content_sha256"])

    def decide(self, token: str, decision: str, *keys: str) -> httpx.Response:
        held = self.copies()
        body = {
            "memory_keys": list(keys),
            "decision": decision,
            "approved_sha256": {key: self.read_hash(held[key]["memory_id"]) for key in keys},
        }
        return post(self.base, token, "memory.proposal_decide", {**self.scope, **body})

    def decided(self, decision: str, *keys: str) -> None:
        r = self.decide(self.bob, decision, *keys)
        assert r.status_code == 200 and r.json()["decided"] == len(keys), r.text

    def delete_copy(self, key: str) -> None:
        at = {"agent": "-", "memory_key": key}
        assert ok(self.base, self.bob, "memory.delete", {**self.scope, **at})["tombstoned"]

    def audit(self, kind: str) -> list[tuple[str, dict[str, Any]]]:
        scope = {"org": self.org, "ns": self.team, "kind": kind}
        rows = self.ch.query(_AUDIT, parameters=scope).result_rows
        return [(str(actor), json.loads(subject)) for _, actor, subject in rows]


def _outcomes(answer: dict[str, Any]) -> dict[str, tuple[str, str]]:
    return {row["memory_key"]: (row["status"], row["reason"]) for row in answer["rows"]}


# Unrelated sentences: two sources that say nearly the same are flagged as duplicates,
# and a rule does not copy a memory that is not served.
_TEXTS = (
    "the staging cluster drains before a deploy",
    "invoices close on the last business day of the month",
    "the legacy importer runs every sunday night",
)


def _proposed(control_plane_url: str, ch_client: Any, *keys: str) -> _Run:
    """A pair whose rule has run once over one source memory for each of `keys`. A row
    the run leaves as it is keeps its `version`, which `copies` reads."""
    pair = _Run(control_plane_url, ch_client)
    for key, text in zip(keys, _TEXTS, strict=False):
        pair.write(key, text)
    pair.enable()
    assert pair.real()["applied"] == len(keys)
    return pair


# ---------------------------------------------------------------- what a run writes


def test_every_row_a_run_writes_names_the_owner(control_plane_url: str, ch_client: Any) -> None:
    pair = _Run(control_plane_url, ch_client)
    wrote = {
        "share/deploys": pair.write("share/deploys", "deploys go out on tuesdays"),
        "share/pager": pair.write("share/pager", "the pager escalates after ten minutes"),
    }
    pair.write("other/untagged", "this memory carries no tag the rule names", tags=[])
    assert pair.enable() == 1

    answer = pair.real()
    rows = answer.pop("rows")
    assert answer == {
        "rule_id": "shared",
        "revision": 1,
        "from_namespace": pair.source,
        "conditions_sha256": answer["conditions_sha256"],
        "matched": 2,
        "would_apply": 0,
        "noop": 0,
        "refused": 0,
        "already_copied": 0,
        "truncated": False,
        "reasons": {},
        "dry_run": False,
        "applied": 2,
        "failed": 0,
        "pending": 0,
        "source_counts": "served",
        "outcome": None,
        "reason": None,
    }
    held = pair.copies()
    assert sorted(held) == ["share/deploys", "share/pager"]
    for key, row in held.items():
        source = wrote[key]
        assert {k: v for k, v in row.items() if k != "version"} == {
            "memory_key": key,
            "memory_id": row["memory_id"],
            "status": "proposed",
            "requires_review": 1,
            "actor": "human:alice",
            "source_class": "imported",
            "source_trace": "copy_rule:shared@1",
            "verified_by": "",
            "user_id": "-",
            "session_id": "-",
            "from_id": str(source["memory_id"]),
            "from_namespace": pair.source,
            "content_sha256": source["content_sha256"],
            "deleted": 0,
        }
    assert [(r["memory_key"], r["status"], r["target_memory_id"]) for r in rows] == [
        (key, "applied", held[key]["memory_id"]) for key in sorted(held)
    ]
    # A read by key answers the proposal with its status, to every reader of the
    # destination, before anyone decides it.
    got = ok(
        control_plane_url,
        pair.bob,
        "memory.get",
        {**pair.scope, "agent": "-", "memory_key": "share/pager"},
    )
    assert (got["found"], got["status"]) == (True, "proposed")


def test_proposals_name_the_source_namespace_and_rule(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when `memory.proposals` answers another source namespace or rule than the
    row the run stored, or names either for a proposal that is no copy."""
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    own = {"agent": "w", "memory_key": "own/note", "value": "stand-up starts at ten"}
    ok(control_plane_url, pair.bob, "memory.set", {**pair.scope, **own, "proposed": True})

    listed = ok(control_plane_url, pair.bob, "memory.proposals", pair.scope)["proposals"]
    origins = {p["memory_key"]: (p["copied_from"], p["copy_rule"]) for p in listed}
    held = pair.copies()
    assert origins == {
        **{
            key: (row["from_namespace"], row["source_trace"].removeprefix("copy_rule:"))
            for key, row in held.items()
        },
        "own/note": ("", ""),
    }
    assert origins["share/a"] == origins["share/b"] == (pair.source, "shared@1")


def test_text_proposed_over_a_runs_proposal_names_no_source(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when `memory.proposals` names a source namespace or a rule for text a writer
    of the destination proposed at the key of a run's proposal."""
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    ran = pair.copies()["share/a"]
    other = {"agent": "-", "memory_key": "share/a", "value": "the writer's own text"}
    ok(control_plane_url, pair.bob, "memory.set", {**pair.scope, **other, "proposed": True})

    # The same row, still undecided, with the copy's lineage under the writer's name.
    row = pair.copies()["share/a"]
    assert {name: row[name] for name in ("memory_id", "status", "from_id", "from_namespace")} == {
        "memory_id": ran["memory_id"],
        "status": "proposed",
        "from_id": ran["from_id"],
        "from_namespace": pair.source,
    }
    assert (row["actor"], row["source_trace"]) == ("human:bob", "")
    assert row["content_sha256"] != ran["content_sha256"]
    listed = ok(control_plane_url, pair.bob, "memory.proposals", pair.scope)["proposals"]
    origins = {p["memory_key"]: (p["copied_from"], p["copy_rule"]) for p in listed}
    assert origins == {"share/a": ("", ""), "share/b": (pair.source, "shared@1")}


def test_the_owner_cannot_accept_what_the_rule_proposed_under_independent_review(
    control_plane_url: str, ch_client: Any
) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    require_independent_review(ch_client, pair.org, pair.team)
    r = pair.decide(pair.alice, "accept", "share/a")
    assert r.status_code == 200, r.text
    [result] = r.json()["results"]
    assert (r.json()["decided"], result["code"]) == (0, "not_independent")
    assert pair.copies()["share/a"]["status"] == "proposed"


def test_where_the_rule_is_off_the_owner_accepts_it_and_attests_nothing(
    control_plane_url: str, ch_client: Any
) -> None:
    """Fails when the owner, a person who administers the destination, cannot accept
    what their rule proposed where its review rule is off, or when that acceptance
    records them as its verifier or is not marked as their own."""
    pair = _proposed(control_plane_url, ch_client, "share/a")
    r = pair.decide(pair.alice, "accept", "share/a")
    assert r.status_code == 200, r.text
    [result] = r.json()["results"]
    assert (r.json()["decided"], result["self_accepted"]) == (1, True), r.text
    row = pair.copies()["share/a"]
    assert (row["status"], row["verified_by"]) == ("active", "")


def test_a_service_account_cannot_accept_it(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    robot = mint_test_token(
        org=pair.org, namespaces=[pair.team], roles=["admin"], subject="sa:reviewer"
    )
    r = pair.decide(robot, "accept", "share/a")
    assert decided_nothing_for_a_writer(r), r.text
    assert pair.copies()["share/a"]["status"] == "proposed"


def test_no_ordinary_write_serves_the_copy(control_plane_url: str, ch_client: Any) -> None:
    """The owner's own writes at the copy's key are refused while it is undecided."""
    pair = _proposed(control_plane_url, ch_client, "share/a")
    at = {**pair.scope, "agent": "-", "memory_key": "share/a"}
    before = pair.copies()["share/a"]
    for op, body in (
        ("memory.promote", {}),
        ("memory.set", {"value": _TEXTS[0]}),
        ("memory.update", {"value": "the owner's own text"}),
    ):
        r = post(control_plane_url, pair.alice, op, {**at, **body})
        # memory.update does not address a row that is not served.
        unchanged = r.status_code == 403 or r.json().get("updated") is False
        assert unchanged, f"{op}: {r.status_code} {r.text[:200]}"
    assert pair.copies()["share/a"] == before


def test_another_administrator_accepts_it_by_its_hash(
    control_plane_url: str, ch_client: Any
) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    wrong = {"memory_keys": ["share/a"], "decision": "accept"}
    r = post(
        control_plane_url,
        pair.bob,
        "memory.proposal_decide",
        {**pair.scope, **wrong, "approved_sha256": {"share/a": "f" * 64}},
    )
    assert r.status_code == 200 and r.json()["decided"] == 0, r.text
    assert pair.copies()["share/a"]["status"] == "proposed"
    pair.decided("accept", "share/a")
    row = pair.copies()["share/a"]
    assert (row["status"], row["requires_review"], row["verified_by"]) == (
        "active",
        0,
        "human:bob",
    )


def test_an_accepted_copy_keeps_its_origin(control_plane_url: str, ch_client: Any) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    before = pair.copies()["share/a"]
    pair.decided("accept", "share/a")
    after = pair.copies()["share/a"]
    kept = ("memory_id", "actor", "source_trace", "from_id", "from_namespace", "content_sha256")
    assert {name: after[name] for name in kept} == {name: before[name] for name in kept}
    assert (after["source_trace"], after["from_namespace"]) == ("copy_rule:shared@1", pair.source)
    # The next run counts it as copied and writes nothing.
    answer = pair.real()
    assert (answer["applied"], answer["already_copied"], answer["rows"]) == (0, 1, [])
    assert pair.copies()["share/a"] == after


def test_a_repeat_run_proposes_nothing(control_plane_url: str, ch_client: Any) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    held = pair.copies()
    answer = pair.real()
    assert (answer["applied"], answer["noop"], answer["pending"]) == (0, 2, 2)
    assert answer["reasons"] == {"pending": 2}
    assert pair.copies() == held


# ---------------------------------------------------------------- removed and rejected


def test_a_removed_copy_is_not_proposed_again(control_plane_url: str, ch_client: Any) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    pair.delete_copy("share/a")
    removed = pair.copies()["share/a"]
    assert removed["deleted"] == 1
    answer = pair.real()
    assert (answer["applied"], _outcomes(answer)) == (0, {"share/a": ("refused", "removed")})
    assert pair.copies()["share/a"] == removed


def test_a_rejected_copy_is_not_proposed_again(control_plane_url: str, ch_client: Any) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a")
    pair.decided("reject", "share/a")
    rejected = pair.copies()["share/a"]
    assert rejected["status"] == "rejected"
    answer = pair.real()
    assert (answer["applied"], _outcomes(answer)) == (0, {"share/a": ("refused", "rejected")})
    assert pair.copies()["share/a"] == rejected


def test_an_edited_source_is_proposed_again(control_plane_url: str, ch_client: Any) -> None:
    """Another text over a deleted copy is a new memory there; over a rejected copy it
    replaces the rejected row and keeps its id."""
    pair = _proposed(control_plane_url, ch_client, "share/gone", "share/no")
    pair.delete_copy("share/gone")
    pair.decided("reject", "share/no")
    before = pair.copies()
    edits = {
        "share/gone": pair.write("share/gone", "the rota changes every second friday"),
        "share/no": pair.write("share/no", "expenses are filed before the fifth"),
    }
    answer = pair.real()
    assert (answer["applied"], answer["refused"]) == (2, 0)
    after = pair.copies()
    for key, edit in edits.items():
        row = after[key]
        assert (row["status"], row["deleted"], row["actor"]) == ("proposed", 0, "human:alice")
        assert (row["content_sha256"], row["from_id"]) == (
            edit["content_sha256"],
            str(edit["memory_id"]),
        )
        assert row["version"] > before[key]["version"]
    assert after["share/gone"]["memory_id"] != before["share/gone"]["memory_id"]
    assert after["share/no"]["memory_id"] == before["share/no"]["memory_id"]


def test_an_edit_that_keeps_the_removed_text_stays_refused(
    control_plane_url: str, ch_client: Any
) -> None:
    """The deletion's refusal answers the insert of a value that contains the removed
    text, so the edit is reported `removed` and the tombstone stays the head."""
    pair = _proposed(control_plane_url, ch_client, "share/a")
    pair.delete_copy("share/a")
    removed = pair.copies()["share/a"]
    pair.write("share/a", f"{_TEXTS[0]}, and a sentence added after it")
    seen = pair.run().json()
    assert _outcomes(seen) == {"share/a": ("would_apply", "")}
    answer = pair.real()
    assert (answer["applied"], _outcomes(answer)) == (0, {"share/a": ("refused", "removed")})
    assert pair.copies()["share/a"] == removed


def test_a_source_that_stops_matching_keeps_its_copy_and_is_reported(
    control_plane_url: str, ch_client: Any
) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/kept", "share/untagged", "share/gone")
    pair.decided("accept", "share/kept", "share/untagged", "share/gone")
    held = pair.copies()
    pair.write("share/untagged", _TEXTS[1], tags=[])
    source = {"org": pair.org, "namespace": pair.source, "agent": "w"}
    assert ok(
        control_plane_url, pair.alice, "memory.delete", {**source, "memory_key": "share/gone"}
    )["tombstoned"]
    for answer in (pair.run().json(), pair.real()):
        assert (answer["matched"], answer["already_copied"], answer["noop"]) == (1, 1, 2)
        assert answer["reasons"] == {"stopped_matching": 2}
        assert [
            (r["memory_key"], r["status"], r["reason"], r["target_memory_id"])
            for r in answer["rows"]
        ] == [
            (key, "noop", "stopped_matching", held[key]["memory_id"])
            for key in ("share/gone", "share/untagged")
        ]
    assert pair.copies() == held
    wait_until(lambda: len(pair.audit("memory.copy_rule.run")) >= 3, description="the run rows")
    assert pair.audit("memory.copy_rule.run")[-1][1]["reasons"] == {"stopped_matching": 2}


# ---------------------------------------------------------------- rules and copies


def test_two_rules_over_one_source_in_either_order_leave_the_same_copies(
    control_plane_url: str, ch_client: Any
) -> None:
    """Both rules select `share/both`; each also selects one memory of its own. The
    copies are the same whichever rule runs first, and the second run reports the
    shared memory as pending."""
    left = {}
    for order in (("by-tag", "by-prefix"), ("by-prefix", "by-tag")):
        pair = _Run(control_plane_url, ch_client)
        pair.write("share/both", "the weekly review is on thursdays")
        pair.write("notes/tagged", "the tagged memory", tags=["share"])
        pair.write("share/plain", "the memory under the prefix", tags=[])
        pair.enable("by-tag", tags_all=["share"])
        pair.enable("by-prefix", key_prefix="share/")
        first = pair.real(rule_id=order[0])
        second = pair.real(rule_id=order[1])
        assert (first["applied"], second["applied"]) == (2, 1)
        assert _outcomes(second)["share/both"] == ("noop", "pending")
        left[order] = {
            key: (row["status"], row["content_sha256"], row["actor"], row["from_namespace"] != "")
            for key, row in pair.copies().items()
        }
        assert pair.copies()["share/both"]["source_trace"] == f"copy_rule:{order[0]}@1"
    one, other = left.values()
    assert one == other and sorted(one) == ["notes/tagged", "share/both", "share/plain"]


def test_a_rule_never_copies_a_copy(control_plane_url: str, ch_client: Any) -> None:
    """An accepted copy is a memory of the destination; a rule that reads the
    destination refuses it, so a copy never names a copy as its source."""
    pair = _proposed(control_plane_url, ch_client, "share/a")
    pair.decided("accept", "share/a")
    further = f"further-{pair.team}"
    carol = person(pair.org, [further, pair.team], "carol", "admin")
    scope = {"org": pair.org, "namespace": further}
    rule = {"rule_id": "onward", "from_namespace": pair.team, "enabled": True}
    ok(
        control_plane_url,
        carol,
        "memory.copy_rule.set",
        {**scope, **rule, "conditions": {"tags_all": ["share"]}},
    )
    body = {**scope, "rule_id": "onward", "dry_run": False, "revision": 1}
    answer = ok(control_plane_url, carol, "memory.copy_rule.run", body)
    assert (answer["matched"], answer["applied"]) == (1, 0)
    assert _outcomes(answer) == {"share/a": ("refused", "is_a_copy")}
    assert pair.copies(further) == {}


def _many(pair: _Run, count: int) -> None:
    """`count` source memories the rule selects, written in one call."""
    entries = [
        {"memory_key": f"share/{n:02d}", "value": f"shared fact number {n:02d}", "tags": ["share"]}
        for n in range(count)
    ]
    body = {"org": pair.org, "namespace": pair.source, "agent": "w", "entries": entries}
    ok(pair.base, pair.alice, "memory.bulk_set", body)


def test_a_rule_holds_at_most_25_undecided_proposals(
    control_plane_url: str, ch_client: Any
) -> None:
    pair = _Run(control_plane_url, ch_client)
    _many(pair, 30)
    pair.enable()
    first = pair.real()
    assert (first["matched"], first["applied"], first["noop"]) == (30, 25, 5)
    assert first["reasons"] == {"deferred": 5}
    held = pair.copies()
    assert sorted(held) == [f"share/{n:02d}" for n in range(25)]
    again = pair.real()
    assert (again["applied"], again["pending"]) == (0, 25)
    assert again["reasons"] == {"pending": 25, "deferred": 5}
    assert pair.copies() == held
    # Two decisions make room for two of the deferred, in candidate order.
    pair.decided("reject", "share/00", "share/01")
    third = pair.real()
    assert (third["applied"], third["pending"]) == (2, 23)
    assert third["reasons"] == {"rejected": 2, "pending": 23, "deferred": 3}
    now = pair.copies()
    assert sorted(now) == [f"share/{n:02d}" for n in range(27)]
    assert sum(row["status"] == "proposed" for row in now.values()) == 25


def test_two_runs_of_one_rule_at_once_copy_each_source_once(
    control_plane_url: str, ch_client: Any
) -> None:
    """Two runs of one rule start together over 45 candidates. One holds the rule's
    claim; the other is refused with 503 and writes nothing, or runs after the first
    ended. Each source has one copy row, the rule holds at most 25 undecided proposals,
    and every row a run answered `applied` exists under the id it named."""
    pair = _Run(control_plane_url, ch_client)
    _many(pair, 45)
    pair.enable()
    answers: list[httpx.Response] = []
    start = threading.Barrier(2)

    def one() -> None:
        start.wait()
        answers.append(pair.run(dry_run=False, revision=1, limit=1000))

    threads = [threading.Thread(target=one) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    codes = sorted(r.status_code for r in answers)
    assert codes in ([200, 200], [200, 503]), [r.text[:200] for r in answers]
    ran = [r for r in answers if r.status_code == 200]
    for refused in (r for r in answers if r.status_code == 503):
        assert refused.json()["detail"]["code"] == "OVERLOADED", refused.text
    held = pair.copies()
    assert 0 < len(held) <= 25
    assert all(row["status"] == "proposed" and row["deleted"] == 0 for row in held.values())
    scope = {"org": pair.org, "ns": pair.team}
    assert {int(r[1]) for r in ch_client.query(_IDS, parameters=scope).result_rows} == {1}
    applied = [row for r in ran for row in r.json()["rows"] if row["status"] == "applied"]
    assert len(applied) == len({row["memory_key"] for row in applied}) == len(held)
    for row in applied:
        assert held[row["memory_key"]]["memory_id"] == row["target_memory_id"]


# ---------------------------------------------------------------- access and erasure


def test_a_revoked_source_grant_stops_the_run(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The source is checked on every call. The owner here holds the source through a
    grant alone; once it is revoked the run is refused and writes nothing."""
    pair = _Run(control_plane_url, ch_client)
    pair.alice = person(pair.org, [pair.team], "alice", "admin")
    writer = person(pair.org, [pair.source], "wendy")
    source = {"org": pair.org, "namespace": pair.source}
    body = {"agent": "w", "memory_key": "share/roster", "tags": ["share"]}
    ok(
        control_plane_url,
        writer,
        "memory.set",
        {**source, **body, "value": "the roster is out on thursdays"},
    )
    admin = mint_test_token(org=pair.org, namespaces=["*"], roles=["org_admin"], subject="boss")
    registered = {**source, "owner_email": "boss", "visibility": "public"}
    ok(control_plane_url, admin, "namespace.register", {**registered, "join_policy": "approval"})
    ok(control_plane_url, admin, "grants.create", {**source, "subject": "alice", "role": "viewer"})
    acl_change_adopted()
    pair.enable()
    assert pair.run().json()["would_apply"] == 1

    assert ok(control_plane_url, admin, "grants.revoke", {**source, "subject": "alice"})["revoked"]
    acl_change_adopted()
    r = pair.run(dry_run=False, revision=1)
    assert (r.status_code, r.json()["detail"]["code"]) == (403, "AUTH_INSUFFICIENT"), r.text
    assert pair.copies() == {}


@pytest.mark.slow
def test_a_source_erasure_leaves_the_copy(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A copy is a row of the destination: an erasure of the source namespace removes
    the source memory and the rule that read it, and leaves the copy."""
    pair = _proposed(control_plane_url, ch_client, "share/a")
    pair.decided("accept", "share/a")
    held = pair.copies()
    admin = mint_test_token(org=pair.org, namespaces=["*"], roles=["org_admin", "admin", "writer"])
    request = {"scope_type": "namespace", "scope_value": pair.source, "requester": "sa:ops"}
    result = ok(control_plane_url, admin, "erasure.request", {"org": pair.org, **request})
    assert result["status"] == "completed", result
    assert pair.copies() == held
    assert ok(control_plane_url, pair.alice, "memory.copy_rule.list", pair.scope)["rules"] == []


# ---------------------------------------------------------------- the record and the reversal


def test_the_run_row_holds_revision_actor_counts_and_receipts(
    control_plane_url: str, ch_client: Any
) -> None:
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    held = pair.copies()
    wait_until(lambda: len(pair.audit("memory.copy_rule.run")) >= 1, description="the run row")
    # Read by the owner, who reads the rule's source and so the row's counts of it.
    listed = ok(
        control_plane_url,
        pair.alice,
        "audit.list",
        {**pair.scope, "event_type": "memory.copy_rule.run"},
    )
    [row] = [r for r in listed["rows"] if r["event_type"] == "memory.copy_rule.run"]
    subject = row["subject"] if isinstance(row["subject"], dict) else json.loads(row["subject"])
    assert row["actor"] == "alice"
    assert {k: v for k, v in subject.items() if k not in ("conditions_sha256", "applied_rows")} == {
        "rule_id": "shared",
        "revision": 1,
        "from_namespace": pair.source,
        "dry_run": False,
        "matched": 2,
        "would_apply": 0,
        "applied": 2,
        "failed": 0,
        "noop": 0,
        "refused": 0,
        "already_copied": 0,
        "pending": 0,
        "truncated": False,
        "reasons": {},
        # The owner ran it by hand, on their own authority.
        "trigger": "manual",
        "executed_as": "copy_rule:shared@1",
        "authorized_by": "alice",
    }
    assert subject["applied_rows"] == [
        {
            "memory_key": key,
            "target_memory_id": held[key]["memory_id"],
            "content_sha256": held[key]["content_sha256"],
        }
        for key in ("share/a", "share/b")
    ]
    # Each proposal also has the copy's own row, which names the rule and its revision.
    copied = pair.audit("memory.copy_to")
    assert [(actor, s["memory_key"], s["proposed"], s["copy_rule"]) for actor, s in copied] == [
        ("alice", "share/a", True, "shared@1"),
        ("alice", "share/b", True, "shared@1"),
    ]
    assert {s["to_memory_id"] for _, s in copied} == {row["memory_id"] for row in held.values()}
    assert {(s["trigger"], s["executed_as"], s["authorized_by"]) for _, s in copied} == {
        ("manual", "copy_rule:shared@1", "alice")
    }


def test_reversal_by_origin_deletes_one_revisions_copies(
    control_plane_url: str, ch_client: Any
) -> None:
    """`memory.apply` with the origin as its filter deletes what revision 1 copied and
    leaves the copy of revision 2 and a row the team wrote."""
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    pair.write("later/c", "a memory the second revision selects", tags=["later"])
    assert pair.enable(tags_any=["share", "later"]) == 2
    assert pair.real(revision=2)["applied"] == 1
    own = {"agent": "-", "memory_key": "team/own", "value": "a row the team wrote itself"}
    ok(control_plane_url, pair.bob, "memory.set", {**pair.scope, **own})
    apply = {
        "agent": "-",
        "action": "delete",
        "reason": "undo what revision 1 of the rule copied",
        "target": {"filter": {"source_trace": "copy_rule:shared@1"}},
        "limit": 100,
    }
    seen = ok(control_plane_url, pair.bob, "memory.apply", {**pair.scope, **apply})
    assert sorted(r["memory_key"] for r in seen["rows"] if r["status"] == "would_apply") == [
        "share/a",
        "share/b",
    ]
    # The write names the rows the preview showed, each at the version it showed.
    rows = [
        {"memory_key": r["memory_key"], "version": r["version_text"]}
        for r in seen["rows"]
        if r["status"] == "would_apply"
    ]
    reviewed = {k: v for k, v in apply.items() if k != "limit"} | {"target": {"rows": rows}}
    done = ok(
        control_plane_url, pair.bob, "memory.apply", {**pair.scope, **reviewed, "dry_run": False}
    )
    assert sorted(r["memory_key"] for r in done["rows"] if r["status"] == "applied") == [
        "share/a",
        "share/b",
    ]
    assert {key: row["deleted"] for key, row in pair.copies().items()} == {
        "share/a": 1,
        "share/b": 1,
        "later/c": 0,
        "team/own": 0,
    }
    # The deleted values are not proposed again.
    answer = pair.real(revision=2)
    assert answer["applied"] == 0
    assert {k: v for k, v in _outcomes(answer).items() if k != "later/c"} == {
        "share/a": ("refused", "removed"),
        "share/b": ("refused", "removed"),
    }


def test_the_flow_runs_through_loom_call(
    control_plane_url: str,
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The typed command previews and prints the revision; `loom call` and the typed
    command with `--apply` run the rule."""
    from loom import cli

    pair = _Run(control_plane_url, ch_client)
    pair.write("share/a", "backups are verified each morning")
    pair.enable()
    monkeypatch.setenv("LOOM_API_KEY", pair.alice)
    scope = ["--org", pair.org, "--namespace", pair.team, "--server", control_plane_url]
    capsys.readouterr()
    assert cli.main(["copy-rule", "run", "shared", *scope]) == 0
    printed = capsys.readouterr().out
    assert "revision 1" in printed and "would_apply 1" in printed and "--revision 1" in printed
    assert pair.copies() == {}

    run = ["call", "memory.copy_rule.run", "rule_id=shared", "dry_run:=false", "revision:=1"]
    assert cli.main([*run, *scope]) == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["dry_run"], out["applied"]) == (False, 1)
    assert pair.copies()["share/a"]["status"] == "proposed"

    pair.write("share/b", "the staging database is refreshed weekly")
    assert cli.main(["copy-rule", "run", "shared", "--apply", "--revision", "1", *scope]) == 0
    printed = capsys.readouterr().out
    assert "applied 1" in printed and "  applied: share/b" in printed
    assert sorted(pair.copies()) == ["share/a", "share/b"]


# What a run's audit row counts of the rule's source namespace, and what it records of
# the destination.
_SOURCE_COUNTS = (
    "matched",
    "would_apply",
    "noop",
    "refused",
    "already_copied",
    "truncated",
    "reasons",
)
_DESTINATION = (
    "rule_id",
    "revision",
    "conditions_sha256",
    "from_namespace",
    "dry_run",
    "applied",
    "failed",
    "pending",
    "applied_rows",
    "trigger",
    "executed_as",
    "authorized_by",
)


def _run_subjects(rows: list[dict[str, Any]], field: str = "subject") -> list[dict[str, Any]]:
    """The subjects of the copy rule run rows among `rows` of an answer."""
    return [json.loads(r[field]) for r in rows if r.get("event_type") == "memory.copy_rule.run"]


def _withheld(stored: dict[str, Any]) -> dict[str, Any]:
    """`stored` as a reader of the destination alone gets it."""
    return {**{name: stored[name] for name in _DESTINATION}, "source_counts": "withheld"}


def _run_recorded(control_plane_url: str, ch_client: Any) -> tuple[_Run, dict[str, Any]]:
    """A pair after one run that proposed two memories, and the run's stored subject.
    `alice` reads both namespaces and owns the rule; `bob` administers the destination
    and does not read the source."""
    pair = _proposed(control_plane_url, ch_client, "share/a", "share/b")
    wait_until(lambda: len(pair.audit("memory.copy_rule.run")) >= 1, description="the run row")
    [(_, stored)] = pair.audit("memory.copy_rule.run")
    assert (stored["matched"], stored["applied"], stored["reasons"]) == (2, 2, {})
    assert set(stored) == {*_SOURCE_COUNTS, *_DESTINATION}
    return pair, stored


def test_a_destination_reader_without_the_source_reads_no_source_counts_in_audit_list(
    control_plane_url: str, ch_client: Any
) -> None:
    pair, stored = _run_recorded(control_plane_url, ch_client)
    ask = {**pair.scope, "event_type": "memory.copy_rule.run"}
    # The owner reads the source: the row is whole, with no mark added.
    [whole] = _run_subjects(ok(control_plane_url, pair.alice, "audit.list", ask)["rows"])
    assert whole == stored
    # Another administrator of the destination reads what was written into it.
    [scoped] = _run_subjects(ok(control_plane_url, pair.bob, "audit.list", ask)["rows"])
    assert scoped == _withheld(stored)
    assert not set(_SOURCE_COUNTS) & set(scoped)
    assert [r["memory_key"] for r in scoped["applied_rows"]] == ["share/a", "share/b"]
    # A call that asks for the subject without the event type gets the same.
    only = ok(control_plane_url, pair.bob, "audit.list", {**ask, "fields": ["subject"]})
    assert [json.loads(r["subject"]) for r in only["rows"]] == [scoped]
    assert all("event_type" not in r for r in only["rows"])
    # The stored row is not changed by a read.
    assert pair.audit("memory.copy_rule.run") == [("alice", stored)]


def test_an_export_of_the_destination_withholds_source_counts_from_a_non_reader(
    control_plane_url: str, ch_client: Any
) -> None:
    pair, stored = _run_recorded(control_plane_url, ch_client)
    ask = {"org": pair.org, "scope_type": "namespace", "scope_value": pair.team, "requester": "t"}
    exported = ok(control_plane_url, pair.bob, "erasure.export", ask)["audit_log"]["rows"]
    assert _run_subjects(exported) == [_withheld(stored)]
    # The owner administers the destination and reads the source.
    exported = ok(control_plane_url, pair.alice, "erasure.export", ask)["audit_log"]["rows"]
    assert _run_subjects(exported) == [stored]


def test_a_snapshot_of_the_destination_withholds_source_counts(
    control_plane_url: str, ch_client: Any
) -> None:
    pair, stored = _run_recorded(control_plane_url, ch_client)
    # The payload is a file read later by people no scope check saw: the owner, who
    # reads the source, gets the tail without its counts too.
    for token in (pair.alice, pair.bob):
        tail = ok(control_plane_url, token, "namespace.snapshot", pair.scope)["audit_tail"]
        assert _run_subjects(tail, "subject_json") == [_withheld(stored)]
