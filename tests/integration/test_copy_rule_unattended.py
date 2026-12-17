"""A service account's run of a scheduled copy rule, against a running server and real
rows: the run is made on the owner's consent and standing, proposes under the owner's
name, records one row, and answers the account only what its own reach of the source
allows.

Every test builds a fresh org whose owner holds the grants a consent needs, saves the
rule, previews it and consents to a schedule. The requester is a service account's
token with writer on the destination. A schedule is stored only by a server that
requires sign-in, so the file skips elsewhere.

Skips without LOOM_BASE_URL (tests/integration/conftest.py).
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from tests.integration._eventually import acl_change_adopted, overrides_adopted_sync, wait_until
from tests.integration._resources import require_independent_review
from tests.integration.test_copy_rule_run import _AUDIT, _COPIES, _IDS
from tests.integration.test_copy_rules_stored import (
    _RUN,
    _insert,
    _Rule,
    ok,
    person,
    post,
    store_runs,
    utc,
)

RUN = "memory.copy_rule.run"
_WITHHELD = (
    "matched",
    "would_apply",
    "noop",
    "refused",
    "already_copied",
    "truncated",
    "reasons",
)
# Unrelated sentences: two sources that say nearly the same are flagged as duplicates,
# and a rule does not copy a memory that is not served.
_TEXTS = (
    "the staging cluster drains before a deploy",
    "invoices close on the last business day of the month",
    "the legacy importer runs every sunday night",
)


class _Scheduled(_Rule):
    """`_Rule` whose owner holds the grants a consent needs, with one source memory for
    each of `keys` under the rule's prefix, previewed and, unless `consent` is false,
    scheduled every 24 hours. `robot` is a service account that writes the destination
    and does not read the source, `reader` one that reads the source too, `bob`
    another person who administers the destination, and `wendy` the person who writes
    the source."""

    def __init__(
        self, base: str, ch: Any, mint: Any, *keys: str, consent: bool = True, handle: str = ""
    ) -> None:
        super().__init__(base, ch, granted=True, handle=handle)
        self.robot = mint(
            org=self.org, namespaces=[self.team], roles=["writer"], subject="sa:scheduler"
        )
        self.reader = mint(
            org=self.org, namespaces=[self.team, self.source], roles=["writer"], subject="sa:reader"
        )
        self.bob = person(self.org, [self.team], "bob", "admin")
        # The owner's grant on the source is a viewer's, and bounds her token there.
        self.wendy = person(self.org, [self.source], "wendy")
        self.wrote = {key: self.write(key, text) for key, text in zip(keys, _TEXTS, strict=False)}
        seen = ok(base, self.alice, RUN, {**self.scope, "rule_id": "runbooks"})
        assert seen["would_apply"] == len(keys), seen
        if consent:
            self.consented()

    def write(self, key: str, value: str, **over: Any) -> dict[str, Any]:
        body = {"org": self.org, "namespace": self.source, "agent": "w"}
        return ok(
            self.base, self.wendy, "memory.set", {**body, "memory_key": key, "value": value, **over}
        )

    def many(self, count: int, start: int = 0) -> None:
        """`count` source memories the rule selects, written in one call."""
        entries = [
            {"memory_key": f"runbook/{n:04d}", "value": f"shared fact number {n:04d}"}
            for n in range(start, start + count)
        ]
        body = {"org": self.org, "namespace": self.source, "agent": "w", "entries": entries}
        ok(self.base, self.wendy, "memory.bulk_set", body)

    def request(self, token: str | None = None, **over: Any) -> httpx.Response:
        body = {**self.scope, "rule_id": "runbooks", "dry_run": False, **over}
        return post(self.base, token or self.robot, RUN, body)

    def ran(self, token: str | None = None, **over: Any) -> dict[str, Any]:
        r = self.request(token, **over)
        assert r.status_code == 200, r.text
        return dict(r.json())

    def copies(self) -> dict[str, dict[str, Any]]:
        """What the destination holds at the copy identity, deleted rows included."""
        scope = {"org": self.org, "ns": self.team}
        rows = self.ch.query(_COPIES, parameters=scope).named_results()
        return {str(row["memory_key"]): dict(row) for row in rows}

    def runs(self) -> list[dict[str, Any]]:
        """The rule's stored run: one row, or none."""
        scope = {"org": self.org, "ns": self.team, "rule": "runbooks"}
        return [dict(row) for row in self.ch.query(_RUN, parameters=scope).named_results()]

    def audit(self, kind: str) -> list[tuple[str, dict[str, Any]]]:
        scope = {"org": self.org, "ns": self.team, "kind": kind}
        rows = self.ch.query(_AUDIT, parameters=scope).result_rows
        return [(str(actor), json.loads(subject)) for _, actor, subject in rows]

    def run_rows(self) -> list[tuple[str, dict[str, Any]]]:
        """The audit rows of the runs that wrote, once the newest has landed."""
        wait_until(
            lambda: any(not s["dry_run"] for _, s in self.audit(RUN)), description="the run row"
        )
        return [(actor, s) for actor, s in self.audit(RUN) if not s["dry_run"]]

    def decide(self, token: str, decision: str, key: str) -> httpx.Response:
        held = self.copies()[key]
        read = {"org": self.org, "memory_id": held["memory_id"]}
        sha = str(ok(self.base, self.bob, "memory.get_by_id", read)["content_sha256"])
        body = {"memory_keys": [key], "decision": decision, "approved_sha256": {key: sha}}
        return post(self.base, token, "memory.proposal_decide", {**self.scope, **body})

    def backdated(self, days: int = 3) -> None:
        """The rule as one created and consented to `days` ago, stored as its newest
        row, so a run row moved back by less than that is still the rule's own."""
        row = self.stored()
        times = {name: utc(row[name]) for name in ("created_at", "updated_at")}
        back = utc(row["created_at"]) - timedelta(days=days)
        moved = {"created_at": back, "schedule_consented_at": back, "version": row["version"] + 1}
        _insert(self.ch, "loom.memory_copy_rules", {**row, **times, **moved})

    def due_again(self) -> None:
        """Move the rule's run row 25 hours back through the store: the rule is due."""
        [row] = self.runs()
        back = timedelta(hours=25)
        moved = {
            "started_at": utc(row["started_at"]) - back,
            "finished_at": utc(row["finished_at"]) - back,
            "version": row["version"] + 1,
        }
        store_runs(self.ch, [{**row, **moved}])


def _detail(r: httpx.Response, status: int, code: str) -> dict[str, Any]:
    assert (r.status_code, r.json()["detail"]["code"]) == (status, code), r.text
    return dict(r.json()["detail"])


# ---------------------------------------------------------------- what a run writes


def test_a_service_account_runs_a_scheduled_rule_and_the_proposals_name_the_owner(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    keys = ("runbook/deploys", "runbook/pager")
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, *keys)
    answer = rule.ran()
    assert (answer["outcome"], answer["applied"], answer["dry_run"]) == ("ran", 2, False)
    held = rule.copies()
    assert sorted(held) == list(keys)
    for key, row in held.items():
        source = rule.wrote[key]
        assert {k: v for k, v in row.items() if k != "version"} == {
            "memory_key": key,
            "memory_id": row["memory_id"],
            "status": "proposed",
            "requires_review": 1,
            # The person who authorized the rule, not the account that asked.
            "actor": "human:alice",
            "source_class": "imported",
            "source_trace": "copy_rule:runbooks@1",
            "verified_by": "",
            "user_id": "-",
            "session_id": "-",
            "from_id": str(source["memory_id"]),
            "from_namespace": rule.source,
            "content_sha256": source["content_sha256"],
            "deleted": 0,
        }
    # One run row, whole.
    [stored] = rule.runs()
    times = {name: stored.pop(name) for name in ("started_at", "finished_at")}
    assert times["started_at"] <= times["finished_at"]
    assert stored == {
        "org": rule.org,
        "namespace": rule.team,
        "rule_id": "runbooks",
        "from_namespace": rule.source,
        "revision": 1,
        "trigger": "request",
        "outcome": "ran",
        "reason": "",
        "applied": 2,
        "failed": 0,
        "pending": 2,
        "version": stored["version"],
    }
    listed = rule.listed()
    assert (listed["last_run"]["outcome"], listed["last_run"]["trigger"]) == ("ran", "request")
    assert utc(listed["next_due"]) == utc(times["started_at"]) + timedelta(hours=24)
    # The audit rows are the account's, and name the rule's trace and its owner.
    [(actor, subject)] = rule.run_rows()
    named = ("trigger", "executed_as", "authorized_by")
    assert actor == "sa:scheduler"
    assert tuple(subject[name] for name in named) == ("request", "copy_rule:runbooks@1", "alice")
    wait_until(lambda: len(rule.audit("memory.copy_to")) >= 2, description="the copy rows")
    copied = rule.audit("memory.copy_to")
    assert sorted(s["memory_key"] for _, s in copied) == list(keys)
    for actor, one in copied:
        assert actor == "sa:scheduler"
        assert tuple(one[name] for name in named) == ("request", "copy_rule:runbooks@1", "alice")


def test_the_owner_cannot_accept_what_the_run_proposed_and_a_reviewer_can(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    assert rule.ran()["applied"] == 1
    # The owner administers the destination by a grant, so only the independence rule,
    # which the destination requires, refuses her accept.
    require_independent_review(ch_client, rule.org, rule.team)
    boss = person(rule.org, ["*"], "boss", "org_admin")
    grant = {**rule.scope, "subject": "alice", "role": "admin"}
    ok(control_plane_url, boss, "grants.create", grant)
    acl_change_adopted()
    owner = person(rule.org, [rule.team, rule.source], "alice", "admin")
    r = rule.decide(owner, "accept", "runbook/deploys")
    assert r.status_code == 200, r.text
    [result] = r.json()["results"]
    assert (r.json()["decided"], result["code"]) == (0, "not_independent")
    assert rule.copies()["runbook/deploys"]["status"] == "proposed"
    r = rule.decide(rule.bob, "accept", "runbook/deploys")
    assert r.status_code == 200 and r.json()["decided"] == 1, r.text
    row = rule.copies()["runbook/deploys"]
    assert (row["status"], row["verified_by"], row["actor"]) == (
        "active",
        "human:bob",
        "human:alice",
    )


def test_a_row_the_owner_may_not_copy_is_refused_with_its_code_and_the_rest_are_proposed(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    rule.write("runbook/secret", "the vault unseals with the third key", sensitivity="high")
    answer = rule.ran(rule.reader)
    assert (answer["outcome"], answer["matched"], answer["applied"], answer["refused"]) == (
        "ran",
        2,
        1,
        1,
    )
    assert {row["memory_key"]: (row["status"], row["reason"]) for row in answer["rows"]} == {
        "runbook/deploys": ("applied", ""),
        "runbook/secret": ("refused", "sensitive"),
    }
    assert sorted(rule.copies()) == ["runbook/deploys"]


def test_a_requested_run_proposes_under_the_postgres_authority(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The proposal a requested run writes where Postgres holds live memory, read back
    through the operations a reviewer uses: it waits for a decision, names the owner and
    the rule's revision, and holds the source's content."""
    with httpx.Client(base_url=control_plane_url, timeout=10.0) as c:
        if c.get("/v1/health").json().get("storage_authority") != "postgres":
            pytest.skip("the server under test is not of the Postgres authority")
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    answer = rule.ran()
    assert (answer["outcome"], answer["applied"], answer["failed"]) == ("ran", 1, 0)
    [written] = answer["rows"]
    source = rule.wrote["runbook/deploys"]
    [proposal] = ok(control_plane_url, rule.bob, "memory.proposals", rule.scope)["proposals"]
    named = ("memory_key", "memory_id", "actor", "copied_from", "copy_rule", "content_sha256")
    assert {name: proposal[name] for name in named} == {
        "memory_key": "runbook/deploys",
        "memory_id": written["target_memory_id"],
        # The person who authorized the rule, not the account that asked.
        "actor": "human:alice",
        "copied_from": rule.source,
        "copy_rule": "runbooks@1",
        "content_sha256": source["content_sha256"],
    }
    read = {"org": rule.org, "memory_id": written["target_memory_id"]}
    held = ok(control_plane_url, rule.bob, "memory.get_by_id", read)
    kept = ("found", "namespace", "memory_key", "actor", "source_class", "verified_by")
    assert {name: held[name] for name in (*kept, "content_sha256")} == {
        "found": True,
        "namespace": rule.team,
        "memory_key": "runbook/deploys",
        "actor": "human:alice",
        "source_class": "imported",
        "verified_by": "",
        "content_sha256": source["content_sha256"],
    }
    [stored] = rule.runs()
    assert (stored["outcome"], stored["trigger"], stored["applied"], stored["pending"]) == (
        "ran",
        "request",
        1,
        1,
    )


# ---------------------------------------------------------------- when a run is refused


def test_a_rule_without_a_live_schedule_refuses_a_service_account(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(
        control_plane_url, ch_client, mint_test_token, "runbook/deploys", consent=False
    )
    words = (
        "copy rule 'runbooks' has no live schedule: its owner consents to one before a "
        "service account runs it"
    )

    def refused() -> None:
        detail = _detail(rule.request(), 403, "AUTH_INSUFFICIENT")
        assert detail["message"] == words

    refused()  # never scheduled
    rule.consented()
    rule.saved(enabled=False)
    refused()  # paused
    rule.body = {**rule.body, "conditions": {"key_prefix": "runbook/d"}}
    assert rule.saved()["rule"]["revision"] == 2
    refused()  # the schedule was consented to for revision 1; the rule is at 2
    assert (rule.runs(), rule.copies()) == ([], {})
    # The same rule runs once its owner consents to the revision it is at.
    rule.consented(revision=2)
    assert rule.ran()["applied"] == 1
    assert len(rule.runs()) == 1


def test_a_request_before_the_rule_is_due_is_refused_with_the_next_due_time(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    assert rule.ran()["applied"] == 1
    [first] = rule.runs()
    held = rule.copies()
    rule.write("runbook/pager", _TEXTS[1])
    detail = _detail(rule.request(), 409, "PRECONDITION_FAILED")
    due = utc(first["started_at"]) + timedelta(hours=24)
    assert utc(detail["next_due"]) == due
    assert detail["message"] == f"copy rule 'runbooks' is not due before {detail['next_due']}"
    # Nothing ran and the run row is the one stored before.
    assert (rule.runs(), rule.copies()) == ([first], held)
    # A revision the rule is not at is refused first, as for its owner.
    stale = _detail(rule.request(revision=7), 409, "PRECONDITION_FAILED")
    assert stale["message"] == "the rule changed: preview revision 1 and run that"


def test_a_person_who_is_not_the_owner_is_still_refused(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """A schedule opens a run to a service account, never to another person. The
    owner's own run of a scheduled rule needs its revision and writes no run row."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    carol = person(rule.org, [rule.team, rule.source], "carol", "admin")
    for sent in ({}, {"revision": 1}):
        detail = _detail(rule.request(carol, **sent), 403, "AUTH_INSUFFICIENT")
        assert detail["message"] == "only its owner runs a copy rule"
    _detail(rule.request(rule.alice), 422, "VALIDATION_FAILED")
    assert (rule.runs(), rule.copies()) == ([], {})
    manual = rule.ran(rule.alice, revision=1)
    assert (manual["applied"], manual["outcome"], manual["source_counts"]) == (1, None, "served")
    assert rule.runs() == []
    [(actor, subject)] = rule.run_rows()
    assert (actor, subject["trigger"]) == ("alice", "manual")
    # The state a run stopped after its writes and before its row leaves: proposals
    # in the destination and no run row. The next run finds them and writes none twice.
    before = rule.copies()
    again = rule.ran(rule.reader)
    assert (again["outcome"], again["applied"], again["reasons"]) == ("ran", 0, {"pending": 1})
    assert rule.copies() == before
    [stored] = rule.runs()
    assert (stored["applied"], stored["pending"]) == (0, 1)


def test_the_switch_off_refuses_a_request_and_the_list_says_so(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The switch is the deployment's, so a requested run another test makes while it is
    off is refused too: the test clears it whatever happens, and the file runs with no
    other worker beside it."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    operator = mint_test_token(org="*", roles=["platform_admin"], subject="copy-rule-operator")
    listing = {**rule.scope, "rule_id": "runbooks"}

    def switch(body: dict[str, Any]) -> None:
        r = httpx.post(
            f"{control_plane_url}/v1/admin/settings.set",
            json={"name": "copy_rule_runs_enabled", **body},
            headers={"Authorization": f"Bearer {operator}"},
            timeout=30.0,
        )
        assert r.status_code == 200, r.text
        overrides_adopted_sync()

    assert ok(control_plane_url, rule.robot, "memory.copy_rule.list", listing)[
        "unattended_runs_enabled"
    ]
    switch({"value": False})
    try:
        detail = _detail(rule.request(), 409, "PRECONDITION_FAILED")
        assert detail["message"] == (
            "scheduled and requested runs of copy rules are turned off on this deployment"
        )
        listed = ok(control_plane_url, rule.robot, "memory.copy_rule.list", listing)
        assert listed["unattended_runs_enabled"] is False
        # A consent is still stored while runs are off.
        assert rule.consented(hours=48)["every_hours"] == 48
        assert (rule.runs(), rule.copies()) == ([], {})
    finally:
        switch({"clear": True})
    assert rule.ran()["applied"] == 1


# ---------------------------------------------------------------- the owner's standing


def test_an_owner_who_lost_the_source_grant_stops_the_run(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The owner's token still names the source: a run reads with the owner's grants,
    read at the run, and never with what a token of theirs once claimed."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    boss = person(rule.org, ["*"], "boss", "org_admin")
    source = {"org": rule.org, "namespace": rule.source}
    assert ok(control_plane_url, boss, "grants.revoke", {**source, "subject": "alice"})["revoked"]
    acl_change_adopted()
    answer = rule.ran(rule.reader)
    assert (answer["outcome"], answer["reason"]) == ("refused", "owner_lost_access")
    assert (answer["matched"], answer["applied"], answer["rows"]) == (0, 0, [])
    assert rule.copies() == {}
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["applied"], stored["pending"]) == (
        "refused",
        "owner_lost_access",
        0,
        0,
    )


def test_a_grant_held_under_another_spelling_keeps_the_rule_running(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The owner signs in by an email and holds the grants under the login handle the
    directory ties to it: the run finds them under either spelling."""
    handle = f"alice-{uuid.uuid4().hex[:6]}"
    rule = _Scheduled(
        control_plane_url, ch_client, mint_test_token, "runbook/deploys", handle=handle
    )
    answer = rule.ran()
    assert (answer["outcome"], answer["applied"]) == ("ran", 1)
    assert rule.copies()["runbook/deploys"]["actor"] == f"human:{rule.owner}"


def test_an_owner_revoked_after_the_consent_stops_the_run(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    handle = f"alice-{uuid.uuid4().hex[:6]}"
    rule = _Scheduled(
        control_plane_url, ch_client, mint_test_token, "runbook/deploys", handle=handle
    )
    # The handle is this test's own, and the row lapses by itself.
    lapses = datetime.now(UTC) + timedelta(minutes=10)
    _insert(
        ch_client, "loom.revoked_tokens", {"jti": handle, "expires_at": lapses, "revoked_by": "it"}
    )
    answer = rule.ran(rule.reader)
    assert (answer["outcome"], answer["reason"], answer["applied"]) == (
        "refused",
        "owner_revoked",
        0,
    )
    assert rule.copies() == {}
    assert [(row["outcome"], row["reason"]) for row in rule.runs()] == [
        ("refused", "owner_revoked")
    ]


def test_a_deactivated_owner_stops_the_run(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The directory deactivates the owner after the consent. Her grants and her token
    are as they were: the directory row alone ends her standing."""
    from server.auth import scim
    from server.settings import settings

    handle = f"alice-{uuid.uuid4().hex[:6]}"
    rule = _Scheduled(
        control_plane_url, ch_client, mint_test_token, "runbook/deploys", handle=handle
    )
    now = datetime.now(UTC).replace(tzinfo=None)
    _insert(
        ch_client,
        scim.TABLE,
        {
            "id": scim.user_id(rule.owner),
            "user_name": rule.owner,
            "email": rule.owner,
            "emails": "[]",
            "active": 0,
            "deleted": 0,
            "created_at": now,
            "updated_at": now,
            "version": time.time_ns(),
        },
    )
    # A process keeps what it read of a person for the life of its grant cache.
    time.sleep(settings.grant_cache_ttl_seconds + 1.0)
    answer = rule.ran(rule.reader)
    assert (answer["outcome"], answer["reason"], answer["applied"], answer["rows"]) == (
        "refused",
        "owner_revoked",
        0,
        [],
    )
    assert rule.copies() == {}
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["applied"], stored["pending"]) == (
        "refused",
        "owner_revoked",
        0,
        0,
    )


def test_a_source_made_restricted_after_the_consent_is_never_read(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The source's directory row says `restricted` after the consent. The owner's
    grants on it are as they were: the run is refused before any of its memories is
    read, so the destination holds no copy."""
    from server.identity.app import namespace_classification

    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    scope = {"org": rule.org, "namespace": rule.source}
    [row] = ch_client.query(
        "SELECT * FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {namespace:String}",
        parameters=scope,
    ).named_results()
    later = datetime.now(UTC).replace(microsecond=0, tzinfo=None) + timedelta(seconds=1)
    _insert(
        ch_client,
        "loom.namespaces",
        {**row, "classification": "restricted", "updated_at": later},
    )
    # A process keeps an org's restricted set for this long.
    time.sleep(namespace_classification._TTL_S + 1.0)
    # The account that asked does not read the source: the answer says no reason.
    answer = rule.ran()
    assert (answer["outcome"], answer["reason"], answer["applied"], answer["rows"]) == (
        "refused",
        None,
        0,
        [],
    )
    assert rule.copies() == {}
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["applied"], stored["pending"]) == (
        "refused",
        "restricted",
        0,
        0,
    )


# ---------------------------------------------------------------- what the answer shows


def test_a_requester_who_does_not_read_the_source_gets_applied_rows_only(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    rule.write("runbook/secret", "the vault unseals with the third key", sensitivity="high")
    rule.write("runbook/planned", _TEXTS[2], agent="planner", session_id="zqsession9")
    r = rule.request()
    answer = r.json()
    assert r.status_code == 200, r.text
    held = rule.copies()
    assert {name: answer[name] for name in _WITHHELD} == dict.fromkeys(_WITHHELD)
    served = {k: v for k, v in answer.items() if k not in (*_WITHHELD, "rows", "conditions_sha256")}
    assert served == {
        "rule_id": "runbooks",
        "revision": 1,
        "from_namespace": rule.source,
        "source_counts": "withheld",
        "dry_run": False,
        "applied": 2,
        "failed": 0,
        "pending": 0,
        "outcome": "ran",
        "reason": None,
    }
    # The proposals written, each as the destination holds it, and no other row.
    assert sorted(row["memory_key"] for row in answer["rows"]) == sorted(held)
    for row in answer["rows"]:
        copy = held[row["memory_key"]]
        assert row == {
            "memory_key": row["memory_key"],
            "agent": "",
            "session_id": "",
            "memory_id": copy["from_id"],
            "content_sha256": copy["content_sha256"],
            "status": "applied",
            "reason": "",
            "target_memory_id": copy["memory_id"],
        }
    for hidden in ("runbook/secret", "sensitive", "planner", "zqsession9"):
        assert hidden not in r.text, hidden
    # The list answers the same account the run's outcome and no reason.
    last = ok(control_plane_url, rule.robot, "memory.copy_rule.list", rule.scope)["rules"][0][
        "last_run"
    ]
    assert (last["outcome"], last["reason"], last["applied"]) == ("ran", None, 2)


def test_a_requester_who_reads_the_source_gets_the_answer_whole(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    rule.write("runbook/secret", "the vault unseals with the third key", sensitivity="high")
    answer = rule.ran(rule.reader)
    rows = answer.pop("rows")
    assert answer == {
        "rule_id": "runbooks",
        "revision": 1,
        "from_namespace": rule.source,
        "conditions_sha256": answer["conditions_sha256"],
        "source_counts": "served",
        "matched": 2,
        "would_apply": 0,
        "noop": 0,
        "refused": 1,
        "already_copied": 0,
        "truncated": False,
        "reasons": {"sensitive": 1},
        "dry_run": False,
        "applied": 1,
        "failed": 0,
        "pending": 0,
        "outcome": "ran",
        "reason": "",
    }
    assert [(row["memory_key"], row["agent"], row["status"]) for row in rows] == [
        ("runbook/deploys", "w", "applied"),
        ("runbook/secret", "w", "refused"),
    ]


def test_the_audit_row_is_whole_when_the_answer_was_withheld(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The stored row holds the counts over the source the answer withheld. A row built
    from the scoped answer would hold nulls, for the readers of the source too."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    rule.write("runbook/secret", "the vault unseals with the third key", sensitivity="high")
    answer = rule.ran()
    assert (answer["source_counts"], answer["matched"], answer["reasons"]) == (
        "withheld",
        None,
        None,
    )
    [(actor, subject)] = rule.run_rows()
    assert actor == "sa:scheduler"
    held = rule.copies()["runbook/deploys"]
    assert {k: v for k, v in subject.items() if k != "conditions_sha256"} == {
        "rule_id": "runbooks",
        "revision": 1,
        "from_namespace": rule.source,
        "dry_run": False,
        "matched": 2,
        "would_apply": 0,
        "applied": 1,
        "failed": 0,
        "noop": 0,
        "refused": 1,
        "already_copied": 0,
        "pending": 0,
        "truncated": False,
        "reasons": {"sensitive": 1},
        "applied_rows": [
            {
                "memory_key": "runbook/deploys",
                "target_memory_id": held["memory_id"],
                "content_sha256": held["content_sha256"],
            }
        ],
        "trigger": "request",
        "executed_as": "copy_rule:runbooks@1",
        "authorized_by": "alice",
    }
    # The account that asked reads its own row scoped: the counts stay the source's.
    listed = ok(control_plane_url, rule.robot, "audit.list", {**rule.scope, "event_type": RUN})
    scoped = [r["subject"] for r in listed["rows"] if r["event_type"] == RUN]
    scoped = [s if isinstance(s, dict) else json.loads(s) for s in scoped]
    [mine] = [s for s in scoped if not s["dry_run"]]
    assert mine["source_counts"] == "withheld" and not set(_WITHHELD) & set(mine)


# ---------------------------------------------------------------- the bound and repeats


def test_25_undecided_proposals_make_the_run_wait_and_say_why(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token)
    rule.backdated()
    rule.many(30)
    first = rule.ran(rule.reader)
    assert (first["outcome"], first["reason"], first["applied"], first["noop"]) == (
        "ran",
        "",
        25,
        5,
    )
    held = rule.copies()
    rule.due_again()
    second = rule.ran(rule.reader)
    assert (second["outcome"], second["reason"]) == ("waiting", "deferred")
    assert (second["applied"], second["pending"]) == (0, 25)
    assert second["reasons"] == {"pending": 25, "deferred": 5}
    assert rule.copies() == held
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["applied"], stored["pending"]) == (
        "waiting",
        "deferred",
        0,
        25,
    )


def test_a_second_run_proposes_nothing_new(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/a", "runbook/b")
    rule.backdated()
    assert rule.ran()["applied"] == 2
    held = rule.copies()
    [first] = rule.runs()
    rule.due_again()
    again = rule.ran(rule.reader)
    assert (again["outcome"], again["reason"], again["applied"]) == ("ran", "", 0)
    assert again["reasons"] == {"pending": 2}
    # No row was written twice: each copy keeps its version.
    assert rule.copies() == held
    [stored] = rule.runs()
    assert stored["version"] > first["version"] + 1
    assert (stored["outcome"], stored["applied"], stored["pending"]) == ("ran", 0, 2)


def test_a_too_wide_rule_is_recorded_refused_and_answers_no_422(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token)
    rule.many(1000)
    rule.many(1, start=1000)
    answer = rule.ran(rule.reader)
    assert (answer["outcome"], answer["reason"], answer["truncated"]) == (
        "refused",
        "rule_too_wide",
        True,
    )
    assert (answer["matched"], answer["applied"], answer["rows"]) == (0, 0, [])
    assert rule.copies() == {}
    assert [(row["outcome"], row["reason"]) for row in rule.runs()] == [
        ("refused", "rule_too_wide")
    ]
    # The owner's own run of the same rule keeps its 422.
    detail = _detail(rule.request(rule.alice, revision=1), 422, "VALIDATION_FAILED")
    assert detail["reason"] == "rule_too_wide"


# ---------------------------------------------------------------- chaos and stress


def test_two_requests_at_once_propose_each_row_once(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """Two requests for one due rule start together. One makes the run. The other finds
    the rule's claim held (503), or takes it after the first released it and finds the
    rule not due (409) from the run row it reads under the claim. One run row is
    stored and each source has one copy."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token)
    rule.many(20)
    answers: list[httpx.Response] = []
    start = threading.Barrier(2)

    def one() -> None:
        start.wait()
        answers.append(rule.request(limit=1000))

    threads = [threading.Thread(target=one) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    codes = sorted(r.status_code for r in answers)
    assert codes in ([200, 409], [200, 503]), [r.text[:200] for r in answers]
    [made] = [r.json() for r in answers if r.status_code == 200]
    assert (made["outcome"], made["applied"]) == ("ran", 20)
    scope = {"org": rule.org, "ns": rule.team}
    assert {int(r[1]) for r in ch_client.query(_IDS, parameters=scope).result_rows} == {1}
    held = rule.copies()
    assert len(held) == 20 and all(row["status"] == "proposed" for row in held.values())
    [versions] = ch_client.query(
        "SELECT count() FROM loom.memory_copy_rule_runs "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        parameters=scope,
    ).result_rows
    assert versions == (1,)


@pytest.mark.slow
def test_a_run_over_1000_candidates_stays_inside_the_claims_time(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The widest rule a run takes, with room for the whole bound: 1000 matches judged
    and 25 proposals written under one claim. A run that outlived its share of the
    claim would be cut off and answer 503."""
    from server.memory.app.copy_rules import RUN_CLAIM_TTL_S

    rule = _Scheduled(control_plane_url, ch_client, mint_test_token)
    rule.many(1000)
    began = time.monotonic()
    answer = rule.ran(rule.reader, limit=1)
    took = time.monotonic() - began
    assert took < RUN_CLAIM_TTL_S, f"the run took {took:.1f} s"
    assert (answer["outcome"], answer["matched"], answer["applied"], answer["noop"]) == (
        "ran",
        1000,
        25,
        975,
    )
    assert answer["reasons"] == {"deferred": 975}
    assert len(rule.copies()) == 25
