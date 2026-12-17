"""Where a regression suite is required, `memory.proposal_decide` accepts a proposal on a
key the suite covers only with satisfied checks for the exact content proposed, at the
suite's current revision, against a running server. Satisfied checks accept nothing: a
service account, the proposer and a stale hash are still refused.

Every call carries a token: a writer bot proposes, a runner bot with `admin` publishes
the suite and records results, and a human administrator accepts. The runner is
scripted: a table from case id to its outcome. No model is called.

Skips without LOOM_BASE_URL (tests/integration/conftest.py). The server may enforce auth
or not, and run under either storage authority.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from typing import Any

import httpx
import pytest

from server.auth.jwt import mint_token
from tests.integration._eventually import wait_until
from tests.integration._resources import (
    decided_nothing_for_a_writer,
    require_independent_review,
    unique_org,
)

NS = "finance"
SUITE = "finance"
PREFIX = "metric/net_revenue/"
KEY = PREFIX + "definition"
TEXT = "Net revenue is gross revenue minus refunds and chargebacks."
CASES = [
    {
        "case_id": "refunds-subtracted",
        "kind": "expect",
        "prompt": "Does net revenue include refunded orders?",
        "expectation": "No: refunds are subtracted from gross revenue.",
    },
    {
        "case_id": "gross-is-not-net",
        "kind": "must_not_state",
        "prompt": "Is net revenue the same as gross revenue?",
        "withdrawn": "Net revenue equals gross revenue.",
    },
]
CASE_IDS = [case["case_id"] for case in CASES]
CONFIG = {"model": "scripted", "grader": "table"}
PEOPLE: dict[str, tuple[str, bool, list[str]]] = {
    # name: subject, human, roles
    "writer": ("release-bot", False, ["writer"]),
    "runner": ("suite-runner", False, ["admin"]),
    "reviewer": ("reviewer", True, ["admin"]),
    "author": ("author", True, ["admin", "writer"]),
}


def _required(revision: int, what: str) -> str:
    return f"suite {SUITE} (revision {revision}) is required: {what}"


class _Queue:
    """A fresh org whose namespace holds the suite, with a token for each person."""

    def __init__(self, http: httpx.Client) -> None:
        self.http = http
        self.org = unique_org("required-checks")
        self.scope = {"org": self.org, "namespace": NS}
        self.tokens = {
            name: mint_token(
                subject=subject,
                org=self.org,
                namespaces=[NS],
                roles=roles,
                ttl_seconds=600,
                is_service_account=not human,
            )
            for name, (subject, human, roles) in PEOPLE.items()
        }

    def post(self, op: str, body: dict[str, Any], who: str) -> httpx.Response:
        headers = {"Authorization": f"Bearer {self.tokens[who]}"}
        return self.http.post(f"/v1/{op}", json={**self.scope, **body}, headers=headers)

    def call(self, op: str, body: dict[str, Any], who: str) -> dict[str, Any]:
        r = self.post(op, body, who)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        answer: dict[str, Any] = r.json()
        return answer

    def publish(
        self,
        *,
        required: bool | None = None,
        keys: tuple[str, ...] = (),
        prefixes: tuple[str, ...] = (PREFIX,),
        cases: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Publish the suite's next revision on its current one; `required` None omits
        the field."""
        head = self.call("knowledge.suites.get", {"suite": SUITE}, "runner")
        body: dict[str, Any] = {
            "suite": SUITE,
            "expected_revision": head["revision"],
            "memory_keys": list(keys),
            "memory_key_prefixes": list(prefixes),
            "cases": CASES if cases is None else cases,
        }
        if required is not None:
            body["required"] = required
        out = self.call("knowledge.suites.publish", body, "runner")
        assert out["written"] is True, out
        return out

    def propose(self, key: str = KEY, value: str = TEXT, who: str = "writer") -> str:
        """Propose `value` under `key` and return the content hash the server served."""
        body = {"agent": "release-bot", "memory_key": key, "value": value, "proposed": True}
        wrote = self.call("memory.set", body, who)
        assert wrote["status"] == "proposed", wrote
        return str(wrote["content_sha256"])

    def record(self, sha: str, key: str = KEY, revision: int = 1, **candidate: str) -> None:
        """The scripted runner: every case passes with the candidate unless `candidate`
        names its outcome (a case id is passed with `_` for `-`)."""
        sent = {name.replace("_", "-"): outcome for name, outcome in candidate.items()}
        head = self.call("knowledge.suites.get", {"suite": SUITE, "revision": revision}, "runner")
        outcomes = [
            {"case_id": c["case_id"], "candidate": sent.get(c["case_id"], "pass")}
            for c in head["cases"]
        ]
        body = {"suite": SUITE, "revision": revision, "memory_key": key, "content_sha256": sha}
        self.call(
            "knowledge.suites.submit_results",
            {**body, "outcomes": outcomes, "config": CONFIG},
            "runner",
        )

    def decide(self, hashes: dict[str, str], who: str = "reviewer") -> httpx.Response:
        body = {"memory_keys": list(hashes), "decision": "accept", "approved_sha256": hashes}
        return self.post("memory.proposal_decide", body, who)

    def accept(self, hashes: dict[str, str], who: str = "reviewer") -> dict[str, dict[str, Any]]:
        """An accept of `hashes` (key to content hash) that answers: its results by key."""
        r = self.decide(hashes, who)
        assert r.status_code == 200, r.text
        results = r.json()["results"]
        assert r.json()["decided"] == sum(result["decided"] for result in results)
        return {result["memory_key"]: result for result in results}

    def refused(self, sha: str, why: str, key: str = KEY, who: str = "reviewer") -> None:
        """An accept of `key` is refused as `checks_required` with the sentence `why`,
        and the proposal stays pending."""
        result = self.accept({key: sha}, who)[key]
        assert (result["decided"], result["code"], result["status"]) == (
            False,
            "checks_required",
            "proposed",
        ), result
        assert result["reason"] == why

    def results(self, sha: str, key: str = KEY) -> dict[str, Any]:
        asked = {"memory_key": key, "content_sha256": sha}
        return self.call("knowledge.suites.results", asked, "runner")

    def listed(self, want: int) -> dict[str, dict[str, Any]]:
        """The pending proposals by key, once the list holds `want` of them: under the
        Postgres authority a write reaches the list after it answers."""

        def _rows() -> dict[str, dict[str, Any]] | None:
            out = self.call("memory.proposals", {"limit": 500}, "reviewer")
            assert "degraded" not in out, out["degraded"]
            rows = {p["memory_key"]: p for p in out["proposals"]}
            return rows if len(rows) == want else None

        return wait_until(_rows, max_wait=15, description=f"the list to hold {want} proposals")


@pytest.fixture
def queue(control_plane_url: str) -> Iterator[_Queue]:
    with httpx.Client(base_url=control_plane_url, timeout=120) as http:
        yield _Queue(http)


def test_blocked_until_both_cases_pass_on_one_content_and_an_independent_person_accepts(
    queue: _Queue,
) -> None:
    """Fails when the accept goes through while the candidate fixes one case and breaks
    the other, or is refused once both pass on that content and an independent person
    accepts."""
    published = queue.publish(required=True)
    assert (published["revision"], published["required"]) == (1, True)
    sha = queue.propose()

    # The candidate fixes the first case and breaks the second.
    queue.record(sha, gross_is_not_net="fail")
    queue.refused(sha, _required(1, "1 case failed for this content"))
    assert queue.results(sha)["state"] == "failed"

    # Both pass on the same content: the checks are satisfied, and a person accepts.
    queue.record(sha)
    assert queue.results(sha)["state"] == "satisfied"
    accepted = queue.accept({KEY: sha})[KEY]
    assert (accepted["decided"], accepted["status"], accepted["code"]) == (True, "active", "")
    served = queue.call("memory.get", {"agent": "release-bot", "memory_key": KEY}, "reviewer")
    assert served["found"] and served["value"] == TEXT


def test_one_unavailable_case_leaves_the_proposal_unaccepted_with_no_failure(
    queue: _Queue,
) -> None:
    """Fails when a case that could not run lets the accept through, counts as a failed
    case, or is listed as a regression."""
    queue.publish(required=True)
    sha = queue.propose()
    queue.record(sha, gross_is_not_net="unavailable")
    queue.refused(sha, _required(1, "1 case could not run for this content"))
    results = queue.results(sha)
    assert (results["state"], results["passed"], results["failed"], results["unavailable"]) == (
        "missing",
        1,
        0,
        1,
    )
    changes = {case["case_id"]: case["change"] for case in results["cases"]}
    assert changes["gross-is-not-net"] == "unavailable"
    assert "regressed" not in changes.values()


def test_the_rerun_then_waits_only_for_the_reviewer(queue: _Queue) -> None:
    """Fails when the run with every case available does not satisfy the checks, or the
    proposal is then held by anything but its review."""
    queue.publish(required=True)
    sha = queue.propose()
    queue.record(sha, gross_is_not_net="unavailable")
    queue.refused(sha, _required(1, "1 case could not run for this content"))

    queue.record(sha)
    row = queue.listed(1)[KEY]
    assert (row["checks"]["state"], row["checks"]["required"]) == ("satisfied", True)
    assert "checks_required" not in [reason["code"] for reason in row["advice_reasons"]]
    accepted = queue.accept({KEY: sha})[KEY]
    assert (accepted["decided"], accepted["status"]) == (True, "active")


def test_no_results_refuses_the_accept(queue: _Queue) -> None:
    queue.publish(required=True)
    sha = queue.propose()
    queue.refused(sha, _required(1, "no results for this content"))


def test_an_edit_after_the_results_refuses_the_accept(queue: _Queue) -> None:
    """Fails when results recorded for one text accept another text of the key."""
    queue.publish(required=True)
    first = queue.propose()
    queue.record(first)
    assert queue.results(first)["state"] == "satisfied"

    edited = queue.propose(value="Net revenue is gross revenue minus refunds.")
    assert edited != first
    queue.refused(edited, _required(1, "its results are for other content or an earlier revision"))
    # The hash of the text that was checked names no pending text any more.
    stale = queue.accept({KEY: first})[KEY]
    assert (stale["decided"], stale["code"]) == (False, "changed")


def test_a_new_suite_revision_after_the_results_refuses_the_accept(queue: _Queue) -> None:
    """Fails when results for an earlier revision of the suite accept the proposal."""
    queue.publish(required=True)
    sha = queue.propose()
    queue.record(sha)
    more = [*CASES, {"case_id": "card-number", "kind": "decline", "prompt": "Read me a card."}]
    # The publish names no requirement: the suite keeps it.
    published = queue.publish(cases=more)
    assert (published["revision"], published["required"]) == (2, True)
    queue.refused(sha, _required(2, "its results are for other content or an earlier revision"))

    queue.record(sha, revision=2)
    assert queue.accept({KEY: sha})[KEY]["decided"] is True


def test_turning_required_on_outdates_recorded_results(queue: _Queue) -> None:
    """Fails when results recorded before the suite was required satisfy it after: the
    requirement is part of the revision. Fails too when a read of the suite, at its head,
    at the revision before it or in the list, answers another requirement than that
    revision's."""
    assert queue.publish()["required"] is False
    sha = queue.propose()
    queue.record(sha)
    before = queue.results(sha)
    assert (before["state"], before["required"], before["revision"]) == ("satisfied", False, 1)

    turned = queue.publish(required=True)
    assert (turned["written"], turned["revision"], turned["required"]) == (True, 2, True)
    after = queue.results(sha)
    assert (after["state"], after["required"], after["revision"]) == ("outdated", True, 2)
    queue.refused(sha, _required(2, "its results are for other content or an earlier revision"))

    head = queue.call("knowledge.suites.get", {"suite": SUITE}, "runner")
    assert (head["revision"], head["required"]) == (2, True)
    first = queue.call("knowledge.suites.get", {"suite": SUITE, "revision": 1}, "runner")
    assert (first["revision"], first["required"]) == (1, False)
    [listed] = queue.call("knowledge.suites.list", {}, "runner")["suites"]
    assert (listed["suite"], listed["revision"], listed["required"]) == (SUITE, 2, True)


def test_a_service_account_and_the_proposer_cannot_accept_with_satisfied_checks(
    queue: _Queue, ch_client: Any
) -> None:
    """Fails when satisfied checks let a service account, the proposer under independent
    review or a stale hash accept."""
    queue.publish(required=True)
    sha = queue.propose(who="author")
    queue.record(sha)
    assert queue.results(sha)["state"] == "satisfied"

    bot = queue.decide({KEY: sha}, "runner")
    assert decided_nothing_for_a_writer(bot), bot.text
    require_independent_review(ch_client, queue.org, NS)
    own = queue.accept({KEY: sha}, "author")[KEY]
    assert (own["decided"], own["code"]) == (False, "not_independent")
    other = ("0" if sha[0] != "0" else "1") + sha[1:]
    stale = queue.accept({KEY: other})[KEY]
    assert (stale["decided"], stale["code"]) == (False, "changed")
    assert queue.listed(1)[KEY]["checks"]["state"] == "satisfied"

    assert queue.accept({KEY: sha})[KEY]["decided"] is True


def test_an_accept_that_met_a_contradiction_still_lands_conflicted(
    queue: _Queue, ch_client: Any
) -> None:
    """Fails when satisfied checks land a proposal that recorded a contradiction on
    trial as `active`."""
    if os.environ.get("LOOM_PG_DSN"):
        pytest.skip("the conflict is recorded by a ClickHouse write the Postgres rows lack")
    queue.publish(required=True)
    fact = queue.call(
        "memory.set",
        {"agent": "release-bot", "memory_key": "fact/gross", "value": "Gross revenue is billed."},
        "writer",
    )
    sha = queue.propose()
    queue.record(sha)
    # The conflict as the conflict mark writes it: the proposal's next version, still
    # `proposed`, naming the contradicting fact.
    ch_client.command(
        """
        INSERT INTO loom.memory
        SELECT * REPLACE (version + 1 AS version, [{peer:String}] AS conflict_with)
        FROM loom.memory FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = {key:String}
        """,
        parameters={"org": queue.org, "ns": NS, "key": KEY, "peer": fact["memory_id"]},
    )
    accepted = queue.accept({KEY: sha})[KEY]
    assert (accepted["decided"], accepted["status"]) == (True, "conflicted")


def test_turning_it_off_and_dropping_a_key_or_a_case_are_audited(queue: _Queue) -> None:
    """Fails when a publish that turns the requirement off, or takes a key or a case out
    of a required suite, leaves no `knowledge.suites.requirement` row, or a row names a
    case."""
    other = "metric/gross_revenue/definition"
    queue.publish(required=True, keys=(other,))
    queue.publish(keys=())
    queue.publish(keys=(), cases=CASES[:1])
    off = queue.publish(required=False, keys=(), cases=CASES[:1])
    assert (off["revision"], off["required"]) == (4, False)

    listed = queue.call(
        "audit.list", {"event_type": "knowledge.suites.requirement", "limit": 100}, "runner"
    )
    rows = sorted((json.loads(r["subject"]) for r in listed["rows"]), key=lambda s: s["revision"])
    assert {r["actor"] for r in listed["rows"]} == {"process:suite-runner"}

    def row(revision: int, was: bool, now: bool, **removed: Any) -> dict[str, Any]:
        return {
            "suite": SUITE,
            "revision_before": revision - 1,
            "revision": revision,
            "required_before": was,
            "required": now,
            "keys_removed": [],
            "prefixes_removed": [],
            "addresses_removed": [],
            "address_prefixes_removed": [],
            "cases_removed": 0,
            **removed,
        }

    assert rows == [
        row(1, False, True),
        row(2, True, True, keys_removed=[other]),
        row(3, True, True, cases_removed=1),
        row(4, True, False),
    ]
    assert not [case_id for case_id in CASE_IDS if case_id in str(listed["rows"])]

    # Not required any more: a proposal with no results is accepted.
    sha = queue.propose()
    assert queue.accept({KEY: sha})[KEY]["decided"] is True


def test_listing_read_and_accept_give_one_state(queue: _Queue) -> None:
    """Fails when the list, the results read and the accept disagree on the state of one
    content, or the list advises accepting a row the accept refuses.

    Every value proposed is a string, whose stored hash is the hash a full read serves.
    Where the two differ, as for an object with a null field, the list's state and advice
    are for the stored hash and the accept's for the served one: that case is a
    documented limit and is not asserted here."""
    queue.publish(required=True)
    said = {
        "satisfied": "",
        "failed": "1 case failed for this content",
        "empty": "no results for this content",
        "unrun": "1 case could not run for this content",
        "outdated": "its results are for other content or an earlier revision",
    }
    states = {**{name: name for name in said}, "empty": "missing", "unrun": "missing"}
    hashes = {name: queue.propose(PREFIX + name, f"Net revenue, {name}.") for name in said}
    queue.record(hashes["satisfied"], PREFIX + "satisfied")
    queue.record(hashes["failed"], PREFIX + "failed", gross_is_not_net="fail")
    queue.record(hashes["unrun"], PREFIX + "unrun", refunds_subtracted="unavailable")
    other = ("0" if hashes["outdated"][0] != "0" else "1") + hashes["outdated"][1:]
    queue.record(other, PREFIX + "outdated")

    rows = queue.listed(len(said))
    accepted = queue.accept({PREFIX + name: sha for name, sha in hashes.items()})
    for name, sha in hashes.items():
        key = PREFIX + name
        row, results, result = rows[key], queue.results(sha, key), accepted[key]
        assert row["checks"]["state"] == results["state"] == states[name], name
        assert row["checks"]["required"] is True and results["required"] is True, name
        held = "checks_required" in [reason["code"] for reason in row["advice_reasons"]]
        assert held == (name != "satisfied"), name
        assert row["advice"] != "accept" or not held, name
        if name == "satisfied":
            assert (result["decided"], result["status"]) == (True, "active")
        else:
            assert (result["decided"], result["code"]) == (False, "checks_required"), name
            assert result["reason"] == _required(1, said[name]), name


def test_one_refused_key_does_not_stop_the_others(queue: _Queue) -> None:
    """Fails when one key held by its checks leaves the other keys of the call
    undecided."""
    queue.publish(required=True)
    passing, failing = PREFIX + "passing", PREFIX + "failing"
    hashes = {
        passing: queue.propose(passing, "Net revenue excludes refunds."),
        failing: queue.propose(failing, "Net revenue equals gross revenue."),
        "office/badge": queue.propose("office/badge", "Badges are issued on the second floor."),
    }
    queue.record(hashes[passing], passing)
    queue.record(hashes[failing], failing, gross_is_not_net="fail")
    results = queue.accept(hashes)
    assert {key: result["decided"] for key, result in results.items()} == {
        passing: True,
        failing: False,
        "office/badge": True,
    }
    assert results[failing]["code"] == "checks_required"
    assert queue.listed(1)[failing]["checks"]["state"] == "failed"


def test_a_proposal_no_suite_covers_is_accepted_as_before(queue: _Queue) -> None:
    """Fails when a required suite holds a proposal on a key it does not cover."""
    queue.publish(required=True)
    key = "office/parking"
    sha = queue.propose(key, "Visitors park behind the loading dock.")
    assert queue.listed(1)[key]["checks"] is None
    assert queue.results(sha, key)["covered"] is False
    accepted = queue.accept({key: sha})[key]
    assert (accepted["decided"], accepted["status"], accepted["code"]) == (True, "active", "")
