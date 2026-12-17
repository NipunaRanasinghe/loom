"""A labelled set of pending proposals (`tests/fixtures/proposal_triage_set.json`), decided
over HTTP with no model, the way a script decides a queue: list the proposals, read each
chosen text whole, decide with the hashes of those reads.

Each case is one key, the writes that put it in the queue, and the code its decision
answers: on the first call, on the same call sent again, and after a correction. The set
runs as batches, one `memory.proposal_decide` per reviewer and decision, and one key per
call. It counts calls and undecided keys, which equal the table of the labels
(`tests/fixtures/proposal_triage_table.py`, docs/benchmarks/proposal-triage-set.md). It
does not measure a reviewer's time.

The listings the plan is read from are kept whole. Every advice reason in them is backed
by a field of the same answer (`tests/fixtures/proposal_triage_rules.py`), and the
listing of a token narrowed to one user serves no graded count, contradiction or suite
state from outside its scope.

The set's `recommendations` are four cases of a recommendation that follows its inputs,
each in a fresh org with a namespace in `assist` mode that has a guide: a stored opinion
is withheld, with the reason, once the proposal's text or the guide changes; unchanged
inputs cost no second model call; and a reader who cannot read a proposal's stated
source is served only that it is unavailable. A scripted model stands in for the
deployment's and the curator's tick runs in-process, as
`tests/integration/test_curator_pass.py` runs it, so no case calls a provider.

Skips without LOOM_BASE_URL (tests/integration/conftest.py). The server may run under
either storage authority; a case whose seed the server cannot hold is left out and named,
and the three recommendation cases that run a tick are skipped under the Postgres one.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.auth.jwt import mint_token
from server.memory.app import curator_opinions
from server.memory.domain.curator_prompts import WITHHELD_TITLES
from server.memory.workers import curator as curator_worker
from server.settings import settings
from tests.fixtures.proposal_triage_rules import RULES, unbacked
from tests.fixtures.proposal_triage_table import BATCH, ONE_KEY, table
from tests.integration._curator import _asks, _Model, _opinion_counts, _Org, _propose
from tests.integration._eventually import eventually, wait_until
from tests.integration._resources import ch_client_from_env, unique_org
from tests.integration.test_graded_runs_proposals import _a_later_second

SET: dict[str, Any] = json.loads(
    Path(__file__).parents[1].joinpath("fixtures", "proposal_triage_set.json").read_text("utf-8")
)
_AGENT = "release-bot"
# The one case of a suite a `require` step publishes.
_CASE = {
    "case_id": "window-stated",
    "kind": "expect",
    "prompt": "How long after delivery is a refund accepted?",
    "expectation": "For 30 days after delivery.",
}
# Where a case is labelled: the first call, the same call again, and the same call after
# the correction.
_LABELS = ("code", "replayed", "corrected")

# The `needs` of the fixture: a conflict recorded by a write to ClickHouse, and a server
# without sign-in, where every namespace is the caller's own.
_CONFLICT_WRITE = "clickhouse_conflict_write"
_NO_SIGN_IN = "no_sign_in"
# The conflict mark's write: the proposal's next version, still `proposed`, with the
# contradicting fact's id in `conflict_with`.
_RECORD_CONFLICT = """
    INSERT INTO loom.memory
    SELECT * REPLACE (version + 1 AS version, [{peer:String}] AS conflict_with)
    FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND memory_id = {mid:UUID}
"""
# The settings of the `ch_client` fixture: an insert is stored before the next read.
_SYNCHRONOUS = {"async_insert": 0, "wait_for_async_insert": 1, "insert_deduplicate": 0}
_STORED = """
    SELECT count() FROM loom.memory FINAL
    WHERE org = {org:String} AND namespace = {ns:String} AND memory_id = {mid:UUID}
"""

Row = tuple[str, str]  # (memory_key, agent): one identity's row under a key


def _unmet(case: dict[str, Any]) -> str:
    """Why this server cannot hold `case`; empty when it can. A proposal with no recorded
    proposer is written with no token, which a server that requires one refuses. A
    decision answered in a namespace that is the caller's own needs a server without
    sign-in, where every namespace is. A conflict is recorded by a write to ClickHouse,
    which the rows of the Postgres memory authority lack."""
    needs = case.get("needs", "")
    assert needs in ("", _CONFLICT_WRITE, _NO_SIGN_IN), needs
    if settings.auth_required and any(s.get("as") == "nobody" for s in case["seed"]):
        return (
            "Its proposal is written with no token and this server requires one; run the "
            "set against a server with LOOM_AUTH_REQUIRED=false"
        )
    if settings.auth_required and needs == _NO_SIGN_IN:
        return (
            "Its answer is given where every namespace is the caller's own, and with "
            "sign-in on the call is refused whole; run the set against a server with "
            "LOOM_AUTH_REQUIRED=false"
        )
    if needs == _CONFLICT_WRITE and os.environ.get("LOOM_PG_DSN"):
        return (
            "Its conflict is recorded by a write to ClickHouse, which the rows of the "
            "Postgres memory authority lack"
        )
    return ""


def _cases() -> list[dict[str, Any]]:
    """The cases this server can hold."""
    return [case for case in SET["cases"] if not _unmet(case)]


def _labelled(cases: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """What the fixture says each key answers."""
    return {
        case["key"]: {
            "http": case.get("http", 200),
            **{at: case[at] for at in _LABELS if at in case},
        }
        for case in cases
    }


def _codes(proposal: dict[str, Any]) -> list[str]:
    return [reason["code"] for reason in proposal["advice_reasons"]]


@dataclass
class _Listing:
    """One `memory.proposals` answer, whole, as one person read it, with the time of the
    read (naive UTC)."""

    who: str
    answer: dict[str, Any]
    text: str
    at: datetime

    @property
    def rows(self) -> dict[Row, dict[str, Any]]:
        return {(p["memory_key"], p["agent"]): p for p in self.answer["proposals"]}


@dataclass
class _Route:
    """One run of the set: what each key answered and what the run cost."""

    name: str
    # The listings the plan was read from, and one by each other person a case labels.
    listings: list[_Listing] = field(default_factory=list)
    # By case, the fact its proposal is recorded as contradicting: id, key and value.
    facts: dict[str, dict[str, str]] = field(default_factory=dict)
    # The list, read and decide calls of the plan and the first decision.
    calls: Counter[str] = field(default_factory=Counter)
    # Each decide call of the first decision: who, which decision, keys decided, keys sent.
    decides: list[tuple[str, str, int, int]] = field(default_factory=list)
    answers: dict[str, dict[str, Any]] = field(default_factory=dict)
    # The pending proposals each key holds when the run ends.
    pending: Counter[str] = field(default_factory=Counter)

    @property
    def decided(self) -> int:
        return sum(done for _, _, done, _ in self.decides)


class _Queue:
    """A fresh org and namespace that holds the set, a token for each of its people, and
    the pending rows its writes leave."""

    def __init__(self, http: httpx.Client, store: Any = None) -> None:
        self.http = http
        # A client on the server's ClickHouse, for the cases that record a conflict or
        # grade runs.
        self.store = store
        self.org = unique_org("triage-set")
        self.scope = {"org": self.org, "namespace": "facts"}
        self.tokens = {
            name: ""
            if who is None
            else mint_token(
                subject=who["subject"],
                org=self.org,
                namespaces=[self.scope["namespace"]],
                roles=[who["role"]],
                ttl_seconds=600,
                is_service_account=not who["human"],
                # A person narrowed below the namespace reads one user's rows.
                read_scope=who.get("read_scope"),
                read_user_id=who.get("read_user_id"),
                # A person's sign-in through another client is not their own call.
                session_id=who.get("session_id"),
            )
            for name, who in SET["people"].items()
        }
        # Each pending row with its id and the hash the list serves for it.
        self.rows: dict[Row, tuple[str, str]] = {}
        # By key, the fields the reviewer's listing serves once the seeded evidence is read.
        self.evidence: dict[str, dict[str, Any]] = {}
        self.facts: dict[str, dict[str, str]] = {}

    def post(self, op: str, body: dict[str, Any], who: str) -> httpx.Response:
        token = self.tokens[who]
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        return self.http.post(f"/v1/{op}", json=body, headers=headers)

    def call(self, op: str, body: dict[str, Any], who: str) -> dict[str, Any]:
        r = self.post(op, body, who)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        answer: dict[str, Any] = r.json()
        return answer

    def _stored(self, key: str, agent: str) -> None:
        """Wait until ClickHouse holds the proposal of `key`. Under the Postgres authority
        a write is published after it answers, and what reads the row next reads
        ClickHouse: a run's close keeps only the keys of `memories_used` it finds there,
        and the conflict mark is recorded on the stored row."""
        memory_id, _ = self.rows[(key, agent)]
        row = {"org": self.org, "ns": self.scope["namespace"], "mid": memory_id}
        wait_until(
            lambda: self.store.query(_STORED, parameters=row).first_row[0] == 1,
            max_wait=15,
            description=f"the store to hold the proposal of {key}",
        )

    def _grade(self, key: str, step: dict[str, Any], who: str, agent: str) -> None:
        """Runs under no user that relied on `key`, graded together, once the proposal
        they rely on is stored: a run closed before would not count it."""
        self._stored(key, agent)
        session = f"graded-{key}"
        for n in range(step["runs"]):
            asked = {"agent": agent, "goal": f"rely on {key}, run {n + 1}", "session_id": session}
            run = self.call("run.begin", {**self.scope, **asked}, who)
            done = {"run_id": run["run_id"], "status": "completed", "memories_used": [key]}
            self.call("run.complete", {**self.scope, **done}, who)
        grade = {"session_id": session, "grade": step["graded"], "source": "maintainer"}
        assert self.call("run.grade", {**self.scope, **grade}, who)["graded"] == step["runs"]
        counted = {"pass": "graded_passes", "fail": "graded_fails"}[step["graded"]]
        self.evidence[key] = {counted: step["runs"]}

    def _contradict(self, key: str, step: dict[str, Any], who: str, agent: str) -> None:
        """A fact under another key and no user, recorded on the proposal of `key` the way
        the conflict mark writes it."""
        body = {**self.scope, "agent": agent, "memory_key": step["conflict"]}
        fact = self.call("memory.set", {**body, "value": step["value"]}, who)
        assert fact["status"] == "active", (step, fact)
        self._stored(key, agent)
        memory_id, _ = self.rows[(key, agent)]
        row = {"org": self.org, "ns": self.scope["namespace"], "mid": memory_id}
        self.store.command(_RECORD_CONFLICT, parameters={**row, "peer": fact["memory_id"]})
        self.facts[key] = {
            "memory_id": fact["memory_id"],
            "memory_key": step["conflict"],
            "value": step["value"],
        }
        self.evidence[key] = {"conflict_with": [fact["memory_id"]]}

    def write(self, key: str, step: dict[str, Any]) -> None:
        """One write of a case: a proposal of its key, a fact under another key, the
        deletion of a key, a required suite that covers its key, graded runs that relied
        on its key, or a fact its proposal is recorded as contradicting."""
        who, agent = step.get("as", "writer"), step.get("agent", _AGENT)
        identity = {**self.scope, "agent": agent}
        if "graded" in step:
            self._grade(key, step, who, agent)
        elif "conflict" in step:
            self._contradict(key, step, who, agent)
        elif "delete" in step:
            gone = self.call("memory.delete", {**identity, "memory_key": step["delete"]}, who)
            assert gone["tombstoned"], (step, gone)
            self.rows.pop((step["delete"], agent), None)
        elif "set" in step:
            body = {**identity, "memory_key": step["key"], "value": step["set"]}
            assert self.call("memory.set", body, who)["status"] == "active", step
        elif "require" in step:
            covers = {"memory_keys": [key], "memory_key_prefixes": [], "cases": [_CASE]}
            suite = {"suite": step["require"], "expected_revision": 0, **covers}
            body = {**self.scope, **suite, "required": True}
            assert self.call("knowledge.suites.publish", body, who)["required"], step
        else:
            high = step.get("sensitivity") == "high"
            body = {**identity, "memory_key": key, "value": step["propose"], "proposed": True}
            # A high row, and a proposal filed under a user.
            more = {field: step[field] for field in ("sensitivity", "user_id") if field in step}
            wrote = self.call("memory.set", {**body, **more}, who)
            assert wrote["status"] == "proposed", (step, wrote)
            # The list serves no hash for a high row.
            self.rows[(key, agent)] = (wrote["memory_id"], "" if high else wrote["content_sha256"])

    def listing(self, who: str, keys: list[str] | None = None) -> _Listing:
        """One `memory.proposals` call by `who`: the whole queue, or the rows under `keys`."""
        body = {**self.scope, "limit": 500, **({"memory_keys": keys} if keys else {})}
        r = self.post("memory.proposals", body, who)
        assert r.status_code == 200, f"memory.proposals: {r.status_code} {r.text[:400]}"
        return _Listing(who, r.json(), r.text, datetime.now(UTC).replace(tzinfo=None))

    def pending(self, keys: list[str] | None = None) -> _Listing:
        """The reviewer's listing of the pending proposals, all of them or those under
        `keys`, once it holds as many rows a key as the writes left and serves the
        evidence the seed recorded, then checked row by row. The list reads ClickHouse,
        where a write under the Postgres authority is published after it answers, so it
        is asked until the rows are there; a caller counts one call."""
        mine = {at: row for at, row in self.rows.items() if keys is None or at[0] in keys}
        want = Counter(key for key, _ in mine)

        def _listed() -> tuple[_Listing] | None:
            read = self.listing("reviewer", keys)
            held = Counter(key for key, _ in read.rows) == want
            served = all(
                p[at] == value
                for (key, _), p in read.rows.items()
                for at, value in self.evidence.get(key, {}).items()
            )
            return (read,) if held and served else None

        (read,) = wait_until(
            _listed,
            max_wait=15,
            description=f"the list to hold {dict(want)} and serve {self.evidence}",
        )
        assert {at: (p["memory_id"], p["content_sha256"]) for at, p in read.rows.items()} == mine
        return read

    def decide(
        self, cases: list[dict[str, Any]], sent: dict[str, str]
    ) -> tuple[int, dict[str, Any]]:
        """One `memory.proposal_decide` for `cases`, which share a reviewer and a
        decision: the status of the call and the code each key answered. A call refused
        whole answers its error's code for every key. A key is decided exactly when it
        answers no code, and its row then holds the status of the decision."""
        keys = [case["key"] for case in cases]
        body = {
            **self.scope,
            "memory_keys": keys,
            "decision": cases[0]["decision"],
            # A key whose read served no hash is sent without one.
            "approved_sha256": {key: sent[key] for key in keys if sent[key]},
        }
        r = self.post("memory.proposal_decide", body, cases[0]["by"])
        if r.status_code != 200:
            return r.status_code, dict.fromkeys(keys, r.json()["detail"]["code"])
        results = r.json()["results"]
        assert [result["memory_key"] for result in results] == keys, results
        assert r.json()["decided"] == sum(result["decided"] for result in results), r.text
        landed = {"accept": "active", "reject": "rejected", "reopen": "proposed"}[
            cases[0]["decision"]
        ]
        for result in results:
            assert result["decided"] == (not result["code"]), result
            assert not result["decided"] or result["status"] == landed, result
        return 200, {result["memory_key"]: result["code"] for result in results}


def _chosen(plan: dict[Row, dict[str, Any]], key: str, agent: str = "") -> Row:
    """The row of `key` the plan chose: `agent`'s, else the key's first."""
    return (key, agent) if agent else min(at for at in plan if at[0] == key)


def _grouped(cases: list[dict[str, Any]], one_key: bool) -> list[list[dict[str, Any]]]:
    """The cases of each decide call: every key alone, or the keys one reviewer decides
    one way together."""
    if one_key:
        return [[case] for case in cases]
    calls: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for case in cases:
        calls.setdefault((case["by"], case["decision"]), []).append(case)
    return list(calls.values())


def _run(queue: _Queue, *, one_key: bool) -> _Route:
    """Decide the set once: write it, plan, apply, send every call again, correct, and
    send the corrected keys' calls once more."""
    route = _Route(ONE_KEY if one_key else BATCH)
    cases = _cases()
    for case in cases:
        for step in case["seed"]:
            queue.write(case["key"], step)

    # The plan: the list, whole or one key at a time, then a full read of each text an
    # acceptance or a high row needs.
    plan: dict[Row, dict[str, Any]] = {}
    for keys in [[case["key"]] for case in cases] if one_key else [None]:
        read = queue.pending(keys)
        plan.update(read.rows)
        route.listings.append(read)
        route.calls["list"] += 1
    # What each other person a case labels is served, read once the reviewer's listing
    # serves the seeded evidence. It is a check of the set, not a call of the script.
    others = {who for case in cases for who in case.get("listed", {})} - {"reviewer"}
    route.listings.extend(queue.listing(who) for who in sorted(others))
    route.facts = queue.facts
    sent: dict[str, str] = {}
    for case in cases:
        key, how = case["key"], case["hash"]
        if how == "read":
            row = plan[_chosen(plan, key, case.get("row", ""))]
            read = queue.call(
                "memory.get_by_id", {"org": queue.org, "memory_id": row["memory_id"]}, case["by"]
            )
            assert read["found"], read
            route.calls["read"] += 1
            sent[key] = read["content_sha256"]
        elif how == "listed":
            sent[key] = plan[_chosen(plan, key, case.get("row", ""))]["content_sha256"]
        else:
            sent[key] = plan[_chosen(plan, how["of"])]["content_sha256"]

    for case in cases:
        for step in case.get("after_plan", []):
            queue.write(case["key"], step)

    calls = _grouped(cases, one_key)
    for of_call in calls:
        status, codes = queue.decide(of_call, sent)
        route.calls["decide"] += 1
        decided = [case for case in of_call if status == 200 and not codes[case["key"]]]
        route.decides.append((of_call[0]["by"], of_call[0]["decision"], len(decided), len(of_call)))
        for case in of_call:
            route.answers[case["key"]] = {"http": status, "code": codes[case["key"]]}
        for case in decided:
            del queue.rows[_chosen(plan, case["key"], case.get("row", ""))]

    for of_call in calls:
        _, codes = queue.decide(of_call, sent)
        for case in of_call:
            route.answers[case["key"]]["replayed"] = codes[case["key"]]

    corrected = [case for case in cases if "correction" in case]
    for case in corrected:
        for step in case["correction"]:
            queue.write(case["key"], step)
    for of_call in _grouped(corrected, one_key):
        _, codes = queue.decide(of_call, sent)
        for case in of_call:
            route.answers[case["key"]]["corrected"] = codes[case["key"]]

    # What is left pending holds the text of its last write, row by row.
    route.pending = Counter(key for key, _ in queue.pending().rows)
    return route


@pytest.fixture(scope="module")
def routes(control_plane_url: str) -> dict[str, _Route]:
    """The set decided twice, each time in a fresh org: as batches, and one key per call."""
    records = any(
        "conflict" in step or "graded" in step for case in _cases() for step in case["seed"]
    )
    # Synchronous inserts, as the `ch_client` fixture makes them: the conflict is stored
    # before the listing is read.
    store = ch_client_from_env(settings=_SYNCHRONOUS) if records else None
    try:
        with httpx.Client(base_url=control_plane_url, timeout=120) as http:
            return {
                "batch": _run(_Queue(http, store), one_key=False),
                "alone": _run(_Queue(http, store), one_key=True),
            }
    finally:
        if store is not None:
            store.close()


def _outcomes(route: _Route) -> str:
    """The keys each decide call of `route` decided, its undecided keys by code, and the
    cases of the set this server cannot hold."""
    undecided = Counter(answer["code"] for answer in route.answers.values() if answer["code"])
    ran = {case["key"] for case in _cases()}
    return "\n".join(
        [
            "",
            f"proposal triage set, {route.name}: {route.decided} of {len(route.answers)} keys "
            f"decided in {route.calls['decide']} decide calls",
            *(
                f"  {who} {decision}: {done} of {sent} keys decided"
                for who, decision, done, sent in route.decides
            ),
            "  undecided keys by code: "
            + ", ".join(f"{code} {n}" for code, n in sorted(undecided.items())),
            *(
                f"  not run: {case['key']} (labelled {case['code'] or 'decided'}). {_unmet(case)}"
                for case in SET["cases"]
                if case["key"] not in ran
            ),
        ]
    )


def _costs(*routes: _Route) -> str:
    """The calls each route made for the plan and the first decision."""
    return "\n".join(
        [
            "",
            "proposal triage set: calls and undecided keys are counted; a reviewer's time is "
            "not measured",
            f"  {'route':<18}{'calls':>6}{'list':>6}{'read':>6}{'decide':>8}{'decided keys':>14}",
            *(
                f"  {route.name:<18}{route.calls.total():>6}{route.calls['list']:>6}"
                f"{route.calls['read']:>6}{route.calls['decide']:>8}{route.decided:>14}"
                for route in routes
            ),
        ]
    )


def test_every_case_answers_its_code(
    routes: dict[str, _Route], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a case's code differs from its label on the first call, on the call
    sent again or after its correction, when a key answers one code in a batch and
    another alone, or when an undecided key is not left pending."""
    cases = _cases()
    with capsys.disabled():
        print(_outcomes(routes["batch"]))
    for route in routes.values():
        assert route.answers == _labelled(cases), route.name
        left = Counter({case["key"]: case["pending"] for case in cases if case["pending"]})
        assert route.pending == left, route.name


def test_a_batch_costs_fewer_calls_than_one_key_per_call(
    routes: dict[str, _Route], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the batch route needs as many calls as one key per call."""
    batch, alone = routes["batch"], routes["alone"]
    with capsys.disabled():
        print(_costs(batch, alone))
    # Both routes decide the same keys, and one key per call sends a decide call a key.
    assert alone.decided == batch.decided
    assert alone.calls["decide"] == len(alone.answers)
    assert batch.calls["decide"] < alone.calls["decide"]
    assert batch.calls.total() < alone.calls.total()


def _served(route: _Route, who: str, key: str) -> dict[str, Any]:
    """The one proposal of `key` in the listings `who` read on `route`."""
    (proposal,) = [
        p
        for read in route.listings
        if read.who == who
        for p in read.answer["proposals"]
        if p["memory_key"] == key
    ]
    return proposal


def _as_labelled(proposal: dict[str, Any], label: dict[str, Any]) -> dict[str, Any]:
    """The fields of `proposal` that `label` states, in the label's form."""
    stated = {at: proposal[at] for at in label if at != "reasons"}
    if label.get("conflict_with") == "some" and proposal["conflict_with"]:
        stated["conflict_with"] = "some"
    return {**stated, "reasons": _codes(proposal)}


def test_every_advice_reason_is_backed_by_a_field_of_the_same_answer(
    routes: dict[str, _Route], capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when a listing the set reads gives an advice reason that no field of the
    same answer backs, or when a case's proposal is not served to a person as its
    `listed` label says."""
    produced: set[str] = set()
    for route in routes.values():
        for read in route.listings:
            for p in read.answer["proposals"]:
                assert unbacked(p, read.answer, read.at) == [], (route.name, read.who, p)
                produced.update(_codes(p))
        for case in _cases():
            for who, label in case.get("listed", {}).items():
                served = _as_labelled(_served(route, who, case["key"]), label)
                assert served == label, (route.name, who, case["key"])
    with capsys.disabled():
        print(
            "\nproposal triage set: every advice reason is backed by a field of its answer\n"
            f"  reason codes the listings gave: {', '.join(sorted(produced))}\n"
            "  reason codes no listing gave (tests/unit/test_proposal_triage_fixture.py "
            f"covers their rules): {', '.join(sorted(set(RULES) - produced))}"
        )


def test_a_narrowed_token_is_served_no_evidence_outside_its_scope(
    routes: dict[str, _Route],
) -> None:
    """Fails when the listing of a token narrowed to one user counts a graded run of
    another scope, names a contradicting fact outside its scope by id, key or value
    anywhere in its answer, serves a suite state, or lists another user's proposal."""
    scoped = [case for case in _cases() if "narrowed" in case.get("listed", {})]
    runs = {
        case["key"]: step["runs"] for case in scoped for step in case["seed"] if "graded" in step
    }
    assert runs, "the graded case runs under either storage authority"
    covered = [case["key"] for case in scoped if any("require" in s for s in case["seed"])]
    assert covered, "a required suite covers the graded case"
    for route in routes.values():
        (own,) = [read for read in route.listings if read.who == "narrowed"]
        whole = [read for read in route.listings if read.who == "reviewer"]
        # The proposals filed under the token's user, and no other.
        listed = sorted(p["memory_key"] for p in own.answer["proposals"])
        assert listed == sorted(case["key"] for case in scoped), route.name
        for p in own.answer["proposals"]:
            assert (p["graded_passes"], p["graded_fails"], p["conflict_with"]) == (0, 0, []), p
            assert not {"policy_ready", "contradicts_fact"} & set(_codes(p)), p
            assert "checks" in p and p["checks"] is None, p
        # The fact is named nowhere in the answer as sent.
        for fact in route.facts.values():
            assert [words for words in fact.values() if words in own.text] == [], route.name
        # Control: the reviewer is served the counts, the suite state and the fact's id
        # for the same proposals, so the evidence exists and the scope is what left it out.
        for key, graded in runs.items():
            assert _served(route, "reviewer", key)["graded_passes"] == graded, (route.name, key)
        for key in covered:
            assert _served(route, "reviewer", key)["checks"]["required"] is True, (route.name, key)
        for key, fact in route.facts.items():
            assert _served(route, "reviewer", key)["conflict_with"] == [fact["memory_id"]]
            assert any(fact["memory_id"] in read.text for read in whole), route.name


def test_the_run_counts_equal_the_table_of_the_labels(routes: dict[str, _Route]) -> None:
    """Fails when a route makes other calls than the labels give, when a decide call of
    the batch route decides other keys, or when a key answers another code: a change to
    the decide path that moves the figures of docs/benchmarks/proposal-triage-set.md."""
    want = table(_cases())
    ran = tuple(
        (
            route.name,
            route.calls.total(),
            route.calls["list"],
            route.calls["read"],
            route.calls["decide"],
            route.decided,
        )
        for route in (routes["batch"], routes["alone"])
    )
    assert ran == want.routes
    assert tuple(routes["batch"].decides) == want.decides
    for route in routes.values():
        undecided = Counter(answer["code"] for answer in route.answers.values() if answer["code"])
        assert dict(sorted(undecided.items())) == want.undecided, route.name


# ---- a recommendation follows its inputs ----

_GUIDE = "This namespace holds how the team ships a release."
_FITS = '{"verdict": "fits", "reason": "in_scope"}'
_SECTIONS = ["proposals", "opinions"]


@dataclass
class _Followed:
    """One case of the set's `recommendations`: its labels, a namespace in `assist` mode
    with a guide, the scripted model the tick asks, and a mark that every text of the
    case's proposal carries and no other proposal of the store does."""

    org: _Org
    team: str
    model: _Model
    mark: str
    expect: dict[str, Any]

    def asked(self) -> int:
        """The prompts about the case's proposal the scripted model was sent. A tick
        reads every namespace of the store, so the count is taken by the mark."""
        return sum(self.mark in prompt for prompt in self.model.prompts)

    async def propose(self, key: str, text: str, **more: Any) -> dict[str, Any]:
        return await _propose(self.org, self.team, key, f"{self.mark} {text}", **more)

    async def status(self) -> dict[str, Any]:
        answer: dict[str, Any] = await self.org.call(
            "curator.status", namespace=self.team, sections=_SECTIONS
        )
        return answer

    async def listed(self, key: str) -> dict[str, Any]:
        """The one proposal of `key` in the admin's listing."""
        answer = await self.org.call("memory.proposals", namespace=self.team, memory_keys=[key])
        (proposal,) = answer["proposals"]
        row: dict[str, Any] = proposal
        return row

    async def opinion(self, key: str, text: str) -> tuple[dict[str, Any], dict[str, Any]]:
        """File a proposal and run one tick: the write's answer and the opinion
        `curator.status` then serves for it, which cost one scripted call."""
        filed = await self.propose(key, text)
        assert (await curator_worker.run_pass())["failed"] == 0
        served = await self.status()
        (opinion,) = served["opinions"]["items"]
        assert (opinion["memory_id"], opinion["memory_key"]) == (filed["memory_id"], key)
        assert (served["opinions"]["withheld"], _opinion_counts(served)) == ([], (1, 0))
        assert self.asked() == 1
        return filed, opinion

    async def withheld(self, filed: dict[str, Any], key: str) -> None:
        """`curator.status` lists no verdict for the proposal and one withheld entry,
        with the reason the case is labelled with and that reason's title."""
        after = await self.status()
        assert after["opinions"]["items"] == []
        reason = self.expect["withheld"]
        assert after["opinions"]["withheld"] == [
            {
                "memory_id": filed["memory_id"],
                "memory_key": key,
                "reason": reason,
                "title": WITHHELD_TITLES[reason],
            }
        ]
        assert _opinion_counts(after) == (0, 1)


def _ticks_in_process() -> None:
    """Leave out a case that runs the curator's tick under the Postgres memory
    authority. The tick runs in the test process, which the suite does against a server
    under the ClickHouse authority only: there the rows the tick reads are stored when
    the write answers, and under Postgres they are published afterwards."""
    if os.environ.get("LOOM_PG_DSN"):
        pytest.skip(
            "The case runs the curator's tick in the test process, which the suite does "
            "under the ClickHouse memory authority only; run it against a server under "
            "that authority"
        )


@pytest.fixture
async def followed(
    control_plane_url: str, mint_test_token: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Callable[[str], Awaitable[_Followed]]]:
    """Starts the recommendation case of a `change`, in a fresh org over HTTP. The
    in-process ClickHouse client is connected, as the fixture of the pass tests connects
    it: the tick and the model step read through it."""
    from server.core.ch import get_client

    ch = get_client()
    await ch.connect()

    async def start(change: str) -> _Followed:
        (case,) = [c for c in SET["recommendations"] if c["change"] == change]
        org, model = _Org(client, mint_test_token), _Model(_FITS)
        _asks(monkeypatch, model)
        team = await org.namespace("assist")
        await org.call("namespace.guide_set", namespace=team, content=_GUIDE, expected_revision=0)
        return _Followed(org, team, model, f"MARK-{uuid.uuid4().hex[:12]}", case["expect"])

    try:
        async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as client:
            yield start
    finally:
        await ch.disconnect()


@pytest.mark.asyncio
async def test_an_edit_removes_the_recommendation_with_proposal_changed(
    followed: Callable[[str], Awaitable[_Followed]],
) -> None:
    """Fails when a verdict is served for the edited proposal, when the withheld entry is
    missing or carries another reason, when the advice still reads `accept`, when the
    runs of the earlier text are still counted, or when a pass row is written after the
    edit."""
    _ticks_in_process()
    case = await followed("edit")
    expect, key, scope = case.expect, "release-freeze", {"namespace": case.team}
    filed, _ = await case.opinion(key, "Releases freeze on Thursday at noon.")
    # Graded runs that relied on the text the model read.
    session = f"graded-{key}"
    for n in range(expect["set_aside"]):
        asked = {"agent": "bot", "goal": f"rely on {key}, run {n + 1}", "session_id": session}
        run = await case.org.call("run.begin", **scope, **asked)
        done = {"run_id": run["run_id"], "status": "completed", "memories_used": [key]}
        await case.org.call("run.complete", **scope, **done)
    grade = {"session_id": session, "grade": "pass", "source": "maintainer"}
    assert (await case.org.call("run.grade", **scope, **grade))["graded"] == expect["set_aside"]
    before = await case.listed(key)
    assert (before["graded_passes"], before["graded_set_aside"]) == (expect["set_aside"], 0)
    assert (before["ready"], before["advice"]) == ("accept", "accept")
    passes = await case.org.passes(case.team)

    # A version's write time holds whole seconds: the edit is written in a later second
    # than the runs started.
    await _a_later_second()
    edited = await case.propose(key, "Releases freeze on Wednesday at noon.")
    assert edited["memory_id"] == filed["memory_id"]

    await case.withheld(filed, key)
    after = await case.listed(key)
    assert after["content_sha256"] != before["content_sha256"]
    assert (after["graded_passes"], after["graded_set_aside"]) == (0, expect["set_aside"])
    assert (after["ready"], after["advice"]) == ("", expect["advice"])
    assert expect["advice_reason"] in _codes(after)
    # No call after the edit: no prompt about the proposal, and no pass ran to make one.
    assert case.asked() - 1 == expect["calls"]
    assert await case.org.passes(case.team) == passes


@pytest.mark.asyncio
async def test_a_new_evidence_revision_removes_it_with_evidence_changed(
    followed: Callable[[str], Awaitable[_Followed]],
) -> None:
    """Fails when the verdict given under the earlier revision of the guide is still
    served, when the entry reads `proposal_changed`, when the proposal's text, hash or
    advice moved with the guide, or when a pass row is written after the new revision."""
    _ticks_in_process()
    case = await followed("guide")
    key = "rollback-first"
    filed, opinion = await case.opinion(key, "Roll back before you debug a failed release.")
    assert opinion["guide_revision"] == 1
    before, passes = await case.listed(key), await case.org.passes(case.team)

    saved = await case.org.call(
        "namespace.guide_set", namespace=case.team, content=_GUIDE + " Two.", expected_revision=1
    )
    assert saved["revision"] == 2

    await case.withheld(filed, key)
    unmoved = ("value_preview", "content_sha256", "advice", "advice_reasons")
    after = await case.listed(key)
    assert {at: after[at] for at in unmoved} == {at: before[at] for at in unmoved}
    assert case.mark in after["value_preview"]
    assert case.asked() - 1 == case.expect["calls"]
    assert await case.org.passes(case.team) == passes


@pytest.mark.asyncio
async def test_unchanged_inputs_return_the_stored_recommendation_with_no_call(
    followed: Callable[[str], Awaitable[_Followed]],
) -> None:
    """Fails when the model step asks again about a proposal whose text and guide are
    the ones it holds an opinion on, when it stores a second opinion, or when the served
    verdict, reason or guide revision differs from the stored one."""
    _ticks_in_process()
    case = await followed("none")
    key = "review-before-merge"
    _, opinion = await case.opinion(key, "A release waits for a second review.")

    # The step a pass runs, for this namespace alone and with no chosen ids.
    work = await curator_opinions.run_step(case.org.org, case.team, time.monotonic())
    assert (work.llm_calls, work.opinions, work.unanswered) == (case.expect["calls"], [], [])
    assert case.asked() - 1 == case.expect["calls"]

    served = await case.status()
    assert (served["opinions"]["items"] == [opinion]) is case.expect["served"]
    assert (served["opinions"]["withheld"], _opinion_counts(served)) == ([], (1, 0))


@pytest.mark.asyncio
async def test_a_reader_without_the_source_is_served_only_that_it_is_unavailable(
    followed: Callable[[str], Awaitable[_Followed]], mint_test_token: Callable[..., str]
) -> None:
    """Fails when the narrowed reader's answer holds the thread's id or the mark of the
    conversation's text, when its `source` differs from a deleted source's, or when the
    reason is missing."""
    case = await followed("reader")
    expect, key, scope = case.expect, "ship-day", {"namespace": case.team}
    who = SET["people"]["narrowed"]
    reader = mint_test_token(
        org=case.org.org,
        namespaces=[case.team],
        roles=[who["role"]],
        subject=who["subject"],
        is_service_account=not who["human"],
        read_scope=who["read_scope"],
        read_user_id=who["read_user_id"],
    )
    thread, said = f"thr-{uuid.uuid4().hex[:12]}", f"SAID-{uuid.uuid4().hex[:12]}"
    # The conversation is another user's; the proposal is filed where the reader lists it.
    await case.org.call("conversation.set_logging", **scope, enabled=True)
    turn = {"agent": "bot", "thread_id": thread, "role": "user", "user_id": "user-other"}
    await case.org.call("conversation.append", **scope, **turn, content=f"{said} We ship Tuesdays.")
    stated = {"source_trace": f"conversation:{thread}", "user_id": who["read_user_id"]}
    await case.propose(key, "Releases ship on Tuesday mornings.", **stated)

    async def source_state(state: str) -> dict[str, Any] | None:
        # Under the Postgres authority a write reaches the list after it answers.
        answer = await case.org.call("memory.proposals", **scope, memory_keys=[key])
        found = [p["source"] for p in answer["proposals"] if p["source"]["state"] == state]
        return found[0] if found else None

    whole = await eventually(
        lambda: source_state("readable"), description="the conversation read as the source"
    )
    assert (whole["kind"], whole["refs"]) == ("conversation", [thread])

    r = await case.org.client.post(
        "/v1/memory.proposals",
        json={"org": case.org.org, **scope},
        headers={"Authorization": f"Bearer {reader}"},
    )
    assert r.status_code == 200, r.text[:400]
    (served,) = r.json()["proposals"]
    assert served["memory_key"] == key and case.mark in served["value_preview"]
    assert (served["source"]["state"], len(served["source"]["refs"])) == (
        expect["source_state"],
        expect["refs"],
    )
    assert expect["advice_reason"] in _codes(served)
    # Nothing of the source in the answer as sent: neither its id nor its text.
    assert thread not in r.text and said not in r.text

    # A deleted source reads the same to the administrator as this one did to the reader.
    gone = {"agent": "bot", "thread_id": thread, "confirm_thread_id": thread}
    await case.org.call("conversation.delete", **scope, **gone, user_id="user-other")
    deleted = await eventually(
        lambda: source_state(expect["source_state"]),
        description="the deleted conversation read as unavailable",
    )
    assert deleted == served["source"]
    assert expect["advice_reason"] in _codes(await case.listed(key))
    # The case runs no pass: the scripted model was sent nothing about the proposal.
    assert case.asked() == expect["calls"]
