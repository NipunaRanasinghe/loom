"""sdk/python/examples/knowledge_factory.py against a live server, with a person's token
and two service accounts' tokens the test mints: the result document, the reads a team
runs without the script, preflight against real authorization, and the cleanup.

Skips without LOOM_BASE_URL."""

from __future__ import annotations

import asyncio
import copy
import json
import secrets
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import httpx
import pytest
import pytest_asyncio

from server.auth.jwt import mint_token
from tests.integration._eventually import eventually, overrides_adopted, term_leg_joined
from tests.integration._resources import (
    decided_nothing_for_a_writer,
    memory_rows,
    past_rate_limit,
    unique_org,
)
from tests.integration._spawn import loom_server
from tests.knowledge_factory_example import comparable, load_example

pytestmark = pytest.mark.slow

SUBJECTS = {"reviewer": "kf-reviewer", "curator": "sa:kf-curator", "reporter": "sa:kf-reporter"}
TEAM, OWN = "kf-team", "kf-reporter"
ANOTHER_FORM = "Which accounts are active?"
# The opens sent at once, and the tries each takes before it gives up.
OPENS = 20
# The copies of the person's turn sent at once, and the tries each takes.
TURNS = 20
# The tries an accept sent beside another takes before it gives up.
ACCEPT_TRIES = 20
# The runs opened, searched, closed and graded while the read by revision is repeated.
RUNS_WHILE_READING = 10


def token(org: str, subject: str, namespaces: list[str], role: str, **claims: Any) -> str:
    """A flat token; a service account's unless `human` is given. The `mint_test_token`
    fixture mints service accounts only and lives for one test: the reviewer is a
    person, a scoped token carries `ns_roles`, and the module's tests share two runs."""
    human = bool(claims.pop("human", False))
    return mint_token(
        subject=subject,
        org=org,
        namespaces=namespaces,
        roles=[role],
        ttl_seconds=3600,
        is_service_account=not human,
        **claims,
    )


def read(path: Path) -> dict[str, Any]:
    return dict(json.loads(path.read_text()))


@dataclass
class Setup:
    """A fresh org with the two names and the three tokens of the guide, and what one
    command of the example left."""

    base: str
    path: Path
    org: str = ""
    keys: dict[str, str] = field(default_factory=dict)
    code: int = -1
    result: dict[str, Any] = field(default_factory=dict)
    # The case `run` names with `--case`, '' runs the default one, and its flags.
    case: str = ""
    options: tuple[str, ...] = ()
    # The two namespaces of the run: runs that share an org name their own.
    team: str = TEAM
    own: str = OWN
    # The `run.reliance` answer of each agent turn's run, by turn name.
    receipts: dict[str, httpx.Response] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.org = self.org or unique_org("kf")
        made = {
            "reviewer": token(self.org, SUBJECTS["reviewer"], [self.team], "admin", human=True),
            "curator": token(self.org, SUBJECTS["curator"], [self.team], "writer"),
            "reporter": token(self.org, SUBJECTS["reporter"], [self.team, self.own], "writer"),
        }
        self.keys = {**made, **self.keys}

    def flags(self, *roles: str) -> list[str]:
        out = ["--result", str(self.path), "--base-url", self.base]
        for role in roles:
            out += [f"--{role}-api-key", self.keys[role]]
        return out

    async def run(self, example: ModuleType) -> Setup:
        names = ["--org", self.org, "--team-namespace", self.team]
        names += ["--reporter-namespace", self.own]
        chosen = [*(["--case", self.case] if self.case else []), *self.options]
        self.code = await example.main(["run", *self.flags(*SUBJECTS), *names, *chosen])
        self.result = read(self.path)
        return self

    async def cleanup(self, example: ModuleType) -> tuple[int, dict[str, Any]]:
        """With the two tokens `cleanup` takes: the curator's is no flag of it."""
        owners = self.flags("reviewer", "reporter")
        code = await example.main(["cleanup", *owners, "--accept-org-cache-loss"])
        return code, read(self.path)

    async def send(self, who: str, op: str, /, **body: Any) -> httpx.Response:
        """One op with `who`'s token, in the team namespace unless the body names one."""
        identity = {"org": self.org, "namespace": self.team, "agent": f"kf-{who}"}
        headers = {"Authorization": f"Bearer {self.keys[who]}"}
        async with httpx.AsyncClient(base_url=self.base, timeout=120, headers=headers) as client:
            return await client.post(f"/v1/{op}", json={**identity, **body})

    async def call(self, who: str, op: str, /, **body: Any) -> dict[str, Any]:
        """`send`, for a call that must succeed. A run may have spent the namespace's
        burst just before it, so a call a rate limit refuses waits and is sent again."""
        got = await past_rate_limit(lambda: self.send(who, op, **body))
        assert got.status_code == 200, f"{op} as {who}: {got.status_code} {got.text}"
        return dict(got.json())

    async def absent(self, role: str, namespace: str) -> bool:
        return (await self.call(role, "namespace.get", namespace=namespace))["found"] is False

    def misses(self) -> set[tuple[str, str]]:
        return {(m["kind"], m["what"]) for m in self.result["stages"][0]["misses"]}

    def checks(self) -> dict[str, bool]:
        return {check["name"]: check["passed"] for check in self.result["checks"]}


@pytest.fixture(scope="module")
def example() -> ModuleType:
    return load_example()


@pytest.fixture(scope="module")
def expected(example: ModuleType) -> dict[str, Any]:
    return dict(json.loads((example.FIXTURE / "expected.json").read_text()))


@pytest.fixture(scope="module")
def results(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("knowledge-factory")


@pytest_asyncio.fixture(scope="module")
async def first(example: ModuleType, control_plane_url: str, results: Path) -> Setup:
    """A whole run whose rows stay, for the reads."""
    return await Setup(control_plane_url, results / "first.json").run(example)


@pytest_asyncio.fixture(scope="module")
async def second(example: ModuleType, control_plane_url: str, results: Path) -> Setup:
    """A whole run in another org, which `cleaned` then erases."""
    return await Setup(control_plane_url, results / "second.json").run(example)


@pytest_asyncio.fixture(scope="module")
async def cleaned(example: ModuleType, second: Setup) -> tuple[int, dict[str, Any]]:
    return await second.cleanup(example)


@pytest.fixture(scope="module")
def trace_log_url() -> Iterator[str]:
    with loom_server("kf-trace-log", {"LOOM_SEARCH_TRACE_LOG_ENABLED": "true"}) as url:
        yield url


@pytest_asyncio.fixture(scope="module")
async def traced(example: ModuleType, trace_log_url: str, results: Path) -> Setup:
    """A whole run on a server whose `run.get` holds what a search returned to a run."""
    return await Setup(trace_log_url, results / "traced.json").run(example)


# ---- the run ----------------------------------------------------------------------------


async def test_the_example_passes_against_a_live_server(
    first: Setup, expected: dict[str, Any]
) -> None:
    result = first.result
    assert first.code == 0, [check for check in result["checks"] if not check["passed"]]
    assert comparable(result) == expected["result"]
    # Every gating coverage entry is exercised in a run that passed.
    assert result["qualified"] is True
    gating = [entry for entry in result["coverage"].values() if entry["gates_qualified"]]
    assert gating and all(entry["exercised"] for entry in gating)
    assert result["runs"]["run_2"]["report"] == expected["reports"]["week-2"]
    passed = first.checks()
    # Only an admin accepts a plan or decides a proposal, and the refusals changed nothing.
    refused = ("curator_accept_refused", "reporter_accept_refused")
    assert all(passed[name] for name in (*refused, "curator_proposal_decide_refused"))
    assert passed["published_definition_unchanged_by_the_review_checks"]
    # A proposal's own writer accepts it only as their own acceptance.
    assert passed["reviewer_accepts_its_own_proposal_only_as_its_own"]
    # An accept names the plan its reviewer read: a rejected plan and the hash of an
    # earlier plan are refused.
    assert passed["accept_of_the_rejected_plan_refused"]
    assert passed["accept_with_the_first_hash_refused_with_the_current_hash"]
    assert passed["reviewer_read_the_amended_plan"] and passed["published_hash_is_the_amended_hash"]
    # The investigation wrote no row: readers were served the reported revision while the
    # plan awaited review, so no row was in a review window to observe.
    assert passed["reported_revision_served_while_the_plan_awaits_review"]
    assert passed["definitions_list_unchanged_while_the_plan_awaits_review"]
    assert result["observations"] == {}
    # The pass, its repeat by a new client, the report and the repeated report ran.
    ran = ("curation_pass", "interrupted_pass_retry", "report", "repeated_report")
    assert [result["coverage"][name]["exercised"] for name in ran] == [True] * 4
    assert result["stages"][3]["status"] == "passed"
    assert passed["reopened_pass_is_the_same_correction_and_plan"]
    assert passed["second_submit_returns_the_same_report"]
    assert passed["resolve_before_publication_refused"]
    # An approval does not outlive the evidence it named: the accept after the source
    # edit was refused, its plan reads stale, and the next attempt cites the new revision.
    assert passed["source_document_edited"] and passed["accept_after_the_source_edit_refused"]
    assert passed["plan_reads_stale_and_the_definition_is_unchanged"]
    assert passed["next_attempt_cites_the_new_source_revision"]
    assert passed["published_plan_cites_the_updated_source"]
    assert result["stages"][5]["stale_reason"] == "superseded"
    # The second accept of the applied plan published nothing and was refused.
    assert passed["second_accept_publishes_nothing"] and passed["audit_log_holds_one_publication"]
    assert result["stages"][6]["second_accept"]["state"] == "refused"
    # The rejected plan, the stale plan and the applied one are three corrections.
    states = [attempt["plan_state"] for attempt in result["stages"][5]["corrections"]]
    assert states == ["rejected", "stale", "awaiting_review"]
    assert len(set(result["ids"]["correction_ids"])) == 3
    # One request id per call the stages sent.
    for entry in result["stages"]:
        if entry["status"] == "passed":
            assert entry["request_ids"] and all(entry["request_ids"])


async def test_the_reads_of_the_guide_show_what_the_result_says(
    example: ModuleType, first: Setup
) -> None:
    runs, links = first.result["runs"], {link["name"]: link for link in first.result["links"]}
    used = [example.DEFINITION_KEY, example.PROCEDURE_KEY]
    definition = {"agent": "-", "memory_key": example.DEFINITION_KEY}
    amended = example.load_fixture()[0]["curation.json"]["amended"]

    failed = (await first.call("reporter", "run.get", run_id=runs["run_1"]["run_id"]))["run"]
    assert (failed["grade"], failed["memories_used"]) == ("fail", used)
    reflection = f"reflection:{runs['run_1']['run_id']}"
    problem = await first.call("reporter", "memory.get", memory_key=reflection)
    assert problem["value"]["evidence"] == [example.DEFINITION_KEY]
    # The reporter's own sentence, and not the person's turn the report holds.
    texts = example.load_fixture()[0]["curation.json"]
    assert problem["value"]["what_failed"] == [texts[example.OBSERVATION]]

    review = links["review"]["ref"]
    trace = f"correction:{review['correction_id']}:{example.PLAN_ITEM}"
    source = await first.call("reporter", "memory.provenance", **definition)
    document = await first.call("curator", "knowledge.get", source_uri=example.SOURCE_URI)
    # The published row names the address of the document its plan cited, and the plan.
    assert source["source_resource_id"] == example.SOURCE_URI
    assert (source["source_class"], source["source_trace"]) == ("derived", trace)
    assert document["doc_id"] == first.result["ids"]["doc_id"]
    assert document["revision"] == links["source_evidence"]["ref"]["revision"]

    # The correction as its opener and the reviewer read it; the reporter reads none.
    named = {"correction_id": review["correction_id"]}
    for who in ("curator", "reviewer"):
        got = (await first.call(who, "knowledge.corrections.get", **named))["correction"]
        assert got["opened_by"] == links["correction"]["ref"]["author"], who
        assert got["opened_by"] == f"process:{SUBJECTS['curator']}", who
        assert (got["plan_state"], got["plan_sha256"]) == (
            "applied",
            links["correction"]["ref"]["plan_sha256"],
        ), who
        [item] = got["plan"]
        assert (item["item"], item["action"], item["proposed"]) == ("definition", "revise", amended)
        # The one citation is of the source document at the revision the curator read.
        [citation] = item["citations"]
        cited = (citation["key"], citation["version"], citation["verdict"])
        assert cited == (example.SOURCE_URI, document["revision"], "found"), who
    hidden = await first.call("reporter", "knowledge.corrections.get", **named)
    assert (hidden["found"], hidden["correction"]) == (False, None)
    ids = first.result["ids"]["correction_ids"]
    listed = (await first.call("curator", "knowledge.corrections.list"))["items"]
    assert sorted(item["correction_id"] for item in listed) == sorted(ids)
    assert ids[-1] == review["correction_id"]
    # The attempt the source edit made stale, as the reviewer reads it: the plan cites
    # the revision before the edit, and its item's outcome carries the reason.
    assert document["revision"] == 2
    stale = (await first.call("reviewer", "knowledge.corrections.get", correction_id=ids[1]))[
        "correction"
    ]
    assert (stale["plan_state"], stale["actions"]) == ("stale", [])
    [cited] = stale["plan"][0]["citations"]
    assert (cited["key"], cited["version"]) == (example.SOURCE_URI, 1)
    assert (cited["verdict"], cited["reason"]) == ("unchecked", "superseded")
    [outcome] = stale["outcomes"]
    assert (outcome["item"], outcome["state"], outcome["reason"]) == (
        "definition",
        "stale",
        "superseded",
    )
    rejected = await first.call("curator", "knowledge.corrections.get", correction_id=ids[0])
    assert rejected["correction"]["plan_state"] == "rejected"

    row = await first.call("reviewer", "memory.get", **definition)
    published = links["published_revision"]["ref"]
    assert row["value"] == amended and row["actor"] == f"human:{SUBJECTS['reviewer']}"
    assert (row["version_text"], row["content_sha256"]) == (
        published["version"],
        published["sha256"],
    )
    lineage = await first.call("reviewer", "memory.lineage", **definition, scope="shared")
    assert lineage["promoted_by"] == f"human:{SUBJECTS['reviewer']}"
    assert lineage["promotion_event"] == review["promotion_event"]
    assert lineage["rationale"] == trace

    accepted = await first.call("reviewer", "audit.list", event_type="knowledge.corrections.apply")
    approval = [r for r in accepted["rows"] if r["request_id"] == review["audit_request_id"]]
    assert [r["actor"] for r in approval] == [SUBJECTS["reviewer"]]
    graded = await first.call("reviewer", "audit.list", event_type="run.grade")
    assert {r["actor"] for r in graded["rows"]} == {SUBJECTS["reviewer"]}

    # Every memory write of the reporter in the team namespace, by its two actors: the
    # reflection of run 1 and nothing else, and no row of the personal request's key.
    writer = example.spellings(SUBJECTS["reporter"], "process")
    since = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    by_reporter = await first.call(
        "reviewer", "audit.list", namespace=TEAM, actor=writer, since=since, limit=500
    )
    assert by_reporter["next_cursor"] is None and "ignored_args" not in by_reporter
    assert {r["actor"] for r in by_reporter["rows"]} == set(writer)
    wrote = [r for r in by_reporter["rows"] if r["event_type"] in example.MEMORY_WRITES]
    assert wrote and {r["actor"] for r in wrote} == {writer[1]}
    assert {json.loads(r["subject"])["memory_key"] for r in wrote} == {reflection}
    # The queue of each namespace, unfiltered: the one report, and none.
    queue = (await first.call("reviewer", "knowledge.reports.list"))["reports"]
    assert [r["report_id"] for r in queue] == [first.result["ids"]["report_id"]]
    own = await first.call("reporter", "knowledge.reports.list", namespace=OWN)
    assert (own["reports"], own["truncated"]) == ([], False)

    search = {**example.SEARCH, "query": example.QUESTION}
    served = await term_leg_joined(lambda: first.call("reporter", "memory.search", **search))
    assert served["term_leg"] == "complete" and example.governed_definition(served) == amended
    listed = (await first.call("reviewer", "memory.definitions.list"))["definitions"]
    assert [d["verdict"] for d in listed if d["memory_key"] == example.DEFINITION_KEY] == [
        "governed"
    ]
    passed = (await first.call("reporter", "run.get", run_id=runs["run_2"]["run_id"]))["run"]
    assert (passed["grade"], passed["memories_used"]) == ("pass", used)

    # The definition's runs by revision, as the reviewer reads them: run 1 failed under
    # the revision the report names, and the fresh run passed under another, the one
    # that resolved the report.
    named = {"kind": "memory", "key": example.DEFINITION_KEY}
    listing = await first.call("reviewer", "run.revision_runs", **named)
    report_id = first.result["ids"]["report_id"]
    (reported,) = holding(listing, runs["run_1"]["run_id"], "fail")
    (newest,) = holding(listing, runs["run_2"]["run_id"], "pass")
    assert reported is not newest
    assert report_id in reported["reports"]["ids"] and reported["reports"]["closed"] >= 1
    assert report_id in newest["resolved_reports"]
    # The result holds the same: each version is one of the revision that lists its run.
    outcomes = next(s for s in first.result["stages"] if s["stage"] == "evidence")[
        "revision_outcomes"
    ]
    assert outcomes["read"] == "run.revision_runs: runs_listed, reports"
    assert outcomes["reported"]["version"] in reported["versions"]
    assert outcomes["published"]["version"] in newest["versions"]
    assert outcomes["reported"]["report_id"] == report_id
    # The published copy and its source row hold one content: one revision lists both.
    assert published["version"] in newest["versions"]
    assert outcomes["published"]["version"] != published["version"]
    # Only an administrator of the namespace is served a revision's reports.
    plain = await first.call("reporter", "run.revision_runs", **named)
    assert plain["revisions"] and all(found["reports"] is None for found in plain["revisions"])


def holding(listing: dict[str, Any], run_id: str, grade: str) -> list[dict[str, Any]]:
    """The revisions of one `run.revision_runs` answer that list the run `run_id` with
    the grade `grade`, after checking that no revision lists it with another."""
    listed = [
        (revision, found["grade"])
        for revision in listing["revisions"]
        for found in revision["runs_listed"]
        if found["run_id"] == run_id
    ]
    assert {found for _, found in listed} <= {grade}, (run_id, listed)
    return [revision for revision, _ in listed]


async def searched_and_closed(setup: Setup, example: ModuleType, number: int) -> str:
    """A run of the reader with one search of the question under its label, completed
    with the definition as what it relied on. Returns the run's id."""
    session = f"kf-{setup.result['run']['id']}-by-revision-{number}"
    began = await setup.call("reporter", "run.begin", session_id=session, goal=example.GOAL)
    run_id = str(began["run_id"])
    identity = {"org": setup.org, "namespace": setup.team, "agent": "kf-reporter"}
    body = {**identity, **example.SEARCH, "query": example.QUESTION}
    headers = {"Authorization": f"Bearer {setup.keys['reporter']}", example.RUN_HEADER: run_id}
    async with httpx.AsyncClient(base_url=setup.base, timeout=120, headers=headers) as client:

        async def searched() -> dict[str, Any]:
            got = await past_rate_limit(lambda: client.post("/v1/memory.search", json=body))
            assert got.status_code == 200, got.text
            return dict(got.json())

        served = await term_leg_joined(searched)
    assert served["results"][0]["governed"] is True
    closing = {"status": "completed", "outcome": "none", "memories_used": [example.DEFINITION_KEY]}
    await setup.call("reporter", "run.complete", session_id=session, run_id=run_id, **closing)
    return run_id


async def test_the_read_by_revision_counts_each_run_once_while_runs_are_graded(
    example: ModuleType, first: Setup
) -> None:
    runs = first.result["runs"]
    own = {runs["run_1"]["run_id"]: "fail", runs["run_2"]["run_id"]: "pass"}
    named = {"kind": "memory", "key": example.DEFINITION_KEY}
    answers: list[dict[str, Any]] = []
    graded: dict[str, str] = {}
    written = asyncio.Event()

    async def reading() -> None:
        # One read after another, for as long as runs are written and graded.
        while not written.is_set():
            answers.append(await first.call("reviewer", "run.revision_runs", **named))

    async def grade(run_id: str, verdict: str) -> None:
        async def recorded() -> bool:
            # `run.grade` skips a run it reads as active, and then writes nothing.
            sent = {"grade": verdict, "source": example.GRADER, "reason": "A run by revision."}
            return (await first.call("reviewer", "run.grade", run_id=run_id, **sent))["graded"] == 1

        await eventually(recorded, description=f"the grade of the run {run_id}")
        graded[run_id] = verdict

    reader = asyncio.create_task(reading())
    try:
        for number in range(RUNS_WHILE_READING):
            run_id = await searched_and_closed(first, example, number)
            await grade(run_id, "fail" if number % 2 else "pass")
    finally:
        written.set()
        await reader
    assert len(graded) == RUNS_WHILE_READING and len(answers) > 1

    def consistent(answer: dict[str, Any], *, graded_meanwhile: bool = True) -> None:
        for revision in answer["revisions"]:
            counted = revision["grades"]
            assert set(counted) == {"pass", "fail", "ungraded"}
            # Every readable run is counted under one grade, whatever was graded meanwhile.
            assert sum(counted.values()) == revision["runs_readable"], revision
            ids = [found["run_id"] for found in revision["runs_listed"]]
            assert len(ids) == len(set(ids)), ids
            if graded_meanwhile:
                # The counts are of one statement and the listed rows are read after
                # it: a run graded between the two is counted as it was before.
                continue
            listed = [found["grade"] or "ungraded" for found in revision["runs_listed"]]
            assert {name: listed.count(name) for name in counted} == counted, revision
        # The example's two runs are each listed once, under one revision, as graded.
        for run_id, verdict in own.items():
            assert len(holding(answer, run_id, verdict)) == 1, run_id

    for answer in answers:
        consistent(answer)

    async def settled() -> dict[str, Any] | None:
        # A receipt is written after its search answered: read until every run is listed.
        answer = await first.call("reviewer", "run.revision_runs", **named)
        held = {f["run_id"] for revision in answer["revisions"] for f in revision["runs_listed"]}
        return answer if set(graded) <= held else None

    last = await eventually(settled, description="every graded run listed under a revision")
    # No grade is in flight now: the listed rows and the counts say the same.
    consistent(last, graded_meanwhile=False)
    (published,) = holding(last, runs["run_2"]["run_id"], "pass")
    for run_id, verdict in graded.items():
        # Each run was served the published definition, and holds the grade it was given.
        assert holding(last, run_id, verdict) == [published], run_id
    (reported,) = holding(last, runs["run_1"]["run_id"], "fail")
    assert reported is not published
    assert not {found["run_id"] for found in reported["runs_listed"]} & set(graded)


async def test_the_report_names_the_revision_read_and_the_revision_that_resolved_it(
    example: ModuleType, first: Setup
) -> None:
    """The report as Loom holds it once the run ended, read by the reviewer and by its
    reporter: the revision it was filed against, its evidence, who took it and the
    published revision that resolved it. The queue holds it once."""
    result = first.result
    assert first.code == 0, [check for check in result["checks"] if not check["passed"]]
    stages = {entry["stage"]: entry for entry in result["stages"]}
    report_id = result["ids"]["report_id"]
    run_1 = result["runs"]["run_1"]["run_id"]
    published = stages["publication"]["revision"]["version"]
    turn = example.load_fixture()[0]["curation.json"][example.PROBLEM_TURN]
    for who in ("reviewer", "reporter"):
        got = (await first.call(who, "knowledge.reports.get", report_id=report_id))["report"]
        assert (got["kind"], got["target_kind"]) == ("outdated", "memory"), who
        assert got["target_key"] == example.DEFINITION_KEY, who
        # The revision the reporter read: revision 1, as `memory.get` served its source row.
        assert got["target_version_text"] == stages["report"]["reported"]["version"], who
        assert got["target_version_text"] == stages["setup"]["revision"]["version"], who
        assert got["problem"] == turn and got["run_id"] == run_1, who
        assert got["evidence"] == [f"run:{run_1}", f"reflection:{run_1}"], who
        assert (got["reporter"], got["assignee"]) == (SUBJECTS["reporter"], SUBJECTS["reviewer"])
        # Resolved with the revision the correction's promotion published, which is not
        # the reported one: the target changed.
        assert (got["state"], got["resolution_revision"]) == ("resolved", published), who
        assert got["target_changed"] is True and got["target_readable"] is True, who
        # Filed, taken and resolved: the repeat and the refused resolution wrote no version.
        assert got["version"] == 3, who
    assert stages["report"]["handoff"] == {
        "report_id": report_id,
        "target": {
            "kind": "memory",
            "namespace": TEAM,
            "key": example.DEFINITION_KEY,
            "version": stages["report"]["reported"]["version"],
        },
    }
    # The second submit filed no second report about the definition.
    about = {"target_kind": "memory", "target_key": example.DEFINITION_KEY}
    queue = (await first.call("reviewer", "knowledge.reports.list", **about))["reports"]
    assert [(r["report_id"], r["state"]) for r in queue] == [(report_id, "resolved")]
    # Only its reporter and an administrator read a report, and only an administrator
    # changes one. The curator holds `writer` and filed none: its queue is empty.
    hidden = await first.call("curator", "knowledge.reports.get", report_id=report_id)
    assert hidden["found"] is False
    own = await first.call("curator", "knowledge.reports.list")
    assert (own["reports"], own["truncated"]) == ([], False)
    reopen = {"report_id": report_id, "action": "reopen", "reason": "Not an administrator."}
    refused = await first.send("curator", "knowledge.reports.update", **reopen)
    assert refused.status_code == 403, refused.text
    assert refused.json()["detail"]["code"] == "AUTH_INSUFFICIENT"
    after = (await first.call("reviewer", "knowledge.reports.get", report_id=report_id))["report"]
    assert (after["state"], after["version"]) == ("resolved", 3)


async def test_the_person_turn_report_against_a_live_server(
    example: ModuleType, expected: dict[str, Any], first: Setup
) -> None:
    """The report stage of a passing run, against what Loom holds once the run ended:
    the problem is the person's turn, the stage printed the reported revision beside
    the one run 1's receipt holds, and the personal request filed nothing and wrote
    nothing to the team."""
    result = first.result
    assert first.code == 0, [check for check in result["checks"] if not check["passed"]]
    stages = {entry["stage"]: entry for entry in result["stages"]}
    filed, run_1 = stages["report"], result["runs"]["run_1"]["run_id"]
    wanted = next(entry for entry in expected["result"]["stages"] if entry["stage"] == "report")
    assert filed["personal_request"] == wanted["personal_request"] and filed["not_made"] == []
    turn = (
        "no_report_before_the_problem_turn",
        "one_report_after_the_problem_turn",
        "audit_log_shows_the_setup_write",
        "reader_wrote_only_its_reflection_to_the_team",
        "personal_request_absent_from_the_team_namespace",
    )
    assert [first.checks()[name] for name in turn] == [True] * len(turn)

    # The reported revision is the source row's first, with its hash; the served one is
    # the shared copy the first promotion wrote, which `run.reliance` still lists.
    first_row = stages["setup"]["revision"]
    reported = {name: filed["reported"][name] for name in ("version", "sha256")}
    assert reported == {name: first_row[name] for name in reported}
    assert filed["reported"]["read"] == example.REPORTED_READ
    reliance = await first.call("reporter", "run.reliance", run_id=run_1)
    assert filed["served"] == example.served_revision(reliance, TEAM, example.DEFINITION_KEY)
    assert filed["served"] == stages["run_1"]["revision"]
    assert filed["served"]["version"] == stages["setup"]["copy"]["version"] != reported["version"]

    # The personal request is in the reporter's namespace. A read by key falls back to
    # the row of any agent, so the stage's two reads covered every row of the key in the
    # team namespace. Once the run ended the same reads find one row, written after the
    # report stage: the proposal the curator wrote in `review`, which the reviewer
    # rejected. The reporter wrote none.
    kept = await first.call(
        "reporter", "memory.get", namespace=OWN, memory_key=example.PERSONAL_KEY
    )
    assert kept["found"] is True
    for agent in (example.AGENTS["reporter"], "-"):
        there = await first.call(
            "reporter", "memory.get", agent=agent, memory_key=example.PERSONAL_KEY
        )
        row = (there["found"], there["agent"], there["status"])
        assert row == (True, example.AGENTS["curator"], "rejected"), agent


async def test_a_resolution_names_a_revision_newer_than_the_reported_one(first: Setup) -> None:
    """What `knowledge.reports.update` checks for `resolve`, on a row of its own: the
    reason the example reads while the row is unchanged, and that a row that was never
    promoted needs no shared copy, so its newer revision resolves the report."""
    key = "note/a-reported-note"
    row = {"agent": "-", "memory_key": key}
    await first.call("reviewer", "memory.set", **row, value={"note": "The first text."})
    read = await first.call("reporter", "memory.get", **row)
    reported = read["version_text"]
    filing = {"kind": "incorrect", "target_kind": "memory", "target_key": key}
    filing.update(target_version=reported, target_sha256=read["content_sha256"])
    filed = await first.call(
        "reporter", "knowledge.reports.submit", agent="-", problem="The note is wrong.", **filing
    )
    resolve = {"report_id": filed["report_id"], "action": "resolve"}

    async def refusal(revision: str) -> tuple[str, str]:
        got = await first.send(
            "reviewer", "knowledge.reports.update", **resolve, resolution_revision=revision
        )
        assert got.status_code == 422, got.text
        detail = got.json()["detail"]
        assert detail["code"] == "VALIDATION_FAILED"
        return str(detail["reason"]), str(detail["message"])

    said = f"the target has no revision newer than reported revision {reported}"
    assert await refusal(reported) == ("not_newer", said)
    unchanged = await first.call("reviewer", "knowledge.reports.get", report_id=filed["report_id"])
    assert (unchanged["report"]["state"], unchanged["report"]["version"]) == ("open", 1)

    # A writer's edit of a row that has no shared copy is the revision readers are
    # served: a resolution must name it, and one that does is accepted.
    await first.call("curator", "memory.set", **row, value={"note": "The second text."})
    edited = (await first.call("reviewer", "memory.get", **row))["version_text"]
    assert int(edited) > int(reported)
    said = f"readers are served revision {edited}, not {reported}"
    assert await refusal(reported) == ("not_served_revision", said)
    done = await first.call(
        "reviewer", "knowledge.reports.update", **resolve, resolution_revision=edited
    )
    assert (done["state"], done["version"]) == ("resolved", 2)


async def test_the_fresh_run_is_served_the_published_revision(
    example: ModuleType, first: Setup, ch_client: Any
) -> None:
    """Each run stage names the version `run.reliance` answers for the run's governed
    hit, and it is the version of the shared copy the last promotion before the run
    wrote, which the reviewer's search of the shared scope answered. The store's row is
    the independent check that run 2's is the copy of the correction."""
    result = first.result
    assert first.code == 0, [check for check in result["checks"] if not check["passed"]]
    assert result["coverage"]["revision_receipts"]["exercised"] is True
    passed = first.checks()
    assert passed["run_1_revision_recorded"] and passed["run_2_revision_recorded"]
    assert passed["run_1_served_the_published_copy"] and passed["run_2_served_the_published_copy"]

    stages = {entry["stage"]: entry for entry in result["stages"]}
    served = {name: stages[name]["revision"] for name in ("run_1", "run_2")}
    # The copy each promotion wrote, as the search with the term leg off answered it.
    copies = {"run_1": stages["setup"]["copy"], "run_2": stages["publication"]["copy"]}
    for name, promoted in copies.items():
        assert promoted["read"] == example.COPY_READ
        assert promoted["version"] == served[name]["version"], name
    # The source row each run's copy was promoted from, as `memory.get` answered it.
    source = {"run_1": stages["setup"]["revision"], "run_2": stages["publication"]["revision"]}
    for name, revision in served.items():
        run_id = result["runs"][name]["run_id"]
        report = await first.call("reporter", "run.reliance", run_id=run_id)
        items = {item["key"]: item for item in report["items"] if item["kind"] == "memory"}
        definition = items[example.DEFINITION_KEY]
        assert definition["state"] == "reported", name
        assert items[example.PROCEDURE_KEY]["state"] == "reported", name
        # One content. Its newest version is the copy the governed hit was served from.
        # A search that answered before the term leg served the copy returns the source
        # row as an ordinary hit: the same content, at the row's older version.
        [content] = definition["revisions"]
        assert content["versions"][-1] == revision["version"], name
        assert set(content["versions"][:-1]) <= {source[name]["version"]}, name

    rows = ch_client.query(
        "SELECT toString(version), value FROM loom.shared FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String}"
        " AND memory_key = {key:String} AND tombstoned_at IS NULL",
        parameters={"org": first.org, "ns": TEAM, "key": example.DEFINITION_KEY},
    ).result_rows
    [(published, value)] = rows
    assert json.loads(value) == example.load_fixture()[0]["curation.json"]["amended"]
    assert served["run_2"]["version"] == copies["run_2"]["version"] == published
    assert int(served["run_1"]["version"]) < int(published)
    # The same search, sent again, answers the copy's text at its search document's
    # version, which the promotion wrote at the copy's.
    search = {**example.COPY, "query": example.QUESTION}
    found = await first.call("reviewer", "memory.search", **search)
    assert found["term_leg"] == "off"
    assert example.copy_version(found, json.loads(value)) == published
    # The copy has a version of its own: `memory.get` answers the source row's.
    written = {revision["version"] for revision in source.values()}
    assert not written & {served["run_1"]["version"], served["run_2"]["version"]}


async def test_two_runs_in_two_orgs_give_the_same_result(first: Setup, second: Setup) -> None:
    assert first.org != second.org
    assert comparable(first.result) == comparable(second.result)
    ids = [setup.result["runs"]["run_2"]["run_id"] for setup in (first, second)]
    assert ids[0] != ids[1]


async def test_history_holds_one_content_hash_per_published_plan(
    example: ModuleType, first: Setup
) -> None:
    history = await first.call(
        "reviewer", "memory.history", agent="-", memory_key=example.DEFINITION_KEY
    )
    stages = {entry["stage"]: entry for entry in first.result["stages"]}
    # The investigation read the first definition and wrote none: neither the rejected
    # plan's text, the plan the source edit made stale nor the second accept of the
    # applied plan is a revision of the row.
    assert stages["investigation"]["revision"]["sha256"] == stages["setup"]["revision"]["sha256"]
    written = [stages[name]["revision"]["sha256"] for name in ("setup", "publication")]
    assert len(set(written)) == 2
    assert sorted(entry["content_sha256"] for entry in history["rows"]) == sorted(written)


async def test_two_accepts_sent_at_once_publish_one_revision(
    example: ModuleType,
    control_plane_url: str,
    first: Setup,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two clients of the reviewer accept the plan that awaits review at once, in an org
    of their own. An accept that meets the other in flight is answered 503, and one past
    the namespace's write burst 429: each names its wait and is sent again after it. One
    accept publishes; the other is answered the same row or the applied plan's state."""

    async def stopped(self: Any) -> None:
        raise example.Stop("failed", "stopped by the test")

    monkeypatch.setattr(example.Factory, "publication", stopped)
    held = await Setup(control_plane_url, tmp_path / "accepts.json").run(example)
    review, publication = held.result["stages"][5:7]
    assert held.code == 1 and publication["detail"] == "stopped by the test"
    waiting = review["corrections"][-1]
    assert (review["status"], waiting["plan_state"]) == ("passed", "awaiting_review")
    accept = {"correction_id": waiting["correction_id"], "approved_sha256": waiting["plan_sha256"]}

    async def accepted() -> httpx.Response:
        for _ in range(ACCEPT_TRIES):
            got = await held.send("reviewer", "knowledge.corrections.apply", **accept)
            if got.status_code not in (429, 503):
                return got
            await asyncio.sleep(got.json()["detail"]["retry_after_s"])
        raise AssertionError("an accept was asked to wait at every try")

    answers = await asyncio.gather(accepted(), accepted())
    named = []
    for got in answers:
        body = got.json() if got.status_code == 200 else got.json()["detail"]
        if got.status_code != 200:
            # The accept that came second, once the plan is applied.
            assert got.status_code == 409, got.text
            assert (body["code"], body["plan_state"]) == ("PRECONDITION_FAILED", "applied")
        names = ("state", "version_text", "content_sha256", "promotion_event")
        named.append([tuple(outcome[name] for name in names) for outcome in body["outcomes"]])
    assert 200 in [got.status_code for got in answers], [got.text for got in answers]
    # Both answers name the one row the plan's item published, and it is the row served.
    assert named[0] == named[1] and len(named[0]) == 1
    _, version, sha256, event = named[0][0]
    definition = {"agent": "-", "memory_key": example.DEFINITION_KEY}
    row = await held.call("reviewer", "memory.get", **definition)
    assert (row["version_text"], row["content_sha256"]) == (version, sha256)
    lineage = await held.call("reviewer", "memory.lineage", **definition, scope="shared")
    assert lineage["promotion_event"] == event

    async def history(setup: Setup) -> list[str]:
        got = await setup.call("reviewer", "memory.history", **definition)
        return sorted(entry["content_sha256"] for entry in got["rows"])

    async def listed() -> bool:
        return sha256 in await history(held)

    await eventually(listed, description="the published revision in the definition's history")
    # A history row per content hash, as many as after a run that accepted once.
    assert await history(held) == await history(first)


async def test_twenty_opens_of_one_pass_at_once_are_one_correction(
    example: ModuleType,
    control_plane_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Twenty hosts of the curator open the pass on the inputs the investigation opens,
    at once, in an org of their own. An open that meets another in flight is answered
    503, and one past the namespace's write burst 429: each names its wait and is sent
    again after it."""

    async def stopped(self: Any) -> None:
        raise example.Stop("failed", "stopped by the test")

    monkeypatch.setattr(example.Factory, "investigation", stopped)
    held = await Setup(control_plane_url, tmp_path / "opens.json").run(example)
    assert held.code == 1 and held.result["stages"][4]["detail"] == "stopped by the test"
    row = await held.call("curator", "memory.get", agent="-", memory_key=example.DEFINITION_KEY)
    inputs = [f"memory:{row['memory_id']}", f"document:{example.SOURCE_URI}"]

    async def opened() -> dict[str, Any]:
        for _ in range(OPENS):
            got = await held.send("curator", "knowledge.corrections.open", inputs=inputs)
            if got.status_code == 200:
                return dict(got.json())
            assert got.status_code in (429, 503), got.text
            await asyncio.sleep(got.json()["detail"]["retry_after_s"])
        raise AssertionError("an open was asked to wait at every try")

    answers = await asyncio.gather(*(opened() for _ in range(OPENS)))
    [correction_id] = {answer["correction"]["correction_id"] for answer in answers}
    # One open wrote the correction and every other read it.
    assert [answer["resumed"] for answer in answers].count(False) == 1
    assert {answer["correction"]["state"] for answer in answers} == {"open"}
    listed = (await held.call("curator", "knowledge.corrections.list"))["items"]
    assert [item["correction_id"] for item in listed] == [correction_id]


async def test_twenty_copies_of_the_problem_turn_file_one_report(
    example: ModuleType,
    control_plane_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Twenty clients with the reporter's token submit the person's turn against the
    revision the reporter read, at once, in an org of their own. A submit that meets
    another in flight is answered 503, and one past the namespace's write burst 429:
    each names its wait and is sent again after it. Every answer names one report, and
    the reviewer's queue holds one."""

    async def stopped(self: Any) -> None:
        raise example.Stop("failed", "stopped by the test")

    monkeypatch.setattr(example.Factory, "report", stopped)
    held = await Setup(control_plane_url, tmp_path / "turns.json").run(example)
    assert held.code == 1 and held.result["stages"][3]["detail"] == "stopped by the test"
    row = await held.call("reporter", "memory.get", agent="-", memory_key=example.DEFINITION_KEY)
    run_1 = held.result["runs"]["run_1"]["run_id"]
    filing = {
        "agent": "-",
        "run_id": run_1,
        "kind": "outdated",
        "target_kind": "memory",
        "target_key": example.DEFINITION_KEY,
        "target_version": row["version_text"],
        "target_sha256": row["content_sha256"],
        "problem": example.load_fixture()[0]["curation.json"][example.PROBLEM_TURN],
        "evidence": [f"run:{run_1}", f"reflection:{run_1}"],
    }

    async def submitted() -> dict[str, Any]:
        for _ in range(TURNS):
            got = await held.send("reporter", "knowledge.reports.submit", **filing)
            if got.status_code == 200:
                return dict(got.json())
            assert got.status_code in (429, 503), got.text
            await asyncio.sleep(got.json()["detail"]["retry_after_s"])
        raise AssertionError("a submit was asked to wait at every try")

    answers = await asyncio.gather(*(submitted() for _ in range(TURNS)))
    [report_id] = {answer["report_id"] for answer in answers}
    # One submit filed the report and every other read it: none wrote a version.
    assert {(answer["state"], answer["version"]) for answer in answers} == {("open", 1)}
    queue = await held.call("reviewer", "knowledge.reports.list", limit=200)
    assert [found["report_id"] for found in queue["reports"]] == [report_id]
    assert queue["truncated"] is False
    own = await held.call("reporter", "knowledge.reports.list", namespace=held.own, limit=200)
    assert own["reports"] == []


async def test_term_forms_are_served_or_miss_silently(example: ModuleType, first: Setup) -> None:
    fixture = example.load_fixture()[0]
    amended = fixture["curation.json"]["amended"]

    async def searched(query: str) -> dict[str, Any]:
        return await term_leg_joined(
            lambda: first.call("reporter", "memory.search", **example.SEARCH, query=query)
        )

    alias = f"How many {amended['aliases'][0]} signed in?"
    for query in (alias, example.QUESTION.upper()):
        found = await searched(query)
        assert found["term_leg"] == "complete", query
        assert example.governed_definition(found) == amended, query

    # Another form of the term is no error: the leg is complete and nothing is governed.
    missed = await searched(ANOTHER_FORM)
    assert missed["term_leg"] == "complete"
    assert not [hit for hit in missed["results"] if hit.get("governed")]
    blocked = example.weekly_report(
        example.governed_definition(missed),
        fixture["procedure.json"],
        fixture["curation.json"]["personal_request"],
        fixture["numbers/week-2.json"],
    )
    assert blocked == {"status": "blocked", "report": None}


async def test_harm_and_a_fail_grade_on_the_key_leave_the_governed_hit_first(
    example: ModuleType, first: Setup
) -> None:
    session = f"kf-extra-{first.org}"
    began = await first.call("reporter", "run.begin", session_id=session, goal="An extra run")
    closed = await first.call(
        "reporter",
        "run.complete",
        session_id=session,
        run_id=began["run_id"],
        status="completed",
        outcome="negative",
        memories_used=[example.DEFINITION_KEY],
    )
    assert closed["harm_applied"] == 1

    async def ended() -> bool:
        got = await first.call("reviewer", "run.get", run_id=began["run_id"])
        return got["run"]["status"] != "active"

    await eventually(ended, description="the closed run as the reviewer reads it")
    verdict = {"grade": "fail", "source": "fixture-grader", "reason": "An extra failed run."}
    graded = await first.call("reviewer", "run.grade", run_id=began["run_id"], **verdict)
    assert graded["graded"] == 1

    search = {**example.SEARCH, "query": example.QUESTION}
    found = await term_leg_joined(lambda: first.call("reporter", "memory.search", **search))
    amended = example.load_fixture()[0]["curation.json"]["amended"]
    assert found["results"][0]["governed"] is True
    assert example.governed_definition(found) == amended


async def test_the_proposers_acceptance_is_marked_and_a_second_persons_is_not(
    first: Setup,
) -> None:
    """The example's check reads no reason text. In the team namespace, whose review rule
    is off, the proposer's acceptance naming the hash its write answered is decided and
    marked `self_accepted`; a second person's acceptance of another of its proposals is
    decided unmarked."""

    async def accepted(who: str, key: str) -> list[tuple[bool, str, bool]]:
        note = {"note": f"A note its reviewer proposed: {key}."}
        wrote = await first.call(
            "reviewer", "memory.set", memory_key=key, value=note, proposed=True
        )
        accept = {"memory_keys": [key], "decision": "accept"}
        accept["approved_sha256"] = {key: wrote["content_sha256"]}
        got = await first.call(who, "memory.proposal_decide", **accept)
        assert got["decided"] == 1, got
        return [(f["decided"], f["status"], f["self_accepted"]) for f in got["results"]]

    assert await accepted("reviewer", "note/another-proposal") == [(True, "active", True)]
    first.keys["second"] = token(first.org, "kf-second-reviewer", [TEAM], "admin", human=True)
    assert await accepted("second", "note/a-third-proposal") == [(True, "active", False)]


async def test_the_role_alone_refuses_the_rejection_the_curator_sends(first: Setup) -> None:
    """The example's curator, a writer, rejects a proposal it did not capture, and a
    service account that holds `admin` accepts it: neither decides it, refused whole where
    the namespace is not the caller's own, and answered `not_writer` where it is, as every
    namespace of a server without sign-in is. The service account's rejection is
    decided."""
    key = "note/a-proposal-to-reject"
    note = {"note": "A note nobody accepts."}
    wrote = await first.call("curator", "memory.set", memory_key=key, value=note, proposed=True)
    read = {key: wrote["content_sha256"]}
    reject = {"memory_keys": [key], "decision": "reject", "reason": "Not needed."}
    reject["approved_sha256"] = read
    accept = {"memory_keys": [key], "decision": "accept", "approved_sha256": read}
    first.keys["admin"] = token(first.org, "sa:kf-admin", [TEAM], "admin")

    for who, decision in (("curator", reject), ("admin", accept)):
        refused = await first.send(who, "memory.proposal_decide", **decision)
        assert decided_nothing_for_a_writer(refused), f"{who}: {refused.text}"
    decided = await first.call("admin", "memory.proposal_decide", **reject)
    kept = [(found["decided"], found["status"]) for found in decided["results"]]
    assert (decided["decided"], kept) == (1, [(True, "rejected")])


async def test_returned_reports_the_suite_servers_branch(example: ModuleType, first: Setup) -> None:
    run_1 = first.result["runs"]["run_1"]
    got = await first.call("reviewer", "run.get", run_id=run_1["run_id"])
    assert run_1["returned"] == example.evidence_of(got, None)["returned"]


@pytest.mark.lite_zero_server_uuid  # `traced` starts a second server with the trace log on
async def test_returned_lists_labelled_reads_when_the_trace_log_is_on(
    example: ModuleType, traced: Setup, expected: dict[str, Any]
) -> None:
    """With the trace log on, `run.get` holds the search each run labelled."""
    assert traced.code == 0, [c for c in traced.result["checks"] if not c["passed"]]
    recorded = copy.deepcopy(traced.result)
    for run in recorded["runs"].values():
        returned = run.pop("returned")
        assert returned["state"] == "recorded" and returned["count"] == len(returned["keys"])
        assert example.DEFINITION_KEY in returned["keys"]
        assert run["client_reported"]["keys"] == [example.DEFINITION_KEY, example.PROCEDURE_KEY]
    want = copy.deepcopy(expected["result"])
    for run in want["runs"].values():
        assert run.pop("returned") == {"state": "not_recorded"}
    assert comparable(recorded) == want


# ---- preflight --------------------------------------------------------------------------


async def test_preflight_against_real_authorization(
    example: ModuleType, control_plane_url: str, tmp_path: Path
) -> None:
    def fresh(name: str, **curator: Any) -> Setup:
        """A setup of its own org; `curator` replaces the curator's role or claims."""
        held = Setup(control_plane_url, tmp_path / f"{name}.json")
        if curator:
            role = curator.pop("role", "writer")
            held.keys["curator"] = token(held.org, SUBJECTS["curator"], [TEAM], role, **curator)
        return held

    # A curator that could publish.
    admin = await fresh("admin", role="admin").run(example)
    assert ("token", "curator") in admin.misses()
    assert await admin.absent("reviewer", TEAM) and await admin.absent("reporter", OWN)

    # A scoped token: its claims do not say what it may do in the team namespace.
    scoped = fresh("scoped", ns_roles={TEAM: "writer", "elsewhere": "admin"})
    await scoped.run(example)
    named = [m for m in scoped.result["stages"][0]["misses"] if "scoped token" in m["detail"]]
    assert [(m["kind"], m["what"]) for m in named] == [("token", "curator")]
    assert await scoped.absent("reviewer", TEAM)

    # A team namespace that exists.
    exists = fresh("exists")
    about = {"owner_email": example.OWNER, "kind": "memory", "tags": [], "description": "Taken"}
    await exists.call("reviewer", "namespace.register", **about)
    await exists.run(example)
    assert ("namespace", TEAM) in exists.misses()

    # A grant that gives the curator admin on a team namespace that does not exist yet.
    granted = fresh("grant")
    await granted.call("reviewer", "grants.create", subject=SUBJECTS["curator"], role="admin")
    await granted.run(example)
    assert ("grant", TEAM) in granted.misses()
    assert await granted.absent("reviewer", TEAM)

    for held in (admin, scoped, exists, granted):
        # Each is the operator's to fix, and none sent a refusal probe or a write op.
        assert (held.code, held.result["status"]) == (3, "not_ready"), held.path.name
        assert [check["name"] for check in held.result["checks"]] == ["preflight_found_no_miss"]
        assert held.result["stages"][1]["status"] == "not_run"


async def test_a_reporter_namespace_that_holds_a_row_ends_not_ready_before_any_write(
    example: ModuleType, control_plane_url: str, tmp_path: Path
) -> None:
    held = Setup(control_plane_url, tmp_path / "in-use.json")
    # A row under the reporter's name that preflight cannot see: another subject's grant.
    held.keys["owner"] = token(held.org, "kf-someone", [OWN], "admin", human=True)
    await held.call("owner", "grants.create", namespace=OWN, subject="kf-reader", role="viewer")
    del held.keys["owner"]

    await held.run(example)
    assert (held.code, held.result["status"]) == (3, "not_ready")
    preflight, setup = held.result["stages"][:2]
    assert preflight["status"] == "passed" and setup["status"] == "not_ready"
    assert "choose a new suffix" in setup["detail"] and setup["request_id"]
    assert await held.absent("reviewer", TEAM) and await held.absent("reporter", OWN)

    # Nothing was written, so there is nothing to erase.
    code, record = await held.cleanup(example)
    assert (code, record["cleanup"], record["erasures"]) == (0, "completed", [])


# ---- cleanup ----------------------------------------------------------------------------


async def test_cleanup_erases_marked_namespaces_and_lists_what_remains(
    example: ModuleType, second: Setup, cleaned: tuple[int, dict[str, Any]]
) -> None:
    code, record = cleaned
    assert (code, record["cleanup"]) == (0, "completed")
    assert [e["namespace"] for e in record["erasures"]] == [TEAM, OWN]
    assert all((e["status"], e["residue_count"]) == ("completed", 0) for e in record["erasures"])
    # The cleanup keeps the run's own record.
    assert record["status"] == "passed" and record["checks"] == second.result["checks"]

    definition = {"agent": "-", "memory_key": example.DEFINITION_KEY}
    assert (await second.call("reviewer", "memory.get", **definition))["found"] is False
    personal = {"namespace": OWN, "memory_key": example.PERSONAL_KEY}
    assert (await second.call("reporter", "memory.get", **personal))["found"] is False

    # What an erasure keeps: the names, the audit rows and the ledger.
    assert not await second.absent("reviewer", TEAM) and not await second.absent("reporter", OWN)
    accepted = await second.call("reviewer", "audit.list", event_type="knowledge.corrections.apply")
    review = next(link for link in second.result["links"] if link["name"] == "review")
    assert review["ref"]["audit_request_id"] in [row["request_id"] for row in accepted["rows"]]
    # The corrections went with the namespace: the id of the applied one reads as missing.
    applied = {"correction_id": review["ref"]["correction_id"]}
    assert (await second.call("reviewer", "knowledge.corrections.get", **applied))["found"] is False
    remains = record["remains"]
    assert len(remains) == 5 and f"{TEAM}, {OWN}" in remains[0]
    assert all(e["erasure_id"] in remains[-1] for e in record["erasures"])


async def test_the_reporter_erases_its_own_namespace_on_its_registration_grant(
    second: Setup, cleaned: tuple[int, dict[str, Any]]
) -> None:
    erased = next(e for e in cleaned[1]["erasures"] if e["namespace"] == OWN)
    # The reporter's token names `writer`; the grant its registration wrote is `admin`.
    grants = (await second.call("reporter", "grants.list", namespace=OWN))["rows"]
    assert [(g["subject"], g["role"]) for g in grants] == [(SUBJECTS["reporter"], "admin")]
    receipt = {"namespace": OWN, "erasure_id": erased["erasure_id"]}
    status = await second.call("reporter", "erasure.status", **receipt)
    assert (status["status"], status["residue_count"]) == ("completed", 0)
    # Its grant does not reach the team namespace.
    request = {"scope_type": "namespace", "scope_value": TEAM, "requester": SUBJECTS["reporter"]}
    assert (await second.send("reporter", "erasure.request", **request)).status_code == 403


async def test_a_second_cleanup_sends_no_erasure(
    example: ModuleType,
    second: Setup,
    cleaned: tuple[int, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sent: list[str] = []
    send = httpx.AsyncClient.send

    async def recorded(self: httpx.AsyncClient, request: httpx.Request, **more: Any) -> Any:
        sent.append(request.url.path)
        return await send(self, request, **more)

    monkeypatch.setattr(httpx.AsyncClient, "send", recorded)
    code, record = await second.cleanup(example)
    assert (code, record["cleanup"]) == (0, "completed")
    assert record["erasures"] == cleaned[1]["erasures"]
    assert set(sent) == {"/v1/erasure.status"}


async def test_a_second_run_with_spent_names_is_not_ready(
    example: ModuleType, second: Setup, cleaned: tuple[int, dict[str, Any]], tmp_path: Path
) -> None:
    again = Setup(second.base, tmp_path / "again.json", second.org, dict(second.keys))
    await again.run(example)
    assert (again.code, again.result["status"]) == (3, "not_ready")
    assert again.misses() == {("namespace", TEAM), ("grant", TEAM), ("grant", OWN)}
    assert again.result["stages"][1]["status"] == "not_run"


@pytest_asyncio.fixture
async def partial(
    example: ModuleType, control_plane_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Setup:
    """A run stopped after the reporter's registration and before the reviewer's."""
    register = example.Factory.register

    async def stopped(self: Any, role: str, namespace: str) -> Any:
        if role == example.REVIEWER:
            raise example.Stop("failed", "stopped by the test")
        return await register(self, role, namespace)

    monkeypatch.setattr(example.Factory, "register", stopped)
    held = await Setup(control_plane_url, tmp_path / "partial.json").run(example)
    assert held.code == 1 and held.result["stages"][1]["detail"] == "stopped by the test"
    assert await held.absent("reviewer", TEAM) and not await held.absent("reporter", OWN)
    return held


async def test_cleanup_after_a_stop_between_the_two_registrations(
    example: ModuleType, partial: Setup
) -> None:
    code, record = await partial.cleanup(example)
    assert (code, record["cleanup"]) == (0, "completed")
    assert [e["namespace"] for e in record["erasures"]] == [OWN]
    assert await partial.absent("reviewer", TEAM)


async def test_cleanup_reads_an_erasure_whose_answer_was_lost_from_the_ledger(
    example: ModuleType, partial: Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    sent: list[str] = []
    send = httpx.AsyncClient.send

    async def lossy(self: httpx.AsyncClient, request: httpx.Request, **more: Any) -> Any:
        sent.append(request.url.path)
        answer = await send(self, request, **more)
        if request.url.path == "/v1/erasure.request":
            raise httpx.ReadError("the connection closed before the answer arrived")
        return answer

    monkeypatch.setattr(httpx.AsyncClient, "send", lossy)
    code, record = await partial.cleanup(example)
    assert (code, record["cleanup"]) == (0, "completed")
    # The erasure ran inside the request: its id comes from the ledger, not a second request.
    assert sent.count("/v1/erasure.request") == 1 and "/v1/erasure.list" in sent
    [erased] = record["erasures"]
    assert (erased["namespace"], erased["status"], erased["residue_count"]) == (OWN, "completed", 0)
    receipt = {"namespace": OWN, "erasure_id": erased["erasure_id"]}
    status = await partial.call("reporter", "erasure.status", **receipt)
    assert (status["found"], status["scope_value"]) == (True, OWN)


# ---- a call the rate limiter refused ------------------------------------------------------


async def test_a_write_a_rate_limit_refused_stores_nothing_and_is_stored_once_when_sent_again(
    example: ModuleType, control_plane_url: str, ch_client: Any
) -> None:
    """A namespace's limit admits one write and refills one every ten seconds. Another
    client's write takes it, so the write of a client with the example's options is
    answered 429 before its handler runs, and that client sends it again after the
    wait the refusal names. The first row is then as it was and the second holds one
    version, and the ledger holds the second write's refusals and one success under
    one request id. A limiter that refused after the handler ran would leave a second
    version, and a client that reported the refusal would leave no second row."""
    org, namespace = unique_org("kf"), f"kf-paced-{secrets.token_hex(4)}"
    key = token(org, SUBJECTS["curator"], [namespace], "writer")
    operator = token("*", "kf-operator", ["*"], "platform_admin")
    limit = {"namespace": namespace, "op_class": "memory"}
    identity = {"org": org, "namespace": namespace, "agent": "kf-curator"}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=120) as other:

        async def limited(**to: Any) -> httpx.Response:
            headers = {"Authorization": f"Bearer {operator}"}
            return await other.post(
                "/v1/admin/ratelimit.set", json={**limit, **to}, headers=headers
            )

        set_to = await limited(capacity=1, rate=0.1)
        assert set_to.status_code == 200, set_to.text
        await overrides_adopted()
        agent = example.Agent(
            *identity.values(), base_url=control_plane_url, api_key=key, **example.OPTIONS
        )
        try:
            one = {**identity, "memory_key": "note/one", "value": "one"}
            bearer = {"Authorization": f"Bearer {key}"}
            spent = await other.post("/v1/memory.set", json=one, headers=bearer)
            assert spent.status_code == 200, spent.text
            before = memory_rows(ch_client, org)
            two = await agent.call_with_meta("memory.set", memory_key="note/two", value="two")
            history = await agent.call_with_meta("memory.history", memory_key="note/two")
        finally:
            await agent.close()
            await limited(clear=True)
    # The first write landed, and the second was refused at least once.
    assert len(before) == 1 and two.attempts > 1
    after = memory_rows(ch_client, org)
    assert [row for row in after if row[4] == "note/one"] == before
    assert [row[4] for row in after] == ["note/one", "note/two"]
    assert len(history.data["rows"]) == 1

    async def ledgered() -> list[tuple[bool, str]]:
        rows = ch_client.query(
            "SELECT success, error_code FROM loom.agent_events"
            " WHERE org = {org:String} AND request_id = {request_id:String}"
            " ORDER BY success, error_code",
            parameters={"org": org, "request_id": two.request_id},
        ).result_rows
        found = [(bool(success), str(code)) for success, code in rows]
        return found if (True, "") in found else []

    rows = await eventually(ledgered, description="the second write's ledger rows")
    refusals = [row for row in rows if row == (False, "RATE_LIMITED")]
    assert refusals and rows == [*refusals, (True, "")]
