"""Graded run outcomes and fact proposals, end to end.

A proposal is written, hidden from default reads, served on request, relied
on by two runs, graded by session, listed with its graded counts, left alone
under the manual default, accepted by an independent human administrator, and rejected
on a fail at `reject_after_fails`. A regrade with the same verdict is a no-op,
and a later run.complete keeps the grade.

The graded counts are of a proposal's current text: proposing the key again with other
text sets the earlier runs aside, for the listing's advice and for the owner policy's
rejection alike, and a queue at the scan cap reads the history of its rows in slices.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.auth.jwt import mint_token
from server.core import ch_params
from server.settings import settings
from server.settings.catalog import OP_BUDGETS_P99_MS
from tests.integration._eventually import eventually
from tests.integration._resources import past_rate_limit, unique_org


async def _call(c: httpx.AsyncClient, op: str, body: dict[str, Any], expect: int = 200) -> Any:
    r = await c.post(f"/v1/{op}", json=body)
    assert r.status_code == expect, f"{op}: {r.status_code} {r.text[:400]}"
    return r.json()


def _keys(out: dict[str, Any]) -> list[str]:
    return [h["memory_key"] for h in out.get("results", [])]


@pytest.mark.asyncio
async def test_proposal_lifecycle_on_graded_runs(control_plane_url: str, mint_test_token) -> None:
    org, ns = unique_org("grades-test"), f"grades-{uuid.uuid4().hex[:6]}"
    ident = {"org": org, "namespace": ns, "agent": "w"}
    scope = {"org": org, "namespace": ns}
    author = mint_test_token(org=org, roles=["admin"], subject="proposer")
    reviewer = mint_token(
        subject="reviewer",
        org=org,
        namespaces=[ns],
        roles=["admin"],
        ttl_seconds=600,
        is_service_account=False,
    )
    async with httpx.AsyncClient(
        base_url=control_plane_url, timeout=60, headers={"Authorization": f"Bearer {author}"}
    ) as c:
        await _call(c, "namespace.register", {**scope, "owner_email": "t@example.com"})
        await _call(
            c,
            "memory.set",
            {
                **ident,
                "memory_key": "fact_a",
                "value": "Merges of wide parts are throttled by the pool",
            },
        )
        wrote = await _call(
            c,
            "memory.set",
            {
                **ident,
                "memory_key": "lesson_p1",
                "proposed": True,
                "value": "Check patch parts before trusting the codes-first vector read",
            },
        )
        assert wrote["status"] == "proposed"
        refused = await _call(
            c,
            "memory.set",
            {**ident, "memory_key": "fact_a", "value": "other", "proposed": True},
            expect=409,
        )
        assert "KEY_HOLDS_FACT" in str(refused)

        query = {**ident, "query": "patch parts codes-first vector read", "top_k": 10}

        async def _served(body: dict[str, Any]) -> bool:
            return "lesson_p1" in _keys(await _call(c, "memory.search", body))

        # Searchable first (the embedding insert is async), then: hidden by default.
        await eventually(
            lambda: _served({**query, "include_proposed": True}),
            description="proposal served under include_proposed",
        )
        assert not await _served(query)

        run_ids = []
        for i in (1, 2):
            rid = (
                await _call(c, "run.begin", {**ident, "goal": f"review {i}", "session_id": "pr_1"})
            )["run_id"]
            await _call(
                c,
                "run.complete",
                {
                    **scope,
                    "run_id": rid,
                    "status": "completed",
                    "memories_used": ["lesson_p1", "fact_a"],
                },
            )
            run_ids.append(rid)
        await _call(c, "run.begin", {**ident, "goal": "still open", "session_id": "pr_1"})
        grade = {
            **scope,
            "session_id": "pr_1",
            "grade": "pass",
            "source": "maintainer",
            "ref": "finding_x",
        }
        g = await _call(c, "run.grade", grade)
        assert (g["graded"], g["skipped_active"], g["memories_counted"]) == (2, 1, 2)
        assert g["proposals_decided"] == []  # manual by default
        again = await _call(c, "run.grade", grade)
        assert (again["graded"], again["unchanged"]) == (0, 2)

        listing = await _call(c, "memory.proposals", scope)
        p1 = {p["memory_key"]: p for p in listing["proposals"]}["lesson_p1"]
        assert (p1["graded_passes"], p1["graded_fails"], p1["ready"]) == (2, 0, "accept")
        assert listing["policy"]["mode"] == "manual"

        # a run.complete sent again credits nothing and keeps the grade
        resent = await _call(
            c,
            "run.complete",
            {**scope, "run_id": run_ids[0], "status": "completed", "memories_used": ["lesson_p1"]},
        )
        assert resent["already_closed"] is True
        run = (await _call(c, "run.get", {**scope, "run_id": run_ids[0]}))["run"]
        assert run["grade"] == "pass" and run["grade_source"] == "maintainer"
        assert len((await _call(c, "run.list", {**scope, "grade": "ungraded"}))["runs"]) == 1

        await _call(
            c,
            "namespace.register",
            {
                **scope,
                "owner_email": "t@example.com",
                "proposal_policy": {
                    "mode": "auto",
                    "min_passes": 2,
                    "max_fails": 0,
                    "reject_after_fails": 1,
                },
            },
        )
        decided = (await _call(c, "run.grade", grade))["proposals_decided"]
        assert decided == []
        assert (await _call(c, "memory.get", {**ident, "memory_key": "lesson_p1"}))[
            "status"
        ] == "proposed"
        async with httpx.AsyncClient(
            base_url=control_plane_url, timeout=60, headers={"Authorization": f"Bearer {reviewer}"}
        ) as review:
            accepted = await _call(
                review,
                "memory.proposal_decide",
                {
                    **scope,
                    "decision": "accept",
                    "memory_keys": ["lesson_p1"],
                    "approved_sha256": {"lesson_p1": p1["content_sha256"]},
                },
            )
            assert accepted["decided"] == 1, accepted
        assert (await _call(c, "memory.get", {**ident, "memory_key": "lesson_p1"}))[
            "status"
        ] == "active"
        await eventually(lambda: _served(query), description="accepted fact served by default")

        await _call(
            c,
            "memory.set",
            {
                **ident,
                "memory_key": "lesson_p2",
                "proposed": True,
                "value": "Always rebuild the index after every insert",
            },
        )
        rid = (await _call(c, "run.begin", {**ident, "goal": "review 3", "session_id": "pr_2"}))[
            "run_id"
        ]
        await _call(
            c,
            "run.complete",
            {**scope, "run_id": rid, "status": "completed", "memories_used": ["lesson_p2"]},
        )
        failed = await _call(
            c, "run.grade", {**scope, "run_id": rid, "grade": "fail", "source": "reviewer"}
        )
        assert [(d["memory_key"], d["decision"]) for d in failed["proposals_decided"]] == [
            ("lesson_p2", "reject")
        ]
        assert (await _call(c, "memory.get", {**ident, "memory_key": "lesson_p2"}))[
            "status"
        ] == "rejected"

        p3 = await _call(
            c,
            "memory.set",
            {
                **ident,
                "memory_key": "lesson_p3",
                "proposed": True,
                "value": "Prefer the EXCHANGE TABLES swap for repartitions",
            },
        )
        async with httpx.AsyncClient(
            base_url=control_plane_url, timeout=60, headers={"Authorization": f"Bearer {reviewer}"}
        ) as review:
            out = await _call(
                review,
                "memory.proposal_decide",
                {
                    **scope,
                    "decision": "accept",
                    "memory_keys": ["lesson_p3", "fact_a", "nope"],
                    "approved_sha256": {"lesson_p3": p3["content_sha256"]},
                },
            )
        by = {r["memory_key"]: r for r in out["results"]}
        assert out["decided"] == 1 and by["lesson_p3"]["status"] == "active"
        assert not by["fact_a"]["decided"] and by["nope"]["code"] == "not_found"


@pytest.mark.asyncio
async def test_run_grade_needs_exactly_one_target(control_plane_url: str, mint_test_token) -> None:
    org = unique_org("grades-test")
    token = mint_test_token(org=org, roles=["admin"])
    async with httpx.AsyncClient(
        base_url=control_plane_url, timeout=30, headers={"Authorization": f"Bearer {token}"}
    ) as c:
        base = {"org": org, "namespace": "grades-x", "grade": "pass"}
        await _call(c, "run.grade", base, expect=422)
        await _call(c, "run.grade", {**base, "run_id": "a", "session_id": "b"}, expect=422)
        await _call(c, "run.grade", {**base, "run_id": "no-such-run"}, expect=404)


# ---------------------------------------------------------------- the counts follow the text


class _Trial:
    """One namespace with an administrator's client: proposes a key, runs and grades a
    run that relied on it, and lists the key's proposal. Every call waits out a rate
    limit, which is not what these tests are about."""

    def __init__(self, client: httpx.AsyncClient, org: str, namespace: str) -> None:
        self.client = client
        self.scope = {"org": org, "namespace": namespace}
        self.ident = {**self.scope, "agent": "w"}

    async def call(self, op: str, body: dict[str, Any]) -> Any:
        r = await past_rate_limit(lambda: self.client.post(f"/v1/{op}", json=body))
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        return r.json()

    async def register(self, **more: Any) -> None:
        await self.call("namespace.register", {**self.scope, "owner_email": "t@example.com"} | more)

    async def propose(self, key: str, value: str) -> None:
        wrote = await self.call(
            "memory.set", {**self.ident, "memory_key": key, "proposed": True, "value": value}
        )
        assert wrote["status"] == "proposed"

    async def graded_run(self, key: str, grade: str) -> list[dict[str, Any]]:
        """A run that relied on `key`, graded `grade`: what the owner policy decided."""
        run_id = (await self.call("run.begin", {**self.ident, "goal": f"try {key}"}))["run_id"]
        await self.call(
            "run.complete",
            {**self.scope, "run_id": run_id, "status": "completed", "memories_used": [key]},
        )
        graded = await self.call(
            "run.grade", {**self.scope, "run_id": run_id, "grade": grade, "source": "reviewer"}
        )
        assert graded["graded"] == 1
        decided: list[dict[str, Any]] = graded["proposals_decided"]
        return decided

    async def listed(self, key: str) -> dict[str, Any]:
        answer = await self.call("memory.proposals", {**self.scope, "memory_keys": [key]})
        [proposal] = answer["proposals"]
        row: dict[str, Any] = proposal
        return row


async def _a_later_second() -> None:
    """Returns once the clock stands in a later second. A version's write time holds whole
    seconds, and a run counts when it started in the second its text was written or later:
    an edit that must set a run aside is written in a later second than the run started."""
    now = time.time()
    # To the next second's start, and past it by more than a timer's slack.
    await asyncio.sleep(math.floor(now) + 1.05 - now)
    assert int(time.time()) > int(now)


def _counts(proposal: dict[str, Any]) -> tuple[int, int, int]:
    return proposal["graded_passes"], proposal["graded_fails"], proposal["graded_set_aside"]


def _codes(proposal: dict[str, Any]) -> list[str]:
    return [reason["code"] for reason in proposal["advice_reasons"]]


@pytest.fixture
async def trial(control_plane_url: str, mint_test_token: Callable[..., str]) -> Any:
    org, namespace = unique_org("text-floor"), f"trial-{uuid.uuid4().hex[:6]}"
    token = mint_test_token(org=org, roles=["admin"], subject="proposer")
    async with httpx.AsyncClient(
        base_url=control_plane_url, timeout=60, headers={"Authorization": f"Bearer {token}"}
    ) as client:
        yield _Trial(client, org, namespace)


async def test_an_edited_proposal_loses_ready_and_says_proposal_changed(trial: _Trial) -> None:
    """Fails when a proposal that two graded runs passed still reads `ready: accept` after
    it is proposed again with other text, when the two runs are counted as passes or not
    counted as set aside, when the row lacks either reason, or when a run graded after
    the edit is set aside too."""
    await trial.register()
    await trial.propose("lesson_edit", "Check patch parts before trusting the vector read")
    for _ in range(2):
        assert await trial.graded_run("lesson_edit", "pass") == []
    before = await trial.listed("lesson_edit")
    assert (_counts(before), before["ready"]) == ((2, 0, 0), "accept")
    assert "policy_ready" in _codes(before) and "proposal_changed" not in _codes(before)
    assert before["last_graded_at"]

    await _a_later_second()
    await trial.propose("lesson_edit", "Check patch parts after every lightweight update")
    edited = await trial.listed("lesson_edit")
    assert edited["content_sha256"] != before["content_sha256"]
    assert _counts(edited) == (0, 0, 2)
    assert (edited["ready"], edited["advice"], edited["last_graded_at"]) == ("", "", "")
    assert [c for c in _codes(edited) if c in ("untested", "proposal_changed", "policy_ready")] == [
        "untested",
        "proposal_changed",
    ]
    titles = {r["code"]: r["title"] for r in edited["advice_reasons"]}
    assert titles["proposal_changed"] == "Earlier runs set aside"

    # A run that starts after the edit relied on the new text: it counts.
    assert await trial.graded_run("lesson_edit", "pass") == []
    after = await trial.listed("lesson_edit")
    assert _counts(after) == (1, 0, 2) and after["last_graded_at"]
    assert "untested" not in _codes(after) and "proposal_changed" in _codes(after)


async def test_a_policy_does_not_reject_for_failures_of_earlier_text(trial: _Trial) -> None:
    """Under `reject_after_fails: 2`. Fails when a failed run of the text a proposal
    replaced and one failed run of its current text reject it, or when a second failure
    of the current text does not."""
    policy = {"mode": "auto", "min_passes": 2, "max_fails": 0, "reject_after_fails": 2}
    await trial.register(proposal_policy=policy)
    await trial.propose("lesson_retry", "Always rebuild the index after every insert")
    assert await trial.graded_run("lesson_retry", "fail") == []

    await _a_later_second()
    await trial.propose("lesson_retry", "Rebuild the index once a batch of inserts has landed")
    assert await trial.graded_run("lesson_retry", "fail") == []
    pending = await trial.listed("lesson_retry")
    assert _counts(pending) == (0, 1, 1) and pending["ready"] == ""
    got = await trial.call("memory.get", {**trial.ident, "memory_key": "lesson_retry"})
    assert got["status"] == "proposed"

    decided = await trial.graded_run("lesson_retry", "fail")
    # The decision reports the counts of the text it rejected.
    assert decided == [
        {"memory_key": "lesson_retry", "decision": "reject", "passes": 0, "fails": 2}
    ]
    got = await trial.call("memory.get", {**trial.ident, "memory_key": "lesson_retry"})
    assert got["status"] == "rejected"


_QUEUE = 2000
_EDITED = 500
_STRESS_READS = 20
_HISTORY = "FROM loom.memory_versions"


def _seed_edited_queue(ch_client: Any, org: str, namespace: str) -> tuple[list[str], list[str]]:
    """2,000 pending proposals under keys of 200 characters, written straight to the store
    as no op writes thousands inside a test's time; the first 500 were proposed with other
    text an hour before their current text. Graded runs: one that named every edited key
    and one that named every second edited key started before the edit, and two that
    named every key passed after it. Answers the keys and the keys edited."""
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    first, edit, later = (now - timedelta(hours=h) for h in (3, 2, 1))
    version = int(first.timestamp() * 1_000_000_000)
    keys = [f"lesson_{i:04d}_" + "k" * 188 for i in range(_QUEUE)]
    assert all(len(key) == 200 for key in keys)
    edited = keys[:_EDITED]
    ids = [str(uuid.uuid4()) for _ in keys]
    columns = ["org", "namespace", "agent", "memory_id", "memory_key", "memory_type", "value"]
    columns += ["status", "actor", "content_sha256", "created_at", "updated_at", "version"]

    def row(i: int, text: str, written: datetime, v: int) -> list[Any]:
        head = [org, namespace, "release-bot", ids[i], keys[i], "lesson", json.dumps(text)]
        return [*head, "proposed", "process:seed", uuid.uuid4().hex * 2, first, written, v]

    ch_client.insert(
        "loom.memory",
        [row(i, f"What the team agreed about {i}", first, version + i) for i in range(_QUEUE)],
        column_names=columns,
    )
    # The edit: a later version of the same row with other text.
    ch_client.insert(
        "loom.memory",
        [
            row(i, f"What the team now says about {i}", edit, version + _QUEUE + i)
            for i in range(_EDITED)
        ],
        column_names=columns,
    )
    runs = [
        ("before-all", edited, "fail", first + timedelta(minutes=10)),
        ("before-half", edited[::2], "pass", first + timedelta(minutes=20)),
        ("after-1", keys, "pass", later),
        ("after-2", keys, "pass", later + timedelta(minutes=1)),
    ]
    ch_client.insert(
        "loom.agent_runs",
        [
            [
                org,
                namespace,
                "release-bot",
                run_id,
                "completed",
                used,
                grade,
                started,
                now,
                version + n,
            ]
            for n, (run_id, used, grade, started) in enumerate(runs)
        ],
        column_names=["org", "namespace", "agent", "run_id", "status", "memories_used"]
        + ["grade", "started_at", "graded_at", "version"],
    )
    return keys, edited


async def test_a_listing_of_2000_proposals_500_edited_reads_the_history_in_slices(
    control_plane_url: str, mint_test_token: Callable[..., str], ch_client: Any
) -> None:
    """A queue at the scan cap, a quarter of it edited. Fails when `only: "ready"` or a
    page of 500 without it is refused at the field limit, when a call reads the history in
    another number of statements than its identities fill slices, when the count set aside
    is wrong for one of the 500 edited rows or a run of earlier text counts as a pass or a
    fail, or when a page of 500 is over the op's budget at the 95th percentile of 20 calls."""
    assert _QUEUE == settings.memory_proposals_scan_cap
    org, namespace = unique_org("text-floor"), f"queue-{uuid.uuid4().hex[:6]}"
    scope = {"org": org, "namespace": namespace}
    token = mint_test_token(org=org, roles=["admin"], subject="proposer")
    keys, edited = _seed_edited_queue(ch_client, org, namespace)
    set_aside = {key: 2 - i % 2 for i, key in enumerate(edited)}

    async with httpx.AsyncClient(
        base_url=control_plane_url, timeout=120, headers={"Authorization": f"Bearer {token}"}
    ) as client:

        async def read(**asked: Any) -> httpx.Response:
            body = {**scope, "limit": 500} | asked
            r = await past_rate_limit(lambda: client.post("/v1/memory.proposals", json=body))
            assert r.status_code == 200, r.text[:400]
            return r

        async def every_row_listed() -> bool:
            return bool((await read(count_only=True)).json()["total"] == _QUEUE)

        await eventually(every_row_listed, max_wait=60, description="2,000 proposals counted")

        def check(r: httpx.Response, total: int = _QUEUE) -> list[str]:
            """The keys of an answer's 500 rows or fewer, each with the counts of its
            current text."""
            answer = r.json()
            assert answer["total"] == total and "degraded" not in answer
            for p in answer["proposals"]:
                # Two passes after the current text was written, whatever ran before it.
                want = (2, 0, set_aside.get(p["memory_key"], 0))
                assert _counts(p) == want, p["memory_key"]
                assert p["ready"] == "accept"
                assert ("proposal_changed" in _codes(p)) == (p["memory_key"] in set_aside)
            return [p["memory_key"] for p in answer["proposals"]]

        ready = await read(only="ready")
        took, requests = [], []
        for _ in range(_STRESS_READS):
            started = time.perf_counter()
            page = await read()
            took.append(time.perf_counter() - started)
            requests.append(page.headers["X-Request-Id"])
        assert len(check(page)) == 500 and len(check(ready)) == 500
        # Every edited row, read by key: as many keys a call as one parameter carries.
        by_key: list[str] = []
        for part in (edited[:250], edited[250:]):
            by_key += check(await read(memory_keys=part), total=250)
        assert sorted(by_key) == edited

    ch_client.command("SYSTEM FLUSH LOGS query_log")

    def history_statements(request: str) -> int:
        [(n,)] = ch_client.query(
            "SELECT count() FROM system.query_log WHERE type = 'QueryFinish'"
            " AND position(log_comment, {rid:String}) > 0"
            " AND position(query, {needle:String}) > 0",
            parameters={"rid": request, "needle": _HISTORY},
        ).result_rows
        return int(n)

    def slices(of: list[str]) -> int:
        """The slices one parameter carries the identities of the keys `of` in."""
        identities = sorted(("release-bot", "", "", key, "ab" * 32) for key in of)
        return len(list(ch_params.chunks(identities)))

    assert slices(keys[:500]) > 1
    assert history_statements(requests[-1]) == slices(keys[:500])
    assert history_statements(ready.headers["X-Request-Id"]) == slices(keys)
    p95 = sorted(took)[math.ceil(len(took) * 0.95) - 1]
    budget = OP_BUDGETS_P99_MS["memory.proposals"] * settings.latency_budget_multiplier / 1000
    print(
        f"\nmemory.proposals, a page of 500 of {_QUEUE} proposals, {_EDITED} of them edited,"
        f" {_STRESS_READS} calls: p50 {sorted(took)[len(took) // 2] * 1000:.0f} ms,"
        f" p95 {p95 * 1000:.0f} ms, budget {budget * 1000:.0f} ms"
    )
    assert p95 <= budget, (
        f"a page of 500 took {p95 * 1000:.0f} ms at p95, budget {budget * 1000:.0f} ms"
    )
