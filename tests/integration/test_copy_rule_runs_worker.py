"""The copy rule schedule worker against a running server and real rows: a pass runs
each rule whose schedule is live and due, on the owner's consent and standing, proposes
under the owner's name, records one row a run and writes the run's audit rows under the
worker's own name.

The pass runs in this process, as the supervisor would call it, on the store the server
under test writes to, to its end on the event loop every async test of the process runs
on. Under the Postgres authority a pass opens the process's Postgres pool, and a pool is
closed only from the loop that opened it: a pass on a loop of its own would leave a pool
no later test could close. The statement that names the due rules runs as the worker
runs it, and a rule of another test's org is dropped before its turn, so each test
asserts on the rules it made. A rule is made due through the store: its run row is moved
back in time. A schedule is stored only by a server that requires sign-in, so the file
skips elsewhere.

Skips without LOOM_BASE_URL (tests/integration/conftest.py).
"""

from __future__ import annotations

import asyncio
import importlib
import time
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.auth import revocation
from server.core import pg
from server.memory.app import copy_rule_unattended as unattended
from server.memory.domain.copy_rules import MAX_PENDING
from server.memory.store import copy_rules as rule_store
from server.memory.workers import copy_rule_runs as worker
from server.settings import settings
from server.workers import pass_context
from tests.integration._eventually import acl_change_adopted_async
from tests.integration._resources import require_independent_review, unique_org
from tests.integration.test_copy_rule_unattended import _Scheduled
from tests.integration.test_copy_rules_stored import (
    _insert,
    needs_sign_in,
    ok,
    person,
    run_of,
    store_runs,
    utc,
)

ACTOR = "process:copy-rule-runs"
# What a pass that reached no rule answers.
NOTHING = {
    "rules": 0,
    "runs": 0,
    "ran": 0,
    "waiting": 0,
    "refused": 0,
    "failed": 0,
    "skipped": 0,
    "errors": 0,
    "stopped_at": "",
    "still_due": 0,
}


class Pass:
    """The worker's pass over the orgs named so far, run to its end on the test's event
    loop: `await own_pass(org)` is one pass, `await own_pass.together(org)` two at once.
    Each pass runs in a pass context of its own, kept in `contexts`, as the supervisor
    would give it."""

    def __init__(self) -> None:
        self.orgs = set[str]()
        self.contexts: list[pass_context.PassContext] = []

    async def __call__(self, *orgs: str) -> dict[str, Any]:
        self.orgs.update(orgs)
        return await self._one()

    async def together(self, *orgs: str) -> list[dict[str, Any]]:
        self.orgs.update(orgs)
        return list(await asyncio.gather(self._one(), self._one()))

    async def _one(self) -> dict[str, Any]:
        with pass_context.ensure_pass(worker.WORKER) as ctx:
            self.contexts.append(ctx)
            return await worker.run_pass()


@pytest.fixture
async def own_pass(control_plane_url: str) -> AsyncIterator[Pass]:
    """The worker's pass, run in this process over the orgs a test names. The due
    statement runs as the worker runs it, with a limit that reaches the test's rules
    past every other test's, and a rule of another org is dropped before its turn. The
    revocation list is read as a server reads it at start."""
    from server.core.ch import get_client, set_query_tag

    needs_sign_in(control_plane_url)
    client = get_client()
    passes = Pass()
    selection = rule_store.due

    async def own(
        now: datetime, limit: int, *, refused: Sequence[str]
    ) -> list[tuple[str, str, str]]:
        due = await selection(now, 100_000, refused=refused)
        return [key for key in due if key[0] in passes.orgs][:limit]

    await client.connect()
    try:
        set_query_tag("test.copy_rule_runs")
        await revocation.refresh()
        # Its own patch: a test that undoes one of its own leaves this one in place.
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(rule_store, "due", own)
            yield passes
    finally:
        try:
            await client.disconnect()
        finally:
            # The Postgres pool a pass opened or found: closed on the loop that owns it.
            await pg.close_pool()


class _Due(_Scheduled):
    """`_Scheduled`, stored as a rule created and consented to three days ago: it never
    ran, so it is due."""

    def __init__(self, base: str, ch: Any, mint: Any, *keys: str) -> None:
        super().__init__(base, ch, mint, *keys)
        self.backdated()

    def twin(self, rule_id: str, **over: Any) -> None:
        """Another rule of the destination with this rule's stored row, under `rule_id`."""
        row = self.stored()
        times = {
            name: utc(row[name]) for name in ("created_at", "updated_at", "schedule_consented_at")
        }
        _insert(self.ch, "loom.memory_copy_rules", {**row, **times, "rule_id": rule_id, **over})

    def run_of(self, rule_id: str = "runbooks") -> dict[str, Any] | None:
        scope = {"org": self.org, "ns": self.team, "rule": rule_id}
        rows = self.ch.query(
            "SELECT * FROM loom.memory_copy_rule_runs FINAL WHERE org = {org:String} "
            "AND namespace = {ns:String} AND rule_id = {rule:String}",
            parameters=scope,
        ).named_results()
        return next((dict(row) for row in rows), None)


def _counts(done: dict[str, Any], *names: str) -> tuple[Any, ...]:
    return tuple(done[name] for name in names)


# ---------------------------------------------------------------- what a pass runs


async def test_a_pass_runs_a_due_rule_and_skips_one_not_due(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    due = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    later = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    # A run an hour ago, of a rule that runs every 24 hours.
    started = datetime.now(UTC) - timedelta(hours=1)
    store_runs(
        ch_client,
        [
            run_of(
                later.org, later.team, "runbooks", later.source, started, outcome="ran", reason=""
            )
        ],
    )
    done = await own_pass(due.org, later.org)
    assert done == {**NOTHING, "rules": 1, "runs": 1, "ran": 1}
    held = due.copies()["runbook/deploys"]
    assert (held["status"], held["actor"], held["source_trace"]) == (
        "proposed",
        "human:alice",
        "copy_rule:runbooks@1",
    )
    [stored] = due.runs()
    assert (stored["trigger"], stored["outcome"], stored["applied"], stored["pending"]) == (
        "schedule",
        "ran",
        1,
        1,
    )
    listed = due.listed()
    assert (listed["last_run"]["trigger"], listed["last_run"]["outcome"]) == ("schedule", "ran")
    assert utc(listed["next_due"]) == utc(stored["started_at"]) + timedelta(hours=24)
    # The rule that was not due kept its row and got no proposal.
    assert later.copies() == {}
    assert [(row["version"], row["outcome"]) for row in later.runs()] == [(1, "ran")]
    # Nothing is due now: the next pass reaches no rule.
    assert await own_pass(due.org, later.org) == NOTHING


async def test_two_people_a_rule_three_matches_and_two_passes(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    keys = ("runbook/deploys", "runbook/invoices", "runbook/pager")
    rule = _Due(control_plane_url, ch_client, mint_test_token, *keys)
    first = await own_pass(rule.org)
    assert _counts(first, "runs", "ran") == (1, 1)
    held = rule.copies()
    assert sorted(held) == list(keys)
    for row in held.values():
        assert (row["status"], row["actor"], row["source_trace"], row["requires_review"]) == (
            "proposed",
            "human:alice",
            "copy_rule:runbooks@1",
            1,
        )
    # The owner administers the destination by a grant, so only the independence rule,
    # which the destination requires, refuses her accept.
    boss = person(rule.org, ["*"], "boss", "org_admin")
    ok(
        control_plane_url,
        boss,
        "grants.create",
        {**rule.scope, "subject": "alice", "role": "admin"},
    )
    require_independent_review(ch_client, rule.org, rule.team)
    await acl_change_adopted_async()
    owner = person(rule.org, [rule.team, rule.source], "alice", "admin")
    r = rule.decide(owner, "accept", "runbook/deploys")
    assert r.status_code == 200, r.text
    assert (r.json()["decided"], r.json()["results"][0]["code"]) == (0, "not_independent")
    for key, decision in zip(keys, ("accept", "accept", "reject"), strict=True):
        r = rule.decide(rule.bob, decision, key)
        assert r.status_code == 200 and r.json()["decided"] == 1, r.text
    decided = {key: row["status"] for key, row in rule.copies().items()}
    assert decided == dict(zip(keys, ("active", "active", "rejected"), strict=True))
    # The second pass, a day later: nothing new to propose, and the decisions stand.
    rule.due_again()
    second = await own_pass(rule.org)
    assert _counts(second, "runs", "ran", "waiting") == (1, 1, 0)
    assert (rule.runs()[0]["applied"], rule.runs()[0]["pending"]) == (0, 0)
    assert {key: row["status"] for key, row in rule.copies().items()} == decided
    # An edit of the conditions ends the consent: the rule is not run again.
    edited = rule.saved(conditions={"key_prefix": "runbook/", "pinned": True})
    assert (edited["rule"]["revision"], edited["rule"]["schedule"]) == (2, None)
    rule.due_again()
    before = rule.runs()
    assert await own_pass(rule.org) == NOTHING
    assert rule.runs() == before


async def test_a_rule_that_holds_its_bound_of_undecided_proposals_waits(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    rule = _Due(control_plane_url, ch_client, mint_test_token)
    rule.many(MAX_PENDING + 3)
    first = await own_pass(rule.org)
    assert _counts(first, "runs", "ran") == (1, 1)
    assert (rule.runs()[0]["applied"], rule.runs()[0]["pending"]) == (MAX_PENDING, MAX_PENDING)
    rule.due_again()
    second = await own_pass(rule.org)
    assert _counts(second, "runs", "ran", "waiting") == (1, 0, 1)
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["applied"], stored["pending"]) == (
        "waiting",
        "deferred",
        0,
        MAX_PENDING,
    )
    # The worker decided nothing: every proposal still waits.
    statuses = [row["status"] for row in rule.copies().values()]
    assert statuses == ["proposed"] * MAX_PENDING


async def test_a_paused_rule_is_not_run(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    assert rule.saved(enabled=False)["rule"]["enabled"] is False
    assert await own_pass(rule.org) == NOTHING
    assert (rule.runs(), rule.copies()) == ([], {})
    # Resumed, the consent still stands and the next pass runs it.
    assert rule.saved(enabled=True)["rule"]["schedule"]["live"] is True
    assert _counts(await own_pass(rule.org), "runs", "ran") == (1, 1)
    assert sorted(rule.copies()) == ["runbook/deploys"]


async def test_a_pause_that_lands_after_the_due_read_stops_the_run(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owner pauses the rule after the pass read it as due. The run reads the rule
    again under its claim and makes nothing; a run of the row the pass read would
    propose."""
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    held = unattended.leases.holding

    def paused_first(name: str, **named: Any) -> Any:
        # Between the pass's read of the due rules and the run's claim.
        rule.saved(enabled=False)
        return held(name, **named)

    monkeypatch.setattr(unattended.leases, "holding", paused_first)
    done = await own_pass(rule.org)
    assert done == {**NOTHING, "rules": 1, "skipped": 1}
    assert (rule.runs(), rule.copies()) == ([], {})


async def test_a_restart_between_passes_changes_nothing(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    """The worker's module is loaded again between passes, as a new process loads it:
    what ran is not run again, and what became due is. Fails when a pass keeps what it
    did in the process."""
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    assert _counts(await own_pass(rule.org), "runs") == (1,)
    importlib.reload(worker)
    assert await own_pass(rule.org) == NOTHING
    rule.due_again()
    importlib.reload(worker)
    again = await own_pass(rule.org)
    assert _counts(again, "runs", "ran") == (1, 1)
    assert sorted(rule.copies()) == ["runbook/deploys"]


# ---------------------------------------------------------------- failures and bounds


async def test_one_failing_rule_does_not_stop_the_pass(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    # A second rule of the namespace, due a day after the first: it runs second.
    day = timedelta(days=1)
    row = rule.stored()
    rule.twin(
        "second",
        created_at=utc(row["created_at"]) + day,
        schedule_consented_at=utc(row["schedule_consented_at"]) + day,
    )
    insert = unattended.run_repo.insert

    async def first_fails(run: dict[str, Any], **named: Any) -> None:
        if run["rule_id"] == "runbooks":
            raise RuntimeError("the run row was not stored")
        await insert(run, **named)

    monkeypatch.setattr(unattended.run_repo, "insert", first_fails)
    done = await own_pass(rule.org)
    assert done == {**NOTHING, "rules": 2, "runs": 1, "ran": 1, "errors": 1}
    assert (rule.run_of("runbooks"), rule.run_of("second")["outcome"]) == (None, "ran")
    # The rule whose run raised kept no row, so it is due at the next pass.
    monkeypatch.setattr(unattended.run_repo, "insert", insert)
    assert _counts(await own_pass(rule.org), "rules", "runs", "errors") == (1, 1, 0)
    assert rule.run_of("runbooks")["outcome"] == "ran"


async def test_a_failed_run_is_retried_once_in_the_pass_and_is_due_again_in_an_hour(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    asked: list[str] = []

    async def unread(*_: Any) -> str:
        asked.append("standing")
        return "unverified"

    with monkeypatch.context() as patch:
        patch.setattr(unattended, "standing", unread)
        done = await own_pass(rule.org)
        # Not due inside the hour, whatever the interval.
        assert await own_pass(rule.org) == NOTHING
    assert done == {**NOTHING, "rules": 1, "runs": 1, "failed": 1}
    # Two attempts, one row.
    assert len(asked) == 2
    [stored] = rule.runs()
    assert (stored["outcome"], stored["reason"], stored["trigger"]) == (
        "failed",
        "standing_unverified",
        "schedule",
    )
    assert utc(rule.listed()["next_due"]) == utc(stored["started_at"]) + timedelta(hours=1)
    assert rule.copies() == {}
    # Due once the hour has passed.
    back = timedelta(minutes=61)
    moved = {
        "started_at": utc(stored["started_at"]) - back,
        "finished_at": utc(stored["finished_at"]) - back,
        "version": stored["version"] + 1,
    }
    store_runs(ch_client, [{**stored, **moved}])
    assert _counts(await own_pass(rule.org), "runs", "ran") == (1, 1)


async def test_a_pass_stopped_at_its_run_bound_leaves_the_rest_to_the_next(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Three due rules and a bound of two runs: the two longest due run, the pass says
    it stopped at its bound with work left and is behind, and the next pass runs the
    third and is not. Every due rule runs once."""
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    row, day = rule.stored(), timedelta(days=1)
    for rule_id, days in (("oldest", -1), ("newest", 1)):
        rule.twin(
            rule_id,
            created_at=utc(row["created_at"]) + days * day,
            schedule_consented_at=utc(row["schedule_consented_at"]) + days * day,
        )
    monkeypatch.setattr(settings, "copy_rule_runs_max_runs_per_pass", 2)
    first = await own_pass(rule.org)
    assert first == {
        **NOTHING,
        "rules": 2,
        "runs": 2,
        "ran": 2,
        "stopped_at": "runs",
        "still_due": 1,
    }
    ran = {rule_id: rule.run_of(rule_id) for rule_id in ("oldest", "runbooks", "newest")}
    assert ran["newest"] is None
    assert ran["oldest"]["started_at"] <= ran["runbooks"]["started_at"]
    second = await own_pass(rule.org)
    assert second == {**NOTHING, "rules": 1, "runs": 1, "ran": 1}
    assert [ctx.behind for ctx in own_pass.contexts] == [True, False]
    assert rule.run_of("newest")["outcome"] == "ran"
    # The first two were not run again.
    for rule_id in ("oldest", "runbooks"):
        assert rule.run_of(rule_id) == ran[rule_id]
    assert await own_pass(rule.org) == NOTHING


# ---------------------------------------------------------------- audit and authority


async def test_the_pass_writes_the_runs_audit_row_with_the_worker_as_actor(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    keys = ("runbook/deploys", "runbook/invoices")
    rule = _Due(control_plane_url, ch_client, mint_test_token, *keys)
    assert _counts(await own_pass(rule.org), "runs", "ran") == (1, 1)
    [(actor, subject)] = await asyncio.to_thread(rule.run_rows)
    assert actor == ACTOR
    rows = subject.pop("applied_rows")
    assert sorted(row["memory_key"] for row in rows) == list(keys)
    assert subject.pop("conditions_sha256")
    assert subject == {
        "rule_id": "runbooks",
        "revision": 1,
        "from_namespace": rule.source,
        "dry_run": False,
        "matched": 2,
        "would_apply": 0,
        "noop": 0,
        "refused": 0,
        "already_copied": 0,
        "truncated": False,
        "reasons": {},
        "applied": 2,
        "failed": 0,
        "pending": 0,
        "trigger": "schedule",
        "executed_as": "copy_rule:runbooks@1",
        "authorized_by": "alice",
    }
    named = ("trigger", "executed_as", "authorized_by")
    copied = rule.audit("memory.copy_to")
    assert sorted(one["memory_key"] for _, one in copied) == list(keys)
    for actor, one in copied:
        assert actor == ACTOR
        assert tuple(one[name] for name in named) == ("schedule", "copy_rule:runbooks@1", "alice")


async def test_a_scheduled_pass_proposes_under_the_postgres_authority(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The proposal a scheduled run writes where Postgres holds live memory, read back
    through the operations a reviewer uses: it waits for a decision, names the owner and
    the rule's revision, and holds the source's content."""
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10.0) as c:
        if (await c.get("/v1/health")).json().get("storage_authority") != "postgres":
            pytest.skip("the server under test is not of the Postgres authority")
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    # A second rule of the same selection, due after the first, and a bound of one run:
    # the first pass leaves it and is behind.
    row = rule.stored()
    later = {
        name: utc(row[name]) + timedelta(days=1) for name in ("created_at", "schedule_consented_at")
    }
    rule.twin("second", **later)
    monkeypatch.setattr(settings, "copy_rule_runs_max_runs_per_pass", 1)
    first = await own_pass(rule.org)
    assert _counts(first, "runs", "ran", "stopped_at") == (1, 1, "runs")
    assert own_pass.contexts[0].behind
    source = rule.wrote["runbook/deploys"]
    [proposal] = ok(control_plane_url, rule.bob, "memory.proposals", rule.scope)["proposals"]
    named = ("memory_key", "actor", "copied_from", "copy_rule", "content_sha256")
    assert {name: proposal[name] for name in named} == {
        "memory_key": "runbook/deploys",
        "actor": "human:alice",
        "copied_from": rule.source,
        "copy_rule": "runbooks@1",
        "content_sha256": source["content_sha256"],
    }
    [stored] = rule.runs()
    assert (stored["outcome"], stored["trigger"], stored["applied"], stored["pending"]) == (
        "ran",
        "schedule",
        1,
        1,
    )
    # The second rule finds the first one's proposal of the same memory and adds none.
    assert _counts(await own_pass(rule.org), "runs", "ran", "stopped_at") == (1, 1, "")
    assert not own_pass.contexts[1].behind
    second = rule.run_of("second")
    assert (second["outcome"], second["applied"]) == ("ran", 0)
    [again] = ok(control_plane_url, rule.bob, "memory.proposals", rule.scope)["proposals"]
    assert again["copy_rule"] == "runbooks@1"


# ---------------------------------------------------------------- the switch and the gate


async def test_the_switch_off_runs_nothing(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    read: list[Any] = []
    selection = rule_store.due

    async def counted(*asked: Any, **named: Any) -> Any:
        read.append(asked)
        return await selection(*asked, **named)

    monkeypatch.setattr(rule_store, "due", counted)
    with monkeypatch.context() as patch:
        patch.setattr(settings, "copy_rule_runs_enabled", False)
        assert await own_pass(rule.org) == {"idle": "turned_off"}
    assert (read, rule.runs(), rule.copies()) == ([], [], {})
    # Turned on, the next pass runs the rule: the switch is read by each pass.
    assert _counts(await own_pass(rule.org), "runs", "ran") == (1, 1)
    assert len(read) == 1


async def test_nothing_runs_until_every_replica_has_the_table(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fleet that cannot be read, or a replica below the migration of the run table,
    holds the pass: it reads no rule. The gate is asked for that migration."""
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    asked: list[int] = []
    read: list[Any] = []
    selection = rule_store.due

    async def behind(_: Any, migration: int) -> bool:
        asked.append(migration)
        return False

    async def counted(*args: Any, **named: Any) -> Any:
        read.append(args)
        return await selection(*args, **named)

    monkeypatch.setattr(rule_store, "due", counted)
    with monkeypatch.context() as patch:
        patch.setattr(worker, "fleet_at", behind)
        assert await own_pass(rule.org) == {"idle": "rollout"}
    assert (asked, read, rule.runs()) == ([worker.COPY_RULE_RUNS_MIGRATION], [], [])
    assert _counts(await own_pass(rule.org), "runs", "ran") == (1, 1)
    assert len(read) == 1


# ---------------------------------------------------------------- chaos


async def test_two_passes_at_once_run_each_rule_once(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    """Two supervisors for a moment: both passes read the rule as due, the claim lets
    one run it, and the other finds it being run or not due. One run row, and every
    proposal once."""
    keys = ("runbook/deploys", "runbook/invoices")
    rule = _Due(control_plane_url, ch_client, mint_test_token, *keys)
    one, other = await own_pass.together(rule.org)
    assert (one["rules"], other["rules"]) == (1, 1)
    assert (one["runs"] + other["runs"], one["skipped"] + other["skipped"]) == (1, 1)
    assert one["errors"] + other["errors"] == 0
    [stored] = rule.runs()
    assert (stored["outcome"], stored["applied"]) == ("ran", 2)
    ids = ch_client.query(
        "SELECT memory_key, uniqExact(memory_id) AS ids, count() AS versions FROM loom.memory "
        "WHERE org = {org:String} AND namespace = {ns:String} AND agent = '-' "
        "GROUP BY memory_key ORDER BY memory_key",
        parameters={"org": rule.org, "ns": rule.team},
    ).result_rows
    assert [tuple(row) for row in ids] == [(key, 1, 1) for key in keys]
    assert len(await asyncio.to_thread(rule.run_rows)) == 1


async def test_a_rule_another_pass_ran_since_the_read_is_not_run_again(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One pass reads the rule as due, and a second pass runs it whole before the first
    reaches it. The first reads the run row again under the claim and finds the rule
    not due. Fails when a pass runs what its own read named without that second read."""
    rule = _Due(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    selection = rule_store.due
    between: list[dict[str, Any]] = []

    async def overtaken(
        now: datetime, limit: int, *, refused: Sequence[str]
    ) -> list[tuple[str, str, str]]:
        keys = await selection(now, limit, refused=refused)
        if not between:
            between.append({})
            between[0] = await worker.run_pass()
        return keys

    monkeypatch.setattr(rule_store, "due", overtaken)
    slow = await own_pass(rule.org)
    assert between == [{**NOTHING, "rules": 1, "runs": 1, "ran": 1}]
    assert slow == {**NOTHING, "rules": 1, "skipped": 1}
    [stored] = rule.runs()
    assert (stored["applied"], stored["pending"]) == (1, 1)
    assert len(await asyncio.to_thread(rule.run_rows)) == 1


async def test_a_run_of_a_deleted_rule_of_the_same_id_does_not_delay_the_rule(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, own_pass: Pass
) -> None:
    """A run row that started before the rule was created belongs to a deleted rule of
    the same id. Counted, it would make the rule due a day after that run; the rule
    never ran, so it is due at its owner's consent."""
    rule = _Scheduled(control_plane_url, ch_client, mint_test_token, "runbook/deploys")
    before = utc(rule.stored()["created_at"]) - timedelta(minutes=1)
    store_runs(
        ch_client,
        [run_of(rule.org, rule.team, "runbooks", rule.source, before, outcome="ran", reason="")],
    )
    assert rule.listed()["last_run"] is None
    done = await own_pass(rule.org)
    assert done == {**NOTHING, "rules": 1, "runs": 1, "ran": 1}
    assert sorted(rule.copies()) == ["runbook/deploys"]


async def test_a_pass_stopped_between_a_rules_writes_and_its_run_record_copies_nothing_twice(
    control_plane_url: str,
    ch_client: Any,
    mint_test_token: Any,
    own_pass: Pass,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The process stops after a rule's proposals are written and before its run row
    is. The rule is still due, and the next pass finds the proposals and writes none
    again. Runs under either storage authority."""
    keys = ("runbook/deploys", "runbook/invoices")
    rule = _Due(control_plane_url, ch_client, mint_test_token, *keys)

    async def stopped(run: dict[str, Any], **named: Any) -> None:
        raise RuntimeError("the process stopped before the run row was stored")

    with monkeypatch.context() as patch:
        patch.setattr(unattended.run_repo, "insert", stopped)
        cut = await own_pass(rule.org)
    assert cut == {**NOTHING, "rules": 1, "errors": 1}
    written = rule.copies()
    assert (sorted(written), rule.runs()) == (list(keys), [])
    done = await own_pass(rule.org)
    assert _counts(done, "runs", "ran", "errors") == (1, 1, 0)
    [stored] = rule.runs()
    assert (stored["applied"], stored["pending"]) == (0, 2)
    # The same rows, at the versions the first pass wrote.
    assert rule.copies() == written


# ---------------------------------------------------------------- stress


async def test_a_pass_over_2000_scheduled_rules_stays_inside_its_bounds(
    control_plane_url: str, ch_client: Any, own_pass: Pass, monkeypatch: pytest.MonkeyPatch
) -> None:
    """2000 scheduled rules in 20 namespaces, 60 of them due, and a bound of 25 runs. A
    pass makes its 25 runs inside its seconds, says work was left and is behind; so is
    the next; the third makes the last ten and is not behind; and a pass with nothing
    due is one statement over the two tables, however many rules and namespaces hold a
    schedule. Fails when the run rows are read once for each rule or each namespace."""
    from server.core.ch import get_client

    org = unique_org("copy-stress")
    now = datetime.now(UTC).replace(microsecond=0)
    created = now - timedelta(days=3)
    columns = rule_store._COLUMNS.split(", ")
    rules, runs = [], []
    for n in range(2000):
        namespace, rule_id = f"team-{n % 20:02d}", f"rule-{n:04d}"
        row = rule_store.rule_row(
            org=org,
            namespace=namespace,
            rule_id=rule_id,
            revision=1,
            owner="alice",
            enabled=True,
            from_namespace="notes",
            # Conditions no build evaluates: a run is refused before a memory is read.
            conditions='{"later":1}',
            created_at=created,
            updated_at=created,
            tombstoned_at=None,
            version=1,
            schedule_hours=24,
            schedule_revision=1,
            # The due ones, each due a second after the one before.
            schedule_consented_at=created + timedelta(seconds=n),
        )
        rules.append([row[name] for name in columns])
        if n >= 60:
            started = now - timedelta(hours=1)
            runs.append(run_of(org, namespace, rule_id, "notes", started))
    ch_client.insert("loom.memory_copy_rules", rules, column_names=columns)
    store_runs(ch_client, runs)

    statements: list[str] = []
    client = get_client()
    for name in ("query_all", "query_one"):
        real = getattr(client, name)

        async def counted(sql: str, *args: Any, _real: Any = real, **named: Any) -> Any:
            if "loom.memory_copy_rule" in sql:
                statements.append(sql)
            return await _real(sql, *args, **named)

        monkeypatch.setattr(client, name, counted)

    monkeypatch.setattr(settings, "copy_rule_runs_max_runs_per_pass", 25)
    monkeypatch.setattr(settings, "copy_rule_runs_pass_seconds", 60)
    began = time.monotonic()
    first = await own_pass(org)
    seconds = time.monotonic() - began
    bound = {
        **NOTHING,
        "rules": 25,
        "runs": 25,
        "refused": 25,
        "stopped_at": "runs",
        "still_due": 1,
    }
    assert first == bound
    assert seconds < settings.copy_rule_runs_pass_seconds, seconds
    assert sum("LEFT JOIN" in sql for sql in statements) == 1
    ran = ch_client.query(
        "SELECT rule_id FROM loom.memory_copy_rule_runs FINAL "
        "WHERE org = {org:String} AND trigger = 'schedule' AND reason = 'conditions_unreadable' "
        "ORDER BY rule_id",
        parameters={"org": org},
    ).result_rows
    # The 25 longest due, and no rule that was not due.
    assert [row[0] for row in ran] == [f"rule-{n:04d}" for n in range(25)]
    assert await own_pass(org) == bound
    third = await own_pass(org)
    assert third == {**NOTHING, "rules": 10, "runs": 10, "refused": 10}
    assert [ctx.behind for ctx in own_pass.contexts] == [True, True, False]
    del statements[:]
    assert await own_pass(org) == NOTHING
    assert len(statements) == 1, statements
