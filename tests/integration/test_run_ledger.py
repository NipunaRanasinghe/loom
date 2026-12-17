"""run.begin → memory.set(run_id) → run.complete(memories_used) → run.get,
end to end through the SDK against a running control plane.

Pins: the terminal row replaces the active one under FINAL; the memory
written under the run is derived (not sent) at completion; `used` and
`evidence` usage events land for the key the agent relied on.
"""

from __future__ import annotations

import asyncio
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))


async def _usage_kinds(ch_client: Any, namespace: str, timeout_s: float = 6.0) -> set[str]:
    """Usage events are buffered and flushed every ~0.5 s; poll for them."""
    deadline = asyncio.get_event_loop().time() + timeout_s
    kinds: set[str] = set()
    while asyncio.get_event_loop().time() < deadline:
        rows = ch_client.query(
            "SELECT DISTINCT event_type FROM loom.memory_usage_events "
            "WHERE namespace = {ns:String}",
            parameters={"ns": namespace},
        ).result_rows
        kinds = {str(r[0]) for r in rows}
        if {"used", "evidence"} <= kinds:
            break
        await asyncio.sleep(0.25)
    return kinds


@pytest.mark.asyncio
async def test_run_ledger_roundtrip(control_plane_url: str, ch_client) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        begun = await a.run.begin(
            goal="Pin the CI runner image",
            user_request="CI is red again",
            session_id="sess-1",
            expected_outcome="green main",
        )
        run_id = begun["run_id"]
        assert begun["status"] == "active" and run_id in begun["next"]

        # a memory the run relies on (written earlier, outside the run) and
        # one the run writes (tagged with the run_id)
        await a.memory.set("ci:flaky-runner", {"v": "runner image drifted"}, memory_type="semantic")
        await a.memory.set(
            "ci:fix:pin-image", {"v": "pinned 26.5.1"}, memory_type="semantic", run_id=run_id
        )

        done = await a.run.complete(
            run_id,
            status="completed",
            final_response="Pinned the runner image.",
            confidence=0.9,
            memories_used=["ci:flaky-runner", "does-not-exist"],
            reflection={
                "what_worked": ["pinning the runner image to 26.5.1"],
                "what_failed": ["retrying the flaky job"],
                "lessons": ["pin runner images; retries hide drift"],
                # A lesson names the memories it rests on
                "evidence": ["ci:flaky-runner"],
            },
        )
        assert done["status"] == "completed"
        assert done["reflection_key"] == f"reflection:{run_id}"
        assert done["used_applied"] == 1 and done["evidence_applied"] == 1
        assert done["memories_written"] == ["ci:fix:pin-image"]
        assert done["duration_ms"] >= 0 and done["observations"] == 0

        got = await a.run.get(run_id)
        assert got["found"] is True
        run = got["run"]
        assert run["status"] == "completed" and run["goal"] == "Pin the CI runner image"
        assert run["memories_used"] == ["ci:flaky-runner"]
        assert run["memories_written"] == ["ci:fix:pin-image"]
        assert run["session_id"] == "sess-1" and run["completed_at"]
        assert "memories_written" not in got

        listed = await a.run.list(status="completed")
        assert [r["run_id"] for r in listed["runs"]] == [run_id]

        # A second close credits no memory the first reported and keeps how it said the run
        # ended: the record stays as the first close wrote it.
        again = await a.run.complete(
            run_id, status="failed", memories_used=["ci:flaky-runner"], final_response=""
        )
        assert again["already_closed"] is True
        assert (again["status"], again["used_applied"], again["harm_applied"]) == (
            "completed",
            0,
            0,
        )
        assert (await a.run.get(run_id))["run"] == run

        # The reflection is a memory (readable by key) that plain recall never
        # returns; memory_type="reflection" reaches it.
        # written under the run's identity (session sess-1), so read it there
        got_ref = await a.memory.get(f"reflection:{run_id}", session_id="sess-1")
        assert got_ref is not None and got_ref["memory_type"] == "reflection"
        assert got_ref["value"]["lessons"] == ["pin runner images; retries hide drift"]
        plain = await a.memory.search(
            "pin runner images retries hide drift", top_k=10, namespace_scope="this"
        )
        assert all(h.memory_key != f"reflection:{run_id}" for h in plain)
        only_ref = await a.memory.search(
            "pin runner images retries hide drift",
            top_k=10,
            namespace_scope="this",
            memory_type="reflection",
        )
        assert [h.memory_key for h in only_ref] == [f"reflection:{run_id}"]

        # exactly one row survives FINAL for the run
        rows = ch_client.query(
            "SELECT count(), any(status) FROM loom.agent_runs FINAL "
            "WHERE namespace = {ns:String} AND run_id = {rid:String}",
            parameters={"ns": ns, "rid": run_id},
        ).result_rows
        assert rows[0][0] == 1 and rows[0][1] == "completed"

        kinds = await _usage_kinds(ch_client, ns)
        assert {"used", "evidence"} <= kinds and "harm" not in kinds, kinds


@pytest.mark.asyncio
async def test_an_active_runs_writes_count_before_its_close(control_plane_url: str) -> None:
    """An active run's `memories_written` is read live, so run.get, run.list and the
    memory-activity fold see its writes before the close stores them."""
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        run_id = (await a.run.begin(goal="Find why the dashboard is slow"))["run_id"]
        quiet = (await a.run.begin(goal="Nothing written"))["run_id"]
        await a.memory.set(
            "dash.slow.cause", {"v": "an unindexed sort"}, memory_type="semantic", run_id=run_id
        )

        got = await a.run.get(run_id)
        assert got["run"]["status"] == "active"
        assert got["run"]["memories_written"] == ["dash.slow.cause"]
        listed = await a.run.list(memory_activity="with")
        assert [(r["run_id"], r["memories_written"]) for r in listed["runs"]] == [
            (run_id, ["dash.slow.cause"])
        ]
        assert listed["total"] == 1
        hollow = await a.run.list(memory_activity="without")
        assert [r["run_id"] for r in hollow["runs"]] == [quiet] and hollow["total"] == 1

        # With no active run left, the fold reads the column each close stored.
        await a.run.complete(run_id)
        await a.run.complete(quiet)
        listed = await a.run.list(memory_activity="with")
        assert [r["run_id"] for r in listed["runs"]] == [run_id] and listed["total"] == 1
        hollow = await a.run.list(memory_activity="without")
        assert [r["run_id"] for r in hollow["runs"]] == [quiet] and hollow["total"] == 1


@pytest.mark.asyncio
async def test_a_close_after_the_agents_adds_what_the_session_end_sends(
    control_plane_url: str,
) -> None:
    """A coding plugin closes its session's run at the session's end, after the agent's own
    close: the agent's status and credit stand, a memory it did not report is credited, and
    the session's response and off-the-record mark are recorded."""
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        await a.memory.set("ci:flaky-runner", {"v": "pin the image"}, memory_type="semantic")
        await a.memory.set("ci:cache", {"v": "keyed by lockfile"}, memory_type="semantic")
        run_id = (await a.run.begin(goal="Pin the CI runner image"))["run_id"]
        first = await a.run.complete(run_id, memories_used=["ci:flaky-runner"], confidence=0.8)
        assert (first["already_closed"], first["used_applied"]) == (False, 1)
        closed = (await a.run.get(run_id))["run"]

        end = await a.run.complete(
            run_id,
            outcome="none",
            final_response="Pinned the runner image.",
            memories_used=["ci:flaky-runner", "ci:cache"],
            recalled_keys=["ci:flaky-runner"],
            metadata={"off_record": True, "off_record_spans": 1},
        )
        assert (end["already_closed"], end["used_applied"], end["status"]) == (True, 1, "completed")
        run = (await a.run.get(run_id))["run"]
        keep = ("status", "completed_at", "duration_ms", "confidence")
        assert [run[k] for k in keep] == [closed[k] for k in keep] and run["status"] == "completed"
        assert run["memories_used"] == ["ci:flaky-runner", "ci:cache"]
        assert run["final_response"] == "Pinned the runner image."
        assert run["metadata"]["off_record"] is True


@pytest.mark.asyncio
async def test_complete_unknown_run_is_404(control_plane_url: str) -> None:
    from loom import Agent
    from loom.errors import NotFound

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        with pytest.raises(NotFound):
            await a.run.complete("never-begun", status="failed")


async def _record_turn(a: Any, session_id: str, message_id: str, turn_at: str = "") -> float:
    """One priced turn (10k input + 1k output tokens of claude-opus-5-5) under the session."""
    out = await a.transport.post(
        "/v1/cost.record_turns",
        {
            "org": a.org,
            "namespace": a.namespace,
            "agent": a.agent,
            "session_id": session_id,
            "turns": [
                {
                    "message_id": message_id,
                    "model": "claude-opus-5-5",
                    "input_tokens": 10_000,
                    "output_tokens": 1_000,
                    "turn_at": turn_at,
                }
            ],
        },
    )
    return float(out["cost_usd"])


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


@pytest.mark.asyncio
async def test_each_run_in_a_session_counts_only_its_own_turns(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        # Budgets in units of one turn's price, so the test outlives a price change:
        # the first run's budget holds one turn but not two, the second's not one.
        from server.observability.cost_accumulator import turn_cost_usd

        turn = turn_cost_usd("claude-opus-5-5", input_tokens=10_000, output_tokens=1_000)
        # The Stop hook posts a prompt's turns after the prompt ends, so after the
        # agent has completed a run it opened during that prompt.
        first = await a.run.begin(goal="first", session_id="sess-b", budget_usd=1.5 * turn)
        await asyncio.sleep(0.2)
        first_turn_at = _now_iso()
        await asyncio.sleep(0.2)
        await a.run.complete(first["run_id"], status="completed")
        first_cost = await _record_turn(a, "sess-b", "m1", turn_at=first_turn_at)

        await asyncio.sleep(0.2)
        second = await a.run.begin(goal="second", session_id="sess-b", budget_usd=0.5 * turn)
        await asyncio.sleep(0.2)
        second_cost = await _record_turn(a, "sess-b", "m2", turn_at=_now_iso())
        assert first_cost == pytest.approx(turn) and second_cost == pytest.approx(turn)

        # A re-sent turn keeps its time, and so its run.
        await _record_turn(a, "sess-b", "m1", turn_at=first_turn_at)
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")

        got_first = await a.run.get(first["run_id"])
        assert got_first["turns"] == 1 and got_first["cost_usd"] == first_cost
        assert got_first["over_budget"] == []
        got_second = await a.run.get(second["run_id"])
        assert got_second["turns"] == 1 and got_second["cost_usd"] == second_cost
        assert got_second["over_budget"] == ["cost"]


@pytest.mark.asyncio
async def test_a_replayed_turn_does_not_move_between_runs(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        # A client clock an hour fast dates its turn ahead of every run window.
        ahead = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
        turn = {
            "org": a.org,
            "namespace": a.namespace,
            "agent": a.agent,
            "session_id": "sess-r",
            "turns": [{"message_id": "m1", "model": "claude-opus-5-5", "turn_at": ahead}],
        }
        first = await a.run.begin(goal="first", session_id="sess-r", budget_usd=1000.0)
        out = await a.transport.post("/v1/cost.record_turns", turn)
        assert out["turns_dated_ahead"] == 1
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")
        before = await a.run.get(first["run_id"])
        await a.run.complete(first["run_id"], status="completed")
        second = await a.run.begin(goal="second", session_id="sess-r", budget_usd=1000.0)

        # The hook delivers the identical usage again while the second run is open.
        await a.transport.post("/v1/cost.record_turns", turn)
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")

        after = await a.run.get(first["run_id"])
        assert (after["turns"], after["cost_usd"]) == (before["turns"], before["cost_usd"])
        got_second = await a.run.get(second["run_id"])
        assert got_second["turns"] == 0 and got_second["cost_usd"] == 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize("turn_at", ["", "not a time"])
async def test_a_replayed_turn_without_a_time_does_not_move_between_runs(
    control_plane_url: str, ch_client: Any, turn_at: str
) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        turn = {
            "org": a.org,
            "namespace": a.namespace,
            "agent": a.agent,
            "session_id": "sess-u",
            "turns": [
                {
                    "message_id": "m1",
                    "model": "claude-opus-5-5",
                    "input_tokens": 400_000,
                    "turn_at": turn_at,
                }
            ],
        }
        first = await a.run.begin(goal="first", session_id="sess-u", budget_usd=1.0)
        await a.transport.post("/v1/cost.record_turns", turn)
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")
        before = await a.run.get(first["run_id"])
        assert before["turns"] == 1 and before["over_budget"] == ["cost"]
        await a.run.complete(first["run_id"], status="completed")
        second = await a.run.begin(goal="second", session_id="sess-u", budget_usd=1.0)

        # The same usage again, still without a time: it keeps the one it has.
        # A second turn in the batch makes the block new, so insert dedup
        # does not simply drop the replay.
        later = {"message_id": "m2", "model": "claude-opus-5-5", "turn_at": _now_iso()}
        await a.transport.post("/v1/cost.record_turns", {**turn, "turns": [*turn["turns"], later]})
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")

        after = await a.run.get(first["run_id"])
        assert (after["cost_usd"], after["over_budget"]) == (before["cost_usd"], ["cost"])
        got_second = await a.run.get(second["run_id"])
        assert got_second["turns"] == 1 and got_second["cost_usd"] == 0.0


@pytest.mark.asyncio
async def test_an_undated_replay_keeps_the_time_a_later_send_gave_the_turn(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:

        async def send(*turns: dict[str, Any]) -> None:
            body = {
                "org": a.org,
                "namespace": a.namespace,
                "agent": a.agent,
                "session_id": "sess-d",
            }
            await a.transport.post("/v1/cost.record_turns", {**body, "turns": list(turns)})
            ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")

        m1 = {"message_id": "m1", "model": "claude-opus-5-5", "input_tokens": 400_000}
        first = await a.run.begin(goal="first", session_id="sess-d")
        await send(m1)
        await a.run.complete(first["run_id"], status="completed")
        second = await a.run.begin(goal="second", session_id="sess-d")
        # Re-sent with a time inside the second run: the turn is now the second's.
        await send({**m1, "turn_at": _now_iso()})
        cost = (await a.run.get(second["run_id"]))["cost_usd"]
        assert cost > 0

        # An undated replay keeps that time, not the older row's.
        await send(m1, {"message_id": "m2", "model": "claude-opus-5-5", "turn_at": _now_iso()})
        assert (await a.run.get(first["run_id"]))["cost_usd"] == 0.0
        assert (await a.run.get(second["run_id"]))["cost_usd"] == cost


@pytest.mark.asyncio
async def test_workers_in_their_own_sessions_count_only_their_own_turns(
    control_plane_url: str, ch_client: Any
) -> None:
    from loom import Agent

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="a", base_url=control_plane_url) as a:
        run_a = await a.run.begin(goal="worker a", session_id="worker-a", budget_usd=1.0)
        run_b = await a.run.begin(goal="worker b", session_id="worker-b", budget_usd=1.0)
        cost = await _record_turn(a, "worker-a", "m1", turn_at=_now_iso())
        ch_client.command("SYSTEM FLUSH ASYNC INSERT QUEUE")
        got_a = await a.run.get(run_a["run_id"])
        assert got_a["turns"] == 1 and got_a["cost_usd"] == cost
        got_b = await a.run.get(run_b["run_id"])
        assert got_b["turns"] == 0 and got_b["cost_usd"] == 0.0 and got_b["over_budget"] == []


@pytest.mark.asyncio
async def test_a_cost_budget_without_a_session_is_refused(control_plane_url: str) -> None:
    from loom import Agent
    from loom.errors import ValidationError

    ns = f"run-ledger-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        with pytest.raises(ValidationError) as e:
            await a.run.begin(goal="no session", budget_usd=1.0)
        assert "session_id" in str(e.value.detail)
        timed = await a.run.begin(goal="time only", budget_seconds=60)
        assert timed["status"] == "active"


@pytest.mark.asyncio
@pytest.mark.parametrize("order_by", ["started_desc", "duration_asc", "relied_on_desc"])
async def test_run_list_pages_every_run_once_and_totals_where_the_page_cannot(
    control_plane_url: str, order_by: str
) -> None:
    """Five runs paged two at a time: no run repeats or goes missing across the offset
    boundaries, and `total` is sent on the first page, the short last page and past the end."""
    from loom import Agent

    ns = f"run-pages-{uuid.uuid4().hex[:6]}"
    async with Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a:
        run_ids = []
        for i in range(5):
            begun = await a.run.begin(goal=f"task {i}")
            run_ids.append(begun["run_id"])
        # Two finish (a duration, a relied-on memory); three stay active, so orders tie.
        await a.memory.set("k", 1, memory_type="semantic")
        for rid in run_ids[:2]:
            await a.run.complete(rid, status="completed", memories_used=["k"])

        pages = [await a.run.list(limit=2, offset=off, order_by=order_by) for off in (0, 2, 4, 6)]

    seen = [r["run_id"] for p in pages for r in p["runs"]]
    assert sorted(seen) == sorted(run_ids)
    assert [len(p["runs"]) for p in pages] == [2, 2, 1, 0]
    assert [p["total"] for p in pages] == [5, None, 5, 5]


@pytest.mark.asyncio
async def test_run_list_q_matches_goal_run_id_or_agent_in_any_case(control_plane_url: str) -> None:
    """`q` keeps only the runs whose goal, run id or agent holds the text in any case, and
    `total` counts those runs, not the namespace's."""
    from loom import Agent

    ns = f"run-q-{uuid.uuid4().hex[:6]}"
    async with (
        Agent(org="run-test", namespace=ns, agent="w", base_url=control_plane_url) as a,
        Agent(
            org="run-test", namespace=ns, agent="Nightly-Grader", base_url=control_plane_url
        ) as b,
    ):
        migrate = (await a.run.begin(goal="Migrate the billing schema"))["run_id"]
        plain = (await a.run.begin(goal="rotate keys"))["run_id"]
        graded = (await b.run.begin(goal="grade yesterday"))["run_id"]

        by_goal = await a.run.list(q="BILLING SCHEMA")
        by_run_id = await a.run.list(q=plain[-8:].upper())
        by_agent = await a.run.list(q="nightly-GRADER", order_by="relied_on_asc")
        nothing = await a.run.list(q="no such text")

    assert [r["run_id"] for r in by_goal["runs"]] == [migrate] and by_goal["total"] == 1
    assert [r["run_id"] for r in by_run_id["runs"]] == [plain] and by_run_id["total"] == 1
    assert [r["run_id"] for r in by_agent["runs"]] == [graded] and by_agent["total"] == 1
    assert nothing["runs"] == [] and nothing["total"] == 0


@pytest.mark.asyncio
async def test_store_writes_visible_to_owner_and_admin_only(
    control_plane_url: str, mint_test_token: Any
) -> None:
    """A coding session's store-write counts are its person's and the namespace's admins'
    to see: another member's run.get and run.list carry none, and the owner the client
    sent is replaced by the caller."""
    from tests.integration._resources import unique_org

    org, ns = unique_org("store-writes"), "coding"

    def person(email: str, *roles: str) -> str:
        return mint_test_token(
            org=org, namespaces=[ns], roles=list(roles), subject=email, is_service_account=False
        )

    ana = person("ana@example.com", "writer")
    ben = person("ben@example.com", "writer")
    carol = person("carol@example.com", "admin", "writer")
    run_id = f"cc-{uuid.uuid4().hex}"
    counts = {"client": "claude-code", "loom": 3, "native": 1, "harness": 0}
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=30) as http:

        async def post(token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
            r = await http.post(
                f"/v1/{op}",
                json={"org": org, "namespace": ns, **body},
                headers={"Authorization": f"Bearer {token}"},
            )
            assert r.status_code == 200, r.text
            return dict(r.json())

        async def seen(token: str) -> tuple[Any, Any]:
            """The counts run.get and run.list show `token`'s holder."""
            got = await post(token, "run.get", {"run_id": run_id})
            listed = await post(token, "run.list", {})
            (row,) = [r for r in listed["runs"] if r["run_id"] == run_id]
            return got["run"]["metadata"].get("store_writes"), row["metadata"].get("store_writes")

        await post(ana, "run.begin", {"agent": "claude-code", "goal": "fix CI", "run_id": run_id})
        forged = {**counts, "owner": "person:0000000000000000"}
        await post(
            ana,
            "run.complete",
            {"run_id": run_id, "status": "completed", "metadata": {"store_writes": forged}},
        )
        mine, listed = await seen(ana)
        assert mine == listed and {k: mine[k] for k in counts} == counts
        assert mine["owner"].startswith("person:") and mine["owner"] != forged["owner"]
        assert await seen(carol) == (mine, mine)
        assert await seen(ben) == (None, None)
