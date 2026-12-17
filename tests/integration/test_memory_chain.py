"""`memory.chain` end to end: the typed path behind a row (why) and in front of it
(impact), with each shown row's kind, status, label and assessments, one sentence an edge
newest first, the pending suggestions apart from the path, and the rows the caller cannot
read counted and never named.

Runs against a real Control Plane (LOOM_BASE_URL), under either storage authority.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator, Callable
from datetime import date, datetime, timedelta
from typing import Any

import httpx
import pytest

from tests.integration._eventually import eventually
from tests.integration._resources import past_rate_limit, unique_org

pytestmark = pytest.mark.asyncio

HYP, EXP, WARM = "hyp:ledger-latency", "exp:latency-run", "exp:warm-run"
CLAIM = "The ledger read keeps p99 under 50 ms at 2,000 rps"


class _Caller:
    """Calls ops over HTTP in one namespace of a fresh org, as the token of each name."""

    def __init__(self, c: httpx.AsyncClient, org: str, namespace: str, tokens: dict[str, str]):
        self.c, self.org, self.namespace, self.tokens = c, org, namespace, tokens

    async def raw(self, op: str, *, who: str = "admin", **body: Any) -> httpx.Response:
        sent = {"org": self.org, "namespace": self.namespace, "agent": "a", **body}
        token = self.tokens[who]
        return await past_rate_limit(
            lambda: self.c.post(
                f"/v1/{op}", json=sent, headers={"Authorization": f"Bearer {token}"}
            )
        )

    async def call(self, op: str, *, who: str = "admin", **body: Any) -> dict[str, Any]:
        r = await self.raw(op, who=who, **body)
        assert r.status_code == 200, (op, r.status_code, r.text[:500])
        out: dict[str, Any] = r.json()
        return out

    async def hypothesis(self, key: str = HYP, **kw: Any) -> dict[str, Any]:
        body = {"name": "ledger latency", "claim": CLAIM}
        return await self.call("hypothesis.record", memory_key=key, **{**body, **kw})

    async def experiment(self, key: str = EXP, **kw: Any) -> dict[str, Any]:
        body = {"name": "latency run", "tried": "Replayed the ledger trace", "status": "done"}
        return await self.call("experiment.record", memory_key=key, **{**body, **kw})

    async def note(self, key: str, value: str, **kw: Any) -> dict[str, Any]:
        return await self.call("memory.set", memory_key=key, value=value, **kw)

    async def link(self, from_key: str, to_key: str, relation: str) -> None:
        await self.call("memory.link", from_key=from_key, to_key=to_key, relation=relation)

    async def chain(self, key: str, *, who: str = "admin", **kw: Any) -> dict[str, Any]:
        return await self.call("memory.chain", who=who, memory_key=key, **kw)

    async def chain_showing(self, key: str, keys: set[str], **kw: Any) -> dict[str, Any]:
        """The chain once every key of `keys` is a node of it and every row shown has its
        writer read: under the Postgres authority a row is read once its write is
        published, and its versions once they reach the history."""
        answer: dict[str, Any] = {}

        async def shown() -> bool:
            nonlocal answer
            answer = await self.chain(key, **kw)
            rows = [r for n in answer["nodes"] for r in n["rows"]]
            return keys <= _keys(answer) and all(r["written_at"] for r in rows)

        await eventually(shown, max_wait=20.0, description=f"{sorted(keys)} in the chain")
        return answer


def _keys(answer: dict[str, Any]) -> set[str]:
    return {n["memory_key"] for n in answer["nodes"]}


def _node(answer: dict[str, Any], key: str) -> dict[str, Any]:
    (node,) = [n for n in answer["nodes"] if n["memory_key"] == key]
    return dict(node)


def _edge(answer: dict[str, Any], from_key: str, to_key: str) -> dict[str, Any]:
    (edge,) = [e for e in answer["edges"] if (e["from_key"], e["to_key"]) == (from_key, to_key)]
    return dict(edge)


def _day(iso: str) -> str:
    """`14 Dec` for an ISO day or time the answer carries, as the server words it."""
    at = date.fromisoformat(iso[:10])
    return f"{at.day} {at:%b}"


@pytest.fixture
async def ns(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[_Caller]:
    org, namespace = unique_org("mem-chain"), f"chain-{uuid.uuid4().hex[:8]}"
    tokens = {
        "admin": mint_test_token(
            org=org, namespaces=["*"], roles=["org_admin", "admin"], subject="ops"
        ),
        # A writer pinned to one user: it reads that user's rows alone.
        "u1": mint_test_token(
            org=org,
            namespaces=[namespace],
            roles=["writer"],
            subject="ana",
            read_scope="own_user",
            read_user_id="u1",
        ),
    }
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        yield _Caller(c, org, namespace, tokens)


async def test_why_answers_the_hypothesis_its_experiments_and_what_it_rests_on(
    ns: _Caller,
) -> None:
    await ns.note("trace:ledger", "The ledger trace from the 2,000 rps replay")
    await ns.hypothesis(depends_on=["trace:ledger"])
    await ns.experiment(
        WARM,
        name="warm run",
        result="p99 held at 40 ms warm",
        tests=[{"key": HYP, "outcome": "supports"}],
    )
    await ns.experiment(
        result="p99 rose to 80 ms with FINAL", tests=[{"key": HYP, "outcome": "refutes"}]
    )

    out = await ns.chain_showing(HYP, {HYP, EXP, WARM, "trace:ledger"})

    assert out["seed"] == HYP and out["seed_decision"] is None
    assert (out["not_shown"], out["cut"], out["suggested"]) == (0, False, [])
    assert [(n["memory_key"], n["hop"], n["direction"]) for n in out["nodes"]] == [
        (HYP, 0, "seed"),
        (EXP, 1, "why"),
        (WARM, 1, "why"),
        ("trace:ledger", 1, "why"),
    ]
    (seed,) = _node(out, HYP)["rows"]
    assert seed["memory_type"] == "hypothesis"
    assert (seed["kind_state"]["status"], seed["kind_state"]["status_by"]) == ("refuted", EXP)
    assert seed["label"] == f"(refuted by {EXP}, {_day(seed['kind_state']['status_on'])})"
    assert seed["written_by"] and seed["written_at"]
    # Refuted by an experiment: the state was set when the refuting version was written.
    assert seed["state_at"] and seed["state_by"]
    # Every assessment, newest first: the refutation, then the support.
    assert [
        (a["source"], a["memory_key"], a["relation"], a["outcome"]) for a in seed["assessments"]
    ] == [
        ("experiment", EXP, "refutes", "refuted"),
        ("experiment", WARM, "supports", "supported"),
    ]
    (exp_row,) = _node(out, EXP)["rows"]
    assert exp_row["kind_state"]["kind"] == "experiment" and exp_row["assessments"] == []
    assert exp_row["label"] == ""
    # One sentence an edge, newest first.
    assert [(e["from_key"], e["to_key"], e["relation"]) for e in out["edges"]] == [
        (EXP, HYP, "refutes"),
        (WARM, HYP, "supports"),
        (HYP, "trace:ledger", "depends_on"),
    ]
    refutes = _edge(out, EXP, HYP)
    quote = refutes["sentence"].split('"')[1]
    assert exp_row["excerpt"].startswith(quote.removesuffix("…"))
    assert refutes["sentence"] == (
        f"{EXP} (experiment, done) refutes {HYP} (hypothesis, refuted): "
        f'"{quote}" ({_day(refutes["at"])}, {refutes["author"]}).'
    )
    rests = _edge(out, HYP, "trace:ledger")["sentence"]
    assert rests.startswith(f"{HYP} (hypothesis, refuted) rests on trace:ledger (semantic): ")


async def test_state_by_names_the_version_that_refuted_the_row(ns: _Caller) -> None:
    await ns.hypothesis()
    await ns.experiment(result="p99 rose", tests=[{"key": HYP, "outcome": "refutes"}])

    async def seed_row(ready: Callable[[dict[str, Any]], bool]) -> dict[str, Any]:
        row: dict[str, Any] = {}

        async def read() -> bool:
            nonlocal row
            row = _node(await ns.chain(HYP), HYP)["rows"][0]
            return ready(row)

        await eventually(read, max_wait=20.0, description=f"{HYP}'s versions read")
        return row

    before = await seed_row(lambda r: bool(r["written_at"] and r["state_at"]))
    # The claim was written before the experiment refuted it.
    assert datetime.fromisoformat(before["state_at"]) > datetime.fromisoformat(before["written_at"])
    # A new claim that keeps the row refuted moves who wrote it, not who refuted it.
    await ns.hypothesis(rationale="Measured again with a warm cache")
    after = await seed_row(lambda r: r["written_at"] not in ("", None, before["written_at"]))

    assert after["kind_state"]["status"] == "refuted"
    assert (after["state_by"], after["state_at"]) == (before["state_by"], before["state_at"])


async def test_impact_answers_what_rests_on_a_hypothesis(ns: _Caller) -> None:
    await ns.hypothesis()
    await ns.experiment(result="p99 rose", tests=[{"key": HYP, "outcome": "refutes"}])
    await ns.note("plan:rollout", "Roll out the ledger cache next week")
    await ns.link("plan:rollout", HYP, "depends_on")

    out = await ns.chain_showing(HYP, {HYP, "plan:rollout"}, direction="impact")

    # The refuting experiment is upstream of the hypothesis: impact leaves it out.
    assert [(n["memory_key"], n["hop"], n["direction"]) for n in out["nodes"]] == [
        (HYP, 0, "seed"),
        ("plan:rollout", 1, "impact"),
    ]
    (edge,) = out["edges"]
    assert edge["sentence"].startswith(
        f"plan:rollout (semantic) rests on {HYP} (hypothesis, refuted): "
    )
    both = await ns.chain(HYP, direction="both")
    assert {(n["memory_key"], n["direction"]) for n in both["nodes"]} == {
        (HYP, "seed"),
        (EXP, "why"),
        ("plan:rollout", "impact"),
    }


async def test_default_depth_reaches_the_refuting_experiment_from_the_requirement(
    ns: _Caller,
) -> None:
    await ns.hypothesis()
    decision = await ns.call(
        "decision.record",
        category="ledger",
        scenario="cache the ledger read",
        reasoning="the read is slow under load",
        outcome="cache it",
        depends_on=[HYP],
    )
    dec = decision["memory_key"]
    await ns.call(
        "requirement.record",
        memory_key="req:ledger-p99",
        name="ledger p99",
        statement="The ledger read answers within 50 ms",
        depends_on=[dec],
    )
    await ns.experiment(result="p99 rose", tests=[{"key": HYP, "outcome": "refutes"}])

    out = await ns.chain_showing("req:ledger-p99", {"req:ledger-p99", dec, HYP, EXP})

    assert [(n["memory_key"], n["hop"]) for n in out["nodes"]] == [
        ("req:ledger-p99", 0),
        (dec, 1),
        (HYP, 2),
        (EXP, 3),
    ]
    assert not out["cut"]
    (req,) = _node(out, "req:ledger-p99")["rows"]
    assert req["kind_state"]["kind"] == "requirement"


async def test_depth_4_reaches_four_hops(ns: _Caller) -> None:
    keys = [f"step:{i}" for i in range(6)]
    for key in keys:
        await ns.note(key, f"Step {key} of the rollout")
    for a, b in zip(keys, keys[1:], strict=False):
        await ns.link(a, b, "depends_on")

    four = await ns.chain_showing(keys[0], set(keys[:5]), depth=4)
    three = await ns.chain(keys[0])

    assert [(n["memory_key"], n["hop"]) for n in four["nodes"]] == [
        (k, i) for i, k in enumerate(keys[:5])
    ]
    assert len(four["edges"]) == 4
    assert [n["memory_key"] for n in three["nodes"]] == keys[:4]
    assert len(three["edges"]) == 3
    r = await ns.raw("memory.chain", memory_key=keys[0], depth=5)
    assert r.status_code == 422, r.text


async def test_an_unreadable_node_is_counted_not_shown(ns: _Caller) -> None:
    secret = f"canary {uuid.uuid4().hex}"
    await ns.note("plan:u1", "The ledger plan of user u1", user_id="u1")
    await ns.note("note:u2", secret, user_id="u2")
    await ns.note("note:past", "Past the other user's note", user_id="u1")
    await ns.link("plan:u1", "note:u2", "depends_on")
    await ns.link("note:u2", "note:past", "depends_on")
    # A key no row holds counts as well.
    await ns.link("plan:u1", "note:gone", "depends_on")
    whole = await ns.chain_showing("plan:u1", {"note:u2", "note:past"})
    assert whole["not_shown"] == 1

    r = await ns.raw("memory.chain", who="u1", memory_key="plan:u1")
    assert r.status_code == 200, r.text
    out = r.json()
    assert [n["memory_key"] for n in out["nodes"]] == ["plan:u1"]
    assert (out["not_shown"], out["edges"]) == (2, [])
    for leaked in ("note:u2", secret, "note:past", "note:gone"):
        assert leaked not in r.text
    # The unreadable row as the seed answers as a key no one wrote.
    hidden = await ns.raw("memory.chain", who="u1", memory_key="note:u2")
    never = await ns.raw("memory.chain", who="u1", memory_key="note:never")
    assert (hidden.status_code, never.status_code) == (404, 404)
    assert hidden.json()["detail"]["code"] == "NOT_FOUND"
    assert hidden.json()["detail"]["message"].replace("note:u2", "<key>") == never.json()["detail"][
        "message"
    ].replace("note:never", "<key>")


async def test_every_assessment_is_shown_with_the_writers_override(ns: _Caller) -> None:
    await ns.hypothesis()
    await ns.experiment(result="p99 rose", tests=[{"key": HYP, "outcome": "refutes"}])
    # The writer states the claim holds after all, over the experiment.
    await ns.hypothesis(status="supported")
    # Restated without a status: the stated one carries forward, one statement still.
    await ns.hypothesis(rationale="Measured again with a warm cache")

    out = await ns.chain_showing(HYP, {HYP, EXP})

    (seed,) = _node(out, HYP)["rows"]
    assert seed["kind_state"]["status"] == "supported"
    assert seed["label"] == ""
    assert [(a["source"], a["memory_key"], a["outcome"]) for a in seed["assessments"]] == [
        ("writer", "", "supported"),
        ("experiment", EXP, "refuted"),
    ]
    assert seed["assessments"][0]["by"]


async def test_a_planned_experiments_edge_is_shown_but_assesses_nothing(ns: _Caller) -> None:
    from server.memory.api.models_graph import MemoryLinkInput
    from server.memory.app.ops import edge_row, link_edge
    from tests.integration._in_process import stores

    await ns.hypothesis()
    # A planned experiment, and a `refutes` edge from it that a writer outside
    # `memory.link`'s check wrote.
    await ns.experiment(status="planned", result="")
    link = MemoryLinkInput(org=ns.org, namespace=ns.namespace, from_key=EXP, to_key=HYP)
    async with stores():
        await link_edge(edge_row(link, EXP, HYP, "refutes", "sa:other"))

    out = await ns.chain_showing(HYP, {HYP, EXP})

    (edge,) = out["edges"]
    assert (edge["relation"], edge["author"]) == ("refutes", "sa:other")
    assert edge["sentence"].startswith(
        f"{EXP} (experiment, planned) refutes {HYP} (hypothesis, open)"
    )
    (seed,) = _node(out, HYP)["rows"]
    assert seed["kind_state"]["status"] == "open" and seed["assessments"] == []


async def test_pending_suggestions_come_apart_from_the_path(ns: _Caller) -> None:
    from server.core.datetimes import naive_utc_now_ms
    from server.memory.store import link_suggestions as store
    from tests.integration._in_process import stores
    from tests.integration._suggestions import pending, written

    async with stores():
        rows = await written(ns.org, ns.namespace, 2, prefix="chain")
        now = naive_utc_now_ms()
        await store.put_suggestions(
            [
                pending(rows[0], rows[1], at=now - timedelta(minutes=1)),
                pending(rows[0], at=now - timedelta(minutes=2), kind="experiment", status="done"),
            ]
        )
    first, second = rows[0].memory_key, rows[1].memory_key

    out = await ns.chain(first, direction="both")

    # The suggested link is no edge: the path holds the seed alone.
    assert [n["memory_key"] for n in out["nodes"]] == [first] and out["edges"] == []
    assert [(s["what"], s["from_key"], s["to_key"]) for s in out["suggested"]] == [
        ("link", first, second),
        ("kind", first, ""),
    ]
    link, kind = out["suggested"]
    assert link["sentence"] == f"{first} rests on {second} (suggested, said by the assistant)"
    assert kind["sentence"] == (
        f"{first} is an experiment (done) (suggested, said by the assistant)"
    )
    assert (kind["suggested_kind"], link["relation"]) == ("experiment", "depends_on")


async def test_a_decision_seed_carries_seed_decision(ns: _Caller) -> None:
    decision = await ns.call(
        "decision.record",
        category="deploy",
        scenario="roll back or hotfix the image",
        reasoning="rollback takes two minutes",
        outcome="rollback",
    )
    key = decision["memory_key"]

    out = await ns.chain_showing(key, {key})

    assert out["seed_decision"] is not None
    assert (out["seed_decision"]["memory_key"], out["seed_decision"]["outcome"]) == (
        key,
        "rollback",
    )
    (row,) = _node(out, key)["rows"]
    # A decision that is not set aside serves its stage, not a kind state.
    assert row["memory_type"] == "decision" and "kind_state" not in row


async def test_a_past_refutes_stored_as_contradicts_reads_contradicts(ns: _Caller) -> None:
    await ns.hypothesis()
    await ns.experiment(result="p99 rose")
    # A `refutes` written before the relation existed is stored as `contradicts`.
    await ns.link(EXP, HYP, "contradicts")

    out = await ns.chain_showing(HYP, {HYP, EXP})

    (edge,) = out["edges"]
    assert re.match(
        rf"{re.escape(EXP)} \(experiment, done\) contradicts {re.escape(HYP)} "
        r"\(hypothesis, open\)",
        edge["sentence"],
    ), edge["sentence"]
    (seed,) = _node(out, HYP)["rows"]
    assert seed["kind_state"]["status"] == "open" and seed["assessments"] == []
    # Walked from either end: the experiment's own why chain reaches the hypothesis.
    from_exp = await ns.chain(EXP)
    assert _keys(from_exp) == {EXP, HYP}
