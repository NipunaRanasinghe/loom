"""`memory.suggestion_decide` end to end, over suggestions put through the store as the
suggestion pass writes them. An accepted link is an ordinary `memory.link` edge written as
the acceptor, with keys alone; an accepted kind retypes its row, and an experiment's kind
sets the status of the hypothesis an earlier edge refutes. A rejected suggestion leaves the
list, a held row rejected in review drops its suggestions, and a redaction drops the ones
bound to its text with their reason and quote. A planned experiment accepted in the same
call as its `refutes` link leaves the link pending.

Needs LOOM_BASE_URL and the server's ClickHouse (LOOM_CH_HOST) for the store; the last
case runs only under the Postgres authority."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import httpx
import pytest

from server.core.datetimes import naive_utc_now_ms
from server.memory.domain import link_suggestions as domain
from server.memory.store import link_suggestions as store
from server.memory.store import operator_edges
from server.memory.store.rows import MemoryRow
from tests.integration import _in_process
from tests.integration._eventually import eventually
from tests.integration._resources import past_rate_limit, unique_org
from tests.integration._suggestions import pending, read_back

pytestmark = pytest.mark.asyncio

ACCEPTOR = "ana@example.test"


class _Ns:
    """One namespace of a fresh org: an admin who writes the rows, and a person who
    decides the suggestions on them."""

    def __init__(self, c: httpx.AsyncClient, org: str, namespace: str, tokens: dict[str, str]):
        self.c, self.org, self.namespace, self.tokens = c, org, namespace, tokens

    async def call(self, op: str, *, who: str = "admin", **body: Any) -> dict[str, Any]:
        sent = {"org": self.org, "namespace": self.namespace, **body}
        token = self.tokens[who]
        r = await past_rate_limit(
            lambda: self.c.post(
                f"/v1/{op}", json=sent, headers={"Authorization": f"Bearer {token}"}
            )
        )
        assert r.status_code == 200, (op, r.status_code, r.text[:500])
        out: dict[str, Any] = r.json()
        return out

    async def set(self, key: str, value: str, **kw: Any) -> dict[str, Any]:
        return await self.call(
            "memory.set", agent="a", memory_key=key, value=value, memory_type="semantic", **kw
        )

    async def rows(self, *keys: str) -> dict[str, MemoryRow]:
        """The live row at each key, read back once every one is there."""
        found: dict[str, MemoryRow] = {}

        async def all_read() -> bool:
            async with _in_process.stores():
                found.update(await read_back(self.org, self.namespace, list(keys)))
            return set(found) >= set(keys)

        await eventually(all_read, max_wait=15.0, description=f"{keys} read back")
        return found

    async def suggest(self, *rows: dict[str, Any]) -> None:
        async with _in_process.stores():
            await store.put_suggestions(list(rows))

    async def decide(
        self, decision: str, *rows: dict[str, Any], who: str = "person", **kw: Any
    ) -> list[dict[str, Any]]:
        """`rows` decided with the hash a listing serves for each."""
        out = await self.call(
            "memory.suggestion_decide",
            who=who,
            ids=[r["id"] for r in rows],
            decision=decision,
            approved_sha256={r["id"]: domain.content_sha256(r) for r in rows},
            **kw,
        )
        results: list[dict[str, Any]] = out["results"]
        return results

    async def stored(self, row: dict[str, Any]) -> dict[str, Any]:
        """A suggestion's newest stored version."""
        async with _in_process.stores():
            (got,) = [
                r
                for r in await store.by_ids(self.org, self.namespace, [row["id"]])
                if r["fingerprint"].decode() == row["fingerprint"]
            ]
        return got

    async def edges(self, from_key: str, relation: str) -> list[dict[str, Any]]:
        """The live edges of `relation` out of `from_key`, as stored."""
        async with _in_process.stores():
            rows = await operator_edges.edge_rows_out(
                self.org, self.namespace, [from_key], relations=[relation]
            )
        return [e for e in rows if e["tombstoned_at"] is None]

    async def kind(self, key: str) -> tuple[str, str, str]:
        got = await self.call("memory.get", agent="a", memory_key=key)
        state = got.get("kind_state") or {}
        return got["memory_type"], state.get("status", ""), state.get("status_by", "")


@asynccontextmanager
async def _namespace(control_plane_url: str, mint_test_token: Any, name: str) -> AsyncIterator[_Ns]:
    org, namespace = unique_org(name), f"{name}-{uuid.uuid4().hex[:8]}"
    tokens = {
        "admin": mint_test_token(
            org=org,
            namespaces=[namespace],
            roles=["admin"],
            subject="ops",
            is_service_account=False,
        ),
        "person": mint_test_token(
            org=org,
            namespaces=[namespace],
            roles=["writer"],
            subject=ACCEPTOR,
            is_service_account=False,
        ),
    }
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=60) as c:
        yield _Ns(c, org, namespace, tokens)


@pytest.fixture
async def ns(control_plane_url: str, mint_test_token: Any) -> AsyncIterator[_Ns]:
    async with _namespace(control_plane_url, mint_test_token, "decide") as caller:
        yield caller


def _at() -> Any:
    return naive_utc_now_ms() - timedelta(minutes=1)


async def test_accept_link_writes_operator_edge(ns: _Ns) -> None:
    await ns.set("auth/login", "The login form posts the password to the token endpoint")
    await ns.set("auth/tokens", "The token endpoint signs a session for a valid password")
    rows = await ns.rows("auth/login", "auth/tokens")
    s = pending(rows["auth/login"], rows["auth/tokens"], at=_at())
    await ns.suggest(s)
    (out,) = await ns.decide("accept", s, note="right")
    assert (out["decided"], out["state"], out["code"]) == (True, "accepted", "")
    assert out["edge"] == {
        "from_key": "auth/login",
        "to_key": "auth/tokens",
        "relation": "depends_on",
    }
    (edge,) = await ns.edges("auth/login", "depends_on")
    assert edge["to_key"] == "auth/tokens"
    assert (edge["label"], edge["explanation"]) == ("suggested", "")
    assert edge["evidence"] == [f"suggestion:{s['id']}", "capture:capture-1"]
    assert ACCEPTOR in edge["author"]
    assert edge["declared_at"] is not None
    decided = await ns.stored(s)
    assert (decided["state"], decided["reason"], decided["quote"]) == ("accepted", "", "")
    assert decided["decision_note"] == "right" and ACCEPTOR in decided["decided_by"]
    # A second accept writes nothing.
    (again,) = await ns.decide("accept", s)
    assert (again["decided"], again["code"]) == (False, "not_pending")
    assert len(await ns.edges("auth/login", "depends_on")) == 1


async def test_accept_kind_sets_memory_type(ns: _Ns) -> None:
    await ns.set("cache/warm", "Warming the cache at deploy keeps the first requests fast")
    rows = await ns.rows("cache/warm")
    s = pending(rows["cache/warm"], at=_at(), kind="hypothesis", status="open")
    await ns.suggest(s)
    (out,) = await ns.decide("accept", s)
    assert (out["decided"], out["recorded_kind"]) == (True, "hypothesis")
    assert await ns.kind("cache/warm") == ("hypothesis", "open", "")
    got = await ns.call("memory.get", agent="a", memory_key="cache/warm")
    assert got["value"] == rows["cache/warm"].value


async def test_accept_experiment_kind_moves_an_earlier_evidence_target(ns: _Ns) -> None:
    await ns.call(
        "hypothesis.record",
        agent="a",
        memory_key="hyp:cache",
        name="cache warming",
        claim="Warming the cache at deploy keeps p99 under 50 ms",
    )
    await ns.set("bench/run", "Replayed the deploy trace with a warm cache: p99 was 80 ms")
    # Linked before the row is an experiment, the edge assesses nothing.
    await ns.call(
        "memory.link", agent="a", from_key="bench/run", to_key="hyp:cache", relation="refutes"
    )
    assert (await ns.kind("hyp:cache"))[1] in ("", "open")
    rows = await ns.rows("bench/run")
    s = pending(rows["bench/run"], at=_at(), kind="experiment", status="done")
    await ns.suggest(s)
    (out,) = await ns.decide("accept", s)
    assert (out["decided"], out["recorded_kind"]) == (True, "experiment")

    async def refuted() -> bool:
        return (await ns.kind("hyp:cache"))[1:] == ("refuted", "bench/run")

    await eventually(refuted, max_wait=15.0, description="the hypothesis refuted by bench/run")


async def test_reject_then_list_omits_it(ns: _Ns) -> None:
    await ns.set("auth/login", "The login form posts the password to the token endpoint")
    await ns.set("auth/tokens", "The token endpoint signs a session for a valid password")
    rows = await ns.rows("auth/login", "auth/tokens")
    s = pending(rows["auth/login"], rows["auth/tokens"], at=_at())
    await ns.suggest(s)
    listed = await ns.call("memory.suggestions", who="person")
    assert [x["id"] for x in listed["suggestions"]] == [s["id"]]
    # A reject takes no hash.
    out = await ns.call(
        "memory.suggestion_decide", who="person", ids=[s["id"]], decision="reject", note="no"
    )
    assert [(r["decided"], r["state"]) for r in out["results"]] == [(True, "rejected")]
    listed = await ns.call("memory.suggestions", who="person")
    assert listed["suggestions"] == [] and listed["total"] == 0
    async with _in_process.stores():
        assert await store.rejected(ns.org, ns.namespace, [s["fingerprint"]])
    assert await ns.edges("auth/login", "depends_on") == []


async def test_held_row_reject_drops_its_suggestions(
    control_plane_url: str, mint_test_token: Any
) -> None:
    async with _namespace(control_plane_url, mint_test_token, "decide-held") as ns:
        ns.tokens["proposer"] = mint_test_token(
            org=ns.org, namespaces=[ns.namespace], roles=["writer"], subject="capture-bot"
        )
        await ns.set("auth/tokens", "The token endpoint signs a session for a valid password")
        wrote = await ns.set(
            "auth/login",
            "The login form posts the password to the token endpoint",
            who="proposer",
            proposed=True,
        )
        assert wrote["status"] == "proposed", wrote
        target = (await ns.rows("auth/tokens"))["auth/tokens"]
        async with _in_process.stores():
            from server.memory.store.reads import heads_by_ids

            held = (await heads_by_ids(ns.org, ns.namespace, [wrote["memory_id"]]))[
                wrote["memory_id"]
            ]
        s = pending(held, target, at=_at()) | {"held": 1}
        await ns.suggest(s)
        # Its writer sees the held row, and the accept waits for the keep; with sign-in on,
        # anyone else reads it as not found.
        (waiting,) = await ns.decide("accept", s, who="proposer")
        assert (waiting["decided"], waiting["code"]) == (False, "row_held")
        (proposal,) = (await ns.call("memory.proposals"))["proposals"]
        decided = await ns.call(
            "memory.proposal_decide",
            memory_keys=["auth/login"],
            decision="reject",
            approved_sha256={"auth/login": proposal["content_sha256"]},
        )
        assert [r["decided"] for r in decided["results"]] == [True], decided
        dropped = await ns.stored(s)
        assert (dropped["state"], dropped["decision_code"]) == ("dropped", "row_rejected")
        assert (dropped["reason"], dropped["quote"]) == ("", "")


async def test_redact_scrubs_reason_and_quote(ns: _Ns) -> None:
    first = await ns.set("auth/login", "The login form posts the vault code 4417")
    rows = await ns.rows("auth/login")
    await ns.set("auth/tokens", "The token endpoint signs a session for a valid password")
    target = (await ns.rows("auth/tokens"))["auth/tokens"]
    s = pending(rows["auth/login"], target, at=_at()) | {"quote": "the vault code 4417"}
    await ns.suggest(s)
    await ns.set("auth/login", "The login form posts the password to the token endpoint")

    async def both() -> bool:
        got = await ns.call("memory.history", agent="a", memory_key="auth/login")
        return len(got["rows"]) >= 2

    await eventually(both, max_wait=15.0, description="both versions in history")
    out = await ns.call(
        "memory.redact", memory_id=first["memory_id"], version=first["version"], reason="pii"
    )
    assert out["redacted"] is True, out
    dropped = await ns.stored(s)
    assert (dropped["state"], dropped["decision_code"]) == ("dropped", "redacted")
    async with _in_process.stores() as ch:
        left = await ch.query_one(
            "SELECT count() AS n FROM loom.memory_suggestions "
            "WHERE org = {org:String} AND namespace = {ns:String} AND id = {id:String} "
            "AND (reason != '' OR quote != '')",
            params={"org": ns.org, "ns": ns.namespace, "id": s["id"]},
        )
    assert int(left["n"]) == 0


async def test_planned_kind_and_its_refutes_in_one_call(ns: _Ns) -> None:
    await ns.call(
        "hypothesis.record",
        agent="a",
        memory_key="hyp:cache",
        name="cache warming",
        claim="Warming the cache at deploy keeps p99 under 50 ms",
    )
    await ns.set("bench/run", "Replay the deploy trace with a warm cache next week")
    rows = await ns.rows("bench/run", "hyp:cache")
    planned = pending(rows["bench/run"], at=_at(), kind="experiment", status="planned")
    refutes = pending(rows["bench/run"], rows["hyp:cache"], at=_at(), relation="refutes")
    await ns.suggest(planned, refutes)
    out = await ns.decide("accept", planned, refutes)
    assert [(r["decided"], r["code"]) for r in out] == [
        (True, ""),
        (False, "planned_has_outcome"),
    ]
    assert await ns.edges("bench/run", "refutes") == []
    assert (await ns.kind("bench/run"))[:2] == ("experiment", "planned")
    assert (await ns.kind("hyp:cache"))[1] in ("", "open")
    assert (await ns.stored(refutes))["state"] == "pending"


async def test_accept_under_postgres_authority(
    control_plane_url: str, mint_test_token: Any
) -> None:
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        authority = (await c.get("/v1/health")).json().get("storage_authority")
    if authority != "postgres":
        pytest.skip("runs under the Postgres authority")
    async with _namespace(control_plane_url, mint_test_token, "decide-pg") as ns:
        await ns.set("auth/login", "The login form posts the password to the token endpoint")
        await ns.set("auth/tokens", "The token endpoint signs a session for a valid password")
        rows = await ns.rows("auth/login", "auth/tokens")
        link = pending(rows["auth/login"], rows["auth/tokens"], at=_at())
        kind = pending(rows["auth/tokens"], at=_at(), kind="requirement")
        await ns.suggest(link, kind)
        out = await ns.decide("accept", link, kind)
        assert [(r["decided"], r["state"]) for r in out] == [(True, "accepted")] * 2
        assert len(await ns.edges("auth/login", "depends_on")) == 1
        assert (await ns.kind("auth/tokens"))[0] == "requirement"
