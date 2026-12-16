"""An agent's namespace: made on its first exchange as an account is (its row
names its one owner, the agent, and that owner's grant follows), never one
the trust did not make, and finished by a later exchange when cut off."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

import pytest

from server.auth import agents, machines, self_signup
from server.core import pg_registry
from server.core.errors import GrantBusyError
from server.identity.app.directory import IdentityDirectory
from server.observability import audit

_NOW = datetime(2026, 10, 16, 12, 0, 0)
_TRUST: machines.Machine = {
    "name": "fleet",
    "org": "acme",
    "ns_roles": [],
    "public_keys": "",
    "issuer": "https://issuer.example",
    "audience": "loom",
    "claims": {"tenant_id": "t1"},
    "agent_claim": "agent_id",
    "jwks_uri": "",
    "max_token_s": 3600,
    "max_agents": 1000,
}


@pytest.fixture
def world(monkeypatch) -> dict[str, Any]:
    state: dict[str, Any] = {
        "rows": {},
        "made": [],
        "granted": [],
        "grant_rows": set(),
        "used": set(),
        "traced": set(),
        # The trusts as saved, which `ensure_namespace` reads again under the trust's claim.
        "bots": {"fleet": _TRUST},
    }

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any]) -> Any:
            if "count()" in sql:  # the trust's live agent namespaces
                return {"n": sum(bool(r.get("active")) for r in state["rows"].values())}
            if "namespace_grants" in sql:
                return {"x": 1} if (params["ns"], params["who"]) in state["grant_rows"] else None
            return state["rows"].get(params["ns"])

    async def grant(org: str, ns: str, subject: str) -> None:
        state["granted"].append((org, ns, subject))
        state["grant_rows"].add((ns, subject))

    async def provision(**kw: Any) -> pg_registry.Written:
        # As provision_account does: the row, then its owner's grant.
        state["made"].append(kw)
        state["rows"][kw["namespace"]] = {
            "active": True,
            "tags": kw["tags"],
            "owner_email": kw["subject"],
        }
        await self_signup.insert_owner_grant(kw["org"], kw["namespace"], kw["subject"])
        return pg_registry.Written()

    async def emit(*a: Any, **k: Any) -> str:
        return ""

    async def in_use(
        self: Any, org: str, namespace: str, *, skip_request_traces: bool = False, **_k: Any
    ) -> bool:
        traced = namespace in state["traced"] and not skip_request_traces
        return traced or namespace in state["used"]

    async def get(name: str, *, active_only: bool = True) -> machines.Machine | None:
        return state["bots"].get(name)

    monkeypatch.setattr(IdentityDirectory, "in_use", in_use)
    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(agents, "get_client", lambda: _CH())
    monkeypatch.setattr(self_signup, "provision_account", provision)
    monkeypatch.setattr(self_signup, "insert_owner_grant", grant)
    monkeypatch.setattr(audit, "emit", emit)
    return state


def _ensure(trust: machines.Machine = _TRUST, agent: str = "a1") -> str:
    return asyncio.run(agents.ensure_namespace(trust, agent))


def test_the_first_exchange_makes_the_agents_namespace_once(world) -> None:
    assert _ensure() == _ensure() == "fleet-a1"
    [made] = world["made"]
    assert made["subject"] == "sa:fleet:a1" and made["tags"] == ["machine:fleet"]
    assert made["contact_email"] == ""  # a sign-in by email never resolves to an agent
    assert world["granted"] == [("acme", "fleet-a1", "sa:fleet:a1")]  # its one owner


def test_a_name_the_trust_did_not_make_is_refused(world) -> None:
    for row in (
        {"active": True, "tags": [], "owner_email": "lee"},  # someone's own namespace
        {"active": True, "tags": ["machine:fleet"], "owner_email": "mallory"},  # a forged tag
    ):
        world["rows"]["fleet-a1"] = row
        with pytest.raises(machines.Refused, match="not this trust's"):
            _ensure()
    assert world["made"] == []


def test_a_name_holding_data_with_no_row_is_not_made(world) -> None:
    """The issuer names the agent, so its namespace may already hold someone's data."""
    world["used"].add("fleet-a1")
    with pytest.raises(machines.Refused, match="not this trust's"):
        _ensure()
    assert world["made"] == [] and world["granted"] == []


def test_rows_a_request_wrote_about_itself_do_not_take_the_name_from_the_agent(world) -> None:
    """Looking the agent up before its first exchange leaves a latency reading or a
    trace under the name."""
    world["traced"].add("fleet-a1")
    assert _ensure() == "fleet-a1"
    [made] = world["made"]
    assert made["subject"] == "sa:fleet:a1"
    assert world["granted"] == [("acme", "fleet-a1", "sa:fleet:a1")]


def test_a_released_agent_namespace_is_not_made_again(world) -> None:
    # As release_claim leaves it: inactive, its owner cleared.
    world["rows"]["fleet-a1"] = {"active": False, "tags": ["machine:fleet"], "owner_email": ""}
    with pytest.raises(machines.Refused, match="released"):
        _ensure()


@pytest.mark.parametrize(("value", "ok"), [("a1", True), ("agent-7", True), ("A1", False)])
def test_the_agent_claim_is_taken_as_given_or_refused(value: str, ok: bool) -> None:
    if ok:
        assert agents.agent_of(_TRUST, {"agent_id": value}) == value
    else:
        with pytest.raises(machines.Refused):
            agents.agent_of(_TRUST, {"agent_id": value})


def test_a_caller_cannot_give_a_namespace_a_trusts_mark() -> None:
    from server.identity.api.models import NamespaceRegisterInput
    from server.identity.app.namespace import registry_row

    inp = NamespaceRegisterInput(
        org="acme", namespace="fleet-victim", owner_email="mallory", tags=["machine:fleet", "x"]
    )
    assert registry_row(inp, None, _NOW)["tags"] == ["x"]
    stored = {
        **registry_row(inp, None, _NOW),
        "tags": ["machine:fleet"],
        "owner_email": "sa:fleet:victim",
    }
    kept = registry_row(inp, stored, _NOW)
    assert kept["tags"] == ["x", "machine:fleet"]  # the trust's own mark stays
    assert kept["owner_email"] == "sa:fleet:victim"  # and its binding to the agent


def test_a_trust_makes_no_more_agents_than_its_limit(world) -> None:
    world["bots"]["fleet"] = {**_TRUST, "max_agents": 1}
    assert _ensure() == _ensure() == "fleet-a1"  # still its own
    with pytest.raises(machines.Refused, match="made its agents"):
        _ensure(agent="a2")


@pytest.mark.parametrize(
    ("saved", "refusal", "says"),
    [
        ({**_TRUST, "org": "beta"}, GrantBusyError, "moved to another org"),
        (None, machines.Refused, "no active bot"),  # disabled
        ({**_TRUST, "agent_claim": ""}, machines.Refused, "no active bot"),
        ({**_TRUST, "max_agents": 0}, machines.Refused, "has made its agents"),
        # What the caller's token was taken by, or which claim names its agent.
        ({**_TRUST, "issuer": "https://other.example"}, GrantBusyError, "changed since"),
        ({**_TRUST, "audience": "elsewhere"}, GrantBusyError, "changed since"),
        ({**_TRUST, "jwks_uri": "https://keys.example"}, GrantBusyError, "changed since"),
        ({**_TRUST, "claims": {"tenant_id": "t2"}}, GrantBusyError, "changed since"),
        ({**_TRUST, "max_token_s": 60}, GrantBusyError, "changed since"),
        ({**_TRUST, "agent_claim": "sub"}, GrantBusyError, "changed since"),
    ],
)
def test_a_trust_changed_since_its_caller_read_it_makes_no_namespace(
    world, saved: machines.Machine | None, refusal: type[Exception], says: str
) -> None:
    """The caller read the trust before the namespace's claim (an exchange as it verified
    the token): a move, a disable, a dropped agent claim, a lowered limit, or a change to
    what the trust takes tokens by saved since is read again under the trust's claim, and
    no namespace is made from the row read first."""
    world["bots"]["fleet"] = saved
    with pytest.raises(refusal, match=says):
        _ensure()
    assert world["made"] == [] and world["granted"] == []


def test_an_agent_whose_namespace_is_made_takes_no_claim_on_its_trust(world, monkeypatch) -> None:
    """Once its namespace and owner grant are written, an agent's exchange neither reads its
    trust nor takes the trust's claim, so it costs the same however many agents the trust
    has. A trust disabled since ends that agent's token through its revocation, not here."""
    from contextlib import asynccontextmanager

    assert _ensure() == "fleet-a1"
    world["bots"]["fleet"] = None  # read again, the trust would refuse
    claimed: list[str] = []

    @asynccontextmanager
    async def bot_change(name: str) -> Any:
        claimed.append(name)
        yield

    monkeypatch.setattr(agents, "bot_change", bot_change)
    assert _ensure() == "fleet-a1"
    assert claimed == []


def test_a_trust_disabled_since_its_agents_row_was_made_finishes_no_grant(world) -> None:
    """A first exchange cut off after the row leaves the owner grant to the next one; once
    the trust is disabled, none writes it."""
    world["rows"]["fleet-a1"] = {
        "active": True,
        "tags": ["machine:fleet"],
        "owner_email": "sa:fleet:a1",
    }
    world["bots"]["fleet"] = None
    with pytest.raises(machines.Refused, match="no active bot"):
        _ensure()
    assert world["granted"] == []


class _Counter:
    def __init__(self) -> None:
        self.ticks: list[dict[str, str]] = []

    def add(self, n: int, attributes: dict[str, str]) -> None:
        self.ticks.extend([attributes] * n)


def test_each_new_agent_and_each_refusal_at_the_cap_is_counted(world, monkeypatch) -> None:
    from server.observability import metrics

    counter = _Counter()
    monkeypatch.setattr(metrics, "_agents_provisioned", counter)
    world["bots"]["fleet"] = {**_TRUST, "max_agents": 1}
    _ensure()
    _ensure()  # its own again: not a new agent
    with pytest.raises(machines.Refused):
        _ensure(agent="a2")
    assert counter.ticks == [
        {"outcome": "made"},
        {"outcome": "at_cap"},
    ]


def test_a_failing_counter_never_fails_the_exchange(world, monkeypatch) -> None:
    from server.observability import metrics

    class _Broken:
        def add(self, *a: object, **k: object) -> None:
            raise RuntimeError("exporter down")

    monkeypatch.setattr(metrics, "_agents_provisioned", _Broken())
    assert _ensure() == "fleet-a1"


def test_a_first_exchange_cut_off_before_its_grant_is_finished_by_the_next(
    world, monkeypatch
) -> None:
    real = self_signup.insert_owner_grant
    calls = {"n": 0}

    async def fails_once(org: str, ns: str, subject: str) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("ClickHouse away")
        await real(org, ns, subject)

    from server.observability import metrics

    counter = _Counter()
    monkeypatch.setattr(metrics, "_agents_provisioned", counter)
    monkeypatch.setattr(self_signup, "insert_owner_grant", fails_once)
    with pytest.raises(RuntimeError):
        _ensure()  # the row landed, its grant did not
    _ensure()  # the next exchange finishes it
    _ensure()  # and a later one is a repeat
    assert world["granted"] == [("acme", "fleet-a1", "sa:fleet:a1")]
    # It holds a slot from its row on: counted once, by the exchange that finished it.
    assert counter.ticks == [{"outcome": "made"}]


def test_a_grant_written_since_the_check_is_left_alone_and_not_counted(world, monkeypatch) -> None:
    from server.observability import metrics

    counter = _Counter()
    monkeypatch.setattr(metrics, "_agents_provisioned", counter)
    # A first exchange cut off after the row; a grant change for the agent lands
    # between this exchange's check and its re-check under the grant's claim.
    world["rows"]["fleet-a1"] = {
        "active": True,
        "tags": ["machine:fleet"],
        "owner_email": "sa:fleet:a1",
    }
    answers = iter([False, True])

    async def granted(org: str, ns: str, who: str) -> bool:
        return next(answers)

    monkeypatch.setattr(agents, "_granted", granted)
    assert _ensure() == "fleet-a1"
    assert world["granted"] == []
    assert counter.ticks == []


def test_a_grant_revoked_since_stays_revoked(world, monkeypatch) -> None:
    from server.observability import metrics

    counter = _Counter()
    monkeypatch.setattr(metrics, "_agents_provisioned", counter)
    _ensure()
    world["granted"].clear()  # its row, revoked or not, stays in grant_rows
    _ensure()
    assert world["granted"] == []
    assert counter.ticks == [{"outcome": "made"}]


def test_the_repair_holds_the_grants_claim(world, monkeypatch) -> None:
    # A revocation of that grant runs under its claim: the repair's read and
    # write must not straddle one.
    from contextlib import asynccontextmanager

    from server.auth import grant_claims

    held: list[tuple[str, str, str]] = []

    @asynccontextmanager
    async def claimed(org: str, ns: str, subject: str) -> Any:
        held.append((org, ns, subject))
        yield

    monkeypatch.setattr(grant_claims, "grant_change", claimed)
    world["rows"]["fleet-a1"] = {
        "active": True,
        "tags": ["machine:fleet"],
        "owner_email": "sa:fleet:a1",
    }
    _ensure()
    assert held == [("acme", "fleet-a1", "sa:fleet:a1")]
    assert world["granted"] == [("acme", "fleet-a1", "sa:fleet:a1")]
    _ensure()  # granted now: an exchange takes no claim for it
    assert held == [("acme", "fleet-a1", "sa:fleet:a1")]
