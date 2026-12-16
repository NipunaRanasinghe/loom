"""The operator's bot actions: a bot is one org's, on namespaces that exist,
and replacing or disabling it ends the tokens it holds."""

from __future__ import annotations

import asyncio
import contextlib
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from server.auth import machines, revocation
from server.core import pg_registry
from server.core.errors import GrantBusyError
from server.identity.app import account_admin
from server.identity.store import namespaces

_KEY = machines.generate_key()[1].decode()
_real_wait = revocation.wait_out


@pytest.mark.parametrize(
    ("org", "roles"),
    [
        ("*", ["shared=writer"]),
        ("", ["shared=writer"]),
        ("acme", ["*=writer"]),
        ("acme", ["a b=viewer"]),
    ],
)
def test_a_bot_is_one_orgs_on_named_namespaces(org: str, roles: list[str]) -> None:
    with pytest.raises(ValueError):
        account_admin.bot_from(name="b", org=org, namespace_roles=roles, public_key_pem=_KEY)


@pytest.mark.parametrize(
    ("name", "ok"), [("ci-a1b2c3", False), ("ci-a1b2c", True), ("triage", True)]
)
def test_a_bot_never_takes_a_service_accounts_subject(name: str, ok: bool) -> None:
    # A person's are `sa:<name>-<6 hex>`.
    def make() -> None:
        account_admin.bot_from(
            name=name, org="acme", namespace_roles=["a=writer"], public_key_pem=_KEY
        )

    if ok:
        make()
    else:
        with pytest.raises(ValueError, match="six hex"):
            make()


@pytest.mark.parametrize("ns", ["acme.prod", "Team_A", "u-lee-1a2b3c4d"])
def test_any_registered_namespace_name_will_do(ns: str) -> None:
    bot = account_admin.bot_from(
        name="b", org="acme", namespace_roles=[f"{ns}=writer"], public_key_pem=_KEY
    )
    assert bot["ns_roles"] == [(ns, "writer")]


def test_a_trust_issuer_is_kept_as_given_slash_and_all() -> None:
    # Some issuers' `iss` ends in a slash, and a token's `iss` is compared exactly.
    bot = account_admin.bot_from(
        name="deploy",
        org="acme",
        namespace_roles=["deploys=writer"],
        issuer="https://sts.example/tenant/",
        audience="loom",
        claims=["repository=acme/app"],
    )
    assert bot["issuer"] == "https://sts.example/tenant/"


@pytest.mark.parametrize(
    ("given", "ok"), [(None, True), (60, True), (86400, True), (59, False), (86401, False)]
)
def test_a_bots_longest_token_is_a_minute_to_a_day(given: int | None, ok: bool) -> None:
    def make() -> machines.Machine:
        lifetime = {} if given is None else {"max_access_token_s": given}
        return account_admin.bot_from(
            name="b", org="acme", namespace_roles=["a=writer"], public_key_pem=_KEY, **lifetime
        )

    if ok:
        assert make()["max_access_token_s"] == (3600 if given is None else given)
    else:
        with pytest.raises(ValueError, match="max_access_token_s is 60 to 86400 seconds"):
            make()


_real_ready = machines.access_token_maximum_ready


@pytest.fixture
def world(monkeypatch) -> dict[str, Any]:
    state: dict[str, Any] = {"bots": {}, "revoked": [], "outright": set(), "namespaces": {"triage"}}
    state |= {"audited": [], "fleet_ready": True}

    async def get(name: str, *, active_only: bool = True) -> machines.Machine | None:
        bot = state["bots"].get(name)
        return bot if bot and (bot["active"] or not active_only) else None

    async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
        state["bots"][m["name"]] = {**m, "active": active}

    async def is_active(org: str, namespace: str, **kw: Any) -> bool:
        return namespace in state["namespaces"]

    async def revoked_outright(jti: str) -> bool:
        return jti in state["outright"]

    async def cut_off(subject: str, **kw: Any) -> None:
        if state.get("revoke_fails"):
            raise RuntimeError("ClickHouse away")
        state["revoked"].append((subject, kw["reason"]))
        state["cutoff"] = kw["issued_before"]

    async def no_wait(cutoff: Any) -> None:
        return None

    async def emit(event_type: str, **kw: Any) -> str:
        state["audited"].append((event_type, kw["subject"]))
        return ""

    async def fleet_ready(ch: Any) -> bool:
        return state["fleet_ready"]

    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "access_token_maximum_ready", fleet_ready)
    monkeypatch.setattr(machines, "save", save)
    monkeypatch.setattr(namespaces, "is_active", is_active)
    monkeypatch.setattr(revocation, "revoked_outright", revoked_outright)
    monkeypatch.setattr(revocation, "cut_off", cut_off)
    monkeypatch.setattr(account_admin.audit, "emit", emit)
    monkeypatch.setattr(revocation, "wait_out", no_wait)
    return state


def _bot(roles: list[str]) -> machines.Machine:
    return account_admin.bot_from(
        name="triage", org="acme", namespace_roles=roles, public_key_pem=_KEY
    )


def test_a_bot_on_a_namespace_that_does_not_exist_is_refused(world) -> None:
    with pytest.raises(ValueError, match="no namespace ghost"):
        asyncio.run(account_admin.create_bot(_bot(["ghost=writer"]), by="ops", replace=False))


def _bot_allowed(seconds: int) -> machines.Machine:
    return account_admin.bot_from(
        name="triage",
        org="acme",
        namespace_roles=["triage=writer"],
        public_key_pem=_KEY,
        max_access_token_s=seconds,
    )


def test_a_maximum_other_than_an_hour_waits_for_the_whole_fleet(world) -> None:
    world["fleet_ready"] = False
    with pytest.raises(ValueError, match=f"all run migration {machines.ACCESS_TOKEN_MIGRATION} "):
        asyncio.run(account_admin.create_bot(_bot_allowed(600), by="ops", replace=False))
    assert world["bots"] == {}
    asyncio.run(account_admin.create_bot(_bot_allowed(3600), by="ops", replace=False))
    world["fleet_ready"] = True
    asyncio.run(account_admin.create_bot(_bot_allowed(600), by="ops", replace=True))
    assert world["bots"]["triage"]["max_access_token_s"] == 600
    created = [s for e, s in world["audited"] if e == "auth.machine_created"]
    assert [s["max_access_token_s"] for s in created] == [3600, 600]


def test_an_unread_fleet_refuses_a_maximum_other_than_an_hour(world, monkeypatch) -> None:
    from server.core import instances

    async def unread(*a: Any, **kw: Any) -> list[dict[str, Any]]:
        raise ConnectionError("offline")

    monkeypatch.setattr(machines, "access_token_maximum_ready", _real_ready)
    monkeypatch.setattr(instances, "read_live", unread)
    monkeypatch.setattr("server.core.ch.get_client", lambda: None)
    with pytest.raises(ValueError, match=f"all run migration {machines.ACCESS_TOKEN_MIGRATION} "):
        asyncio.run(account_admin.create_bot(_bot_allowed(600), by="ops", replace=False))
    assert world["bots"] == {}


def test_a_subject_revoked_outright_makes_no_bot(world) -> None:
    world["outright"].add("sa:triage")
    with pytest.raises(ValueError, match="revoked outright"):
        asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))


def test_replacing_a_bot_ends_the_tokens_it_had(world) -> None:
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    assert world["revoked"] == []
    with pytest.raises(ValueError, match="exists"):
        asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=False))
    asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True))
    assert world["revoked"] == [("sa:triage", "bot replaced")]
    assert asyncio.run(account_admin.disable_bot("triage", by="ops"))
    assert world["revoked"][-1] == ("sa:triage", "bot disabled")


def test_a_bot_moved_to_another_org_after_its_disable_was_admitted_is_left(world) -> None:
    # The bot's org is admitted before the bot's lock is taken; a replace that moves it to
    # another org in between must not have it disabled there unchecked. The race is the
    # caller's to retry, not an input error.
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    admitted: list[str] = []

    async def admit(org: str) -> None:
        admitted.append(org)
        world["bots"]["triage"] = {**world["bots"]["triage"], "org": "beta"}

    with pytest.raises(GrantBusyError, match="moved to another org") as busy:
        asyncio.run(account_admin.disable_bot("triage", by="ops", admit=admit))
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 1
    assert admitted == ["acme"]
    assert world["bots"]["triage"]["active"] and world["revoked"] == []


def test_a_bot_moved_after_its_create_was_admitted_is_left(world) -> None:
    # The org a create moves the bot out of is admitted before the bot's lock is taken; a
    # replace that moves it to a third org in between must not have it taken from there
    # unchecked. The race is the caller's to retry, not an input error.
    asyncio.run(
        account_admin.create_bot(
            {**_bot(["triage=writer"]), "org": "beta"}, by="ops", replace=False
        )
    )
    admitted: list[str] = []

    async def admit(org: str) -> None:
        admitted.append(org)
        world["bots"]["triage"] = {**world["bots"]["triage"], "org": "gamma"}

    async def create() -> None:
        orgs = await account_admin.admit_bot_move("triage", "acme", admit)
        await account_admin.create_bot(
            _bot(["triage=viewer"]), by="ops", replace=True, admitted=orgs
        )

    with pytest.raises(GrantBusyError, match="moved to another org"):
        asyncio.run(create())
    assert admitted == ["beta"]
    assert world["bots"]["triage"]["org"] == "gamma" and world["revoked"] == []


@pytest.mark.parametrize("failing", [None, "cutoff", "release", "cancelled"])
def test_a_create_that_moves_a_bot_is_audited_in_both_orgs(
    world, monkeypatch, failing: str | None
) -> None:
    """The org a create takes the bot from gets an `auth.machine_moved` row, and the org it
    is saved in an `auth.machine_created` row marked moved. Each org's admins read its own
    rows, so neither names the other org or tells one org the other's bot. Once the save has
    returned the old tokens are cut off and the rows written whatever comes after it: the
    cutoff waiting on another revocation, or the request cancelled then; the change's bound
    expiring as a claim is released is no failure at all. The resend a failure asks for
    finds the bot moved already, with no move left to record. The old tokens are cut off
    first, never left waiting behind the audit's inserts, and the rows go in before the wait
    for every replica's clock, which a stop may cut; a create that answers waits it out, so
    the key it hands back works at once."""
    asyncio.run(
        account_admin.create_bot(
            {**_bot(["triage=writer"]), "org": "beta"}, by="ops", replace=False
        )
    )
    audited: list[tuple[str, str, dict[str, Any]]] = []
    order: list[str] = []
    cut_off = revocation.cut_off

    async def emit(event_type: str, **kw: Any) -> str:
        audited.append((event_type, kw["org"], kw["subject"]))
        order.append(event_type)
        return ""

    async def cutting_off(subject: str, **kw: Any) -> None:
        order.append("cutoff")
        await cut_off(subject, **kw)

    async def waiting(cutoff: Any) -> None:
        order.append("wait")

    async def admit(org: str) -> None:
        return None

    async def create() -> None:
        orgs = await account_admin.admit_bot_move("triage", "acme", admit)
        await account_admin.create_bot(
            _bot(["triage=viewer"]), by="ops", replace=True, admitted=orgs
        )

    async def busy(subject: str, **kw: Any) -> None:
        order.append("cutoff")
        raise GrantBusyError("another revocation of this subject is running; retry shortly")

    monkeypatch.setattr(account_admin.audit, "emit", emit)
    monkeypatch.setattr(revocation, "cut_off", busy if failing == "cutoff" else cutting_off)
    monkeypatch.setattr(revocation, "wait_out", waiting)
    if failing == "release":
        _release_outlives_the_bound(world, monkeypatch)
    if failing == "cancelled":
        releasing = _bot_claim_released_slowly(monkeypatch)

        async def cancelled_as_its_claim_is_released() -> bool:
            task = asyncio.create_task(create())
            await releasing.wait()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            return task.cancelled()

        assert asyncio.run(cancelled_as_its_claim_is_released())
    elif failing == "cutoff":
        with pytest.raises(account_admin.SaveUnfinished):
            asyncio.run(create())
    else:
        asyncio.run(create())
    assert [(e, org) for e, org, _ in audited] == [
        ("auth.machine_created", "acme"),
        ("auth.machine_moved", "beta"),
    ]
    assert audited[0][2]["moved"] is True and "beta" not in repr(audited[0][2])
    assert audited[1][2] == {"name": "triage", "moved": True}
    rows = ["auth.machine_created", "auth.machine_moved"]
    waited = failing in (None, "release")
    assert order == (["cutoff", *rows, "wait"] if waited else ["cutoff", *rows])


def test_a_cutoff_refused_after_the_save_says_the_bot_may_be_saved(
    world, monkeypatch, caplog
) -> None:
    """The cutoff a replace takes once its bot is saved can find another revocation of the
    bot's subject running: that is no refusal of the create, whose bot stands, so it is
    raised as an unfinished save carrying the busy claim, never as the claim itself. Its
    caller logs it (the route) or says it (the CLI), so it is not logged here too."""
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))

    async def busy(subject: str, **kw: Any) -> None:
        raise GrantBusyError("another revocation of this subject is running; retry shortly")

    monkeypatch.setattr(revocation, "cut_off", busy)
    with pytest.raises(account_admin.SaveUnfinished, match="may be saved") as unfinished:
        asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True))
    assert isinstance(unfinished.value.__cause__, GrantBusyError)
    assert unfinished.value.tokens_left
    assert world["bots"]["triage"]["ns_roles"] == [("triage", "viewer")]
    assert "its old tokens are not cut off" not in caplog.text


def _trust_bot() -> machines.Machine:
    return account_admin.bot_from(
        name="deploy",
        org="acme",
        namespace_roles=["triage=writer"],
        issuer="https://sts.example",
        audience="loom",
        claims=["repository=acme/app"],
    )


def _bot_claim_released_slowly(monkeypatch, seconds: float = 5) -> asyncio.Event:
    """Claims as the unit fakes take them, the bot's taking `seconds` to release; the event
    returned is set once that release has begun."""
    from server.auth import grant_claims
    from tests.unit.claims_fake import MemoryClaims

    claims, releasing = MemoryClaims(), asyncio.Event()

    async def take(name: str, **kw: Any) -> Any:
        claim = await claims.take(name, **kw)
        if claim is not None and name.startswith("bot:"):

            async def release() -> None:
                releasing.set()
                await asyncio.sleep(seconds)
                claims.held.discard(name)

            claim.release = release
        return claim

    monkeypatch.setattr(grant_claims, "take", take)
    return releasing


def _release_outlives_the_bound(world, monkeypatch) -> None:
    """The save returns, then the bot's claim takes longer to release than is left of the
    bound (`_bounded`) of the namespace's claim, taken before it, which cuts the change off.
    A release itself never raises (`Lease.release`): its time is what can run out."""
    from server.auth import grant_claims

    _bot_claim_released_slowly(monkeypatch)
    monkeypatch.setattr(grant_claims, "CHANGE_S", 0.5)


def _save_outlives_its_claim(world, monkeypatch) -> None:
    """The save lands, and its answer comes after the change's bound (`_bounded`) ran out,
    which cuts the change off once the save has answered."""
    from server.auth import grant_claims

    async def slow(m: machines.Machine, *, by: str, active: bool = True) -> None:
        world["bots"][m["name"]] = {**m, "active": active}
        await asyncio.sleep(0.6)

    monkeypatch.setattr(grant_claims, "CHANGE_S", 0.5)
    monkeypatch.setattr(machines, "save", slow)


def _save_raises(world, monkeypatch) -> None:
    async def lost(m: machines.Machine, *, by: str, active: bool = True) -> None:
        world["bots"][m["name"]] = {**m, "active": active}  # it landed; its answer did not
        raise RuntimeError("ClickHouse away after the insert")

    monkeypatch.setattr(machines, "save", lost)


@pytest.mark.parametrize("refused", [False, True])
@pytest.mark.parametrize("existed", [False, True])
def test_a_save_that_raised_says_the_bot_may_be_saved_and_fails_closed(
    world, monkeypatch, caplog, refused: bool, existed: bool
) -> None:
    """A save that raised may have landed: never a failure that reads as a refusal, the
    failure itself its cause, and nothing of it audited. The tokens of a bot it may have
    replaced are cut off all the same, failing closed, which costs that bot one token
    exchange when it did not land. A cutoff refused then is logged, and raised as the
    unfinished save, never as itself: the CLI drops the key file of a bot whose create
    raised anything else."""
    if existed:
        asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    before = len(world["audited"])
    _save_raises(world, monkeypatch)

    async def busy(subject: str, **kw: Any) -> None:
        raise GrantBusyError("another revocation of this subject is running; retry shortly")

    if refused:
        monkeypatch.setattr(revocation, "cut_off", busy)
    with pytest.raises(account_admin.SaveUnfinished, match="may be saved") as unfinished:
        asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True))
    assert "ClickHouse away after the insert" in str(unfinished.value.__cause__)
    left = existed and refused
    assert unfinished.value.tokens_left is left
    assert ("old tokens not yet cut off" in str(unfinished.value)) is left
    assert world["bots"]["triage"]["ns_roles"] == [("triage", "viewer")]
    assert world["audited"][before:] == []
    cut = existed and not refused
    assert world["revoked"] == ([("sa:triage", "bot replaced")] if cut else [])
    assert ("bot triage: its old tokens are not cut off" in caplog.text) is left


@pytest.mark.parametrize("late", [_save_outlives_its_claim, _release_outlives_the_bound])
@pytest.mark.parametrize("existed", [False, True])
def test_a_create_whose_bound_ran_out_once_its_save_answered_is_done(
    world, monkeypatch, late: Any, existed: bool
) -> None:
    """The change's bound running out as the save answers late, or as the bot's claim is
    released after it, leaves the bot saved and nothing undone: the old tokens are cut off,
    the create audited and the cutoff waited out, so it answers as done. Answered as
    unfinished, the route would hand back no key and the CLI ask for another one."""
    waited: list[Any] = []

    async def wait(cutoff: Any) -> None:
        waited.append(cutoff)

    if existed:
        asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    before = len(world["audited"])
    late(world, monkeypatch)
    monkeypatch.setattr(revocation, "wait_out", wait)
    asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True))
    assert world["bots"]["triage"]["ns_roles"] == [("triage", "viewer")]
    assert [e for e, _ in world["audited"][before:]] == ["auth.machine_created"]
    assert world["revoked"] == ([("sa:triage", "bot replaced")] if existed else [])
    assert waited == ([world["cutoff"]] if existed else [])


def test_a_save_never_runs_past_its_claims(world, monkeypatch) -> None:
    """Run on past its change's bound, so its answer is heard, a save still ends two
    statement bounds before the first of its claims may be taken over: landing after a
    later create of the bot, on another replica that holds them by then, it would undo
    that one. Cut off, it may still commit for its statement's bound, so its claims are
    left to expire, never released for another change to take at once. Its bot may be
    saved, and the old tokens are cut off all the same."""
    from server.auth import grant_claims
    from server.core import shielded
    from tests.unit.claims_fake import MemoryClaims

    answered: list[str] = []
    claims = MemoryClaims()

    async def slow(m: machines.Machine, *, by: str, active: bool = True) -> None:
        world["bots"][m["name"]] = {**m, "active": active}
        await asyncio.sleep(5)
        answered.append(m["name"])

    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    monkeypatch.setattr(grant_claims, "TTL_S", 2 * grant_claims._STATEMENT_S + 0.2)
    monkeypatch.setattr(grant_claims, "take", claims.take)
    monkeypatch.setattr(machines, "save", slow)

    async def create() -> list[str]:
        with pytest.raises(account_admin.SaveUnfinished, match="may be saved"):
            await account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True)
        return await shielded.drain(timeout_s=1)

    assert asyncio.run(create()) == []
    assert answered == []
    assert world["revoked"] == [("sa:triage", "bot replaced")]
    assert claims.held == {'account:["acme", "triage"]', 'bot:"triage"'}  # left to expire


def test_the_shutdown_drain_waits_for_a_replace_cancelled_in_its_save(world, monkeypatch) -> None:
    """At shutdown the server cancels its requests and the drain waits for their shielded
    writes. A replace cancelled while its save's answer is on its way releases its claims
    once the save has answered, and only then cuts off the old tokens: the drain waits for
    the create, not only for its save, as closing the client under the cutoff would leave
    those tokens valid until they expire."""
    from server.core import shielded

    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    _bot_claim_released_slowly(monkeypatch, 0.2)

    async def scenario() -> tuple[list[str], list[Any]]:
        landed, answer = asyncio.Event(), asyncio.Event()

        async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
            world["bots"][m["name"]] = {**m, "active": active}
            landed.set()
            await answer.wait()  # committed; its answer is on its way

        monkeypatch.setattr(machines, "save", save)
        task = asyncio.create_task(
            account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True)
        )
        await landed.wait()
        task.cancel()  # the server's, once its graceful wait is over
        drained = asyncio.create_task(shielded.drain(timeout_s=5))
        await asyncio.sleep(0.01)  # the drain has looked
        answer.set()
        left = await drained
        revoked = list(world["revoked"])
        with contextlib.suppress(asyncio.CancelledError):
            await task
        return left, revoked

    assert asyncio.run(scenario()) == ([], [("sa:triage", "bot replaced")])


def test_a_cutoff_the_loop_closing_cuts_short_is_logged(world, monkeypatch, caplog) -> None:
    """A loop that closes (a CLI run's, or a server's past its drain) cancels the cutoff
    left on it, which leaves the old tokens valid: a line names the bot."""
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))

    async def stopped() -> None:
        cutting = asyncio.Event()

        async def held(subject: str, **kw: Any) -> None:
            cutting.set()
            await asyncio.Event().wait()  # behind another revocation's claim

        monkeypatch.setattr(revocation, "cut_off", held)
        asyncio.get_running_loop().create_task(
            account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True)
        )
        await cutting.wait()  # returning, the loop cancels every task left

    asyncio.run(stopped())
    assert "bot triage: stopped before its cutoff and audit ended" in caplog.text


@pytest.mark.parametrize(
    "cancelled_in", ["save", "lost save", "release", "cutoff", "refused cutoff"]
)
def test_a_replace_cancelled_again_and_again_once_saved_cuts_off_and_audits(
    world, monkeypatch, caplog, cancelled_in: str
) -> None:
    """An anyio scope cancels again at every await, as a request's does when the server
    stops. A move cancelled once its insert landed, while its answer is awaited, as the
    bot's claim is released or while the old tokens are cut off, still cuts them off and
    writes both rows, the request waiting for them while it is cancelled again and again.
    Authz checks only that an active bot holds the name, so the old tokens would live on
    until they expire, in the org the bot left too. A save whose answer is an error then
    may have landed: the old tokens are cut off all the same, and nothing is audited. A
    cutoff refused then, which no caller is left to hear of, is logged."""
    import anyio

    from server.core import shielded

    asyncio.run(
        account_admin.create_bot(
            {**_bot(["triage=writer"]), "org": "beta"}, by="ops", replace=False
        )
    )
    releasing = _bot_claim_released_slowly(monkeypatch) if cancelled_in == "release" else None
    rows: list[tuple[str, str]] = []

    async def admit(org: str) -> None:
        return None

    async def create() -> None:
        orgs = await account_admin.admit_bot_move("triage", "acme", admit)
        await account_admin.create_bot(
            _bot(["triage=viewer"]), by="ops", replace=True, admitted=orgs
        )

    async def scenario() -> list[str]:
        landed, cutting, held = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
            world["bots"][m["name"]] = {**m, "active": active}
            landed.set()
            await held.wait()  # committed; its answer is on its way
            if cancelled_in == "lost save":
                raise RuntimeError("ClickHouse away after the insert")

        async def emit(event_type: str, **kw: Any) -> str:
            await held.wait()
            rows.append((event_type, kw["org"]))
            return ""

        async def cut_off(subject: str, **kw: Any) -> None:
            cutting.set()
            if cancelled_in != "release":
                await held.wait()  # as behind another revocation's claim
            if cancelled_in == "refused cutoff":
                raise GrantBusyError("another revocation of this subject is running")
            world["revoked"].append((subject, kw["reason"]))

        if cancelled_in in ("save", "lost save"):
            monkeypatch.setattr(machines, "save", save)
        monkeypatch.setattr(account_admin.audit, "emit", emit)
        monkeypatch.setattr(revocation, "cut_off", cut_off)
        async with anyio.create_task_group() as tg:
            tg.start_soon(create)
            started = {"save": landed, "lost save": landed, "release": releasing}
            await started.get(cancelled_in, cutting).wait()
            # Let go once the scope has cancelled the request again and again.
            asyncio.get_running_loop().call_later(0.05, held.set)
            tg.cancel_scope.cancel()
        return await shielded.drain(timeout_s=5)

    assert asyncio.run(scenario()) == []
    refused = cancelled_in == "refused cutoff"
    assert world["revoked"] == ([] if refused else [("sa:triage", "bot replaced")])
    assert ("bot triage: its old tokens are not cut off" in caplog.text) is refused
    audited = [("auth.machine_created", "acme"), ("auth.machine_moved", "beta")]
    assert rows == ([] if cancelled_in == "lost save" else audited)


def test_a_failure_under_the_claims_before_the_save_is_raised_as_itself(world, monkeypatch) -> None:
    """A read under the bot's claim that fails before the save (the other trusts, for one
    that takes CI tokens) saved nothing: it is raised as it is, which its caller answers as
    a refusal that hands out no key."""
    from server.core.errors import BackendUnavailableError

    async def unread() -> list[dict[str, Any]]:
        raise BackendUnavailableError("ClickHouse away", operation="machines.listed")

    monkeypatch.setattr(machines, "listed", unread)
    with pytest.raises(BackendUnavailableError, match="ClickHouse away"):
        asyncio.run(account_admin.create_bot(_trust_bot(), by="ops", replace=False))
    assert world["bots"] == {}


def _agent_trust(**changed: Any) -> dict[str, Any]:
    return {
        "name": "fleet",
        "org": "acme",
        "issuer": "https://issuer.example",
        "audience": "loom",
        "jwks_uri": "",
        "claims": {"tenant_id": "t1"},
        "max_token_s": 3600,
        "agent_claim": "sub",
        "active": True,
        "max_agents": 5,
        **changed,
    }


@pytest.fixture
def agent_rows(monkeypatch) -> dict[str, Any]:
    """What `agents.ensure_namespace` reads and writes: no row under the agent's name, the
    `live` agent namespaces the trust has made, and the namespaces it `made`."""
    from server.auth import agents, self_signup
    from server.identity.app.directory import IdentityDirectory

    state: dict[str, Any] = {"live": 0, "made": []}

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any]) -> Any:
            return {"n": state["live"]} if "count()" in sql else None

    async def provision(**kw: Any) -> pg_registry.Written:
        state["made"].append(kw["namespace"])
        return pg_registry.Written()

    async def in_use(self: Any, org: str, namespace: str, **_k: Any) -> bool:
        return False

    monkeypatch.setattr(agents, "get_client", lambda: _CH())
    monkeypatch.setattr(IdentityDirectory, "in_use", in_use)
    monkeypatch.setattr(self_signup, "provision_account", provision)
    return state


@pytest.mark.parametrize("when", ["admit", "claim"])
@pytest.mark.parametrize(
    ("change", "refusal", "says"),
    [
        ({}, None, ""),
        ({"org": "beta"}, GrantBusyError, "moved to another org"),
        ({"active": False}, ValueError, "no active bot"),
        ({"agent_claim": ""}, ValueError, "no active bot"),
        ({"max_agents": 1}, ValueError, "has made its agents"),
    ],
)
def test_a_trust_changed_after_it_was_read_provisions_no_agent(
    world,
    agent_rows,
    monkeypatch,
    when: str,
    change: dict[str, Any],
    refusal: type[Exception] | None,
    says: str,
) -> None:
    """`agents.ensure_namespace` reads the trust again under its claim before it writes,
    so a replace or a disable saved at any point after `provision_agent` read the trust (at
    the admit of its org, or as the namespace's own claim is taken) is the one that counts:
    a move is retried (its new org is admitted then), a disable or a dropped agent claim
    refuses, and a lowered `max_agents` is the limit counted. No namespace is made from the
    row read first."""
    from contextlib import asynccontextmanager

    from server.auth import agents

    world["bots"]["fleet"] = _agent_trust()
    agent_rows["live"] = 1

    def save_the_change() -> None:
        world["bots"]["fleet"] = {**world["bots"]["fleet"], **change}

    async def admit(org: str) -> None:
        if when == "admit":
            save_the_change()

    claim = agents.account_change

    @asynccontextmanager
    async def account_change(org: str, namespace: str) -> Any:
        if when == "claim":
            save_the_change()
        async with claim(org, namespace):
            yield

    monkeypatch.setattr(agents, "account_change", account_change)
    call = account_admin.provision_agent("fleet", "a1", by="ops", admit=admit)
    if refusal is None:
        assert asyncio.run(call) == ("acme", "fleet-a1")
        assert agent_rows["made"] == ["fleet-a1"]
    else:
        with pytest.raises(refusal, match=says):
            asyncio.run(call)
        assert agent_rows["made"] == []


def test_a_malformed_agent_name_is_refused_before_the_trust_is_read(world, monkeypatch) -> None:
    """The name's format is public: a malformed one answers 422 at once, before the trust is
    read or its org admitted, never 503 after waiting on another change to the trust."""
    world["bots"]["fleet"] = _agent_trust()
    admitted: list[str] = []

    async def admit(org: str) -> None:
        admitted.append(org)

    async def get(name: str, **kw: Any) -> Any:
        raise AssertionError("the trust was read")

    monkeypatch.setattr(machines, "get", get)
    with pytest.raises(ValueError, match="lower-case"):
        asyncio.run(account_admin.provision_agent("fleet", "A1", by="ops", admit=admit))
    assert admitted == []


def test_a_token_minted_from_the_old_row_during_a_replace_is_revoked(world, monkeypatch) -> None:
    # A request reads the bot while its replacement is being saved: its token
    # is issued as of that read, and the replace's cutoff, taken after the
    # save, must be later.
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    save, read_during_save = machines.save, []

    async def slow_save(m: machines.Machine, *, by: str, active: bool = True) -> None:
        read_during_save.append(int(time.time()))  # `since` of a request now
        await save(m, by=by, active=active)

    monkeypatch.setattr(machines, "save", slow_save)
    monkeypatch.setattr(revocation, "wait_out", _real_wait)  # the real wait
    monkeypatch.setattr(revocation, "CLOCK_SKEW_S", 0)  # and a short one
    asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True))
    assert read_during_save[0] < world["cutoff"].timestamp()


def _cutoff_read_at(monkeypatch) -> float:
    """Pins the clock `from_now_on` reads at 1000.999 and returns that instant: just before
    a second, the cutoff is nearest the read plus the skew."""
    read_at = datetime.fromtimestamp(1_000.999, UTC)

    class Pinned(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            return read_at

    monkeypatch.setattr(revocation, "datetime", Pinned)
    return read_at.timestamp()


def test_a_cutoff_covers_a_replica_whose_clock_runs_ahead(world, monkeypatch) -> None:
    now = _cutoff_read_at(monkeypatch)
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    asyncio.run(account_admin.disable_bot("triage", by="ops"))
    ahead = now + revocation.CLOCK_SKEW_S  # `since` on that replica
    # Past it, and taken from the pinned read rather than another clock.
    assert ahead < world["cutoff"].timestamp() <= ahead + 1


def test_the_wait_covers_a_replica_whose_clock_runs_behind(monkeypatch) -> None:
    slept: list[float] = []

    async def sleep(s: float) -> None:
        slept.append(s)

    monkeypatch.setattr(revocation, "asyncio", SimpleNamespace(sleep=sleep))
    cutoff = datetime.fromtimestamp(time.time() + 6, UTC)
    asyncio.run(_real_wait(cutoff))
    # Past the cutoff on a clock that many seconds behind this one too.
    assert slept[0] > 5 + revocation.CLOCK_SKEW_S


@pytest.mark.parametrize("refused", [False, True])
def test_a_disable_audits_whatever_its_cutoff_did_then_waits_it_out(
    world, monkeypatch, refused: bool
) -> None:
    """A disable is done once its row is saved inactive, so its audit row goes in whether
    the cutoff passed or not, and before the wait for every replica's clock, which a stop
    may cut."""
    order: list[Any] = []

    async def wait(cutoff: Any) -> None:
        order.append(cutoff)

    async def emit(event_type: str, **kw: Any) -> str:
        order.append(event_type)
        return ""

    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    monkeypatch.setattr(revocation, "wait_out", wait)
    monkeypatch.setattr(account_admin.audit, "emit", emit)
    world["revoke_fails"] = refused
    if refused:
        with pytest.raises(RuntimeError, match="ClickHouse away"):
            asyncio.run(account_admin.disable_bot("triage", by="ops"))
    else:
        asyncio.run(account_admin.disable_bot("triage", by="ops"))
    waited = [] if refused else [world["cutoff"]]
    assert order == ["auth.machine_disabled", *waited]


def test_a_disable_whose_bound_ran_out_once_its_save_answered_is_done(world, monkeypatch) -> None:
    """The bound running out as a disable's save answers late leaves the bot disabled: the
    cutoff is taken and waited out, one row written, and it answers as done. Answered as a
    failure, a retry would write a second row."""
    waited: list[Any] = []

    async def wait(cutoff: Any) -> None:
        waited.append(cutoff)

    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    before = len(world["audited"])
    _save_outlives_its_claim(world, monkeypatch)
    monkeypatch.setattr(revocation, "wait_out", wait)
    assert asyncio.run(account_admin.disable_bot("triage", by="ops")) is True
    assert world["bots"]["triage"]["active"] is False
    assert [e for e, _ in world["audited"][before:]] == ["auth.machine_disabled"]
    assert world["revoked"] == [("sa:triage", "bot disabled")]
    assert waited == [world["cutoff"]]


def test_the_shutdown_drain_waits_for_a_disable_cancelled_in_its_save(world, monkeypatch) -> None:
    """A disable cancelled while its save's answer is on its way releases its claim once the
    save has answered, and only then writes its row: the drain at shutdown waits for the
    disable, not only for its save."""
    from server.core import shielded

    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    _bot_claim_released_slowly(monkeypatch, 0.2)

    async def scenario() -> tuple[list[str], list[str]]:
        landed, answer = asyncio.Event(), asyncio.Event()
        rows: list[str] = []

        async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
            world["bots"][m["name"]] = {**m, "active": active}
            landed.set()
            await answer.wait()  # committed; its answer is on its way

        async def emit(event_type: str, **kw: Any) -> str:
            rows.append(event_type)
            return ""

        monkeypatch.setattr(machines, "save", save)
        monkeypatch.setattr(account_admin.audit, "emit", emit)
        task = asyncio.create_task(account_admin.disable_bot("triage", by="ops"))
        await landed.wait()
        task.cancel()  # the server's, once its graceful wait is over
        drained = asyncio.create_task(shielded.drain(timeout_s=5))
        await asyncio.sleep(0.01)  # the drain has looked
        answer.set()
        left = await drained
        written = list(rows)
        with contextlib.suppress(asyncio.CancelledError):
            await task
        return left, written

    assert asyncio.run(scenario()) == ([], ["auth.machine_disabled"])


def test_a_disable_cancelled_while_its_save_answers_is_audited(world, monkeypatch) -> None:
    """A disable cancelled while its save's answer is on its way runs the save to its end,
    so a save that landed gets its row: authz already refuses the disabled bot."""
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))

    async def scenario() -> list[str]:
        landed, answer = asyncio.Event(), asyncio.Event()
        rows: list[str] = []

        async def save(m: machines.Machine, *, by: str, active: bool = True) -> None:
            world["bots"][m["name"]] = {**m, "active": active}
            landed.set()
            await answer.wait()  # committed; its answer is on its way

        async def emit(event_type: str, **kw: Any) -> str:
            rows.append(event_type)
            return ""

        monkeypatch.setattr(machines, "save", save)
        monkeypatch.setattr(account_admin.audit, "emit", emit)
        task = asyncio.create_task(account_admin.disable_bot("triage", by="ops"))
        await landed.wait()
        task.cancel()
        answer.set()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        return rows

    assert asyncio.run(scenario()) == ["auth.machine_disabled"]
    assert world["bots"]["triage"]["active"] is False


def test_adopting_ends_tokens_from_any_replica_but_not_the_next_sign_in(world, monkeypatch) -> None:
    now = _cutoff_read_at(monkeypatch)

    async def link(email: str, accounts: list[tuple[str, str]], by: str) -> list[tuple[str, str]]:
        return accounts

    monkeypatch.setattr(account_admin.sso_links, "link_live", link)
    monkeypatch.setattr(account_admin.settings, "oauth_login_provider", "oidc")
    waited: list[Any] = []

    async def wait(cutoff: Any) -> None:
        waited.append(cutoff)

    monkeypatch.setattr(revocation, "wait_out", wait)
    plan = [{"email": "lee@acme.io", "org": "acme", "namespace": "lee", "owner": "lee", "skip": ""}]
    asyncio.run(account_admin.adopt(plan, by="ops", keep_tokens=False))
    # Past every token issued so far, a replica's clock ahead included, as a
    # bot's cutoff is; and waited out, so a sign-in once adopt returns is past it.
    ahead = now + revocation.CLOCK_SKEW_S
    assert ahead < world["cutoff"].timestamp() <= ahead + 1
    assert waited == [world["cutoff"]]


def test_a_disable_that_stopped_part_way_is_finished_by_another(world) -> None:
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    world["revoke_fails"] = True
    with pytest.raises(RuntimeError):
        asyncio.run(account_admin.disable_bot("triage", by="ops"))
    assert world["revoked"] == []  # saved inactive, its tokens alive
    world["revoke_fails"] = False
    assert asyncio.run(account_admin.disable_bot("triage", by="ops"))
    assert world["revoked"] == [("sa:triage", "bot disabled")]


def test_adopting_waits_for_sso_to_be_on(world, monkeypatch) -> None:
    # Before, the password still signs in and mints a token past the cutoff.
    monkeypatch.setattr(account_admin.settings, "oauth_login_provider", "password")
    plan = [{"email": "lee@acme.io", "org": "acme", "namespace": "lee", "owner": "lee", "skip": ""}]
    with pytest.raises(ValueError, match="SSO on first"):
        asyncio.run(account_admin.adopt(plan, by="ops", keep_tokens=False))
    assert "cutoff" not in world


def test_an_unlink_in_one_org_leaves_the_others(world, monkeypatch) -> None:
    unlinked: list[tuple[str, str]] = []

    async def linked(email: str) -> list[tuple[str, str]]:
        return [("acme", "lee"), ("beta", "lee")]

    async def unlink(email: str, accounts: list[tuple[str, str]], by: str) -> None:
        unlinked.extend(accounts)

    monkeypatch.setattr(account_admin.sso_links, "linked", linked)
    monkeypatch.setattr(account_admin.sso_links, "unlink", unlink)
    assert asyncio.run(account_admin.unlink("lee@acme.io", "beta", by="ops")) == [("beta", "lee")]
    assert unlinked == [("beta", "lee")]


def test_two_creates_at_once_make_one_bot(world, monkeypatch) -> None:
    free = machines.get

    async def slow_get(name: str, **kw: Any) -> Any:
        found = await free(name, **kw)
        await asyncio.sleep(0.01)  # the other create runs here, unless it waits its turn
        return found

    monkeypatch.setattr(machines, "get", slow_get)

    async def both() -> list[Any]:
        make = [
            account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False)
            for _ in range(2)
        ]
        return await asyncio.gather(*make, return_exceptions=True)

    outcomes = asyncio.run(both())
    assert sorted(type(o).__name__ for o in outcomes) == ["NoneType", "ValueError"]


def test_an_agent_trusts_shared_namespaces_must_fit_every_agents_token() -> None:
    trust = {"issuer": "https://ci.example", "audience": "loom", "claims": ["tenant_id=t1"]}
    roles = [f"t{i:02}" + "x" * 125 + "=viewer" for i in range(15)]
    with pytest.raises(ValueError, match=r"4218 bytes .* over 4096"):
        account_admin.bot_from(
            name="fleet", org="acme", namespace_roles=roles, agent_claim="sub", **trust
        )
    fleet = account_admin.bot_from(
        name="fleet", org="acme", namespace_roles=roles[:12], agent_claim="sub", **trust
    )
    assert len(fleet["ns_roles"]) == 12


def test_an_agent_trust_needs_a_workload_trust_and_may_share_nothing() -> None:
    trust = {"issuer": "https://ci.example", "audience": "loom", "claims": ["tenant_id=t1"]}
    fleet = account_admin.bot_from(
        name="fleet", org="acme", namespace_roles=[], agent_claim="sub", **trust
    )
    assert fleet["agent_claim"] == "sub" and fleet["ns_roles"] == []
    for wrong in (
        {"public_key_pem": _KEY, "agent_claim": "sub"},  # a key is one bot
        {"public_key_pem": _KEY},  # a plain bot still names a namespace
        {"jwks_uri": "http://keys.example/jwks.json", "agent_claim": "sub", **trust},
    ):
        with pytest.raises(ValueError):
            account_admin.bot_from(name="fleet", org="acme", namespace_roles=[], **wrong)


def test_a_replace_running_meanwhile_cannot_undo_a_disable(world, monkeypatch) -> None:
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    free_get, free_save = machines.get, machines.save
    steps: list[str] = []

    async def slow_get(name: str, **kw: Any) -> Any:
        steps.append("read")
        found = await free_get(name, **kw)
        await asyncio.sleep(0.01)  # the other change runs here, unless it waits its turn
        return found

    async def save(m: Any, **kw: Any) -> None:
        steps.append("write")
        await free_save(m, **kw)

    monkeypatch.setattr(machines, "get", slow_get)
    monkeypatch.setattr(machines, "save", save)

    async def both() -> None:
        replace = account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=True)
        await asyncio.gather(replace, account_admin.disable_bot("triage", by="ops"))

    asyncio.run(both())
    assert steps == ["read", "write", "read", "write"]  # one after the other, never interleaved


def test_agent_trusts_whose_namespaces_could_meet_are_refused(world, monkeypatch) -> None:
    trust = {"issuer": "https://ci.example", "audience": "loom", "claims": ["tenant_id=t1"]}

    def fleet(name: str) -> machines.Machine:
        return account_admin.bot_from(
            name=name, org="acme", namespace_roles=[], agent_claim="agent_id", **trust
        )

    async def listed() -> list[dict[str, Any]]:
        return [
            {
                "name": "fleet",
                "agent_claim": "agent_id",
                "active": 1,
                "issuer": "https://other.example",
                "audience": "loom",
                "claims": {"tenant_id": "x"},
            }
        ]

    monkeypatch.setattr(machines, "listed", listed)
    for name in ("fleet-a", "fle"):  # fleet-a + "b" == fleet + "a-b"; "fle" is safe
        make = account_admin.create_bot(fleet(name), by="ops", replace=False)
        if name == "fle":
            asyncio.run(make)
        else:
            with pytest.raises(ValueError, match="trust 'fleet'"):
                asyncio.run(make)
    with pytest.raises(ValueError, match="SSO"):
        fleet("u")  # its agents' namespaces would be u-<agent>


@pytest.mark.parametrize(
    "claims",
    [["aud=loom"], ["iss=https://ci.example", "aud=loom"], ["iat=1*"], ["sub=tenants/*"]],
)
def test_a_trust_that_tells_no_workload_apart_is_refused(claims: list[str]) -> None:
    # It would take every token the issuer signs for Loom: every tenant, every job.
    with pytest.raises(ValueError, match="exact value"):
        account_admin.bot_from(
            name="fleet",
            org="acme",
            namespace_roles=["a=writer"],
            issuer="https://ci.example",
            audience="loom",
            claims=claims,
        )


@pytest.mark.parametrize("claims", [["sub=repo:acme/app:ref:refs/heads/main"], ["tenant_id=t1"]])
def test_one_exact_claim_that_names_a_workload_will_do(claims: list[str]) -> None:
    account_admin.bot_from(
        name="deploy",
        org="acme",
        namespace_roles=["a=writer"],
        issuer="https://ci.example",
        audience="loom",
        claims=claims,
    )


def test_an_agent_trust_no_token_could_tell_from_another_is_refused(world, monkeypatch) -> None:
    trust = {"issuer": "https://ci.example", "audience": "loom"}
    rows = [
        {
            "name": "tenant-a",
            "active": 1,
            "agent_claim": "agent_id",
            "claims": {"tenant_id": "a"},
            **trust,
        }
    ]

    async def listed() -> list[dict[str, Any]]:
        return rows

    monkeypatch.setattr(machines, "listed", listed)

    def create(name: str, claims: list[str]) -> None:
        bot = account_admin.bot_from(
            name=name,
            org="acme",
            namespace_roles=[],
            agent_claim="agent_id",
            claims=claims,
            **trust,
        )
        asyncio.run(account_admin.create_bot(bot, by="ops", replace=False))

    create("tenant-b", ["tenant_id=b"])  # another tenant: no token meets both
    with pytest.raises(ValueError, match="could also meet 'tenant-a'"):
        create("team-x", ["repository=x"])  # tenant-a's tokens would meet it too


@pytest.mark.parametrize("replace", [False, True])
def test_a_bot_holds_its_namespaces_from_their_check_to_its_save(
    world, monkeypatch, replace: bool
) -> None:
    # As a release holds one: a release cannot finish between the two and
    # leave the bot naming the namespace it dropped from every bot.
    from contextlib import asynccontextmanager

    world["namespaces"] |= {"docs"}
    if replace:
        asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    held: list[str] = []
    seen: list[list[str]] = []

    @asynccontextmanager
    async def account(org: str, ns: str) -> Any:
        held.append(ns)
        yield
        held.remove(ns)

    is_active, save = namespaces.is_active, machines.save

    async def checked(org: str, namespace: str, **kw: Any) -> bool:
        seen.append(sorted(held))
        return await is_active(org, namespace, **kw)

    async def saved(m: machines.Machine, *, by: str, active: bool = True) -> None:
        seen.append(sorted(held))
        await save(m, by=by, active=active)

    monkeypatch.setattr(account_admin, "account_change", account)
    monkeypatch.setattr(namespaces, "is_active", checked)
    monkeypatch.setattr(machines, "save", saved)
    bot = _bot(["triage=writer", "docs=viewer"])
    asyncio.run(account_admin.create_bot(bot, by="ops", replace=replace))
    assert seen == [["docs", "triage"]] * 3 and held == []


def test_an_operator_can_leave_a_bots_account_out_of_adoption(monkeypatch) -> None:
    # A bot's password account at the domain: adopting it would revoke the
    # service-account tokens it runs on, and no person signs in as it.
    async def unlinked(domain: str, org: str) -> list[dict[str, Any]]:
        return [
            {
                "contact_email": e,
                "org": "acme",
                "namespace": ns,
                "owner_email": ns,
                "created_at": "",
            }
            for e, ns in (("lee@acme.io", "lee"), ("CI-Bot@acme.io", "ci-bot"))
        ]

    async def on_sso(emails: list[str]) -> set[str]:
        return set()

    monkeypatch.setattr(account_admin.sso_links, "unlinked_in_domain", unlinked)
    monkeypatch.setattr(account_admin.sso_links, "reached_by_sso", on_sso)
    plan = asyncio.run(account_admin.adopt_plan("acme.io", skip=["ci-bot@acme.io"]))
    assert {a["namespace"]: a["skip"] for a in plan} == {
        "lee": "",
        "ci-bot": "left out by the operator",
    }
    with pytest.raises(ValueError, match="ci-bot@acme.co"):  # mistyped: the bot would be in
        asyncio.run(account_admin.adopt_plan("acme.io", skip=["ci-bot@acme.co"]))
    with pytest.raises(ValueError, match="needs an email"):
        asyncio.run(account_admin.adopt_plan("acme.io", skip=[" "]))


def test_the_cli_refuses_an_adoption_whose_skip_matches_nothing(monkeypatch, capsys) -> None:
    import argparse

    from server.cli import sso

    async def plan(domain: str, org: str = "", skip: Any = ()) -> list[dict[str, Any]]:
        raise ValueError("no unlinked account at acme.io has email typo@acme.io")

    async def adopt(*a: Any, **k: Any) -> int:
        raise AssertionError("nothing may be adopted")

    monkeypatch.setattr(account_admin, "adopt_plan", plan)
    monkeypatch.setattr(account_admin, "adopt", adopt)
    monkeypatch.setattr(sso, "run_connected", lambda run, **_declared: asyncio.run(run(None)))
    args = argparse.Namespace(
        domain="acme.io", org="", skip=["typo@acme.io"], keep_tokens=False, dry_run=False
    )
    assert sso._cmd_adopt(args) == 2
    assert "typo@acme.io" in capsys.readouterr().err


def test_making_a_disabled_bot_again_ends_its_old_tokens(world, monkeypatch) -> None:
    # A disable that saved the row and stopped before its cutoff: the old
    # key's tokens must not outlive the bot made again under its name.
    asyncio.run(account_admin.create_bot(_bot(["triage=writer"]), by="ops", replace=False))
    world["bots"]["triage"]["active"] = False  # disabled, its cutoff never written
    world["revoked"].clear()
    asyncio.run(account_admin.create_bot(_bot(["triage=viewer"]), by="ops", replace=False))
    assert world["revoked"] == [("sa:triage", "bot replaced")]


@pytest.mark.parametrize(
    ("versions", "ready"),
    [
        ([], False),
        ([76], False),
        ([77, 76], False),
        ([None], False),
        ([77], True),
        ([77, 78], True),
    ],
)
async def test_the_maximum_waits_for_every_replica_at_migration_77(
    versions: list[int | None], ready: bool
) -> None:
    from tests.unit.test_platform_admin_rollout import Fleet

    fleet = Fleet([{"deployment": 0, "schema_version": v} for v in versions])
    assert await _real_ready(fleet) is ready


def test_the_maximum_floor_matches_the_physical_migration() -> None:
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[2] / "schemas/migrations/077_machine_access_token_ttl.sql"
    )
    assert path.is_file()
    assert int(path.name.split("_", 1)[0]) == machines.ACCESS_TOKEN_MIGRATION


@pytest.mark.parametrize(
    ("linked", "advice"),
    [
        # A linked old address's grants admit the person: carry them to the subject.
        ([("acme", "lee")], "grant them to lee and revoke them first"),
        # An unlinked password account's address was never verified: they admit no one.
        ([], "they admit no one"),
    ],
)
def test_a_link_refuses_an_old_address_with_live_grants(
    monkeypatch: pytest.MonkeyPatch, linked: list[tuple[str, str]], advice: str
) -> None:
    import server.core.ch as ch_mod

    row = {"active": True, "password_hash": "h", "contact_email": "lee@home.io"}
    row |= {"owner_email": "lee", "org": "acme", "namespace": "lee"}
    grant = {"namespace": "team", "role": "writer", "status": "active", "revoked_at": None}

    class _CH:
        async def query_one(self, *_a: Any, **_k: Any) -> None:
            return None  # no other account names the new address

        async def query_all(self, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
            return [grant]

    async def _row(org: str, namespace: str) -> dict[str, Any]:
        return row

    async def _linked(email: str) -> list[tuple[str, str]]:
        return linked

    monkeypatch.setattr(account_admin.settings, "oauth_login_provider", "oidc")
    monkeypatch.setattr(namespaces, "fetch_row", _row)
    monkeypatch.setattr(ch_mod, "get_client", lambda: _CH())
    monkeypatch.setattr(account_admin.sso_links, "linked", _linked)
    with pytest.raises(ValueError, match=advice):
        asyncio.run(account_admin.link_plan("lee@corp.io", "acme", "lee"))


@pytest.mark.parametrize("status", ["active", "pending", "revoked", "none"])
def test_a_link_leaves_an_old_address_another_account_holds_verified(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    # The old address is an SSO account's verified email too: its grants and its
    # requests are that account's, and linking this one away from the address
    # leaves them. The link says so whatever rows the address holds, none too.
    import server.core.ch as ch_mod

    row = {"active": True, "password_hash": "h", "contact_email": "lee@home.io"}
    row |= {"owner_email": "lee", "org": "acme", "namespace": "lee"}
    revoked_at = datetime(2026, 1, 1) if status == "revoked" else None
    grant = {"namespace": "team", "role": "writer", "status": "active", "revoked_at": revoked_at}
    if status == "pending":
        grant["status"] = "pending"
    rows = [] if status == "none" else [grant]

    class _CH:
        async def query_one(self, *_a: Any, **_k: Any) -> None:
            return None  # no other account names the new address

        async def query_all(self, sql: str, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
            return [] if "DISTINCT namespace" in sql else rows  # lee has no row of its own

    async def _row(org: str, namespace: str) -> dict[str, Any]:
        return row

    async def _linked(email: str) -> list[tuple[str, str]]:
        return []

    async def _held(org: str, namespace: str, email: str) -> bool:
        return email == "lee@home.io"  # an SSO account holds the old address

    monkeypatch.setattr(account_admin.settings, "oauth_login_provider", "oidc")
    monkeypatch.setattr(namespaces, "fetch_row", _row)
    monkeypatch.setattr(ch_mod, "get_client", lambda: _CH())
    monkeypatch.setattr(account_admin.sso_links, "linked", _linked)
    monkeypatch.setattr(account_admin, "_verified_elsewhere", _held)
    plan = asyncio.run(account_admin.link_plan("lee@corp.io", "acme", "lee"))
    assert plan["was"] == "lee@home.io" and plan["elsewhere"] is True
    # The row capped lee's tokens at rank 0 while the tie held: it is carried to
    # lee, revoked, so a token minted under the tie stays capped.
    assert [g["namespace"] for g in plan["revoked"]] == ([] if status == "none" else ["team"])


_ELSEWHERE = "is another account's verified email: its grants stay theirs"


@pytest.mark.parametrize(
    ("dry_run", "elsewhere", "line"),
    [
        (True, True, f"lee@home.io {_ELSEWHERE}"),
        (True, False, "revoked under lee@home.io, so revoked for lee too: team"),
        # The applied link names the address it read, not the plan's.
        (False, True, f"lee@old.io {_ELSEWHERE}"),
        (False, False, "  revoked for lee too: team"),
    ],
)
def test_the_link_names_whose_grants_it_caps(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    dry_run: bool,
    elsewhere: bool,
    line: str,
) -> None:
    import argparse

    from server.cli import sso

    async def plan(email: str, org: str, namespace: str) -> dict[str, Any]:
        row = {"owner_email": "lee"}
        revoked = [{"namespace": "team"}]
        # The applied link reports what it read under the claims, not this plan.
        seen = elsewhere if dry_run else not elsewhere
        return {"row": row, "was": "lee@home.io", "revoked": revoked, "elsewhere": seen}

    async def link(*a: Any, **k: Any) -> tuple[str, list[str], bool]:
        assert not dry_run, "a dry run links nothing"
        return "lee@old.io", ["team"], elsewhere

    monkeypatch.setattr(account_admin, "link_plan", plan)
    monkeypatch.setattr(account_admin, "link_account", link)
    monkeypatch.setattr(sso, "run_connected", lambda run, **_declared: asyncio.run(run(None)))
    args = argparse.Namespace(email="lee@corp.io", org="acme", namespace="lee", dry_run=dry_run)
    assert sso._cmd_link(args) == 0
    out = capsys.readouterr().out
    assert line in out and (_ELSEWHERE in out) is elsewhere
