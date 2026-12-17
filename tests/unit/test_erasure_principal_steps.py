"""A user erasure's identity steps (server/erasure/app/saga_steps.py): each
holds the claims an online writer of the same rows holds, in the documented
order. The group step moves the groups watermark when it changed something
or a write failed (one whose reply was lost may have landed); the owner
rewrite moves none, since no cached value holds an owner."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

import pytest

from server.core.principals import personal_name
from server.erasure.app import saga_steps

ORG = "acme"


@pytest.fixture
def held(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every claim taken and every watermark move, in order."""
    events: list[str] = []

    def _claim(name: str) -> Any:
        @asynccontextmanager
        async def _held(*args: str) -> Any:
            events.append(f"{name} {' '.join(args[1:]) or args[0]}")
            yield

        return _held

    async def _changed(org: str, *_a: Any, kind: str = "grants") -> None:
        events.append(f"changed {kind}")

    monkeypatch.setattr(saga_steps, "group_change", _claim("group"))
    monkeypatch.setattr(saga_steps, "account_change", _claim("account"))
    monkeypatch.setattr(saga_steps, "collections_change", _claim("tree"))
    monkeypatch.setattr(saga_steps.grant_cache, "changed", _changed)
    return events


def _returns(monkeypatch: pytest.MonkeyPatch, name: str, value: Any) -> None:
    async def _fake(*_a: Any, **_k: Any) -> Any:
        return value

    monkeypatch.setattr(saga_steps.principal_steps, name, _fake)


def test_groups_are_left_one_claim_each_and_moved_once(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "groups_of_user", ["eng", "ops"])
    _returns(monkeypatch, "remove_from_group", 1)
    assert asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob")) == 2
    assert held == ["group eng", "group ops", "changed groups"]


def test_a_removal_whose_reply_is_lost_still_moves_the_watermark(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    """The saga's retry finds the user in no group and would announce nothing."""
    _returns(monkeypatch, "groups_of_user", ["eng", "ops"])
    calls: list[str] = []

    async def _remove(org: str, group_id: str, user_id: str) -> int:
        calls.append(group_id)
        if group_id == "ops":
            raise TimeoutError("reply lost")
        return 1

    monkeypatch.setattr(saga_steps.principal_steps, "remove_from_group", _remove)
    with pytest.raises(TimeoutError):
        asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob"))
    assert calls == ["eng", "ops"] and held == ["group eng", "group ops", "changed groups"]


def test_no_group_listing_the_user_moves_no_watermark(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "groups_of_user", [])
    assert asyncio.run(saga_steps._step_remove_from_groups_by_user(ORG, "bob")) == 0
    assert held == []


def test_the_personal_collection_retires_under_its_directory_claim(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    _returns(monkeypatch, "retire_personal_collection_by_user", 1)
    assert asyncio.run(saga_steps._step_retire_personal_collection_by_user(ORG, "bob")) == 1
    assert held == [f"account {personal_name(ORG, 'user:bob')}"]


@pytest.mark.parametrize(("created", "rewritten"), [(["col-a", "col-b"], 2), ([], 0)])
def test_the_creators_id_goes_under_each_directory_claim_then_the_trees(
    monkeypatch: pytest.MonkeyPatch, held: list[str], created: list[str], rewritten: int
) -> None:
    _returns(monkeypatch, "collections_created_by", created)
    _returns(monkeypatch, "forget_collection_owner_by_user", rewritten)
    assert asyncio.run(saga_steps._step_forget_collection_owner_by_user(ORG, "bob")) == rewritten
    claims = [f"account {ns}" for ns in created] + [f"tree {ORG}"]
    # The tree's claim even with none listed: a create racing the erasure is
    # rewritten under it. No watermark: the cached tree holds no owner.
    assert held == claims


def _records(monkeypatch: pytest.MonkeyPatch, module: Any, name: str, calls: list[str]) -> None:
    async def _fake(*_a: Any, **_k: Any) -> int:
        calls.append(name)
        return 1

    monkeypatch.setattr(module, name, _fake)


def test_under_postgres_each_access_step_changes_only_its_own_store(
    monkeypatch: pytest.MonkeyPatch, held: list[str]
) -> None:
    """The grant, group, registry and tree heads are erased by the `pg_` steps, under the
    claims the ClickHouse-only steps hold; the ClickHouse steps change only the invitations
    and the rows the heads' copies left frozen, which no writer claims, so a restore of
    either store replays only its own half."""
    from server.core import pg
    from server.identity.app import grants, invites

    calls: list[str] = []
    monkeypatch.setattr(pg, "enabled", lambda: True)
    for module, name in (
        (grants, "revoke_subject"),
        (grants, "forget_granter"),
        (invites, "forget_maker"),
        (saga_steps.principal_steps, "delete_grant_rows_of_user"),
        (saga_steps.principal_steps, "remove_from_frozen_groups"),
        (saga_steps.principal_steps, "retire_personal_collection_by_user"),
        (saga_steps.principal_steps, "forget_frozen_owner"),
        (saga_steps.pg_steps, "delete_pg_grants_by_user"),
        (saga_steps.pg_groups, "remove_member"),
        (saga_steps.pg_steps, "mark_pg_step"),
        (saga_steps.pg_steps, "retire_pg_personal_collection_by_user"),
        (saga_steps.pg_steps, "forget_pg_collection_owner_by_user"),
    ):
        _records(monkeypatch, module, name, calls)
    monkeypatch.setattr(saga_steps.pg_steps, "pg_groups_of_user", _listing(["eng"]))
    monkeypatch.setattr(saga_steps.pg_steps, "pg_collections_created_by", _listing(["col-head"]))

    def run(step: Any) -> tuple[list[str], list[str]]:
        calls.clear()
        held.clear()
        asyncio.run(step(ORG, "bob"))
        return list(calls), list(held)

    revoke = ["revoke_subject", "forget_granter", "delete_pg_grants_by_user"]
    assert run(saga_steps._step_revoke_pg_grants_by_user) == (revoke, [])
    frozen = ["forget_maker", "delete_grant_rows_of_user"]
    assert run(saga_steps._step_revoke_grants_by_user) == (frozen, [])
    groups = ["remove_member", "mark_pg_step"]
    assert run(saga_steps._step_remove_from_pg_groups_by_user) == (groups, ["group eng"])
    frozen = ["remove_from_frozen_groups"]
    assert run(saga_steps._step_remove_from_groups_by_user) == (frozen, [])
    personal = [f"account {personal_name(ORG, 'user:bob')}"]
    retire = ["retire_pg_personal_collection_by_user"]
    assert run(saga_steps._step_retire_pg_personal_collection_by_user) == (retire, personal)
    assert run(saga_steps._step_retire_personal_collection_by_user) == ([], [])
    forget = ["forget_pg_collection_owner_by_user"]
    claims = ["account col-head", f"tree {ORG}"]
    assert run(saga_steps._step_forget_pg_collection_owner_by_user) == (forget, claims)
    assert run(saga_steps._step_forget_collection_owner_by_user) == (["forget_frozen_owner"], [])


def _listing(names: list[str]) -> Any:
    async def _fake(*_a: Any, **_k: Any) -> list[str]:
        return names

    return _fake
