"""admin.users and a restricted namespace, on clickhouse-local against the real tables.

The listing leaves out every membership of a restricted namespace the caller may not
read: its grants, its pending requests and its owner row, in the page and in `total`. A
call that names one is answered as a call that names a namespace with no members. A
caller who may read it lists its members, and each call that names it leaves one
`namespace.restricted_access` audit row: a call repeated with one idempotency key runs
the handler again. With the restricted set unread the answer lists no user and
`degraded` says so."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

import server.auth.bearer as bearer_mod
from server.auth import authz, context, fail_closed
from server.auth.directory import ClassificationUnavailable
from server.auth.jwt import AuthInfo
from server.core import org_admins, request_work
from server.identity.api.models_admin_users import AdminUsersInput, AdminUsersOutput
from server.identity.api.ops_admin_users import admin_users as admin_users_op
from server.identity.app import admin_users
from server.identity.app import namespace_classification as nc
from server.observability import degradations
from server.operations.base import Role
from server.settings import settings
from tests.unit.clickhouse_local import CLICKHOUSE, FieldBoundCH, LocalCH, ddl
from tests.unit.nesting_transports import Transports, wire

needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

# ann, boss, dan and vic each own a standard namespace of their name. `vault` is
# restricted and owned by cy; dan (asking for admin), ann and a service account hold
# grants on it, and dee asked to join it. cy, dee and the service account hold no other
# membership.
_ROWS = (
    ddl("namespaces"),
    ddl("namespace_grants"),
    ddl("sso_links"),
    ddl("audit_log"),
    "INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email, classification,"
    " active, created_at, updated_at) VALUES"
    " ('o', 'ann', 'ann', 'ann@example.com', 'standard', 1, now(), now()),"
    " ('o', 'boss', 'boss', 'boss@example.com', 'standard', 1, now(), now()),"
    " ('o', 'dan', 'dan', 'dan@example.com', 'standard', 1, now(), now()),"
    " ('o', 'vic', 'vic', 'vic@example.com', 'standard', 1, now(), now()),"
    " ('o', 'vault', 'cy', 'cy@example.com', 'restricted', 1, now(), now())",
    "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, granted_by,"
    " pending_role, version) VALUES"
    " ('o', 'vault', 'dan', 'writer', 'active', 'cy', 'admin', 1),"
    " ('o', 'vault', 'ann', 'viewer', 'active', 'cy', NULL, 1),"
    " ('o', 'vault', 'sa:vault-bot', 'writer', 'active', 'cy', NULL, 1),"
    " ('o', 'vault', 'dee', 'viewer', 'pending', 'dee', NULL, 1),"
    " ('o', 'ann', 'dan', 'viewer', 'active', 'ann', NULL, 1)",
)
# The direct grants the restricted gate asks for, by (org, namespace, subject).
_GRANTS = {("o", "vault", "ann"): Role.VIEWER}

# (namespace, role, is_owner, pending_role) of each membership, by subject.
_OUTSIDE_VAULT = {
    "ann": [("ann", "admin", True, None)],
    "boss": [("boss", "admin", True, None)],
    "dan": [("ann", "viewer", False, None), ("dan", "admin", True, None)],
    "vic": [("vic", "admin", True, None)],
}
_IN_VAULT = {
    "ann": [("vault", "viewer", False, None)],
    "cy": [("vault", "admin", True, None)],
    "dan": [("vault", "writer", False, "admin")],
    "dee": [("vault", "viewer", False, None)],
    "sa:vault-bot": [("vault", "writer", False, None)],
}
_EVERY_MEMBERSHIP = {
    subject: sorted(_OUTSIDE_VAULT.get(subject, []) + _IN_VAULT.get(subject, []))
    for subject in sorted({*_OUTSIDE_VAULT, *_IN_VAULT})
}


# One access row: (namespace, op, transport, actor, statements the handler had sent).
_Noted = tuple[str, str, str, str, int]


class _Recording(LocalCH):
    """LocalCH that keeps the text and the parameters of each statement it is sent."""

    def __init__(self, *setup: str) -> None:
        super().__init__(*setup)
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **kw: Any) -> Any:
        self.sent.append((sql, dict(params or {})))
        return await super().query_all(sql, params, **kw)


@pytest.fixture(autouse=True)
def _no_org_admins(monkeypatch: pytest.MonkeyPatch) -> None:
    """The org holds no org admin row; the rows here hold no `loom.org_admins`."""
    monkeypatch.setattr(org_admins, "admins", AsyncMock(return_value=set()))


@pytest.fixture
def handler_client(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Recording]:
    """The handler's client over the rows. The classification is read from the same rows
    through a client of its own, so `sent` holds the handler's statements only."""
    client, directory_client = _Recording(*_ROWS), LocalCH(*_ROWS)
    monkeypatch.setattr(admin_users, "get_client", lambda: client)
    monkeypatch.setattr("server.core.ch.get_client", lambda: directory_client)

    async def _grant(org: str, namespace: str, subject: str) -> Role | None:
        return _GRANTS.get((org, namespace, subject))

    monkeypatch.setattr(authz, "grant_role_for", _grant)
    monkeypatch.setattr(settings, "restricted_serve", True)
    nc.reset()
    yield client
    nc.reset()


@pytest.fixture
def noted(monkeypatch: pytest.MonkeyPatch, handler_client: _Recording) -> list[_Noted]:
    """Each restricted-access audit row emitted, with how many statements the handler
    had sent by then."""
    rows: list[_Noted] = []

    async def _emit(event_type: str, **kw: Any) -> str:
        assert event_type == "namespace.restricted_access"
        subject = kw["subject"]
        rows.append(
            (
                kw["namespace"],
                subject["op"],
                subject["transport"],
                kw["actor"],
                len(handler_client.sent),
            )
        )
        return "hash"

    monkeypatch.setattr("server.observability.audit.emit", _emit)
    monkeypatch.setattr(settings, "restricted_audit_inline", True)
    return rows


def _caller(subject: str, *namespaces: str, role: Role = Role.ORG_ADMIN) -> AuthInfo:
    return AuthInfo(
        subject=subject, org="o", namespaces=namespaces, roles=(role,), is_service_account=False
    )


async def _users(caller: AuthInfo | None, **kw: Any) -> AdminUsersOutput:
    """admin.users as `caller`, service accounts included unless the call says."""
    context.set_current_auth(caller)
    try:
        return await admin_users.handle_admin_users(
            AdminUsersInput(org="o", **{"include_service_accounts": True, **kw})
        )
    finally:
        context.set_current_auth(None)


def _memberships(out: AdminUsersOutput) -> dict[str, list[tuple[str, str, bool, str | None]]]:
    return {
        u.subject: [(g.namespace, g.role, g.is_owner, g.pending_role) for g in u.grants]
        for u in out.users
    }


def _apart_from(
    sent: list[tuple[str, dict[str, Any]]], name: str
) -> list[tuple[str, dict[str, Any]]]:
    """The statements sent, each with its parameters but `name`."""
    return [(sql, {k: v for k, v in params.items() if k != name}) for sql, params in sent]


_NO_MEMBERS = AdminUsersOutput(users=[], total=0, platform_admins_configured=[]).model_dump()
# Subjects whose every membership is in `vault`: its owner, the one who asked to join it
# and the service account.
_ONLY_IN_VAULT = {"cy", "dee", "sa:vault-bot"}


@needs_clickhouse
@pytest.mark.parametrize(
    "role", [Role.ORG_ADMIN, Role.PLATFORM_ADMIN], ids=["org-admin", "platform-admin"]
)
@pytest.mark.parametrize(
    "include_service_accounts", [True, False], ids=["every-subject", "people-only"]
)
async def test_a_restricted_namespace_the_caller_may_not_read_is_left_out(
    handler_client: _Recording, role: Role, include_service_accounts: bool
) -> None:
    """A `*` claim does not name `vault`, so the restricted gate refuses it at viewer: no
    grant, pending request or owner row of `vault` is listed, and its owner, the subject
    who asked to join it and its service account, who hold no other membership, are on no
    page and not in `total`. The four subjects listed each hold a contact email, so the
    listing of people only is the same. The restricted set was read: nothing is noted."""
    degradations.begin()
    boss = _caller("boss", "*", role=role)
    out = await _users(boss, include_service_accounts=include_service_accounts)
    assert _memberships(out) == _OUTSIDE_VAULT
    assert (out.total, out.total_pending_elevations) == (4, 0)

    pages, cursor = [], None
    while True:
        page = await _users(
            boss, include_service_accounts=include_service_accounts, limit=2, cursor=cursor
        )
        pages.append([u.subject for u in page.users])
        assert page.total == 4
        cursor = page.next_cursor
        if cursor is None:
            break
    assert pages == [["ann", "boss"], ["dan", "vic"]]
    assert _ONLY_IN_VAULT.isdisjoint(subject for listed in pages for subject in listed)
    assert degradations.current() == []


# 1,100 more restricted namespaces of 64 characters each, nobody's token naming one: with
# `vault`, more names than one parameter carries. Each has an owner and a member who hold
# no other membership.
_MANY_RESTRICTED = (
    "INSERT INTO loom.namespaces (org, namespace, owner_email, classification, active,"
    " created_at, updated_at)"
    " SELECT 'o', concat('r', leftPad(toString(number), 63, '0')),"
    " concat('owner-', toString(number)), 'restricted', 1, now(), now() FROM numbers(1100)",
    "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, granted_by,"
    " pending_role, version)"
    " SELECT 'o', concat('r', leftPad(toString(number), 63, '0')),"
    " concat('member-', toString(number)), 'viewer', 'active', 'cy', NULL, 1 FROM numbers(1100)",
)


@needs_clickhouse
async def test_more_restricted_namespaces_than_one_parameter_carries_are_all_left_out(
    handler_client: _Recording, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """1,101 restricted namespaces the gate refuses a `*` claim, their names longer
    together than one parameter may be, on a client that refuses a longer parameter:
    the listing holds the four subjects of the standard namespaces and `total` counts
    them. No owner or member of a restricted namespace is listed, the first name's and
    the last's included. Fails when a statement binds the list whole, and when one binds
    part of it."""
    client = FieldBoundCH(tmp_path, *_ROWS, *_MANY_RESTRICTED)
    directory_client = LocalCH(*_ROWS, *_MANY_RESTRICTED)
    monkeypatch.setattr(admin_users, "get_client", lambda: client)
    monkeypatch.setattr("server.core.ch.get_client", lambda: directory_client)

    out = await _users(_caller("boss", "*"))
    assert _memberships(out) == _OUTSIDE_VAULT
    assert (out.total, out.total_pending_elevations) == (4, 0)
    # the subjects, their count, their memberships, their last activity, their contacts
    assert client.statements == 5


@needs_clickhouse
async def test_naming_it_answers_as_a_namespace_with_no_members(
    handler_client: _Recording,
) -> None:
    """The answer for `vault` equals the answer for a name the org does not hold, field
    by field, and the handler sends the same statements for both: their parameters
    differ by the name alone. A caller with nothing hidden sends them too, with the
    hidden namespaces as the one parameter that differs."""
    boss, ann = _caller("boss", "*"), _caller("ann", "ann", "vault")
    answers, sent = [], []
    for caller, name in ((boss, "vault"), (boss, "nosuch"), (ann, "nosuch")):
        handler_client.sent.clear()
        answers.append((await _users(caller, namespace=name)).model_dump())
        sent.append(list(handler_client.sent))
    assert answers == [_NO_MEMBERS] * 3
    hidden, missing, nothing_hidden = sent
    assert len(hidden) == 2  # the subject read and the count; no page, so nothing else
    assert _apart_from(hidden, "ns") == _apart_from(missing, "ns")
    assert _apart_from(missing, "ns_hidden") == _apart_from(nothing_hidden, "ns_hidden")
    assert [params["ns"] for _, params in hidden + missing] == ["vault"] * 2 + ["nosuch"] * 2
    assert [params["ns_hidden"] for _, params in missing] == [["vault"]] * 2
    assert [params["ns_hidden"] for _, params in nothing_hidden] == [[]] * 2


@needs_clickhouse
async def test_a_caller_who_may_read_it_lists_its_members_and_leaves_the_access_row(
    handler_client: _Recording, noted: list[_Noted]
) -> None:
    """ann's token names `vault` and she holds a direct grant on it: naming it lists its
    members and writes one access row, under her actor and before the first statement; a
    call that names no namespace, or a standard one, lists what she may read and writes
    none."""
    ann = _caller("ann", "ann", "vault")
    named = await _users(ann, namespace="vault")
    assert _memberships(named) == _IN_VAULT
    assert (named.total, named.total_pending_elevations) == (5, 1)
    access_row = ("vault", "admin.users", "op", "human:ann", 0)
    assert noted == [access_row]

    whole = await _users(ann)
    assert _memberships(whole) == _EVERY_MEMBERSHIP
    assert (whole.total, whole.total_pending_elevations) == (7, 1)
    home = await _users(ann, namespace="ann")
    assert _memberships(home) == {
        "ann": [("ann", "admin", True, None)],
        "dan": [("ann", "viewer", False, None)],
    }
    assert noted == [access_row]


@needs_clickhouse
async def test_a_caller_who_may_not_read_it_leaves_no_access_row_when_it_names_it(
    handler_client: _Recording, noted: list[_Noted]
) -> None:
    await _users(_caller("boss", "*"), namespace="vault")
    assert noted == []


def _sent(served: Transports, transport: str, key: str, **arguments: Any) -> dict[str, Any]:
    """The answer to an `admin.users` call sent over `transport` with an idempotency key,
    as the caller `served.auth` holds, service accounts included."""
    arguments = {"org": "o", "include_service_accounts": True, **arguments}
    if transport == "http":
        answer = served.post(admin_users_op, arguments, key)
        assert answer.status_code == 200, answer.text
        return answer.json()  # type: ignore[no-any-return]
    result = served.call(admin_users_op, arguments, key)
    assert result["isError"] is False, result
    return result["structuredContent"]  # type: ignore[no-any-return]


def _listed(answer: dict[str, Any]) -> dict[str, list[tuple[str, str, bool, str | None]]]:
    """`_memberships` of an answer as a transport serves it; MCP leaves an unset field out."""
    return {
        u["subject"]: [
            (g["namespace"], g["role"], g["is_owner"], g.get("pending_role")) for g in u["grants"]
        ]
        for u in answer["users"]
    }


@needs_clickhouse
@pytest.mark.parametrize("transport", ["http", "mcp"])
def test_a_call_repeated_with_one_idempotency_key_runs_the_handler_again(
    handler_client: _Recording,
    noted: list[_Noted],
    monkeypatch: pytest.MonkeyPatch,
    transport: str,
) -> None:
    """Behind the real router and MCP dispatch, two tokens of ann send one body under one
    key. The token that names `vault` lists every membership; the `*` token, which the
    restricted gate refuses there, is answered by a run of its own, without the
    memberships of `vault`. The naming token then names `vault` twice under one key and
    leaves two access rows. No answer is kept for a later call."""
    served = wire(monkeypatch, [admin_users_op])
    monkeypatch.setattr(
        bearer_mod, "authenticate_token", AsyncMock(side_effect=lambda _token: served.auth)
    )
    names_vault, star = _caller("ann", "ann", "vault"), _caller("ann", "*")

    for caller, memberships in ((names_vault, _EVERY_MEMBERSHIP), (star, _OUTSIDE_VAULT)):
        served.auth = caller
        handler_client.sent.clear()
        assert _listed(_sent(served, transport, "one-key")) == memberships
        assert len(handler_client.sent) == 5  # the handler's statements, sent for this call
    assert noted == []

    served.auth = names_vault
    for _ in range(2):
        handler_client.sent.clear()
        assert _listed(_sent(served, transport, "another-key", namespace="vault")) == _IN_VAULT
    assert noted == [("vault", "admin.users", "op", "human:ann", 0)] * 2
    assert served.stored == {}


def test_an_unread_classification_lists_no_user(monkeypatch: pytest.MonkeyPatch) -> None:
    """With the restricted set unreadable the answer holds no user and no statement is
    sent; the request is the server's, and `degraded` says the set was not read. The
    platform-admin list comes from the settings and is answered as for any call."""

    class _Down:
        def restricted_code_namespaces(self, org: str) -> set[str]:
            raise ClassificationUnavailable(org)

    class _NoStatement:
        async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
            raise AssertionError(f"a statement was sent: {sql}")

    monkeypatch.setattr(context, "directory", lambda: _Down())
    monkeypatch.setattr(admin_users, "get_client", lambda: _NoStatement())
    monkeypatch.setattr(
        type(settings), "platform_admins_set", property(lambda _s: {"root@example.com"})
    )

    async def _answer() -> tuple[AdminUsersOutput, bool, list[str]]:
        request_work.begin()
        degradations.begin()
        out = await _users(_caller("boss", "*", role=Role.PLATFORM_ADMIN))
        return out, fail_closed.answered_unverified(), degradations.current()

    out, the_servers, degraded = asyncio.run(_answer())
    assert out.model_dump() == {**_NO_MEMBERS, "platform_admins_configured": ["root@example.com"]}
    assert the_servers is True
    assert degraded == ["identity: restricted_unread"]


@needs_clickhouse
async def test_with_no_caller_nothing_is_left_out_and_no_access_row_is_written(
    handler_client: _Recording, noted: list[_Noted]
) -> None:
    """With auth off the listing holds `vault` under its five subjects, a call that names
    it lists them, and neither writes an access row."""
    whole = await _users(None)
    assert _memberships(whole) == _EVERY_MEMBERSHIP
    assert (whole.total, whole.total_pending_elevations) == (7, 1)
    named = await _users(None, namespace="vault")
    assert _memberships(named) == _IN_VAULT
    assert named.total == 5
    assert noted == []
