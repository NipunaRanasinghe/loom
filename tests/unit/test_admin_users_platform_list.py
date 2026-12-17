"""admin.users is an ORG_ADMIN op; the deployment's platform-admin list (operators of every
org) is answered only to a platform admin, and each listed account says whether it is an org
admin of the org."""

from __future__ import annotations

from typing import Any

import pytest

from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.operations.base import Role


class _CH:
    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        return []


async def _run(monkeypatch: pytest.MonkeyPatch, role: Role) -> Any:
    from server.identity.api.models_admin_users import AdminUsersInput
    from server.identity.app import admin_users as h
    from server.settings import settings

    monkeypatch.setattr(h, "get_client", lambda: _CH())
    monkeypatch.setattr(type(settings), "platform_admins_set", property(lambda _s: {"root@op"}))
    set_current_auth(
        AuthInfo(subject="a", org="o", namespaces=("*",), roles=(role,), is_service_account=False)
    )
    try:
        return await h.handle_admin_users(AdminUsersInput(org="o"))
    finally:
        set_current_auth(None)


async def test_an_org_admin_does_not_get_the_platform_admin_list(monkeypatch) -> None:
    out = await _run(monkeypatch, Role.ORG_ADMIN)
    assert out.platform_admins_configured == []


async def test_a_platform_admin_does(monkeypatch) -> None:
    out = await _run(monkeypatch, Role.PLATFORM_ADMIN)
    assert out.platform_admins_configured == ["root@op"]


class _OneAccount:
    """ann and bob own a namespace each."""

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[Any]:
        if "uniqExact" in sql:
            return [{"n": 2}]
        if "SELECT DISTINCT subject" in sql:
            return [{"subject": "ann"}, {"subject": "bob"}]
        if "UNION ALL" in sql:
            return [
                {
                    "subject": s,
                    "namespace": s,
                    "role": "admin",
                    "granted_at": None,
                    "pending_role": "",
                    "is_owner": 1,
                }
                for s in ("ann", "bob")
            ]
        return []


async def test_each_account_says_whether_it_is_an_org_admin_of_the_org(monkeypatch) -> None:
    from unittest.mock import AsyncMock

    from server.core import org_admins
    from server.identity.api.models_admin_users import AdminUsersInput
    from server.identity.app import admin_users as h

    admins = AsyncMock(return_value={"bob"})
    monkeypatch.setattr(h, "get_client", lambda: _OneAccount())
    monkeypatch.setattr(org_admins, "admins", admins)
    set_current_auth(
        AuthInfo(
            subject="a",
            org="o",
            namespaces=("*",),
            roles=(Role.ORG_ADMIN,),
            is_service_account=False,
        )
    )
    try:
        out = await h.handle_admin_users(AdminUsersInput(org="o", include_service_accounts=True))
    finally:
        set_current_auth(None)
    assert [(u.subject, u.is_org_admin) for u in out.users] == [("ann", False), ("bob", True)]
    admins.assert_awaited_once_with("o")

    # A Postgres deployment with no router keeps no org admins: none is said either way.
    from server.core import pg
    from server.settings import settings

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(settings, "cell", "")
    set_current_auth(
        AuthInfo(
            subject="a",
            org="o",
            namespaces=("*",),
            roles=(Role.ORG_ADMIN,),
            is_service_account=False,
        )
    )
    try:
        out = await h.handle_admin_users(AdminUsersInput(org="o", include_service_accounts=True))
    finally:
        set_current_auth(None)
    assert [(u.subject, u.is_org_admin) for u in out.users] == [("ann", None), ("bob", None)]
    admins.assert_awaited_once()
