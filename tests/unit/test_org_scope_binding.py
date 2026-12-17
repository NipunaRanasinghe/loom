"""An org admin's see-everything filter covers its own org only.

`resolve_org_scope` is the privacy filter of every org-wide rollup. The op
gate already refuses a cross-org call, but the filter must not depend on
it: an org_admin of one org naming another gets that org's member filter,
and only a platform admin spans orgs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest

from server.auth import context
from server.auth.jwt import AuthInfo
from server.core.naming import not_reserved_sql
from server.operations.base import Role


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    async def hidden(org: str) -> list[str]:
        return []

    async def mine(org: str, subject: str | None = None) -> list[str]:
        return ["own-ns"] if org == "a" else []

    monkeypatch.setattr(context, "restricted_namespaces_hidden_from", hidden)
    monkeypatch.setattr(context, "resolve_my_namespaces", mine)
    yield
    context.set_current_auth(None)


def _scope(org_of_token: str, role: Role, org: str, namespaces: tuple[str, ...] = ("*",)) -> Any:
    context.set_current_auth(
        AuthInfo(
            subject="op",
            org=org_of_token,
            namespaces=namespaces,
            roles=(role,),
            is_service_account=False,
        )
    )
    return asyncio.run(context.resolve_org_scope(org))


# Every org-wide view leaves out the mirrors.
_NO_MIRROR = f" AND {not_reserved_sql()}"
# An org admin's view leaves out the collections its grants do not reach.
_UNREAD_COLLECTIONS = (
    " AND (NOT startsWith(namespace, {col_prefix:String})"
    " OR namespace IN {col_readable:Array(String)})" + _NO_MIRROR
)


def test_an_org_admin_sees_its_own_org_but_the_collections_it_cannot_read() -> None:
    out = _scope("a", Role.ORG_ADMIN, "a")
    assert out.where == _UNREAD_COLLECTIONS
    assert out.params == {"col_prefix": "col-", "col_readable": []}


def test_an_org_admin_of_another_org_gets_the_member_filter() -> None:
    out = _scope("a", Role.ORG_ADMIN, "b")
    assert out.accessible is False  # no namespace of org b is theirs


def test_a_platform_admin_spans_orgs_whole() -> None:
    assert _scope("a", Role.PLATFORM_ADMIN, "b").where == _NO_MIRROR


def test_a_wildcard_org_admin_spans_orgs_but_their_unread_collections() -> None:
    assert _scope("*", Role.ORG_ADMIN, "b").where == _UNREAD_COLLECTIONS


def test_an_org_admin_whose_claim_lists_namespaces_reads_its_own_org_whole() -> None:
    """The gate admits an org admin's own token to every standard namespace of its org
    (`authz.org_reach`), whatever its claim names, so the org-wide rollup reads the org
    but the collections it cannot read. Another org's rollup is the member filter."""
    out = _scope("a", Role.ORG_ADMIN, "a", namespaces=("own-ns",))
    assert out.where == _UNREAD_COLLECTIONS
    assert out.params == {"col_prefix": "col-", "col_readable": []}
    assert _scope("a", Role.ORG_ADMIN, "b", namespaces=("own-ns",)).accessible is False


def test_an_org_admin_session_of_a_third_party_client_reads_as_a_member() -> None:
    """A token its principal does not use itself carries no org admin reach, so the gate
    admits it to no other namespace by name and the rollup does not reach one either."""
    import dataclasses

    context.set_current_auth(
        dataclasses.replace(
            AuthInfo(
                subject="op",
                org="a",
                namespaces=("own-ns",),
                roles=(Role.ORG_ADMIN,),
                is_service_account=False,
            ),
            session_id="client-session",
        )
    )
    out = asyncio.run(context.resolve_org_scope("a"))
    assert out.where == " AND namespace IN {ns_list:Array(String)}"
    assert out.params == {"ns_list": ["own-ns"]}


def test_a_platform_admin_whose_session_lists_its_namespaces_reads_the_org_whole() -> None:
    """A platform admin's dashboard session names only the person's own namespaces."""
    out = _scope("a", Role.PLATFORM_ADMIN, "b", namespaces=("own-ns",))
    assert out.accessible and "ns_list" not in out.params  # no member filter
