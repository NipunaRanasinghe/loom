"""`namespace.list_mine` counts open document drafts and open marks only when asked,
and only on the rows where the gate admits the caller at writer, the role that publishes
a draft, whatever role the row's own grant names.

A defect these fail on: counts read on every list (the header picker and the plugins
never ask), a viewer, a pending request or a token whose write scope leaves the namespace
out served the counts, a token-only namespace counted without asking the gate, or a
viewer row the gate admits at writer (through an ancestor collection's grant) left
without them."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pytest

import server.auth.aliases as aliases
import server.auth.authz as authz
import server.auth.context as ctx
import server.identity.app.namespace as registry
from server.auth.jwt import AuthInfo
from server.identity.api.models import NamespaceListMineInput
from server.identity.app import namespace_membership as ns_mod
from server.knowledge.app import drafts
from server.operations.base import Role


def _grant(ns: str, role: str, status: str = "active") -> dict[str, Any]:
    return {
        "namespace": ns,
        "role": role,
        "status": status,
        "pending_role": None,
        "pending_since": None,
        "joined_at": datetime(2026, 12, 1),
        "visibility": "private",
        "kind": "collection",
        "title": "",
        "description": "",
        "is_new": 0,
    }


class _Grants:
    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        return [
            _grant("col-pub", "writer"),
            _grant("col-admin", "admin"),
            _grant("col-view", "viewer"),
            _grant("col-lineage", "viewer"),
            _grant("col-asked", "viewer", status="pending"),
            _grant("col-scoped", "writer"),
        ]

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any] | None:
        return None  # not a client token: nothing inherited


@pytest.fixture
def asked(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    calls: list[list[str]] = []
    auth = AuthInfo(
        subject="kim",
        org="acme",
        namespaces=("col-pub", "col-jwt", "col-jwt-read"),
        roles=(Role.WRITER,),
        is_service_account=False,
    )

    async def _aliases(org: str, subject: str, *, ch: Any = None) -> list[str]:
        return [subject]

    async def _claims(auth: Any, org: str, names: Sequence[str]) -> list[str]:
        return list(names)

    async def _meta(ch: Any, org: str, names: Sequence[str]) -> dict[str, Any]:
        return {}

    async def _deleted(org: str) -> set[str]:
        return set()

    # the gate: writer where a grant or the claim gives it (col-lineage through a writer
    # grant on its parent), but not on the namespace this token's write scope leaves out,
    # nor on the claim it holds as a reader; admin only where its grant names admin; viewer
    # on every namespace here
    async def admits(self: Any, namespace: str, role: Role) -> bool:
        if role == Role.ADMIN:
            return namespace == "col-admin"
        if role == Role.VIEWER:
            return True
        assert role == Role.WRITER
        return namespace in {"col-pub", "col-admin", "col-jwt", "col-lineage"}

    async def counts(org: str, namespaces: Sequence[str]) -> dict[str, tuple[int, int]]:
        calls.append(sorted(namespaces))
        return {ns: (2, 5) for ns in namespaces}

    monkeypatch.setattr(aliases, "subject_aliases", _aliases)
    monkeypatch.setattr(registry, "resolve_subject", lambda s: s or "kim")
    monkeypatch.setattr(ctx, "current_auth", lambda: auth)
    monkeypatch.setattr(authz, "live_claims", _claims)
    monkeypatch.setattr(authz.CachedGate, "admits", admits)
    monkeypatch.setattr(ns_mod, "_namespace_meta", _meta)
    monkeypatch.setattr(ns_mod.namespace_kinds, "deleted", _deleted)
    monkeypatch.setattr(ns_mod, "get_client", lambda: _Grants())
    monkeypatch.setattr(drafts, "review_counts", counts)
    return calls


async def test_counts_only_for_publishers_and_only_when_asked(asked: list[list[str]]) -> None:
    plain = await ns_mod.handle_namespace_list_mine(NamespaceListMineInput(org="acme"))
    assert asked == []
    assert {(r.open_document_drafts, r.open_marks) for r in plain.rows} == {(None, None)}

    out = await ns_mod.handle_namespace_list_mine(
        NamespaceListMineInput(org="acme", include_review_counts=True)
    )
    rows = {r.namespace: r for r in out.rows}
    # A claim-only row names the role the gate admits the token at there.
    assert [(r.namespace, r.token_role) for r in out.rows if r.role == "jwt"] == [
        ("col-jwt", "writer"),
        ("col-jwt-read", "viewer"),
    ]
    assert {r.token_role for r in out.rows if r.role != "jwt"} == {None}
    counted = {ns for ns, r in rows.items() if r.open_document_drafts is not None}
    assert counted == {"col-pub", "col-admin", "col-jwt", "col-lineage"}
    assert (rows["col-pub"].open_document_drafts, rows["col-pub"].open_marks) == (2, 5)
    for ns in ("col-view", "col-asked", "col-scoped", "col-jwt-read"):
        assert (rows[ns].open_document_drafts, rows[ns].open_marks) == (None, None), ns
    assert asked == [["col-admin", "col-jwt", "col-lineage", "col-pub"]]


async def test_an_unread_count_answers_the_list_without_counts(
    asked: list[list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    async def down(org: str, namespaces: Sequence[str]) -> dict[str, tuple[int, int]]:
        raise ConnectionError("ch down")

    monkeypatch.setattr(drafts, "review_counts", down)
    out = await ns_mod.handle_namespace_list_mine(
        NamespaceListMineInput(org="acme", include_review_counts=True)
    )
    assert {(r.open_document_drafts, r.open_marks) for r in out.rows} == {(None, None)}
