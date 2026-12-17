"""Who may request, export, read the status of and list erasures, pinned.

Every principal below meets every scope of the four erasure handlers. The
answer is reduced to one word: `ok` (the handler went on to the saga or the
read), `403` (AUTH_INSUFFICIENT, raised as a LoomServerError or an
HTTPException; a bare PermissionError out of a handler would be a 500 at the
HTTP transport and reads `perm`), `hidden`
(erasure.status answered found=False), or for erasure.list the scope of rows
it read: `none` (no query), `org` (every scope type), `ns:*` (every namespace
saga) or `ns:[...]` (the sagas of those namespaces).

The transport's own gate (WRITER for request, ADMIN for export, VIEWER for
status and list, all bound to the body's org) runs before these handlers;
this matrix is the handler half only. No grants exist and nothing is
restricted, so only the token decides. CH-free.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import pytest
from fastapi import HTTPException

from server.auth import authz
from server.auth.context import set_current_auth
from server.auth.jwt import AuthInfo
from server.core import request_work
from server.core.errors import LoomServerError
from server.core.naming import not_reserved_sql
from server.core.principals import COLLECTION_PREFIX
from server.erasure.api.erasure import (
    ErasureExportInput,
    ErasureListInput,
    ErasureRequestInput,
    ErasureStatusInput,
)
from server.erasure.app import handlers
from server.erasure.domain.scopes import shown_scope
from server.erasure.store import exports as erasure_exports
from server.erasure.store import ledger as erasure_ledger
from server.operations.base import Role
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH


def _flat(role: Role, *, org: str = "o", namespaces: tuple[str, ...] = ("A",)) -> AuthInfo:
    return AuthInfo(
        subject="alice", org=org, namespaces=namespaces, roles=(role,), is_service_account=False
    )


PRINCIPALS: dict[str, AuthInfo] = {
    "viewer": _flat(Role.VIEWER),
    "writer": _flat(Role.WRITER),
    "admin": _flat(Role.ADMIN),
    "wildcard_viewer": _flat(Role.VIEWER, namespaces=("*",)),
    "org_admin": _flat(Role.ORG_ADMIN),
    "org_admin_other_org": _flat(Role.ORG_ADMIN, org="other"),
    "org_admin_wildcard_org": _flat(Role.ORG_ADMIN, org="*"),
    "platform_admin": _flat(Role.PLATFORM_ADMIN, org="other"),
    # Flat ORG_ADMIN, but its authority is the per-namespace map: admin on A.
    "scoped": AuthInfo(
        subject="sa:bot",
        org="o",
        namespaces=("A",),
        roles=(Role.ORG_ADMIN,),
        is_service_account=True,
        ns_roles=(("A", "admin"),),
    ),
    "empty_subject": AuthInfo(
        subject="", org="o", namespaces=("A",), roles=(Role.VIEWER,), is_service_account=False
    ),
}

SCOPES: dict[str, tuple[str, str]] = {
    "ns_own": ("namespace", "A"),
    "ns_other": ("namespace", "B"),
    "user_id": ("user_id", "u1"),
    "ns_list": ("namespace_list", '["A"]'),
}


class _Reached(Exception):
    """The request passed the handler's authz and reached the saga."""


class _ListCH:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **kw: Any) -> list[Any]:
        self.calls.append((sql, dict(params or {})))
        return []


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> Any:
    async def _no_grant(org: str, ns: str, subject: str) -> None:
        return None

    async def _false(*a: Any, **kw: Any) -> bool:
        return False

    async def _begin(*a: Any, **kw: Any) -> Any:
        raise _Reached

    async def _rows(*a: Any, **kw: Any) -> list[Any]:
        return []

    async def _noop(*a: Any, **kw: Any) -> None:
        return None

    async def _none_hidden(org: str) -> list[str]:
        return []

    async def _mine(org: str, subject: str | None = None) -> list[str]:
        from server.auth.context import current_auth

        auth = current_auth()
        return [n for n in (auth.namespaces if auth else ()) if n != "*"]

    monkeypatch.setattr(authz, "_lookup_grant", _no_grant)
    monkeypatch.setattr(authz, "may_be_restricted", _false)
    monkeypatch.setattr(authz, "is_org_readable_code_namespace", _false)
    monkeypatch.setattr(handlers, "begin_erasure", _begin)
    for name in (
        "export_memory",
        "export_knowledge",
        "export_agent_events",
        "export_audit_namespace",
        "export_audit_by_subject_substring",
    ):
        monkeypatch.setattr(erasure_exports, name, _rows)
    monkeypatch.setattr("server.observability.audit.emit", _noop)
    monkeypatch.setattr("server.auth.context.restricted_namespaces_hidden_from", _none_hidden)
    monkeypatch.setattr("server.auth.context.resolve_my_namespaces", _mine)
    ch = _ListCH()
    monkeypatch.setattr("server.core.ch.get_client", lambda: ch)
    yield ch
    set_current_auth(None)


async def _outcome(call: Any) -> str:
    try:
        await call
    except _Reached:
        return "ok"
    except HTTPException as e:
        detail = e.detail if isinstance(e.detail, dict) else {}
        return "403" if e.status_code == 403 and detail.get("code") == "AUTH_INSUFFICIENT" else "?"
    except LoomServerError as e:
        return "403" if e.status_code == 403 else e.code
    except PermissionError:
        return "perm"
    return "ok"


async def _request(scope: str) -> str:
    scope_type, scope_value = SCOPES[scope]
    return await _outcome(
        handlers.handle_erasure_request(
            ErasureRequestInput(
                org="o", scope_type=scope_type, scope_value=scope_value, requester="r"
            )
        )
    )


async def _export(scope: str) -> str:
    scope_type, scope_value = SCOPES[scope]
    return await _outcome(
        handlers.handle_erasure_export(
            ErasureExportInput(
                org="o", scope_type=scope_type, scope_value=scope_value, requester="r"
            )
        )
    )


async def _status(scope: str, monkeypatch: pytest.MonkeyPatch) -> str:
    scope_type, scope_value = SCOPES[scope]

    async def _row(erasure_id: str) -> dict[str, Any]:
        return {
            "id": erasure_id,
            "org": "o",
            "scope_type": scope_type,
            "scope_value": scope_value,
            "requester": "r",
            "status": "completed",
            "current_step": 99,
            "requested_at": None,
            "completed_at": None,
            "failure_reason": "",
        }

    monkeypatch.setattr(erasure_ledger, "fetch_request_status", _row)
    out = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
    return "ok" if out.found else "hidden"


async def _list(ch: _ListCH) -> str:
    ch.calls.clear()
    await handlers.handle_erasure_list(ErasureListInput(org="o"))
    if not ch.calls:
        return "none"
    sql, params = ch.calls[-1]
    if "nslist" in params:
        return f"ns:{params['nslist']}"
    # The wildcard view adds the namespace term; NOT_ONLY_RESERVED names it inside a NOT.
    return "ns:*" if " AND (scope_type = 'namespace'" in sql else "org"


# A namespace erasure needs admin on the target; user_id and namespace_list
# need the org-wide view (a flat ORG_ADMIN of this org or of every org, or a
# PLATFORM_ADMIN). An empty subject is checked like any other principal.
REQUEST: dict[str, dict[str, str]] = {
    "admin": {"ns_own": "ok", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "empty_subject": {"ns_own": "403", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "org_admin": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok", "ns_list": "ok"},
    "org_admin_other_org": {"ns_own": "403", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "org_admin_wildcard_org": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok", "ns_list": "ok"},
    "platform_admin": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok", "ns_list": "ok"},
    "scoped": {"ns_own": "ok", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "viewer": {"ns_own": "403", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "wildcard_viewer": {"ns_own": "403", "ns_other": "403", "user_id": "403", "ns_list": "403"},
    "writer": {"ns_own": "403", "ns_other": "403", "user_id": "403", "ns_list": "403"},
}
# A namespace export is checked against the namespace; a subject export needs
# the org-wide view. A platform admin, of any org, reaches every standard namespace, and
# an org admin every one of its own org (`authz.org_reach`), never on a token of `*`.
EXPORT: dict[str, dict[str, str]] = {
    "admin": {"ns_own": "ok", "ns_other": "403", "user_id": "403"},
    "empty_subject": {"ns_own": "403", "ns_other": "403", "user_id": "403"},
    "org_admin": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok"},
    "org_admin_other_org": {"ns_own": "403", "ns_other": "403", "user_id": "403"},
    "org_admin_wildcard_org": {"ns_own": "ok", "ns_other": "403", "user_id": "ok"},
    "platform_admin": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok"},
    "scoped": {"ns_own": "ok", "ns_other": "403", "user_id": "403"},
    "viewer": {"ns_own": "403", "ns_other": "403", "user_id": "403"},
    "wildcard_viewer": {"ns_own": "403", "ns_other": "403", "user_id": "403"},
    "writer": {"ns_own": "403", "ns_other": "403", "user_id": "403"},
}
# A namespace saga needs VIEWER on its namespace; a user_id saga names the
# erased user, so it needs the org-wide view from a token of its org; a
# namespace list needs flat membership of the saga's org. A refusal is
# found=False.
STATUS: dict[str, dict[str, str]] = {
    "admin": {"ns_own": "ok", "ns_other": "hidden", "user_id": "hidden", "ns_list": "ok"},
    "empty_subject": {"ns_own": "ok", "ns_other": "hidden", "user_id": "hidden", "ns_list": "ok"},
    "org_admin": {"ns_own": "ok", "ns_other": "ok", "user_id": "ok", "ns_list": "ok"},
    "org_admin_other_org": {
        "ns_own": "hidden",
        "ns_other": "hidden",
        "user_id": "hidden",
        "ns_list": "hidden",
    },
    "org_admin_wildcard_org": {
        "ns_own": "ok",
        "ns_other": "hidden",
        "user_id": "ok",
        "ns_list": "ok",
    },
    "platform_admin": {
        "ns_own": "ok",
        "ns_other": "ok",
        "user_id": "hidden",
        "ns_list": "hidden",
    },
    "scoped": {"ns_own": "ok", "ns_other": "hidden", "user_id": "hidden", "ns_list": "hidden"},
    "viewer": {"ns_own": "ok", "ns_other": "hidden", "user_id": "hidden", "ns_list": "ok"},
    "wildcard_viewer": {"ns_own": "ok", "ns_other": "ok", "user_id": "hidden", "ns_list": "ok"},
    "writer": {"ns_own": "ok", "ns_other": "hidden", "user_id": "hidden", "ns_list": "ok"},
}
# The org-wide view is a flat ORG_ADMIN of this org or a PLATFORM_ADMIN; a
# wildcard flat token sees every namespace saga; everyone else, their own.
LIST: dict[str, str] = {
    "admin": "ns:['A']",
    "empty_subject": "ns:['A']",
    "org_admin": "org",
    "org_admin_other_org": "ns:['A']",
    "org_admin_wildcard_org": "org",
    "platform_admin": "org",
    "scoped": "ns:['A']",
    "viewer": "ns:['A']",
    "wildcard_viewer": "ns:*",
    "writer": "ns:['A']",
}


@pytest.mark.parametrize("who", sorted(PRINCIPALS))
async def test_erasure_request_matrix(world: Any, who: str) -> None:
    set_current_auth(PRINCIPALS[who])
    assert {s: await _request(s) for s in SCOPES} == REQUEST[who]


@pytest.mark.parametrize("who", sorted(PRINCIPALS))
async def test_erasure_export_matrix(world: Any, who: str) -> None:
    set_current_auth(PRINCIPALS[who])
    scopes = [s for s in SCOPES if s != "ns_list"]
    assert {s: await _export(s) for s in scopes} == EXPORT[who]


@pytest.mark.parametrize("who", sorted(PRINCIPALS))
async def test_erasure_status_matrix(world: Any, who: str, monkeypatch: pytest.MonkeyPatch) -> None:
    set_current_auth(PRINCIPALS[who])
    assert {s: await _status(s, monkeypatch) for s in SCOPES} == STATUS[who]


@pytest.mark.parametrize("who", sorted(PRINCIPALS))
async def test_erasure_list_matrix(world: Any, who: str) -> None:
    set_current_auth(PRINCIPALS[who])
    assert await _list(world) == LIST[who]


@pytest.mark.parametrize(
    ("who", "scope", "answer", "filed"),
    [
        ("viewer", "ns_own", "ok", ("o", "A")),
        ("viewer", "ns_other", "hidden", None),
        ("org_admin", "user_id", "ok", None),
        ("viewer", "ns_list", "ok", None),
    ],
)
async def test_the_status_of_a_namespaces_erasure_notes_that_namespace_for_its_row(
    world: Any,
    monkeypatch: pytest.MonkeyPatch,
    who: str,
    scope: str,
    answer: str,
    filed: tuple[str, str] | None,
) -> None:
    """Fails when reading the status of the erasure of a namespace the caller reads does
    not note that namespace for the call's ledger row, or when a status answered as for
    an unknown id, the erasure of a user or the erasure of a list of namespaces notes
    one."""
    set_current_auth(PRINCIPALS[who])
    request_work.begin()
    assert await _status(scope, monkeypatch) == answer
    assert request_work.row_namespace() == filed


async def test_a_status_read_notes_the_namespace_only_a_namespace_check_admitted_it_on(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the status of a namespace's erasure notes that namespace for the call's
    ledger row although no check admitted the caller on it: an org admin reads the status
    of a collection's erasure as the org's admin, which admits to the org and not to the
    collection. Fails also when, on a server that verifies no token, the status of a
    namespace's or a session's erasure is served without the row check, which notes the
    erasure's namespace, or the status of a collection's erasure skips that check; or
    when the status of a user's erasure or of a namespace list notes a namespace."""
    monkeypatch.setitem(SCOPES, "collection", ("namespace", f"{COLLECTION_PREFIX}handbook"))
    monkeypatch.setitem(SCOPES, "session", ("session", '{"namespace": "A", "session_id": "s1"}'))
    set_current_auth(PRINCIPALS["org_admin"])
    request_work.begin()
    assert await _status("collection", monkeypatch) == "ok"
    assert request_work.row_namespace() is None
    set_current_auth(None)
    noted = {"ns_own": ("o", "A"), "session": ("o", "A"), "user_id": None, "ns_list": None}
    noted["collection"] = ("o", f"{COLLECTION_PREFIX}handbook")
    for scope, filed in noted.items():
        request_work.begin()
        assert await _status(scope, monkeypatch) == "ok", scope
        assert request_work.row_namespace() == filed, scope


async def test_no_auth_context_passes_every_handler(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Auth disabled (no principal): the handlers add no check of their own."""
    set_current_auth(None)
    assert {s: await _request(s) for s in SCOPES} == dict.fromkeys(SCOPES, "ok")
    assert {s: await _export(s) for s in ("ns_own", "user_id")} == {"ns_own": "ok", "user_id": "ok"}
    assert await _status("user_id", monkeypatch) == "ok"
    assert await _list(world) == "org"


MIRROR = "acl-0123456789abcdef01234567"


@pytest.mark.parametrize(
    ("scope_type", "scope_value"),
    [("namespace", MIRROR), ("namespace_list", json.dumps(["A", MIRROR]))],
)
async def test_only_a_platform_admin_names_a_mirror_in_an_erasure(
    world: Any, scope_type: str, scope_value: str
) -> None:
    async def _request_as(auth: AuthInfo | None) -> str:
        set_current_auth(auth)
        return await _outcome(
            handlers.handle_erasure_request(
                ErasureRequestInput(
                    org="o", scope_type=scope_type, scope_value=scope_value, requester="r"
                )
            )
        )

    assert await _request_as(None) == "403"
    assert await _request_as(PRINCIPALS["org_admin"]) == "403"
    assert await _request_as(PRINCIPALS["scoped"]) == "403"
    assert await _request_as(PRINCIPALS["platform_admin"]) == "ok"


@pytest.mark.parametrize("scope_type", ["namespace", "namespace_list"])
@pytest.mark.parametrize("principal", [None, "org_admin", "platform_admin"])
async def test_no_export_names_a_mirror(world: Any, principal: str | None, scope_type: str) -> None:
    # The export reads every scope but a user id as one namespace's name.
    set_current_auth(PRINCIPALS[principal] if principal else None)
    export = handlers.handle_erasure_export(
        ErasureExportInput(org="o", scope_type=scope_type, scope_value=MIRROR, requester="r")
    )
    assert await _outcome(export) == "403"


def test_an_export_never_shows_a_mirror() -> None:
    sql, _ = erasure_exports.Shown(hidden=("x",)).clause()
    assert not_reserved_sql() in sql


@pytest.mark.parametrize("scope", [("namespace", MIRROR), ("namespace_list", f'["{MIRROR}"]')])
async def test_a_saga_naming_only_mirrors_shows_only_to_a_platform_admin(
    world: Any, monkeypatch: pytest.MonkeyPatch, scope: tuple[str, str]
) -> None:
    monkeypatch.setitem(SCOPES, "mirror", scope)
    for who, shown in ((None, "hidden"), ("org_admin", "hidden"), ("platform_admin", "ok")):
        set_current_auth(PRINCIPALS[who] if who else None)
        assert await _status("mirror", monkeypatch) == shown, who
    # The one reader of such a saga gets its scope whole.
    out = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
    assert out.scope_value == scope[1]


async def test_an_org_admin_reads_a_mixed_saga_s_status_without_its_mirror(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    mixed = json.dumps({"namespaces": ["A", MIRROR], "purge": False, "external": True})
    monkeypatch.setitem(SCOPES, "mixed", ("namespace_list", mixed))
    set_current_auth(PRINCIPALS["org_admin"])
    assert await _status("mixed", monkeypatch) == "ok"
    out = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
    assert json.loads(out.scope_value or "")["namespaces"] == ["A"]


def test_a_scope_is_answered_without_its_mirrors() -> None:
    mixed = json.dumps({"namespaces": ["A", MIRROR], "purge": True})
    assert json.loads(shown_scope("namespace_list", mixed)) == {"namespaces": ["A"], "purge": True}
    assert shown_scope("namespace_list", json.dumps(["A", MIRROR])) == '["A"]'
    assert shown_scope("namespace", "A") == "A"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_list_leaves_out_exactly_the_sagas_naming_only_mirrors() -> None:
    def listed(*names: str) -> str:  # as `begin_erasure` stores a list scope
        return json.dumps({"namespaces": list(names), "purge": False, "external": True})

    sagas = [
        ("namespace", MIRROR, False),
        ("namespace", "A", True),
        ("namespace_list", listed(MIRROR), False),
        ("namespace_list", listed("A", MIRROR), True),  # shown, without the mirror
        ("namespace_list", listed("A", "acl-short"), True),
        ("user_id", "u1", True),
    ]
    rows = await LocalCH().query_all(
        "SELECT scope_value FROM (SELECT tupleElement(s, 1) AS scope_type,"
        " tupleElement(s, 2) AS scope_value"
        " FROM (SELECT arrayJoin({sagas:Array(Tuple(String, String))}) AS s))"
        f" WHERE 1 {erasure_ledger.NOT_ONLY_RESERVED}",
        {"sagas": [(t, v) for t, v, _ in sagas]},
    )
    assert sorted(r["scope_value"] for r in rows) == sorted(v for _, v, kept in sagas if kept)


async def test_a_listed_saga_is_answered_without_its_mirrors_but_to_a_platform_admin(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    stored = json.dumps({"namespaces": ["A", MIRROR], "purge": False, "external": True})

    async def _rows(org: str, **kw: Any) -> list[dict[str, Any]]:
        return [
            {
                "id": "e1",
                "scope_type": "namespace_list",
                "scope_value": stored,
                "requester": "r",
                "status": "completed",
                "requested_at": datetime(2026, 1, 2),
                "completed_at": None,
                "failure_reason": "",
            }
        ]

    monkeypatch.setattr(erasure_ledger, "list_requests", _rows)
    for who, names in (("org_admin", ["A"]), ("platform_admin", ["A", MIRROR])):
        set_current_auth(PRINCIPALS[who])
        [row] = (await handlers.handle_erasure_list(ErasureListInput(org="o"))).rows
        assert json.loads(row.scope_value)["namespaces"] == names, who


@pytest.mark.parametrize(
    ("who", "filtered"),
    [(None, True), ("org_admin", True), ("wildcard_viewer", True), ("platform_admin", False)],
)
async def test_the_list_leaves_out_mirror_only_sagas_but_for_a_platform_admin(
    world: Any, who: str | None, filtered: bool
) -> None:
    set_current_auth(PRINCIPALS[who] if who else None)
    await handlers.handle_erasure_list(ErasureListInput(org="o"))
    sql, _ = world.calls[-1]
    assert (erasure_ledger.NOT_ONLY_RESERVED in sql) is filtered


# A platform-admin role on a scoped token: its authority is its namespaces, so it is no
# reader of a mirror's saga.
SCOPED_PLATFORM_ADMIN = AuthInfo(
    subject="sa:root",
    org="o",
    namespaces=("A",),
    roles=(Role.PLATFORM_ADMIN,),
    is_service_account=True,
    ns_roles=(("A", "admin"),),
)


async def test_a_scoped_platform_admin_token_neither_names_nor_reads_a_mirror_s_saga(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    set_current_auth(SCOPED_PLATFORM_ADMIN)
    request = handlers.handle_erasure_request(
        ErasureRequestInput(org="o", scope_type="namespace", scope_value=MIRROR, requester="r")
    )
    assert await _outcome(request) == "403"
    monkeypatch.setitem(SCOPES, "mirror", ("namespace", MIRROR))
    assert await _status("mirror", monkeypatch) == "hidden"
    # Its list is its own namespaces' sagas, and that list holds no mirror.
    assert await _list(world) == "ns:['A']"


def _session(namespace: str) -> str:
    return json.dumps({"namespace": namespace, "session_id": "s1"}, sort_keys=True)


async def test_a_session_erasure_needs_admin_on_its_namespace(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fleet_ready(*a: Any) -> bool:
        return True

    monkeypatch.setattr(handlers.machines, "fleet_at", _fleet_ready)

    async def request(who: str, namespace: str) -> str:
        set_current_auth(PRINCIPALS[who])
        return await _outcome(
            handlers.handle_erasure_request(
                ErasureRequestInput(
                    org="o", scope_type="session", scope_value=_session(namespace), requester="r"
                )
            )
        )

    assert await request("admin", "A") == "ok"
    assert await request("scoped", "A") == "ok"
    assert await request("org_admin", "B") == "ok"
    assert await request("admin", "B") == "403"
    assert await request("writer", "A") == "403"


async def test_a_session_erasure_waits_for_every_replica_to_know_the_scope(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fleet_behind(*a: Any) -> bool:
        return False

    monkeypatch.setattr(handlers.machines, "fleet_at", _fleet_behind)
    set_current_auth(PRINCIPALS["admin"])
    with pytest.raises(LoomServerError) as refused:
        await handlers.handle_erasure_request(
            ErasureRequestInput(
                org="o", scope_type="session", scope_value=_session("A"), requester="r"
            )
        )
    assert refused.value.status_code == 503


def _speaker(namespaces: list[str]) -> str:
    return json.dumps(
        {
            "namespaces": namespaces,
            "identifiers": {"emails": ["ana@acme.com"], "slack_user_ids": [], "speaker_names": []},
            "selection": {ns: {} for ns in namespaces},
            "preview_turns": {ns: {} for ns in namespaces},
        }
    )


async def test_a_speaker_erasure_waits_for_every_replica_to_know_the_scope(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fleet_behind(*a: Any) -> bool:
        return False

    monkeypatch.setattr(handlers.machines, "fleet_at", _fleet_behind)
    set_current_auth(PRINCIPALS["admin"])
    with pytest.raises(LoomServerError) as refused:
        await handlers.handle_erasure_request(
            ErasureRequestInput(
                org="o",
                scope_type="speaker",
                scope_value=_speaker(["A"]),
                requester="r",
                preview_sha256="a" * 64,
            )
        )
    assert refused.value.status_code == 503
    assert refused.value.code == "OVERLOADED"


async def test_a_reference_waits_for_every_replica_to_store_it(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fleet_behind(*a: Any) -> bool:
        return False

    monkeypatch.setattr(handlers.machines, "fleet_at", _fleet_behind)
    set_current_auth(PRINCIPALS["admin"])
    with pytest.raises(LoomServerError) as refused:
        await handlers.handle_erasure_request(
            ErasureRequestInput(
                org="o", scope_type="namespace", scope_value="A", requester="r", reference="T-1"
            )
        )
    assert refused.value.status_code == 503


async def test_a_speaker_erasure_of_several_namespaces_needs_an_org_admin(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def request(who: str, namespaces: list[str]) -> str:
        set_current_auth(PRINCIPALS[who])
        return await _outcome(
            handlers.handle_erasure_request(
                ErasureRequestInput(
                    org="o",
                    scope_type="speaker",
                    scope_value=_speaker(namespaces),
                    requester="r",
                    preview_sha256="a" * 64,
                )
            )
        )

    assert await request("admin", ["A", "B"]) == "403"
    assert await request("writer", ["A"]) == "403"


async def test_status_of_session_saga_requester_or_namespace_admin(
    world: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The requester reads its own session delete while it may read the namespace, and so
    does an admin of the namespace; a flat member of the org and an org admin without a
    restricted namespace's grant are answered as for an unknown id. A status that is read
    notes the session's namespace for the call's ledger row, and a hidden one notes none."""

    async def _restricted(org: str, namespace: str) -> bool:
        return namespace == "R"

    monkeypatch.setattr(authz, "may_be_restricted", _restricted)

    async def status(who: str, namespace: str, requester: str) -> str:
        async def _row(erasure_id: str) -> dict[str, Any]:
            return {
                "id": erasure_id,
                "org": "o",
                "scope_type": "session",
                "scope_value": _session(namespace),
                "requester": requester,
                "status": "completed",
                "current_step": 3,
                "requested_at": None,
                "completed_at": None,
                "failure_reason": "",
            }

        monkeypatch.setattr(erasure_ledger, "fetch_request_status", _row)
        set_current_auth(PRINCIPALS[who])
        out = await handlers.handle_erasure_status(ErasureStatusInput(erasure_id="e1"))
        return "ok" if out.found else "hidden"

    assert await status("viewer", "A", "human:alice") == "ok"  # the requester
    assert await status("admin", "A", "human:bob") == "ok"  # the namespace's admin
    assert await status("writer", "A", "human:bob") == "hidden"  # a member, not the requester
    assert await status("org_admin", "R", "human:bob") == "hidden"  # no grant on R
    assert await status("viewer", "B", "human:alice") == "hidden"  # requester, no longer a reader
    for who, requester, filed in (
        ("viewer", "human:alice", ("o", "A")),
        ("admin", "human:bob", ("o", "A")),
        ("writer", "human:bob", None),
    ):
        request_work.begin()
        assert await status(who, "A", requester) == ("ok" if filed else "hidden")
        assert request_work.row_namespace() == filed


@pytest.mark.parametrize(
    ("who", "namespaces", "answer"),
    [
        # An org admin is decided by its view alone: its org role would pass the admin
        # test on A, so a fall-through would serve R's name and counts.
        ("org_admin", ["A", "R"], "hidden"),
        ("org_admin", ["A", "col-board"], "hidden"),  # a collection it may not read
        ("org_admin", ["A", "B"], "ok"),
        ("org_admin_other_org", ["A"], "hidden"),
        ("platform_admin", ["A", "col-board"], "ok"),  # it reads every collection
        ("platform_admin", ["A", "R"], "hidden"),
        ("admin", ["A"], "ok"),
        ("admin", ["A", "B"], "ok"),  # an admin of one scope namespace, all of them visible
        ("admin", ["A", "R"], "hidden"),
        ("admin", ["A", "col-board"], "hidden"),
        ("admin", ["B"], "hidden"),
        ("scoped", ["A"], "ok"),
        ("viewer", ["A"], "hidden"),
        ("wildcard_viewer", ["A"], "hidden"),
    ],
)
async def test_erasure_status_of_a_speaker_saga(
    world: Any, monkeypatch: pytest.MonkeyPatch, who: str, namespaces: list[str], answer: str
) -> None:
    """`speaker_authz.saga_visible` decides a speaker saga's status: an org-wide admin, or
    an admin of a scope namespace, whose view reaches every scope namespace (R is a
    restricted namespace hidden from each caller here). A refusal is found=False."""
    from tests.unit import speaker_world as sw

    async def _hidden(org: str) -> list[str]:
        return ["R"]

    async def _readable(auth: AuthInfo, org: str) -> list[str]:
        return []

    monkeypatch.setattr("server.auth.context.restricted_namespaces_hidden_from", _hidden)
    monkeypatch.setattr("server.auth.sharing.readable", _readable)
    monkeypatch.setitem(
        SCOPES, "speaker", ("speaker", sw.stored(sw.request(namespaces=namespaces)))
    )
    set_current_auth(PRINCIPALS[who])
    assert await _status("speaker", monkeypatch) == answer
