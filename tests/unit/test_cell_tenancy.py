"""A cell serves only the orgs it holds: the tenancy check (server/auth/tenancy.py) in
the op gate, the routes outside the registry and the request middleware, and a census
of every route (docs/architecture/cells.md, "The tenancy check and placement")."""

from __future__ import annotations

import asyncio
import gc
import inspect
import json
import sys
import time
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

from server.auth import scim, tenancy
from server.auth.jwt import AuthInfo
from server.core import cell, cell_router, errors
from server.operations.base import Role
from server.settings import settings

# The SCIM deactivation read, which conftest stands in for in every test.
_SCIM_DEACTIVATED = scim.deactivated


def _auth(org: str, *roles: Role) -> AuthInfo:
    return AuthInfo(
        subject="alice",
        org=org,
        namespaces=("ns",),
        roles=roles or (Role.WRITER,),
        is_service_account=False,
    )


class _PG:
    """The cell's Postgres as the check sees it: which orgs it holds, and its mode."""

    def __init__(self, held: set[str], mode: str = "enforced") -> None:
        self.held = set(held)
        self.mode = mode
        self.writes: list[str] = []
        self.down = False
        # Another process records this org between our read and our insert.
        self.racer: str | None = None

    async def fetchval(self, sql: str, org: str) -> Any:
        if self.down:
            raise ConnectionError("postgres is down")
        if sql == tenancy._HOLDS:
            return 1 if org in self.held else None
        if sql == tenancy._RECORD:
            if self.mode != "recording":
                return None
            if org == self.racer:
                self.held.add(org)  # the other process's row: ours conflicts
                return None
            self.held.add(org)
            self.writes.append(org)
            return 1
        raise AssertionError(sql)

    async def execute(self, sql: str, org: str) -> str:
        assert sql == cell.TENANCY_ADD
        self.held.add(org)
        self.writes.append(org)
        return "INSERT 0 1"


@pytest.fixture
def cell_pg(monkeypatch: pytest.MonkeyPatch) -> _PG:
    from server.core import pg

    fake = _PG({"held"})
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "cell_router_url", "https://router.test")
    monkeypatch.setattr(settings, "cell_router_token", "lcr_" + "0" * 128)
    monkeypatch.setattr(tenancy, "_held", set())
    tenancy._elsewhere.clear()
    tenancy._not_held.clear()
    monkeypatch.setattr(tenancy, "_placing", {})
    # The directory answers that this first cell is `attaching` (its own tests are in
    # test_cell_router.py).
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value="attaching"))
    monkeypatch.setattr(cell, "_deployment_id", "dep-eu-1")
    monkeypatch.setattr(cell, "mode", lambda: fake.mode)
    monkeypatch.setattr(pg, "fetchval", fake.fetchval)
    monkeypatch.setattr(pg, "execute", fake.execute)
    return fake


def _router(
    monkeypatch: pytest.MonkeyPatch,
    answer: Any,
    status: int = 200,
    headers: dict[str, str] | None = None,
) -> list[dict]:
    """The router's placement API answering `answer`; the calls it got."""
    calls: list[dict] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(
            {
                "url": str(request.url),
                "body": json.loads(request.content),
                "auth": request.headers.get("authorization"),
            }
        )
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(status, json=answer, headers=headers)

    real = httpx.AsyncClient

    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(_handler), **kw)
    )
    return calls


def test_nothing_is_checked_without_loom_cell(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg

    monkeypatch.setattr(settings, "cell", "")
    monkeypatch.setattr(pg, "fetchval", AsyncMock(side_effect=AssertionError("read")))
    asyncio.run(tenancy.ensure_held("anything", _auth("anything")))


@pytest.mark.parametrize("org", [None, "", "-", "*"])
def test_an_org_free_call_is_not_checked(cell_pg: _PG, org: str | None) -> None:
    cell_pg.down = True  # nothing is read
    asyncio.run(tenancy.ensure_held(org, _auth("*")))


def test_a_held_org_passes_and_is_remembered(cell_pg: _PG) -> None:
    asyncio.run(tenancy.ensure_held("held", _auth("held")))
    cell_pg.down = True  # a held org is never wrong to serve: no read again
    asyncio.run(tenancy.ensure_held("held", _auth("held")))
    assert cell_pg.writes == []


def test_a_recording_cell_records_no_new_org_longer_than_the_limit(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """422, nothing written, the router never asked; one exactly at the limit is
    recorded."""
    from server.core.errors import ValidationError

    cell_pg.mode = "recording"
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    long = "é" * (cell.ORG_MAX_BYTES // 2 + 1)  # 2 bytes a character: just past the limit
    with pytest.raises(ValidationError, match=f"longer than the {cell.ORG_MAX_BYTES} bytes"):
        asyncio.run(tenancy.ensure_held(long, _auth(long)))
    assert cell_pg.writes == [] and calls == []
    exact = "a" * cell.ORG_MAX_BYTES
    asyncio.run(tenancy.ensure_held(exact, _auth(exact)))
    assert cell_pg.writes == [exact]


def test_an_enforced_cell_turns_the_routers_length_refusal_into_a_422(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.errors import ValidationError

    long = "a" * (cell.ORG_MAX_BYTES + 1)
    refusal = {"error": cell.org_name_refusal(long), "code": "ORG_TOO_LONG"}
    calls = _router(monkeypatch, refusal, status=400)
    with pytest.raises(ValidationError, match=f"longer than the {cell.ORG_MAX_BYTES} bytes"):
        asyncio.run(tenancy.ensure_held(long, _auth(long)))
    assert len(calls) == 1 and cell_pg.writes == []


def test_a_long_org_placed_in_another_cell_before_the_limit_answers_wrong_cell(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    long = "a" * (cell.ORG_MAX_BYTES + 1)
    _router(monkeypatch, {"cell": "us-1", "deployment_id": "dep-us-1"})
    with pytest.raises(errors.WrongCellError) as refused:
        asyncio.run(tenancy.ensure_held(long, _auth(long)))
    assert "us-1" in refused.value.message and cell_pg.writes == []


def test_a_configured_org_past_the_limit_answers_422_not_a_503_retry(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing could ever place it, so a principal-less call (JIT, self-signup) is told
    so rather than asked to retry."""
    from server.core.errors import ValidationError

    long = "a" * (cell.ORG_MAX_BYTES + 1)
    monkeypatch.setattr(settings, "oidc_jit_org", long)
    with pytest.raises(ValidationError, match=f"longer than the {cell.ORG_MAX_BYTES} bytes"):
        asyncio.run(tenancy.ensure_held(long, None))
    assert cell_pg.writes == []


def test_an_org_longer_than_the_limit_held_before_it_keeps_serving(cell_pg: _PG) -> None:
    long = "x" * (cell.ORG_MAX_BYTES + 1)
    cell_pg.held.add(long)
    asyncio.run(tenancy.ensure_held(long, _auth(long)))
    assert cell_pg.writes == []


def test_recording_records_a_new_org(cell_pg: _PG) -> None:
    cell_pg.mode = "recording"
    asyncio.run(tenancy.ensure_held("new", _auth("*", Role.PLATFORM_ADMIN)))
    assert cell_pg.writes == ["new"]


def test_enforced_places_a_scoped_principals_org_here(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == ["new"]
    (call,) = calls
    assert call["url"] == "https://router.test/cells/v1/placements"
    assert call["auth"] == "Bearer lcr_" + "0" * 128
    assert call["body"]["org"] == "new" and call["body"]["cell"] == "eu-1"
    assert call["body"]["fingerprint"]["v"] == cell.FINGERPRINT_VERSION


def test_a_stale_recording_cache_goes_on_to_placement_once_postgres_is_enforced(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The mode cache still reads `recording` after attach committed `enforced`: the
    recording insert writes nothing, and the request is placed as in `enforced`; a
    principal not scoped to the org is refused with no router call."""
    monkeypatch.setattr(cell, "mode", lambda: "recording")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == ["new"] and len(calls) == 1
    with pytest.raises(errors.WrongCellError):
        asyncio.run(tenancy.ensure_held("other", _auth("*", Role.PLATFORM_ADMIN)))
    assert len(calls) == 1 and "other" not in cell_pg.writes


def test_an_org_placed_elsewhere_answers_wrong_cell_and_writes_nothing(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    _router(monkeypatch, {"cell": "us-1", "deployment_id": "dep-us-1"})
    with pytest.raises(errors.WrongCellError) as raised:
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert raised.value.status_code == 409 and raised.value.code == "WRONG_CELL"
    assert cell_pg.writes == []


@pytest.mark.parametrize("principal", ["*", "other"])
def test_a_principal_not_scoped_to_the_org_never_places_it(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, principal: str
) -> None:
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    with pytest.raises(errors.WrongCellError):
        asyncio.run(tenancy.ensure_held("new", _auth(principal, Role.PLATFORM_ADMIN)))
    with pytest.raises(errors.WrongCellError):
        asyncio.run(tenancy.ensure_held("new", None))
    assert calls == [] and cell_pg.writes == []


@pytest.mark.parametrize(
    "answer,status",
    [
        (httpx.ConnectError("refused"), 200),
        ({"detail": "closed"}, 503),
        ({"cell": ""}, 200),
        ("not an object", 200),
    ],
)
def test_a_failed_placement_answers_503_and_writes_nothing(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, answer: Any, status: int
) -> None:
    _router(monkeypatch, answer, status)
    with pytest.raises(errors.BackendUnavailableError):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == []


@pytest.mark.parametrize(
    "url,token,missing",
    [
        ("", "lcr_" + "0" * 128, "LOOM_CELL_ROUTER_URL"),
        ("http://router", "", "LOOM_CELL_ROUTER_TOKEN"),
    ],
)
def test_no_router_configured_answers_503(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, url: str, token: str, missing: str
) -> None:
    monkeypatch.setattr(settings, "cell_router_url", url)
    monkeypatch.setattr(settings, "cell_router_token", token)
    with pytest.raises(errors.BackendUnavailableError, match=missing):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))


def test_an_unreadable_tenancy_answers_503(cell_pg: _PG) -> None:
    cell_pg.down = True
    with pytest.raises(errors.BackendUnavailableError) as raised:
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert "ConnectionError" in raised.value.message  # its kind only, never its text


def test_the_op_gate_checks_tenancy_before_anything_it_provisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates

    order: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        order.append(f"tenancy:{org}")
        raise errors.WrongCellError(str(org))

    async def _acted(*_a: Any) -> None:
        order.append("acted_for")

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    monkeypatch.setattr("server.auth.authz.check_acted_for", _acted)
    op = OPERATIONS_BY_NAME["memory.set"]
    target = gates.Target(org="acme", namespace="ns", named_namespace="ns", register_namespace="ns")
    with pytest.raises(errors.WrongCellError):
        asyncio.run(gates.authorize(op, _auth("acme"), target, transport="http"))
    assert order == ["acted_for", "tenancy:acme"]


def test_the_raw_routes_authorize_through_the_tenancy_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import authz

    seen: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        seen.append(str(org))
        raise errors.WrongCellError(str(org))

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    with pytest.raises(errors.WrongCellError):
        asyncio.run(authz.check_authorized(_auth("acme"), Role.VIEWER, org="acme", namespace="ns"))
    assert seen == ["acme"]


def test_admit_org_refuses_a_foreign_org_before_the_tenancy_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi import HTTPException

    from server.insights.app.admin_routes import admit_org

    checked: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        checked.append(str(org))

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    with pytest.raises(HTTPException):
        asyncio.run(admit_org(_auth("acme", Role.ORG_ADMIN), "other", "mint a token for"))
    asyncio.run(admit_org(_auth("acme", Role.ORG_ADMIN), "acme", "mint a token for"))
    assert checked == ["acme"]


async def _acted_for_refused(auth: Any, org: Any) -> None:
    from server.auth.authz import ActedForRefused

    raise ActedForRefused("the subject is deprovisioned")


@pytest.mark.parametrize(
    ("mode", "org"),
    [("enforced", "placed-elsewhere"), ("recording", "new"), ("enforced", "-"), ("enforced", "*")],
)
def test_admit_org_refuses_a_subject_the_gate_refuses_before_the_cells_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str, org: str
) -> None:
    """A platform admin the op gate refuses in an org (`check_acted_for`) is refused there by
    the admin routes too, before the cell's check: it learns nothing of where the org is
    placed, and records nothing for it."""
    from fastapi import HTTPException

    from server.auth import authz
    from server.insights.app.admin_routes import admit_org

    cell_pg.mode = mode
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    monkeypatch.setattr(authz, "check_acted_for", _acted_for_refused)
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    with pytest.raises(HTTPException) as refused:
        asyncio.run(admit_org(admin, org, "mint a token for"))
    assert refused.value.status_code == 403
    assert refused.value.detail["code"] == "AUTH_INSUFFICIENT"
    assert "us-1" not in str(refused.value.detail)
    assert calls == [] and cell_pg.writes == []


@pytest.mark.parametrize(("org", "acted_in"), [("", None), ("-", None), ("*", "*")])
def test_admit_org_checks_a_body_org_the_cell_does_not_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, org: str, acted_in: str | None
) -> None:
    """A body naming no org ("" or "-") is checked with no org, which `check_acted_for`
    scopes to the token's own (`auth.org`), and `*` in `*`; the cell checks neither."""
    from server.auth import authz
    from server.insights.app.admin_routes import admit_org

    seen: list[str | None] = []

    async def _acted_for(auth: Any, org: Any) -> None:
        seen.append(org)

    monkeypatch.setattr(authz, "check_acted_for", _acted_for)
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    asyncio.run(admit_org(_auth("ops", Role.PLATFORM_ADMIN), org, "mint a token for"))
    assert seen == [acted_in]
    assert calls == [] and cell_pg.writes == []


def test_an_allowed_rate_limit_is_written_after_the_cells_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A platform admin's org limit checks the subject, then the cell with the admin as the
    principal, then writes the override; for another cell's org nothing is written."""
    from unittest.mock import MagicMock

    from server.auth import authz
    from server.core import ratelimit, runtime_overrides
    from server.insights.app import admin_routes

    order: list[tuple[str, Any]] = []

    async def _acted_for(auth: Any, org: Any) -> None:
        order.append(("acted_for", org))

    ensure_held = tenancy.ensure_held

    async def _held(org: Any, auth: Any) -> None:
        order.append(("cell", (org, auth)))
        await ensure_held(org, auth)

    async def _put(kind: str, key: tuple[str, ...], value: Any, **_kw: Any) -> None:
        order.append(("put", (kind, key, value)))

    monkeypatch.setattr(authz, "check_acted_for", _acted_for)
    monkeypatch.setattr(tenancy, "ensure_held", _held)
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    monkeypatch.setattr(runtime_overrides, "put", _put)
    monkeypatch.setattr(ratelimit, "get_limiter", MagicMock())
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    body = {"op_class": "read", "capacity": 1, "rate": 1}
    limit = admin_routes.RatelimitSetInput(org="held", **body)
    assert asyncio.run(admin_routes.admin_ratelimit_set(limit, admin)).ok
    assert order == [
        ("acted_for", "held"),
        ("cell", ("held", admin)),
        ("put", (runtime_overrides.RATELIMIT_ORG, ("held", "read"), {"capacity": 1, "rate": 1})),
    ]
    elsewhere = admin_routes.RatelimitSetInput(org="placed-elsewhere", **body)
    with pytest.raises(errors.WrongCellError):
        asyncio.run(admin_routes.admin_ratelimit_set(elsewhere, admin))
    # A padded org is the org the override would be keyed by: checked as sent, which this
    # cell does not hold.
    monkeypatch.setattr(cell, "is_first", lambda: False)
    padded = admin_routes.RatelimitSetInput(org=" held", **body)
    with pytest.raises(errors.WrongCellError):
        asyncio.run(admin_routes.admin_ratelimit_set(padded, admin))
    assert order[-1] == ("cell", (" held", admin))
    assert [step for step, _ in order].count("put") == 1


def test_an_in_flight_cap_for_another_cells_org_is_refused_and_not_stored(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A cell sets an org's in-flight cap only for an org it holds: for another cell's org
    nothing is written and no process changes."""
    from server.auth import authz
    from server.core import runtime_overrides, tenant_slots
    from server.insights.app import admin_routes

    monkeypatch.setattr(authz, "check_acted_for", AsyncMock())
    put = AsyncMock()
    monkeypatch.setattr(runtime_overrides, "put", put)
    monkeypatch.setattr(runtime_overrides, "load", AsyncMock(return_value={}))
    monkeypatch.setattr(tenant_slots, "_inflight_overrides", {})
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    held = admin_routes.TenantInflightSetInput(org="held", per_process=3)
    assert asyncio.run(admin_routes.admin_tenant_inflight_set(held, admin)).ok
    elsewhere = admin_routes.TenantInflightSetInput(org="placed-elsewhere", per_process=3)
    with pytest.raises(errors.WrongCellError):
        asyncio.run(admin_routes.admin_tenant_inflight_set(elsewhere, admin))
    assert put.await_count == 1
    assert tenant_slots._inflight_overrides == {"held": 3}


@pytest.mark.parametrize("first", [False, True])
def test_a_rate_limit_for_a_configured_org_not_placed_yet_is_refused_as_any_unheld_org(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, first: bool
) -> None:
    """A platform admin places no org, configured or not: its rate limit for an org this
    cell's configuration names, not placed yet in `enforced`, answers WRONG_CELL, or 503 on
    a first cell whose directory answers `attaching`, not the 503 a call with no principal
    gets until attach places the org. Nothing is written or placed."""
    from unittest.mock import MagicMock

    from server.auth import authz
    from server.core import ratelimit, runtime_overrides
    from server.insights.app import admin_routes

    monkeypatch.setattr(settings, "oidc_jit_org", "acme-jit")
    monkeypatch.setattr(cell, "is_first", lambda: first)
    monkeypatch.setattr(authz, "check_acted_for", AsyncMock())
    put = AsyncMock()
    monkeypatch.setattr(runtime_overrides, "put", put)
    monkeypatch.setattr(ratelimit, "get_limiter", MagicMock())
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    limit = admin_routes.RatelimitSetInput(org="acme-jit", op_class="read", capacity=1, rate=1)
    call = admin_routes.admin_ratelimit_set(limit, _auth("ops", Role.PLATFORM_ADMIN))
    if first:
        with pytest.raises(errors.BackendUnavailableError, match="attach in progress"):
            asyncio.run(call)
    else:
        with pytest.raises(errors.WrongCellError):
            asyncio.run(call)
    assert put.await_count == 0 and calls == [] and cell_pg.writes == []


# Each platform-admin route that acts in, or reads, the org its body names: its module,
# input model and body.
_ACCOUNTS = "server.identity.app.admin_account_routes"
_INSIGHTS = "server.insights.app.admin_routes"
_ADMIN_ROUTE_BODIES: dict[str, tuple[str, str, dict[str, Any]]] = {
    "admin_audit_summary": (_INSIGHTS, "AuditSummaryInput", {"org": "beta"}),
    "admin_budget_violations": (_INSIGHTS, "BudgetViolationsInput", {"org": "beta"}),
    "admin_consumers": (_INSIGHTS, "ConsumersInput", {"org": "beta"}),
    "admin_events_tail": (_INSIGHTS, "EventsTailInput", {"org": "beta"}),
    "sso_adopt": (_ACCOUNTS, "AdoptInput", {"domain": "example.com", "org": "beta"}),
    "sso_link": (
        _ACCOUNTS,
        "LinkInput",
        {"email": "a@example.com", "org": "beta", "namespace": "ns"},
    ),
    "sso_unlink": (_ACCOUNTS, "EmailInput", {"email": "a@example.com", "org": "beta"}),
    "sso_password_link": (_ACCOUNTS, "EmailInput", {"email": "a@example.com", "org": "beta"}),
    "bots_create": (_ACCOUNTS, "BotInput", {"name": "b", "org": "beta", "namespace_roles": []}),
    "revoke_subject": (
        _ACCOUNTS,
        "RevokeSubjectInput",
        {"org": "beta", "subject": "a@example.com"},
    ),
    "admin_ratelimit_set": (
        _INSIGHTS,
        "RatelimitSetInput",
        {"org": "beta", "op_class": "read", "capacity": 1, "rate": 1},
    ),
    "admin_tenant_quota_set": (
        _INSIGHTS,
        "TenantQuotaSetInput",
        {"org": "beta", "unit": "memories", "limit": 10},
    ),
    "admin_tenant_inflight_set": (
        _INSIGHTS,
        "TenantInflightSetInput",
        {"org": "beta", "per_process": 10},
    ),
}


class _CellChecked(Exception):
    pass


@pytest.mark.parametrize("route", sorted(_ADMIN_ROUTE_BODIES))
def test_an_admin_route_refuses_a_subject_the_gate_refuses_before_the_cells_check(
    monkeypatch: pytest.MonkeyPatch, route: str
) -> None:
    import importlib

    from fastapi import HTTPException

    from server.auth import authz

    async def _held(org: Any, auth: Any) -> None:
        raise _CellChecked(org)

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    monkeypatch.setattr(authz, "check_acted_for", _acted_for_refused)
    module, model, body = _ADMIN_ROUTE_BODIES[route]
    routes = importlib.import_module(module)
    args: list[Any] = [getattr(routes, model)(**body), _auth("ops", Role.PLATFORM_ADMIN)]
    if route == "sso_password_link":
        args.append(None)  # the request, read only after the checks
    with pytest.raises(HTTPException) as refused:
        asyncio.run(getattr(routes, route)(*args))
    assert refused.value.status_code == 403
    assert refused.value.detail["code"] == "AUTH_INSUFFICIENT"
    assert "beta" in refused.value.detail["message"]
    assert "refused" in refused.value.detail["message"]


_ADMIN_READS = (
    "admin_audit_summary",
    "admin_budget_violations",
    "admin_consumers",
    "admin_events_tail",
)


@pytest.mark.parametrize("mode", ["enforced", "recording"])
@pytest.mark.parametrize("route", _ADMIN_READS)
def test_an_allowed_admin_read_naming_an_org_checks_its_cell_before_it_reads(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, route: str, mode: str
) -> None:
    """A platform admin the gate allows reads an org through the cell's check: one placed
    elsewhere answers WRONG_CELL and nothing is read, and on a first cell in `recording`
    whose directory answers `attaching` a new org is recorded, as its first call there
    would record it, and the read runs."""
    import importlib

    from server.auth import authz
    from server.insights.store import admin as admin_repo

    cell_pg.mode = mode
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    monkeypatch.setattr(authz, "check_acted_for", AsyncMock())
    read = AsyncMock(return_value=[])
    for name in (
        "audit_summary",
        "budget_violations",
        "consumers",
        "consumer_outcomes",
        "consumer_tagging",
        "events_tail",
    ):
        monkeypatch.setattr(admin_repo, name, read)
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    org = "placed-elsewhere" if mode == "enforced" else "new"
    module, model, body = _ADMIN_ROUTE_BODIES[route]
    routes = importlib.import_module(module)
    call = getattr(routes, route)(
        getattr(routes, model)(**{**body, "org": org}), _auth("ops", Role.PLATFORM_ADMIN)
    )
    if mode == "enforced":
        with pytest.raises(errors.WrongCellError, match="us-1"):
            asyncio.run(call)
        assert read.await_count == 0 and cell_pg.writes == []
    else:
        asyncio.run(call)
        assert read.await_count > 0 and cell_pg.writes == ["new"]
    assert calls == []


def _acted_for_refused_in(monkeypatch: pytest.MonkeyPatch, refused_in: str) -> list[Any]:
    """The orgs `check_acted_for` is asked, refusing `refused_in`; every cell check passes."""
    from server.auth import authz

    asked: list[Any] = []

    async def _acted_for(auth: Any, org: Any) -> None:
        asked.append(org)
        if org == refused_in:
            await _acted_for_refused(auth, org)

    async def _held(org: Any, auth: Any) -> None:
        return None

    monkeypatch.setattr(authz, "check_acted_for", _acted_for)
    monkeypatch.setattr(tenancy, "ensure_held", _held)
    return asked


# An SSO account route naming no org acts in every org that holds the email's accounts and
# admits the caller: the accounts of an org that refuses it are passed over, as if it held
# none.
@pytest.mark.parametrize("refused", [True, False])
def test_an_sso_unlink_naming_no_org_checks_each_org_it_unlinks_in(
    monkeypatch: pytest.MonkeyPatch, refused: bool
) -> None:
    from server.auth import sso_links
    from server.identity.app import admin_account_routes as routes
    from server.observability import audit

    asked = _acted_for_refused_in(monkeypatch, "beta" if refused else "")
    monkeypatch.setattr(
        sso_links, "linked", AsyncMock(return_value=[("acme", "lee"), ("beta", "lee-b")])
    )
    unlinked = AsyncMock()
    monkeypatch.setattr(sso_links, "unlink", unlinked)
    monkeypatch.setattr(audit, "emit", AsyncMock())
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    out = asyncio.run(routes.sso_unlink(routes.EmailInput(email="lee@acme.io"), admin))
    assert asked == [None, "acme", "beta"]
    orgs = ["acme"] if refused else ["acme", "beta"]
    assert [a["org"] for a in out["unlinked"]] == orgs
    (call,) = unlinked.await_args_list  # every org answered before the one write
    assert [org for org, _ in call.args[1]] == orgs


@pytest.mark.parametrize("orgs", [["beta"], ["acme", "beta"]])
@pytest.mark.parametrize("refused", [True, False])
def test_an_sso_password_link_naming_no_org_checks_the_org_it_links(
    monkeypatch: pytest.MonkeyPatch, refused: bool, orgs: list[str]
) -> None:
    """Each org of the email's accounts is asked before the code is made, and the
    accounts of an org that refuses the caller do not count: none left answers as an
    email with no SSO account, one org the link, several the refusal that lists them."""
    from fastapi import HTTPException

    from server.identity.app import admin_account_routes as routes
    from server.identity.app import password_link as links

    asked = _acted_for_refused_in(monkeypatch, "beta" if refused else "")
    accounts = [{"org": org, "namespace": f"lee-{org}"} for org in orgs]
    monkeypatch.setattr(links, "sso_accounts", AsyncMock(return_value=accounts))
    made = AsyncMock(return_value="the-code")
    monkeypatch.setattr(links, "make_link", made)
    monkeypatch.setattr(routes.oauth.settings, "oauth_issuer", "https://loom.example")
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    call = routes.sso_password_link(routes.EmailInput(email="lee@acme.io"), admin, None)  # type: ignore[arg-type]
    counted = [org for org in orgs if not (refused and org == "beta")]
    if len(counted) == 1:
        assert asyncio.run(call)["namespaces"] == [f"lee-{counted[0]}"]
    else:
        with pytest.raises(HTTPException) as e:
            asyncio.run(call)
        message = e.value.detail["message"]
        assert e.value.status_code == 422 and "beta" not in message.replace(str(orgs), "")
        assert ("name the org" if counted else "has no SSO account") in message
    assert asked == [None, *orgs]
    assert made.await_count == (1 if len(counted) == 1 else 0)


@pytest.mark.parametrize("apply", [True, False])
@pytest.mark.parametrize("refused", [True, False])
def test_an_sso_adopt_naming_no_org_checks_each_org_of_its_plan(
    monkeypatch: pytest.MonkeyPatch, refused: bool, apply: bool
) -> None:
    """Each org the domain's accounts are in is asked before the plan is made: the plan
    holds the accounts of the orgs that admit the caller, and only those are adopted."""
    from server.auth import sso_links
    from server.identity.app import account_admin
    from server.identity.app import admin_account_routes as routes

    asked = _acted_for_refused_in(monkeypatch, "beta" if refused else "")
    rows = [
        {"contact_email": f"{who}@acme.io", "org": org, "namespace": ns, "owner_email": who}
        for who, org, ns in (("lee", "beta", "lee-b"), ("kim", "acme", "kim"))
    ]
    for row in rows:
        row["created_at"] = "2026-01-01 00:00:00"
    monkeypatch.setattr(sso_links, "unlinked_in_domain", AsyncMock(return_value=rows))
    monkeypatch.setattr(sso_links, "reached_by_sso", AsyncMock(return_value=set()))
    adopted = AsyncMock(return_value=2)
    monkeypatch.setattr(account_admin, "adopt", adopted)
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    body = routes.AdoptInput(domain="acme.io", apply=apply)
    out = asyncio.run(routes.sso_adopt(body, admin))
    assert asked == [None, "acme", "beta"]
    planned = ["acme"] if refused else ["beta", "acme"]
    assert [a["org"] for a in out["accounts"]] == planned
    assert adopted.await_count == (1 if apply else 0)
    if apply:
        assert [a["org"] for a in adopted.await_args.args[0]] == planned


@pytest.mark.parametrize("mode", ["enforced", "recording"])
def test_an_sso_unlink_naming_no_org_checks_each_orgs_cell_as_naming_it_would(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """With no org named, each org of the email's accounts goes through the real cell check
    with the admin as the principal: an org placed elsewhere answers WRONG_CELL and nothing
    is unlinked, and on a first cell in `recording` whose directory answers `attaching` a
    new org is recorded and the unlink runs."""
    from server.auth import authz, sso_links
    from server.identity.app import admin_account_routes as routes
    from server.observability import audit

    cell_pg.mode = mode
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    monkeypatch.setattr(authz, "check_acted_for", AsyncMock())
    other = "placed-elsewhere" if mode == "enforced" else "new"
    accounts = [("held", "lee"), (other, "lee-b")]
    monkeypatch.setattr(sso_links, "linked", AsyncMock(return_value=accounts))
    unlinked = AsyncMock()
    monkeypatch.setattr(sso_links, "unlink", unlinked)
    monkeypatch.setattr(audit, "emit", AsyncMock(return_value=""))
    call = routes.sso_unlink(
        routes.EmailInput(email="lee@acme.io"), _auth("ops", Role.PLATFORM_ADMIN)
    )
    if mode == "enforced":
        with pytest.raises(errors.WrongCellError):
            asyncio.run(call)
        assert unlinked.await_count == 0 and cell_pg.writes == []
    else:
        assert asyncio.run(call) == {
            "unlinked": [{"org": org, "namespace": ns} for org, ns in accounts]
        }
        assert unlinked.await_count == 1 and cell_pg.writes == ["new"]
    assert calls == []


@pytest.mark.parametrize("refused", [True, False])
def test_a_bot_route_checks_the_org_of_the_bot_it_changes(
    monkeypatch: pytest.MonkeyPatch, refused: bool
) -> None:
    """`bots.disable` and `bots.provision_agent` name a bot, not an org: the org its row
    names is checked once the bot is read, before it is disabled or an agent's namespace
    is made there. A bot of an org that refuses the caller is answered as no bot."""
    from fastapi import HTTPException

    from server.auth import agents, machines, revocation
    from server.identity.app import account_admin
    from server.identity.app import admin_account_routes as routes

    asked = _acted_for_refused_in(monkeypatch, "beta" if refused else "")
    bot = {"name": "fleet", "org": "beta", "agent_claim": "sub", "active": 1}
    monkeypatch.setattr(machines, "get", AsyncMock(return_value=bot))
    saved = AsyncMock()
    monkeypatch.setattr(machines, "save", saved)
    made = AsyncMock(return_value="fleet-a1")
    monkeypatch.setattr(agents, "ensure_namespace", made)
    monkeypatch.setattr(account_admin, "end_tokens", AsyncMock())
    monkeypatch.setattr(revocation, "wait_out", AsyncMock())
    monkeypatch.setattr(account_admin.audit, "emit", AsyncMock(return_value=""))
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    disabled = asyncio.run(routes.bots_disable(routes.NameInput(name="fleet"), admin))
    agent = routes.ProvisionAgentInput(name="fleet", agent="a1")
    provision = routes.bots_provision_agent(agent, admin)
    if refused:
        assert disabled == {"disabled": False}
        with pytest.raises(HTTPException) as e:
            asyncio.run(provision)
        assert e.value.status_code == 422
        assert e.value.detail["message"] == "no active bot 'fleet' with an agent claim"
    else:
        subject = agents.subject("fleet", "a1")
        assert disabled == {"disabled": True}
        assert asyncio.run(provision) == {
            "org": "beta",
            "namespace": "fleet-a1",
            "subject": subject,
        }
    assert asked == ["beta", "beta"]
    assert saved.await_count == made.await_count == (0 if refused else 1)


@pytest.mark.parametrize("active", [True, False])
@pytest.mark.parametrize("refused", [True, False])
def test_a_bot_create_checks_the_org_it_moves_the_bot_out_of(
    monkeypatch: pytest.MonkeyPatch, refused: bool, active: bool
) -> None:
    """`bots.create` names the org it saves the bot in. The bot saved under the name in
    another org, active or disabled, leaves that org and has its tokens cut off, so that
    org is checked too, before anything is saved: a generated key is not handed out for a
    refused one, and the refusal names the bot and not the org that holds it."""
    from server.auth import machines, revocation
    from server.identity.app import account_admin
    from server.identity.app import admin_account_routes as routes
    from server.identity.store import namespaces

    asked = _acted_for_refused_in(monkeypatch, "beta" if refused else "")
    there = {"name": "triage", "org": "beta", "ns_roles": [("triage", "writer")]}

    async def get(name: str, *, active_only: bool = True) -> Any:
        return dict(there) if active or not active_only else None

    saved = AsyncMock()
    ended = AsyncMock()
    monkeypatch.setattr(machines, "get", get)
    monkeypatch.setattr(machines, "save", saved)
    monkeypatch.setattr(namespaces, "is_active", AsyncMock(return_value=True))
    monkeypatch.setattr(revocation, "revoked_outright", AsyncMock(return_value=False))
    monkeypatch.setattr(account_admin, "end_tokens", ended)
    monkeypatch.setattr(revocation, "wait_out", AsyncMock())
    monkeypatch.setattr(account_admin.audit, "emit", AsyncMock(return_value=""))
    body = routes.BotInput(
        name="triage",
        org="acme",
        namespace_roles=["triage=writer"],
        generate_key=True,
        replace=True,
    )
    call = routes.bots_create(body, _auth("ops", Role.PLATFORM_ADMIN))
    if refused:
        with pytest.raises(errors.AuthInsufficientError) as e:
            asyncio.run(call)
        assert "'triage'" in str(e.value) and "beta" not in str(e.value)
    else:
        assert "PRIVATE KEY" in asyncio.run(call)["private_key_pem"]
    assert asked == ["acme", "beta"]
    assert saved.await_count == ended.await_count == (0 if refused else 1)


# The platform-admin reads that read every org when their body names none (`fleet.cost`
# names none ever): each one's input model, and the orgs its answer shows rows of (each
# org's rows are named after it).
_EVERY_ORG_READS: dict[str, tuple[str, Any]] = {
    "admin_audit_summary": (
        "AuditSummaryInput",
        lambda out: {r["event_type"].split(".")[0] for r in out["rows"]},
    ),
    "admin_budget_violations": (
        "BudgetViolationsInput",
        lambda out: {r["namespace"].split("-")[0] for r in out["rows"]},
    ),
    "admin_consumers": (
        "ConsumersInput",
        lambda out: {
            org
            for w in out["windows"]
            for org in (
                *(r["consumer"].split("-")[0] for r in w["rows"]),
                *(t["org"] for t in w["tagging"]),
            )
        },
    ),
    "admin_events_tail": ("EventsTailInput", lambda out: {r["org"] for r in out["rows"]}),
    "admin_fleet_cost": (
        "FleetCostInput",
        lambda out: {r["key"].split("-")[0] for r in out["rows"]},
    ),
}
# The reads above that read the orgs of their window before their own statements.
_ORGS_READ_FIRST = sorted(set(_EVERY_ORG_READS) - {"admin_audit_summary"})
# The listings that read every org and take no input model: the case of
# `test_admin_listings_keep_to_admitted_orgs.py` that lists each with an org refusing the
# admin.
_EVERY_ORG_LISTINGS = {
    "bots_list": "test_the_bot_listing_keeps_to_the_orgs_that_admit_the_caller",
    "revocations": "test_the_revocations_leave_out_the_rows_that_name_a_refusing_org",
}


class _Counted:
    """A client that keeps each statement it is sent, then runs it."""

    def __init__(self, ch: Any) -> None:
        self.ch = ch
        self.statements: list[str] = []

    async def query_all(self, sql: str, params: Any = None) -> Any:
        self.statements.append(sql)
        return await self.ch.query_all(sql, params)


def _rows_of_two_orgs(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> list[str]:
    """The admin store over clickhouse-local holding one row of `acme` and one of `beta` in
    each table these reads read; the statements the reads send."""
    from server.insights.store import admin as admin_repo
    from tests.unit.clickhouse_local import KeptCH, ddl

    violation = json.dumps({"operation": "memory.get"})
    rows = [
        stmt
        for org in ("acme", "beta")
        for stmt in (
            "INSERT INTO loom.agent_events (ts, org, namespace, agent, operation, kind, consumer)"
            f" VALUES (now64(3), '{org}', '{org}-ns', '{org}-agent', 'memory.get', 'request',"
            f" '{org}-bot')",
            "INSERT INTO loom.audit_log (ts, org, namespace, event_type)"
            f" VALUES (now64(3), '{org}', '{org}-ns', '{org}.event')",
            "INSERT INTO loom.events (kind, org, namespace, payload)"
            f" VALUES ('budget_violation', '{org}', '{org}-ns', '{violation}')",
            "INSERT INTO loom.code_search_outcome (ts, org, namespace, source, action)"
            f" VALUES (now(), '{org}', '{org}-ns', '{org}-bot', 'opened_file')",
        )
    ]
    tables = ("agent_events", "agent_events_private", "audit_log", "events", "code_search_outcome")
    counted = _Counted(KeptCH(tmp_path, *(ddl(t) for t in tables), *rows))
    monkeypatch.setattr(admin_repo, "_default_client", lambda: counted)
    return counted.statements


def _scim_refuses_in(monkeypatch: pytest.MonkeyPatch, *refused: str) -> list[str | None]:
    """SCIM provisioning refusing the admin in `refused` alone; the orgs it is asked."""
    asked: list[str | None] = []

    async def _refuses(auth: Any, *, org: str | None = None) -> bool:
        asked.append(org)
        return org in refused

    monkeypatch.setattr(scim, "refuses_auth", _refuses)
    return asked


def _read_every_org(route: str, org: str | None = None, **body: Any) -> Any:
    from server.insights.app import admin_routes

    model, _ = _EVERY_ORG_READS[route]
    named = getattr(admin_routes, model)(**body, **({"org": org} if org else {}))
    return getattr(admin_routes, route)(named, _auth("ops", Role.PLATFORM_ADMIN))


@pytest.mark.parametrize("route", sorted(_EVERY_ORG_READS))
def test_a_platform_admin_read_naming_no_org_leaves_out_an_org_that_refuses_the_admin(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, route: str
) -> None:
    """A platform admin SCIM deactivated in `beta`, not in its own org, gets a 403 naming
    `beta` (where the read takes an org); naming no org, it reads `acme`'s rows and none
    of `beta`'s, as if `beta` held none. Each org is checked once, however many windows
    read it."""
    from fastapi import HTTPException

    from server.insights.app import admin_routes
    from tests.unit.clickhouse_local import CLICKHOUSE

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    _rows_of_two_orgs(monkeypatch, tmp_path)
    asked = _scim_refuses_in(monkeypatch, "beta")
    if "org" in getattr(admin_routes, _EVERY_ORG_READS[route][0]).model_fields:
        with pytest.raises(HTTPException) as refused:
            asyncio.run(_read_every_org(route, "beta"))
        assert refused.value.status_code == 403
        asked.clear()
    out = asyncio.run(_read_every_org(route))
    assert _EVERY_ORG_READS[route][1](out.model_dump()) == {"acme"}
    assert asked == ["acme", "beta"]


@pytest.mark.parametrize("route", sorted(_EVERY_ORG_READS))
def test_a_platform_admin_read_naming_no_org_answers_503_when_one_orgs_check_is_unreadable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, route: str
) -> None:
    """SCIM provisioning that cannot be read in one org refuses the whole read for a retry,
    never an answer with that org's rows left out or kept."""
    from server.auth import login
    from tests.unit.clickhouse_local import CLICKHOUSE

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    _rows_of_two_orgs(monkeypatch, tmp_path)

    async def _unreadable_in_beta(auth: Any, *, org: str | None = None) -> bool:
        if org == "beta":
            raise login.SignInUnavailable("provisioning is unavailable")
        return False

    monkeypatch.setattr(scim, "refuses_auth", _unreadable_in_beta)
    with pytest.raises(errors.BackendUnavailableError) as unreadable:
        asyncio.run(_read_every_org(route))
    assert unreadable.value.status_code == 503


@pytest.mark.parametrize("group_by", ["org", "agent"])
def test_a_fleet_cost_grouped_by_org_or_agent_leaves_out_an_org_that_refuses_the_admin(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, group_by: str
) -> None:
    """Every grouping keys its rows by names of one org's data (the org, its agents, its
    namespaces), so each leaves the refused org's events out before it groups."""
    from tests.unit.clickhouse_local import CLICKHOUSE

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    _rows_of_two_orgs(monkeypatch, tmp_path)
    _scim_refuses_in(monkeypatch, "beta")
    out = asyncio.run(_read_every_org("admin_fleet_cost", group_by=group_by))
    assert [(r.key, r.total_calls) for r in out.rows] == [
        ("acme" if group_by == "org" else "acme-agent", 1)
    ]


@pytest.mark.parametrize("route", _ORGS_READ_FIRST)
def test_a_platform_admin_refused_in_every_org_reads_nothing_past_the_orgs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, route: str
) -> None:
    """With no org admitted, the answer is empty and no statement runs after the read of
    the window's orgs."""
    from tests.unit.clickhouse_local import CLICKHOUSE

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    statements = _rows_of_two_orgs(monkeypatch, tmp_path)
    _scim_refuses_in(monkeypatch, "acme", "beta")
    out = asyncio.run(_read_every_org(route))
    assert _EVERY_ORG_READS[route][1](out.model_dump()) == set()
    assert len(statements) == 1 and "SELECT DISTINCT org" in statements[0]


def test_the_checks_of_an_org_less_read_run_side_by_side_under_a_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each org's subject check is a few statements on a cold memo: one read checks
    `_ORG_CHECKS_AT_ONCE` orgs at a time, not one after another."""
    from server.insights.app import admin_routes

    running = peak = 0

    async def _check(auth: Any, *, org: str | None = None) -> bool:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return False

    monkeypatch.setattr(scim, "refuses_auth", _check)
    orgs = [f"org-{i:02}" for i in range(3 * admin_routes._ORG_CHECKS_AT_ONCE)]
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    assert asyncio.run(admin_routes.admitted_orgs(admin, orgs)) == orgs
    assert peak == admin_routes._ORG_CHECKS_AT_ONCE


def test_an_unreadable_check_ends_the_other_checks_of_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first check that cannot be read fails the read with its 503 and cancels the
    checks still running, which would otherwise go on reading for an answer nobody gets."""
    from server.auth import login
    from server.insights.app import admin_routes

    waiting: list[str | None] = []
    cancelled: list[str | None] = []

    async def _check(auth: Any, *, org: str | None = None) -> bool:
        if org == "a-unreadable":
            raise login.SignInUnavailable("provisioning is unavailable")
        waiting.append(org)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(org)
            raise
        return False

    monkeypatch.setattr(scim, "refuses_auth", _check)
    orgs = ["a-unreadable", *(f"b-{i}" for i in range(4))]

    async def _read() -> None:
        with pytest.raises(errors.BackendUnavailableError):
            await admin_routes.admitted_orgs(_auth("ops", Role.PLATFORM_ADMIN), orgs)
        for _ in range(3):
            await asyncio.sleep(0)
        assert waiting and cancelled == waiting

    asyncio.run(_read())


def test_the_restricted_sets_of_an_org_less_read_are_read_side_by_side_under_a_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each org's restricted set is a statement on a cold snapshot: one diagnostic reads
    those of `_ORG_CHECKS_AT_ONCE` orgs at a time, not one after another."""
    from server.identity.app import namespace_classification
    from server.insights.app import admin_routes

    running = peak = 0

    async def _restricted(org: str) -> frozenset[str]:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0)
        running -= 1
        return frozenset()

    monkeypatch.setattr(namespace_classification, "restricted_set", _restricted)
    orgs = [f"org-{i:02}" for i in range(3 * admin_routes._ORG_CHECKS_AT_ONCE)]
    admin = _auth("ops", Role.PLATFORM_ADMIN)
    assert asyncio.run(admin_routes.hidden_namespaces(admin, orgs)) == []
    assert peak == admin_routes._ORG_CHECKS_AT_ONCE


def test_an_unreadable_restricted_set_ends_the_other_reads_of_the_diagnostic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first restricted set that cannot be read fails the diagnostic with its 503 and
    cancels the reads still running, which would otherwise go on for an answer nobody
    gets."""
    from server.auth.directory import ClassificationUnavailable
    from server.identity.app import namespace_classification
    from server.insights.app import admin_routes

    waiting: list[str] = []
    cancelled: list[str] = []

    async def _restricted(org: str) -> frozenset[str]:
        if org == "a-unreadable":
            raise ClassificationUnavailable("the directory cannot be read")
        waiting.append(org)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(org)
            raise
        return frozenset()

    monkeypatch.setattr(namespace_classification, "restricted_set", _restricted)
    orgs = ["a-unreadable", *(f"b-{i}" for i in range(4))]

    async def _read() -> None:
        with pytest.raises(errors.BackendUnavailableError):
            await admin_routes.hidden_namespaces(_auth("ops", Role.PLATFORM_ADMIN), orgs)
        for _ in range(3):
            await asyncio.sleep(0)
        assert waiting and cancelled == waiting

    asyncio.run(_read())


def test_the_org_checks_of_one_read_share_one_scim_read_of_the_subject(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On a cell that does not require provisioning, each org's check reads whether SCIM
    deactivated the subject's email, a read that names no org: the checks a read runs side
    by side on a cold memo join the one read in flight rather than each sending it."""
    from dataclasses import replace

    from server.insights.app import admin_routes
    from tests.unit.ch_fake import RecordingCH

    class _Waiting(RecordingCH):  # a real read waits on the server, so the checks overlap
        async def query_one(
            self, sql: str, params: dict[str, Any] | None = None, **_: Any
        ) -> dict[str, Any] | None:
            await asyncio.sleep(0)
            return await super().query_one(sql, params)

    monkeypatch.setattr(scim, "deactivated", _SCIM_DEACTIVATED)
    ch = _Waiting().on("FROM loom.scim_users", []).install(monkeypatch, "server.auth.scim")
    admin = replace(_auth("ops", Role.PLATFORM_ADMIN), subject="alice@example.com")
    orgs = [f"org-{i}" for i in range(admin_routes._ORG_CHECKS_AT_ONCE)]
    assert asyncio.run(admin_routes.admitted_orgs(admin, orgs)) == orgs
    assert len(ch.statements("FROM loom.scim_users")) == 1


@pytest.mark.parametrize("org", ["placed-elsewhere", "held"])
def test_a_task_watch_for_a_subject_the_gate_refuses_is_refused_before_the_cells_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, org: str
) -> None:
    """`GET /v1/task/watch` checks the subject the token acts for, then the org's cell, as
    the op gate does: a refused subject learns nothing of where the org is placed, and
    gets no stream of the tasks it posted in an org this cell holds. The caller acts in
    another org than its token's, where authentication did not check its subject."""
    from fastapi import HTTPException

    from server.auth import authz
    from server.auth.context import set_current_auth
    from server.tasks.app import watch_routes

    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    monkeypatch.setattr(authz, "check_acted_for", _acted_for_refused)
    token = _auth("ops", Role.PLATFORM_ADMIN)

    async def _watch_posted() -> Any:
        set_current_auth(token)
        return await watch_routes._resolve_key(org, "", True, "", token)

    with pytest.raises(HTTPException) as refused:
        asyncio.run(_watch_posted())
    assert refused.value.status_code == 403
    assert refused.value.detail["code"] == "AUTH_INSUFFICIENT"
    assert "us-1" not in str(refused.value.detail)
    assert "the subject this token acts for is refused" in refused.value.detail["message"]
    assert cell_pg.writes == []


def test_an_allowed_task_watch_on_a_cell_reaches_its_stream(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A platform admin's watch of its posted tasks in an org this cell holds passes both
    checks and is keyed in that org."""
    from server.auth.context import set_current_auth
    from server.tasks.app import wakeups as task_wakeups
    from server.tasks.app import watch_routes

    token = _auth("ops", Role.PLATFORM_ADMIN)

    async def _watch_posted() -> Any:
        set_current_auth(token)
        return await watch_routes._resolve_key("held", "", True, "", token)

    assert asyncio.run(_watch_posted()) == (task_wakeups.poster_key("held", "alice"), None, "alice")


def test_a_task_watch_of_another_orgs_token_says_so() -> None:
    from fastapi import HTTPException

    from server.tasks.app import watch_routes

    with pytest.raises(HTTPException) as refused:
        asyncio.run(watch_routes._resolve_key("beta", "", True, "", _auth("acme")))
    assert refused.value.status_code == 403
    assert (
        refused.value.detail["message"] == "cannot watch org 'beta': the token is for another org"
    )


@pytest.mark.asyncio
async def test_the_middleware_checks_a_raw_routes_token_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("other"))

    async def _held(org: Any, auth: Any) -> None:
        if org != "held":
            raise errors.WrongCellError(str(org), cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    headers = [(b"authorization", b"Bearer x")]
    for path, reached in (
        ("/v1/me/sharing-summary", False),
        ("/v1/memory.set", True),
        ("/mcp", True),
    ):
        app, send = AsyncMock(), AsyncMock()
        scope = {"type": "http", "method": "POST", "path": path, "headers": headers}
        await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
        assert app.await_count == int(reached), path
        if not reached:
            assert send.await_args_list[0].args[0]["status"] == 409
            assert b"WRONG_CELL" in send.await_args_list[1].args[0]["body"]


# ---- census --------------------------------------------------------------------

# Every route outside the op registry, and how the org it acts in is checked:
#   "token": it acts only in the verified token's own org, which the middleware checks;
#   "named": its request names the org, or a row it names does (a bot's, an SSO
#            account's), and its module checks that org itself through a check that
#            runs the gate's order (check_authorized, admit_org, admits_found_row or
#            acted_for_and_held) and calls no cell check of its own, or, on a route with
#            no verified principal (`_NO_PRINCIPAL`), with the cell check alone
#            (ensure_held with none, or a fail-closed is_held);
#   "every org": it names no org and reads the rows of every org, keeping to the orgs
#            in which `admitted_orgs` passes the subject the token acts for, as a
#            "named" route `_ORG_OPTIONAL` lists as "every org" does when its body
#            leaves the org out;
#   anything else: why it acts in no org.
_ORG_FREE_MODULES = {
    "server.identity.app.dashboard_routes": "the dashboard's pages and assets: no data",
    "fastapi.applications": "the API docs pages",
}
ROUTES: dict[str, str] = {
    "/.well-known/oauth-authorization-server GET": "discovery document: no data",
    "/assets WS": "the dashboard's static assets",
    "/hooks/knowledge/{namespace}/{source_id}/{generation} POST": "named",
    "/mcp DELETE": "ends an MCP session: no org's data",
    "/mcp POST": "op transport: the op gate checks each call's org",
    "/mcp/server-card GET": "discovery document: no data",
    "/oauth/agent-claim GET": "the claim page: no data",
    "/oauth/agent-claim POST": "named",
    "/oauth/callback GET": "sign-in: JIT writes an account only in an org the cell holds (`jit._provision_jit`)",
    "/oauth/device GET": "the device page: no data",
    "/oauth/device POST": "device sign-in: the account is this cell's",
    "/oauth/device/approve POST": "approves a device code by its ticket and cookie: the account is this cell's",
    "/oauth/device_authorization POST": "starts a device flow: no data",
    "/oauth/link POST": "links this cell's account by its ticket and cookie",
    "/oauth/choose POST": "sign-in: the chosen org signs in at its own host, or here for one "
    "this cell holds (`jit._provision_jit`)",
    "/oauth/handoff GET": "sign-in: the org host's own org, which this cell serves",
    "/oauth/platform GET": "starts an IdP round trip for an org host this cell serves: no data",
    "/oauth/revoke POST": "revokes this cell's own refresh token or JWT",
    "/org/claim GET": "the claim form: no data",
    "/org/claim POST": "named",
    "/org/claim/redeem POST": "named",
    "/org/find GET": "the form: no data",
    "/org/find POST": "mails an email the orgs it has accounts in: no cell row",
    "/org/signup/verify GET": "the confirmation page: no data",
    "/org/signup/verify POST": "creates a new org at the router, which places it: no cell row",
    "/oauth/set-password GET": "the page: no data",
    "/oauth/set-password POST": "a set-password link of this cell's account",
    "/oauth/sso GET": "starts sign-in: no data",
    "/oauth/token POST": "token exchange: the account or principal is this cell's",
    "/scim/v2/Groups GET": "token",
    "/scim/v2/Groups POST": "token",
    "/scim/v2/Groups/{group_id} DELETE": "token",
    "/scim/v2/Groups/{group_id} GET": "token",
    "/scim/v2/Groups/{group_id} PATCH": "token",
    "/scim/v2/Groups/{group_id} PUT": "token",
    "/v1/.well-known/jwks.json GET": "this cell's public keys",
    "/v1/.well-known/openid-configuration GET": "discovery document: no data",
    "/v1/admin/audit.summary POST": "named",
    "/v1/admin/bots.create POST": "named",
    "/v1/admin/bots.disable POST": "named",
    "/v1/admin/bots.list POST": "every org",
    "/v1/admin/bots.provision_agent POST": "named",
    "/v1/admin/budget.set POST": "a per-cell budget setting row, not tenant data",
    "/v1/admin/budget.violations POST": "named",
    "/v1/admin/cell.capabilities POST": "the verified cell's administration contract, not tenant data",
    "/v1/admin/cell.bot_identity POST": "the calling bot's own public identity, not tenant data",
    "/v1/admin/cell.settings_list POST": "the cell's non-secret runtime settings",
    "/v1/admin/cell.settings_set POST": "one live setting of this cell, not tenant data",
    "/v1/admin/cell.settings_history POST": "the cell's live-setting history",
    "/v1/admin/cell.ratelimit_namespace_set POST": "a per-cell namespace-label limit, not a tenant row",
    "/v1/admin/cell.budget_set POST": "a per-cell operation or consumer latency budget",
    "/v1/admin/cell.signing_keys_list POST": "the cell's public signing-key metadata",
    "/v1/admin/cell.signing_keys_rotate POST": "the cell's own signing-key lifecycle",
    "/v1/admin/cell.signing_keys_retire POST": "the cell's own signing-key lifecycle",
    "/v1/admin/cell.subject_revoke POST": "one exact global security principal of this cell",
    "/v1/admin/cell.blacklist_global_add POST": "one global policy row with fixed wildcard scope",
    "/v1/admin/cell.blacklist_global_list POST": "the cell's exact global policy rows",
    "/v1/admin/claim_release POST": "named",
    "/v1/admin/consumers POST": "named",
    "/v1/admin/events.tail POST": "named",
    "/v1/admin/fleet.cost POST": "every org",
    "/v1/admin/models GET": "the cell's model configuration",
    "/v1/admin/models POST": "the cell's model configuration",
    "/v1/admin/models/reset POST": "the cell's model configuration",
    "/v1/admin/models/retry POST": "the cell's model configuration",
    "/v1/admin/models/discard POST": "the cell's model configuration",
    "/v1/admin/models/validate POST": "the cell's model configuration",
    "/v1/admin/namespace.adopt POST": "named",
    "/v1/admin/prompts.evaluate POST": "evaluates prompts: no org's data",
    "/v1/admin/ratelimit.set POST": "named",
    "/v1/admin/revocations GET": "every org",
    "/v1/admin/revoke_subject POST": "named",
    "/v1/admin/schema.status GET": "the cell's schema",
    "/v1/admin/settings.history POST": "the cell's settings",
    "/v1/admin/settings.list POST": "the cell's settings",
    "/v1/admin/settings.set POST": "the cell's settings",
    "/v1/admin/tenant_quota.set POST": "named",
    "/v1/admin/tenant_inflight.set POST": "named",
    "/v1/admin/sso.adopt POST": "named",
    "/v1/admin/sso.link POST": "named",
    "/v1/admin/sso.password_link POST": "named",
    "/v1/admin/sso.unlink POST": "named",
    "/v1/admin/token.mint POST": "named",
    "/v1/admin/workers.status GET": "the cell's workers; its repositories keep to the orgs "
    "the caller may read, and the text of a pass is served where every org admits the caller",
    "/v1/api/openapi.json GET": "the API description",
    "/v1/assistant/chat/completions POST": "token",
    "/v1/auth/agent-signup POST": "named",
    "/v1/auth/login POST": "password sign-in: the account is this cell's",
    "/v1/auth/org-signup POST": "mails a sign-up link for an org that does not exist yet",
    "/v1/auth/self-signup POST": "named",
    "/v1/connect/{kind}/start POST": "token",
    "/v1/connect/{kind}/callback GET": "named",
    "/v1/worker-connect/start POST": "token",
    "/v1/worker-connect/finish POST": "token",
    "/v1/health GET": "health probe; selected capacity scope is explicitly authorized",
    "/v1/health/live GET": "health probe",
    "/v1/health/ready GET": "health probe",
    "/v1/health/deployment GET": "health probe",
    "/v1/knowledge.download GET": "named",
    "/v1/knowledge.upload POST": "named",
    "/v1/me/service_accounts GET": "token",
    "/v1/me/service_accounts.create POST": "token",
    "/v1/me/personal_tokens.create POST": "token",
    "/v1/me/service_accounts.revoke POST": "token",
    "/v1/me/set-default-namespace POST": "token",
    "/v1/me/sharing-summary GET": "token",
    "/v1/operations GET": "the op catalogue",
    "/v1/task/watch GET": "named",
    "/v1/whoami GET": "describes the caller's own token: no org's data",
}
# SCIM's user routes, mounted only with SCIM on: the accounts are this cell's, in the
# org it was attached with (`oidc_jit_org`, placed at attach).
SCIM_USERS = "server.auth.scim_routes"
# A route that verifies a bearer checks the subject it acts for before the org's cell.
_GATE_CHECKS = {"acted_for_and_held", "check_authorized", "admit_org", "admits_found_row"}
_CELL_CHECKS = {"ensure_held", "is_held"}
# The "named" routes with no verified principal, which check the org's cell alone.
_NO_PRINCIPAL = {
    "/hooks/knowledge/{namespace}/{source_id}/{generation} POST": "a push signed by the source's secret",
    "/oauth/agent-claim POST": "an agent claim proven by its one-time code",
    "/org/claim POST": "an owner claim, checked against the org's row: writes nothing",
    "/org/claim/redeem POST": "an owner claim: the account does not exist yet",
    "/v1/auth/agent-signup POST": "a sign-up: the account does not exist yet",
    "/v1/auth/self-signup POST": "a sign-up: the account does not exist yet",
    "/v1/connect/{kind}/callback GET": "the provider's redirect, bound by its state and cookie",
}
# Each "named" route whose body may leave the org out, and what it does then: "every org"
# (it reads every org, as an "every org" route does), or why it reads no org's rows.
_ACTION_ON_EACH_ORG = (
    "an action, not a read: each org it finds rows in answers admits_found_row before "
    "anything is written, and the rows of an org that refuses the caller are passed over"
)
_SIGN_UP = "a sign-up, which lands in `self_signup_org`"
_ORG_OPTIONAL = {
    "/v1/admin/audit.summary POST": "every org",
    "/v1/admin/budget.violations POST": "every org",
    "/v1/admin/consumers POST": "every org",
    "/v1/admin/events.tail POST": "every org",
    "/v1/admin/ratelimit.set POST": "it then sets a namespace's limit, which reads no rows "
    "and applies to that name in every org: every_org_admits passes the caller first",
    "/v1/admin/sso.adopt POST": _ACTION_ON_EACH_ORG,
    "/v1/admin/sso.password_link POST": _ACTION_ON_EACH_ORG,
    "/v1/admin/sso.unlink POST": _ACTION_ON_EACH_ORG,
    "/v1/auth/agent-signup POST": _SIGN_UP,
    "/v1/auth/self-signup POST": _SIGN_UP,
}
# The routes that serve or set what names no org and holds for every org (the text of a
# worker's pass, a namespace's rate limit): only where every org admits the caller.
_WHERE_EVERY_ORG_ADMITS = {"/v1/admin/ratelimit.set POST", "/v1/admin/workers.status GET"}


def _routes(routes: list[Any], prefix: str = "") -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for r in routes:
        included = getattr(r, "original_router", None)
        if included is not None:
            out += _routes(included.routes, prefix + getattr(r, "path", ""))
            continue
        sub = getattr(r, "routes", None)
        if sub and not getattr(r, "endpoint", None):
            out += _routes(sub, prefix + getattr(r, "path", ""))
            continue
        methods = ",".join(sorted(getattr(r, "methods", None) or ["WS"]))
        module = getattr(getattr(r, "endpoint", None), "__module__", "?")
        out.append((f"{prefix}{getattr(r, 'path', '?')} {methods}", module))
    return out


def _endpoints(routes: list[Any], prefix: str = "") -> list[tuple[str, Any]]:
    out: list[tuple[str, Any]] = []
    for r in routes:
        included = getattr(r, "original_router", None)
        if included is not None:
            out += _endpoints(included.routes, prefix + getattr(r, "path", ""))
            continue
        sub = getattr(r, "routes", None)
        if sub and not getattr(r, "endpoint", None):
            out += _endpoints(sub, prefix + getattr(r, "path", ""))
            continue
        methods = ",".join(sorted(getattr(r, "methods", None) or ["WS"]))
        out.append((f"{prefix}{getattr(r, 'path', '?')} {methods}", getattr(r, "endpoint", None)))
    return out


def _calls(fn: Any) -> set[str]:
    """The names a function calls (`f(...)` and `x.f(...)`), from its syntax tree, so a
    name in a comment or docstring does not count."""
    import ast
    import textwrap

    tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
    out: set[str] = set()
    for n in ast.walk(tree):
        if isinstance(n, ast.Call):
            if isinstance(n.func, ast.Name):
                out.add(n.func.id)
            elif isinstance(n.func, ast.Attribute):
                out.add(n.func.attr)
    return out


def _checks(endpoint: Any, checks: set[str]) -> bool:
    """Whether a route's handler, or a function of its module it calls, calls a check."""
    called = _calls(endpoint)
    if called & checks:
        return True
    module = sys.modules[endpoint.__module__]
    for name in called:
        fn = getattr(module, name, None)
        if callable(fn) and getattr(fn, "__module__", "") == module.__name__:
            if _calls(fn) & checks:
                return True
    return False


def _org_optional(endpoint: Any) -> bool:
    """Whether a route's body model has an `org` field the body may leave out."""
    import typing

    from pydantic import BaseModel

    hints = typing.get_type_hints(endpoint)
    hints.pop("return", None)
    return any(
        isinstance(model, type)
        and issubclass(model, BaseModel)
        and "org" in model.model_fields
        and not model.model_fields["org"].is_required()
        for model in hints.values()
    )


def _assert_every_route_is_tenancy_checked_or_org_free() -> None:
    from server.main import app
    from server.operations.registry import ALL_OPERATIONS

    op_paths = {f"{op.http_path} POST" for op in ALL_OPERATIONS}
    raw = {
        key: module
        for key, module in _routes(app.routes)
        if key not in op_paths and module not in _ORG_FREE_MODULES
    }
    unlisted = sorted(set(raw) - set(ROUTES))
    gone = sorted(set(ROUTES) - set(raw))
    assert not unlisted, f"classify these routes in ROUTES: {unlisted}"
    assert not gone, f"these ROUTES entries name no route: {gone}"
    from server.transport.tenancy_gate import acts_in_token_org

    # The middleware checks exactly the routes classified `token`.
    drift = sorted(
        key for key in ROUTES if acts_in_token_org(key.split(" ")[0]) != (ROUTES[key] == "token")
    )
    assert not drift, f"the middleware and the census disagree on: {drift}"
    named = {key for key, how in ROUTES.items() if how == "named"}
    assert not set(_NO_PRINCIPAL) - named, f"not named routes: {set(_NO_PRINCIPAL) - named}"
    endpoints = {key: ep for key, ep in _endpoints(app.routes)}
    gated = sorted(named - set(_NO_PRINCIPAL))
    missing = [key for key in sorted(_NO_PRINCIPAL) if not _checks(endpoints[key], _CELL_CHECKS)]
    missing += [key for key in gated if not _checks(endpoints[key], _GATE_CHECKS)]
    assert not missing, (
        f"these routes name an org but call none of {sorted(_GATE_CHECKS)} (with no "
        f"principal, {sorted(_CELL_CHECKS)}): {missing}"
    )
    optional = {key for key in named if _org_optional(endpoints[key])}
    assert optional == set(_ORG_OPTIONAL), (
        f"list in _ORG_OPTIONAL exactly the named routes whose body may leave the org out: "
        f"{sorted(optional ^ set(_ORG_OPTIONAL))}"
    )
    every = sorted(
        [key for key, how in ROUTES.items() if how == "every org"]
        + [key for key, how in _ORG_OPTIONAL.items() if how == "every org"]
    )
    unchecked = [key for key in every if not _checks(endpoints[key], {"admitted_orgs"})]
    assert not unchecked, f"these routes read every org but keep to none: {unchecked}"
    unasked = [
        key
        for key in sorted(_WHERE_EVERY_ORG_ADMITS)
        if not _checks(endpoints[key], {"every_org_admits"})
    ]
    assert not unasked, f"these routes hold for every org but ask not every org: {unasked}"
    # The tests that read every org with an org refusing the admin drive each such route.
    from tests.unit import test_admin_listings_keep_to_admitted_orgs as listings

    driven = set(_EVERY_ORG_READS) | {
        route for route, case in _EVERY_ORG_LISTINGS.items() if hasattr(listings, case)
    }
    undriven = {endpoints[key].__name__ for key in every} - driven
    assert not undriven, (
        f"add these routes to _EVERY_ORG_READS, or to _EVERY_ORG_LISTINGS with the case "
        f"that lists each: {sorted(undriven)}"
    )
    # The cell check, called beside a gate check, could run before the subject check.
    bare = [key for key in gated if _checks(endpoints[key], _CELL_CHECKS)]
    assert not bare, (
        f"these routes call {sorted(_CELL_CHECKS)} themselves, not through "
        f"{sorted(_GATE_CHECKS)}: {bare}"
    )


def test_the_transports_check_the_cell_only_after_the_subject() -> None:
    """The transports (the op gate, MCP's pre-checks, the tenancy middleware) check a
    verified call's cell only through `acted_for_and_held`, never `ensure_held` itself,
    so the subject the token acts for is always checked first."""
    import ast
    from pathlib import Path

    import server.transport

    bare = [
        f"{path.name}:{n.lineno}"
        for path in sorted(Path(server.transport.__file__).parent.rglob("*.py"))
        for n in ast.walk(ast.parse(path.read_text()))
        if isinstance(n, ast.Call)
        and (getattr(n.func, "id", None) or getattr(n.func, "attr", None)) == "ensure_held"
    ]
    assert not bare, f"these transport lines call ensure_held, not acted_for_and_held: {bare}"


def test_every_route_is_tenancy_checked_or_org_free() -> None:
    import os
    import subprocess

    # Route attachment is decided when the app is built, before request handling.
    check = subprocess.run(
        [
            sys.executable,
            "-c",
            "from server.settings import settings\n"
            "settings.auth_required = True\n"
            "settings.identity_provider = 'trust-network'\n"
            "settings.oauth_enabled = False\n"
            "from tests.unit.test_cell_tenancy import "
            "_assert_every_route_is_tenancy_checked_or_org_free as check\n"
            "check()\n",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        env={**os.environ, "LOOM_ENV_FILE": ""},
    )
    assert check.returncode == 0, check.stdout + check.stderr


@pytest.mark.parametrize("mode", ["recording", "enforced"])
@pytest.mark.parametrize("state", ["held", "unheld", "unread"])
def test_provider_callback_requires_an_already_held_org_without_placement(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str, state: str
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.knowledge.app import source_push_routes

    cell_pg.mode = mode
    cell_pg.down = state == "unread"
    org = "held" if state == "held" else "new"
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    receive = AsyncMock()
    monkeypatch.setattr(source_push_routes, "receive", receive)
    app = FastAPI()
    source_push_routes.attach(app)
    url = (
        "/hooks/knowledge/docs/12345678-1234-1234-1234-123456789abc/"
        f"22345678-1234-1234-1234-123456789abc?org={org}"
    )
    with TestClient(app) as client:
        result = client.post(url, content=b"provider signal")
    assert result.status_code == (200 if state == "held" else 403)
    assert receive.await_count == int(state == "held")
    assert cell_pg.writes == []
    assert calls == []


def test_scim_user_routes_act_in_the_cells_own_accounts() -> None:
    from server.auth import scim_routes

    assert {r.endpoint.__module__ for r in scim_routes.router.routes} == {SCIM_USERS}


def test_a_router_read_timeout_answers_503_and_writes_nothing(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _slow(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    real = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(_slow), **kw)
    )
    with pytest.raises(errors.BackendUnavailableError):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == []


def test_a_guard_refusal_of_the_row_answers_tenancy_refused_not_a_retry(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sessions that lost the marker meet the `loom.tenancy` guard: an operator's fix."""
    from server.core import pg

    async def _refused(_sql: str, _org: str) -> None:
        raise errors.TenancyRefusedError("cell refuses a tenancy row")

    _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    monkeypatch.setattr(pg, "execute", _refused)
    with pytest.raises(errors.TenancyRefusedError):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert "new" not in tenancy._held


def test_an_org_another_process_just_recorded_is_held(cell_pg: _PG) -> None:
    cell_pg.mode = "recording"
    cell_pg.racer = "new"
    # A platform principal never places: held only through the other process's row.
    asyncio.run(tenancy.ensure_held("new", _auth("*", Role.PLATFORM_ADMIN)))
    assert cell_pg.writes == [] and "new" in tenancy._held


def test_a_request_event_for_an_org_the_cell_does_not_hold_names_no_tenant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    from server.observability import events

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", {"held"})

    def _event(org: str, kind: str = "request") -> events.AgentEvent:
        return events.AgentEvent(
            ts=datetime.now(UTC),
            org=org,
            namespace="ns",
            agent="a",
            user_id="u",
            session_id="s",
            operation="memory.set",
            request_id="r",
            latency_ms=3,
            success=False,
            error_code="WRONG_CELL",
            memory_key="k",
            args={"memory_key": "k"},
            kind=kind,
        )

    other = events.for_this_cell(_event("beta"))
    assert (other.org, other.namespace, other.agent, other.user_id, other.session_id) == (
        "-",
        "-",
        "-",
        "-",
        "-",
    )
    assert other.memory_key == "" and other.args == {}
    assert other.subject == "" and other.consumer == ""
    assert (other.operation, other.error_code, other.latency_ms) == ("memory.set", "WRONG_CELL", 3)
    assert events.for_this_cell(_event("held")).org == "held"
    # A worker's pass runs on the cell's own stores: its rows keep their org.
    assert events.for_this_cell(_event("beta", kind="worker")).org == "beta"
    monkeypatch.setattr(settings, "cell", "")
    assert events.for_this_cell(_event("beta")).org == "beta"


# Every op input field other than `org` that names an org, and how it is checked.
ORG_FIELDS = {
    "memory.copy_to.from_org": "the source row's scope through check_authorized (row_in_scope)",
    "memory.cross_promote.from_org": "the source row's scope through check_authorized (row_in_scope)",
    "procedure.fork.from_org": "the source row's scope through check_authorized (row_in_scope)",
    "instance.export.orgs": "a platform admin's; handle_export refuses an org is_held denies",
    "org.update.add_org_admin": "a subject, not an org: the field's name says what it adds",
    "org.update.remove_org_admin": "a subject, not an org: the field's name says what it removes",
    "usage.month.orgs": "a platform admin's (require_platform_admin); reads this cell's meter "
    "rows alone, so an org with none here answers an empty month",
}


def test_every_org_like_op_field_is_declared() -> None:
    from server.operations.registry import ALL_OPERATIONS

    found = {
        f"{op.name}.{name}"
        for op in ALL_OPERATIONS
        for name in op.input_model.model_fields
        if "org" in name and name != "org"
    }
    assert found == set(ORG_FIELDS), (
        f"declare how these org fields are checked: {found ^ set(ORG_FIELDS)}"
    )


def test_over_mcp_another_cells_org_is_a_tool_error_not_a_lost_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    async def _wrong(*_a: Any, **_k: Any) -> None:
        raise errors.WrongCellError("beta", cell="us-1")

    monkeypatch.setattr(mcp_call.gates, "authorize", _wrong)
    monkeypatch.setattr(mcp_call, "_emit_refused", lambda *_a, **_k: None)
    op = OPERATIONS_BY_NAME["memory.get"]
    obj = op.input_model.model_validate(
        {"org": "beta", "namespace": "ns", "agent": "a", "memory_key": "k"}
    )
    answer = asyncio.run(mcp_call._authorize_call(7, op, obj, {}, _auth("beta"), "req-1"))
    assert isinstance(answer, dict) and answer["id"] == 7
    assert answer["result"]["isError"] is True
    assert "WRONG_CELL" in str(answer["result"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "header", [None, b"Basic Zm9vOmJhcg==", b"Bearer", b"garbage", b"Bearer x"]
)
async def test_on_a_token_route_a_bearer_that_does_not_verify_passes_to_the_route(
    monkeypatch: pytest.MonkeyPatch, header: bytes | None
) -> None:
    """The middleware checks nothing for a request it cannot attribute: no header, a
    malformed one, or a token that does not verify. The route answers it (401)."""
    from server.auth import jwt as jwt_mod
    from server.transport import tenancy_gate

    def _refuse(_token: str, *, secret: str | None = None) -> AuthInfo:
        raise jwt_mod.TokenError("signature does not verify")

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(jwt_mod, "verify_token", _refuse)
    never = AsyncMock(side_effect=AssertionError("checked"))
    monkeypatch.setattr(tenancy, "ensure_held", never)
    path = "/v1/me/sharing-summary"
    assert tenancy_gate.acts_in_token_org(path)
    app = AsyncMock()
    headers = [] if header is None else [(b"authorization", header)]
    scope = {"type": "http", "method": "GET", "path": path, "headers": headers}
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), AsyncMock())
    app.assert_awaited_once()
    never.assert_not_called()


def test_a_platform_admin_never_places_even_its_own_org(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    with pytest.raises(errors.WrongCellError):
        asyncio.run(tenancy.ensure_held("beta", _auth("beta", Role.PLATFORM_ADMIN)))
    assert calls == [] and cell_pg.writes == []


def test_a_winner_elsewhere_is_remembered(cell_pg: _PG, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _router(monkeypatch, {"cell": "us-1", "deployment_id": "dep-us-1"})
    for _ in range(3):
        with pytest.raises(errors.WrongCellError, match="us-1"):
            asyncio.run(tenancy.ensure_held("beta", _auth("beta")))
    assert len(calls) == 1


def test_this_cells_name_under_another_deployment_answers_503(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    _router(monkeypatch, {"cell": "eu-1", "deployment_id": "someone-else"})
    with pytest.raises(errors.BackendUnavailableError, match="another deployment id"):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == []


def test_a_validation_refusal_writes_no_code_trace_for_an_org_the_cell_does_not_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.app import common

    traced: list[str] = []
    monkeypatch.setattr(common, "schedule_code_trace", lambda **kw: traced.append(kw["org"]))
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", {"held"})
    for org in ("beta", "held"):
        common.schedule_code_trace_validation_failure(
            "code.search",
            {"org": org, "namespace": "ns", "query": "q"},
            [{"loc": ["x"]}],
            {"org": org, "namespace": "ns", "agent": "-", "user_id": "-", "session_id": "-"},
        )
    assert traced == ["held"]


@pytest.mark.parametrize(
    "principal,held,provisions",
    [
        (("beta", Role.PLATFORM_ADMIN), set(), False),  # another org, not held here
        (("beta", Role.PLATFORM_ADMIN), {"beta"}, True),  # another org, held here
        (("acme", Role.WRITER), set(), True),  # the call's own org
    ],
)
def test_the_gate_provisions_a_personal_namespace_only_in_a_held_org(
    monkeypatch: pytest.MonkeyPatch, principal: tuple, held: set[str], provisions: bool
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import gates

    provisioned: list[str] = []

    async def _nothing(*_a: Any, **_k: Any) -> None:
        return None

    async def _provision(*, org: str, **_k: Any) -> None:
        provisioned.append(org)

    async def _is_held(org: str) -> bool:
        return org in held

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "ensure_held", _nothing)
    monkeypatch.setattr(tenancy, "is_held", _is_held)
    monkeypatch.setattr("server.auth.authz.check_acted_for", _nothing)
    monkeypatch.setattr(
        "server.auth.personal_namespace.ensure_personal_namespace_cached", _provision
    )
    monkeypatch.setattr("server.code.app.member_writes.authorize_op", _nothing)
    monkeypatch.setattr(gates, "admitted", _nothing)
    op = OPERATIONS_BY_NAME["memory.set"]
    target = gates.Target(org="acme", namespace="ns", named_namespace="ns", register_namespace="ns")
    asyncio.run(gates.authorize(op, _auth(*principal), target, transport="http"))
    assert provisioned == ([principal[0]] if provisions else [])


def test_is_held_reads_the_row_on_a_miss_and_places_nothing(cell_pg: _PG) -> None:
    assert asyncio.run(tenancy.is_held("held")) is True
    assert asyncio.run(tenancy.is_held("new")) is False
    cell_pg.down = True
    assert asyncio.run(tenancy.is_held("held")) is True  # remembered
    assert asyncio.run(tenancy.is_held("other")) is False  # unread: not held
    assert cell_pg.writes == []


@pytest.mark.asyncio
async def test_a_platform_admin_of_an_org_held_elsewhere_reaches_org_free_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(
        "server.auth.jwt.verify_token", lambda _t: _auth("ops", Role.PLATFORM_ADMIN)
    )

    async def _never(org: Any, auth: Any) -> None:
        raise errors.WrongCellError(str(org))

    monkeypatch.setattr(tenancy, "ensure_held", _never)
    headers = [(b"authorization", b"Bearer x")]
    for path in ("/v1/admin/workers.status", "/v1/admin/token.mint", "/v1/whoami"):
        app = AsyncMock()
        scope = {"type": "http", "method": "POST", "path": path, "headers": headers}
        await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), AsyncMock())
        app.assert_awaited_once()


@pytest.mark.parametrize("mode", ["recording", "enforced"])
@pytest.mark.parametrize("org", ["new", "held", "placed-elsewhere"])
def test_a_token_of_another_org_is_refused_first_and_records_and_learns_nothing(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str, org: str
) -> None:
    cell_pg.mode = mode
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    with pytest.raises(PermissionError) as raised:
        asyncio.run(tenancy.ensure_held(org, _auth("acme")))
    # The same answer whether this cell holds the org, does not, or knows where it is.
    assert "us-1" not in str(raised.value) and not isinstance(raised.value, errors.WrongCellError)
    assert calls == [] and cell_pg.writes == []


@pytest.mark.asyncio
async def test_the_middleware_answers_503_while_it_cannot_judge_the_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import jwt
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")

    def _unavailable(_t: str, *, secret: str | None = None) -> None:
        raise jwt.KeyringUnavailable("the signing keyring is not loaded yet")

    monkeypatch.setattr("server.auth.jwt.verify_token", _unavailable)
    app, send = AsyncMock(), AsyncMock()
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v1/me/sharing-summary",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
    app.assert_not_awaited()
    start, body = send.await_args_list[0].args[0], send.await_args_list[1].args[0]
    assert start["status"] == 503 and (b"retry-after", b"5") in start["headers"]
    # The error's kind reaches the caller; its text only the log.
    assert b"KeyringUnavailable" in body["body"]
    assert b"not loaded yet" not in body["body"]


def test_an_mcp_batch_keeps_its_answers_when_one_entry_names_another_cells_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Through the endpoint, so the pre-dispatch namespace screen runs too."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.auth.jwt import mint_token
    from server.transport import mcp as mcp_mod

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    monkeypatch.setattr(settings, "oauth_enabled", False)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(cell, "gate_reason", lambda: "")

    async def _held(org: Any, auth: Any) -> None:
        if org == "beta":
            raise errors.WrongCellError("beta", cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    app = FastAPI()
    mcp_mod.attach(app)
    client = TestClient(app, raise_server_exceptions=False)
    token = mint_token(
        subject="alice@beta", org="beta", namespaces=["ns"], roles=["writer"], ttl_seconds=300
    )
    batch = [
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "loom_memory_get",
                "arguments": {"org": "beta", "namespace": "ns", "memory_key": "k"},
            },
        },
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
    ]
    r = client.post("/mcp", json=batch, headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200, r.text
    frames = {f["id"]: f for f in r.json()}
    assert set(frames) == {1, 2}
    assert frames[1]["result"]["isError"] is True
    assert frames[1]["result"]["structuredContent"]["code"] == "WRONG_CELL"
    assert "error" not in frames[2]


def test_an_mcp_call_without_a_namespace_from_another_cells_org_answers_wrong_cell(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The caller's defaults live in its own org: on a cell that does not hold it, the
    call answers WRONG_CELL, not a validation failure for the missing namespace."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from server.auth.jwt import mint_token
    from server.transport import mcp as mcp_mod

    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(settings, "identity_provider", "")
    monkeypatch.setattr(settings, "mcp_auth_mode", "required")
    monkeypatch.setattr(settings, "oauth_enabled", False)
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(cell, "gate_reason", lambda: "")
    held: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        held.append(str(org))
        if org == "beta":
            raise errors.WrongCellError("beta", cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    app = FastAPI()
    mcp_mod.attach(app)
    client = TestClient(app, raise_server_exceptions=False)
    token = mint_token(
        subject="alice@beta", org="beta", namespaces=["ns"], roles=["writer"], ttl_seconds=300
    )
    call = {
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {"name": "loom_memory_set", "arguments": {"memory_key": "k", "value": "v"}},
    }
    r = client.post("/mcp", json=call, headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200, r.text
    result = r.json()["result"]
    assert result["isError"] is True
    assert result["structuredContent"]["code"] == "WRONG_CELL"
    assert held[0] == "beta"


def test_the_mcp_pre_check_uses_the_org_the_gate_would_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A code.* call naming no org acts in the code plane's org: a platform admin of
    an org held elsewhere is not refused by its token's org there."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "code_org", "acme")
    checked: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        checked.append(str(org))
        raise errors.WrongCellError(str(org), cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    admin = _auth("beta", Role.PLATFORM_ADMIN)
    code = OPERATIONS_BY_NAME["code.search"]
    assert asyncio.run(mcp_call._another_cells_org(1, code, {"query": "q"}, admin)) is None
    assert checked == []
    # A memory call naming no org acts in the token's own org: checked here.
    memory = OPERATIONS_BY_NAME["memory.set"]
    answer = asyncio.run(mcp_call._another_cells_org(2, memory, {"memory_key": "k"}, _auth("beta")))
    assert answer is not None and answer["result"]["isError"] is True
    assert checked == ["beta"]


def test_an_mcp_call_for_a_token_org_past_the_limit_is_the_callers_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tool error, ledgered as the caller's refusal, never against the server."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "cell", "eu-1")
    ledgered: list[str] = []

    async def _long(org: Any, auth: Any) -> None:
        raise errors.ValidationError(cell.org_name_refusal("a" * (cell.ORG_MAX_BYTES + 1)))

    monkeypatch.setattr(tenancy, "ensure_held", _long)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda *_a, **k: ledgered.append(f"{k['error_code']}:{k.get('server_fault', False)}"),
    )
    op = OPERATIONS_BY_NAME["memory.set"]
    answer = asyncio.run(mcp_call._another_cells_org(1, op, {"memory_key": "k"}, _auth("beta")))
    assert answer is not None and answer["result"]["isError"] is True
    assert "longer than the" in str(answer["result"])
    assert ledgered == ["VALIDATION_FAILED:False"]


def test_a_503_from_the_mcp_pre_check_is_ledgered_and_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "cell", "eu-1")
    ledgered: list[str] = []

    async def _down(org: Any, auth: Any) -> None:
        raise errors.BackendUnavailableError("router down", operation="placement")

    monkeypatch.setattr(tenancy, "ensure_held", _down)
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda *_a, **k: ledgered.append(f"{k['error_code']}:{k.get('server_fault')}"),
    )
    op = OPERATIONS_BY_NAME["memory.set"]
    with pytest.raises(errors.BackendUnavailableError):
        asyncio.run(mcp_call._another_cells_org(1, op, {"memory_key": "k"}, _auth("beta")))
    assert ledgered == ["BACKEND_UNAVAILABLE:True"]


@pytest.mark.asyncio
async def test_an_org_wide_token_on_the_callers_own_routes_is_checked_in_its_fallback_org(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "self_signup_org", "signups")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("*"))
    checked: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        checked.append(str(org))
        raise errors.WrongCellError(str(org))

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    app, send = AsyncMock(), AsyncMock()
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/v1/me/set-default-namespace",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
    app.assert_not_awaited()
    assert checked == ["signups"]


def test_the_mcp_pre_checks_refusal_row_names_no_tenant(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.observability import events, ledger
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(tenancy, "_held", set())
    rows: list[events.AgentEvent] = []

    class _Emitter:
        def emit(self, event: events.AgentEvent) -> None:
            rows.append(event)

    monkeypatch.setattr(ledger, "get_emitter", lambda: _Emitter())
    monkeypatch.setattr(ledger, "_event_hold", None)

    async def _wrong(org: Any, auth: Any) -> None:
        raise errors.WrongCellError(str(org), cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _wrong)
    op = OPERATIONS_BY_NAME["memory.set"]
    token = _auth("beta")
    args = {"memory_key": "k", "value": "v", "agent": "a1"}
    assert asyncio.run(mcp_call._another_cells_org(1, op, args, token)) is not None
    (row,) = rows
    assert (row.org, row.namespace, row.agent, row.subject, row.args) == ("-", "-", "-", "", {})
    assert row.error_code == "WRONG_CELL"


@pytest.mark.parametrize(
    ("mode", "org"),
    [("enforced", "placed-elsewhere"), ("enforced", "new"), ("recording", "new")],
)
def test_the_mcp_pre_check_refuses_a_subject_the_gate_refuses_before_the_cells_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str, org: str
) -> None:
    """A token whose subject the gate refuses (revoked, deprovisioned) gets the gate's
    refusal over MCP, as over HTTP: it learns nothing of where its org is placed, and
    places or records nothing for it."""
    from server.auth import authz
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    cell_pg.mode = mode
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    ledgered: list[str] = []

    async def _refused(auth: Any, org: Any) -> None:
        raise authz.ActedForRefused("the subject is deprovisioned")

    monkeypatch.setattr(authz, "check_acted_for", _refused)
    monkeypatch.setattr(
        mcp_call, "emit_token_refusal", lambda *_a, **k: ledgered.append(k["error_code"])
    )
    op = OPERATIONS_BY_NAME["memory.set"]
    answer = asyncio.run(mcp_call._another_cells_org(1, op, {"memory_key": "k"}, _auth(org)))
    assert answer is not None
    result = answer["result"]
    assert result["isError"] is True
    assert result["structuredContent"]["code"] == "AUTH_INSUFFICIENT"
    assert "us-1" not in str(result)
    assert calls == [] and cell_pg.writes == [] and ledgered == ["AUTH_INSUFFICIENT"]


def _pre_check_rows(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, bool]]:
    """The refusal rows `_another_cells_org` writes, as (code, org, server fault). The
    sign-up org is `placed-elsewhere`, which `us-1` holds."""
    from server.auth import authz
    from server.transport import mcp_call

    monkeypatch.setattr(settings, "self_signup_org", "placed-elsewhere")
    tenancy._elsewhere.put("placed-elsewhere", "us-1")
    authz._ENDED.clear()
    rows: list[tuple[str, str, bool]] = []
    monkeypatch.setattr(
        mcp_call,
        "emit_token_refusal",
        lambda *_a, **k: rows.append((k["error_code"], k["org"], k.get("server_fault", False))),
    )
    return rows


def _pre_check(
    token: AuthInfo, args: dict[str, Any], op_name: str = "memory.set"
) -> dict[str, Any] | None:
    """`_another_cells_org`'s answer to a call of the op named `op_name`."""
    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call

    op = OPERATIONS_BY_NAME[op_name]
    return asyncio.run(mcp_call._another_cells_org(1, op, args, token))


def _scim_users(monkeypatch: pytest.MonkeyPatch, answer: Any) -> Any:
    """The real SCIM deactivation read over a fake `loom.scim_users` answering `answer`."""
    from tests.unit.ch_fake import RecordingCH

    monkeypatch.setattr(scim, "deactivated", _SCIM_DEACTIVATED)
    return RecordingCH().on("FROM loom.scim_users", answer).install(monkeypatch, "server.auth.scim")


def _person(org: str) -> AuthInfo:
    """A token whose subject is an email, which the SCIM deactivation read checks."""
    from dataclasses import replace

    return replace(_auth(org), subject="alice@example.com")


def test_the_mcp_pre_check_checks_an_org_wide_tokens_sign_up_org(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An org-wide token's call naming no org acts in the sign-up org its defaults fill in,
    so on a cell that does not hold that org it answers WRONG_CELL before the defaults are
    read, on every toolset, as the middleware answers on the routes that fall back to it
    (both check that org with no principal). So does one naming the sign-up org; a call
    naming another org is the gate's."""
    rows = _pre_check_rows(monkeypatch)
    for args in ({"memory_key": "k"}, {"memory_key": "k", "org": "placed-elsewhere"}):
        answer = _pre_check(_auth("*"), args)
        assert answer is not None
        assert answer["result"]["structuredContent"]["code"] == "WRONG_CELL"
        assert "us-1" in str(answer)
    assert rows == [("WRONG_CELL", "placed-elsewhere", False)] * 2
    assert _pre_check(_auth("*"), {"memory_key": "k", "org": "held"}) is None
    assert len(rows) == 2


def test_the_mcp_pre_check_of_a_sign_up_org_configured_here_is_a_503(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sign-up org is checked with no principal, as the middleware checks it: one this
    cell is configured for and has not placed yet answers the retryable 503, counted
    against the server, not WRONG_CELL."""
    rows = _pre_check_rows(monkeypatch)
    monkeypatch.setattr(settings, "self_signup_org", "sign-up")
    monkeypatch.setattr(cell, "mine", lambda: {"configured_orgs": ["sign-up"]})
    with pytest.raises(errors.BackendUnavailableError) as raised:
        _pre_check(_auth("*"), {"memory_key": "k"})
    assert "not placed yet" in str(raised.value)
    assert rows == [(raised.value.code, "sign-up", True)]


@pytest.mark.parametrize("token_org", ["placed-elsewhere", "*"])
def test_the_mcp_pre_check_checks_the_org_a_tracker_call_acts_in(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, token_org: str
) -> None:
    """A tracker call naming no org acts in the tracker org, as over HTTP
    (`gates.org_for_op`): no default fills in the caller's, so the caller's org, placed in
    another cell, is not checked for it. A call naming the caller's org is."""
    monkeypatch.setattr(settings, "tracker_org", "held")
    rows = _pre_check_rows(monkeypatch)
    args = {"namespace": "tracker-held", "numbers": [1]}
    assert _pre_check(_auth(token_org), args, "tracker.item") is None
    assert rows == []
    answer = _pre_check(_auth(token_org), {**args, "org": "placed-elsewhere"}, "tracker.item")
    assert answer is not None
    assert answer["result"]["structuredContent"]["code"] == "WRONG_CELL"
    assert "us-1" in str(answer)
    assert rows == [("WRONG_CELL", "placed-elsewhere", False)]


@pytest.mark.parametrize("args", [{}, {"org": "o"}])
def test_the_mcp_pre_check_checks_the_org_the_tracker_handler_gets(
    monkeypatch: pytest.MonkeyPatch, args: dict[str, Any]
) -> None:
    """Over `_call_tool`, the org the pre-check resolves (and checks when it is the
    caller's own) is the one the handler runs in: the tracker org for a call naming
    none."""
    import dataclasses

    from server.operations.registry import OPERATIONS_BY_NAME
    from server.transport import mcp_call
    from tests.unit.ch_fake import RecordingCH

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "tracker_org", "acme")
    monkeypatch.setattr(settings, "auth_required", True)
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(tenancy, "_held", {"o", "acme"})
    RecordingCH(strict=False).install(monkeypatch)
    checked: list[str | None] = []
    acting_org = mcp_call.acting_org

    def _acting(*a: Any) -> str | None:
        checked.append(acting_org(*a))
        return checked[-1]

    monkeypatch.setattr(mcp_call, "acting_org", _acting)
    op = OPERATIONS_BY_NAME["tracker.item"]
    ran: list[str] = []

    async def _handler(inp: Any) -> Any:
        ran.append(inp.org)
        return op.output_model(items=[], unknown=[])

    monkeypatch.setitem(
        mcp_call.TOOLS_BY_NAME, op.mcp_tool_name, dataclasses.replace(op, handler=_handler)
    )
    admin = _auth("o", Role.PLATFORM_ADMIN)
    arguments = {"namespace": "tracker-acme", "numbers": [1], **args}
    params = {"name": op.mcp_tool_name, "arguments": arguments}
    result = asyncio.run(mcp_call._call_tool(1, params, admin, None, "", "tracker"))["result"]
    assert result["isError"] is False, result
    assert ran == checked == [args.get("org", "acme")]


@pytest.mark.parametrize("token_org", ["placed-elsewhere", "*"])
def test_the_mcp_pre_check_refuses_a_scim_deactivated_subject_before_the_cells_check(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, token_org: str
) -> None:
    """The acted-for check as it runs: SCIM deactivated the subject, and another cell holds
    the org the call acts in (the token's own, or an org-wide token's sign-up org). The
    answer is the gate's refusal, which names no cell."""
    ch = _scim_users(monkeypatch, [{"x": 1}])
    rows = _pre_check_rows(monkeypatch)
    answer = _pre_check(_person(token_org), {"memory_key": "k"})
    assert ch.statements("FROM loom.scim_users")
    assert answer is not None
    assert answer["result"]["structuredContent"]["code"] == "AUTH_INSUFFICIENT"
    assert "us-1" not in str(answer)
    assert rows == [("AUTH_INSUFFICIENT", "placed-elsewhere", False)]


def test_the_mcp_pre_check_refuses_a_tracker_call_with_the_role_refusal(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A tracker call refused by the acted-for check gets the role refusal's code, with no
    index reason or namespace and nothing of the cell, ledgered as the caller's failure."""
    _scim_users(monkeypatch, [{"x": 1}])
    rows = _pre_check_rows(monkeypatch)
    args = {"namespace": "tracker-acme", "numbers": [1]}
    answer = _pre_check(_person("placed-elsewhere"), args, "tracker.item")
    assert answer is not None
    body = answer["result"]["structuredContent"]
    assert body["code"] == "AUTH_INSUFFICIENT"
    assert "reason" not in body and "namespace" not in body
    assert "us-1" not in str(answer)
    assert rows == [("AUTH_INSUFFICIENT", "placed-elsewhere", False)]


def test_the_mcp_pre_check_raises_the_acted_for_checks_503(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A SCIM read that fails is the server's: raised as a 503 and counted against it,
    never answered with the cell check's WRONG_CELL."""

    def _down(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        raise ConnectionError("clickhouse is down")

    _scim_users(monkeypatch, _down)
    rows = _pre_check_rows(monkeypatch)
    with pytest.raises(errors.BackendUnavailableError) as raised:
        _pre_check(_person("placed-elsewhere"), {"memory_key": "k"})
    assert "us-1" not in str(raised.value)
    assert rows == [(raised.value.code, "placed-elsewhere", True)]


@pytest.mark.asyncio
async def test_on_a_scim_route_the_middleware_answers_an_rfc_7644_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(
        "server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("beta", Role.ORG_ADMIN)
    )

    async def _wrong(org: Any, auth: Any) -> None:
        raise errors.WrongCellError(str(org), cell="us-1")

    monkeypatch.setattr(tenancy, "ensure_held", _wrong)
    app, send = AsyncMock(), AsyncMock()
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/scim/v2/Groups",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
    start, body = send.await_args_list[0].args[0], send.await_args_list[1].args[0]
    assert start["status"] == 409
    assert (b"content-type", b"application/scim+json") in start["headers"]
    error = json.loads(body["body"])
    assert error["schemas"] == ["urn:ietf:params:scim:api:messages:2.0:Error"]
    assert error["status"] == "409" and isinstance(error["detail"], str)
    assert "WRONG_CELL" in error["detail"]


def test_wrong_cell_names_the_cell_to_call_only_when_it_knows_one() -> None:
    assert "Call that cell" in errors.WrongCellError("beta", cell="us-1").message
    unplaced = errors.WrongCellError("beta").message
    assert "Call that cell" not in unplaced and "token of that org" in unplaced


@pytest.mark.asyncio
@pytest.mark.parametrize("token_org", ["", "*"])
async def test_an_org_less_or_org_wide_token_on_the_callers_routes_is_served_in_its_sign_up_org(
    monkeypatch: pytest.MonkeyPatch, token_org: str
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr(settings, "self_signup_org", "signups")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth(token_org))
    seen: list[tuple[str, Any]] = []

    async def _held(org: Any, auth: Any) -> None:
        seen.append((str(org), auth))

    monkeypatch.setattr(tenancy, "ensure_held", _held)
    app = AsyncMock()
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v1/me/sharing-summary",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), AsyncMock())
    app.assert_awaited_once()
    assert seen == [("signups", None)]  # no principal: recorded or refused, never placed


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["enforced", "recording"])
async def test_an_org_wide_tokens_sign_up_org_is_recorded_or_refused_never_placed(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """End to end through the real check: the sign-up org a route falls back to."""
    from server.transport import tenancy_gate

    cell_pg.mode = mode
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    monkeypatch.setattr(settings, "self_signup_org", "signups")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("*"))
    app, send = AsyncMock(), AsyncMock()
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v1/me/sharing-summary",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
    assert calls == []  # never placed
    if mode == "recording":
        app.assert_awaited_once()
        assert cell_pg.writes == ["signups"]
    else:
        app.assert_not_awaited()
        start = send.await_args_list[0].args[0]
        assert start["status"] == 409
        assert (b"link", errors.error_help_link("WRONG_CELL").encode()) in start["headers"]
        assert cell_pg.writes == []


@pytest.mark.asyncio
async def test_the_service_account_routes_act_in_the_tokens_own_org(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """They do not fall back to the sign-up org: an org-wide token's `*` names none."""
    from server.transport import tenancy_gate

    cell_pg.down = True  # nothing is read for `*`
    monkeypatch.setattr(settings, "self_signup_org", "signups")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("*"))
    for path in ("/v1/me/service_accounts", "/v1/me/service_accounts.create"):
        app = AsyncMock()
        scope = {
            "type": "http",
            "method": "POST",
            "path": path,
            "headers": [(b"authorization", b"Bearer x")],
        }
        await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), AsyncMock())
        app.assert_awaited_once()
    assert cell_pg.writes == []


@pytest.mark.asyncio
async def test_the_middlewares_503_carries_the_errors_own_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.transport import tenancy_gate

    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr("server.auth.jwt.verify_token", lambda _t, *, secret=None: _auth("acme"))

    async def _down(org: Any, auth: Any) -> None:
        raise errors.BackendUnavailableError("router down", operation="placement")

    monkeypatch.setattr(tenancy, "ensure_held", _down)
    send = AsyncMock()
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/v1/me/sharing-summary",
        "headers": [(b"authorization", b"Bearer x")],
    }
    await tenancy_gate.TenancyMiddleware(AsyncMock())(scope, AsyncMock(), send)
    detail = json.loads(send.await_args_list[1].args[0]["body"])["detail"]
    assert detail["code"] == "BACKEND_UNAVAILABLE"
    assert detail["retry_after_s"] == 1 and detail["operation"] == "placement"


def test_a_configured_org_with_no_principal_answers_503_until_attach_places_it(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """JIT and self-signup act with no principal: their configured org, not held yet in
    `enforced`, is placed at attach, so they answer 503 (retry), never WRONG_CELL."""
    cell_pg.mode = "enforced"
    monkeypatch.setattr(settings, "oidc_jit_org", "acme-jit")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    with pytest.raises(errors.BackendUnavailableError, match="not placed yet"):
        asyncio.run(tenancy.ensure_held("acme-jit", None))
    # An org no configuration names still answers WRONG_CELL with no principal.
    with pytest.raises(errors.WrongCellError):
        asyncio.run(tenancy.ensure_held("someone-else", None))
    assert calls == [] and cell_pg.writes == []


def test_jit_writes_no_account_in_an_org_the_cell_does_not_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.auth import jit, self_signup

    written: list[str] = []

    async def _none(*_a: Any, **_k: Any) -> Any:
        return []

    async def _free(*_a: Any, **_k: Any) -> tuple[Any, str]:
        return jit.Name.FREE, "alice"

    async def _provision(**kw: Any) -> None:
        written.append(kw["org"])

    monkeypatch.setattr(jit, "accounts_naming", _none)
    monkeypatch.setattr(jit, "free_name", _free)
    monkeypatch.setattr(self_signup, "provision_account", _provision)
    monkeypatch.setattr(
        tenancy,
        "ensure_held",
        AsyncMock(side_effect=errors.BackendUnavailableError("placed at attach")),
    )
    with pytest.raises(errors.BackendUnavailableError):
        asyncio.run(
            jit._provision_jit(
                "acme-jit",
                "alice@acme.test",
                "alice",
                tags=[jit.JIT_TAG],
                connection_org="",
                platform_org="",
                hd="",
            )
        )
    assert written == []


def test_a_router_credential_of_another_form_is_refused_at_boot() -> None:
    """The directory keeps only the credential's SHA-256, so a guessable one is refused:
    it is `lcr_` and 128 lowercase hex characters, or unset."""
    from pydantic import ValidationError

    from server.settings import Settings

    for token in ("", "lcr_" + "0a" * 64):
        assert Settings(_env_file=None, cell_router_token=token).cell_router_token == token  # type: ignore[call-arg]
    for token in ("t" * 40, "lcr_" + "0" * 64, "lcr_" + "A" * 128, "lsc_" + "0" * 128):
        with pytest.raises(ValidationError, match="cell_router_token"):
            Settings(_env_file=None, cell_router_token=token)  # type: ignore[call-arg]


def test_a_router_slower_than_the_timeout_is_cut_off(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """LOOM_CELL_ROUTER_TIMEOUT_S cuts off a router slower than it."""
    monkeypatch.setattr(settings, "cell_router_timeout_s", 0.2)

    async def _slow(_request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(5)
        return httpx.Response(200, json={"cell": "eu-1", "deployment_id": "dep-eu-1"})

    real = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(_slow), **kw)
    )
    started = time.monotonic()
    with pytest.raises(errors.BackendUnavailableError, match="did not answer"):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert time.monotonic() - started < 2
    assert cell_pg.writes == []


def test_requests_arriving_together_for_a_new_org_share_one_router_call(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []

    async def _answer(_request: httpx.Request) -> httpx.Response:
        calls.append("place")
        await asyncio.sleep(0.05)
        return httpx.Response(200, json={"cell": "eu-1", "deployment_id": "dep-eu-1"})

    real = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(_answer), **kw)
    )

    async def _burst() -> None:
        await asyncio.gather(*(tenancy.ensure_held("new", _auth("new")) for _ in range(5)))

    asyncio.run(_burst())
    assert calls == ["place"]
    assert "new" in cell_pg.held and tenancy._placing == {}


def test_an_org_not_held_is_read_once_per_cache_window(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads: list[str] = []
    real = cell_pg.fetchval

    async def _counted(sql: str, org: str) -> Any:
        reads.append(org)
        return await real(sql, org)

    from server.core import pg

    monkeypatch.setattr(pg, "fetchval", _counted)
    assert [asyncio.run(tenancy.is_held("other")) for _ in range(3)] == [False] * 3
    assert reads == ["other"]
    real_now = time.monotonic
    monkeypatch.setattr(time, "monotonic", lambda: real_now() + settings.tenancy_mode_cache_s)
    assert asyncio.run(tenancy.is_held("other")) is False
    assert reads == ["other", "other"]


def _shared_router(monkeypatch: pytest.MonkeyPatch, calls: list[str], *, fail: bool) -> None:
    async def _answer(_request: httpx.Request) -> httpx.Response:
        calls.append("place")
        await asyncio.sleep(0.05)
        if fail:
            raise httpx.ConnectError("down")
        return httpx.Response(200, json={"cell": "eu-1", "deployment_id": "dep-eu-1"})

    real = httpx.AsyncClient
    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: real(transport=httpx.MockTransport(_answer), **kw)
    )


def test_a_request_cancelled_leaves_the_shared_placement_to_the_others(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []
    _shared_router(monkeypatch, calls, fail=False)

    async def _burst() -> list[Any]:
        waiters = [asyncio.create_task(tenancy.ensure_held("new", _auth("new"))) for _ in range(3)]
        await asyncio.sleep(0.01)
        waiters[0].cancel()
        return await asyncio.gather(*waiters, return_exceptions=True)

    results = asyncio.run(_burst())
    assert isinstance(results[0], asyncio.CancelledError) and results[1:] == [None, None]
    assert calls == ["place"] and "new" in cell_pg.held


def test_a_failed_placement_every_waiter_left_is_retrieved(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []
    _shared_router(monkeypatch, calls, fail=True)
    unhandled: list[dict] = []

    async def _all_leave() -> None:
        asyncio.get_running_loop().set_exception_handler(lambda _l, ctx: unhandled.append(ctx))
        waiters = [asyncio.create_task(tenancy.ensure_held("new", _auth("new"))) for _ in range(2)]
        await asyncio.sleep(0.01)
        for w in waiters:
            w.cancel()
        await asyncio.gather(*waiters, return_exceptions=True)
        await asyncio.sleep(0.1)  # the shared call fails with no one waiting
        gc.collect()

    asyncio.run(_all_leave())
    assert calls == ["place"] and tenancy._placing == {}
    assert unhandled == [] and cell_pg.writes == []


@pytest.mark.parametrize(
    "header,wait", [("60", 60), ("7", 7), (None, 1), ("soon", 1), ("0", 1), ("3600", 60)]
)
def test_a_router_refusal_passes_its_wait_to_the_client(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch, header: str | None, wait: int
) -> None:
    """A cell past its rate is told by the router when to retry; the request's 503
    carries that wait, so the client does not retry every second."""

    _router(monkeypatch, {"error": "rate"}, 503, {"Retry-After": header} if header else None)
    with pytest.raises(errors.BackendUnavailableError) as refused:
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert refused.value.extra["retry_after_s"] == wait
    assert cell_pg.writes == []


def test_a_recording_cell_the_directory_marks_serving_records_no_new_org(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restore to before attach's step 3 reads `recording` again; the directory says
    `serving`, so a new org answers 503 and nothing is written, while a held org serves."""
    cell_pg.mode = "recording"
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value="serving"))
    with pytest.raises(errors.BackendUnavailableError, match="attaching"):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == [] and "new" not in cell_pg.held
    asyncio.run(tenancy.ensure_held("held", _auth("held")))


def test_a_recording_cell_with_no_router_names_the_settings_it_lacks(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    cell_pg.mode = "recording"
    monkeypatch.setattr(cell_router, "directory_answer", AsyncMock(return_value="unknown"))
    monkeypatch.setattr(settings, "cell_router_token", "")
    with pytest.raises(errors.BackendUnavailableError, match="LOOM_CELL_ROUTER_TOKEN unset"):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert cell_pg.writes == []


def test_a_malformed_router_url_answers_a_placement_503_and_writes_nothing(
    cell_pg: _PG, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "cell_router_url", "https://router.test:notaport")
    calls = _router(monkeypatch, {"cell": "eu-1", "deployment_id": "dep-eu-1"})
    with pytest.raises(errors.BackendUnavailableError, match="did not answer"):
        asyncio.run(tenancy.ensure_held("new", _auth("new")))
    assert calls == [] and cell_pg.writes == []


@pytest.mark.parametrize("path", ["/v1/me/sharing-summary", "/scim/v2/Groups"])
async def test_the_middleware_keeps_acted_for_refusal_text_out_of_the_response(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, path: str
) -> None:
    import logging

    from server.transport import tenancy_gate

    private = "private-identity-store-detail"
    monkeypatch.setattr(settings, "cell", "eu-1")
    monkeypatch.setattr("server.auth.jwt.authenticate_token", AsyncMock(return_value=_auth("acme")))
    monkeypatch.setattr(
        "server.auth.authz.check_acted_for", AsyncMock(side_effect=PermissionError(private))
    )
    held = AsyncMock(side_effect=AssertionError("denied identity reached placement"))
    monkeypatch.setattr(tenancy, "ensure_held", held)
    app, send = AsyncMock(), AsyncMock()
    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "headers": [(b"authorization", b"Bearer x")],
    }
    with caplog.at_level(logging.INFO, logger="server.transport.tenancy_gate"):
        await tenancy_gate.TenancyMiddleware(app)(scope, AsyncMock(), send)
    app.assert_not_awaited()
    held.assert_not_awaited()
    start, body = send.await_args_list[0].args[0], send.await_args_list[1].args[0]
    assert start["status"] == 401
    assert private.encode() not in body["body"]
    assert b"AUTH_INVALID" in body["body"] and b"PermissionError" in body["body"]
    assert private in caplog.text


def test_past_its_cap_the_least_recently_placed_org_is_forgotten(monkeypatch) -> None:
    from server.core.errors import WrongCellError

    monkeypatch.setattr(tenancy._elsewhere, "_maxsize", 2)
    for org in ("a", "b", "c"):
        if org == "c":
            assert tenancy._elsewhere.get("a") == "us-1"  # a is now the most recent
        with pytest.raises(WrongCellError):
            tenancy._wrong_cell(org, "us-1")
    assert "a" in tenancy._elsewhere and "c" in tenancy._elsewhere
    assert "b" not in tenancy._elsewhere
