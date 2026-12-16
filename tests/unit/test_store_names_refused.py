"""No token reaches a code store (a namespace named `crs-<24 hex>`), with auth on or off, and
no org-wide scope, view or export lists one: the form is reserved as a mirror's is
(`test_mirror_names_refused.py`), by the same helpers. A build that writes stores comes after
this one (rolling upgrades, rule 68), so no namespace of the form exists to refuse yet."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import re
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest

from server.auth import authz
from server.auth import context as auth_context
from server.auth.context import resolve_org_scope, set_current_auth
from server.auth.jwt import AuthInfo
from server.core import naming
from server.core.errors import AuthInsufficientError, ValidationError
from server.core.paths import MIGRATIONS_DIR
from server.core.schema import migrate, prechecks
from server.erasure.api.erasure import ErasureExportInput, ErasureRequestInput
from server.erasure.app import handlers as erasure_handlers
from server.erasure.domain import scopes
from server.erasure.store import ledger as erasure_ledger
from server.identity.api.models import NamespaceRestoreInput, NamespaceSnapshotOutput
from server.identity.app import namespace_snapshot
from server.identity.app.namespace import refuse_unwritable_name
from server.insights.app import admin_routes
from server.insights.app.admin_models import AuditSummaryInput, EventsTailInput
from server.operations.base import Role
from server.operations.registry import OPERATIONS_BY_NAME
from server.transport import gates
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH
from tests.unit.clickhouse_local import ddl as local_ddl

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

STORE = "crs-0123456789abcdef01234567"
MIRROR = "acl-0123456789abcdef01234567"
NOT_STORES = [
    "crs-0123456789abcdef0123456",  # 23 digits
    "crs-0123456789abcdef012345678",  # 25
    "crs-0123456789ABCDEF01234567",  # upper case
    "crs-0123456789abcdef0123456g",
    "xcrs-0123456789abcdef01234567",  # 24 digits, but not at the start
    "crs-0123456789abcdef01234567-2",
    "crs",
    "team",
]
SERVER = Path(__file__).resolve().parents[2] / "server"


def _platform_admin() -> AuthInfo:
    return AuthInfo(
        subject="root",
        org="*",
        namespaces=("*",),
        roles=(Role.PLATFORM_ADMIN,),
        is_service_account=False,
    )


def _org_admin() -> AuthInfo:
    return AuthInfo(
        subject="alice",
        org="o",
        namespaces=("A",),
        roles=(Role.ORG_ADMIN,),
        is_service_account=False,
    )


@pytest.fixture(autouse=True)
def _no_auth() -> Any:
    set_current_auth(None)
    yield
    set_current_auth(None)


# --- the form, and the one helper that names both reserved forms --------------------


def test_only_crs_and_24_lowercase_hex_digits_is_a_store_name() -> None:
    assert naming.is_store_name(STORE)
    assert not any(naming.is_store_name(n) for n in [*NOT_STORES, MIRROR])
    assert not naming.is_mirror_name(STORE)


def test_the_reserved_form_is_exactly_the_two_forms() -> None:
    assert naming.is_reserved_name(STORE) and naming.is_reserved_name(MIRROR)
    candidates = [STORE, MIRROR, *NOT_STORES, "acl-short", "acl-0123456789abcdef01234567-2"]
    for name in candidates:
        assert naming.is_reserved_name(name) == (
            naming.is_store_name(name) or naming.is_mirror_name(name)
        ), name


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_sql_terms_leave_out_exactly_the_reserved_names() -> None:
    names = [STORE, MIRROR, *NOT_STORES]
    sql = "SELECT namespace FROM (SELECT arrayJoin({names:Array(String)}) AS namespace) WHERE "
    kept = await LocalCH().query_all(sql + naming.not_reserved_sql(), {"names": names})
    assert sorted(r["namespace"] for r in kept) == sorted(NOT_STORES)
    stores = await LocalCH().query_all(sql + naming.store_name_sql(), {"names": names})
    assert [r["namespace"] for r in stores] == [STORE]


def test_the_postgres_term_is_the_same_form() -> None:
    assert naming.NOT_RESERVED_PG == f"namespace !~ '^{naming._RESERVED_FORM}$'"
    assert re.fullmatch(naming._RESERVED_FORM, STORE) and re.fullmatch(
        naming._RESERVED_FORM, MIRROR
    )


# --- the gate (server/auth/authz.py, server/transport/gates.py) ----------------------


@pytest.mark.parametrize("auth", [None, _platform_admin()])
async def test_the_gate_admits_no_token_to_a_store(auth: AuthInfo | None) -> None:
    with pytest.raises(PermissionError, match="reserved for mirrors and code stores"):
        await authz.check_authorized(auth, Role.VIEWER, org="o", namespace=STORE)


async def test_the_listings_gate_admits_no_token_to_a_store() -> None:
    gate = authz.CachedGate(_platform_admin(), "o")
    assert not await gate.admits(STORE, Role.VIEWER)


async def test_an_id_addressed_check_opens_no_store_with_auth_off() -> None:
    assert await authz.row_reach("o", STORE) is False
    assert await authz.row_in_scope("o", STORE) is False


async def test_a_platform_admin_reads_no_store_as_a_repository() -> None:
    assert not authz._platform_repository_read(_platform_admin(), Role.VIEWER, "o", STORE)


async def test_a_call_naming_a_store_is_refused_before_the_auth_off_return() -> None:
    op = OPERATIONS_BY_NAME["knowledge.search"]
    target = gates.authz_target(op, org="o", namespace=STORE, auth=None)
    with pytest.raises(PermissionError):
        await gates.authorize(op, None, target, transport="http")


async def test_a_call_that_would_register_a_store_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # An op that skips the namespace check and names none registers its plane's default.
    op = dataclasses.replace(OPERATIONS_BY_NAME["knowledge.search"], skip_namespace_authz=True)
    monkeypatch.setattr(gates, "_plane_default", lambda op, org: STORE)
    target = gates.authz_target(op, org="o", namespace=None, auth=None)
    with pytest.raises(PermissionError):
        await gates.authorize(op, None, target, transport="http")


async def test_a_call_naming_a_store_is_refused_before_anything_else_with_auth_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reached: list[str] = []

    async def _held(org: Any, auth: Any) -> None:
        reached.append("tenancy")

    monkeypatch.setattr("server.auth.tenancy.ensure_held", _held)
    op = OPERATIONS_BY_NAME["knowledge.search"]
    target = gates.authz_target(op, org="o", namespace=STORE, auth=_platform_admin())
    with pytest.raises(PermissionError):
        await gates.authorize(op, _platform_admin(), target, transport="http")
    assert reached == []


# --- org-wide scopes (server/auth/context.py) ----------------------------------------


async def test_an_org_wide_scope_with_auth_off_leaves_out_the_stores() -> None:
    scope = await resolve_org_scope("o")
    assert scope.accessible and scope.where == f" AND {naming.not_reserved_sql()}"


async def test_a_platform_admin_s_org_wide_scope_leaves_out_the_stores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _none(org: str) -> list[str]:
        return []

    monkeypatch.setattr(auth_context, "restricted_namespaces_hidden_from", _none)
    set_current_auth(_platform_admin())
    assert naming.not_reserved_sql() in (await resolve_org_scope("o")).where


@pytest.mark.parametrize("postgres", [False, True])
async def test_the_namespaces_listed_with_auth_off_leave_out_a_store(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """A ClickHouse-only deployment reads alice's grants on each request, the Postgres mode
    from her grant map: neither lists the store."""
    from server.core import grant_cache, pg

    async def _granted(org: str, subjects: Any) -> set[str]:
        assert not postgres, "the Postgres mode reads no grant of its own"
        return {"team", STORE}

    async def _read(org: str, subject: str) -> grant_cache.GrantMap:
        ranks = {"team": 1, STORE: 1} if (org, subject) == ("o", "alice") else {}
        return grant_cache.GrantMap(ranks=ranks)

    async def _aliases(org: str, subject: str) -> list[str]:
        return [subject]

    async def _no_creator(org: str, subject: str) -> None:
        return None

    monkeypatch.setattr(auth_context, "_granted_namespaces", _granted)
    monkeypatch.setattr("server.auth.aliases.subject_aliases", _aliases)
    monkeypatch.setattr("server.auth.service_accounts.inheriting_creator", _no_creator)
    monkeypatch.setattr(grant_cache, "_read", _read)
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    assert await auth_context.resolve_my_namespaces("o", "alice") == ["team"]


# --- register and restore (server/identity/app/namespace.py) -------------------------


def test_the_reserved_names_include_the_store_form() -> None:
    with pytest.raises(ValidationError, match="reserved for mirrors and code stores"):
        refuse_unwritable_name(STORE)
    refuse_unwritable_name(NOT_STORES[0])


async def test_restore_refuses_a_store_as_its_target() -> None:
    payload = NamespaceSnapshotOutput(
        snapshot_id="88888888-8888-8888-8888-888888888888",
        org="o",
        source_namespace="team",
        created_at=datetime.now(UTC),
        memory_count=0,
        type_count=0,
        grant_count=0,
        audit_tail_count=0,
        include_embeddings=False,
        memories=[],
        types=[],
        grants=[],
        audit_tail=[],
    )
    restore = NamespaceRestoreInput(org="o", target_namespace=STORE, payload=payload)
    with pytest.raises(ValidationError, match="reserved for mirrors and code stores"):
        await namespace_snapshot.handle_namespace_restore(restore)


# --- the pre-check migration (server/core/schema/prechecks.py) -----------------------


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.result_rows = [tuple(r.values()) for r in rows]


class _LocalServer:
    """The migration client's `query`, run on a clickhouse-local fake."""

    def __init__(self, local: LocalCH) -> None:
        self.local = local

    def query(self, sql: str, parameters: Any = None) -> _Result:
        return _Result(asyncio.run(self.local.query_all(sql, parameters or {})))


def _server(*rows: str, tables: Iterable[str] = tuple(prechecks._LIVE_ROWS)) -> Client:
    made = [local_ddl(t) for t in tables]
    local = LocalCH("SET enable_quantized_codec = 1", *made, *rows)
    return cast("Client", _LocalServer(local))


def _live_row(table: str, ns: str) -> str:
    columns, values = {
        "namespaces": ("", ""),
        "code_repos": ("", ""),
        "knowledge_sources": ("", ""),
        "memory": (", agent, user_id, session_id, memory_key, value", ", 'a', '-', '-', 'k', 'v'"),
        "documents": (", source_uri", ", 'https://d/1'"),
        "conversation_threads": (", thread_id", ", 't'"),
        "conversations": ("", ""),
    }[table]
    return f"INSERT INTO loom.{table} (org, namespace{columns}) VALUES ('o', '{ns}'{values})"


CHECK = "store_names_reserved.sql"


def test_the_check_belongs_to_the_migration_that_widens_the_views() -> None:
    assert CHECK in prechecks.PRECHECKS
    files = {migrate._unnumbered(p.name): p for p in MIGRATIONS_DIR.glob("*.sql")}
    assert CHECK in files
    assert files[CHECK].name.split("_")[0] > "117"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_migration_refuses_while_a_namespace_of_the_form_holds_rows() -> None:
    check = prechecks.PRECHECKS[CHECK]
    check(_server(_live_row("memory", "team"), _live_row("memory", "crs-short")))
    rows = [_live_row(table, STORE) for table in prechecks._LIVE_ROWS]
    with pytest.raises(RuntimeError) as refused:
        check(_server(*rows))
    assert "crs-<24 hex> are reserved for code stores" in str(refused.value)
    named = re.search(rf"o/{STORE} \(([^)]*)\)", str(refused.value))
    assert named, refused.value
    assert sorted(named.group(1).split(", ")) == sorted(prechecks._LIVE_ROWS)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_each_check_leaves_the_other_form_alone() -> None:
    mirror_only = _server(_live_row("memory", MIRROR))
    prechecks.PRECHECKS[CHECK](mirror_only)
    store_only = _server(_live_row("memory", STORE))
    prechecks.PRECHECKS["mirror_names_reserved.sql"](store_only)


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_live_name_among_many_dead_ones_is_still_found() -> None:
    dead = (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, value,"
        " tombstoned_at) SELECT 'o', concat('crs-', leftPad(lower(hex(number)), 24, '0')), 'a', '-',"
        " '-', 'k', '', now() FROM numbers(150)"
    )
    with pytest.raises(RuntimeError, match=STORE):
        prechecks.PRECHECKS[CHECK](_server(dead, _live_row("memory", STORE)))


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_erased_and_deleted_namespace_of_the_form_passes_the_check() -> None:
    erased = (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key,"
        f" value, tombstoned_at) VALUES ('o', '{STORE}', 'a', '-', '-', 'k', '', now())"
    )
    deleted = f"INSERT INTO loom.namespaces (org, namespace, active) VALUES ('o', '{STORE}', 0)"
    prechecks.PRECHECKS[CHECK](_server(erased, deleted))


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_refusal_names_ten_and_counts_the_rest() -> None:
    live = (
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, value)"
        " SELECT 'o', concat('crs-', leftPad(lower(hex(number)), 24, '0')), 'a', '-', '-', 'k',"
        " 'v' FROM numbers(15)"
    )
    with pytest.raises(RuntimeError, match="and 5 more"):
        prechecks.PRECHECKS[CHECK](_server(live))


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_table_a_dry_run_has_not_made_yet_is_skipped() -> None:
    prechecks.PRECHECKS[CHECK](_server(tables=["namespaces"]))


# --- the sql_v1_* views (schemas/migrations, schemas/schema.sql) ---------------------

# The views the store-names migration replaces; a view made after it carries
# both forms from its own migration.
REPLACED_VIEWS = (
    "sql_v1_memories",
    "sql_v1_memory_history",
    "sql_v1_conversations",
    "sql_v1_agent_events",
    "sql_v1_usage_daily",
)
VIEWS = (*REPLACED_VIEWS, "sql_v1_runs")
_MIRROR_ONLY_TERM = "'^acl-[0-9a-f]{24}$'"
_RESERVED_TERM = "'^(acl|crs)-[0-9a-f]{24}$'"


def _view_statements(sql: str) -> dict[str, str]:
    """Each `sql_v1_` view's statement in `sql`, by name; the last definition wins."""
    found: dict[str, str] = {}
    pattern = (
        r"CREATE (?:OR REPLACE )?VIEW (?:IF NOT EXISTS )?loom\.(sql_v1_\w+)(.*?)(?=\nCREATE |\Z)"
    )
    for name, body in re.findall(pattern, sql, flags=re.S):
        found[name] = body
    return found


def test_the_migration_replaces_every_view_with_both_forms_left_out() -> None:
    [path] = MIGRATIONS_DIR.glob("*_store_names_reserved.sql")
    views = _view_statements(path.read_text())
    assert set(views) == set(REPLACED_VIEWS)
    for name, body in views.items():
        assert _RESERVED_TERM in body, name
        assert _MIRROR_ONLY_TERM not in body, name


def test_the_schema_every_view_leaves_out_both_forms() -> None:
    schema = (MIGRATIONS_DIR.parent / "schema.sql").read_text()
    views = _view_statements(schema)
    assert set(VIEWS) == set(views)
    for name in VIEWS:
        assert "(acl|crs)-[0-9a-f]{24}" in views[name], name
        assert "'^acl-[0-9a-f]{24}$'" not in views[name], name


# --- the admin reads, the export, the statement builders -----------------------------


@pytest.mark.parametrize(
    ("route", "body"),
    [
        (admin_routes.admin_audit_summary, AuditSummaryInput),
        (admin_routes.admin_events_tail, EventsTailInput),
    ],
)
async def test_the_admin_ledger_reads_refuse_a_store_s_name(route: Any, body: Any) -> None:
    with pytest.raises(AuthInsufficientError):
        await route(body(namespace=STORE))


_VIOLATION = json.dumps({"operation": "memory.get"})


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_admin_ledger_reads_leave_out_a_store_s_rows() -> None:
    from server.insights.store import admin as admin_store

    rows = [
        stmt
        for ns in ("team", STORE)
        for stmt in (
            "INSERT INTO loom.agent_events (ts, org, namespace, operation, kind)"
            f" VALUES (now64(3), 'o', '{ns}', 'memory.get', 'request')",
            "INSERT INTO loom.audit_log (ts, org, namespace, event_type)"
            f" VALUES (now64(3), 'o', '{ns}', 'e')",
            "INSERT INTO loom.events (kind, org, namespace, payload)"
            f" VALUES ('budget_violation', 'o', '{ns}', '{_VIOLATION}')",
            "INSERT INTO loom.code_search_outcome (ts, org, namespace, source, action)"
            f" VALUES (now(), 'o', '{ns}', 'agent', 'opened_file')",
        )
    ]
    tables = ("agent_events", "agent_events_private", "audit_log", "events", "code_search_outcome")
    ch = LocalCH(*(local_ddl(t) for t in tables), *rows)
    tail = await admin_store.events_tail(3600, 10, ch=ch)
    assert {r["namespace"] for r in tail} == {"team"}
    [summary] = await admin_store.audit_summary(3600, ch=ch)
    assert int(summary["cnt"]) == 1
    cost = await admin_store.fleet_cost(3600, 10, "namespace", ch=ch)
    assert [r["key"] for r in cost] == ["team"]
    violations = await admin_store.budget_violations(3600, 10, ch=ch)
    assert [r["namespace"] for r in violations] == ["team"]
    [consumer] = await admin_store.consumers(3600, 10, ch=ch)
    assert int(consumer["namespaces"]) == 1
    [tagging] = await admin_store.consumer_tagging(3600, 10, ch=ch)
    assert int(tagging["calls"]) == 1
    [outcomes] = await admin_store.consumer_outcomes(3600, 10, ch=ch)
    assert int(outcomes["outcome_rows"]) == 1


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_an_analytics_export_leaves_out_a_store() -> None:
    from datetime import date

    from server.insights.store.analytics_export import ENTITIES

    rows = [
        f"INSERT INTO loom.{table} (org, namespace{cols}) VALUES ('o', '{ns}'{vals})"
        for ns in ("team", STORE)
        for table, cols, vals in (
            ("namespaces", "", ""),
            (
                "memory",
                ", agent, user_id, session_id, memory_key, value",
                ", 'a', '-', '-', 'k', 'v'",
            ),
            (
                "agent_events",
                ", ts, operation, kind",
                ", '2026-01-02 10:00:00', 'memory.get', 'request'",
            ),
        )
    ]
    ch = LocalCH(
        local_ddl("namespaces"),
        local_ddl("memory"),
        local_ddl("agent_events"),
        local_ddl("agent_events_private"),
        *rows,
    )
    for entity in sorted(ENTITIES):
        out = await ch.query_all(ENTITIES[entity], {"day": date(2026, 1, 2)})
        assert {r["namespace"] for r in out} == {"team"}, entity


def test_the_statement_builders_leave_out_both_forms() -> None:
    from server.erasure.store import exports as erasure_exports
    from server.insights.domain import analysis
    from server.insights.store import admin as admin_store
    from server.insights.store import adoption_telemetry, analytics_export
    from server.observability import otel_probes
    from server.observability.store import event_reads

    sql, _ = erasure_exports.Shown(hidden=("x",)).clause()
    assert naming.not_reserved_sql() in sql
    # The statements below are built where they are read; each takes its term from the helper.
    for module in (
        adoption_telemetry,
        analytics_export,
        admin_store,
        analysis,
        erasure_exports,
        event_reads,
        otel_probes,
    ):
        source = Path(module.__file__ or "").read_text()
        assert re.search(r"not_reserved_sql|NOT_RESERVED_PG", source), module.__name__
        assert "acl-[0-9a-f]" not in source, module.__name__


# --- erasure (server/erasure) --------------------------------------------------------


@pytest.mark.parametrize(
    ("scope_type", "scope_value"),
    [("namespace", STORE), ("namespace_list", json.dumps(["A", STORE]))],
)
@pytest.mark.parametrize("auth", [None, _org_admin()])
async def test_only_a_platform_admin_names_a_store_in_an_erasure(
    scope_type: str, scope_value: str, auth: AuthInfo | None
) -> None:
    set_current_auth(auth)
    request = ErasureRequestInput(
        org="o", scope_type=scope_type, scope_value=scope_value, requester="r"
    )
    with pytest.raises(AuthInsufficientError, match="only a platform admin"):
        await erasure_handlers.handle_erasure_request(request)


@pytest.mark.parametrize("scope_type", ["namespace", "namespace_list"])
@pytest.mark.parametrize("auth", [None, _org_admin(), _platform_admin()])
async def test_no_export_names_a_store(scope_type: str, auth: AuthInfo | None) -> None:
    set_current_auth(auth)
    export = ErasureExportInput(org="o", scope_type=scope_type, scope_value=STORE, requester="r")
    with pytest.raises(AuthInsufficientError, match="no export names one"):
        await erasure_handlers.handle_erasure_export(export)


def test_a_scope_naming_stores_is_read_as_one_naming_mirrors_is() -> None:
    both = json.dumps({"namespaces": ["A", STORE, MIRROR], "purge": True})
    assert scopes.names_reserved("namespace", STORE)
    assert scopes.only_reserved("namespace", STORE)
    assert scopes.only_reserved("namespace_list", json.dumps([STORE, MIRROR]))
    assert not scopes.only_reserved("namespace_list", both)
    assert scopes.names_reserved("namespace_list", both)
    assert json.loads(scopes.shown_scope("namespace_list", both)) == {
        "namespaces": ["A"],
        "purge": True,
    }
    assert scopes.shown_scope("namespace", STORE) == "-"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_erasure_list_leaves_out_the_sagas_naming_only_reserved_names() -> None:
    def listed(*names: str) -> str:
        return json.dumps({"namespaces": list(names), "purge": False, "external": True})

    sagas = [
        ("namespace", STORE, False),
        ("namespace", "A", True),
        ("namespace_list", listed(STORE), False),
        ("namespace_list", listed(STORE, MIRROR), False),
        ("namespace_list", listed("A", STORE), True),
        ("namespace_list", listed("A", "crs-short"), True),
    ]
    rows = await LocalCH().query_all(
        "SELECT scope_value FROM (SELECT tupleElement(s, 1) AS scope_type,"
        " tupleElement(s, 2) AS scope_value"
        " FROM (SELECT arrayJoin({sagas:Array(Tuple(String, String))}) AS s))"
        f" WHERE 1 {erasure_ledger.NOT_ONLY_RESERVED}",
        {"sagas": [(t, v) for t, v, _ in sagas]},
    )
    assert sorted(r["scope_value"] for r in rows) == sorted(v for _, v, kept in sagas if kept)


# --- events, term frequencies, the default namespace, source access ------------------


def _event(namespace: str) -> Any:
    from server.observability.events import AgentEvent

    return AgentEvent(
        ts=datetime.now(UTC),
        org="o",
        namespace=namespace,
        agent="a",
        user_id="u",
        session_id="s",
        operation="memory.get",
        request_id="r",
        latency_ms=1,
        success=True,
    )


async def test_no_event_of_a_store_enters_ordinary_storage() -> None:
    from server.observability import events

    emitter = events.EventEmitter()
    emitter.emit(_event(STORE))
    assert emitter.queue.empty()
    # The flush boundary rejects one queued around emit's guard.
    emitter.queue.put_nowait(_event(STORE))
    await emitter._flush_once()
    assert emitter.queue.empty() and emitter._inflight == 0 and emitter.dropped_flush_failed == 0


async def test_a_private_event_is_a_mirror_s_alone() -> None:
    from server.core.diagnostics import private_work
    from server.observability import events

    with private_work(), pytest.raises(ValueError, match="private events require a mirror"):
        await events.write_private_event(_event(STORE))


async def test_a_store_has_no_term_frequencies_to_rebuild() -> None:
    from server.memory.store import term_freq

    class _Untouched:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"read {name}")

    out = await term_freq.rebuild(_Untouched(), org="o", namespace=STORE)
    assert out and set(out.values()) == {0}


def test_the_default_namespace_cannot_be_a_store(monkeypatch: pytest.MonkeyPatch) -> None:
    from pydantic import ValidationError as SettingsError

    from server.settings import Settings

    monkeypatch.setenv("LOOM_AUTH_REQUIRED", "false")
    with pytest.raises(SettingsError, match="reserved for mirrors and code stores"):
        Settings(default_namespace=STORE, _env_file=None)  # type: ignore[call-arg]


async def test_no_mirror_read_plan_is_made_for_a_store(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.app import source_access

    def _reached(*a: Any, **k: Any) -> None:
        raise AssertionError("a plan was read for a store")

    monkeypatch.setattr(source_access, "current_auth", _platform_admin)
    monkeypatch.setattr(type(source_access.settings), "auth_actually_required", lambda self: True)
    monkeypatch.setattr(source_access, "set_query_tag", _reached)
    plan = await source_access.prepare("o", ["team", STORE])
    assert plan.org == "o"


# --- what stays a mirror's alone -----------------------------------------------------


def test_a_store_is_not_a_mirror_where_a_mirror_s_own_work_is_decided() -> None:
    from server.knowledge.store import source_retirements

    detail = json.dumps(
        {"source_id": "2" * 8 + "-2222-2222-2222-" + "2" * 12, "name": "n", "namespace": "team"}
    )
    row = {"namespace": STORE, "detail": detail, "state_key": "x", "org": "o"}
    with pytest.raises(ValueError, match="SYNC_FAILED"):
        source_retirements.from_row(row)
    assert not naming.is_mirror_name(naming.new_mirror_name().replace("acl-", "crs-"))
    assert naming.is_mirror_name(naming.new_mirror_name())
    assert not naming.is_store_name(naming.new_mirror_name())


# The modules that still ask for a mirror's name alone, each because what it does is a
# mirror's own work: its registry, its retirement queue, its private events and spend, the
# erasure steps that pair a name with the mirrors the registry holds, and the helpers
# themselves. Any other module that reads a name's form reads both forms.
_MIRROR_ONLY = {
    "server/core/naming.py",
    "server/core/schema/prechecks.py",  # migration 097's check
    "server/erasure/app/replay.py",  # the privacy mark of a mirror's saga
    "server/erasure/app/saga.py",
    "server/erasure/app/saga_steps.py",
    "server/knowledge/app/mirrors.py",
    "server/knowledge/app/private_sync.py",
    "server/knowledge/app/source_access.py",  # the registry's own answers
    "server/knowledge/store/source_retirements.py",
    "server/observability/events.py",  # `write_private_event`
}


def test_every_module_that_asks_for_a_mirror_s_name_alone_is_decided() -> None:
    pattern = re.compile(
        r"\b(is_mirror_name|mirror_name_sql|MIRROR_REFUSED|new_mirror_name|not_mirror_sql|NOT_MIRROR_PG)\b"
    )
    found = {
        str(p.relative_to(SERVER.parent))
        for p in SERVER.rglob("*.py")
        if pattern.search(p.read_text())
    }
    assert found == _MIRROR_ONLY, sorted(found ^ _MIRROR_ONLY)
