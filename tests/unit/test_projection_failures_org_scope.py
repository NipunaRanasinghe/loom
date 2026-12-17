"""The projection-failure ops read and change only namespaces in the caller's org scope.

`ops.projection_failures.*` skip the transport's namespace gate (an admin lists a whole
org), so the handlers narrow every statement by `resolve_org_scope`: a restricted
namespace the caller holds no grant and claim for stays out, for org and platform
admins too (docs/architecture/security.md, restricted namespaces). CH-free, but for the
case that runs the resolving mutation on the `clickhouse` binary.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from server.auth.jwt import AuthInfo
from server.operations.base import Role
from tests.unit.ch_fake import RecordingCH


@pytest.fixture
def org_admin_with_hidden(monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
    import server.auth.context as ctx

    admin = AuthInfo(
        subject="ops",
        org="dev",
        namespaces=("*",),
        roles=(Role.ORG_ADMIN,),
        is_service_account=False,
    )
    monkeypatch.setattr(ctx, "current_auth", lambda: admin)

    async def hidden(org: str) -> list[str]:
        return ["restricted-ns"]

    async def readable_collections(
        org: str, column: str = "namespace"
    ) -> tuple[str, dict[str, Any]]:
        return " AND (NOT startsWith(namespace, {col_prefix:String}))", {"col_prefix": "col-"}

    async def plain(org: str, ns: str) -> bool:
        return ns == "restricted-ns"

    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", hidden)
    monkeypatch.setattr(ctx, "collection_clause", readable_collections)
    monkeypatch.setattr("server.auth.authz.may_be_restricted", plain)
    return (
        RecordingCH()
        # the gate reads the admin's grants for the namespace its claim names
        .on("FROM loom.namespace_grants", [])
        .on("FROM loom.memory_projection_failures", [])
        .install(monkeypatch, "server.memory.app.projection_failures")
    )


def _excludes_restricted(sql: str, params: dict[str, Any]) -> bool:
    """The statement leaves out the hidden restricted namespace and the collections the
    caller cannot read."""
    return (
        "namespace NOT IN {ns_hidden:Array(String)}" in sql
        and params["ns_hidden"] == ["restricted-ns"]
        and "startsWith(namespace, {col_prefix:String})" in sql
        and params["col_prefix"] == "col-"
    )


@pytest.mark.asyncio
async def test_list_leaves_out_a_restricted_namespace(org_admin_with_hidden: RecordingCH) -> None:
    from server.insights.api.models_ops import ProjectionFailureListInput
    from server.insights.app.ops import handle_projection_failures_list

    await handle_projection_failures_list(
        ProjectionFailureListInput(org="dev", namespace="restricted-ns")
    )
    ((sql, params),) = [
        (c.sql, c.params) for c in org_admin_with_hidden.statements("memory_projection_failures")
    ]
    assert _excludes_restricted(sql, params)
    assert params["ns"] == "restricted-ns"


@pytest.mark.asyncio
async def test_retry_reads_only_the_scope(org_admin_with_hidden: RecordingCH) -> None:
    from server.insights.api.models_ops import ProjectionFailureRetryInput
    from server.insights.app.ops import handle_projection_failures_retry

    out = await handle_projection_failures_retry(ProjectionFailureRetryInput(org="dev"))
    assert out.results == []
    ((sql, params),) = [
        (c.sql, c.params) for c in org_admin_with_hidden.statements("memory_projection_failures")
    ]
    assert _excludes_restricted(sql, params)


@pytest.mark.asyncio
async def test_resolve_changes_only_the_scope(org_admin_with_hidden: RecordingCH) -> None:
    from server.insights.api.models_ops import ProjectionFailureResolveInput
    from server.insights.app.ops import handle_projection_failures_resolve

    await handle_projection_failures_resolve(
        ProjectionFailureResolveInput(
            org="dev", failure_ids=["7d1b0c52-0000-4000-8000-000000000001"]
        )
    )
    ((sql, params),) = [
        (c.sql, c.params) for c in org_admin_with_hidden.statements("memory_projection_failures")
    ]
    assert sql.lstrip().startswith("ALTER TABLE loom.memory_projection_failures")
    assert _excludes_restricted(sql, params)


@pytest.mark.asyncio
async def test_resolve_under_a_scope_of_two_parameters_changes_only_the_readable_rows(
    monkeypatch: pytest.MonkeyPatch, org_admin_with_hidden: RecordingCH, tmp_path: Path
) -> None:
    """Fails when the mutation holds a row against one parameter of the scope only: the
    failure of a namespace the first or the last parameter names would be resolved."""
    import server.auth.context as ctx
    from server.insights.api.models_ops import ProjectionFailureResolveInput
    from server.insights.app.ops import handle_projection_failures_resolve
    from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl

    if CLICKHOUSE is None:
        pytest.skip("clickhouse binary not installed")
    # More names than one parameter carries: the scope binds them in two.
    names = [f"{i:04d}".ljust(64, "r") for i in range(1100)]

    async def hidden(org: str) -> list[str]:
        return names

    sent: list[dict[str, Any]] = []

    class _WaitsCH(KeptCH):
        """KeptCH that waits for a mutation: its local process ends with the statement."""

        async def execute(
            self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
        ) -> None:
            sent.append(dict(params or {}))
            await super().execute(f"{sql} SETTINGS mutations_sync = 2", params)

    failures = {
        "team": "7d1b0c52-0000-4000-8000-000000000001",
        names[0]: "7d1b0c52-0000-4000-8000-000000000002",
        names[-1]: "7d1b0c52-0000-4000-8000-000000000003",
    }
    ch = _WaitsCH(
        tmp_path,
        ddl("memory_projection_failures"),
        "INSERT INTO loom.memory_projection_failures (failure_id, org, namespace, projection)"
        " VALUES "
        + ", ".join(f"('{fid}', 'dev', '{ns}', 'memory_chunks')" for ns, fid in failures.items()),
    )
    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", hidden)
    monkeypatch.setattr("server.memory.app.projection_failures.get_client", lambda: ch)

    await handle_projection_failures_resolve(
        ProjectionFailureResolveInput(org="dev", failure_ids=list(failures.values()))
    )
    (params,) = sent
    assert params["ns_hidden"] + params["ns_hidden_1"] == names
    rows = await ch.query_all(
        "SELECT namespace, status, resolved_at FROM loom.memory_projection_failures"
    )
    assert {r["namespace"]: r["status"] for r in rows} == {
        "team": "resolved",
        names[0]: "active",
        names[-1]: "active",
    }
    resolved_at = {r["namespace"]: r["resolved_at"] for r in rows}
    assert resolved_at["team"] is not None, "the resolved row says when it was resolved"
    assert resolved_at[names[0]] is None and resolved_at[names[-1]] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("op", ["list", "retry", "resolve"])
async def test_an_unreadable_classification_reads_and_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, org_admin_with_hidden: RecordingCH, op: str
) -> None:
    import server.auth.context as ctx
    from server.insights.api import models_ops as m
    from server.insights.app import ops

    async def everything_hidden(org: str) -> list[str]:  # the classification read failed
        return ["*"]

    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", everything_hidden)
    if op == "list":
        out = await ops.handle_projection_failures_list(m.ProjectionFailureListInput(org="dev"))
        assert out.rows == []
    elif op == "retry":
        retried = await ops.handle_projection_failures_retry(
            m.ProjectionFailureRetryInput(org="dev")
        )
        assert retried.results == []
    else:
        resolved = await ops.handle_projection_failures_resolve(
            m.ProjectionFailureResolveInput(
                org="dev", failure_ids=["7d1b0c52-0000-4000-8000-000000000001"]
            )
        )
        assert resolved.resolved == 0
    assert org_admin_with_hidden.statements("memory_projection_failures") == []


@pytest.mark.asyncio
async def test_the_corpus_scope_is_the_one_the_builder_makes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The analyzer corpus EXPLAINs these statements with a copied admin scope; it must be
    the fragment `resolve_org_scope` builds."""
    import server.auth.context as ctx
    from server.auth import sharing
    from server.auth.context import resolve_org_scope
    from tests.analyzer.cases._common import NS, ORG
    from tests.analyzer.cases.planes import ADMIN_ORG_SCOPE

    admin = AuthInfo(
        subject="ops", org=ORG, namespaces=("*",), roles=(Role.ORG_ADMIN,), is_service_account=False
    )
    monkeypatch.setattr(ctx, "current_auth", lambda: admin)

    async def hidden(org: str) -> list[str]:
        return ["restricted"]

    async def readable(auth: AuthInfo, org: str) -> list[str]:
        return [NS]

    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", hidden)
    monkeypatch.setattr(sharing, "readable", readable)
    scope = await resolve_org_scope(ORG)
    assert scope == ADMIN_ORG_SCOPE


@pytest.mark.asyncio
async def test_a_platform_admin_is_held_to_the_restricted_rule_too(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A platform admin reads every collection but no restricted namespace it cannot read."""
    import server.auth.context as ctx
    from server.insights.api.models_ops import ProjectionFailureListInput
    from server.insights.app.ops import handle_projection_failures_list

    platform = AuthInfo(
        subject="root",
        org="*",
        namespaces=("*",),
        roles=(Role.PLATFORM_ADMIN,),
        is_service_account=False,
    )
    monkeypatch.setattr(ctx, "current_auth", lambda: platform)

    async def hidden(org: str) -> list[str]:
        return ["restricted-ns"]

    monkeypatch.setattr(ctx, "restricted_namespaces_hidden_from", hidden)
    ch = (
        RecordingCH()
        # the gate reads the admin's grants for the namespace its claim names
        .on("FROM loom.namespace_grants", [])
        .on("FROM loom.memory_projection_failures", [])
        .install(monkeypatch, "server.memory.app.projection_failures")
    )
    await handle_projection_failures_list(ProjectionFailureListInput(org="dev"))
    (call,) = ch.calls
    assert "namespace NOT IN {ns_hidden:Array(String)}" in call.sql
    assert call.params["ns_hidden"] == ["restricted-ns"]
    assert "col_prefix" not in call.params
