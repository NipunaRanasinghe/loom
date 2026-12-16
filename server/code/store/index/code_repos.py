"""Statements over loom.code_repos, the self-service repository registry: the rows the
snapshot is read from, a namespace's row, whether a namespace or which namespaces of an
org are repositories, the count an org's cap is checked against, a new version row, and
the deactivation that mirrors a row with `active = false`. Under the Postgres authority each
reads and writes the Postgres head (`server.core.pg_code_repos`), whose ClickHouse table is
its mirror without the sealed token.
"""

from __future__ import annotations

import time
from typing import Any

from server.code.store.index.base import CodeRepoBase
from server.core import pg, pg_code_repos


class CodeReposMixin(CodeRepoBase):
    """The self-service repository registry."""

    async def registry_rows(self) -> list[dict[str, Any]]:
        """The rows the registry snapshot is read from, in one statement: every active
        row, the columns a `RepoConfig` is built from, and the removed page rows (a branch
        a member added, or an operator entry a maintainer retired), which an operator
        entry is never listed for (`repos._with_registry`)."""
        if pg.enabled():
            return await pg_code_repos.registry_rows()
        rows: list[dict[str, Any]] = await self._ch.query_all(
            """
            -- A removed row's repository, remote, branch, paths, token, git proxy
            -- identity and base namespace read empty.
            SELECT org, namespace, if(active, repo, '') AS repo,
                   if(active, git_remote, '') AS git_remote,
                   if(active, git_branch, '') AS git_branch,
                   if(active, path_prefixes, []) AS path_prefixes,
                   if(active, exclude, []) AS exclude,
                   if(active, embed_exclude, []) AS embed_exclude,
                   toString(classification) AS classification,
                   toString(join_policy) AS join_policy,
                   if(active, github_token_enc, '') AS github_token_enc,
                   if(active, git_proxy_identity, '') AS git_proxy_identity,
                   if(active, base_namespace, '') AS base_namespace,
                   exclude_generated, toString(scip_producer) AS scip_producer,
                   if(active, toString(forge), '') AS forge,
                   if(active, depends_on, []) AS depends_on,
                   if(active, scip_extra_producers, []) AS scip_extra_producers,
                   if(active, scip_ts_projects, []) AS scip_ts_projects,
                   include_contrib, if(active, include_contrib_paths, []) AS include_contrib_paths,
                   ignore_file, row_kind, active
            FROM loom.code_repos FINAL
            WHERE active OR row_kind = 'page'
            ORDER BY org, namespace
            """
        )
        return rows

    async def active_code_repo_count(self, org: str) -> int:
        if pg.enabled():
            return await pg_code_repos.active_count(org)
        row = await self._ch.query_one(
            # An operator entry's access row is not a repository the org added.
            "SELECT count() AS n FROM loom.code_repos FINAL"
            " WHERE org = {org:String} AND active AND row_kind != 'access'",
            params={"org": org},
        )
        return int((row or {}).get("n") or 0)

    async def code_repo_row(self, org: str, ns: str) -> dict[str, Any] | None:
        """The namespace's registry row, every column (a new version mirrors it whole)."""
        if pg.enabled():
            return await pg_code_repos.row(org, ns)
        row: dict[str, Any] | None = await self._ch.query_one(
            "SELECT * FROM loom.code_repos FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String}",
            {"org": org, "ns": ns},
        )
        return row

    async def is_registered_repository(self, org: str, ns: str) -> bool:
        """Whether the namespace holds an active registry row that is not a maintainer's
        access row, one point read. An access row refines an operator entry and names no
        repository of its own: once the entry is gone, the configured entries drop it too
        (`repos._with_registry`), so `code_entry` names none."""
        if pg.enabled():
            return await pg_code_repos.is_registered(org, ns)
        row: dict[str, Any] | None = await self._ch.query_one(
            "SELECT active, row_kind FROM loom.code_repos FINAL "
            "WHERE org = {org:String} AND namespace = {ns:String} LIMIT 1",
            {"org": org, "ns": ns},
        )
        return bool(row and row.get("active") and row.get("row_kind") != "access")

    async def registered_repository_namespaces(self, org: str) -> frozenset[str]:
        """The namespaces of `org` that `is_registered_repository` answers True for, in
        one statement. No LIMIT: a namespace a cut list left out would read as no
        repository. It reads every registry row of the org, removed repositories and
        access rows included; the org's repository cap (`code_self_service_max_repos`)
        bounds only the list it returns."""
        if pg.enabled():
            return await pg_code_repos.registered_namespaces(org)
        rows: list[dict[str, Any]] = await self._ch.query_all(
            "SELECT namespace FROM loom.code_repos FINAL"
            " WHERE org = {org:String} AND active AND row_kind != 'access'",
            {"org": org},
        )
        return frozenset(str(r["namespace"]) for r in rows)

    async def insert_code_repo_row(self, row: dict[str, Any]) -> None:
        if pg.enabled():
            await pg_code_repos.put(row)
            return
        await self._ch.insert("loom.code_repos", [row])

    async def deactivate_code_repo(self, org: str, ns: str) -> bool:
        """The active row → a new version with `active = false`, every column mirrored
        (RMT); False when the namespace has no active row. The live row is filtered in a
        subquery: a REPLACE alias is visible to the WHERE of its own SELECT, so
        `... REPLACE (false AS active) ... WHERE active` would test `false` and write
        nothing."""
        if pg.enabled():
            return await pg_code_repos.deactivate(org, ns)
        row = await self._ch.query_one(
            """
            SELECT count() AS n FROM loom.code_repos FINAL
            WHERE org = {org:String} AND namespace = {ns:String} AND active
            """,
            {"org": org, "ns": ns},
        )
        if not row or not int(row.get("n") or 0):
            return False
        await self._ch.execute(
            """
            INSERT INTO loom.code_repos
            SELECT * REPLACE (false AS active, now() AS updated_at, toUInt64({v:UInt64}) AS version)
            FROM (
                SELECT * FROM loom.code_repos FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND active
            )
            """,
            {"org": org, "ns": ns, "v": time.time_ns()},
        )
        return True
