"""The identity domain's answers to the authorization gate's namespace
questions (`server.auth.directory.NamespaceDirectory`): the classification
cache, the code-plane repo config and the kind directory, read at call time; and
whether a name a path would register as new already holds data or grants."""

from __future__ import annotations

import logging

from server.auth.directory import ClassificationUnavailable, repositories_read
from server.code.domain.index import repos
from server.code.domain.index.repos import RepoConfig
from server.core.ch import sequential_reads
from server.core.logging_config import log_value
from server.core.repo_base import _CHClient
from server.erasure.app import ledger_reads
from server.identity.app import namespace_classification, namespace_kinds, namespace_visibility
from server.identity.store import namespace_census
from server.tracker.domain.namespaces import tracker_namespace

log = logging.getLogger(__name__)


def configured_restricted_pairs() -> set[tuple[str, str]]:
    return {
        (cfg.org, cfg.namespace)
        for cfg in repos.config_entries()
        if cfg.classification == "restricted"
    }


class IdentityDirectory:
    async def is_restricted(self, org: str, namespace: str) -> bool:
        return await namespace_classification.is_restricted(org, namespace)

    async def restricted_set(self, org: str) -> frozenset[str]:
        return await namespace_classification.restricted_set(org)

    def is_restricted_cached(self, org: str, namespace: str) -> bool:
        return namespace_classification.is_restricted_cached(org, namespace)

    def may_be_closed(self, org: str, namespace: str) -> bool:
        return namespace_classification.may_be_closed(org, namespace)

    def config_classification(self, org: str, namespace: str) -> str:
        return namespace_classification.config_classification(org, namespace)

    def code_entry(self, org: str, namespace: str) -> RepoConfig | None:
        return repos.config_entry(org, namespace)

    async def is_repository(self, org: str, namespace: str) -> bool:
        if self.code_entry(org, namespace) is not None:
            return True
        from server.code.app.index import repo_registry

        repositories = repositories_read()
        try:
            if repositories is None:
                return await repo_registry.registered(org, namespace)
            if org not in repositories:  # a failed read is not kept: the next call reads again
                repositories[org] = await repo_registry.registered_namespaces(org)
            return namespace in repositories[org]
        except Exception as e:  # an unread registry is an outage: a 503 unless a grant admits
            log.warning(
                "repository registry read failed for %s/%s: %s",
                log_value(org),
                log_value(namespace),
                log_value(e),
            )
            raise ClassificationUnavailable("the repository registry could not be read") from e

    def restricted_code_namespaces(self, org: str) -> set[str]:
        return {
            namespace for entry_org, namespace in configured_restricted_pairs() if entry_org == org
        }

    async def fanout_namespaces(
        self, org: str, namespaces: list[str], kinds: str | None = None
    ) -> list[str]:
        """Unknown kinds stay: the kind directory can only narrow, never widen."""
        if not namespaces:
            return namespaces
        gone = await namespace_kinds.deleted(org)
        live = [ns for ns in namespaces if ns not in gone]
        keep = namespace_kinds.fanout_kinds(kinds)
        if not keep:
            return live
        return namespace_kinds.keep_kinds(live, await namespace_kinds.kind_map(org), keep)

    async def public_namespaces(self, org: str, namespaces: list[str]) -> set[str]:
        visibility = await namespace_visibility.visibility_map(org, namespaces)
        return {ns for ns, vis in visibility.items() if vis == "public"}

    async def in_use(
        self,
        org: str,
        namespace: str,
        *,
        ch: _CHClient | None = None,
        skip: frozenset[str] = frozenset(),
        skip_request_traces: bool = False,
    ) -> bool:
        """A configured code-plane entry or tracker namespace is in use before its
        registry row or first row lands; any other name when Postgres holds a row of it (a
        mirror's head in place of its ClickHouse leg) or `namespace_census.in_use` finds a
        row (in the census tables not in `skip` nor, with `skip_request_traces`, in
        `namespace_census.REQUEST_TRACES`), read sequentially: one another replica wrote a
        moment ago counts."""
        if self.code_entry(org, namespace) is not None:
            return True
        if tracker_namespace(org, namespace) is not None:
            return True
        if await ledger_reads.pg_holds_namespace(org, namespace):
            return True
        if skip_request_traces:
            skip = skip | namespace_census.REQUEST_TRACES
        tables = [t for t in ledger_reads.namespace_tables() if t not in skip]
        heads = ledger_reads.pg_in_use_heads()
        with sequential_reads():
            return await namespace_census.in_use(org, namespace, tables, ch=ch, heads=heads)

    async def org_in_use(self, org: str) -> bool:
        """Whether `org` holds any row of a table with an `org` column but the log tables,
        read sequentially (`namespace_census.org_in_use`), or Postgres holds one not yet
        delivered (`ledger_reads.pg_holds_org`)."""
        if await ledger_reads.pg_holds_org(org):
            return True
        with sequential_reads():
            return await namespace_census.org_in_use(org)
