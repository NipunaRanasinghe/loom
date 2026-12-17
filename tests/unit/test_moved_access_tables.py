"""The censuses of the tables moved to Postgres: every statement on `loom.namespaces` and
how it reads under the Postgres authority, where the table is the head's mirror
(`server.core.pg_registry`), and every statement on `loom.namespace_grants`,
`loom.principal_groups`, `loom.principal_group_members` and `loom.collections`, whose heads
hold every row (`server.core.pg_grants`, `server.core.pg_groups`).

Each function whose statement names the table, directly or through a module constant, or
that reads the mirror through `pg_registry.patching` or `pg_registry.skipping`, is listed
with what it is:

- `orgs`, `patch`, `skip`: a mirror read under that scope (`server.core.pg_mirrors`), with
  what its caller answers when the barrier gives up (503 MIRROR_BEHIND) and, after a `;`,
  why it reads the mirror and not the head: `beside` the ClickHouse tables its statement
  reads, or, for the two `REQUEST_PATH` reads alone, that it waits for its own change; a
  `skip` scan never waits, and an org owing a delivery waits for a later pass;
- `pg`: a Postgres statement on the head; `copy`: the boot copy's read of its source, or a
  user erasure's change of the frozen source a copy left;
- `ch_only`: run only under ClickHouse-only, the head's writer or reader standing in for it
  under Postgres (`BRANCHED_BY` names the caller that branches when the function does not);
- `gauge`: the gauges' client, outside the guard; `builder`: a statement another listed
  function runs, after a `;` the tables it reads beside when that function reads the mirror;
  `mention`: a table list, no statement.

A new site fails until it is listed, and `skip` is a closed list (`SKIP`)."""

from __future__ import annotations

import ast
import functools
import importlib
import re
from collections.abc import Callable
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
TABLE = "loom.namespaces"

# The request-path reads that stay on the mirror until each is a cached Postgres point read,
# and the reason their entries give.
REQUEST_PATH = {
    "server/identity/app/traffic_class_registry.py::registry_class",
    "server/observability/capture_consent.py::_read",
}
_POINT_READ = "a request-path identity read, on the mirror until it is a cached Postgres point read"

SITES = {
    "server/auth/agents.py::_made": "ch_only: the head's writer or reader under Postgres",
    "server/auth/agents.py::ensure_namespace": "ch_only: the head's writer or reader under Postgres",
    "server/auth/aliases.py::_rows": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/auth/default_namespace.py::_warn_on_stranded_namespaces": "ch_only: the head's writer or reader under Postgres",
    "server/auth/default_namespace.py::ensure_default_namespace_cached": "ch_only: the head's writer or reader under Postgres",
    "server/auth/delegation.py::_clickhouse_account": "ch_only: _PG_ACCOUNT joins the heads under Postgres",
    "server/auth/delegation.py::_creator_account": "pg: the heads joined (_PG_ACCOUNT)",
    "server/auth/identity_index.py::holds_registry_rows": "ch_only: the head's writer or reader under Postgres",
    "server/auth/identity_index.py::named": "ch_only: the head's writer or reader under Postgres",
    "server/auth/jit.py::accounts_naming": "ch_only: the head's writer or reader under Postgres",
    "server/auth/jit.py::registry_row": "ch_only: the head's writer or reader under Postgres",
    "server/auth/login.py::_check_credentials": "ch_only: the head's writer or reader under Postgres",
    "server/auth/login.py::refreshed_roles": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/auth/login.py::resolve_identity_for_email": "patch: 503; beside sso_links",
    "server/auth/login.py::widen_with_restricted_grants": "ch_only: _PG_RESTRICTED_GRANTS joins the heads under Postgres",
    "server/auth/machines.py::active_namespaces": "ch_only: the head's writer or reader under Postgres",
    "server/auth/org_claims.py::_account_exists": "ch_only: the head's writer or reader under Postgres",
    "server/auth/personal_namespace.py::namespace_owner": "ch_only: the head's writer or reader under Postgres",
    "server/auth/reader_identity.py::resolve_reader": "orgs: 503; beside sso_links",
    "server/auth/scim.py::_held_by_another_inactive": "patch: 503; beside sso_links",
    "server/auth/scim.py::_orgs_beyond": "ch_only: _PG_ORGS_BEYOND reads the heads under Postgres",
    "server/auth/scim.py::_subjects": "patch: 503; beside sso_links",
    "server/auth/scim_people.py::contacts": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/auth/scim_people.py::owner": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/auth/self_signup.py::_claim_checked": "ch_only: the head's writer or reader under Postgres",
    "server/auth/self_signup.py::_provision_agent": "ch_only: the head's writer or reader under Postgres",
    "server/auth/self_signup.py::email_in_use": "ch_only: the head's writer or reader under Postgres",
    "server/auth/self_signup.py::provision_account": "ch_only: the head's writer or reader under Postgres",
    "server/auth/self_signup.py::refuse_empowered": "ch_only: _HEADS_HELD reads the heads under Postgres, the other legs stay in ClickHouse",
    "server/auth/sso_links.py::_passwordless": "ch_only: the head's writer or reader under Postgres",
    "server/auth/sso_links.py::link_live": "ch_only: the head's writer or reader under Postgres",
    "server/auth/sso_links.py::reached_by_sso": "patch: 503; beside sso_links",
    "server/auth/sso_links.py::reaching": "patch: 503; beside sso_links",
    "server/auth/sso_links.py::unlinked_accounts": "patch: 503; beside sso_links",
    "server/auth/sso_links.py::unlinked_in_domain": "patch: 503; beside sso_links",
    "server/boot.py::warn_collection_named_namespaces": "ch_only: the head's writer or reader under Postgres",
    "server/cli/cell_scan.py::pg_classified": "pg: the Postgres tables a cell scan classifies",
    "server/cli/cell_scim.py::_page_sql": "ch_only: the head's keyset page under Postgres (_head_accounts_page)",
    "server/cli/cell_scim.py::check": "mention: the census kinds it reads through _page",
    "server/cli/hygiene.py::_adopt_run": "ch_only: the head's writer or reader under Postgres",
    "server/cli/hygiene.py::_gc_candidates": "orgs: the command fails; beside memory",
    "server/cli/hygiene.py::_gc_memoryless_explicit": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_export.py::_export": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_export.py::revocations": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::_insert_admitted": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::_narrow": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::load_target": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/index/ingest_pass.py::_inactive_namespaces": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/index/registry.py::_write_again": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/index/registry.py::insert_first_row": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/repo_admin.py::_write_directory_access": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/repos.py::_policy_rows": "ch_only: the head's writer or reader under Postgres",
    "server/core/grant_cache.py::_read": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/core/grant_cache.py::_ties": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/core/pg_registry.py::_copy_page": "copy: the boot copy",
    "server/core/pg_registry.py::_read_keys": "pg: the head's own statements",
    "server/core/pg_registry.py::_upsert_sql": "pg: the head's own statements",
    "server/core/pg_registry.py::autoregister": "pg: the head's own statements",
    "server/core/pg_registry.py::count": "pg: the head's own statements",
    "server/core/pg_registry.py::count_first": "pg: the head's own statements",
    "server/core/pg_registry.py::exists": "pg: the head's own statements",
    "server/core/pg_registry.py::fetch": "pg: the head's own statements",
    "server/core/pg_registry.py::matches": "pg: the head's own statements",
    "server/core/pg_registry.py::page": "copy: the boot copy",
    "server/core/pg_registry.py::patching": "builder: patching sites",
    "server/core/pg_registry.py::put": "pg: the head's own statements",
    "server/core/pg_registry.py::rebuild_mirror": "pg: the restore's rebuild",
    "server/core/pg_registry.py::register_mirror": "pg: the head's own statements",
    "server/core/pg_registry.py::rewrite": "pg: the head's own statements",
    "server/core/pg_registry.py::row": "pg: the head's own statements",
    "server/core/pg_registry.py::select": "pg: the head's own statements",
    "server/core/pg_registry.py::source": "builder: patching sites",
    "server/core/pg_registry.py::term": "builder: skipping sites",
    "server/core/pg_registry.py::walk": "pg: the head's own statements",
    "server/erasure/app/org_delete.py::_pg_batches": "pg: org deletion's Postgres batches",
    "server/erasure/app/storage_clear.py::_deleted_tables": "mention: the erasure census's step tables",
    "server/erasure/store/census.py::classified_tables": "mention: the erasure census's step tables",
    "server/erasure/store/org_deletions.py::org_namespaces": "orgs: 503; beside memory and documents",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/retention_backfill.py::_pair_items": "pg: _head_pair_items under Postgres",
    "server/erasure/store/retention_recalc.py::due": "patch: the pass runs again; beside org_retention and retention_restamps",
    "server/erasure/store/retention_restamp.py::pending": "patch: the pass runs again; beside org_retention and retention_restamps",
    "server/erasure/store/stamped.py::owner_steps": "mention: the erasure census's step tables",
    "server/erasure/store/steps_pg.py::pg_holds_org": "pg: org_in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_written_after": "pg: the failover check's count of later writes",
    "server/erasure/store/steps_principals.py::collections_created_by": "ch_only: the directory leg, skipped under Postgres, where it reads the tree alone",
    "server/erasure/store/steps_principals.py::forget_collection_owner_by_user": "ch_only: the directory leg, skipped under Postgres, where it rewrites the tree alone",
    "server/erasure/store/steps_principals.py::retire_personal_collection_by_user": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/account_admin.py::_verified_elsewhere": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/identity/app/account_admin.py::link_account": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/account_admin.py::_account_naming": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/admin_users.py::_contacts": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/identity/app/admin_users.py::_memberships": "builder: _clickhouse_page",
    "server/identity/app/admin_users.py::_pg_memberships": "pg: the heads",
    "server/identity/app/admin_users.py::_pg_page": "pg: the heads",
    "server/identity/app/admin_users.py::_clickhouse_page": "ch_only: _pg_page reads the heads under Postgres",
    "server/identity/app/agent_claim.py::_write": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/claim_release.py::_release": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collection_budgets.py::handle_collection_budget_set": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collections.py::_give_title": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collections.py::_write_new": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/conversation_logging.py::set_conversation_logging": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/grants.py::_enforce_code_ceiling": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/identity_reindex.py::reconcile_org": "builder: _clickhouse_page; beside sso_links",
    "server/identity/app/me_routes.py::me_sharing_summary": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace.py::delete_namespace": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace.py::_clickhouse_browse": "ch_only: _pg_browse reads the heads under Postgres",
    "server/identity/app/namespace.py::_pg_browse": "pg: the heads, the guide matches bound",
    "server/identity/app/namespace.py::_listed_in_clickhouse": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace.py::_registry_row": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace.py::_write_registered": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_autoregister.py::ensure_registered": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_classification.py::restricted_set": "pg: the head, by name (_restricted_in_head)",
    "server/identity/app/namespace_kinds.py::_read": "ch_only: _read_listened under Postgres",
    "server/identity/app/namespace_membership.py::_join": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_membership.py::_membership_rows": "ch_only: _pg_membership_rows reads the heads under Postgres",
    "server/identity/app/namespace_membership.py::_pg_membership_rows": "pg: the heads, then namespace_visits apart",
    "server/identity/app/namespace_membership.py::_namespace_meta": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_snapshot.py::_write_target_row": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_visibility.py::visibility_map": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/password_link.py::set_password": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/password_link.py::sso_accounts": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/registration.py::_write": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/traffic_class_registry.py::registry_class": f"orgs: no class (a hint); {_POINT_READ}",
    "server/identity/store/grants.py::_persons": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/identity/store/grants.py::member_count": "ch_only: _persons and the grants head under Postgres",
    "server/identity/store/grants.py::pending_to_decide": "ch_only: _PG_PENDING reads the heads under Postgres",
    "server/identity/store/grants.py::people_page": "ch_only: _persons and the grants head under Postgres",
    "server/identity/store/namespace_census.py::bench_gc_candidates": "patch: the pass runs again; beside memory and namespace_write_marks",
    "server/identity/store/namespace_census.py::unregistered_live": "patch: the command fails; beside memory",
    "server/identity/store/namespaces.py::account_handle": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::active_kind": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::classifications": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::fetch_row": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::holds_login_email": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::is_active": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::labels": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/namespaces.py::login_emails": "orgs: 503; beside sso_links (the verified-email clause)",
    "server/identity/store/namespaces.py::unclaimed_rows": "ch_only: agent_claim._proven reads the head under Postgres",
    "server/identity/store/namespaces.py::switch": "ch_only: the head's writer or reader under Postgres",
    "server/identity/store/retention.py::namespace_days": "ch_only: the head's writer or reader under Postgres",
    "server/insights/app/analytics_export.py::export_day": "builder: analytics_export.parquet",
    "server/insights/store/adoption_telemetry.py::_reading": "builder: domain_snapshot, window_report",
    "server/insights/store/adoption_telemetry.py::_registered_users": "builder: window_report",
    "server/insights/store/adoption_telemetry.py::domain_snapshot": "patch: the pass runs again; beside agent_events",
    "server/insights/store/adoption_telemetry.py::window_report": "patch: the pass runs again; beside agent_events and revoked_tokens",
    "server/insights/store/analytics_export.py::_hashed": "builder: parquet",
    "server/insights/store/analytics_export.py::parquet": "patch: the pass runs again; beside memory",
    "server/insights/store/sql_access.py::restricted": "patch: 503; beside code_repos",
    "server/knowledge/store/connected_accounts.py::_clickhouse_standing": "ch_only: _PG_STANDING joins the heads under Postgres",
    "server/knowledge/store/connected_accounts.py::account_active": "pg: the heads joined (_PG_STANDING)",
    "server/knowledge/store/conversations.py::namespace_logging_enabled": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/conversations.py::session_reach_rows": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/conversations.py::titler_candidates": "skip: waits for a later pass; beside conversations and conversation_threads",
    "server/knowledge/store/legal_holds.py::namespace_retention_days": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/sources.py::_failing_sources_sql": "ch_only: _pg_failing_sources under Postgres",
    "server/knowledge/store/sources.py::_served_sources_sql": "builder: _pg_failing_sources; beside knowledge_sources",
    "server/knowledge/store/sources.py::directory_row": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/sources.py::inactive_namespaces": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/sources.py::is_agent_home": "ch_only: the head's writer or reader under Postgres",
    "server/knowledge/store/sources.py::trust_made": "ch_only: the head's writer or reader under Postgres",
    "server/memory/app/classify.py::get_namespace_classify_config": "ch_only: the head's writer or reader under Postgres",
    "server/memory/app/coverage_sweep_gate.py::_load": "ch_only: the head's writer or reader under Postgres",
    "server/memory/app/entity_communities.py::_opted_in_namespaces": "skip: waits for a later pass; beside entity_edges",
    "server/memory/app/entity_communities.py::_walked_namespaces": "skip: waits for a later pass; beside agent_events",
    "server/memory/app/namespace_retrieval_defaults.py::resolve": "ch_only: the head's writer or reader under Postgres",
    "server/memory/app/period_digest.py::_fetch_namespaces": "skip: waits for a later pass; beside session_summaries",
    "server/memory/app/proposals.py::policy_for": "ch_only: the head's writer or reader under Postgres",
    "server/memory/app/rerank.py::get_namespace_rerank_config": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/code_links.py::code_change_policies": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/conflict_resolver.py::owed_rows": "skip: waits for a later pass; beside memory_embeddings",
    "server/memory/store/conflict_resolver.py::queued_namespaces": "skip: waits for a later pass; beside memory_embeddings",
    "server/memory/store/conflict_resolver.py::unjudged_conflicted_rows": "skip: waits for a later pass; beside memory_embeddings",
    "server/memory/store/conflicts.py::namespace_write_row": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/curator.py::opted_in": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/curator.py::pass_mode": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/past_time.py::bounds_and_heads": "ch_only: no memory window under Postgres",
    "server/memory/store/profile_schemas.py::list_active": "skip: waits for a later pass; beside profile_schemas",
    "server/memory/store/reminders.py::named_inboxes": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/reminders.py::reminder_inbox": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/review_gate.py::read": "ch_only: the head's writer or reader under Postgres",
    "server/memory/store/sweeps.py::find_expired_candidates": "ch_only: no retention TTL under Postgres",
    "server/memory/workers/profile_consolidation.py::run_pass": "skip: waits for a later pass; beside memory",
    "server/observability/budget.py::_spend": "builder: spend_sql",
    "server/observability/budget.py::spend_sql": "ch_only: the head's caps and the spend apart under Postgres (_read)",
    "server/observability/capture_consent.py::_read": f"orgs: consent read as off; {_POINT_READ}",
    "server/observability/integrity_census.py::slice_sql": "gauge: the census reads it twice (_registered_again)",
    "server/observability/otel_probes.py::_probe_agent_trusts": "gauge: a deployment total",
    "server/storage/retention_admission.py::_org_backlog": "orgs: the pass runs again; beside retention_restamps",
    "server/storage/retention_overrides.py::fetch_namespace_overrides": "ch_only: the head's writer or reader under Postgres",
    "server/storage/retention_state.py::holds": "patch: the pass runs again; beside org_retention and retention_restamps",
    "server/tracker/app/registry.py::ensure_tracker_registered": "ch_only: the head's writer or reader under Postgres",
    "server/tracker/app/sources.py::_directory_rows": "ch_only: the head's writer or reader under Postgres",
}

# The grants' census: every statement on `loom.namespace_grants`. Under Postgres the head
# holds every row and the copy leaves the ClickHouse rows frozen, read by that copy alone
# and deleted from by a user erasure (`copy`), so any other ClickHouse statement on the
# table runs under ClickHouse-only alone; the kinds are those of the registry's census
# without a mirror.
GRANTS = "loom.namespace_grants"
GRANT_SITES = {
    "server/auth/agents.py::_granted": "ch_only: the head under Postgres",
    "server/auth/authz.py::read_grant_role": "ch_only: the head under Postgres",
    "server/auth/context.py::_granted_namespaces": "ch_only: the head under Postgres",
    "server/auth/delegation.py::_clickhouse_account": "ch_only: _PG_ACCOUNT reads the heads under Postgres",
    "server/auth/delegation.py::_creator_account": "pg: the heads joined (_PG_ACCOUNT)",
    "server/auth/jit.py::_admission": "ch_only: the head under Postgres",
    "server/auth/jit.py::_ever_granted": "ch_only: the head under Postgres",
    "server/auth/login.py::widen_with_restricted_grants": "ch_only: the head under Postgres",
    "server/auth/personal_namespace.py::ensure_personal_namespace_cached": "ch_only: the head under Postgres",
    "server/auth/scim.py::_orgs_beyond": "ch_only: the head under Postgres",
    "server/auth/self_signup.py::_provision_agent": "ch_only: the head under Postgres",
    "server/auth/self_signup.py::insert_owner_grant": "ch_only: the head under Postgres",
    "server/auth/self_signup.py::refuse_empowered": "ch_only: the head under Postgres",
    "server/cli/cell_scan.py::pg_classified": "mention: the Postgres tables a cell scan classifies",
    "server/cli/instance_export.py::_export": "ch_only: the head under Postgres",
    "server/cli/instance_import.py::_held_grants": "ch_only: the head under Postgres",
    "server/cli/instance_import.py::load_target": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::_grant_row": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::_grant_rows": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::_holds_operator_admin": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::_still_admin": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::_write_subject": "ch_only: the head under Postgres",
    "server/code/app/index/maintainers.py::holds_own_admin": "ch_only: the head under Postgres",
    "server/code/app/repos.py::_keyed_grants": "ch_only: the head under Postgres",
    "server/code/app/repos.py::_maintained_entries": "ch_only: the head under Postgres",
    "server/core/grant_cache.py::_ranks_in_postgres": "pg: the ranks of a grant map's miss read",
    "server/core/grant_cache.py::_read": "ch_only: the ranks from the head under Postgres (_ranks_in_postgres)",
    "server/core/pg_grants.py::_copy_page": "copy: the boot copy",
    "server/core/pg_grants.py::count": "pg: the head's own statements",
    "server/core/pg_grants.py::delete_subject": "pg: the head's own statements",
    "server/core/pg_grants.py::exists": "pg: the head's own statements",
    "server/core/pg_grants.py::granted_namespaces": "pg: the head's own statements",
    "server/core/pg_grants.py::page": "copy: the boot copy",
    "server/core/pg_grants.py::put": "pg: the head's own statements",
    "server/erasure/app/org_delete.py::_pg_batches": "pg: org deletion's Postgres batches",
    "server/erasure/app/storage_clear.py::_deleted_tables": "mention: the erasure census's step tables",
    "server/erasure/store/census.py::classified_tables": "mention: the erasure census's step tables",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/stamped.py::owner_steps": "mention: the erasure census's step tables",
    "server/erasure/store/steps_pg.py::pg_holds_namespace": "pg: in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_holds_org": "pg: org_in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_written_after": "pg: the failover check's count of later writes",
    "server/erasure/store/steps_principals.py::delete_grant_rows_of_user": "copy: a user erasure's delete, of the copy's frozen rows too under Postgres",
    "server/identity/app/account_admin.py::_carry_revoked": "ch_only: the head under Postgres",
    "server/identity/app/account_admin.py::_grants_under": "ch_only: the head under Postgres",
    "server/identity/app/account_admin.py::_namespaces_granted": "ch_only: the head under Postgres",
    "server/identity/app/admin_users.py::_memberships": "builder: _clickhouse_page",
    "server/identity/app/admin_users.py::_pg_memberships": "pg: the head",
    "server/identity/app/claim_release.py::_release": "ch_only: the head under Postgres",
    "server/identity/app/grants.py::_invitation_gone": "ch_only: the head under Postgres",
    "server/identity/app/identity_reindex.py::reconcile_org": "ch_only: the head under Postgres",
    "server/identity/app/me_callers.py::caller_admin_of": "ch_only: the head under Postgres",
    "server/identity/app/me_callers.py::caller_role_on": "ch_only: the head under Postgres",
    "server/identity/app/me_routes.py::me_sharing_summary": "ch_only: the head under Postgres",
    "server/identity/app/me_service_accounts.py::me_service_accounts_list": "ch_only: the head under Postgres",
    "server/identity/app/namespace.py::_my_standing": "ch_only: the head under Postgres",
    "server/identity/app/namespace.py::_clickhouse_browse": "ch_only: the head under Postgres",
    "server/identity/app/namespace.py::_pg_browse": "pg: the head",
    "server/identity/app/namespace_membership.py::_list_namespace_admins": "ch_only: the head under Postgres",
    "server/identity/app/namespace_membership.py::_membership_rows": "ch_only: the head under Postgres",
    "server/identity/app/namespace_membership.py::_pg_membership_rows": "pg: the head",
    "server/identity/app/namespace_snapshot.py::handle_namespace_snapshot": "ch_only: the head under Postgres",
    "server/identity/app/token_grants.py::_live_grants": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::_persons": "pg: the head",
    "server/identity/store/grants.py::_pg_people": "pg: the head",
    "server/identity/store/grants.py::_pg_state": "pg: the head",
    "server/identity/store/grants.py::active_on": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::count_active_admins": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::find_active_grant": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::find_any_grant": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::granted_spelling": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::held_by_another": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::insert_row": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::insert_rows": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::list_active": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::live_rows_of": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::member_count": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::newest_row": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::pending_to_decide": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::people_page": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::ranked_live_grants": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::reader_counts": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::rows_granted_by": "ch_only: the head under Postgres",
    "server/identity/store/grants.py::stored_spellings": "ch_only: the head under Postgres",
    "server/identity/store/namespace_census.py::_org_probe": "mention: POSTGRES_HEADS, left out under Postgres, where pg_holds_org reads the head",
    "server/identity/store/namespace_census.py::in_use": "ch_only: the live-grant leg; pg_holds_namespace reads the head under Postgres",
    "server/insights/store/mentor.py::granted_namespaces": "ch_only: the head under Postgres",
    "server/knowledge/store/connected_accounts.py::_clickhouse_standing": "ch_only: _PG_STANDING reads the heads under Postgres",
    "server/knowledge/store/connected_accounts.py::account_active": "pg: the heads joined (_PG_STANDING)",
    "server/knowledge/store/sources.py::lent_by": "ch_only: the head under Postgres",
    "server/tasks/store/repo.py::list_grant_subjects": "ch_only: the head under Postgres",
    "server/tracker/app/sources.py::_caller_grants": "ch_only: the head under Postgres",
}
GRANT_KINDS = ("pg", "copy", "ch_only", "builder", "mention")

# The groups' and the tree's censuses, as the grants' (`server.core.pg_groups`), but a user
# erasure updates the frozen rows rather than deleting them.
GROUPS = "loom.principal_groups"
GROUP_SITES = {
    "server/auth/sharing.py::_load_groups": "ch_only: _member_groups and _live_groups read the head under Postgres",
    "server/cli/cell_scan.py::pg_classified": "mention: the Postgres tables a cell scan classifies",
    "server/core/pg_groups.py::_copy_group": "copy: the boot copy",
    "server/core/pg_groups.py::group": "pg: the head's own statements",
    "server/core/pg_groups.py::group_page": "pg: the head's own statements",
    "server/core/pg_groups.py::group_values": "mention: the table's name in a refusal",
    "server/core/pg_groups.py::groups_copy_step": "copy: the boot copy",
    "server/core/pg_groups.py::groups_with_members": "pg: the head's own statements",
    "server/core/pg_groups.py::member_groups": "pg: the head's own statements",
    "server/core/pg_groups.py::remove_member": "pg: the head's own statements",
    "server/core/pg_groups.py::write_group": "pg: the head's own statements",
    "server/erasure/app/org_delete.py::_pg_batches": "pg: org deletion's Postgres batches",
    "server/erasure/app/storage_clear.py::_deleted_tables": "mention: the erasure census's step tables",
    "server/erasure/store/census.py::classified_tables": "mention: the erasure census's step tables",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/stamped.py::owner_steps": "mention: the erasure census's step tables",
    "server/erasure/store/steps_pg.py::pg_holds_org": "pg: org_in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_written_after": "pg: the failover check's count of later writes",
    "server/erasure/store/steps_principals.py::groups_of_user": "ch_only: the head under Postgres",
    "server/erasure/store/steps_principals.py::remove_from_frozen_groups": "copy: a user erasure's update of the copy's frozen rows under Postgres",
    "server/erasure/store/steps_principals.py::remove_from_group": "ch_only: the head under Postgres",
    "server/identity/app/scim_groups.py::_stored_version": "ch_only: Postgres versions the row under its lock",
    "server/identity/app/scim_groups.py::_write": "ch_only: the head under Postgres",
    "server/identity/app/scim_groups.py::fetch_group": "ch_only: the head under Postgres",
    "server/identity/app/scim_groups.py::list_groups": "ch_only: the head under Postgres",
    "server/identity/store/namespace_census.py::_org_probe": "mention: POSTGRES_HEADS, left out under Postgres, where pg_holds_org reads the head",
    "server/identity/store/namespace_census.py::in_use": "mention: POSTGRES_HEADS, the heads a ClickHouse leg leaves out under Postgres",
}
MEMBERS = "loom.principal_group_members"
MEMBER_SITES = {
    "server/cli/cell_scan.py::pg_classified": "mention: the Postgres tables a cell scan classifies",
    "server/core/pg_groups.py::_copy_group": "copy: the boot copy",
    "server/core/pg_groups.py::group": "pg: the head's own statements",
    "server/core/pg_groups.py::group_page": "pg: the head's own statements",
    "server/core/pg_groups.py::groups_with_members": "pg: the head's own statements",
    "server/core/pg_groups.py::member_groups": "pg: the head's own statements",
    "server/core/pg_groups.py::remove_member": "pg: the head's own statements",
    "server/core/pg_groups.py::write_group": "pg: the head's own statements",
    "server/erasure/app/org_delete.py::_pg_batches": "pg: org deletion's Postgres batches",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/steps_pg.py::pg_written_after": "pg: the failover check's count of later writes",
}
COLLECTIONS = "loom.collections"
COLLECTION_SITES = {
    "server/auth/sharing.py::tree_rows": "ch_only: the head under Postgres",
    "server/cli/cell_scan.py::pg_classified": "mention: the Postgres tables a cell scan classifies",
    "server/core/pg_groups.py::_copy_collection": "copy: the boot copy",
    "server/core/pg_groups.py::children": "pg: the head's own statements",
    "server/core/pg_groups.py::collection": "pg: the head's own statements",
    "server/core/pg_groups.py::collection_values": "mention: the table's name in a refusal",
    "server/core/pg_groups.py::collections_copy_step": "copy: the boot copy",
    "server/core/pg_groups.py::forget_owner": "pg: the head's own statements",
    "server/core/pg_groups.py::owned": "pg: the head's own statements",
    "server/core/pg_groups.py::tree_rows": "pg: the head's own statements",
    "server/core/pg_groups.py::write_collections": "pg: the head's own statements",
    "server/erasure/app/org_delete.py::_pg_batches": "pg: org deletion's Postgres batches",
    "server/erasure/app/storage_clear.py::_deleted_tables": "mention: the erasure census's step tables",
    "server/erasure/store/census.py::classified_tables": "mention: the erasure census's step tables",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/stamped.py::owner_steps": "mention: the erasure census's step tables",
    "server/erasure/store/steps_pg.py::pg_holds_namespace": "pg: in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_holds_org": "pg: org_in_use's Postgres leg",
    "server/erasure/store/steps_pg.py::pg_written_after": "pg: the failover check's count of later writes",
    "server/erasure/store/steps_principals.py::collections_created_by": "ch_only: the heads under Postgres",
    "server/erasure/store/steps_principals.py::forget_collection_owner_by_user": "ch_only: the heads under Postgres",
    "server/erasure/store/steps_principals.py::forget_frozen_owner": "copy: a user erasure's update of the copy's frozen rows under Postgres",
    "server/identity/store/collections.py::children": "ch_only: the head under Postgres",
    "server/identity/store/collections.py::fetch": "ch_only: the head under Postgres",
    "server/identity/store/collections.py::stored_version": "ch_only: Postgres versions the row under its lock",
    "server/identity/store/collections.py::write": "ch_only: the head under Postgres",
    "server/identity/store/namespace_census.py::_org_probe": "mention: POSTGRES_HEADS, left out under Postgres, where pg_holds_org reads the head",
    "server/identity/store/namespace_census.py::in_use": "ch_only: the live-collection leg; pg_holds_namespace reads the head under Postgres",
}
# Every census of a head with no mirror, by its table.
HEADS = {
    GRANTS: GRANT_SITES,
    GROUPS: GROUP_SITES,
    MEMBERS: MEMBER_SITES,
    COLLECTIONS: COLLECTION_SITES,
}

# The scans that may leave out the orgs owing a registry delivery: their work for such an
# org waits for a later pass, and leaving it out admits, deletes, keeps and records nothing
# for good.
SKIP = {site for site, entry in SITES.items() if entry.startswith("skip:")}
SKIP_SITES = {
    "server/knowledge/store/conversations.py::titler_candidates",
    "server/memory/app/entity_communities.py::_opted_in_namespaces",
    "server/memory/app/entity_communities.py::_walked_namespaces",
    "server/memory/app/period_digest.py::_fetch_namespaces",
    "server/memory/store/conflict_resolver.py::owed_rows",
    "server/memory/store/conflict_resolver.py::queued_namespaces",
    "server/memory/store/conflict_resolver.py::unjudged_conflicted_rows",
    "server/memory/store/profile_schemas.py::list_active",
    "server/memory/workers/profile_consolidation.py::run_pass",
}

# A `ch_only` function that does not branch itself, and the caller that does.
BRANCHED_BY = {
    "server/identity/app/admin_users.py::_clickhouse_page": (
        "server/identity/app/admin_users.py::handle_admin_users"
    ),
    "server/auth/delegation.py::_clickhouse_account": "server/auth/delegation.py::_creator_account",
    "server/knowledge/store/connected_accounts.py::_clickhouse_standing": (
        "server/knowledge/store/connected_accounts.py::account_active"
    ),
    "server/cli/cell_scim.py::_page_sql": "server/cli/cell_scim.py::_page",
    "server/identity/app/namespace.py::_clickhouse_browse": (
        "server/identity/app/namespace.py::handle_namespace_browse"
    ),
    "server/identity/app/namespace.py::_listed_in_clickhouse": (
        "server/identity/app/namespace.py::handle_namespace_list"
    ),
    "server/identity/store/namespaces.py::unclaimed_rows": (
        "server/identity/app/agent_claim.py::_proven"
    ),
    "server/knowledge/store/sources.py::_failing_sources_sql": (
        "server/knowledge/store/sources.py::failing_sources"
    ),
    "server/observability/budget.py::spend_sql": "server/observability/budget.py::_read",
    "server/erasure/store/steps_principals.py::retire_personal_collection_by_user": (
        "server/erasure/app/saga_steps.py::_step_retire_personal_collection_by_user"
    ),
    "server/erasure/store/steps_principals.py::groups_of_user": (
        "server/erasure/app/saga_steps.py::_step_remove_from_groups_by_user"
    ),
    "server/erasure/store/steps_principals.py::remove_from_group": (
        "server/erasure/app/saga_steps.py::_step_remove_from_groups_by_user"
    ),
    "server/erasure/store/steps_principals.py::collections_created_by": (
        "server/erasure/app/saga_steps.py::_step_forget_collection_owner_by_user"
    ),
    "server/erasure/store/steps_principals.py::forget_collection_owner_by_user": (
        "server/erasure/app/saga_steps.py::_step_forget_collection_owner_by_user"
    ),
    "server/auth/sharing.py::_load_groups": "server/auth/sharing.py::groups_of",
    "server/identity/app/scim_groups.py::_stored_version": (
        "server/identity/app/scim_groups.py::create_group"
    ),
    "server/identity/store/collections.py::stored_version": (
        "server/identity/app/collections.py::_write_new"
    ),
}

KINDS = ("orgs", "patch", "skip", "pg", "copy", "ch_only", "gauge", "builder", "mention")
_SQL = re.compile(r"\b(SELECT|INSERT|FROM|INTO|JOIN|UPDATE|DELETE|TABLE|EXCHANGE)\b")


def _names_table(text: str, table: str) -> bool:
    named = re.search(re.escape(table) + r"(?!\w)", text)
    return bool(named) and (bool(_SQL.search(text)) or text.strip() in (table, table + " FINAL"))


@functools.cache
def _modules() -> dict[str, ast.Module]:
    return {
        p.relative_to(ROOT).as_posix(): ast.parse(p.read_text())
        for p in sorted((ROOT / "server").rglob("*.py"))
    }


@functools.cache
def _docstrings(tree: ast.AST) -> set[int]:
    out = set()
    for node in ast.walk(tree):
        kinds = ast.Module | ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
        if isinstance(node, kinds) and node.body and isinstance(node.body[0], ast.Expr):
            out.add(id(node.body[0].value))
    return out


def _literal(node: ast.AST, docs: set[int], table: str) -> bool:
    return any(
        isinstance(n, ast.Constant)
        and isinstance(n.value, str)
        and id(n) not in docs
        and _names_table(n.value, table)
        for n in ast.walk(node)
    )


def _module_name(path: str) -> str:
    return path.removesuffix(".py").replace("/", ".").removesuffix(".__init__")


def _imports(tree: ast.Module, by_name: dict[str, str]) -> dict[str, tuple[str, str | None]]:
    """Each name a module imports from a server module: (that module's path, the constant
    it names), or (the imported module's path, None) for a module."""
    out: dict[str, tuple[str, str | None]] = {}
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module in by_name:
            for alias in node.names:
                sub = f"{node.module}.{alias.name}"
                local = alias.asname or alias.name
                if sub in by_name:
                    out[local] = (by_name[sub], None)
                else:
                    out[local] = (by_name[node.module], alias.name)
    return out


def _constants(modules: dict[str, ast.Module], table: str) -> Callable[[str, ast.AST], bool]:
    """Whether a node of a module refers to a constant whose value names `table`, through
    other constants of its own or imported ones too."""
    by_name = {_module_name(p): p for p in modules}
    imports = {p: _imports(t, by_name) for p, t in modules.items()}
    found: dict[str, set[str]] = {p: set() for p in modules}

    def refers(path: str, node: ast.AST) -> bool:
        for n in ast.walk(node):
            if isinstance(n, ast.Name):
                if n.id in found[path]:
                    return True
                source, name = imports[path].get(n.id, ("", None))
                if name is not None and name in found.get(source, set()):
                    return True
            if isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name):
                source, name = imports[path].get(n.value.id, ("", ""))
                if name is None and n.attr in found.get(source, set()):
                    return True
        return False

    changed = True
    while changed:
        changed = False
        for path, tree in modules.items():
            docs = _docstrings(tree)
            for node in tree.body:
                if not isinstance(node, ast.Assign | ast.AnnAssign) or node.value is None:
                    continue
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    if not isinstance(target, ast.Name) or target.id in found[path]:
                        continue
                    if _literal(node.value, docs, table) or refers(path, node.value):
                        found[path].add(target.id)
                        changed = True
    return refers


def _functions(tree: ast.AST) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    return [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)]


def _own_nodes(fn: ast.AST) -> list[ast.AST]:
    """`fn`'s nodes but those of the functions defined inside it."""
    inner = {id(n) for f in _functions(fn) if f is not fn for n in ast.walk(f)}
    return [n for n in ast.walk(fn) if id(n) not in inner]


def _calls(nodes: list[ast.AST], owner: str, attr: str) -> list[ast.Call]:
    return [
        n
        for n in nodes
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == attr
        and isinstance(n.func.value, ast.Name)
        and n.func.value.id == owner
    ]


@functools.cache
def _sites(table: str = TABLE) -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    modules = _modules()
    refers = _constants(modules, table)
    out = {}
    for path, tree in modules.items():
        docs = _docstrings(tree)
        for fn in _functions(tree):
            nodes = _own_nodes(fn)
            named = any(
                isinstance(n, ast.Constant)
                and isinstance(n.value, str)
                and id(n) not in docs
                and _names_table(n.value, table)
                for n in nodes
            )
            through = any(refers(path, n) for n in nodes if isinstance(n, ast.Name | ast.Attribute))
            scoped = table == TABLE and (
                _calls(nodes, "pg_registry", "patching") or _calls(nodes, "pg_registry", "skipping")
            )
            if named or through or scoped:
                out[f"{path}::{fn.name}"] = fn
    return out


def _source(site: str) -> str:
    path, name = site.split("::")
    (fn,) = [f for f in _functions(_modules()[path]) if f.name == name]
    return ast.unparse(fn)


@pytest.mark.parametrize("table, sites", [(TABLE, SITES), *HEADS.items()])
def test_every_statement_on_a_moved_table_is_listed(table: str, sites: dict[str, str]) -> None:
    found = set(_sites(table))
    assert sorted(found - sites.keys()) == [], (
        f"a function reads or writes {table}: list it in its census with how it reads "
        "under the Postgres authority"
    )
    assert sorted(sites.keys() - found) == [], "a census entry names no such statement"


@pytest.mark.parametrize(
    "kinds, sites", [(KINDS, SITES), *((GRANT_KINDS, sites) for sites in HEADS.values())]
)
def test_each_entry_names_a_known_kind(kinds: tuple[str, ...], sites: dict[str, str]) -> None:
    for site, entry in sites.items():
        assert entry.split(":", 1)[0] in kinds, site


def test_each_mirror_read_declares_its_scope() -> None:
    sites = _sites()
    for site, entry in SITES.items():
        kind = entry.split(":", 1)[0]
        nodes = _own_nodes(sites[site])
        if kind == "orgs":
            declared = [
                c
                for c in _calls(nodes, "pg_mirrors", "reading")
                if c.args and "pg_mirrors.orgs(" in ast.unparse(c.args[0])
            ]
        elif kind in ("patch", "skip"):
            helper = "patching" if kind == "patch" else "skipping"
            declared = _calls(nodes, "pg_registry", helper)
        else:
            continue
        assert declared, f"{site} is listed as {kind} but declares no such scope"


def _strings(value: object) -> list[str]:
    """A constant's text: a string, or the strings a dict, list or tuple holds."""
    if isinstance(value, str):
        return [value]
    if isinstance(value, dict):
        value = list(value.values())
    return [v for v in value if isinstance(v, str)] if isinstance(value, list | tuple) else []


def _read_text(site: str) -> str:
    """What a site's statements are built from: its source and that of the functions of its
    module it calls, and the text of the constants these name, their module's own or
    imported."""
    path = site.split("::")[0]
    module = importlib.import_module(_module_name(path))
    fn = _sites()[site]
    called = {n.id for n in ast.walk(fn) if isinstance(n, ast.Name)}
    texts: list[str] = []
    for f in [fn, *(f for f in _functions(_modules()[path]) if f.name in called)]:
        texts.append(ast.unparse(f))
        scope = dict(vars(module))
        for n in ast.walk(f):
            if isinstance(n, ast.ImportFrom) and n.module and not n.level:
                source = importlib.import_module(n.module)
                scope.update({a.asname or a.name: getattr(source, a.name, None) for a in n.names})
        for n in ast.walk(f):
            if isinstance(n, ast.Name):
                texts += _strings(scope.get(n.id))
            elif isinstance(n, ast.Attribute) and isinstance(n.value, ast.Name):
                texts += _strings(getattr(scope.get(n.value.id), n.attr, None))
    return "\n".join(texts)


def _beside(reason: str) -> list[str]:
    """The tables a `beside ...` reason names, its parenthesised notes left out."""
    listed = re.sub(r"\s*\([^)]*\)", "", reason).removeprefix("beside ")
    return [t for t in re.split(r",\s*|\s+and\s+", listed) if t]


def test_each_mirror_read_says_why_it_is_not_on_the_head() -> None:
    for site, entry in SITES.items():
        kind, _, rest = entry.partition(":")
        answer, _, reason = (part.strip() for part in rest.partition(";"))
        if kind in ("orgs", "patch", "skip"):
            assert answer and reason, (
                f"{site} reads the mirror: a read of loom.namespaces alone reads the head, "
                "so its entry says what keeps it on the mirror after a ';'"
            )
        if site in REQUEST_PATH:
            assert reason == _POINT_READ, site
        elif reason:
            assert reason.startswith("beside "), (
                f"{site}: only the REQUEST_PATH reads stay on the mirror for a reason other "
                "than the ClickHouse tables they read beside"
            )
            text = _read_text(site)
            for table in _beside(reason):
                assert re.search(rf"\bloom\.{table}(?!\w)", text), (
                    f"{site} says it reads beside {table}, but no statement of it names "
                    f"loom.{table}"
                )


def test_the_skip_list_is_closed() -> None:
    assert SKIP == SKIP_SITES, (
        "only a scan whose deferral admits, deletes, keeps and records nothing for good "
        "skips the orgs owing a delivery; any other read with no org declares patch"
    )


@pytest.mark.parametrize("sites", [SITES, *HEADS.values()])
def test_a_clickhouse_only_statement_runs_behind_a_mode_branch(sites: dict[str, str]) -> None:
    for site, entry in sites.items():
        if not entry.startswith("ch_only:"):
            continue
        branching = BRANCHED_BY.get(site, site)
        assert "pg.enabled()" in _source(branching), site
        if branching != site:
            assert site.split("::")[1] in _source(branching), site
