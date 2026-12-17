"""The registry's census: every statement on `loom.namespaces` and how it reads under the
Postgres authority, where the table is the head's mirror (`server.core.pg_registry`).

Each function whose statement names the table, directly or through a module constant, or
that reads the mirror through `pg_registry.patching` or `pg_registry.skipping`, is listed
with what it is:

- `orgs`, `patch`, `skip`: a mirror read under that scope (`server.core.pg_mirrors`), with
  what its caller answers when the barrier gives up (503 MIRROR_BEHIND); a `skip` scan never
  waits, and an org owing a delivery waits for a later pass;
- `pg`: a Postgres statement on the head; `copy`: the boot copy's read of its source;
- `ch_only`: run only under ClickHouse-only, the head's writer or reader standing in for it
  under Postgres (`BRANCHED_BY` names the caller that branches when the function does not);
- `gauge`: the gauges' client, outside the guard; `builder`: a statement another listed
  function runs; `mention`: a table list, no statement.

A new site fails until it is listed, and `skip` is a closed list (`SKIP`)."""

from __future__ import annotations

import ast
import functools
import re
from collections.abc import Callable
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TABLE = "loom.namespaces"

SITES = {
    "server/auth/agents.py::_made": "orgs: 503",
    "server/auth/agents.py::ensure_namespace": "orgs: 503",
    "server/auth/aliases.py::_rows": "orgs: 503",
    "server/auth/default_namespace.py::_warn_on_stranded_namespaces": "orgs: 503",
    "server/auth/default_namespace.py::ensure_default_namespace_cached": "orgs: 503",
    "server/auth/delegation.py::_creator_account": "orgs: 503",
    "server/auth/identity_index.py::holds_registry_rows": "orgs: 503",
    "server/auth/identity_index.py::named": "orgs: 503",
    "server/auth/jit.py::accounts_naming": "orgs: 503",
    "server/auth/jit.py::registry_row": "orgs: 503",
    "server/auth/login.py::_check_credentials": "orgs: 503",
    "server/auth/login.py::refreshed_roles": "orgs: 503",
    "server/auth/login.py::resolve_identity_for_email": "patch: 503",
    "server/auth/login.py::widen_with_restricted_grants": "orgs: 503",
    "server/auth/machines.py::active_namespaces": "orgs: 503",
    "server/auth/org_claims.py::_account_exists": "orgs: 503",
    "server/auth/personal_namespace.py::namespace_owner": "orgs: 503",
    "server/auth/reader_identity.py::resolve_reader": "orgs: 503",
    "server/auth/scim.py::_held_by_another_inactive": "patch: 503",
    "server/auth/scim.py::_orgs_beyond": "patch: 503",
    "server/auth/scim.py::_subjects": "patch: 503",
    "server/auth/scim_people.py::contacts": "orgs: 503",
    "server/auth/scim_people.py::owner": "orgs: 503",
    "server/auth/self_signup.py::_claim_checked": "orgs: 503",
    "server/auth/self_signup.py::_provision_agent": "orgs: 503",
    "server/auth/self_signup.py::email_in_use": "orgs: 503",
    "server/auth/self_signup.py::provision_account": "ch_only: the head's writer or reader under Postgres",
    "server/auth/self_signup.py::refuse_empowered": "orgs: 503",
    "server/auth/sso_links.py::attest_domain": "orgs: 503",
    "server/auth/sso_links.py::link_live": "orgs: 503",
    "server/auth/sso_links.py::reached_by_sso": "patch: 503",
    "server/auth/sso_links.py::reaching": "patch: 503",
    "server/auth/sso_links.py::unlinked_accounts": "patch: 503",
    "server/auth/sso_links.py::unlinked_in_domain": "patch: 503",
    "server/boot.py::warn_collection_named_namespaces": "skip: a warning a later boot gives again",
    "server/cli/cell_scan.py::pg_classified": "pg: the Postgres tables a cell scan classifies",
    "server/cli/cell_scim.py::_page_sql": "ch_only: the head's keyset page under Postgres (_head_accounts_page)",
    "server/cli/cell_scim.py::check": "mention: the census kinds it reads through _page",
    "server/cli/hygiene.py::_adopt_run": "ch_only: the head's writer or reader under Postgres",
    "server/cli/hygiene.py::_gc_candidates": "orgs: the command fails",
    "server/cli/hygiene.py::_gc_memoryless_explicit": "orgs: the command fails",
    "server/cli/instance_export.py::_export": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_export.py::revocations": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::_insert_admitted": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::_narrow": "ch_only: the head's writer or reader under Postgres",
    "server/cli/instance_import.py::load_target": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/index/ingest_pass.py::_inactive_namespaces": "orgs: the pass runs again",
    "server/code/app/index/registry.py::_write_again": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/index/registry.py::insert_first_row": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/repo_admin.py::_write_directory_access": "ch_only: the head's writer or reader under Postgres",
    "server/code/app/repos.py::_repo_directory_state": "orgs: 503",
    "server/core/grant_cache.py::_read": "orgs: 503",
    "server/core/pg_registry.py::_copy_page": "copy: the boot copy",
    "server/core/pg_registry.py::_read_keys": "pg: the head's own statements",
    "server/core/pg_registry.py::_upsert_sql": "pg: the head's own statements",
    "server/core/pg_registry.py::autoregister": "pg: the head's own statements",
    "server/core/pg_registry.py::exists": "pg: the head's own statements",
    "server/core/pg_registry.py::fetch": "pg: the head's own statements",
    "server/core/pg_registry.py::orgs": "pg: the head's own statements",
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
    "server/erasure/store/org_deletions.py::org_namespaces": "orgs: 503",
    "server/erasure/store/org_scope.py::pg_counts": "pg: org deletion's Postgres counts",
    "server/erasure/store/retention_backfill.py::_pair_items": "pg: _head_pair_items under Postgres",
    "server/erasure/store/retention_recalc.py::due": "patch: the pass runs again",
    "server/erasure/store/retention_restamp.py::pending": "patch: the pass runs again",
    "server/erasure/store/stamped.py::owner_steps": "mention: the erasure census's step tables",
    "server/erasure/store/steps_pg.py::pg_holds_org": "pg: org_in_use's Postgres leg",
    "server/erasure/store/steps_principals.py::collections_created_by": "ch_only: the head's writer or reader under Postgres",
    "server/erasure/store/steps_principals.py::forget_collection_owner_by_user": "ch_only: the head's writer or reader under Postgres",
    "server/erasure/store/steps_principals.py::retire_personal_collection_by_user": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/account_admin.py::_verified_elsewhere": "orgs: 503",
    "server/identity/app/account_admin.py::link_account": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/account_admin.py::_account_naming": "patch: 503",
    "server/identity/app/admin_users.py::_contacts": "orgs: 503",
    "server/identity/app/admin_users.py::_memberships": "builder: handle_admin_users",
    "server/identity/app/admin_users.py::handle_admin_users": "orgs: 503",
    "server/identity/app/agent_claim.py::_write": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/claim_release.py::_release": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collection_budgets.py::handle_collection_budget_set": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collections.py::_give_title": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/collections.py::_write_new": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/conversation_logging.py::set_conversation_logging": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/grants.py::_enforce_code_ceiling": "orgs: 503",
    "server/identity/app/identity_reindex.py::reconcile_org": "builder: _pages",
    "server/identity/app/me_routes.py::me_sharing_summary": "orgs: 503",
    "server/identity/app/namespace.py::delete_namespace": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace.py::handle_namespace_browse": "orgs: 503",
    "server/identity/app/namespace.py::handle_namespace_get": "orgs: 503",
    "server/identity/app/namespace.py::handle_namespace_list": "orgs: 503",
    "server/identity/app/namespace.py::_write_registered": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_autoregister.py::ensure_registered": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_classification.py::restricted_set": "pg: the head, by name (_restricted_in_head)",
    "server/identity/app/namespace_kinds.py::_mirror_kinds": "orgs: fail open, or 503 for fail_closed",
    "server/identity/app/namespace_kinds.py::_read": "ch_only: _read_listened under Postgres",
    "server/identity/app/namespace_membership.py::_join": "orgs: 503",
    "server/identity/app/namespace_membership.py::_membership_rows": "orgs: 503",
    "server/identity/app/namespace_membership.py::_namespace_meta": "orgs: 503",
    "server/identity/app/namespace_snapshot.py::_write_target_row": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/namespace_visibility.py::visibility_map": "orgs: 503",
    "server/identity/app/password_link.py::set_password": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/password_link.py::sso_accounts": "patch: 503",
    "server/identity/app/registration.py::_write": "ch_only: the head's writer or reader under Postgres",
    "server/identity/app/traffic_class_registry.py::registry_class": "orgs: no class (a hint)",
    "server/identity/store/grants.py::member_count": "orgs: 503",
    "server/identity/store/grants.py::pending_to_decide": "orgs: 503",
    "server/identity/store/grants.py::people_page": "orgs: 503",
    "server/identity/store/namespace_census.py::bench_gc_candidates": "patch: the pass runs again",
    "server/identity/store/namespace_census.py::unregistered_live": "patch: the command fails",
    "server/identity/store/namespaces.py::account_handle": "orgs: 503",
    "server/identity/store/namespaces.py::active_kind": "orgs: 503",
    "server/identity/store/namespaces.py::classifications": "orgs: 503",
    "server/identity/store/namespaces.py::fetch_row": "orgs: 503",
    "server/identity/store/namespaces.py::holds_login_email": "orgs: 503",
    "server/identity/store/namespaces.py::is_active": "orgs: 503",
    "server/identity/store/namespaces.py::labels": "orgs: 503",
    "server/identity/store/namespaces.py::login_emails": "orgs: 503",
    "server/identity/store/namespaces.py::unclaimed_rows": "ch_only: agent_claim._proven reads the head under Postgres",
    "server/identity/store/namespaces.py::switch": "orgs: 503",
    "server/identity/store/retention.py::namespace_days": "ch_only: the head's writer or reader under Postgres",
    "server/insights/app/analytics_export.py::export_day": "builder: analytics_export.parquet",
    "server/insights/store/admin.py::directory_orgs": "ch_only: the head's reader under Postgres",
    "server/insights/store/adoption_telemetry.py::_reading": "builder: domain_snapshot, window_report",
    "server/insights/store/adoption_telemetry.py::_registered_users": "builder: window_report",
    "server/insights/store/adoption_telemetry.py::domain_snapshot": "patch: the pass runs again",
    "server/insights/store/adoption_telemetry.py::window_report": "patch: the pass runs again",
    "server/insights/store/analytics_export.py::_hashed": "builder: parquet",
    "server/insights/store/analytics_export.py::parquet": "patch: the pass runs again",
    "server/insights/store/sql_access.py::restricted": "patch: 503",
    "server/knowledge/store/connected_accounts.py::account_active": "orgs: 503",
    "server/knowledge/store/conversations.py::namespace_logging_enabled": "orgs: 503",
    "server/knowledge/store/conversations.py::session_reach_rows": "orgs: 503",
    "server/knowledge/store/conversations.py::titler_candidates": "skip: waits for a later pass",
    "server/knowledge/store/legal_holds.py::namespace_retention_days": "orgs: 503",
    "server/knowledge/store/sources.py::_failing_sources_sql": "ch_only: _pg_failing_sources under Postgres",
    "server/knowledge/store/sources.py::_served_sources_sql": "builder: _pg_failing_sources",
    "server/knowledge/store/sources.py::directory_row": "orgs: 503",
    "server/knowledge/store/sources.py::inactive_namespaces": "orgs: 503",
    "server/knowledge/store/sources.py::is_agent_home": "orgs: 503",
    "server/knowledge/store/sources.py::trust_made": "orgs: 503",
    "server/memory/app/classify.py::get_namespace_classify_config": "orgs: 503",
    "server/memory/app/coverage_sweep_gate.py::_load": "orgs: 503",
    "server/memory/app/entity_communities.py::_opted_in_namespaces": "skip: waits for a later pass",
    "server/memory/app/entity_communities.py::_walked_namespaces": "skip: waits for a later pass",
    "server/memory/app/namespace_retrieval_defaults.py::resolve": "orgs: 503",
    "server/memory/app/period_digest.py::_fetch_namespaces": "skip: waits for a later pass",
    "server/memory/app/proposals.py::policy_for": "orgs: 503",
    "server/memory/app/rerank.py::get_namespace_rerank_config": "orgs: 503",
    "server/memory/store/code_links.py::code_change_policies": "orgs: 503",
    "server/memory/store/conflict_resolver.py::owed_rows": "skip: waits for a later pass",
    "server/memory/store/conflict_resolver.py::queued_namespaces": "skip: waits for a later pass",
    "server/memory/store/conflict_resolver.py::unjudged_conflicted_rows": "skip: waits for a later pass",
    "server/memory/store/conflicts.py::namespace_write_row": "orgs: 503",
    "server/memory/store/curator.py::opted_in": "skip: waits for a later pass",
    "server/memory/store/curator.py::pass_mode": "orgs: 503",
    "server/memory/store/past_time.py::bounds_and_heads": "ch_only: no memory window under Postgres",
    "server/memory/store/profile_schemas.py::list_active": "skip: waits for a later pass",
    "server/memory/store/reminders.py::named_inboxes": "skip: waits for a later pass",
    "server/memory/store/reminders.py::reminder_inbox": "orgs: 503",
    "server/memory/store/review_gate.py::read": "orgs: 503",
    "server/memory/store/sweeps.py::find_expired_candidates": "ch_only: no retention TTL under Postgres",
    "server/memory/workers/profile_consolidation.py::run_pass": "skip: waits for a later pass",
    "server/observability/budget.py::spend_sql": "builder: budget._read",
    "server/observability/capture_consent.py::_read": "orgs: consent read as off",
    "server/observability/integrity_census.py::slice_sql": "gauge: the census reads it twice (_registered_again)",
    "server/observability/otel_probes.py::_probe_agent_trusts": "gauge: a deployment total",
    "server/storage/retention_admission.py::_org_backlog": "orgs: the pass runs again",
    "server/storage/retention_overrides.py::fetch_namespace_overrides": "ch_only: the head's writer or reader under Postgres",
    "server/storage/retention_state.py::holds": "patch: the pass runs again",
    "server/tracker/app/registry.py::ensure_tracker_registered": "ch_only: the head's writer or reader under Postgres",
    "server/tracker/app/sources.py::_directory_rows": "orgs: 503",
}

# The scans that may leave out the orgs owing a registry delivery: their work for such an
# org waits for a later pass, and leaving it out admits, deletes, keeps and records nothing
# for good.
SKIP = {site for site, entry in SITES.items() if entry.startswith("skip:")}
SKIP_SITES = {
    "server/boot.py::warn_collection_named_namespaces",
    "server/knowledge/store/conversations.py::titler_candidates",
    "server/memory/app/entity_communities.py::_opted_in_namespaces",
    "server/memory/app/entity_communities.py::_walked_namespaces",
    "server/memory/app/period_digest.py::_fetch_namespaces",
    "server/memory/store/conflict_resolver.py::owed_rows",
    "server/memory/store/conflict_resolver.py::queued_namespaces",
    "server/memory/store/conflict_resolver.py::unjudged_conflicted_rows",
    "server/memory/store/curator.py::opted_in",
    "server/memory/store/profile_schemas.py::list_active",
    "server/memory/store/reminders.py::named_inboxes",
    "server/memory/workers/profile_consolidation.py::run_pass",
}

# A `ch_only` function that does not branch itself, and the caller that does.
BRANCHED_BY = {
    "server/cli/cell_scim.py::_page_sql": "server/cli/cell_scim.py::_page",
    "server/identity/store/namespaces.py::unclaimed_rows": (
        "server/identity/app/agent_claim.py::_proven"
    ),
    "server/knowledge/store/sources.py::_failing_sources_sql": (
        "server/knowledge/store/sources.py::failing_sources"
    ),
}

KINDS = ("orgs", "patch", "skip", "pg", "copy", "ch_only", "gauge", "builder", "mention")
_SQL = re.compile(r"\b(SELECT|INSERT|FROM|INTO|JOIN|UPDATE|DELETE|TABLE|EXCHANGE)\b")
_NAMED = re.compile(re.escape(TABLE) + r"(?!\w)")


def _names_table(text: str) -> bool:
    return bool(_NAMED.search(text)) and (
        bool(_SQL.search(text)) or text.strip() in (TABLE, TABLE + " FINAL")
    )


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


def _literal(node: ast.AST, docs: set[int]) -> bool:
    return any(
        isinstance(n, ast.Constant)
        and isinstance(n.value, str)
        and id(n) not in docs
        and _names_table(n.value)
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


def _constants(modules: dict[str, ast.Module]) -> Callable[[str, ast.AST], bool]:
    """Whether a node of a module refers to a constant whose value names the table, through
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
                    if _literal(node.value, docs) or refers(path, node.value):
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
def _sites() -> dict[str, ast.FunctionDef | ast.AsyncFunctionDef]:
    modules = _modules()
    refers = _constants(modules)
    out = {}
    for path, tree in modules.items():
        docs = _docstrings(tree)
        for fn in _functions(tree):
            nodes = _own_nodes(fn)
            named = any(
                isinstance(n, ast.Constant)
                and isinstance(n.value, str)
                and id(n) not in docs
                and _names_table(n.value)
                for n in nodes
            )
            through = any(refers(path, n) for n in nodes if isinstance(n, ast.Name | ast.Attribute))
            scoped = _calls(nodes, "pg_registry", "patching") or _calls(
                nodes, "pg_registry", "skipping"
            )
            if named or through or scoped:
                out[f"{path}::{fn.name}"] = fn
    return out


def _source(site: str) -> str:
    path, name = site.split("::")
    (fn,) = [f for f in _functions(_modules()[path]) if f.name == name]
    return ast.unparse(fn)


def test_every_statement_on_the_registry_is_listed() -> None:
    found = set(_sites())
    assert sorted(found - SITES.keys()) == [], (
        "a function reads or writes loom.namespaces: list it in SITES with how it reads "
        "under the Postgres authority"
    )
    assert sorted(SITES.keys() - found) == [], "a SITES entry names no such statement"


def test_each_entry_names_a_known_kind() -> None:
    for site, entry in SITES.items():
        assert entry.split(":", 1)[0] in KINDS, site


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


def test_the_skip_list_is_closed() -> None:
    assert SKIP == SKIP_SITES, (
        "only a scan whose deferral admits, deletes, keeps and records nothing for good "
        "skips the orgs owing a delivery; any other read with no org declares patch"
    )


def test_a_clickhouse_only_statement_runs_behind_a_mode_branch() -> None:
    for site, entry in SITES.items():
        if not entry.startswith("ch_only:"):
            continue
        branching = BRANCHED_BY.get(site, site)
        assert "pg.enabled()" in _source(branching), site
        if branching != site:
            assert site.split("::")[1] in _source(branching), site
