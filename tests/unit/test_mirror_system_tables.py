"""Statements whose table names come from system.tables at run time, and the security
mirror scope each declares (`server.core.pg_mirrors`).

The mirror census of a table reads string literals; a statement built from names read
out of system.tables has none, yet the guard sees it when one of those names is a
registered mirror. Each such site is listed here with the scope its call declares or the
reason it never reads a mirror's rows through the guard. A new site fails until it is
listed. `skip` is a closed list, and only the boot copy reads a mirror's source with no
barrier."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# `<path>::<function>` -> the scope the call declares (`orgs`, `skip`, `patch`), or why
# the statement never reads a mirror's rows through the guard.
SITES = {
    # Declared scopes.
    "server/erasure/store/org_scope.py::count_orgs": "orgs",
    "server/identity/store/namespace_census.py::in_use": "orgs",
    "server/identity/store/namespace_census.py::_org_probe": "orgs",
    "server/insights/store/usage.py::held_ch_bytes": "skip",
    # Never a mirror's rows through the guard.
    "server/cli/authority_mover.py::_staging": "a Postgres temporary table",
    "server/cli/cell_scan.py::reverse_clickhouse": "DESCRIBE reads no rows",
    "server/cli/cell_scan.py::detached_tables": "a message",
    "server/cli/cell_scan.py::ch_scan_sql": "judge_clickhouse never scans a mirror",
    "server/cli/cell_writers.py::_view_reads_outside": "a message",
    "server/cli/doctor.py::_doctor_llm_provider_check": "a message",
    "server/core/chdb.py::_command_with": "chDB, which runs without Postgres",
    "server/core/chdb.py::_fenced_insert": "chDB, which runs without Postgres",
    "server/core/rmt_carry.py::_processes_sql": "system.processes",
    "server/core/rmt_carry.py::_newest_versions": "a carried memory table",
    "server/core/schema/prechecks.py::_refuse_while_held": "the migration runner's client",
    "server/core/schema/preflight.py::_readable": "the migration runner's client",
    "server/core/schema/table_rebuild.py::apply": "a message",
    "server/core/schema/table_rebuild.py::guidance": "a message",
    "server/core/schema/view_cutover.py::drain": "system.view_refreshes",
    "server/erasure/store/org_scope.py::_batch_sql": "a Postgres statement",
    "server/erasure/store/org_scope.py::pg_counts": "a Postgres statement",
    "server/insights/store/admin.py::events_tail": "the agent events views",
    "server/insights/store/admin.py::consumers": "the agent events views",
    "server/insights/store/admin.py::consumer_tagging": "the agent events views",
    "server/insights/store/admin.py::fleet_cost": "the agent events views",
    "server/insights/store/analysis.py::count_rows": "the analyst user's own client",
    "server/insights/store/analysis.py::read_unsigned": "the analyst user's own client",
    "server/insights/store/provider_publish.py::publish_prepared_table": "RENAME reads no rows",
    "server/insights/store/provider_verify.py::verify_reembedded_target": "embedding tables",
    "server/storage/retention_overrides.py::compute_alters": "DDL",
    "server/storage/retention_overrides.py::installed_ttl": "DDL",
    "server/storage/retention_overrides.py::apply": "DDL",
    "server/tracker/app/onboarding.py::_read_one_row_each_mapped": "a team's mapped tables",
    "server/tracker/store/github_feed.py::item_view": "DDL",
}

# The cell-wide scans that may leave out the orgs owing a mirror delivery: their work for
# such an org waits for a later pass, and leaving it out admits, deletes and keeps nothing.
SKIP_SITES = {
    # The held-bytes reading is replaced by the next one.
    "server/insights/store/usage.py::held_ch_bytes",
}

# The only module that reads a mirror's ClickHouse source with no barrier.
SOURCE_READERS = {"server/core/pg_copy.py"}

_KEYWORD = re.compile(r"\b(FROM|JOIN|INTO|UPDATE|TABLE)\s*$", re.IGNORECASE)


def _constant(node: ast.expr) -> bool:
    """A module constant (`MEMORY`, `x.MEMORY`): its value is a literal the census reads."""
    if isinstance(node, ast.Name):
        return node.id.isupper()
    return isinstance(node, ast.Attribute) and node.attr.isupper()


def _functions(tree: ast.AST) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    return [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)]


def _server_modules() -> list[tuple[str, str, ast.AST]]:
    out = []
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        out.append((path.relative_to(ROOT).as_posix(), text, ast.parse(text)))
    return out


def _built_from_names(fn: ast.AST) -> bool:
    """Whether `fn` puts a run-time value where an f-string names a table."""
    for node in ast.walk(fn):
        if not isinstance(node, ast.JoinedStr):
            continue
        before = ""
        for part in node.values:
            if isinstance(part, ast.Constant):
                before = str(part.value)
                continue
            if isinstance(part, ast.FormattedValue):
                if _KEYWORD.search(before) and not _constant(part.value):
                    return True
            before = ""
    return False


def _sites() -> set[str]:
    found = set()
    for path, text, tree in _server_modules():
        if "system.tables" not in text:
            continue
        for fn in _functions(tree):
            if _built_from_names(fn):
                found.add(f"{path}::{fn.name}")
    return found


def _calls(tree: ast.AST, name: str) -> list[ast.Call]:
    """Calls of `pg_mirrors.<name>(...)`."""
    return [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr == name
        and isinstance(n.func.value, ast.Name)
        and n.func.value.id == "pg_mirrors"
    ]


def test_every_statement_built_from_system_tables_names_is_listed() -> None:
    found = _sites()
    assert sorted(found - SITES.keys()) == [], (
        "a statement takes its table name from system.tables at run time: declare its "
        "mirror scope (`with pg_mirrors.reading(...)`) and list it in SITES"
    )
    assert sorted(SITES.keys() - found) == [], "a SITES entry names no such statement"


def test_each_listed_scope_is_declared_at_its_site() -> None:
    modules = {path: tree for path, _, tree in _server_modules()}
    for site, scope in SITES.items():
        if scope not in ("orgs", "skip", "patch"):
            continue
        path, name = site.split("::")
        (fn,) = [f for f in _functions(modules[path]) if f.name == name]
        declared = {
            c.args[0].func.attr
            for c in _calls(fn, "reading")
            if c.args
            and isinstance(c.args[0], ast.Call)
            and isinstance(c.args[0].func, ast.Attribute)
        }
        assert scope in declared, f"{site} is listed as {scope} but declares {declared or 'none'}"


def test_only_the_listed_scans_skip_owing_orgs() -> None:
    skipping = set()
    for path, _, tree in _server_modules():
        for fn in _functions(tree):
            if _calls(fn, "skip") and path != "server/core/pg_mirrors.py":
                skipping.add(f"{path}::{fn.name}")
    assert skipping <= SKIP_SITES, (
        "only a scan whose deferral admits, deletes and keeps nothing declares skip; "
        "any other read with no org declares patch"
    )


def test_only_the_boot_copy_reads_a_mirror_source_with_no_barrier() -> None:
    readers = {
        path
        for path, _, tree in _server_modules()
        if _calls(tree, "source_read") and path != "server/core/pg_mirrors.py"
    }
    assert readers <= SOURCE_READERS
