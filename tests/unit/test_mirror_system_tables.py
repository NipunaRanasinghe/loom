"""Statements whose table names come from system.tables at run time, and the security
mirror scope each declares (`server.core.pg_mirrors`).

The mirror census of a table reads string literals; a statement built from names read
out of system.tables has none, yet the guard sees it when one of those names is a
registered mirror. Each such site is listed here with the scope its call declares or the
reason it never reads a mirror's rows through the guard. A new site fails until it is
listed. `skip` is a closed list, and so are the modules that read a mirror with no barrier
(`source_read`). A call is found however the module imports pg_mirrors or its members."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# `<path>::<function>` -> the scope the call declares (`orgs`, `skip`, `patch`, `source`),
# or why the statement never reads a mirror's rows through the guard.
SITES = {
    # Declared scopes.
    "server/erasure/store/org_scope.py::count_orgs": "orgs",
    "server/identity/store/namespace_census.py::in_use": "orgs",
    "server/identity/store/namespace_census.py::_org_probe": "orgs",
    "server/insights/store/admin.py::directory_orgs": "patch via pg_registry, in its census",
    "server/insights/store/usage.py::held_ch_bytes": "source",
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
    "server/insights/store/provider_publish.py::publish_prepared_table": "embedding tables",
    "server/insights/store/provider_verify.py::verify_reembedded_target": "embedding tables",
    "server/memory/store/code_links.py::sweep_page": "the code-link and event-ref tables",
    "server/memory/store/code_links.py::_drop_unlinkable": "the code-link and event-ref tables",
    "server/memory/store/code_links.py::_drop_unlinkable_pg": "the code-link and event-ref tables",
    "server/storage/retention_overrides.py::compute_alters": "retention targets, no mirror",
    "server/storage/retention_overrides.py::installed_ttl": "retention targets, no mirror",
    "server/storage/retention_overrides.py::apply": "retention targets, no mirror",
    "server/tracker/app/onboarding.py::_read_one_row_each_mapped": "a team's mapped tables",
    "server/tracker/store/github_feed.py::item_view": "the GitHub feed tables",
}

# The cell-wide scans that may leave out the orgs owing a mirror delivery: their work for
# such an org waits for a later pass, and leaving it out admits, deletes, keeps and records
# nothing for good.
SKIP_SITES: set[str] = set()

# The modules that read a mirror's ClickHouse rows as they stand, with no barrier: the boot
# copy reads the table it copies to its head, and the held-bytes meter counts rows: a stale
# row holds as many bytes as a fresh one.
SOURCE_READERS = {"server/core/pg_registry.py", "server/insights/store/usage.py"}

# The modules that declare scopes for their callers: the registry's `skipping` and
# `patching`, whose sites the registry's census lists (tests/unit/test_moved_access_tables.py).
_SCOPE_HELPERS = {"server/core/pg_mirrors.py", "server/core/pg_registry.py"}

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


_MODULE = "server.core.pg_mirrors"
# The names a module binds to pg_mirrors, and those bound to its members (name -> member).
_Bindings = tuple[set[str], dict[str, str]]


def _bindings(module: ast.AST) -> _Bindings:
    """What `module` binds to pg_mirrors and its members, in any import form and at any
    depth."""
    modules = {_MODULE}
    members: dict[str, str] = {}
    for node in ast.walk(module):
        if isinstance(node, ast.Import):
            modules.update(a.asname for a in node.names if a.name == _MODULE and a.asname)
        elif isinstance(node, ast.ImportFrom) and node.module == "server.core":
            modules.update(a.asname or a.name for a in node.names if a.name == "pg_mirrors")
        elif isinstance(node, ast.ImportFrom) and node.module == _MODULE:
            members.update((a.asname or a.name, a.name) for a in node.names)
    return modules, members


def _member(bindings: _Bindings, call: ast.expr) -> str | None:
    """The pg_mirrors member `call` calls, if it calls one."""
    if not isinstance(call, ast.Call):
        return None
    modules, members = bindings
    func = call.func
    if isinstance(func, ast.Attribute) and ast.unparse(func.value) in modules:
        return func.attr
    if isinstance(func, ast.Name):
        return members.get(func.id)
    return None


def _calls(bindings: _Bindings, node: ast.AST, name: str) -> list[ast.Call]:
    """The calls of pg_mirrors' `name` in `node`, under its module's `bindings`."""
    return [n for n in ast.walk(node) if isinstance(n, ast.Call) and _member(bindings, n) == name]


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
        if scope not in ("orgs", "skip", "patch", "source"):
            continue
        path, name = site.split("::")
        tree = modules[path]
        (fn,) = [f for f in _functions(tree) if f.name == name]
        bindings = _bindings(tree)
        declared = {_member(bindings, c.args[0]) for c in _calls(bindings, fn, "reading") if c.args}
        if _calls(bindings, fn, "source_read"):
            declared.add("source")
        assert scope in declared, f"{site} is listed as {scope} but declares {declared or 'none'}"


def test_only_the_listed_scans_skip_owing_orgs() -> None:
    skipping = set()
    for path, _, tree in _server_modules():
        bindings = _bindings(tree)
        for fn in _functions(tree):
            if _calls(bindings, fn, "skip") and path not in _SCOPE_HELPERS:
                skipping.add(f"{path}::{fn.name}")
    assert skipping <= SKIP_SITES, (
        "only a scan whose deferral admits, deletes, keeps and records nothing for good "
        "declares skip; any other read with no org declares patch"
    )


def test_only_the_listed_modules_read_a_mirror_with_no_barrier() -> None:
    readers = {
        path
        for path, _, tree in _server_modules()
        if _calls(_bindings(tree), tree, "source_read") and path != "server/core/pg_mirrors.py"
    }
    assert readers <= SOURCE_READERS


def test_a_scope_is_built_by_its_constructor_alone() -> None:
    building = {
        path
        for path, _, tree in _server_modules()
        if _calls(_bindings(tree), tree, "Scope") and path != "server/core/pg_mirrors.py"
    }
    assert building == set(), "declare a scope with orgs, skip, patch or source_read"


def test_calls_are_found_in_every_import_form() -> None:
    tree = ast.parse(
        "import server.core.pg_mirrors as pm\n"
        "from server.core.pg_mirrors import skip as s, source_read\n"
        "def f():\n"
        "    from server.core import pg_mirrors\n"
        "    pm.skip('org'); s('org'); pg_mirrors.skip('org'); other.skip('org')\n"
        "    server.core.pg_mirrors.Scope('source'); source_read()\n"
    )
    bindings = _bindings(tree)
    assert len(_calls(bindings, tree, "skip")) == 3
    assert len(_calls(bindings, tree, "Scope")) == len(_calls(bindings, tree, "source_read")) == 1
