"""Every save of a bot runs to its end under that bot's lock (`machines.save`,
`grant_claims.bot_change`, `grant_claims.to_its_end_within_claims`).

`machines.save` writes the row it is given and takes no claim, so whether a save reads
and writes under the bot's lock is a property of its caller. The census reads the sources
under server/, scripts/, bench/ and dev/ and holds:

1. a save of the registry is a call of `save` on a name bound to the module
   `server.auth.machines`, on any attribute chain that ends in `.machines` (the module
   reached through its package or through a module that imports it), on a name `machines`
   imported from any module, of a name imported from the registry, or the bare `save(...)`
   inside that module; a `save` of any other module is not one. A reference to the
   registry's `save` that is not a call fails: the census cannot place a save handed on
   by name. A star import of the registry fails for the same reason;
2. the save is under the bot's lock: its call sits in the body of an `async with` one of
   whose items is a `bot_change(...)` call, or in the body of an `async with` after a
   statement of that body that awaits `enter_async_context(bot_change(...))` on the name
   the `async with` binds. The walk up stops at the enclosing function. When the save sits
   in a local function, every use of that function's name in the enclosing function is a
   call so placed;
3. the save runs to its end within the claims: the call rule 2 placed (the save's own, or
   each call of its local function) is the first argument of
   `to_its_end_within_claims(...)`, and that call is the operand of an `await`, so it is
   awaited where it stands, inside the lock's block;
4. no source but the registry writes the bots' table: none calls `insert` or asyncpg's bulk
   copy (`copy_records_to_table`, `copy_to_table`) with the registry's `TABLE` or the
   table's name, and no statement text inserts into it or updates it. A read names the
   table in a SELECT and an erasure in a DELETE, neither of which is a write here; the
   schema files are SQL, outside the scanned sources. Under Postgres the registry's store
   (`server.auth.pg_machines`) writes the table for it, so outside the store a source names
   only the store's reads (`STORE_READS`), but for the store's `save` in the registry's
   `save` and its `copy_rows` in the registry's boot step (`copy_step`). A name of the
   store is an attribute of a name bound to the store module or of an attribute chain that
   ends in `.pg_machines`, or a name imported from the store; a star import of the store
   names `*`, which is not a read;
5. the census is not vacuous: it finds the saves of a release, a create or replace and a
   disable, and a made-up source fails for each way a save can miss rules 1 to 4.

Not followed: a module rebound by assignment or handed on as an argument, a `save` rebound
by assignment, `getattr`, and the argument of the lock (which bot it names)."""

from __future__ import annotations

import ast
import pathlib
import re
from collections.abc import Mapping
from dataclasses import dataclass

import pytest

REPO = pathlib.Path(__file__).resolve().parents[2]
SCANNED = ("server", "scripts", "bench", "dev")
REGISTRY = "server.auth.machines"
REGISTRY_PATH = "server/auth/machines.py"
STORE = "server.auth.pg_machines"
STORE_PATH = "server/auth/pg_machines.py"
MODULE = REGISTRY.rpartition(".")[2]
STORE_MODULE = STORE.rpartition(".")[2]
STORE_READS = frozenset(
    {
        "get",
        "active",
        "orgs_of",
        "naming",
        "listed",
        "of_issuer",
        "agent_trusts",
        "export_rows",
        "STEP",
    }
)
TABLE = "loom.machine_identities"
# An insert, or an update: Postgres's in place, ClickHouse's in an ALTER TABLE.
_WRITES_TABLE = re.compile(
    r"\b(insert\s+into(\s+table)?|update)\s+(loom\.)?machine_identities\b"
    r"|\balter\s+table\s+(loom\.)?machine_identities\s+update\b",
    re.IGNORECASE,
)
# The calls that write the rows they are given to a table: an insert, asyncpg's bulk copies.
CALL_WRITES = frozenset({"insert", "copy_records_to_table", "copy_to_table"})
LOCK = "bot_change"
TO_ITS_END = "to_its_end_within_claims"

Def = ast.FunctionDef | ast.AsyncFunctionDef
Parents = dict[ast.AST, ast.AST]


@dataclass(frozen=True)
class Save:
    """One save of the registry: its file, its line and the outermost function around it."""

    path: str
    line: int
    function: str


def _dotted(node: ast.expr) -> str | None:
    """`a.b.c` for a Name or a chain of attributes on one, else None."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    return ".".join([node.id, *reversed(parts)])


def _imported_from(path: str, node: ast.ImportFrom) -> str:
    """The module an `import from` names, a relative one resolved against `path`."""
    if not node.level:
        return node.module or ""
    package = path.removesuffix(".py").split("/")[:-1]
    base = package[: len(package) - (node.level - 1)]
    return ".".join([*base, *([node.module] if node.module else [])])


@dataclass
class Bound:
    """The names a source binds to the registry module, to its `save` and to its `TABLE`,
    and the lines of its star imports of the registry."""

    modules: set[str]
    saves: set[str]
    tables: set[str]
    stars: list[int]


def _module_names(tree: ast.Module, dotted: str) -> set[str]:
    """The names a source binds to the module `dotted`: its dotted name, an `import ... as`
    of it, and its short name imported from any module (one that imports it hands it on)."""
    short = dotted.rpartition(".")[2]
    names = {dotted}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names |= {a.asname for a in node.names if a.name == dotted and a.asname}
        elif isinstance(node, ast.ImportFrom):
            names |= {a.asname or a.name for a in node.names if a.name == short}
    return names


def _names_module(node: ast.expr, short: str, names: set[str]) -> bool:
    """Whether `node` names a module: one of the `names` bound to it, or an attribute chain
    that ends in its short name."""
    if isinstance(node, ast.Attribute) and node.attr == short:
        return True
    return _dotted(node) in names


def _bound(path: str, tree: ast.Module) -> Bound:
    saves = {"save"} if path == REGISTRY_PATH else set()
    bound = Bound(_module_names(tree, REGISTRY), saves, set(), [])
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and _imported_from(path, node) == REGISTRY:
            for a in node.names:
                if a.name == "*":
                    bound.stars.append(node.lineno)
                elif a.name in ("save", "TABLE"):
                    (bound.saves if a.name == "save" else bound.tables).add(a.asname or a.name)
    return bound


def _callee(node: ast.AST) -> str | None:
    """The name a call calls (`f(...)` or `x.f(...)`), else None."""
    if not isinstance(node, ast.Call):
        return None
    if isinstance(node.func, ast.Name):
        return node.func.id
    return node.func.attr if isinstance(node.func, ast.Attribute) else None


def _enters_lock(statement: ast.stmt, stacks: set[str]) -> bool:
    """`await <stack>.enter_async_context(bot_change(...))` as a statement."""
    if not (isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Await)):
        return False
    call = statement.value.value
    return (
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "enter_async_context"
        and isinstance(call.func.value, ast.Name)
        and call.func.value.id in stacks
        and bool(call.args)
        and _callee(call.args[0]) == LOCK
    )


def _under_lock(call: ast.AST, parents: Parents) -> bool:
    """Whether `call` is under a bot's lock inside the function it sits in."""
    node = call
    while (up := parents.get(node)) is not None and not isinstance(up, Def | ast.Lambda):
        if isinstance(up, ast.AsyncWith) and any(node is s for s in up.body):
            if any(_callee(item.context_expr) == LOCK for item in up.items):
                return True
            stacks = {
                item.optional_vars.id
                for item in up.items
                if isinstance(item.optional_vars, ast.Name)
            }
            for statement in up.body:
                if statement is node:
                    break
                if _enters_lock(statement, stacks):
                    return True
        node = up
    return False


def _function_around(node: ast.AST, parents: Parents) -> Def | None:
    """The function `node` sits in: None at module level, in a class body or in a
    lambda, which has no name a call could be traced by."""
    while (up := parents.get(node)) is not None:
        if isinstance(up, Def):
            return up
        if isinstance(up, ast.ClassDef | ast.Lambda):
            return None
        node = up
    return None


def _placed(call: ast.Call, parents: Parents) -> list[ast.Call] | None:
    """The calls that run `call` under the bot's lock: itself, or each call of the local
    function it sits in. None when one of them is not under the lock."""
    if _under_lock(call, parents):
        return [call]
    local = _function_around(call, parents)
    outer = _function_around(local, parents) if local is not None else None
    if local is None or outer is None:
        return None
    placed: list[ast.Call] = []
    for use in ast.walk(outer):
        if not (isinstance(use, ast.Name) and use.id == local.name):
            continue
        calling = parents[use]
        if not (isinstance(calling, ast.Call) and calling.func is use):
            return None  # handed on by name
        inner = _placed(calling, parents)
        if inner is None:
            return None
        placed += inner
    return placed or None


def _run_to_its_end(site: ast.Call, parents: Parents) -> bool:
    """Whether `site` is the first argument of a `to_its_end_within_claims(...)` call that
    is awaited where it stands. `site` is under the lock, so that await is too: a call
    built there and awaited after the block, returned or handed to a task leaves the lock
    with the save in flight."""
    run = parents.get(site)
    return (
        isinstance(run, ast.Call)
        and _callee(run) == TO_ITS_END
        and bool(run.args)
        and run.args[0] is site
        and isinstance(parents.get(run), ast.Await)
    )


def _outermost(node: ast.AST, parents: Parents) -> str:
    """The name of the outermost function around `node`."""
    name = "<module>"
    while (up := parents.get(node)) is not None:
        if isinstance(up, Def):
            name = up.name
        node = up
    return name


def census(sources: Mapping[str, str]) -> tuple[list[Save], list[str]]:
    """The saves of the registry in `sources` (repository path -> text), and what fails
    rules 1 to 3, each as `path:line: reason`."""
    saves: list[Save] = []
    failures: list[str] = []
    for path, text in sorted(sources.items()):
        tree = ast.parse(text, filename=path)
        bound = _bound(path, tree)
        failures += [
            f"{path}:{line}: a star import of the registry: its save cannot be placed"
            for line in bound.stars
        ]
        parents: Parents = {c: n for n in ast.walk(tree) for c in ast.iter_child_nodes(n)}
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute):
                is_save = node.attr == "save" and _names_module(node.value, MODULE, bound.modules)
            else:
                is_save = (
                    isinstance(node, ast.Name)
                    and node.id in bound.saves
                    and isinstance(node.ctx, ast.Load)
                )
            if not is_save:
                continue
            at = f"{path}:{node.lineno}"
            call = parents.get(node)
            if not (isinstance(call, ast.Call) and call.func is node):
                failures.append(f"{at}: the registry's save is referenced, not called")
                continue
            saves.append(Save(path, node.lineno, _outermost(node, parents)))
            placed = _placed(call, parents)
            if placed is None:
                failures.append(f"{at}: the save is not under the bot's lock ({LOCK})")
                continue
            failures += [
                f"{at}: the save (line {site.lineno}) is not run to its end ({TO_ITS_END})"
                for site in placed
                if not _run_to_its_end(site, parents)
            ]
    return sorted(saves, key=lambda save: (save.path, save.line)), sorted(failures)


def _is_table(node: ast.expr | None, bound: Bound) -> bool:
    """Whether `node` is the bots' table: its name, or the registry's `TABLE`."""
    if isinstance(node, ast.Constant):
        return node.value in (TABLE, TABLE.partition(".")[2])
    if isinstance(node, ast.Attribute):
        return node.attr == "TABLE" and _names_module(node.value, MODULE, bound.modules)
    return isinstance(node, ast.Name) and node.id in bound.tables


def writers(sources: Mapping[str, str]) -> list[str]:
    """Each write of the bots' table outside the registry and its store, as `path:line`: a
    call of `CALL_WRITES` whose table (the first argument, `table=` or `table_name=`) is
    that table, and a statement text that inserts into it or updates it, an f-string that
    formats the registry's `TABLE` included."""
    found: list[str] = []
    for path, text in sorted(sources.items()):
        if path in (REGISTRY_PATH, STORE_PATH):
            continue
        tree = ast.parse(text, filename=path)
        bound = _bound(path, tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and _callee(node) in CALL_WRITES:
                named = [k.value for k in node.keywords if k.arg in ("table", "table_name")]
                hit = _is_table(next(iter([*node.args, *named]), None), bound)
            elif isinstance(node, ast.JoinedStr):
                parts = [
                    str(v.value) if isinstance(v, ast.Constant) else TABLE
                    for v in node.values
                    if isinstance(v, ast.Constant) or _is_table(getattr(v, "value", None), bound)
                ]
                hit = bool(_WRITES_TABLE.search("".join(parts)))
            else:
                hit = isinstance(node, ast.Constant) and bool(
                    isinstance(node.value, str) and _WRITES_TABLE.search(node.value)
                )
            if hit:
                found.append(f"{path}:{node.lineno}")
    return sorted(set(found))  # an f-string and its literal part are one write


@dataclass(frozen=True)
class StoreUse:
    """One name of the Postgres store other than its reads: where it is used, the
    outermost function around it and the name."""

    path: str
    line: int
    function: str
    name: str


def store_uses(sources: Mapping[str, str]) -> list[StoreUse]:
    """Each name of the Postgres store used in `sources` that is not one of `STORE_READS`."""
    found: list[StoreUse] = []
    for path, text in sorted(sources.items()):
        tree = ast.parse(text, filename=path)
        parents: Parents = {c: n for n in ast.walk(tree) for c in ast.iter_child_nodes(n)}
        modules = _module_names(tree, STORE)
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute):
                names = [node.attr] if _names_module(node.value, STORE_MODULE, modules) else []
            elif isinstance(node, ast.ImportFrom) and _imported_from(path, node) == STORE:
                names = [a.name for a in node.names]
            else:
                continue
            found += [
                StoreUse(path, node.lineno, _outermost(node, parents), name)
                for name in names
                if name not in STORE_READS
            ]
    return sorted(found, key=lambda use: (use.path, use.line, use.name))


def _repository() -> dict[str, str]:
    """Every source under the scanned folders that names the registry module, its store or
    the bots' table."""
    sources = {}
    for folder in SCANNED:
        for file in sorted((REPO / folder).rglob("*.py")):
            path, text = file.relative_to(REPO).as_posix(), file.read_text(encoding="utf-8")
            # Every import form of the registry or its store holds the word; the registry
            # itself need not.
            if MODULE in text or TABLE.partition(".")[2] in text or path == REGISTRY_PATH:
                sources[path] = text
    return sources


def test_every_save_of_a_bot_runs_to_its_end_under_the_bots_lock() -> None:
    saves, failures = census(_repository())
    assert failures == []
    found = {(save.path, save.function) for save in saves}
    assert {
        (REGISTRY_PATH, "forget_namespace"),  # a release
        ("server/identity/app/account_admin.py", "_save_checked"),  # a create or replace
        ("server/identity/app/account_admin.py", "disable_bot"),
    } <= found


_HEAD = """
import asyncio
from contextlib import AsyncExitStack
from server.auth import machines
from server.auth.grant_claims import bot_change, to_its_end_within_claims
"""

_HELD = (
    _HEAD
    + """
async def under_the_lock(bot, by):
    async with bot_change(bot["name"]):
        await to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")

async def on_the_exit_stack(bot, by):
    async def save():
        await machines.save(bot, by=by, active=True)

    async with AsyncExitStack() as held:
        await held.enter_async_context(bot_change(bot["name"]))
        try:
            await to_its_end_within_claims(save(), name="x")
        finally:
            pass
"""
)

_MISSES = {
    "a save after the lock's block": (
        """
async def change(bot, by):
    async with bot_change(bot["name"]):
        pass
    await to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")
""",
        "not under the bot's lock",
    ),
    "a local save called after the block": (
        """
async def change(bot, by):
    async def save():
        await machines.save(bot, by=by, active=True)

    async with bot_change(bot["name"]):
        pass
    await to_its_end_within_claims(save(), name="x")
""",
        "not under the bot's lock",
    ),
    "a local save called before the lock is entered on the exit stack": (
        """
async def change(bot, by):
    async def save():
        await machines.save(bot, by=by, active=True)

    async with AsyncExitStack() as held:
        await to_its_end_within_claims(save(), name="x")
        await held.enter_async_context(bot_change(bot["name"]))
""",
        "not under the bot's lock",
    ),
    "a local save handed on by name": (
        """
async def change(bot, by, run):
    async def save():
        await machines.save(bot, by=by, active=True)

    async with bot_change(bot["name"]):
        await run(save)
""",
        "not under the bot's lock",
    ),
    "a save awaited plainly under the lock": (
        """
async def change(bot, by):
    async with bot_change(bot["name"]):
        await machines.save(bot, by=by, active=True)
""",
        "not run to its end",
    ),
    "a lock entered on another stack": (
        """
async def change(bot, by, other):
    async with AsyncExitStack() as held:
        await other.enter_async_context(bot_change(bot["name"]))
        await to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")
""",
        "not under the bot's lock",
    ),
    "the registry's save handed on by name": (
        """
async def change(bot, by, run):
    async with bot_change(bot["name"]):
        await run(machines.save, bot)
""",
        "referenced, not called",
    ),
    "the helper's call built under the lock and awaited after it": (
        """
async def change(bot, by):
    async with bot_change(bot["name"]):
        write = to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")
    await write
""",
        "not run to its end",
    ),
    "the helper's call handed to a task": (
        """
async def change(bot, by):
    async with bot_change(bot["name"]):
        task = asyncio.create_task(
            to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")
        )
    await task
""",
        "not run to its end",
    ),
    "the helper's call returned out of the lock's block": (
        """
async def change(bot, by):
    async with bot_change(bot["name"]):
        return to_its_end_within_claims(machines.save(bot, by=by, active=True), name="x")
""",
        "not run to its end",
    ),
}


def test_the_made_up_saves_that_hold_the_rules_pass() -> None:
    saves, failures = census({"server/made_up.py": _HELD})
    assert failures == []
    assert [save.function for save in saves] == ["under_the_lock", "on_the_exit_stack"]


@pytest.mark.parametrize("miss", sorted(_MISSES))
def test_a_made_up_save_that_misses_a_rule_fails(miss: str) -> None:
    source, reason = _MISSES[miss]
    _, failures = census({"server/made_up.py": _HEAD + source})
    line = next(
        n for n, text in enumerate((_HEAD + source).splitlines(), 1) if "machines.save" in text
    )
    assert len(failures) == 1, failures
    assert failures[0].startswith(f"server/made_up.py:{line}: ") and reason in failures[0]


@pytest.mark.parametrize(
    "bound, call",
    [
        ("from server.auth import machines", "machines.save(bot, by=by, active=True)"),
        ("from server.auth import machines as registry", "registry.save(bot, by=by, active=True)"),
        ("import server.auth.machines", "server.auth.machines.save(bot, by=by, active=True)"),
        ("import server.auth.machines as registry", "registry.save(bot, by=by, active=True)"),
        ("from server.auth.machines import save", "save(bot, by=by, active=True)"),
        ("from server.auth.machines import save as keep", "keep(bot, by=by, active=True)"),
        ("from . import machines", "machines.save(bot, by=by, active=True)"),
        ("from .machines import save", "save(bot, by=by, active=True)"),
        ("from server import auth", "auth.machines.save(bot, by=by, active=True)"),
        ("import server.auth as auth", "auth.machines.save(bot, by=by, active=True)"),
        ("import server.auth", "server.auth.machines.save(bot, by=by, active=True)"),
        (
            "from server.identity.app.account_admin import machines",
            "machines.save(bot, by=by, active=True)",
        ),
        (
            "from server.identity.app.account_admin import machines as registry",
            "registry.save(bot, by=by, active=True)",
        ),
        (
            "from server.identity.app import account_admin",
            "account_admin.machines.save(bot, by=by, active=True)",
        ),
    ],
)
def test_a_save_is_found_under_every_import_form(bound: str, call: str) -> None:
    source = f"{bound}\n\nasync def change(bot, by):\n    await {call}\n"
    saves, failures = census({"server/auth/made_up.py": source})
    assert [(save.line, save.function) for save in saves] == [(4, "change")]
    assert len(failures) == 1 and "not under the bot's lock" in failures[0]


@pytest.mark.parametrize("star", ["from server.auth.machines import *", "from .machines import *"])
def test_a_star_import_of_the_registry_fails(star: str) -> None:
    source = f"{star}\n\nasync def change(bot, by):\n    await save(bot, by=by, active=True)\n"
    _, failures = census({"server/auth/made_up.py": source})
    assert len(failures) == 1, failures
    assert failures[0].startswith("server/auth/made_up.py:1: ") and "star import" in failures[0]


def test_a_bare_save_is_the_registrys_only_in_its_own_module() -> None:
    source = "async def change(bot, by):\n    await save(bot, by=by, active=True)\n"
    saves, _ = census({REGISTRY_PATH: source})
    assert [save.line for save in saves] == [2]
    assert census({"server/auth/other.py": source}) == ([], [])


def test_a_save_of_another_module_is_not_the_registrys() -> None:
    source = """
from server.auth import machines, other_registry

async def change(row, session):
    await other_registry.save(row)
    await session.save(row)
    machines.subject(row["name"])
"""
    assert census({"server/auth/made_up.py": source}) == ([], [])


def test_no_source_but_the_registry_writes_the_bots_table() -> None:
    sources = _repository()
    assert f'TABLE = "{TABLE}"' in sources[REGISTRY_PATH]
    assert writers(sources) == []


def test_only_the_registry_writes_through_its_postgres_store() -> None:
    uses = store_uses(_repository())
    assert [(use.path, use.function, use.name) for use in uses] == [
        (REGISTRY_PATH, "save", "save"),
        (REGISTRY_PATH, "copy_step", "copy_rows"),
    ], uses


@pytest.mark.parametrize(
    "bound, store, call, name",
    [
        ("from server.auth import pg_machines", "pg_machines", "save(row)", "save"),
        ("from server.auth import pg_machines as pgm", "pgm", "save(row)", "save"),
        ("import server.auth.pg_machines", "server.auth.pg_machines", "save(row)", "save"),
        ("import server.auth.pg_machines as store", "store", "save(row)", "save"),
        ("from . import pg_machines", "pg_machines", "copy_rows(conn, [row])", "copy_rows"),
        ("from server import auth", "auth.pg_machines", "copy_rows(conn, [row])", "copy_rows"),
        ("from server.cli.instance_export import pg_machines", "pg_machines", "save(row)", "save"),
    ],
)
def test_a_made_up_write_through_the_postgres_store_is_found(
    bound: str, store: str, call: str, name: str
) -> None:
    source = f"""{bound}

async def change(conn, row):
    await {store}.{call}
    await {store}.get(row["name"], active_only=True)
"""
    uses = store_uses({"server/auth/made_up.py": source})
    assert uses == [StoreUse("server/auth/made_up.py", 4, "change", name)]


@pytest.mark.parametrize(
    "imported, name",
    [
        ("from server.auth.pg_machines import save", "save"),
        ("from server.auth.pg_machines import copy_rows as copy", "copy_rows"),
        ("from .pg_machines import STEP, save", "save"),
        ("from server.auth.pg_machines import *", "*"),
    ],
)
def test_a_made_up_import_of_the_postgres_stores_writes_is_found(imported: str, name: str) -> None:
    uses = store_uses({"server/auth/made_up.py": f"{imported}\n"})
    assert uses == [StoreUse("server/auth/made_up.py", 1, "<module>", name)]


def test_the_postgres_stores_reads_and_another_modules_save_are_not_found() -> None:
    source = """
from server.auth import other_store, pg_machines
from server.auth.pg_machines import STEP, listed

async def read(row):
    await pg_machines.active(row["name"])
    await pg_machines.naming(row["org"], row["namespace"], active_only=True)
    await other_store.save(row)
"""
    assert store_uses({"server/auth/made_up.py": source}) == []


_WRITER_HEAD = """
from server.auth import machines
from server.auth.machines import TABLE

async def write(ch, conn, row, path):
"""

_WRITES = {
    "an insert of the registry's TABLE": "await ch.insert(machines.TABLE, [row])",
    "an insert of the TABLE imported from the registry": "await ch.insert(TABLE, [row])",
    "an insert of the table by its name": 'await ch.insert("loom.machine_identities", [row])',
    "an insert with the table as a keyword": "await ch.insert(rows=[row], table=machines.TABLE)",
    "a statement text": (
        """await ch.execute("INSERT INTO loom.machine_identities (name) VALUES ('x')")"""
    ),
    "a ClickHouse statement text that names the table after TABLE": (
        """await ch.execute("INSERT INTO TABLE loom.machine_identities (name) VALUES ('x')")"""
    ),
    "a bulk copy of records": (
        'await conn.copy_records_to_table("machine_identities", schema_name="loom", records=[row])'
    ),
    "a bulk copy with the table as a keyword": (
        'await conn.copy_to_table(table_name="machine_identities", schema_name="loom", source=path)'
    ),
    "a statement text that formats the registry's TABLE": (
        """await ch.execute(f"INSERT INTO {machines.TABLE} (name) VALUES ({row!r})")"""
    ),
    "an update in place": (
        """await conn.execute("UPDATE loom.machine_identities SET active = false")"""
    ),
    "an update in place that formats the registry's TABLE": (
        """await conn.execute(f"UPDATE {machines.TABLE} SET active = false WHERE name = $1")"""
    ),
    "a ClickHouse update": (
        """await ch.execute("ALTER TABLE machine_identities UPDATE active = 0 WHERE name = 'x'")"""
    ),
}


@pytest.mark.parametrize("write", sorted(_WRITES))
def test_a_made_up_write_of_the_bots_table_outside_the_registry_fails(write: str) -> None:
    source = f"{_WRITER_HEAD}    {_WRITES[write]}\n"
    assert writers({"server/made_up.py": source}) == ["server/made_up.py:6"]
    assert writers({REGISTRY_PATH: source}) == []  # the registry is the table's writer


def test_a_read_an_erasure_and_another_tables_insert_are_not_writes_of_the_bots_table() -> None:
    source = """
from server.auth import machines
from server.auth import other_registry

EXEMPT = {"loom.machine_identities": "auth plane"}

async def change(ch, conn, row):
    await ch.query_all(f"SELECT name FROM {machines.TABLE} FINAL")
    await ch.query_all("SELECT active FROM loom.machine_identities FINAL")
    await ch.execute("ALTER TABLE loom.machine_identities DELETE WHERE org = {org:String}")
    await ch.insert("loom.namespaces", [row])
    await ch.insert(other_registry.TABLE, [row])
    await conn.copy_records_to_table("cursor_entries", schema_name="loom", records=[row])
    await ch.execute(f"INSERT INTO {other_registry.TABLE} (name) VALUES ({row!r})")
"""
    assert writers({"server/auth/made_up.py": source}) == []
