"""Every answer of the code plane makes its freshness block across its reads.

`index_as_of` says what the index is at the moment it is called. An answer reads its
rows before that, so for an entry another Loom instance indexes it takes the shipment
marks before its first read and hands them to the block (`since`). The three helpers in
`server/code/app/common.py` do that, and this sweep holds every reference to
`index_as_of` in the server to them: a handler that calls it on its own, or imports it
under another name, makes a block that says nothing of the rows the handler read.
"""

from __future__ import annotations

import ast
from collections import Counter
from pathlib import Path

SERVER = Path(__file__).resolve().parents[2] / "server"
HELPERS = {"as_of_watch", "as_of_beside", "as_of_across"}

# (file under server/, function) -> why its direct call stands for no rows read before it
DIRECT = {
    ("code/app/common.py", "_trace_as_of"): (
        "the stamp of a trace row, written after the answer: it describes no rows returned"
    ),
    ("code/app/files.py", "handle_code_files"): (
        "the answer for a path outside the indexed prefixes: it reads no index row"
    ),
    ("code/app/grep.py", "_code_grep"): (
        "the answer for a path outside the indexed prefixes: it reads no index row"
    ),
    ("code/app/search/handler.py", "_code_search"): (
        "the answer for a path outside the indexed prefixes: it reads no index row"
    ),
}


def _functions(tree: ast.AST) -> dict[int, str]:
    """Every node's id -> the name of the innermost function that holds it."""
    held: dict[int, str] = {}

    def walk(node: ast.AST, name: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = name
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                inner = child.name
            held[id(child)] = inner
            walk(child, inner)

    walk(tree, "")
    return held


def _direct_references(tree: ast.AST) -> list[str]:
    """The function of each import of `index_as_of` under another name, then of each
    reference to it that is neither handed to a helper nor called with `since`."""
    through: set[int] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        called = node.func
        name = called.id if isinstance(called, ast.Name) else getattr(called, "attr", "")
        if name in HELPERS and node.args:
            through.add(id(node.args[0]))
        elif name == "index_as_of" and any(k.arg == "since" for k in node.keywords):
            through.add(id(called))
    held = _functions(tree)
    renamed = [
        held[id(node)]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in node.names
        if alias.name.split(".")[-1] == "index_as_of" and alias.asname not in (None, alias.name)
    ]
    return renamed + [
        held[id(node)]
        for node in ast.walk(tree)
        if (
            (isinstance(node, ast.Name) and node.id == "index_as_of")
            or (isinstance(node, ast.Attribute) and node.attr == "index_as_of")
        )
        and id(node) not in through
    ]


def test_every_freshness_block_is_made_across_the_reads_of_its_answer() -> None:
    found: Counter[tuple[str, str]] = Counter()
    for file in sorted(SERVER.rglob("*.py")):
        tree = ast.parse(file.read_text())
        for function in _direct_references(tree):
            found[(file.relative_to(SERVER).as_posix(), function)] += 1
    # one direct call in each function listed, and no other anywhere in the server
    assert dict(found) == dict.fromkeys(DIRECT, 1)
    assert all(DIRECT.values())


def test_the_sweep_sees_a_block_made_on_its_own() -> None:
    """The sweep's own cases: an import under another name, a bare call and a
    module-qualified one are found, a call with `since` and a reference handed to a
    helper are not."""
    source = """
from server.code.app.common import index_as_of as block_of

async def bare(repo, org, ns):
    return await index_as_of(repo, org, ns)

async def qualified(repo, org, ns):
    return await common.index_as_of(repo, org, ns)

async def across(repo, org, ns, watch, read):
    block = await index_as_of(repo, org, ns, since=watch)
    held = await as_of_watch(index_as_of, repo, org, ns)
    out, as_of = await common.as_of_across(common.index_as_of, repo, org, ns, read)
    return block, held, out, as_of, await as_of_beside(index_as_of, repo, org, ns)
"""
    assert _direct_references(ast.parse(source)) == ["", "bare", "qualified"]


def test_a_module_that_resolves_at_commit_confirms_it_after_its_reads() -> None:
    """`at_commit.resolve` finds an entry another Loom instance indexes at its head before
    the answer reads a row; `at_commit.confirm` asks again after the last one. A module
    that resolves a commit and never confirms it serves the head over whatever a shipment
    wrote in between."""
    app = SERVER / "code" / "app"
    resolving, confirming = set(), set()
    for file in sorted(app.rglob("*.py")):
        text = file.read_text()
        name = file.relative_to(app).as_posix()
        if "at_commit.resolve(" in text:
            resolving.add(name)
        if "at_commit.confirm(" in text:
            confirming.add(name)
    assert resolving == {"coverage.py", "lead.py", "symbol/gate.py", "symbol/symbol.py", "why.py"}
    # code.why needs no confirm: `confirm` checks only an entry another Loom instance
    # indexes, and code.why's blame has no git mirror for such an entry, so it answers
    # `window_unresolved` before it reads the path's index rows. The indexed head it reads
    # first goes only to the mirror lookup, which returns before using it.
    assert resolving - {"why.py"} <= confirming
