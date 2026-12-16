"""Every statement under server/ that inserts into `loom.memory_embeddings` is listed, and
each sends the batch's vector copies (`vector_index.write_index_rows`) before it.

A defect this fails on: a new insert into `loom.memory_embeddings` that writes a search
document to a namespace whose memory index is built with no row in
`loom.memory_vectors`: a live document no index search can find.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# (file, function) of each insert, and why its rows get their copies first.
SITES: dict[tuple[str, str], str] = {
    ("server/memory/store/inserts.py", "insert_embedding_rows"): (
        "the funnel of memory.set, bulk_set, pg_delivery, reembed, restore, the embedding "
        "worker's stubs and the rest: the admitted rows' copies go first, inside the "
        "publication, so a refused row gets none"
    ),
    ("server/memory/store/shared.py", "insert_shared_embedding"): (
        "a promoted copy's search document, the shared scope's row"
    ),
    ("server/memory/store/pg_shared.py", "insert_vectors"): (
        "under Postgres, a shared copy's search document and its retired rows, sent by its "
        "`shared.publish` job and by a vector repair"
    ),
    ("server/memory/app/consolidate.py", "_vector"): (
        "a consolidation summary's search document, written inside the summary's commit"
    ),
}

_INSERT = re.compile(r"\bINSERT\s+INTO\s+loom\.memory_embeddings\b")
_COPY = "write_index_rows"


def _text(node: ast.AST) -> str:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(str(p.value) for p in node.values if isinstance(p, ast.Constant))
    return ""


def _inserts(node: ast.AST) -> bool:
    if isinstance(node, ast.Call):
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "insert" and node.args:
            return _text(node.args[0]) == "loom.memory_embeddings"
        return False
    return bool(_INSERT.search(_text(node)))


def _copies(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
    return name == _COPY


def _sites(path: Path, root: Path) -> dict[tuple[str, str], bool]:
    """The functions of `path` that insert into the table, each with whether a copy
    call comes before its first insert in the function's source order."""
    rel = str(path.relative_to(root))
    found: dict[tuple[str, str], bool] = {}

    def visit(node: ast.AST, function: ast.AST | None, name: str) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function, name = node, node.name
        if _inserts(node):
            assert function is not None, f"{rel}: an insert at module level"
            before = [
                n
                for n in ast.walk(function)
                if _copies(n) and (n.lineno, n.col_offset) < (node.lineno, node.col_offset)  # type: ignore[attr-defined]
            ]
            found[(rel, name)] = found.get((rel, name), True) and bool(before)
        if isinstance(node, ast.JoinedStr):
            return
        for child in ast.iter_child_nodes(node):
            visit(child, function, name)

    visit(ast.parse(path.read_text()), None, "")
    return found


def _every_site(root: Path = ROOT) -> dict[tuple[str, str], bool]:
    found: dict[tuple[str, str], bool] = {}
    for path in sorted((root / "server").rglob("*.py")):
        found |= _sites(path, root)
    return found


def test_every_insert_into_memory_embeddings_is_listed_and_copies_first() -> None:
    found = _every_site()
    assert set(found) == set(SITES)
    assert all(found.values()), [site for site, ok in found.items() if not ok]
    assert all(SITES.values())


def test_a_planted_insert_fails_the_scan(tmp_path: Path) -> None:
    (tmp_path / "server").mkdir()
    (tmp_path / "server" / "planted.py").write_text(
        "async def sneak(ch):\n    await ch.insert('loom.memory_embeddings', [], settings={})\n"
    )
    assert _every_site(tmp_path) == {("server/planted.py", "sneak"): False}
