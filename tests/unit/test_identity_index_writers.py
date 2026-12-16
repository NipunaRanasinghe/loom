"""The writers the router's email-to-org index follows (docs/architecture/cells.md,
"Platform sign-in"): every function that writes a row of `loom.namespaces` or
`loom.sso_links` is classed here, so a new writer of an account's contact email, its
active flag or its link state cannot land without saying how the index learns of it."""

from __future__ import annotations

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# posts: it posts the index itself (identity_index), before an account write or after a
# removal. carries: it rewrites a row with its contact email, active flag and link state as
# it read them, or a soft-deleted row it puts back. no_email: the rows it writes name no
# contact email (agents, collections, code and tracker namespaces, adopted names).
# reindex: the instance import, which reconciles every org it wrote at its end.
WRITERS = {
    "server/auth/self_signup.py:provision_account": "posts",
    "server/auth/sso_links.py:_write": "posts",  # link and unlink post around it
    "server/identity/app/account_admin.py:link_account": "posts",
    "server/identity/app/claim_release.py:_release": "posts",  # release_claim, after
    "server/identity/app/namespace.py:delete_namespace": "posts",
    "server/identity/app/namespace.py:_write_registered": "posts",  # an active flip
    "server/identity/app/namespace_snapshot.py:handle_namespace_restore": "posts",
    "server/cli/instance_import.py:_insert_admitted": "reindex",
    "server/cli/instance_import.py:_narrow": "reindex",
    "server/cli/instance_import.py:_links": "reindex",
    "server/identity/app/collection_budgets.py:handle_collection_budget_set": "carries",
    "server/identity/app/collections.py:_give_title": "carries",
    "server/identity/app/conversation_logging.py:set_conversation_logging": "carries",
    "server/identity/app/password_link.py:set_password": "carries",
    "server/identity/app/registration.py:_write": "carries",
    "server/code/app/repo_admin.py:_write_directory_access": "carries",
    "server/code/app/index/registry.py:_write_again": "no_email",
    "server/code/app/index/registry.py:insert_first_row": "no_email",
    "server/cli/hygiene.py:_adopt_run": "no_email",
    "server/identity/app/agent_claim.py:_write": "no_email",
    "server/identity/app/collections.py:_write_new": "no_email",
    "server/identity/app/namespace_autoregister.py:ensure_registered": "no_email",
    "server/tracker/app/registry.py:ensure_tracker_registered": "no_email",
}

_TABLES = re.compile(r'"loom\.(namespaces|sso_links)"|INSERT INTO loom\.(namespaces|sso_links)\b')


def _writers() -> set[str]:
    found = set()
    for path in sorted((ROOT / "server").rglob("*.py")):
        rel = path.relative_to(ROOT).as_posix()
        text = path.read_text()
        tree = ast.parse(text)
        functions = [
            n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef)
        ]
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            if getattr(node.func, "attr", "") not in ("insert", "command", "execute"):
                continue
            first = ast.get_source_segment(text, node.args[0]) or ""
            own_table = rel == "server/auth/sso_links.py" and first == "TABLE"
            if not (_TABLES.search(first) or own_table):
                continue
            inside = [f for f in functions if f.lineno <= node.lineno <= (f.end_lineno or 0)]
            if inside:
                found.add(f"{rel}:{max(inside, key=lambda f: f.lineno).name}")
    return found


def test_every_writer_of_an_account_row_is_classed() -> None:
    writers = _writers()
    assert sorted(writers - set(WRITERS)) == [], "class each new writer in WRITERS"
    assert sorted(set(WRITERS) - writers) == [], "drop WRITERS entries no code has"


def _source(key: str) -> str:
    path, name = key.split(":")
    tree = ast.parse((ROOT / path).read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name:
            return ast.unparse(node)
    raise AssertionError(key)


def test_a_posting_writer_posts() -> None:
    callers = {
        "server/auth/sso_links.py:_write": ["server/auth/sso_links.py:link"],
        "server/identity/app/claim_release.py:_release": [
            "server/identity/app/claim_release.py:release_claim"
        ],
        "server/identity/app/namespace.py:_write_registered": [
            "server/identity/app/namespace.py:handle_namespace_register"
        ],
    }
    for key, how in WRITERS.items():
        if how != "posts":
            continue
        sources = [_source(k) for k in callers.get(key, [key])]
        assert any("identity_index." in s for s in sources), key


def test_the_import_reindexes_its_orgs() -> None:
    assert "_reindex(" in _source("server/cli/instance_import.py:apply")
