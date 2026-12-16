"""The tenant-isolation check: both isolation files, whole, in every mode, with auth on.

`tests/integration/test_cross_principal_leakage.py` and `test_read_scope_isolation.py`
are the registry-driven checks of tenant isolation (AGENTS.md). ci.yml's
`tenant-isolation` job runs them, and nothing else, once per server mode (ClickHouse,
Postgres 16 and 18), and `tenant-isolation-lite` once on Loom Lite's embedded chDB. This
census reads ci.yml and the two files and fails when:

- a mode has no check, a check runs with auth off, or a Postgres check runs under
  another storage authority;
- a check's command names another file, narrows one (`-k`, `-m`, `--deselect`, `::`) or,
  on Lite, leaves out `--auth`;
- another job or step runs either file, by its path or through a directory a test command
  names without `--ignore` for the file (a test command that names no path runs pyproject's
  `testpaths`, `tests`);
- an isolation file composes a store write of its own (`.command(`, or `INSERT INTO`,
  `ALTER TABLE`, `DELETE FROM` or `TRUNCATE` in its text), or inserts a row straight
  into a table whose rows the Postgres authority holds (`_held_then` alone does, on a
  server without that authority): a new version of a row is written through Loom's
  store, which writes it where the mode decides it (a revision over the Postgres head
  under the Postgres authority), never derived from a ClickHouse copy;
- an isolation file excuses an op from a walk (`_UNBUILDABLE`), or runs an event loop
  of its own (`asyncio.run`) instead of `tests/integration/_in_process.py`, which
  closes the Postgres pool a store call opens.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
FILES = (
    "tests/integration/test_cross_principal_leakage.py",
    "tests/integration/test_read_scope_isolation.py",
)
SERVERS, LITE = "tenant-isolation", "tenant-isolation-lite"
# Each server mode, with the Postgres major it runs.
SERVER_MODES = {"clickhouse": None, "postgres-16": "16", "postgres-18": "18"}
_HARNESS = "python -m tests.integration._lite_server"
# What starts a test command, by base name so a venv's `.venv/bin/pytest` counts: pytest,
# or the Lite harness, which passes its other arguments on to pytest.
_RUNNERS = {"pytest", _HARNESS.split()[-1]}
_NARROWED = re.compile(r"(^|\s)(-k|-m|--deselect)(\s|=|$)|::")
# The directories that hold the two files: a test command naming one runs them.
_PARENTS = {".", "tests", "tests/integration"}
# The ClickHouse tables whose rows the Postgres authority holds: a row inserted there
# directly is one the authority never held.
_AUTHORITY_TABLES = {"loom.memory", "loom.memory_embeddings"}
# The one helper that inserts such a row, after it read that the server has no Postgres
# authority.
_AUTHORITY_CHECKED = "_held_then"
_WRITE = re.compile(r"\b(INSERT\s+INTO|ALTER\s+TABLE|DELETE\s+FROM|TRUNCATE)\b", re.IGNORECASE)


def _jobs() -> dict[str, Any]:
    jobs: dict[str, Any] = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
    return jobs


def _runs(job: dict[str, Any]) -> list[tuple[str, str]]:
    return [(step.get("name", ""), step.get("run", "")) for step in job.get("steps", [])]


def _commands(job: dict[str, Any]) -> list[str]:
    """The job's test commands: pytest, or the Lite harness that runs it."""
    return [run for _, run in _runs(job) if "pytest" in run or _HARNESS in run]


def test_every_mode_is_a_check_with_auth_on() -> None:
    jobs = _jobs()
    servers = jobs[SERVERS]
    cells = {
        cell["mode"]: cell.get("postgres") for cell in servers["strategy"]["matrix"]["include"]
    }
    assert cells == SERVER_MODES
    assert servers["name"] == "tenant isolation (${{ matrix.mode }})"
    assert servers["env"]["LOOM_AUTH_REQUIRED"] == "true"
    assert "LOOM_AUTH_REQUIRED" not in str(servers["steps"])
    postgres = [step["run"] for step in servers["steps"] if step.get("if") == "matrix.postgres"]
    assert any("LOOM_STORAGE_AUTHORITY=postgres" in run for run in postgres)
    assert jobs[LITE]["name"] == "tenant isolation (chdb)"


def test_each_check_runs_both_files_whole_and_nothing_else() -> None:
    jobs = _jobs()
    (servers,) = _commands(jobs[SERVERS])
    (lite,) = _commands(jobs[LITE])
    assert servers.startswith("pytest "), servers
    assert lite.startswith(f"{_HARNESS} "), lite
    assert "--auth" in lite.split(), lite
    for command in (servers, lite.removeprefix(_HARNESS)):
        assert sorted(re.findall(r"tests/integration/\S+", command)) == sorted(FILES), command
        assert not _NARROWED.search(command), command


def _is_runner(word: str) -> bool:
    """Whether a command word starts a test command, by its base name and without quotes."""
    return PurePosixPath(word.strip("\"'")).name in _RUNNERS


def _test_commands(run: str) -> list[list[str]]:
    """The arguments of each test command in a step's script."""
    found = []
    for line in run.replace("\\\n", " ").splitlines():
        if line.lstrip().startswith("#"):
            continue
        for command in re.split(r"&&|\|\||[;|]", line):
            words = command.split()
            start = next((i for i, w in enumerate(words) if _is_runner(w)), None)
            # `pip install pytest` installs the runner and runs nothing.
            if start is not None and "install" not in words[:start]:
                found.append(words[start + 1 :])
    return found


def _path(word: str) -> str:
    """A command word as a path in the checkout: no quotes, node id or leading `./`."""
    return word.strip("\"'").split("::")[0].rstrip("/").removeprefix("./") or "."


def strays(run: str) -> list[str]:
    """What a step outside the tenant-isolation jobs runs of the two files: a file it names,
    or one under a directory a test command names without `--ignore` for it. A test command
    that names no path runs `tests` (pyproject's `testpaths`; the Lite harness's default,
    `tests/integration`, holds the same two files)."""
    named = [
        path for w in run.split() for path in FILES if path in w and not w.startswith("--ignore=")
    ]
    for args in _test_commands(run):
        ignored = {_path(a.removeprefix("--ignore=")) for a in args if a.startswith("--ignore=")}
        # An option's value, such as `-n auto`, is no path in the checkout.
        paths = {_path(a) for a in args if not a.startswith("-") and (ROOT / _path(a)).exists()}
        if _PARENTS & (paths or {"tests"}):
            named += [path for path in FILES if path not in ignored]
    return named


def test_no_other_job_runs_the_isolation_files() -> None:
    found = {
        (name, step): strays(run)
        for name, job in _jobs().items()
        if name not in (SERVERS, LITE)
        for step, run in _runs(job)
    }
    assert {where: paths for where, paths in found.items() if paths} == {}


def test_a_stray_run_of_the_files_is_found() -> None:
    ignored = " ".join(f"--ignore={path}" for path in FILES)
    assert strays(f"pytest -q {FILES[0]}") == [FILES[0]]
    assert strays("pytest tests/integration -q -m oldest_clickhouse") == list(FILES)
    assert strays(".venv/bin/pytest tests/integration -q") == list(FILES)
    assert strays('"$PWD/.venv/bin/pytest" -q tests/') == list(FILES)
    assert strays("uv pip install pytest pytest-asyncio") == []
    assert strays("pip install --upgrade pytest") == []
    assert strays(f"pytest -q tests/integration/ {ignored}") == []
    assert strays("ruff check tests") == []
    # With no path, pytest runs `tests`, and the Lite harness `tests/integration`.
    assert strays("pytest -q") == list(FILES)
    assert strays("pytest -n auto") == list(FILES)
    assert strays(f"{_HARNESS} --auth") == list(FILES)
    assert strays(f"{_HARNESS} -q -n auto tests/integration") == list(FILES)
    assert strays("pytest .") == list(FILES)
    assert strays("pytest -q ./tests/integration") == list(FILES)
    dotted = " ".join(f"--ignore=./{path}" for path in FILES)
    assert strays(f"pytest -q {dotted}") == []
    assert strays("uv sync --locked\npytest \\\n  -q -p no:randomly tests/unit") == []


def violations(source: str) -> list[str]:
    """What an isolation file holds that this census refuses, by line."""
    found = []
    tree = ast.parse(source)
    checked = {
        id(node)
        for fn in ast.walk(tree)
        if isinstance(fn, ast.FunctionDef) and fn.name == _AUTHORITY_CHECKED
        for node in ast.walk(fn)
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id == "_UNBUILDABLE":
            found.append(f"{node.lineno}: an excused op list")
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if _WRITE.search(node.value):
                found.append(f"{node.lineno}: a store write in its text")
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            func, owner = node.func, node.func.value
            if func.attr == "command":
                found.append(f"{node.lineno}: a store command")
            table = node.args[0] if node.args else None
            if (
                func.attr == "insert"
                and isinstance(table, ast.Constant)
                and table.value in _AUTHORITY_TABLES
                and id(node) not in checked
            ):
                found.append(f"{node.lineno}: an insert into {table.value}")
            if func.attr == "run" and isinstance(owner, ast.Name) and owner.id == "asyncio":
                found.append(f"{node.lineno}: asyncio.run")
    return sorted(set(found))


def test_the_isolation_files_write_no_store_and_run_no_loop_of_their_own() -> None:
    found = {path: violations((ROOT / path).read_text()) for path in FILES}
    assert found == {path: [] for path in FILES}, found


def test_each_refused_shape_is_found() -> None:
    source = """
_UNBUILDABLE = {"memory.apply": "nested"}
ch.command("SELECT 1")
SQL = "insert into loom.memory SELECT * FROM loom.memory FINAL"
asyncio.run(main())
ch_client.insert("loom.memory", rows, column_names=names)
ch_client.insert("loom.memory_embeddings", rows, column_names=names)
"""
    assert violations(source) == [
        "2: an excused op list",
        "3: a store command",
        "4: a store write in its text",
        "5: asyncio.run",
        "6: an insert into loom.memory",
        "7: an insert into loom.memory_embeddings",
    ]
    allowed = """
ch.query("SELECT 1")
_in_process.run(read)
ch_client.insert("loom.read_receipts", rows, column_names=names)
sys.path.insert(0, root)
def _held_then(ch_client, row):
    ch_client.insert("loom.memory", [list(row.values())], column_names=list(row))
"""
    assert violations(allowed) == []
