"""The repository registry's Postgres head (`server.core.pg_code_repos`): its schema against
the ClickHouse table it mirrors, the store's mode branches, the statements each write sends
in its transaction, the gate before the boot step has passed, the boot copy and the
mirror's rebuild without the sealed token, and the readers outside the code plane."""

from __future__ import annotations

import ast
import contextlib
import importlib
import logging
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server import boot
from server.code.app.index import repo_registry
from server.code.store.index import CodeRepo
from server.core import mode_steps, pg, pg_code_repos, pg_mirrors
from server.core.errors import ValidationError
from server.erasure.store import steps_pg

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "schemas" / "pg_migrations" / "064_code_repos.sql"
ORG = "acme"


def _clickhouse_columns() -> list[tuple[str, str]]:
    text = (ROOT / "schemas" / "schema.sql").read_text()
    body = text.split("CREATE TABLE IF NOT EXISTS loom.code_repos\n(\n", 1)[1].split("\n)", 1)[0]
    out = []
    for line in body.splitlines():
        m = re.match(r"\s*`(\w+)` (.+?)(?: DEFAULT .*)?,?$", line)
        assert m, line
        out.append((m.group(1), m.group(2).rstrip(",")))
    return out


def _postgres_columns() -> list[str]:
    body = MIGRATION.read_text().split("CREATE TABLE IF NOT EXISTS loom.code_repos (", 1)[1]
    body = body.split("\n)", 1)[0]
    return [
        m.group(1)
        for line in body.splitlines()
        if (m := re.match(r" {4}(\w+) ", line)) and m.group(1) != "PRIMARY"
    ]


def test_the_head_has_the_clickhouse_columns_in_their_order() -> None:
    clickhouse = _clickhouse_columns()
    assert [c for c, _ in clickhouse] == _postgres_columns()
    assert clickhouse == list(pg_code_repos.COLUMNS)
    assert pg_code_repos.MIRRORED == tuple(c for c, _ in clickhouse if c != "github_token_enc")
    assert "PRIMARY KEY (org, namespace)" in MIGRATION.read_text()


def _looped(tree: ast.AST, module: Any) -> dict[str, list[Any]]:
    """Each name a `for` statement binds over the values of a dict of its module (`for _,
    step in TABLE.values()`), and every value it takes."""
    out: dict[str, list[Any]] = {}
    for loop in ast.walk(tree):
        if not isinstance(loop, ast.For | ast.AsyncFor) or not isinstance(loop.iter, ast.Call):
            continue
        func = loop.iter.func
        if not (isinstance(func, ast.Attribute) and func.attr == "values"):
            continue
        table = getattr(module, func.value.id, None) if isinstance(func.value, ast.Name) else None
        if not isinstance(table, dict):
            continue
        if isinstance(loop.target, ast.Name):
            out[loop.target.id] = list(table.values())
        elif isinstance(loop.target, ast.Tuple):
            for i, target in enumerate(loop.target.elts):
                if isinstance(target, ast.Name):
                    out[target.id] = [v[i] for v in table.values()]
    return out


def _gated_steps() -> dict[str, list[str]]:
    """Each `require_passed(...)` call under server/, by `<path>:<line>`, and the step names
    its argument resolves to: a constant, a name of its module, a name of a module it
    imports, or each value a loop over a table of its module binds."""
    found = {}
    for path in sorted((ROOT / "server").rglob("*.py")):
        text = path.read_text()
        if "require_passed(" not in text:
            continue
        tree = ast.parse(text)
        module = importlib.import_module(".".join(path.relative_to(ROOT).with_suffix("").parts))
        imported = {
            alias.asname or alias.name: f"{node.module}.{alias.name}"
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom)
            for alias in node.names
        }
        looped = _looped(tree, module)
        for call in ast.walk(tree):
            if not isinstance(call, ast.Call):
                continue
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if name != "require_passed":
                continue
            (arg,) = call.args
            if isinstance(arg, ast.Constant):
                values = [arg.value]
            elif isinstance(arg, ast.Name) and arg.id in looped:
                values = looped[arg.id]
            elif isinstance(arg, ast.Name):
                values = [getattr(module, arg.id)]
            else:
                assert isinstance(arg, ast.Attribute) and isinstance(arg.value, ast.Name), (
                    f"{path}:{call.lineno}: pass a step name this test can resolve"
                )
                values = [getattr(importlib.import_module(imported[arg.value.id]), arg.attr)]
            found[f"{path.relative_to(ROOT)}:{call.lineno}"] = values
    return found


def test_every_gate_names_a_step_the_first_boot_runs() -> None:
    assert pg_code_repos.STEP == boot.COPY_CODE_REPOS
    gated = _gated_steps()
    assert gated, "no require_passed call found"
    unknown = {
        site: step for site, steps in gated.items() for step in steps if step not in boot.MODE_STEPS
    }
    assert unknown == {}
    # The in-use check's gate reads each step from the table of the heads it reads.
    assert any(
        steps == [pg_code_repos.STEP] and "steps_pg" in site for site, steps in gated.items()
    )


# -- fakes ----------------------------------------------------------------------------------


class _Conn:
    """A Postgres connection inside a transaction: records each statement."""

    def __init__(self, sent: list[tuple[str, tuple[Any, ...]]], answer: Any = True) -> None:
        self.sent = sent
        self.answer = answer

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return "OK"

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        if "mirror_deliveries" in sql:
            return 41
        return self.answer


@pytest.fixture
def head(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Postgres mode with the step passed: each transaction's statements, each landed
    wait and each pooled read."""
    state: dict[str, Any] = {"sent": [], "landed": [], "reads": [], "answer": True}

    @contextlib.asynccontextmanager
    async def transaction() -> AsyncIterator[_Conn]:
        yield _Conn(state["sent"], state["answer"])

    async def landed(org: str, seqs: list[int]) -> None:
        state["landed"].append((org, list(seqs)))

    async def fetch(sql: str, *args: Any) -> list[Any]:
        state["reads"].append((sql, args))
        return []

    async def fetchval(sql: str, *args: Any) -> Any:
        state["reads"].append((sql, args))
        return 0

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "transaction", transaction)
    monkeypatch.setattr(pg, "fetch", fetch)
    monkeypatch.setattr(pg, "fetchval", fetchval)
    monkeypatch.setattr(pg_mirrors, "landed", landed)
    monkeypatch.setattr(pg_mirrors, "_mirrors", {pg_code_repos.TABLE: pg_code_repos.MIRROR})
    monkeypatch.setattr(mode_steps, "_passed", {pg_code_repos.STEP})
    return state


class _RefusingClickHouse:
    """A ClickHouse client that fails any statement."""

    async def query_all(self, *a: Any, **k: Any) -> Any:
        raise AssertionError("no ClickHouse statement under Postgres")

    query_one = execute = insert = query_all


# -- writes ---------------------------------------------------------------------------------


def test_a_write_replaces_the_row_whole_and_postgres_sets_its_version() -> None:
    sql = pg_code_repos._upsert_sql(["org", "namespace", "repo"])
    assert "ON CONFLICT (org, namespace) DO UPDATE SET" in sql
    assert "github_token_enc = EXCLUDED.github_token_enc" in sql  # a column left out: default
    assert "version = GREATEST(c.version + 1, (extract(epoch FROM clock_timestamp())" in sql
    assert "updated_at = EXCLUDED.updated_at" not in sql


async def test_an_add_owes_its_delivery_in_its_transaction_and_waits_when_restricted(
    head: dict[str, Any],
) -> None:
    await repo_registry.insert_entry(
        org=ORG,
        namespace="code-a",
        repo="o/a",
        branch="main",
        classification="restricted",
        join_policy="approval",
        github_token="t",
        path_prefixes=[],
        exclude=[],
        created_by="ann",
        ch=_RefusingClickHouse(),
    )
    (upsert, upsert_args), (owe, owe_args) = head["sent"]
    assert upsert.startswith("INSERT INTO loom.code_repos AS c") and "ON CONFLICT" in upsert
    columns = upsert.split("(", 1)[1].split(")", 1)[0].split(", ")
    # Postgres sets the version and the update time: the writer sends neither.
    assert columns[-2:] == ["version", "updated_at"]
    assert len(upsert_args) == len(columns) - 2
    assert "mirror_deliveries" in owe and owe_args == (ORG, pg_code_repos.TABLE, ["code-a"])
    assert head["landed"] == [(ORG, [41])]
    # The token is sealed in the head; no read of the previous row.
    assert any(isinstance(a, str) and a.startswith("gAAAA") for a in upsert_args)
    assert head["reads"] == []


async def test_a_standard_add_and_a_retirement_only_owe(head: dict[str, Any]) -> None:
    await CodeRepo(_RefusingClickHouse()).insert_code_repo_row(
        {"org": ORG, "namespace": "code-b", "classification": "standard"}
    )
    await CodeRepo(_RefusingClickHouse()).insert_code_repo_row(
        {"org": ORG, "namespace": "code-c", "classification": "restricted", "active": False}
    )
    assert head["landed"] == []
    assert len(head["sent"]) == 4


async def test_text_postgres_cannot_store_is_refused_before_any_write(
    head: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError, match="path_prefixes"):
        await pg_code_repos.put({"org": ORG, "namespace": "n", "path_prefixes": ["a\x00b"]})
    assert head["sent"] == []


async def test_an_access_change_on_a_current_row_changes_its_access_fields_in_place(
    head: dict[str, Any],
) -> None:
    cfg = repo_registry.row_to_config({"org": ORG, "namespace": "code-a", "repo": "o/a"})
    current = {"org": ORG, "namespace": "code-a", "github_token_enc": "read-before"}
    await repo_registry.upsert_access(
        cfg,
        classification="restricted",
        join_policy="closed",
        created_by="ann",
        current=current,
        ch=_RefusingClickHouse(),
    )
    (update, args), (owe, _) = head["sent"]
    assert update.startswith("UPDATE loom.code_repos AS c SET classification = $3")
    assert "github_token_enc" not in update  # a token resealed since the read stays
    assert args == (ORG, "code-a", "restricted", "closed", "ann")
    assert "mirror_deliveries" in owe and head["landed"] == [(ORG, [41])]


async def test_an_access_change_with_no_row_to_change_writes_the_configured_one(
    head: dict[str, Any],
) -> None:
    cfg = repo_registry.row_to_config({"org": ORG, "namespace": "code-a", "repo": "o/a"})
    await repo_registry.upsert_access(
        cfg, classification="standard", join_policy="open", created_by="ann", current=None
    )
    ((upsert, _), _) = head["sent"]
    assert upsert.startswith("INSERT INTO loom.code_repos")


async def test_a_removal_is_one_update_and_false_with_no_active_row(
    head: dict[str, Any],
) -> None:
    repo = CodeRepo(_RefusingClickHouse())
    assert await repo.deactivate_code_repo(ORG, "code-a")
    (update, args), (owe, _) = head["sent"]
    assert "SET active = false" in update and update.endswith("AND active RETURNING true")
    assert "mirror_deliveries" in owe and head["landed"] == []
    head["sent"].clear()
    head["answer"] = None
    assert not await pg_code_repos.deactivate(ORG, "gone")
    assert len(head["sent"]) == 1  # no delivery owed


# -- reads ----------------------------------------------------------------------------------


async def test_the_store_reads_the_head_under_postgres(head: dict[str, Any]) -> None:
    repo = CodeRepo(_RefusingClickHouse())
    assert await repo.registry_rows() == []
    assert await repo.active_code_repo_count(ORG) == 0
    assert await repo.registered_repository_namespaces(ORG) == frozenset()
    sql = [s for s, _ in head["reads"]]
    assert "WHERE active OR row_kind = 'page'" in sql[0] and "ORDER BY org, namespace" in sql[0]
    assert all("FROM loom.code_repos" in s and "FINAL" not in s for s in sql)


def test_a_head_row_reads_as_clickhouse_returns_it() -> None:
    at = datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    row = pg_code_repos.as_row({"org": ORG, "created_at": at, "path_prefixes": ("a",)})
    assert row["created_at"] == datetime(2030, 1, 2, 3, 4, 5)
    assert row["path_prefixes"] == ["a"]
    head = pg_code_repos.head_values(
        {"org": ORG, "namespace": "n", "created_at": at.replace(tzinfo=None)}
    )
    assert head["created_at"] == at


async def test_clickhouse_only_never_reaches_the_head(monkeypatch: pytest.MonkeyPatch) -> None:
    async def refuse(*a: Any, **k: Any) -> Any:
        raise AssertionError("no Postgres statement under ClickHouse-only")

    for name in ("registry_rows", "active_count", "row", "is_registered", "put", "deactivate"):
        monkeypatch.setattr(pg_code_repos, name, refuse)
    monkeypatch.setattr(pg, "enabled", lambda: False)
    sent: list[str] = []

    class Ch:
        async def query_all(self, sql: str, params: Any = None) -> list[Any]:
            sent.append(sql)
            return []

        async def query_one(self, sql: str, params: Any = None) -> Any:
            sent.append(sql)
            return None

        async def insert(self, table: str, rows: list[Any]) -> None:
            sent.append(table)

    repo = CodeRepo(Ch())
    await repo.registry_rows()
    await repo.code_repo_row(ORG, "n")
    await repo.is_registered_repository(ORG, "n")
    await repo.insert_code_repo_row({"org": ORG, "namespace": "n"})
    assert not await repo.deactivate_code_repo(ORG, "n")
    assert sum("FROM loom.code_repos FINAL" in s for s in sent) == 4
    assert "loom.code_repos" in sent


async def test_every_statement_refuses_until_the_step_has_passed(
    head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[list[str]] = []

    async def open_steps(steps: list[str]) -> list[str]:
        opened.append(list(steps))
        return list(steps)

    monkeypatch.setattr(mode_steps, "_passed", set())
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    calls = (
        pg_code_repos.registry_rows(),
        pg_code_repos.active_count(ORG),
        pg_code_repos.row(ORG, "n"),
        pg_code_repos.is_registered(ORG, "n"),
        steps_pg.pg_holds_namespace(ORG, "n"),
        pg_code_repos.registered_namespaces(ORG),
        pg_code_repos.restricted("*"),
        pg_code_repos.active_entries([ORG], None),
        pg_code_repos.put({"org": ORG, "namespace": "n"}),
        pg_code_repos.change_access(
            ORG, "n", classification="restricted", join_policy="closed", created_by="ann"
        ),
        pg_code_repos.deactivate(ORG, "n"),
    )
    for call in calls:
        with pytest.raises(pg.PostgresUnavailableError, match=pg_code_repos.STEP):
            await call
    assert head["reads"] == [] and head["sent"] == []
    # A read that fails reads as no registry: the snapshot stays unread.
    monkeypatch.setattr(repo_registry.settings, "code_self_service_enabled", True)
    assert not await repo_registry.read_registry(_RefusingClickHouse())
    # Once passed, the gate sends nothing more in the process.
    monkeypatch.setattr(mode_steps, "open_steps", lambda steps: _none())
    await pg_code_repos.registry_rows()
    monkeypatch.setattr(mode_steps, "open_steps", open_steps)
    await pg_code_repos.registry_rows()
    assert len(opened) == len(calls) + 1


async def _none() -> list[str]:
    return []


async def _no_deletions() -> frozenset[str]:
    return frozenset()


# -- the boot copy and the rebuild ----------------------------------------------------------


class _SourceClickHouse:
    """The ClickHouse table as the copy reads it, and every statement the rebuild sends."""

    def __init__(self, rows: list[dict[str, Any]], columns: list[str]) -> None:
        self.rows = rows
        self.columns = columns
        self.sent: list[str] = []
        self.inserted: list[tuple[str, list[dict[str, Any]]]] = []
        self.publishing_at_exchange: bool | None = None

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        self.sent.append(sql)
        if "system.columns" in sql:
            return [{"name": c} for c in self.columns]
        assert pg_mirrors._reading.get() is not None  # read under source_read()
        after = (params["org"], params["ns"])
        return [
            {c: r[c] for c in self.columns if c in r}
            for r in self.rows
            if (r["org"], r["namespace"]) > after
        ][: params["n"]]

    async def execute(self, sql: str, params: Any = None) -> None:
        self.sent.append(sql)
        if sql.startswith("EXCHANGE"):
            self.publishing_at_exchange = pg_mirrors._publishing.get()

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        self.inserted.append((table, rows))


def _source_row(namespace: str, **over: Any) -> dict[str, Any]:
    at = datetime(2030, 1, 2, 3, 4, 5)
    row = {c: "" for c in pg_code_repos.NAMES}
    row.update(
        org=ORG,
        namespace=namespace,
        path_prefixes=[],
        exclude=[],
        embed_exclude=[],
        depends_on=[],
        scip_extra_producers=[],
        scip_ts_projects=[],
        include_contrib_paths=[],
        active=True,
        exclude_generated=False,
        include_contrib=0,
        ignore_file=None,
        created_at=at,
        updated_at=at,
        version=1_700_000_000_000_000_123,
    )
    row.update(over)
    return row


async def test_the_copy_keeps_every_row_and_version_then_rebuilds_without_the_token(
    head: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    rows = [
        _source_row("code-a", github_token_enc="sealed"),
        _source_row("code-b", active=False, row_kind="page"),
        _source_row("code-c", created_by="a\x00b"),
    ]
    ch = _SourceClickHouse(rows, list(pg_code_repos.NAMES))
    step = pg_code_repos.copy_step(ch, _no_deletions)
    page = await step.page(None)
    assert page.last == [ORG, "code-c"] and page.insert is not None
    sent: list[tuple[str, tuple[Any, ...]]] = []
    with caplog.at_level(logging.WARNING):
        assert await page.insert(_Conn(sent, "inserted")) == 3
    assert all("ON CONFLICT (org, namespace) DO NOTHING" in s for s, _ in sent)
    first = dict(zip(pg_code_repos.NAMES, sent[0][1], strict=True))
    assert first["version"] == 1_700_000_000_000_000_123 and first["github_token_enc"] == "sealed"
    assert dict(zip(pg_code_repos.NAMES, sent[2][1], strict=True))["created_by"] == "ab"
    assert "without text Postgres cannot hold" in caplog.text
    assert (await step.page([ORG, "code-c"])).last is None

    heads = [{c: r[c] for c in pg_code_repos.MIRRORED} for r in rows]

    async def fetch(sql: str, *args: Any) -> list[Any]:
        head["reads"].append((sql, args))
        return heads if args[0] == "" else []

    executed: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(sql: str, *args: Any) -> str:
        executed.append((sql, args))
        return "DELETE"

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(pg, "fetch", fetch)
        mp.setattr(pg, "execute", execute)
        assert step.clear is not None
        await step.clear()
    twin = "loom.code_repos_rebuild"
    assert ch.sent[-5:] == [
        f"DROP TABLE IF EXISTS {twin} SYNC",
        f"CREATE TABLE {twin} AS loom.code_repos",
        f"ALTER TABLE {twin} DROP COLUMN IF EXISTS github_token_enc",
        f"EXCHANGE TABLES loom.code_repos AND {twin}",
        f"DROP TABLE IF EXISTS {twin} SYNC",
    ]
    assert ch.publishing_at_exchange is True
    ((table, sent_rows),) = ch.inserted
    assert table == twin and all("github_token_enc" not in r for r in sent_rows)
    assert "github_token_enc" not in head["reads"][-1][0]
    assert executed == [
        ("DELETE FROM loom.mirror_deliveries WHERE tbl = $1", (pg_code_repos.TABLE,))
    ]


async def test_a_table_already_rebuilt_is_copied_with_no_token_and_its_keys_logged(
    head: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    """A Postgres restored to before the step passed finds ClickHouse already the mirror:
    the rows the head lacks come back from it, and each active entry's key is named for its
    token."""
    columns = list(pg_code_repos.MIRRORED)
    rows = [
        _source_row("code-a"),
        _source_row("code-b"),
        _source_row("code-c", row_kind="access"),  # a maintainer's access row: no token
        _source_row("code-d", active=False, row_kind="page"),
    ]
    ch = _SourceClickHouse(rows, columns)
    page = await pg_code_repos.copy_step(ch, _no_deletions).page(None)
    assert page.insert is not None
    assert all("github_token_enc" not in s for s in ch.sent)
    sent: list[tuple[str, tuple[Any, ...]]] = []
    answers = iter(["inserted", None, "inserted", "inserted"])  # code-b is in the head already

    class Conn(_Conn):
        async def fetchval(self, sql: str, *args: Any) -> Any:
            self.sent.append((sql, args))
            return next(answers)

    with caplog.at_level(logging.WARNING):
        assert await page.insert(Conn(sent)) == 3
    assert f"{ORG}/code-a" in caplog.text and "enter its token again" in caplog.text
    for namespace in ("code-b", "code-c", "code-d"):
        assert f"{ORG}/{namespace}" not in caplog.text


async def test_the_copy_leaves_out_an_org_whose_deletion_is_past_its_postgres_batches(
    head: dict[str, Any],
) -> None:
    """Its deletion would delete no row copied now, and its count would find it."""
    rows = [_source_row("code-a"), _source_row("code-a", org="gone"), _source_row("z", org="gone")]
    ch = _SourceClickHouse(rows, list(pg_code_repos.NAMES))
    reads: list[str] = []

    async def past_batches() -> frozenset[str]:
        reads.append("read")
        return frozenset({"gone"})

    step = pg_code_repos.copy_step(ch, past_batches)
    page = await step.page(None)
    assert page.last == ["gone", "z"] and page.insert is not None  # the walk still moves on
    sent: list[tuple[str, tuple[Any, ...]]] = []
    assert await page.insert(_Conn(sent, "inserted")) == 1
    assert [args[:2] for _, args in sent] == [(ORG, "code-a")]
    assert (await step.page(page.last)).last is None
    assert reads == ["read"]  # once a run


# -- readers outside the code plane ---------------------------------------------------------


class _Recorder:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.sent: list[str] = []
        self.rows = rows or []

    async def query_all(self, sql: str, params: Any = None, **k: Any) -> list[dict[str, Any]]:
        self.sent.append(sql)
        return self.rows


async def test_sql_access_takes_restricted_repositories_from_the_head(
    head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.insights.store import sql_access

    async def fetch(sql: str, *args: Any) -> list[Any]:
        if "loom.code_repos" not in sql:
            return []  # no org owes the namespace registry a delivery
        head["reads"].append((sql, args))
        return [{"org": ORG, "namespace": "code-owed"}]

    monkeypatch.setattr(pg, "fetch", fetch)
    ch = _Recorder([{"org": ORG, "namespace": "hr"}])
    # A restriction committed and not yet delivered to the mirror counts.
    assert await sql_access.restricted(ORG, ch=ch) == {(ORG, "code-owed"), (ORG, "hr")}
    assert await sql_access.restricted("*", ch=ch) == {(ORG, "code-owed"), (ORG, "hr")}
    assert all("code_repos" not in s for s in ch.sent)
    # One org's rows by the head's key; every org's with no filter on it.
    (one, one_args), (every, every_args) = head["reads"]
    assert "WHERE org = $1 AND" in one and one_args == (ORG,)
    assert "org = " not in every and every_args == ()


async def test_sql_access_under_clickhouse_only_sends_one_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.insights.store import sql_access

    monkeypatch.setattr(pg, "enabled", lambda: False)
    ch = _Recorder()
    await sql_access.restricted(ORG, ch=ch)
    assert ch.sent == [
        "SELECT org, namespace FROM loom.namespaces FINAL "
        "WHERE classification = 'restricted' AND {org:String} IN ('*', org) "
        "UNION ALL SELECT org, namespace FROM loom.code_repos FINAL "
        "WHERE classification = 'restricted' AND {org:String} IN ('*', org)"
    ]


async def test_the_name_in_use_check_reads_live_entries_from_the_head(
    head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ClickHouse table is a mirror under Postgres: its live rows are a leg of the one
    Postgres statement of the check, and the ClickHouse statement reads no row of it, so
    the check never waits on the org's deliveries of the registry."""
    from server.erasure.app import ledger_reads
    from server.identity.store import namespace_census

    async def fetchrow(sql: str, *args: Any) -> Any:
        head["reads"].append((sql, args))
        return None

    class Ch:
        def __init__(self) -> None:
            self.sent: list[str] = []

        async def query_one(self, sql: str, params: Any = None) -> Any:
            self.sent.append(sql)
            return None

    monkeypatch.setattr(pg, "fetchrow", fetchrow)
    assert not await steps_pg.pg_holds_namespace(ORG, "code-a")
    ((sql, args),) = head["reads"]
    assert "SELECT 1 FROM loom.code_repos WHERE org = $1 AND namespace = $2 AND active" in sql
    assert "loom.memory_current" in sql and args == (ORG, "code-a")

    ch = Ch()
    heads = ledger_reads.pg_in_use_heads()
    assert heads == {pg_code_repos.TABLE}
    assert not await namespace_census.in_use(ORG, "code-a", [], ch=ch, heads=heads)
    (statement,) = ch.sent
    assert "loom.code_repos" not in statement and "loom.knowledge_sources" in statement


async def test_the_name_in_use_check_under_clickhouse_only_reads_the_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.app import ledger_reads
    from server.identity.store import namespace_census

    async def refuse(*a: Any, **k: Any) -> Any:
        raise AssertionError("no Postgres statement under ClickHouse-only")

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(pg, "fetchrow", refuse)
    monkeypatch.setattr(mode_steps, "open_steps", refuse)
    sent: list[str] = []

    class Ch:
        async def query_one(self, sql: str, params: Any = None) -> Any:
            sent.append(sql)
            return None

    assert not await steps_pg.pg_holds_namespace(ORG, "code-a")
    heads = ledger_reads.pg_in_use_heads()
    assert heads == frozenset()
    assert not await namespace_census.in_use(ORG, "code-a", [], ch=Ch(), heads=heads)
    (statement,) = sent
    assert "(SELECT 1 FROM loom.code_repos FINAL WHERE org = {org:String}" in statement


async def test_the_export_lists_repositories_from_the_head(
    head: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    async def fetch(sql: str, *args: Any) -> list[Any]:
        head["reads"].append((sql, args))
        if "loom.code_repos" in sql:
            return [{"org": ORG, "namespace": "code-a", "repo": "o/a", "git_remote": ""}]
        return []

    monkeypatch.setattr(pg, "fetch", fetch)
    ch = _Recorder()
    left = await instance_export._left_behind(ch, [ORG], {ORG: ["code-a"]})
    assert left["code_repos"] == [
        {"org": ORG, "namespace": "code-a", "repo": "o/a", "git_remote": ""}
    ]
    assert all("loom.code_repos" not in s for s in ch.sent)
    ((sql, args),) = [r for r in head["reads"] if "loom.code_repos" in r[0]]
    assert "AND active" in sql and args == ([ORG], [f"{ORG}/code-a", f"{ORG}/"])
