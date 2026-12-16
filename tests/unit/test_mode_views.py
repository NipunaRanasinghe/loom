"""The Postgres-mode text of the SQL surface's conversation view (`mode_views`), and the
migration runner's check and two steps that keep it in place under Postgres."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from server.core import pg
from server.core.schema import migrate as mig
from server.core.schema import mode_views
from tests.unit import clickhouse_local
from tests.unit.clickhouse_local import CLICKHOUSE, ROOT, ddl

NAME = "sql_v1_conversations"
TABLES = [ddl(t) for t in mode_views.MODE_VIEWS[NAME].reads]
needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")


def _clickhouse_only_view() -> str:
    """The view as schema.sql has it, under the user running the statement."""
    schema = (ROOT / "schemas" / "schema.sql").read_text()
    head = f"CREATE VIEW IF NOT EXISTS loom.{NAME}\n"
    return mig.definer_rewrite(head + schema.split(head, 1)[1].split(";\n", 1)[0])


class _Local:
    """The runner's client over clickhouse-local, for the check's one read."""

    def __init__(self, *setup: str) -> None:
        self.setup = list(setup)

    def query(self, sql: str, parameters: dict | None = None) -> SimpleNamespace:
        rows = clickhouse_local.run(self.setup, sql, parameters)
        return SimpleNamespace(result_rows=[[int(v) for v in r.values()] for r in rows])


@needs_clickhouse
def test_the_variant_has_the_columns_of_the_clickhouse_only_view() -> None:
    """A migration that changes the view's columns fails this until the variant follows."""
    variant = mode_views.statement(NAME).replace(f"loom.{NAME}", "loom.variant", 1)
    rows = clickhouse_local.run(
        [*TABLES, _clickhouse_only_view(), variant],
        "SELECT table, groupArray((name, type)) AS columns FROM "
        "(SELECT table, name, type FROM system.columns WHERE database = 'loom' "
        f"AND table IN ('{NAME}', 'variant') ORDER BY table, position) GROUP BY table",
    )
    columns = {r["table"]: r["columns"] for r in rows}
    assert columns["variant"] == columns[NAME]


@needs_clickhouse
def test_the_variant_leaves_out_tombstoned_turns_and_shows_the_saver() -> None:
    """A key a state version tombstones is out, another agent's copy of it stays, a
    stamped key stays out, an ungranted namespace stays out, and a state row that names a
    user is the turn's user. clickhouse-local's current user is ''."""
    rows = clickhouse_local.run(
        [
            *TABLES,
            mode_views.statement(NAME),
            "INSERT INTO loom.sql_access (user_name, org, namespace, granted) "
            "VALUES ('', 'o', 'n', true)",
            "INSERT INTO loom.conversations (org, namespace, agent, user_id, thread_id, "
            "msg_id, content, ts, tombstoned_at) VALUES "
            "('o', 'n', 'a', '-', 't', 'm1', 'kept', '2026-01-01 00:00:00', NULL), "
            "('o', 'n', 'a', 'u', 't', 'm2', 'own user', '2026-01-01 00:00:01', NULL), "
            "('o', 'n', 'a', '-', 't', 'm3', 'compacted', '2026-01-01 00:00:02', NULL), "
            "('o', 'n', 'b', '-', 't', 'm3', 'peer copy', '2026-01-01 00:00:02', NULL), "
            "('o', 'n', 'a', '-', 't', 'm4', 'stamped', '2026-01-01 00:00:03', "
            "'2026-01-02 00:00:00'), "
            "('o', 'x', 'a', '-', 't', 'm5', 'ungranted', '2026-01-01 00:00:04', NULL)",
            "INSERT INTO loom.conversation_states (org, namespace, thread_id, agent, msg_id, "
            "user_id, tombstoned_at, ts, version) VALUES "
            "('o', 'n', 't', 'a', 'm1', 'saver', NULL, '2026-01-01 00:00:00', 1), "
            "('o', 'n', 't', 'a', 'm3', '-', '2026-01-02 00:00:00', '2026-01-01 00:00:02', 1)",
        ],
        f"SELECT agent, msg_id, user_id, content FROM loom.{NAME} "
        "WHERE thread_id = 't' ORDER BY msg_id, agent",
    )
    assert [tuple(r.values()) for r in rows] == [
        ("a", "m1", "saver", "kept"),
        ("a", "m2", "u", "own user"),
        ("b", "m3", "-", "peer copy"),
    ]


@needs_clickhouse
def test_the_check_tells_the_variant_from_the_clickhouse_only_text() -> None:
    """The stored SELECT and the variant go through the same formatter: the variant is
    current, the ClickHouse-only text is stale, and a missing table holds the step back."""
    assert mode_views.stale(_Local(*TABLES, mode_views.statement(NAME))) == []
    assert mode_views.stale(_Local(*TABLES, _clickhouse_only_view())) == [NAME]
    without_states = [t for t in TABLES if "conversation_states" not in t]
    assert mode_views.stale(_Local(*without_states)) == []


def test_every_migration_that_defines_the_view_is_detected() -> None:
    files = sorted((ROOT / "schemas" / "migrations").glob("*.sql"))
    defining = [f.name for f in files if f"VIEW IF NOT EXISTS loom.{NAME}" in f.read_text()]
    defining += [f.name for f in files if f"OR REPLACE VIEW loom.{NAME}" in f.read_text()]
    assert len(defining) >= 3
    assert all(mode_views.redefined(f.read_text()) == [NAME] for f in files if f.name in defining)
    others = [f for f in files if f.name not in defining]
    assert not any(mode_views.redefined(f.read_text()) for f in others)


class _Client:
    """The runner's client: what it sends, by kind."""

    def __init__(self) -> None:
        self.commands: list[str] = []

    def command(self, stmt: str, settings: dict | None = None) -> None:
        self.commands.append(stmt)


@pytest.fixture
def runner(monkeypatch, tmp_path):
    """`migrate.main` on the files under `tmp_path` with the ledger, the lock and the
    server probes stubbed. `state.stale` is what the view check finds; `state.ran` lists
    the files whose statements ran and the view check's results at each step."""
    state = SimpleNamespace(
        dir=tmp_path, ch=_Client(), stale=[NAME], applied={}, leases=0, checks=0, ran=[]
    )

    def stale(ch) -> list[str]:
        state.checks += 1
        return list(state.stale)

    def statements(ch, f, **kw) -> None:
        state.ran.append(f.name)

    def record(ch, name, checksum) -> None:
        state.ran.append(f"record {name}")

    def acquire(ch):
        state.leases += 1
        return SimpleNamespace(
            outcome="held", held=True, waited_s=0.0, renew_if_due=lambda: None, release=lambda: None
        )

    def install(name: str) -> str:
        state.ran.append(f"install {name}")
        state.stale = []
        return f"CREATE OR REPLACE VIEW loom.{name}"

    monkeypatch.setattr(mode_views, "stale", stale)
    monkeypatch.setattr(mode_views, "statement", install)
    monkeypatch.setattr(mig, "FAILED_MIGRATION", "")
    monkeypatch.setattr(mig, "client", lambda: state.ch)
    monkeypatch.setattr(mig, "applied_migrations", lambda ch: dict(state.applied))
    monkeypatch.setattr(mig, "_acquire_lease", acquire)
    monkeypatch.setattr(mig, "_plain_install_refused", lambda ch: False)
    monkeypatch.setattr(mig, "_nlp_available", lambda ch: True)
    monkeypatch.setattr(mig, "_codec_settings", lambda ch: mig.NO_CODEC)
    monkeypatch.setattr(mig, "_sync_settings_accepted", lambda ch: frozenset())
    monkeypatch.setattr(mig, "_dimensions_setting_known", lambda ch: False)
    monkeypatch.setattr(mig, "ledger_uses_replicated_mergetree", lambda ch, configured: False)
    monkeypatch.setattr(mig, "_run_file", statements)
    monkeypatch.setattr(mig, "_record", record)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    state.run = lambda: mig.main(["--migrations-dir", str(tmp_path)], check_server=False)
    return state


def _write(d, name: str, sql: str = "ALTER TABLE loom.x ADD COLUMN IF NOT EXISTS a UInt8;\n"):
    (d / name).write_text(sql)


def test_a_file_that_redefines_the_view_takes_the_variant_before_it_is_recorded(runner):
    _write(runner.dir, "001_a.sql")
    _write(runner.dir, "002_view.sql", f"CREATE OR REPLACE VIEW loom.{NAME} AS SELECT 1;\n")
    _write(runner.dir, "003_b.sql")
    assert runner.run() == 0
    assert runner.ran == [
        "001_a.sql",
        "record 001_a.sql",
        "002_view.sql",
        f"install {NAME}",
        "record 002_view.sql",
        "003_b.sql",
        "record 003_b.sql",
    ]
    # the run's end found the variant in place and sent nothing more
    assert runner.ch.commands == [f"CREATE OR REPLACE VIEW loom.{NAME}"]


def test_a_view_whose_tables_do_not_exist_yet_takes_the_variant_at_the_runs_end(
    runner, monkeypatch
):
    """On a fresh install the view's file runs before the projection's table exists; the
    check holds the step back until the run's end."""
    _write(runner.dir, "002_view.sql", f"CREATE VIEW IF NOT EXISTS loom.{NAME} AS SELECT 1;\n")
    _write(runner.dir, "003_states.sql")
    stale = mode_views.stale

    def tables_after_states(ch) -> list[str]:
        return stale(ch) if "record 003_states.sql" in runner.ran else []

    monkeypatch.setattr(mode_views, "stale", tables_after_states)
    assert runner.run() == 0
    assert runner.ran[-1] == f"install {NAME}"
    assert runner.ran.index("record 002_view.sql") < runner.ran.index(f"install {NAME}")


def test_a_run_with_nothing_pending_installs_the_variant_under_the_lease(runner):
    """A switch to Postgres with every file applied: the boot lists the view as pending
    and its runner puts the variant in; the next run sends no DDL and takes no lease."""
    _write(runner.dir, "001_a.sql")
    runner.applied = {"001_a.sql": mig._checksum((runner.dir / "001_a.sql").read_text())}
    assert mig.pending_names(runner.dir) == [f"view:{NAME}"]
    assert runner.run() == 0
    assert runner.ran == [f"install {NAME}"] and runner.leases == 1

    assert mig.pending_names(runner.dir) == []
    assert runner.run() == 0
    assert runner.ch.commands == [f"CREATE OR REPLACE VIEW loom.{NAME}"] and runner.leases == 1


def test_a_failed_replace_fails_the_run_and_names_the_view(runner, monkeypatch):
    _write(runner.dir, "001_a.sql")
    runner.applied = {"001_a.sql": mig._checksum((runner.dir / "001_a.sql").read_text())}

    def refused(stmt: str, settings: dict | None = None) -> None:
        raise RuntimeError("Code: 60. UNKNOWN_TABLE")

    monkeypatch.setattr(runner.ch, "command", refused)
    assert runner.run() == 1
    assert mig.FAILED_MIGRATION == f"view:{NAME}"


def test_a_ledger_with_a_newer_file_keeps_its_view(runner):
    """An older build never puts its own variant back over a newer build's view."""
    _write(runner.dir, "001_a.sql")
    runner.applied = {
        "001_a.sql": mig._checksum((runner.dir / "001_a.sql").read_text()),
        "002_newer.sql": "abc",
    }
    assert mig.pending_names(runner.dir) == []
    assert runner.run() == 0
    assert runner.checks == 0 and runner.ch.commands == [] and runner.leases == 0


def test_a_file_a_newer_build_applied_while_the_run_waited_keeps_its_view(runner, monkeypatch):
    """The ledger is read again under the lease: a newer build that applied a file while
    this run waited for it keeps its view."""
    _write(runner.dir, "001_a.sql")
    runner.applied = {"001_a.sql": mig._checksum((runner.dir / "001_a.sql").read_text())}
    acquire = mig._acquire_lease

    def newer_meanwhile(ch):
        runner.applied["002_newer.sql"] = "abc"
        return acquire(ch)

    monkeypatch.setattr(mig, "_acquire_lease", newer_meanwhile)
    assert runner.run() == 0
    assert runner.leases == 1 and runner.ch.commands == [] and runner.ran == []


def test_clickhouse_only_sends_no_check_and_keeps_the_migrations_text(runner, monkeypatch):
    monkeypatch.setattr(pg, "enabled", lambda: False)
    _write(runner.dir, "002_view.sql", f"CREATE OR REPLACE VIEW loom.{NAME} AS SELECT 1;\n")
    assert mig.pending_names(runner.dir) == ["002_view.sql"]  # the stubbed ledger is empty
    assert runner.run() == 0
    assert runner.ran == ["002_view.sql", "record 002_view.sql"]
    assert runner.checks == 0 and runner.ch.commands == []
