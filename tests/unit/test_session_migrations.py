"""The session word-statistics migrations: the backfill's precheck, and the views, the
backfill and the rebuild spelling one statistics SELECT."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import pytest

from server.core import bm25
from server.core.errors import BackendUnavailableError
from server.core.schema import prechecks
from server.core.schema.migrate import _unnumbered
from server.erasure.domain.scopes import SESSION_ERASURE_MIGRATION
from server.erasure.store import ledger as erasure_ledger
from server.memory.store import refusals, term_freq
from server.memory.store.term_freq import _SESSION_CORPORA
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl, run

MIGRATIONS = Path(__file__).resolve().parents[2] / "schemas" / "migrations"
SCHEMA = Path(__file__).resolve().parents[2] / "schemas" / "schema.sql"


class _Server:
    """The migration client's `query`: whether the statistics table exists, its global
    marker, and the rows part metadata counts."""

    def __init__(self, *, table: bool, marked: int, rows: int) -> None:
        self.answers = {"system.tables": [("session_term_freq",)] if table else []}
        self.answers["corpus = {c:String}"] = [(marked,)]
        self.answers["system.parts"] = [(rows,)]
        self.asked: list[str] = []

    def query(self, sql: str, parameters: Any = None) -> Any:
        self.asked.append(sql)
        rows = next(v for k, v in self.answers.items() if k in sql)
        return type("R", (), {"result_rows": rows})()


def _check(server: _Server) -> None:
    prechecks.PRECHECKS["session_term_backfill.sql"](cast(Any, server))


def test_the_backfill_precheck_is_registered_under_the_backfill_file() -> None:
    [backfill] = MIGRATIONS.glob("*_session_term_backfill.sql")
    assert _unnumbered(backfill.name) in prechecks.PRECHECKS


def test_backfill_precheck_refuses_past_limit() -> None:
    over = prechecks.SESSION_BACKFILL_MAX_ROWS + 1
    with pytest.raises(RuntimeError) as refused:
        _check(_Server(table=True, marked=0, rows=over))
    message = str(refused.value)
    assert f"{over:,} turns are too many to backfill at boot" in message
    assert "run loom lexical-stats-rebuild --backfill (resumable; about" in message
    assert f"{prechecks.SESSION_BACKFILL_MIN_PER_100M} min per 100M turns" in message
    # a dry run against a server that has not made the table yet reads the rows too
    with pytest.raises(RuntimeError):
        _check(_Server(table=False, marked=0, rows=over))


def test_the_backfill_runs_at_boot_within_the_limit_or_once_marked() -> None:
    _check(_Server(table=True, marked=0, rows=prechecks.SESSION_BACKFILL_MAX_ROWS))
    marked = _Server(table=True, marked=1, rows=10**12)
    _check(marked)
    assert not any("system.parts" in sql for sql in marked.asked)


def test_backfill_rate_measured() -> None:
    assert prechecks.SESSION_BACKFILL_MIN_PER_100M != 0


def _statements(text: str) -> list[str]:
    """Each SELECT statement on one line, without parentheses: the dumped schema adds
    them around every condition."""
    return [_plain(s) for s in text.split(";") if "SELECT" in s]


def _plain(sql: str) -> str:
    return re.sub(r"[()]", "", " ".join(sql.split()))


@pytest.mark.parametrize("corpus", list(_SESSION_CORPORA))
def test_the_views_the_backfill_and_the_rebuild_count_the_same_turns(corpus: str) -> None:
    table, at, key, _ = _SESSION_CORPORA[corpus]
    live = term_freq._live(corpus)
    view = next(
        s
        for s in _statements(SCHEMA.read_text())
        if f"VIEW IF NOT EXISTS loom.{corpus}_term_freq_mv" in s
    )
    [backfill_file] = MIGRATIONS.glob("*_session_term_backfill.sql")
    backfill = next(s for s in _statements(backfill_file.read_text()) if f"'{corpus}'" in s)
    for sql in (view, backfill):
        assert f"FROM {table}" in sql and f"toYYYYMM{at} AS month" in sql
        assert _plain(f"{key} AS k") in sql and _plain(live) in sql
        # the turn's length and its distinct terms, both of bm25.MIN_TERM_LEN bytes or more
        assert re.findall(r"lengtht >= (\d+)", sql) == [str(bm25.MIN_TERM_LEN)] * 2


# ---------------------------------------------------------------- session erasure (205)


def test_the_session_erasure_gate_names_its_migration() -> None:
    [migration] = MIGRATIONS.glob("*_session_erasure.sql")
    assert int(migration.name.split("_", 1)[0]) == SESSION_ERASURE_MIGRATION


needs_clickhouse = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")
_SESSION = '{"namespace": "team", "session_id": "s1"}'


def _saga(tmp_path: Path, rows: list[tuple[str, str, str, int]]) -> KeptCH:
    """The ledger holding (scope_type, scope_value, status, days ago) rows of org `o`."""
    ch = KeptCH(tmp_path, ddl("erasure_requests"), ddl("memory_refusals"))
    for scope_type, scope_value, status, days in rows:
        run(
            [
                "INSERT INTO loom.erasure_requests"
                " (id, org, scope_type, scope_value, requester, status, requested_at,"
                " last_checkpoint_at)"
                " VALUES (generateUUIDv4(), 'o', {t:String}, {v:String}, 'r', {s:String},"
                " now() - toIntervalHour({h:UInt32}), now() - toIntervalHour({h:UInt32}))"
            ],
            "SELECT 1",
            {"t": scope_type, "v": scope_value, "s": status, "h": days * 24 + 1},
            path=tmp_path,
        )
    return ch


@needs_clickhouse
def test_session_ledger_rows_expire(tmp_path: Path) -> None:
    """The 7-day TTL drops a session saga's rows; every other scope's keep the 90 days."""
    _saga(tmp_path, [("session", _SESSION, "completed", 8), ("namespace", "team", "completed", 8)])
    kept = run(
        ["OPTIMIZE TABLE loom.erasure_requests FINAL"],
        "SELECT scope_type FROM loom.erasure_requests",
        path=tmp_path,
    )
    assert kept == [{"scope_type": "namespace"}]


@needs_clickhouse
async def test_straggler_session_checkpoint_does_not_fence(tmp_path: Path) -> None:
    """An `in_progress` checkpoint of a session saga older than 6 days, which the TTL can
    leave behind its terminal row, is read by neither the intake fence, the dedup read nor
    the recovery worker."""
    ch = _saga(tmp_path, [("session", _SESSION, "in_progress", 6)])
    row = refusals.content_policy_row(
        {"org": "o", "namespace": "team", "user_id": "u", "session_id": "s1"}, "a turn"
    )
    await refusals.check_clickhouse(ch, [row])  # type: ignore[arg-type]
    assert await erasure_ledger.open_session_sagas("o", "team", "s1", requester="r", ch=ch) == []  # type: ignore[arg-type]
    stuck = await erasure_ledger.list_stuck_in_progress(
        stale_threshold_seconds=300,
        max_attempts=5,
        batch_size=10,
        ch=ch,  # type: ignore[arg-type]
    )
    assert stuck == []
    # The same row a day old is read by all three.
    fresh = _saga(tmp_path / "fresh", [("session", _SESSION, "in_progress", 1)])
    with pytest.raises(BackendUnavailableError):
        await refusals.check_clickhouse(fresh, [row])  # type: ignore[arg-type]
    assert await erasure_ledger.open_session_sagas("o", "team", "s1", requester="r", ch=fresh)  # type: ignore[arg-type]
    assert await erasure_ledger.list_stuck_in_progress(
        stale_threshold_seconds=300,
        max_attempts=5,
        batch_size=10,
        ch=fresh,  # type: ignore[arg-type]
    )
