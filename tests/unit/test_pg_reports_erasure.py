"""The knowledge reports' Postgres erasure step, `pg_reports.delete`
(server/erasure/store/steps_pg.py): where it runs in the saga and under which authority,
its pages (each a transaction that bounds its lock wait, takes the org's report lock alone,
reads a page of its scope and keeps the leading rows up to ERASE_PAGE_BYTES), what a user's
page does to each report, and how the census, the in-use check and the failover guard find
a user's reports by the names they hold. What the statements do to rows is in
tests/integration/test_pg_reports_erasure.py."""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import authority_copy, pg
from server.erasure.app import saga_steps
from server.erasure.store import org_scope, steps_pg
from server.knowledge.domain import reports as rules
from server.settings import settings

STEP = "pg_reports.delete"
DECLINED = rules.resolution_action_text("declined", "", "not a meeting of yours")
EXCLUDED = rules.resolution_action_text("excluded", "", "")
LOCK = f"SELECT pg_advisory_xact_lock({pg.REPORTS_LOCK_KEY})"


@pytest.mark.parametrize("steps", [saga_steps.USER_STEPS, saga_steps.NAMESPACE_STEPS])
def test_the_step_follows_the_clickhouse_steps_and_precedes_the_learnings_under_postgres(
    steps: tuple[tuple[str, Any], ...], monkeypatch: pytest.MonkeyPatch
) -> None:
    """After the ClickHouse reports' and corrections' steps, and before the learnings
    step, whose orphan check reads the reports the erasure left."""
    names = [s[0] for s in steps]
    assert names.index("knowledge_reports.delete") < names.index(STEP)
    assert names.index("corrections.delete") < names.index(STEP)
    assert names.index(STEP) < names.index("pg_learnings.delete")
    assert STEP in saga_steps.PG_ONLY_STEPS
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert STEP in [s[0] for s in saga_steps.authority_steps(steps)]
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert STEP not in [s[0] for s in saga_steps.authority_steps(steps)]


def test_the_table_is_counted_held_dated_and_deleted_with_its_org() -> None:
    assert steps_pg.PG_CENSUS["pg:loom.knowledge_reports"] == STEP
    assert "pg:loom.knowledge_reports" in steps_pg.pg_census("user_id")
    assert "loom.knowledge_reports" in steps_pg.PG_IN_USE_TABLES
    assert steps_pg._WRITE_TIMES["loom.knowledge_reports"] == "updated_at"
    # A failover's guard reads the user's spellings for the step.
    assert STEP in steps_pg.SPELLING_STEPS
    batch = next(b for b in org_scope.PG_ORG_BATCHES if b.table == "loom.knowledge_reports")
    assert batch.keys == (("namespace", "text"), ("report_id", "text"))
    assert authority_copy.TABLE_CLASSES["knowledge_reports"] == "empty by design"


class _Conn:
    """A dedicated connection that records each transaction's statements and answers the
    page reads from scripted pages, in order."""

    def __init__(self, pages: list[list[dict[str, Any]]]) -> None:
        self.pages = pages
        self.transactions: list[list[tuple[str, tuple[Any, ...]]]] = []
        self.in_tx = False

    @contextlib.asynccontextmanager
    async def _tx(self) -> AsyncIterator[None]:
        assert not self.in_tx
        self.in_tx = True
        self.transactions.append([])
        try:
            yield
        finally:
            self.in_tx = False

    def transaction(self) -> contextlib.AbstractAsyncContextManager[None]:
        return self._tx()

    def _record(self, sql: str, args: tuple[Any, ...]) -> None:
        assert self.in_tx, sql  # every statement of the step is in a page's transaction
        self.transactions[-1].append((sql, args))

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self._record(sql, args)
        return self.pages.pop(0) if self.pages else []

    async def execute(self, sql: str, *args: Any) -> str:
        self._record(sql, args)
        return f"DELETE {len(args[-1])}" if sql.startswith("DELETE") else "OK"


def _run(monkeypatch: pytest.MonkeyPatch, conn: _Conn) -> None:
    @contextlib.asynccontextmanager
    async def _dedicated(**kw: Any) -> AsyncIterator[_Conn]:
        assert kw == {"session_class": "long"}
        yield conn

    async def _mark(c: Any, org: str) -> None:
        await c.execute("MARK", org)

    monkeypatch.setattr(pg, "dedicated", _dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", _mark)


def _locked(tx: list[tuple[str, tuple[Any, ...]]]) -> list[tuple[str, tuple[Any, ...]]]:
    """A transaction's statements after its lock, which must open it: its wait bounded
    first, then the org's lock alone."""
    assert tx[0][0] == f"SET LOCAL lock_timeout = {int(settings.pg_commit_lock_timeout_ms)}"
    assert tx[1] == (LOCK, ("o",))
    return tx[2:]


def _planned(tx: list[tuple[str, tuple[Any, ...]]]) -> list[tuple[str, tuple[Any, ...]]]:
    """A user page's statements after its lock and its plan mode: each page plans its read
    with the user's keys, never a generic plan."""
    rest = _locked(tx)
    assert rest[0] == ("SET LOCAL plan_cache_mode = force_custom_plan", ())
    return rest[1:]


def _ids(n: int, size: int, start: int = 0) -> list[dict[str, Any]]:
    return [{"report_id": f"r{start + i:04}", "size": size} for i in range(n)]


def test_a_namespace_run_cuts_each_page_at_its_bytes_and_goes_on_after_the_last_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Five reports of a third of the bound: a page keeps three, the next reads after the
    third. A row past the bound is a page alone. The last transaction takes the lock again
    and marks the step."""
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 5)
    third = steps_pg.ERASE_PAGE_BYTES // 3
    big = [{"report_id": "r9000", "size": steps_pg.ERASE_PAGE_BYTES * 2}]
    conn = _Conn([_ids(5, third), [*_ids(2, third, 3), *big], big, []])
    _run(monkeypatch, conn)
    assert asyncio.run(steps_pg.delete_pg_reports_by_namespace("o", "ns")) == 3 + 2 + 1
    pages = [_locked(tx) for tx in conn.transactions]
    (read, cursor), (drop, kept) = pages[0][0], pages[0][1]
    assert read == steps_pg._REPORTS_NS_PAGE and cursor == ("o", "ns", "", 5)
    assert drop == steps_pg._DROP_NS_REPORTS and kept == ("o", "ns", ["r0000", "r0001", "r0002"])
    assert pages[1][0][1] == ("o", "ns", "r0002", 5)
    assert pages[1][1][1] == ("o", "ns", ["r0003", "r0004"])
    assert pages[2][0][1] == ("o", "ns", "r0004", 5)
    assert pages[2][1][1] == ("o", "ns", ["r9000"])
    # The page that read one row and kept it was the last; then the mark.
    assert len(pages) == 4 and pages[3] == [("MARK", ("o",))]


@pytest.mark.parametrize("scope", ["namespace", "user_id"])
def test_a_full_page_goes_on_when_the_page_setting_rises_during_it(
    scope: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A walk reads `pg_erasure_page_rows` once: a page that read the limit it asked for
    is not taken for the last when an operator raises the setting while it runs."""
    monkeypatch.setattr(settings, "pg_erasure_page_rows", 2)
    if scope == "namespace":
        pages = [_ids(2, 1), _ids(2, 1, 2), _ids(1, 1, 4)]
    else:
        pages = [[_report(f"r{i}", reporter="u1") for i in ids] for ids in ([0, 1], [2, 3], [4])]
    conn = _Conn(pages)
    read = conn.fetch

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        monkeypatch.setattr(settings, "pg_erasure_page_rows", 10)
        return await read(sql, *args)

    monkeypatch.setattr(conn, "fetch", fetch)
    _run(monkeypatch, conn)
    if scope == "namespace":
        erased = steps_pg.delete_pg_reports_by_namespace("o", "ns")
    else:
        erased = steps_pg.delete_pg_reports_by_user("o", ["u1"])
    assert asyncio.run(erased) == 5
    page_reads = (steps_pg._REPORTS_NS_PAGE, steps_pg._REPORTS_USER_PAGE)
    limits = [args[-1] for tx in conn.transactions for sql, args in tx if sql in page_reads]
    assert limits == [2, 2, 2]


def test_a_namespace_with_no_report_takes_the_lock_and_marks_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn([])
    _run(monkeypatch, conn)
    assert asyncio.run(steps_pg.delete_pg_reports_by_namespace("o", ["a", "a\x00"])) == 0
    reads = [_locked(tx) for tx in conn.transactions]
    assert [s[0] for s in reads[0]] == [steps_pg._REPORTS_NS_PAGE]
    assert reads[0][0][1][1] == "a"  # a name Postgres cannot store holds no row
    assert reads[1] == [("MARK", ("o",))]


def _report(report_id: str, **names: Any) -> dict[str, Any]:
    row = {
        "namespace": "ns",
        "report_id": report_id,
        "reporter": "someone",
        "user_id": "-",
        "assignee": "",
        "reason_by": "",
        "written_by": "",
        "target_kind": "",
        "resolution_kind": "",
        "resolution_action": "",
        "size": 100,
    }
    return {**row, **names}


def test_a_user_page_deletes_what_the_user_filed_and_clears_the_user_from_the_rest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Matched by any spelling, folded with Python's lower(): filed as reporter or under
    the user id goes; taken, reasoned and written lose the user's name and words, the
    worded resolution only on a report with no target and no reference, and the reason of
    a declined removal request's action, which keeps its kind."""
    page = [
        _report("filed", reporter="Ünn"),
        _report("by_id", user_id="U1"),
        _report("taken", assignee="ünn", written_by="other"),
        _report("reasoned", reason_by="ÜNN", target_kind="memory"),
        _report("worded", reason_by="u1"),
        _report("referenced", reason_by="u1", resolution_kind="memory"),
        _report("wrote", written_by="U1", assignee="other"),
        _report("declined", reason_by="u1", resolution_kind="declined", resolution_action=DECLINED),
        _report("excluded", reason_by="u1", resolution_kind="excluded", resolution_action=EXCLUDED),
    ]
    conn = _Conn([page])
    _run(monkeypatch, conn)
    assert asyncio.run(steps_pg.delete_pg_reports_by_user("o", ["u1", "Ünn", "u\x00"])) == 9
    (read, drop, clear), mark = _planned(conn.transactions[0]), _locked(conn.transactions[1])
    assert read == (
        steps_pg._REPORTS_USER_PAGE,
        ("o", ["o/u1", "o/ünn"], settings.pg_erasure_page_rows),
    )
    assert drop == (steps_pg._DROP_USER_REPORTS, ("o", ["ns", "ns"], ["filed", "by_id"]))
    sql, (org, namespaces, ids, taken, reasoned, worded, declined, wrote, keys, scrubbed) = clear
    assert sql == steps_pg._CLEAR_USER_REPORTS and org == "o" and set(namespaces) == {"ns"}
    assert ids == ["taken", "reasoned", "worded", "referenced", "wrote", "declined", "excluded"]
    assert taken == [True, False, False, False, False, False, False]
    assert reasoned == [False, True, True, True, False, True, True]
    assert worded == [False, False, True, False, False, False, False]
    assert declined == [False, False, False, False, False, True, False]
    assert wrote == [False, False, False, False, True, False, False]
    assert rules.parse_resolution_action(scrubbed) == {
        "kind": "declined",
        "ref": "",
        "reason": "",
        "address": "",
        "saga": "",
    }
    # What the row holds once its names are cleared: the user's keys are gone.
    assert [json.loads(k) for k in keys] == [
        ["o/other", "o/someone"],
        ["o/someone"],
        ["o/someone"],
        ["o/someone"],
        ["o/other", "o/someone"],
        ["o/someone"],
        ["o/someone"],
    ]
    assert mark == [("MARK", ("o",))]


def test_a_user_page_keeps_its_leading_rows_and_reads_the_rest_next(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    half = steps_pg.ERASE_PAGE_BYTES // 2
    rows = [_report(f"r{i}", reporter="u1", size=half) for i in range(3)]
    conn = _Conn([rows, rows[2:]])
    _run(monkeypatch, conn)
    assert asyncio.run(steps_pg.delete_pg_reports_by_user("o", ["u1"])) == 3
    first, second = (_planned(tx) for tx in conn.transactions[:2])
    mark = _locked(conn.transactions[2])
    assert first[1][1][2] == ["r0", "r1"] and second[1][1][2] == ["r2"]
    assert mark == [("MARK", ("o",))]


def test_a_row_whose_keys_name_the_user_while_its_names_do_not_fails_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Such a row would match every page: the step fails closed rather than loop."""
    conn = _Conn([[_report("stale", reporter="other")]])
    _run(monkeypatch, conn)
    with pytest.raises(RuntimeError, match="ns/stale"):
        asyncio.run(steps_pg.delete_pg_reports_by_user("o", ["u1"]))


def test_a_user_with_no_spelling_postgres_can_store_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _Conn([])
    _run(monkeypatch, conn)
    assert asyncio.run(steps_pg.delete_pg_reports_by_user("o", ["u\x00"])) == 0
    assert asyncio.run(steps_pg.delete_pg_reports_by_user("o\x00", ["u1"])) == 0
    assert conn.transactions == []


class _CountConn:
    """A dedicated connection that answers every count with 1 and records each."""

    def __init__(self) -> None:
        self.asked: list[tuple[str, tuple[Any, ...]]] = []

    async def fetchval(self, sql: str, *args: Any) -> int:
        self.asked.append((sql, args))
        return 1

    async def fetch(self, sql: str, *args: Any, **_: Any) -> list[Any]:
        return []

    async def execute(self, sql: str, *args: Any, **_: Any) -> str:
        return ""

    def transaction(self) -> contextlib.nullcontext[None]:
        return contextlib.nullcontext()


def _counting(monkeypatch: pytest.MonkeyPatch) -> _CountConn:
    conn = _CountConn()

    @contextlib.asynccontextmanager
    async def _dedicated(**_: Any) -> AsyncIterator[_CountConn]:
        yield conn

    async def _held(_conn: Any, org: str, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        return set()

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "dedicated", _dedicated)
    monkeypatch.setattr(steps_pg, "_held_reports", _held)
    return conn


def test_a_users_residue_counts_the_reports_that_name_any_spelling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The step's own lookup, which binds no user id, so a user id Postgres cannot store
    is still counted through the user's other spellings."""
    conn = _counting(monkeypatch)
    out = asyncio.run(steps_pg.pg_residue("o", "user_id", "u\x00", spellings=["u\x00", "Ann"]))
    assert out["pg:loom.knowledge_reports"] == 1
    [(sql, args)] = [(s, a) for s, a in conn.asked if "knowledge_reports" in s]
    assert sql == (
        "SELECT count(*) FROM loom.knowledge_reports WHERE org = $1 AND person_keys && $2::text[]"
    )
    assert args == ("o", ["o/ann"])
    # A namespace's reports are counted by namespace, as every table's.
    conn.asked.clear()
    asyncio.run(steps_pg.pg_residue("o", "namespace", ["a"]))
    assert (
        "SELECT count(*) FROM loom.knowledge_reports WHERE org = $1"
        " AND namespace = ANY($2::text[])",
        ("o", ["a"]),
    ) in conn.asked


def test_a_users_later_writes_count_the_reports_that_name_any_spelling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without the names, a count of `user_id` alone misses every report the user took,
    reasoned or wrote, or filed under another spelling."""
    conn = _counting(monkeypatch)
    after = datetime(2026, 1, 1, tzinfo=UTC)
    count = steps_pg.pg_written_after
    assert asyncio.run(count("o", "user_id", "u1", after, {STEP}, spellings=["u1", "Ünn"])) == 1
    [(sql, args)] = conn.asked
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.knowledge_reports WHERE org = $1"
        " AND person_keys && $3::text[] AND updated_at > $2)"
    )
    assert args == ("o", after, ["o/u1", "o/ünn"])
    conn.asked.clear()
    assert asyncio.run(count("o", "user_id", "u1", after, {STEP})) == 0
    assert conn.asked == []
