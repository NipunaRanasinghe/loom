"""The corrections under the Postgres authority: every writer keeps the correction's claim
and commits the head in one transaction under the org's corrections lock, with no write
fence; a head another writer changed since the read answers 503 (an accept is cut off), a
redaction of a copied correction rewrites its frozen ClickHouse versions first, every read
answers from Postgres, and a list page its walk cut short names where it stopped. The
corrections' ClickHouse erasure steps take the writers' fence only ClickHouse-only, and
ClickHouse-only writes never reach Postgres.

These tests fail when a Postgres-mode write takes the fence or inserts a ClickHouse version,
when a head that moved is written over, when the frozen rows are rewritten after the head or
for a correction Postgres wrote, and when a short page's cursor is lost."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server import boot
from server.core import leases, mode_steps, pg
from server.core.authority_copy import TABLE_CLASSES
from server.core.cursors import decode_bound_cursor
from server.core.errors import OverloadedError
from server.erasure.domain.scopes import Unfinished
from server.knowledge.app import corrections as corrections_app
from server.knowledge.app import corrections_apply, corrections_boot, gaps
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections as corrections_store
from server.knowledge.store import pg_corrections
from server.knowledge.store.pg_corrections import CorrectionPage
from server.operations.base import Role
from tests.unit.test_corrections import (
    NS,
    ORG,
    _as,
    _cancel,
    _close,
    _list,
    _open,
    _stage,
    _Store,
)
from tests.unit.test_corrections import store as store

MIGRATION = Path(__file__).resolve().parents[2] / "schemas/pg_migrations/088_corrections.sql"


class _Tx:
    """`pg.transaction`, logging what each transaction sends and whether one is open."""

    def __init__(self) -> None:
        self.log: list[tuple[Any, ...]] = []
        self.open = False

    async def execute(self, sql: str, *args: Any) -> None:
        self.log.append((sql, args))

    @asynccontextmanager
    async def __call__(self) -> AsyncIterator[_Tx]:
        self.open = True
        try:
            yield self
        finally:
            self.open = False


@pytest.fixture
def pg_store(store: _Store, monkeypatch: pytest.MonkeyPatch) -> _Store:
    """`store` under the Postgres authority: its rows are the heads, an insert meets a
    stored correction as a conflict and an update matches only the version read. Each
    write runs in `record_writes.committed`, whose transaction `store.tx` logs."""
    monkeypatch.setattr(pg, "enabled", lambda: True)
    tx = _Tx()
    monkeypatch.setattr(pg, "transaction", tx)
    store.tx = tx  # type: ignore[attr-defined]
    store.copied = set()  # type: ignore[attr-defined]

    async def since(*_: Any, **__: Any) -> bool:
        return False

    monkeypatch.setattr(gaps, "erasure_since", since)

    def kept(row: dict[str, Any]) -> dict[str, Any]:
        assert tx.open, "a head was written outside its transaction"
        return {c: row[c] for c in corrections_store.COLUMNS}

    async def insert_new(conn: Any, row: dict[str, Any]) -> int | None:
        if row["correction_id"] in store.rows:
            return None
        store.inserts.append(kept(row))
        store.rows[row["correction_id"]] = store.inserts[-1]
        return int(row["version"])

    async def update_at_version(conn: Any, row: dict[str, Any], read_version: int) -> bool:
        head = store.rows.get(row["correction_id"])
        if head is None or int(head["version"]) != read_version:
            return False
        store.inserts.append(kept(row))
        store.rows[row["correction_id"]] = store.inserts[-1]
        return True

    async def copied(org: str, namespace: str, correction_id: str) -> bool:
        return correction_id in store.copied  # type: ignore[attr-defined]

    async def clickhouse_insert(row: dict[str, Any], **_: Any) -> None:
        raise AssertionError("a ClickHouse version was inserted under the Postgres authority")

    monkeypatch.setattr(pg_corrections, "insert_new", insert_new)
    monkeypatch.setattr(pg_corrections, "update_at_version", update_at_version)
    monkeypatch.setattr(pg_corrections, "copied", copied)
    monkeypatch.setattr(corrections_store, "insert_version", clickhouse_insert)
    return store


def _locked(tx: _Tx) -> list[tuple[Any, ...]]:
    return [args for sql, args in tx.log if f"({pg.CORRECTIONS_LOCK_KEY})" in sql]


# ---- writes ------------------------------------------------------------------------------


def test_an_open_inserts_the_head_under_the_claim_and_the_orgs_lock(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    first = _open().correction
    row = pg_store.rows[first.correction_id]
    assert (row["version"], row["state"], row["actor"]) == (1, "open", "human:alice")
    # The claim stays a lease; the fence is gone; the lock is the org's, shared.
    assert pg_store.claims == [rules.claim_name(ORG, NS, first.correction_id[:-3])]
    assert pg_store.fences == []
    assert _locked(pg_store.tx) == [(ORG,)]  # type: ignore[attr-defined]
    assert "pg_advisory_xact_lock_shared" in pg_store.tx.log[1][0]  # type: ignore[attr-defined]


def test_an_open_that_meets_a_head_written_since_its_read_writes_nothing(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a claim that expired lets another open write the attempt between the read
    and the insert: the insert's conflict answers as a claim another change holds."""
    _as(monkeypatch, "alice")
    first = _open().correction
    pg_store.rows[first.correction_id]["state"] = "cancelled"

    async def stale(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(corrections_store, "newest_attempt", stale)
    written = len(pg_store.inserts)
    with pytest.raises(OverloadedError) as busy:
        _open()
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 1
    assert len(pg_store.inserts) == written


def test_each_change_replaces_the_head_at_the_version_it_read(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    assert _stage(cid).correction.version == 2
    assert _close(cid, "no_correction_needed").correction.version == 3
    other = _open(inputs=["report:r2"]).correction.correction_id
    _as(monkeypatch, "erin", Role.ADMIN)
    assert _cancel(other).correction.state == "cancelled"
    assert [(r["correction_id"] == cid, r["version"]) for r in pg_store.inserts] == [
        (True, 1),
        (True, 2),
        (True, 3),
        (False, 1),
        (False, 2),
    ]
    assert len(_locked(pg_store.tx)) == 5 and pg_store.fences == []  # type: ignore[attr-defined]


@pytest.mark.parametrize("change", ["checkpoint", "close", "cancel"])
def test_a_change_whose_head_moved_since_its_read_answers_503(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    real = corrections_store.latest

    async def behind(org: str, namespace: str, correction_id: str, **_: Any) -> Any:
        """The head as another writer left it before this one's claim expired."""
        row = await real(org, namespace, correction_id)
        return None if row is None else {**row, "version": int(row["version"]) - 1}

    monkeypatch.setattr(corrections_store, "latest", behind)
    pg_store.rows[cid]["version"] = 2
    written = len(pg_store.inserts)
    calls = {
        "checkpoint": lambda: _stage(cid),
        "close": lambda: _close(cid, "no_correction_needed"),
        "cancel": lambda: _cancel(cid),
    }
    with pytest.raises(corrections_app.HeadMoved) as busy:
        calls[change]()
    assert busy.value.status_code == 503 and busy.value.extra["retry_after_s"] == 1
    assert len(pg_store.inserts) == written


def test_an_accept_whose_head_moved_is_cut_off_as_an_expired_claim(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    row = {**pg_store.rows[cid], "plan": "[]", "plan_state": "awaiting_review"}
    caller = corrections_app.Caller("human:erin", "erin", True)
    with pytest.raises(leases.ClaimExpired):
        asyncio.run(corrections_apply._store({**row, "version": 7}, caller, 0, []))
    stored = asyncio.run(corrections_apply._store(row, caller, 0, []))
    assert pg_store.rows[cid] == {c: stored[c] for c in corrections_store.COLUMNS}
    assert stored["decided_by"] == "erin" and stored["version"] == 2


VALUE = "The refund window is 30 days."
PLAN = json.dumps(
    [
        {"item": "a", "action": "set", "value": VALUE},
        {"item": "b", "action": "set", "value": "Other."},
    ]
)


def _redactable(store: _Store, monkeypatch: pytest.MonkeyPatch) -> str:
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    store.rows[cid].update(
        plan=PLAN,
        stages=json.dumps([{"stage": "read", "reason": "It quotes: " + VALUE}]),
        reason="Closing: " + VALUE,
    )
    return cid


def test_redacting_a_copied_correction_rewrites_its_frozen_versions_before_its_head(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.hashing import served_content_sha256

    cid = _redactable(pg_store, monkeypatch)
    pg_store.copied.add(cid)  # type: ignore[attr-defined]
    sent: list[Any] = []

    async def frozen_versions(org: str, namespace: str, correction_id: str) -> list[Any]:
        return [
            {"version": 1, "plan": "", "stages": "[]"},
            {"version": 2, "plan": PLAN, "stages": json.dumps([{"reason": VALUE}])},
        ]

    async def rewrite_frozen(*args: Any) -> None:
        sent.append((args, len(pg_store.inserts)))

    monkeypatch.setattr(corrections_store, "frozen_versions", frozen_versions)
    monkeypatch.setattr(corrections_store, "rewrite_frozen", rewrite_frozen)
    written = len(pg_store.inserts)
    asyncio.run(corrections_app.redact_item(ORG, NS, cid, "a", served_content_sha256(VALUE)))
    [((org, ns, ident, plans, stages), before)] = sent
    assert (org, ns, ident, before) == (ORG, NS, cid, written)
    assert plans == {2: plan_rules.without_value(PLAN, "a")}
    assert stages == {1: "[]", 2: json.dumps([{"reason": ""}])}
    head = pg_store.rows[cid]
    assert VALUE not in json.dumps(head, default=str) and head["version"] == 2


def test_redacting_a_correction_postgres_wrote_sends_no_clickhouse_statement(
    pg_store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.core.hashing import served_content_sha256

    cid = _redactable(pg_store, monkeypatch)

    async def untouched(*_: Any) -> Any:
        raise AssertionError("a correction Postgres wrote has no frozen versions")

    monkeypatch.setattr(corrections_store, "frozen_versions", untouched)
    monkeypatch.setattr(corrections_store, "rewrite_frozen", untouched)
    asyncio.run(corrections_app.redact_item(ORG, NS, cid, "a", served_content_sha256(VALUE)))
    assert VALUE not in json.dumps(pg_store.rows[cid], default=str)


def test_clickhouse_only_writes_inside_the_fence_and_sends_nothing_to_postgres(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refused(*_: Any, **__: Any) -> Any:
        raise AssertionError("ClickHouse-only reached Postgres")

    for name in ("insert_new", "update_at_version", "copied"):
        monkeypatch.setattr(pg_corrections, name, refused)
    monkeypatch.setattr(pg, "transaction", refused)
    _as(monkeypatch, "alice")
    cid = _open().correction.correction_id
    _stage(cid)
    _close(cid, "no_correction_needed")
    assert [r["version"] for r in store.inserts] == [1, 2, 3]
    assert store.fences == [[rules.writer_lease_name(ORG)]] * 3


@pytest.mark.parametrize("postgres", [False, True])
async def test_the_corrections_clickhouse_erasure_takes_the_fence_only_where_writers_do(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """ClickHouse-only, both correction steps run inside the writers' fence; under the
    Postgres authority no writer writes the ClickHouse table, so neither takes it. Either
    way the statements read in sequence."""
    from server.core import lease_writes
    from server.core.ch import sequential_reads_active
    from server.erasure.store import steps_ledgers

    fences: list[str] = []
    sent: list[bool] = []

    @asynccontextmanager
    async def fenced(name: str, **_: Any) -> AsyncIterator[Any]:
        fences.append(name)
        yield lambda _uncertain: None

    async def statement(*_: Any, **__: Any) -> int:
        sent.append(sequential_reads_active())
        return 1

    class _Ch:
        async def query_all(self, *_: Any, **__: Any) -> list[Any]:
            sent.append(sequential_reads_active())
            return [{"namespace": NS, "correction_id": "c1"}]

    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(lease_writes, "fenced", fenced)
    monkeypatch.setattr(steps_ledgers, "delete_scoped", statement)
    monkeypatch.setattr(steps_ledgers, "count_then_mutate", statement)
    assert await steps_ledgers.delete_corrections_by_user(ORG, ["erin"], ch=_Ch()) == 2
    assert await steps_ledgers.delete_corrections_by_namespace(ORG, NS, ch=None) == 1
    assert fences == ([] if postgres else [rules.writer_lease_name(ORG)] * 2)
    assert sent == [True, True, True, True]


# ---- reads -------------------------------------------------------------------------------


async def test_every_read_answers_from_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[tuple[str, tuple[Any, ...]]] = []

    def recorded(name: str) -> Any:
        async def read(*args: Any, **kw: Any) -> Any:
            asked.append((name, args))
            return CorrectionPage([]) if name == "list_corrections" else []

        return read

    class _NoClickHouse:
        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"a ClickHouse read ({name}) under the Postgres authority")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    for name in (
        "latest",
        "newest_attempt",
        "list_corrections",
        "waiting_corrections",
        "newest_by_reports",
    ):
        monkeypatch.setattr(pg_corrections, name, recorded(name))
    ch: Any = _NoClickHouse()
    await corrections_store.latest(ORG, NS, "c1", ch=ch)
    await corrections_store.newest_attempt(ORG, NS, "a", "b", ch=ch)
    await corrections_store.list_corrections(ORG, NS, limit=5, ch=ch)
    await corrections_store.waiting_corrections(ORG, NS, opened_by=None, limit=5, ch=ch)
    await corrections_store.newest_by_reports(ORG, NS, ["r1"], ch=ch)
    assert asked == [
        ("latest", (ORG, NS, "c1")),
        ("newest_attempt", (ORG, NS, "a", "b")),
        ("list_corrections", (ORG, NS)),
        ("waiting_corrections", (ORG, NS)),
        ("newest_by_reports", (ORG, NS, ["r1"])),
    ]


def test_a_page_its_walk_cut_short_names_where_the_next_one_starts(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    at = datetime(2026, 1, 2, 3, 4, 5, 678_000)

    async def short(org: str, namespace: str, **asked: Any) -> CorrectionPage:
        return CorrectionPage([], (at, "cor-0-01"))

    monkeypatch.setattr(corrections_store, "list_corrections", short)
    _as(monkeypatch, "erin", Role.ADMIN)
    out = _list(states=["closed"])
    scope = [corrections_app.LIST_OP, ORG, NS]
    assert out.items == [] and decode_bound_cursor(out.next_cursor, scope) == (at, "cor-0-01")


class _Conn:
    """A snapshot's connection: answers each statement in turn from `answers`."""

    def __init__(self, answers: list[Any]) -> None:
        self.answers = answers
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        return self.answers.pop(0)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        self.sent.append((sql, args))
        return self.answers.pop(0)


def _row(n: int) -> dict[str, Any]:
    return {
        "correction_id": f"c{n}",
        "updated_at": datetime(2026, 1, 1, 0, 0, n),
        "opened_at": datetime(2026, 1, 1),
        "report_ids": ["r1"],
        "interrupted": False,
    }


def _listing(monkeypatch: pytest.MonkeyPatch, answers: list[Any], **kw: Any) -> Any:
    conn = _Conn(answers)

    @asynccontextmanager
    async def snapshot() -> AsyncIterator[_Conn]:
        yield conn

    monkeypatch.setattr(pg_corrections, "_snapshot", snapshot)
    monkeypatch.setattr(pg_corrections.settings, "knowledge_corrections_scan_cap", 3)
    page = asyncio.run(pg_corrections.list_corrections(ORG, NS, limit=kw.pop("limit", 6), **kw))
    return page, conn.sent


def test_a_walk_reads_at_most_the_cap_and_applies_the_other_filters_over_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page, sent = _listing(monkeypatch, [[_row(3)], [_row(2), _row(1)]], states=["closed"])
    [(sql, args), (probe, probe_args)] = sent
    assert sql.startswith(f"SELECT * FROM (SELECT {pg_corrections._LISTED},")
    assert "WHERE org = $1 AND namespace = $2 AND TRUE ORDER BY" in sql
    assert ") w WHERE state = ANY($4::text[]) ORDER BY updated_at DESC" in sql
    assert args == (ORG, NS, 3, ["closed"], 6)
    # The walk read the cap with rows past it: the page goes on from its last row read.
    assert probe.endswith("OFFSET $3 LIMIT 2") and probe_args == (ORG, NS, 2)
    assert page.rows[0]["correction_id"] == "c3"
    assert page.resume == (datetime(2026, 1, 1, 0, 0, 2), "c2")


def test_a_full_page_and_a_walk_that_ended_name_no_resume(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    full, sent = _listing(monkeypatch, [[_row(n) for n in range(2)]], limit=2, states=["closed"])
    assert full.resume is None and len(sent) == 1
    ended, sent = _listing(monkeypatch, [[_row(1)], [_row(1)]], states=["closed"])
    assert ended.resume is None and len(sent) == 2
    # No filter past the walk's own and fewer rows than the cap: no probe.
    walked, sent = _listing(monkeypatch, [[_row(1)]])
    assert walked.resume is None and len(sent) == 1


@pytest.mark.parametrize(
    ("filters", "walk"),
    [
        ({"opener": "human:ann", "states": ["open"]}, "opened_by = $3"),
        ({"plan_states": ["awaiting_review"]}, pg_corrections._WAITING),
        ({"plan_states": ["partly_applied", "awaiting_review"]}, pg_corrections._WAITING),
        ({"states": ["open"]}, pg_corrections._WAITING),
        ({"states": ["open"], "interrupted": True}, pg_corrections._WAITING),
        ({"interrupted": True}, pg_corrections._WAITING),
        ({"plan_states": ["applied", "awaiting_review"]}, "TRUE"),
        ({"states": ["open", "closed"]}, "TRUE"),
        ({"interrupted": False}, "TRUE"),
        ({}, "TRUE"),
    ],
)
def test_each_filter_set_walks_the_index_that_holds_its_matches(
    filters: dict[str, Any], walk: str
) -> None:
    f = pg_corrections._filters(
        filters.get("opener"),
        filters.get("states"),
        filters.get("plan_states"),
        filters.get("interrupted"),
        "",
    )
    where, _ = pg_corrections._walk(f, pg_corrections._Args(ORG, NS))
    assert where == walk


def test_a_reports_corrections_are_read_through_its_index_up_to_the_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    page, sent = _listing(monkeypatch, [None, [_row(2)]], report_id="r1", states=["open"])
    [(probe, probe_args), (sql, args)] = sent
    assert probe == pg_corrections._NAMED_PAST_CAP and probe_args == (ORG, NS, "r1", 3)
    assert sql.startswith("WITH named AS MATERIALIZED (SELECT")
    assert "report_ids @> ARRAY[$3]::text[])" in sql and "LIMIT" not in sql.split(")")[0]
    assert args == (ORG, NS, "r1", ["open"], 6) and page.resume is None
    # More name it than the cap: the waiting walk reads it as one more filter.
    page, sent = _listing(monkeypatch, [1, [], [_row(1)]], report_id="r1", states=["open"])
    walk = sent[1][0]
    assert pg_corrections._WAITING in walk and "w WHERE state = ANY($4::text[])" in walk
    assert "report_ids @> ARRAY[$5]::text[]" in walk and page.resume is None


def test_a_filter_no_row_can_hold_reads_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    page, sent = _listing(monkeypatch, [], opener="a\x00b")
    assert page == CorrectionPage([]) and sent == []


def test_the_reads_write_the_waiting_index_and_the_lists_columns_as_their_sources() -> None:
    sql = MIGRATION.read_text()
    assert f"WHERE {pg_corrections._WAITING[1:-1]};" in sql
    states = ", ".join(f"'{s}'" for s in sorted(rules.RESUMED_PLAN_STATES))
    assert pg_corrections._RESUMED == f"plan_state IN ({states})"
    assert pg_corrections.LIST_COLUMNS == corrections_store.LIST_COLUMNS
    assert pg_corrections.INTERRUPTED in pg_corrections._WAITING_ROWS


# ---- the first boot's copy ---------------------------------------------------------------

STEP = "heads_copied:corrections"
MIB = 1024 * 1024


class _CopyConn:
    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[Any, ...]]] = []

    async def execute(self, sql: str, *args: Any) -> str:
        self.sent.append((sql, args))
        return f"INSERT 0 {len(args[0])}"


def _copy_row(**cols: Any) -> dict[str, Any]:
    at = datetime(2026, 1, 2, 3, 4, 5)
    row: dict[str, Any] = {c: "" for c in corrections_store.COLUMNS}
    row.update(
        org=ORG,
        namespace=NS,
        agent="-",
        user_id="-",
        session_id="-",
        version=1,
        attempt=1,
        people=[],
        report_ids=[],
        max_idle_s=60,
        state="open",
        reason="",
        stages="[]",
        cost_usd=0.0,
        plan_items=0,
        applied_items=0,
        outcomes="[]",
        decision_reason="",
        opened_at=at,
        updated_at=at,
    )
    return {**row, **cols}


def test_the_copy_pages_by_rows_and_bytes_and_leaves_what_postgres_cannot_hold(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A page is the next keys cut at PAGE_BYTES (a larger correction a page alone), read
    FINAL over their key range; a correction holding text Postgres cannot store outside
    its words, or a version past bigint, is left in ClickHouse and logged by its key, and
    the walk's end logs the count. The cursor is the page's last key, as one JSON string."""
    keys = [
        corrections_store.CopyKey(ORG, NS, "c1", 1),
        corrections_store.CopyKey(ORG, NS, "c2", 9 * MIB),
        corrections_store.CopyKey(ORG, NS, "c3", 9 * MIB),
    ]
    rows = [
        _copy_row(correction_id="c1", reason="a\x00b"),
        _copy_row(correction_id="c2", plan_sha256="k\x00"),
        _copy_row(correction_id="c2b", version=2**63),
    ]
    asked: list[Any] = []

    async def copy_keys(after: tuple[str, str, str], *, ch: Any) -> list[Any]:
        asked.append(("keys", after))
        return keys if len(asked) == 1 else []

    async def copy_rows(first: Any, last: Any, *, ch: Any) -> list[dict[str, Any]]:
        asked.append(("rows", first.correction_id, last.correction_id))
        return rows

    monkeypatch.setattr(corrections_store, "copy_keys", copy_keys)
    monkeypatch.setattr(corrections_store, "copy_rows", copy_rows)
    step = corrections_boot.mode_step(None, Unfinished(orgs=frozenset({ORG})))
    assert step.clear is None
    with caplog.at_level("WARNING", logger="loom.knowledge.corrections_boot"):
        page = asyncio.run(step.page(None))
        assert asked == [("keys", ("", "", "")), ("rows", "c1", "c2")]
        assert page.last == json.dumps([ORG, NS, "c2"])
        conn = _CopyConn()
        assert page.insert is not None and asyncio.run(page.insert(conn)) == 1
        [(sql, args)] = conn.sent
        assert sql == pg_corrections._COPY
        assert args[pg_corrections._STORED.index("correction_id")] == ["c1"]
        assert json.loads(args[pg_corrections._STORED.index("reason")][0]) == "a\x00b"
        end = asyncio.run(step.page(page.last))
        assert end == mode_steps.Page(None, None) and asked[-1] == ("keys", (ORG, NS, "c2"))
    assert [r.getMessage() for r in caplog.records] == [
        *(
            f"corrections copy: correction {(ORG, NS, cid)!r} holds text Postgres cannot "
            "store or a version past bigint; left in ClickHouse"
            for cid in ("c2", "c2b")
        ),
        "corrections copy: 2 correction(s) Postgres cannot store left in ClickHouse",
    ]


def test_the_copy_is_a_first_boot_step_after_the_reports_copy() -> None:
    steps = list(boot.MODE_STEPS)
    assert steps.index(STEP) == steps.index("heads_copied:knowledge_reports") + 1
    assert TABLE_CLASSES["corrections"] == "empty by design"


def test_the_frozen_rewrite_binds_each_versions_text_and_clears_every_reason() -> None:
    sent: list[tuple[str, dict[str, Any]]] = []

    class _Ch:
        async def execute(self, sql: str, *, params: dict[str, Any]) -> None:
            sent.append((sql, params))

    asyncio.run(
        corrections_store.rewrite_frozen(ORG, NS, "c1", {2: "P"}, {1: "[]", 2: "S"}, ch=_Ch())
    )
    [(sql, params)] = sent
    assert sql.startswith("ALTER TABLE loom.corrections UPDATE plan = multiIf(")
    assert "plan = multiIf(version = {plan_v0:UInt64}, {plan_t0:String}, plan)" in sql
    assert "stages = multiIf(version = {stages_v0:UInt64}, {stages_t0:String}," in sql
    assert "reason = '', decision_reason = ''" in sql and sql.endswith("mutations_sync = 2")
    assert (params["plan_v0"], params["plan_t0"], params["stages_v1"]) == (2, "P", 2)


def test_a_postgres_restore_replay_scrubs_the_plan_item_of_the_publishing_correction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The replay of a redaction whose version the restore made a live head again scrubs
    the version in place, and with it the plan item the correction that published it
    holds, which the restored copy may hold too."""
    import server.memory.store as memory_repo
    from server.memory.app import curation, restore_reconcile
    from server.memory.domain.delete_marks import correction_trace

    target = type(
        "Target",
        (),
        {
            "namespace": NS,
            "agent": "-",
            "user_id": "-",
            "session_id": "-",
            "memory_key": "k",
            "source_trace": correction_trace("cor-1-01", "a"),
            "content_sha256": "h" * 64,
        },
    )()
    redacted: list[Any] = []

    async def find(*_: Any) -> Any:
        return target

    async def refused_head(*_: Any, **__: Any) -> Any:
        return type("Out", (), {"redacted": False})()

    async def none(*_: Any, **__: Any) -> list[Any]:
        return []

    async def redact_item(*args: Any) -> None:
        redacted.append(args)

    monkeypatch.setattr(memory_repo, "find_history_target", find)
    monkeypatch.setattr(curation, "redact_version", refused_head)
    monkeypatch.setattr(memory_repo, "profile_keys_built_from", none)
    monkeypatch.setattr(memory_repo, "redact_versions", none)
    monkeypatch.setattr(corrections_app, "redact_item", redact_item)
    entry = {"org": ORG, "memory_id": "m1", "version": 3, "redaction_reason": "leak|ana"}
    assert asyncio.run(restore_reconcile.replay_redaction(entry, "postgres")) == "redacted"
    assert redacted == [(ORG, NS, "cor-1-01", "a", "h" * 64)]
    redacted.clear()
    assert asyncio.run(restore_reconcile.replay_redaction(entry, "clickhouse")) == "covered"
    assert redacted == []
