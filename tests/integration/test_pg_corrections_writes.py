"""Corrections written and read under the Postgres authority, against Postgres on a database
of the test's own (LOOM_PG_DSN) and the ClickHouse the run names (LOOM_CH_HOST): each writer
commits one head under the correction's claim, with no write fence and no ClickHouse
version; concurrent opens write one attempt and concurrent stages lose none; a stale writer
and a lost insert write nothing; a write beside an erasure page answers the corrections' busy
error, and an open user erasure is read between two transactions; every read answers what
the ClickHouse read answers on one seed, a page its walk cut short names where it stopped
and its cursors list every match, and each read reaches its index under a generic plan; the
first boot's step copies each correction's newest version, resuming after a stop, a large
plan a page alone; and a redaction of a copied correction rewrites its frozen ClickHouse
versions (server/knowledge/store/pg_corrections.py, server/knowledge/app/corrections_boot.py)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import asyncpg
import pytest

from server.core import mode_steps, pg
from server.core.cursors import decode_bound_cursor
from server.core.datetimes import naive_utc_now
from server.core.errors import ErasureRunningError, OverloadedError
from server.core.hashing import served_content_sha256
from server.erasure.domain.scopes import Unfinished
from server.knowledge.api.models_corrections import (
    CorrectionLimits,
    KnowledgeCorrectionsCheckpointInput,
    KnowledgeCorrectionsCloseInput,
    KnowledgeCorrectionsListInput,
    KnowledgeCorrectionsOpenInput,
)
from server.knowledge.app import corrections as app
from server.knowledge.app import corrections_boot, record_writes, report_refs
from server.knowledge.app.report_refs import Inspected, RefRead
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.store import corrections, pg_corrections
from server.settings import settings
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._pg_plans import Statement, plan_nodes, record_statements
from tests.integration._resources import unique_org
from tests.unit.principals import acting_as, principal

pytestmark = pytest.mark.asyncio

NS = "team"
STEP = "heads_copied:corrections"
MEMORY = f"memory:{uuid.UUID(int=7)}"
OLD = datetime(2026, 3, 4, 5, 6, 7, 123_000)
MIB = 1024 * 1024


@pytest.fixture
async def dsn(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[str]:
    async with own_database() as target:
        monkeypatch.setattr(settings, "pg_dsn", target)
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(pg, "_expected", None)
        try:
            yield target
        finally:
            await pg.close_pool()


@pytest.fixture
async def ch(dsn: str) -> AsyncIterator[Any]:
    async with stores() as client:
        yield client


@pytest.fixture
def org(ch: Any, monkeypatch: pytest.MonkeyPatch) -> str:
    """An open's reads outside the corrections: every replica stores them, each input reads
    at revision 3 (a report's filer is bob), a person is their own spelling and a token's
    claim decides its role. The writers' fence is never taken."""
    monkeypatch.setattr(app, "every_replica_stores_corrections", AsyncMock(return_value=True))

    async def read_each(scope: Any, refs: list[str], **_: Any) -> list[RefRead]:
        return [RefRead(3, "a" * 64, "bob" if r.startswith("report:") else "") for r in refs]

    async def inspect_each(scope: Any, refs: list[str], **_: Any) -> list[Inspected]:
        return [Inspected("read", 3, "a" * 64, "") for _ in refs]

    async def revisions_now(scope: Any, refs: list[str], **_: Any) -> dict[str, int]:
        return dict.fromkeys(refs, 3)

    async def same(org: str, subject: str) -> str:
        return subject

    async def no_grant(*_: Any) -> None:
        return None

    def no_fence(*_: Any, **__: Any) -> Any:
        raise AssertionError("a Postgres-mode correction write took the writers' fence")

    monkeypatch.setattr(report_refs, "read_each", read_each)
    monkeypatch.setattr(report_refs, "inspect_each", inspect_each)
    monkeypatch.setattr(report_refs, "revisions_now", revisions_now)
    monkeypatch.setattr(record_writes, "folded_person", same)
    monkeypatch.setattr("server.auth.authz.grant_role_for", no_grant)
    monkeypatch.setattr(record_writes.lease_writes, "fenced_many", no_fence)
    return unique_org("pg-correction-writes")


def _as(org: str, subject: str, role: str = "writer") -> Any:
    return acting_as(
        principal(role, org=org, subject=subject, service_account=False, namespaces=(NS,))
    )


async def _open(org: str, subject: str = "ana", inputs: list[str] | None = None) -> Any:
    with _as(org, subject):
        return await app.handle_knowledge_corrections_open(
            KnowledgeCorrectionsOpenInput(
                org=org, namespace=NS, agent="a", inputs=inputs or ["report:r1", MEMORY]
            )
        )


async def _stage(org: str, cid: str, stage: str, subject: str = "ana") -> Any:
    with _as(org, subject):
        return await app.handle_knowledge_corrections_checkpoint(
            KnowledgeCorrectionsCheckpointInput(
                org=org,
                namespace=NS,
                correction_id=cid,
                stage=stage,
                outcome="completed",
                inspected=[MEMORY],
            )
        )


async def _head(org: str, cid: str) -> dict[str, Any]:
    head = await pg_corrections.latest(org, NS, cid)
    assert head is not None
    return head


async def _clickhouse_rows(ch: Any, org: str) -> int:
    row = await ch.query_one(
        "SELECT count() AS n FROM loom.corrections WHERE org = {o:String}", params={"o": org}
    )
    assert row is not None
    return int(row["n"])


# ---- writes ------------------------------------------------------------------------------


async def test_an_open_a_stage_and_a_close_each_change_the_one_head(org: str, ch: Any) -> None:
    out = (await _open(org)).correction
    head = await _head(org, out.correction_id)
    expected = {
        "org": org,
        "namespace": NS,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "correction_id": out.correction_id,
        "version": 1,
        "attempt": 1,
        "opened_by": "human:ana",
        "people": ["ana", "bob"],
        "report_ids": ["r1"],
        "run_id": "",
        "inputs": json.dumps(
            [
                {"ref": "report:r1", "kind": "report", "revision": 3, "sha256": "a" * 64},
                {"ref": MEMORY, "kind": "memory", "revision": 3, "sha256": "a" * 64},
            ]
        ),
        "limits": json.dumps(CorrectionLimits().model_dump(exclude={"max_idle_s"})),
        "max_idle_s": CorrectionLimits().max_idle_s,
        "state": "open",
        "result": "",
        "reason": "",
        "stages": "[]",
        "cost_usd": 0.0,
        "plan": "",
        "plan_sha256": "",
        "plan_state": "",
        "plan_items": 0,
        "applied_items": 0,
        "outcomes": "[]",
        "decided_by": "",
        "decision_reason": "",
        "actor": "human:ana",
        "source_class": "asserted",
        "opened_at": head["opened_at"],
        "updated_at": head["opened_at"],
    }
    assert head == expected
    staged = (await _stage(org, out.correction_id, "read")).correction
    head = await _head(org, out.correction_id)
    assert (head["version"], staged.version) == (2, 2)
    assert [s["stage"] for s in json.loads(head["stages"])] == ["read"]
    with _as(org, "ana"):
        await app.handle_knowledge_corrections_close(
            KnowledgeCorrectionsCloseInput(
                org=org,
                namespace=NS,
                correction_id=out.correction_id,
                result="no_correction_needed",
                reason="Nothing is wrong.",
            )
        )
    closed = await _head(org, out.correction_id)
    assert {c: closed[c] for c in ("version", "state", "result", "reason")} == {
        "version": 3,
        "state": "closed",
        "result": "no_correction_needed",
        "reason": "Nothing is wrong.",
    }
    assert {c: closed[c] for c in closed if c not in ("version", "state", "result", "reason")} | {
        "updated_at": None
    } == {c: head[c] for c in head if c not in ("version", "state", "result", "reason")} | {
        "updated_at": None
    }
    # One head in Postgres; ClickHouse holds no version of it.
    assert await pg.fetchval("SELECT count(*) FROM loom.corrections WHERE org = $1", org) == 1
    assert await _clickhouse_rows(ch, org) == 0


async def test_concurrent_opens_of_the_same_inputs_write_one_attempt(org: str) -> None:
    """The claim still orders the opens: one writes attempt 1, every other resumes it or
    is asked to retry while the first holds the claim."""
    out = await asyncio.gather(*(_open(org) for _ in range(6)), return_exceptions=True)
    opened = [o for o in out if not isinstance(o, BaseException)]
    assert all(isinstance(o, OverloadedError) for o in out if isinstance(o, BaseException))
    assert [o.resumed for o in opened].count(False) == 1
    assert len({o.correction.correction_id for o in opened}) == 1
    rows = await pg.fetch("SELECT attempt FROM loom.corrections WHERE org = $1", org)
    assert [r["attempt"] for r in rows] == [1]


async def test_concurrent_stages_of_one_correction_lose_none(org: str) -> None:
    """Six stages at once: each that lands is appended to the head the one before wrote,
    one version a stage."""
    cid = (await _open(org)).correction.correction_id
    out = await asyncio.gather(
        *(_stage(org, cid, f"s{i}") for i in range(6)), return_exceptions=True
    )
    landed = [f"s{i}" for i, o in enumerate(out) if not isinstance(o, BaseException)]
    assert all(isinstance(o, OverloadedError) for o in out if isinstance(o, BaseException))
    head = await _head(org, cid)
    assert sorted(s["stage"] for s in json.loads(head["stages"])) == landed
    assert head["version"] == 1 + len(landed) and landed


async def test_a_stale_writer_and_a_lost_insert_write_nothing(org: str) -> None:
    """A writer whose claim expired while another wrote: its version is built on a head
    that moved, so it matches nothing and answers 503; a first version that meets the
    stored one does the same."""
    cid = (await _open(org)).correction.correction_id
    read = await _head(org, cid)
    await _stage(org, cid, "read")
    stale = {**read, "version": 2, "reason": "from the old head"}
    with pytest.raises(app.HeadMoved) as moved:
        await app.write_version(stale, 0, set(read["people"]), read=read)
    assert moved.value.status_code == 503 and moved.value.extra["retry_after_s"] == 1
    with pytest.raises(app.HeadMoved):
        await app.write_version({**read, "version": 1}, 0, set(read["people"]), read=None)
    head = await _head(org, cid)
    assert (head["version"], head["reason"]) == (2, "")


async def test_a_write_beside_an_erasure_page_answers_busy_and_writes_nothing(
    org: str, dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the lock wait reaches the caller as 503 POSTGRES_UNAVAILABLE: the
    corrections' busy error carries its retry."""
    cid = (await _open(org)).correction.correction_id
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 200)
    eraser = await asyncpg.connect(dsn)
    try:
        async with eraser.transaction():
            await eraser.execute(f"SELECT pg_advisory_xact_lock({pg.CORRECTIONS_LOCK_KEY})", org)
            with pytest.raises(pg_corrections.CorrectionsBusy) as busy:
                await _stage(org, cid, "read")
            with pytest.raises(pg_corrections.CorrectionsBusy):
                await _open(org, inputs=["report:r2"])
    finally:
        await eraser.close()
    assert busy.value.extra["retry_after_s"] == 1
    head = await _head(org, cid)
    assert (head["version"], head["stages"]) == (1, "[]")
    assert await pg.fetchval("SELECT count(*) FROM loom.corrections WHERE org = $1", org) == 1


async def _open_user_erasure(org: str, user: str) -> None:
    await pg.execute(
        "INSERT INTO loom.erasure_ledger (org, id, scope_type, scope_value, requested_at, "
        "requester) VALUES ($1, $2, 'user_id', $3, now(), 'ops')",
        org,
        uuid.uuid4(),
        user,
    )


class _Watched:
    """Each transaction a write opens and the directory read, in order: `begin`, then
    `commit` or `rollback`, and `directory`, which must come with no transaction open."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.events: list[str] = []
        self.open = False
        transaction = pg.transaction

        @contextlib.asynccontextmanager
        async def watched() -> AsyncIterator[Any]:
            self.events.append("begin")
            self.open = True
            try:
                async with transaction() as conn:
                    yield conn
            except BaseException:
                self.events.append("rollback")
                raise
            finally:
                self.open = False
            self.events.append("commit")

        async def spellings(org: str, asker: str) -> list[str]:
            assert not self.open, "the directory was read inside a transaction"
            self.events.append("directory")
            return [asker]

        monkeypatch.setattr(pg, "transaction", watched)
        monkeypatch.setattr("server.auth.aliases.spellings", spellings)


async def test_an_open_user_erasure_is_read_between_two_transactions(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another person's erasure lets the open through after a directory read outside the
    lock; the opener's own refuses it."""
    await _open_user_erasure(org, "olga")
    watched = _Watched(monkeypatch)
    out = await _open(org)
    # One directory read for each person the open names: its opener and the report's filer.
    assert watched.events == ["begin", "rollback", "directory", "directory", "begin", "commit"]
    assert (await _head(org, out.correction.correction_id))["version"] == 1
    await _open_user_erasure(org, "ana")
    with pytest.raises(ErasureRunningError):
        await _stage(org, out.correction.correction_id, "read")
    assert (await _head(org, out.correction.correction_id))["version"] == 1


# ---- reads -------------------------------------------------------------------------------


def _row(org: str, n: int, now: datetime, **cols: Any) -> dict[str, Any]:
    """Correction `n`: openers, states, plans, reports and idle times varied by `n`; the
    open ones changed 2.5 minutes ago or more, five minutes apart, so some are interrupted
    (max_idle_s 900) and none sits at the boundary."""
    state = ("open", "closed", "closed", "cancelled", "open")[n % 5]
    plan_state = ""
    if state == "closed":
        plan_state = ("awaiting_review", "partly_applied", "applied", "rejected", "")[n // 5 % 5]
    result = "awaiting_review" if plan_state else "no_correction_needed"
    reports = list(dict.fromkeys([f"r{n % 4}", *([f"r{n % 7}"] if n % 2 else [])]))
    changed = now - timedelta(seconds=150 + 300 * ((n * 7) % 41))
    row = {
        "org": org,
        "namespace": NS,
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "correction_id": f"c{n:03d}-01",
        "version": 1 + n % 3,
        "attempt": 1,
        "opened_by": f"human:op-{n % 3}",
        "people": sorted({f"op-{n % 3}", "bob"}),
        "report_ids": reports,
        "run_id": "",
        "inputs": "[]",
        "limits": '{"max_refs": 40, "max_stages": 20, "max_usd": 1.0}',
        "max_idle_s": 900,
        "state": state,
        "result": "" if state != "closed" else result,
        "reason": "" if state == "open" else f"words of {n}",
        "stages": "[]",
        "cost_usd": 0.25 * n,
        "plan": "[]" if plan_state else "",
        "plan_sha256": "p" * 64 if plan_state else "",
        "plan_state": plan_state,
        "plan_items": 2 if plan_state else 0,
        "applied_items": 1 if plan_state == "partly_applied" else 0,
        "outcomes": "[]",
        "decided_by": "adm" if plan_state in ("applied", "rejected") else "",
        "decision_reason": "",
        "actor": f"human:op-{n % 3}",
        "source_class": "asserted",
        "opened_at": changed - timedelta(hours=1),
        "updated_at": changed,
    }
    return {**row, **cols}


def _now_ms() -> datetime:
    now = naive_utc_now()
    return now.replace(microsecond=now.microsecond // 1000 * 1000)


async def _seeded(org: str, ch: Any) -> list[dict[str, Any]]:
    now = _now_ms()
    rows = [_row(org, n, now) for n in range(40)]
    rows[39]["updated_at"] = rows[38]["updated_at"]  # a tie the id breaks
    rows.append(_row(org, 40, now, namespace="other"))
    async with pg.transaction() as conn:
        for row in rows:
            assert await pg_corrections.insert_new(conn, row) is not None
    for row in rows:
        await corrections.insert_version(row, ch=ch)
    return rows


class _Both:
    """A read answered by each authority, on the same seed."""

    def __init__(self, ch: Any, monkeypatch: pytest.MonkeyPatch) -> None:
        self.ch, self.monkeypatch = ch, monkeypatch

    async def __call__(self, read: Any, *args: Any, **kw: Any) -> tuple[Any, Any]:
        from_pg = await read(*args, **kw)
        with self.monkeypatch.context() as patch:
            patch.setattr(pg, "enabled", lambda: False)
            from_ch = await read(*args, ch=self.ch, **kw)
        return _plain(from_pg), _plain(from_ch)


def _plain(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, bool):
        return int(value)
    return value


_FILTERS: list[dict[str, Any]] = [
    {},
    {"opener": "human:op-1"},
    {"opener": "human:op-2", "states": ["open"]},
    {"states": ["open"]},
    {"states": ["open"], "interrupted": True},
    {"interrupted": False},
    {"states": ["closed", "cancelled"]},
    {"plan_states": ["awaiting_review", "partly_applied"]},
    {"plan_states": ["rejected"]},
    {"report_id": "r1"},
    {"report_id": "r5", "states": ["closed"]},
    {"report_id": "nothing"},
]


async def test_every_read_answers_what_the_clickhouse_read_answers(
    org: str, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = await _seeded(org, ch)
    both = _Both(ch, monkeypatch)
    for f in _FILTERS:
        for limit in (3, 50):
            from_pg, from_ch = await both(corrections.list_corrections, org, NS, limit=limit, **f)
            assert from_pg == from_ch, f
        after = (rows[20]["updated_at"], rows[20]["correction_id"])
        from_pg, from_ch = await both(
            corrections.list_corrections, org, NS, limit=50, after=after, **f
        )
        assert from_pg == from_ch, f
    for read, args, kw in [
        (corrections.latest, (org, NS, "c005-01"), {}),
        (corrections.latest, (org, NS, "c999-01"), {}),
        (corrections.newest_attempt, (org, NS, "c010", "c020"), {}),
        (corrections.waiting_corrections, (org, NS), {"opened_by": None, "limit": 50}),
        (corrections.waiting_corrections, (org, NS), {"opened_by": None, "limit": 3}),
        (corrections.waiting_corrections, (org, NS), {"opened_by": "human:op-1", "limit": 50}),
    ]:
        from_pg, from_ch = await both(read, *args, **kw)
        assert from_pg == from_ch, (read.__name__, args, kw)
    asked = ["r0", "r1", "r5", "nothing"]
    from_pg, from_ch = await both(corrections.newest_by_reports, org, NS, asked)
    assert sorted(from_pg, key=str) == sorted(from_ch, key=str) and len(from_ch) == 3


# 1,000 corrections, the newest changed last: c0001000 is the newest. Every hundredth is
# open and every hundredth past 50 awaits review (20 wait); the three oldest past four are
# cancelled; 'rA' names 10 corrections, all awaiting review, and 'rB' 150, none of the
# newest 100.
_SEED_THOUSAND = """
INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt, opened_by,
    report_ids, inputs, limits, max_idle_s, state, result, plan_state, opened_at, updated_at)
SELECT $1, $2, 'c' || lpad(i::text, 7, '0'), 1, 1, 'human:p' || (i % 10),
    ARRAY['r' || (i % 50)]
        || CASE WHEN i % 100 = 50 THEN ARRAY['rA'] ELSE ARRAY[]::text[] END
        || CASE WHEN i % 6 = 0 AND i <= 900 THEN ARRAY['rB'] ELSE ARRAY[]::text[] END,
    '[]', '{}', 900,
    CASE WHEN i % 100 = 0 THEN 'open' WHEN i IN (5, 6, 7) THEN 'cancelled' ELSE 'closed' END,
    CASE WHEN i % 100 = 0 OR i IN (5, 6, 7) THEN ''
         WHEN i % 100 = 50 THEN 'awaiting_review' ELSE 'no_correction_needed' END,
    CASE WHEN i % 100 = 50 THEN 'awaiting_review' ELSE '' END,
    $3::timestamptz, $3::timestamptz + make_interval(secs => i)
FROM generate_series(1, 1000) AS i
"""


def _cid(i: int) -> str:
    return f"c{i:07d}"


async def _listed(org: str, **kw: Any) -> tuple[list[str], list[str]]:
    """Every page of the list an admin reads, followed to its end: the ids, and each
    page's next_cursor."""
    ids: list[str] = []
    cursors: list[str] = []
    cursor = ""
    with _as(org, "adm", "admin"):
        while True:
            out = await app.handle_knowledge_corrections_list(
                KnowledgeCorrectionsListInput(org=org, namespace=NS, cursor=cursor, **kw)
            )
            ids += [item.correction_id for item in out.items]
            cursors.append(out.next_cursor)
            if not out.next_cursor:
                return ids, cursors
            cursor = out.next_cursor


async def test_a_page_its_walk_cut_short_names_where_it_stopped(
    org: str, dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(_SEED_THOUSAND, org, NS, OLD.replace(tzinfo=UTC))
    finally:
        await admin.close()
    monkeypatch.setattr(settings, "knowledge_corrections_scan_cap", 100)
    newest = [_cid(i) for i in range(1000, 0, -1)]
    # A report named by fewer corrections than the cap is answered whole, by its GIN read.
    named = [c for c in newest if int(c[1:]) % 100 == 50]
    page = await corrections.list_corrections(org, NS, limit=50, report_id="rA")
    assert [r["correction_id"] for r in page.rows] == named and page.resume is None
    page = await corrections.list_corrections(
        org, NS, limit=50, report_id="rA", plan_states=["awaiting_review"]
    )
    assert [r["correction_id"] for r in page.rows] == named and page.resume is None
    # The waiting walk reads the 20 waiting corrections alone, and answers them whole.
    waiting = [c for c in newest if int(c[1:]) % 50 == 0]
    page = await corrections.list_corrections(
        org, NS, limit=50, plan_states=["awaiting_review", "partly_applied"]
    )
    assert [r["correction_id"] for r in page.rows] == named and page.resume is None
    page = await corrections.list_corrections(org, NS, limit=50, states=["open"], interrupted=True)
    opened = [c for c in waiting if c not in named]
    assert [r["correction_id"] for r in page.rows] == opened and page.resume is None
    # A filter matching three corrections older than the newest 100 answers no row and a
    # cursor at the walk's 100th row; the cursors list the three in order.
    with _as(org, "adm", "admin"):
        out = await app.handle_knowledge_corrections_list(
            KnowledgeCorrectionsListInput(org=org, namespace=NS, states=["cancelled"])
        )
    assert out.items == []
    scope = [app.LIST_OP, org, NS]
    at, ident = decode_bound_cursor(out.next_cursor, scope)
    assert (at, ident) == (OLD + timedelta(seconds=901), _cid(901))
    ids, cursors = await _listed(org, states=["cancelled"])
    assert ids == [_cid(7), _cid(6), _cid(5)] and len(cursors) == 10
    # A report named by more corrections than the cap is read by the walk, a short page at
    # a time; the cursors list all 150 in order.
    ids, _ = await _listed(org, report_id="rB")
    assert ids == [c for c in newest if int(c[1:]) % 6 == 0 and int(c[1:]) <= 900]
    # A full page goes on from its own last row.
    with _as(org, "adm", "admin"):
        out = await app.handle_knowledge_corrections_list(
            KnowledgeCorrectionsListInput(org=org, namespace=NS, limit=5)
        )
    assert [i.correction_id for i in out.items] == newest[:5]
    assert decode_bound_cursor(out.next_cursor, scope)[1] == newest[4]


# Corrections of one namespace ($1 the org): openers, reports, states and plans varied by
# i; one in a hundred open and one in a hundred awaiting review; the newest changed last.
_SEED_MANY = """
INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt, opened_by,
    report_ids, inputs, limits, max_idle_s, state, result, plan_state, opened_at, updated_at)
SELECT $1, $2, 'c' || lpad(i::text, 7, '0'), 1, 1, 'human:p' || (i % 1000),
    ARRAY['r' || (i % 5000)], '[]', '{}', 900,
    CASE WHEN i % 100 = 0 THEN 'open' WHEN i % 1000 = 1 THEN 'cancelled' ELSE 'closed' END,
    CASE WHEN i % 100 = 0 OR i % 1000 = 1 THEN ''
         WHEN i % 100 = 50 THEN 'awaiting_review' ELSE 'no_correction_needed' END,
    CASE WHEN i % 100 = 50 THEN 'awaiting_review' ELSE '' END,
    $3::timestamptz, $3::timestamptz + make_interval(secs => i)
FROM generate_series(1, $4) AS i
"""


async def _seeded_many(dsn: str, org: str) -> Any:
    admin = await asyncpg.connect(dsn)
    # A commit not yet flushed leaves its rows unhinted, and the vacuum below then marks
    # none of their pages all-visible: the test stores run with synchronous_commit off.
    await admin.execute("SET synchronous_commit = on")
    at = OLD.replace(tzinfo=UTC)
    await admin.execute(_SEED_MANY, org, NS, at, 100_000)
    await admin.execute(_SEED_MANY, org, "elsewhere", at, 20_000)
    # The visibility map lets the probe read its index alone.
    await admin.execute("VACUUM ANALYZE loom.corrections")
    return admin


def _record_snapshot(admin: Any, monkeypatch: pytest.MonkeyPatch) -> list[Statement]:
    """The statements the list's snapshot sends from now on, each run on `admin`."""
    sent: list[Statement] = []

    class _Recorded:
        async def fetch(self, sql: str, *args: Any) -> Any:
            sent.append((sql, args))
            return await admin.fetch(sql, *args)

        async def fetchval(self, sql: str, *args: Any) -> Any:
            sent.append((sql, args))
            return await admin.fetchval(sql, *args)

    @contextlib.asynccontextmanager
    async def snapshot() -> AsyncIterator[Any]:
        yield _Recorded()

    monkeypatch.setattr(pg_corrections, "_snapshot", snapshot)
    return sent


async def _generic(statement: Statement) -> list[dict[str, Any]]:
    async with pg.dedicated() as conn:  # a session of its own: the plan sets session state
        return await plan_nodes(conn, statement, "force_generic_plan")


def _scans(nodes: list[dict[str, Any]]) -> list[tuple[str, str]]:
    return [(n["Node Type"], n["Index Name"]) for n in nodes if "Index Name" in n]


_WALKS: list[tuple[dict[str, Any], str, str]] = [
    ({"opener": "human:p7"}, "corrections_by_opener", "Forward"),
    ({"opener": "human:p7", "states": ["open"]}, "corrections_by_opener", "Forward"),
    ({"plan_states": ["awaiting_review", "partly_applied"]}, "corrections_waiting", "Backward"),
    ({"states": ["open"], "interrupted": True}, "corrections_waiting", "Backward"),
    ({}, "corrections_queue", "Forward"),
    ({"states": ["closed"]}, "corrections_queue", "Forward"),
    ({"after": (OLD + timedelta(seconds=50_000), _cid(50_000))}, "corrections_queue", "Forward"),
]


@pytest.mark.parametrize(("filters", "index", "direction"), _WALKS)
async def test_each_list_walk_reads_its_index_under_a_generic_plan(
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
    filters: dict[str, Any],
    index: str,
    direction: str,
) -> None:
    """A cached statement may move to its generic plan: under it each walk still reads
    its own index in the list's order, at most the scan cap's entries of it."""
    org = unique_org("pg-correction-walks")
    admin = await _seeded_many(dsn, org)
    try:
        sent = _record_snapshot(admin, monkeypatch)
        monkeypatch.setattr(settings, "knowledge_corrections_scan_cap", 2_000)
        await corrections.list_corrections(org, NS, limit=50, **filters)
    finally:
        await admin.close()
    nodes = await _generic(sent[0])
    scans = [n for n in nodes if "Index Name" in n]
    assert [n["Index Name"] for n in scans] == [index], [n["Node Type"] for n in nodes]
    assert scans[0]["Scan Direction"] == direction
    assert all(n["Actual Rows"] <= 2_000 for n in scans)


async def test_the_probe_of_a_short_page_reads_its_index_alone(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A closed filter that matches few of the walk's rows answers a short page, and the
    probe for where the walk stopped reads index entries, no row."""
    org = unique_org("pg-correction-probe")
    admin = await _seeded_many(dsn, org)
    try:
        sent = _record_snapshot(admin, monkeypatch)
        monkeypatch.setattr(settings, "knowledge_corrections_scan_cap", 2_000)
        page = await corrections.list_corrections(org, NS, limit=50, states=["cancelled"])
    finally:
        await admin.close()
    assert len(page.rows) == 2 and page.resume == (OLD + timedelta(seconds=98_001), _cid(98_001))
    nodes = await _generic(sent[1])
    assert _scans(nodes) == [("Index Only Scan", "corrections_queue")]
    assert all(n["Heap Fetches"] == 0 for n in nodes if n["Node Type"] == "Index Only Scan")


async def test_a_report_s_corrections_are_read_through_the_gin_index(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The list by report, its cap check, and the newest correction of each of 50 reports
    read the GIN index on `report_ids`, and only the corrections that name an asked
    report."""
    org = unique_org("pg-correction-gin")
    admin = await _seeded_many(dsn, org)
    try:
        sent = _record_snapshot(admin, monkeypatch)
        page = await corrections.list_corrections(org, NS, limit=50, report_id="r7")
        assert len(page.rows) == 20 and page.resume is None
        pg_sent = record_statements(admin, monkeypatch)
        asked = [f"r{i}" for i in range(50)]
        newest = await corrections.newest_by_reports(org, NS, asked)
        assert len(newest) == 50
    finally:
        await admin.close()
    assert len(sent) == 2
    for statement in (*sent, pg_sent[0]):
        nodes = await _generic(statement)
        scans = _scans(nodes)
        assert scans and {name for _, name in scans} == {"corrections_report_ids"}, scans
        assert {kind for kind, _ in scans} == {"Bitmap Index Scan"}
        # 20 corrections name each report, in two namespaces.
        assert all(n["Actual Rows"] <= 50 * 24 for n in nodes if "Index Name" in n)


async def test_the_waiting_corrections_read_the_waiting_index_alone(
    dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The worklist's read and its count reach the waiting corrections through the partial
    index, whose predicate the statement spells as literals, never the namespace's other
    rows (2,000 of the 100,000 wait)."""
    org = unique_org("pg-correction-waiting")
    admin = await _seeded_many(dsn, org)
    try:
        sent = record_statements(admin, monkeypatch)
        rows = await corrections.waiting_corrections(org, NS, opened_by=None, limit=50)
    finally:
        await admin.close()
    assert len(rows) == 50 and rows[0]["total"] == 2_000
    nodes = await _generic(sent[0])
    assert {name for _, name in _scans(nodes)} == {"corrections_waiting"}
    assert not [n for n in nodes if n["Node Type"] == "Seq Scan"]
    assert all(n["Actual Rows"] <= 2_000 for n in nodes if "Index Name" in n)


# ---- the first boot's copy ---------------------------------------------------------------


async def test_the_first_boot_copies_each_correction_s_newest_version_and_resumes(
    org: str, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Corrections with several versions, one whose key Postgres cannot store and one whose
    newest version holds a version past bigint, in pages of two keys, the walk stopped
    after its first page and resumed: each storable correction's newest version is its
    head, read back as ClickHouse answers it, and every ClickHouse row stays."""
    now = _now_ms()
    rows = [
        _row(org, 1, now, version=1, state="open"),
        _row(org, 1, now, version=2, state="cancelled", reason="Stopped."),
        _row(org, 2, now),
        _row(org, 3, now, opened_by="human:\x00"),
        _row(org, 4, now, version=1),
        _row(org, 4, now, version=2**63),
        _row(org, 5, now, version=1),
        _row(org, 5, now, version=3, reason="nul \x00 words"),
        _row(org, 6, now),
    ]
    for row in rows:
        await corrections.insert_version(row, ch=ch)
    monkeypatch.setattr(corrections, "PAGE_ROWS", 2)
    afters: list[Any] = []
    keys = corrections.copy_keys

    async def stopped_after_one_page(after: Any, **kw: Any) -> list[Any]:
        afters.append(after)
        if len(afters) == 2:
            raise ConnectionError("stopped")
        return await keys(after, **kw)

    monkeypatch.setattr(corrections, "copy_keys", stopped_after_one_page)
    with pytest.raises(ConnectionError):
        await mode_steps.run_once(STEP, corrections_boot.mode_step(ch, Unfinished()))
    assert await mode_steps.open_steps([STEP]) == [STEP]
    await mode_steps.run_once(STEP, corrections_boot.mode_step(ch, Unfinished()))
    assert await mode_steps.open_steps([STEP]) == []
    assert afters[2] == afters[1]  # the resumed walk starts past the recorded cursor

    copied = await pg.fetch(
        "SELECT correction_id, copied_at IS NOT NULL AS copied FROM loom.corrections"
        " WHERE org = $1 ORDER BY correction_id",
        org,
    )
    assert [(r["correction_id"], r["copied"]) for r in copied] == [
        (f"c{n:03d}-01", True) for n in (1, 2, 5, 6)
    ]
    for n in (1, 2, 5, 6):
        head = await pg_corrections.latest(org, NS, f"c{n:03d}-01")
        with monkeypatch.context() as patch:
            patch.setattr(pg, "enabled", lambda: False)
            frozen = await corrections.latest(org, NS, f"c{n:03d}-01", ch=ch)
        assert _plain(head) == _plain(frozen)
    left = await ch.query_all(
        "SELECT correction_id, version FROM loom.corrections FINAL WHERE org = {o:String}"
        " ORDER BY correction_id",
        params={"o": org},
    )
    assert [(r["correction_id"], r["version"]) for r in left] == [
        ("c001-01", 2),
        ("c002-01", 3),
        ("c003-01", 1),
        ("c004-01", 2**63),
        ("c005-01", 3),
        ("c006-01", 1),
    ]


async def test_a_large_plan_is_copied_as_a_page_alone(
    org: str, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A correction whose plan is 20 MiB passes PAGE_BYTES alone: it is a page of its own,
    and the pages beside it stay under the bound."""
    now = _now_ms()
    plan = json.dumps([{"item": "a", "action": "add", "value": "x" * (20 * MIB)}])
    rows = [_row(org, n, now) for n in (1, 2, 3, 5, 6)]
    rows.insert(3, _row(org, 4, now, plan=plan, plan_state="awaiting_review"))
    for row in rows:
        await corrections.insert_version(row, ch=ch)
    pages: list[list[str]] = []
    copy = pg_corrections.copy

    async def recorded(conn: Any, page: list[dict[str, Any]]) -> int:
        # The walk reads every org's corrections; the pages are checked for this one's.
        if mine := [r["correction_id"] for r in page if r["org"] == org]:
            pages.append(mine)
        assert len(page) == 1 or sum(len(r["plan"]) for r in page) < mode_steps.PAGE_BYTES
        return await copy(conn, page)

    monkeypatch.setattr(pg_corrections, "copy", recorded)
    await mode_steps.run_once(STEP, corrections_boot.mode_step(ch, Unfinished()))
    ids = [f"c{n:03d}-01" for n in (1, 2, 3, 4, 5, 6)]
    assert pages == [ids[:3], ids[3:4], ids[4:]]
    head = await pg_corrections.latest(org, NS, ids[3])
    assert head is not None and head["plan"] == plan


async def test_redacting_a_copied_correction_rewrites_its_frozen_versions(
    org: str, ch: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A redaction replaces the item's value and the reasons of a copied correction in its
    head and, first, in every frozen ClickHouse version; a correction Postgres wrote itself
    sends no mutation."""
    value = "The refund window is 30 days."
    plan = json.dumps(
        [
            {"item": "a", "action": "add", "value": value},
            {"item": "b", "action": "add", "value": "Other."},
        ]
    )
    now = _now_ms()
    stages = json.dumps([{"stage": "read", "reason": "It quotes: " + value}])
    copied = _row(org, 1, now, version=2, plan=plan, stages=stages, reason="Closing: " + value)
    await corrections.insert_version({**copied, "version": 1, "plan": ""}, ch=ch)
    await corrections.insert_version(copied, ch=ch)
    await mode_steps.run_once(STEP, corrections_boot.mode_step(ch, Unfinished()))
    own = _row(org, 2, now, plan=plan, stages=stages, reason="Closing: " + value)
    async with pg.transaction() as conn:
        await pg_corrections.insert_new(conn, own)
    sent: list[str] = []
    rewrite = corrections.rewrite_frozen

    async def recorded(*args: Any, **kw: Any) -> None:
        sent.append(args[2])
        await rewrite(*args, **kw)

    monkeypatch.setattr(corrections, "rewrite_frozen", recorded)
    for head in (copied, own):
        await app.redact_item(org, NS, head["correction_id"], "a", served_content_sha256(value))
    assert sent == [copied["correction_id"]]
    frozen = await ch.query_all(
        "SELECT version, plan, stages, reason FROM loom.corrections WHERE org = {o:String}"
        " ORDER BY version",
        params={"o": org},
    )
    # A merge may have folded the two versions into one: whichever remain hold no value.
    assert frozen and all(value not in json.dumps(r) for r in frozen)
    assert frozen[-1]["plan"] == plan_rules.without_value(plan, "a")
    for head in (copied, own):
        stored = await pg_corrections.latest(org, NS, head["correction_id"])
        assert stored is not None and value not in json.dumps(stored, default=str)
        assert stored["version"] == head["version"] + 1
