"""The corrections' Postgres table and its erasure step, `pg_corrections.delete`
(server/erasure/store/steps_pg.py), against a Postgres database of the test's own
(LOOM_PG_DSN): a row written, changed and copied reads back as ClickHouse answers it with
the keys of its names; a namespace's erasure deletes in pages cut by rows and by stored
size, each under the org's corrections lock with a bounded wait; a user's erasure reads
only the corrections that name the user, through the GIN index, and leaves them as the
ClickHouse step leaves its own rows on the same seed (LOOM_CH_HOST); and the census, the
in-use check and the failover guard find what the step would change."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import random
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import pg
from server.erasure.store import steps_ledgers, steps_pg
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import reports as report_rules
from server.knowledge.store import corrections, pg_corrections
from server.settings import settings
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._pg_plans import plan_nodes
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NOW = datetime(2026, 3, 4, 5, 6, 7, 123_000)
MIB = 1024 * 1024


@pytest.fixture
async def admin(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Any]:
    """The server's Postgres pool on a migrated database of this test's own, and an admin
    connection to it."""
    async with own_database() as dsn:
        monkeypatch.setattr(settings, "storage_authority", "postgres")
        monkeypatch.setattr(settings, "pg_dsn", dsn)
        monkeypatch.setattr(pg, "_expected", None)
        conn = await asyncpg.connect(dsn)
        try:
            yield conn
        finally:
            await conn.close()
            await pg.close_pool()


def _row(org: str, ns: str, correction_id: str, **cols: Any) -> dict[str, Any]:
    """A correction row as the ClickHouse store answers it."""
    row: dict[str, Any] = {
        "org": org,
        "namespace": ns,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "correction_id": correction_id,
        "version": 1,
        "attempt": 1,
        "opened_by": "human:someone",
        "people": ["someone"],
        "report_ids": [],
        "run_id": "",
        "inputs": '[{"kind": "report", "ref": "report:r1", "revision": 1}]',
        "limits": '{"max_refs": 40, "max_stages": 20, "max_usd": 1.0}',
        "max_idle_s": 900,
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
        "actor": "human:someone",
        "source_class": "user",
        "opened_at": NOW,
        "updated_at": NOW,
    }
    return {**row, **cols}


async def _insert(rows: list[dict[str, Any]]) -> None:
    async with pg.transaction() as conn:
        for row in rows:
            assert await pg_corrections.insert_new(conn, row) == row["version"]


async def _keys(admin: Any, org: str, correction_id: str) -> list[str]:
    return list(
        await admin.fetchval(
            "SELECT person_keys FROM loom.corrections WHERE org = $1 AND correction_id = $2",
            org,
            correction_id,
        )
    )


async def test_a_row_reads_back_as_written_through_an_insert_an_update_and_a_copy(
    admin: Any,
) -> None:
    """Every field read back; a NUL in the words round-trips, and a plan whose value held
    one is stored as main's escaped text, its hash unchanged; the JSON columns are stored
    as main's text; each write keeps `person_keys` equal to the names it stores; a second
    first version and an update at a stale version change nothing; the newest attempt is
    read from the id range; only a copied row is `copied`."""
    org = unique_org("pg-corrections")
    base = "cor-0123456789abcdef0123"
    first = _row(org, "ns", f"{base}-01", user_id="Ünn", people=["Ünn", "kim"])
    await _insert([first])
    async with pg.transaction() as conn:
        assert await pg_corrections.insert_new(conn, {**first, "opened_by": "x"}) is None
    assert await pg_corrections.latest(org, "ns", f"{base}-01") == first
    assert await _keys(admin, org, f"{base}-01") == [f"{org}/kim", f"{org}/ünn"]

    plan = json.dumps([{"item": "a", "value": "nul \x00 here"}], ensure_ascii=False)
    closed = {
        **first,
        "version": 2,
        "state": "cancelled",
        "reason": "nul \x00 and é",
        "plan": plan,
        "plan_sha256": plan_rules.plan_sha256(plan),
        "plan_state": "rejected",
        "plan_items": 1,
        "stages": '[{"stage": "read", "reason": "looked"}]',
        "outcomes": '[{"item": "a", "state": "stale"}]',
        "cost_usd": 0.125,
        "decided_by": "Cy",
        "decision_reason": "not this way",
        "updated_at": NOW + timedelta(seconds=1),
    }
    async with pg.transaction() as conn:
        assert not await pg_corrections.update_at_version(conn, {**closed, "version": 3}, 2)
        assert await pg_corrections.update_at_version(conn, closed, 1)
    assert await pg_corrections.latest(org, "ns", f"{base}-01") == closed
    stored = await admin.fetchrow(
        "SELECT inputs, limits, stages, plan, outcomes FROM loom.corrections WHERE org = $1",
        org,
    )
    assert dict(stored) == {
        c: closed[c] for c in ("inputs", "limits", "stages", "plan", "outcomes")
    }
    assert plan_rules.plan_sha256(stored["plan"]) == closed["plan_sha256"]
    assert await _keys(admin, org, f"{base}-01") == [f"{org}/cy", f"{org}/kim", f"{org}/ünn"]

    second = _row(org, "ns", f"{base}-02", attempt=2, report_ids=["r1", "r2"])
    copied = _row(org, "ns", "cor-ffffffffffffffffffff-01", people=["Dee"], reason="x\x00")
    async with pg.transaction() as conn:
        assert await pg_corrections.copy(conn, [second, copied, {**first, "version": 9}]) == 2
    assert await pg_corrections.latest(org, "ns", f"{base}-01") == closed  # a head keeps itself
    assert await pg_corrections.latest(org, "ns", copied["correction_id"]) == copied
    assert await pg_corrections.newest_attempt(org, "ns", f"{base}-", f"{base}.") == second
    assert await pg_corrections.newest_attempt(org, "ns", "cor-0-", "cor-0.") is None
    assert await _keys(admin, org, copied["correction_id"]) == [f"{org}/dee"]
    assert await pg_corrections.copied(org, "ns", copied["correction_id"])
    assert not await pg_corrections.copied(org, "ns", f"{base}-01")
    assert await pg_corrections.latest(org, "ns\x00", f"{base}-01") is None


def _text(n: int, rng: random.Random) -> str:
    """`n` characters of text that does not compress."""
    return base64.b64encode(rng.randbytes(n * 3 // 4 + 3)).decode()[:n]


async def _seed_plans(org: str, ns: str, sizes: list[int], rng: random.Random) -> None:
    """One correction per size, its plan that many characters of incompressible text."""
    for i, size in enumerate(sizes):
        async with pg.transaction() as conn:
            row = _row(org, ns, f"cor-{i:020}-01", state="closed", plan=_text(size, rng))
            await pg_corrections.copy(conn, [row])


def _record_pages(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, int]]:
    """Each page the step keeps, as its rows and their stored size, from now on."""
    pages: list[tuple[int, int]] = []
    cut = steps_pg._cut

    def _recorded(rows: Any) -> list[Any]:
        kept = cut(rows)
        pages.append((len(kept), sum(int(r["size"]) for r in kept)))
        return kept

    monkeypatch.setattr(steps_pg, "_cut", _recorded)
    return pages


async def test_a_namespace_erasure_deletes_in_pages_of_rows_and_bytes(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Corrections whose plans hold 2 MiB (less what the row's other large columns hold)
    delete eight to a page; one whose plan holds 32 MiB is a page alone; another
    namespace's corrections stay."""
    org = unique_org("pg-corrections")
    rng = random.Random(7)
    await _seed_plans(org, "a", [2 * MIB - 1024] * 16 + [32 * MIB], rng)
    await _insert([_row(org, "b", "kept")])
    pages = _record_pages(monkeypatch)
    assert await steps_pg.delete_pg_corrections_by_namespace(org, "a") == 17
    assert [n for n, _ in pages] == [8, 8, 1]
    assert all(size <= steps_pg.ERASE_PAGE_BYTES for _, size in pages[:2])
    assert pages[2][1] > 32 * MIB
    left = await admin.fetch(
        "SELECT namespace, correction_id FROM loom.corrections WHERE org = $1", org
    )
    assert [tuple(r) for r in left] == [("b", "kept")]


async def _waiting_on_advisory_lock(admin: Any) -> None:
    """Return once a session waits for an advisory lock."""
    for _ in range(200):
        waiting = await admin.fetchval(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
        )
        if waiting:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("no session waits for an advisory lock")


async def test_a_writer_holding_the_lock_fails_the_page_and_the_rerun_deletes_what_is_left(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A page waits for the org's corrections lock at most `pg_commit_lock_timeout_ms`,
    then fails the step; a writer queued behind the eraser's request takes the lock once
    the eraser gave up; the saga's next run deletes what is left, that writer's row too."""
    org = unique_org("pg-corrections")
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 500)
    await _insert([_row(org, "a", "c1")])
    holder = await asyncpg.connect(settings.pg_dsn)
    queued = await asyncpg.connect(settings.pg_dsn)
    try:
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f"SELECT pg_advisory_xact_lock_shared({pg.CORRECTIONS_LOCK_KEY})", org)
        eraser = asyncio.create_task(steps_pg.delete_pg_corrections_by_namespace(org, "a"))
        await _waiting_on_advisory_lock(admin)

        async def _write() -> None:
            async with queued.transaction():
                await queued.execute(
                    f"SELECT pg_advisory_xact_lock_shared({pg.CORRECTIONS_LOCK_KEY})", org
                )
                await pg_corrections.insert_new(queued, _row(org, "a", "c2"))

        writer = asyncio.create_task(_write())
        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await eraser
        await asyncio.wait_for(writer, 5)
        await holder_tx.commit()
    finally:
        await holder.close()
        await queued.close()
    assert await steps_pg.delete_pg_corrections_by_namespace(org, "a") == 2
    assert not await admin.fetchval("SELECT count(*) FROM loom.corrections WHERE org = $1", org)


def _people_seed(org: str) -> list[dict[str, Any]]:
    """Corrections that name the user (`u-1`, also spelled `Ünn`) in each way the rule
    reads, and one that does not."""
    return [
        _row(org, "a", "opened", people=["Ünn"], opened_by="human:ünn", reason="mine"),
        _row(org, "a", "by_id", user_id="U-1", people=["kim"]),
        # The user came in through a stage, which the head's `people` holds.
        _row(org, "a", "staged", version=3, people=["kim", "u-1"], stages='[{"stage": "s"}]'),
        _row(
            org,
            "b",
            "rejected",
            state="closed",
            result="awaiting_review",
            reason="the plan",
            plan_state="rejected",
            people=["kim"],
            decided_by="ÜNN",
            decision_reason="not this way",
            actor="human:ünn",
        ),
        _row(
            org,
            "b",
            "cancelled",
            state="cancelled",
            reason="not needed",
            people=["kim"],
            decided_by="u-1",
            actor="human:u-1",
        ),
        _row(org, "c", "other", state="cancelled", reason="zed's", decided_by="zed"),
    ]


async def test_a_user_erasure_leaves_what_the_clickhouse_step_leaves(admin: Any) -> None:
    """On one seed in both stores: the corrections that rest on the user go, the user's
    decision leaves the others, a cancelled one's reason with it and a closed one's reason
    staying; another org's correction of the same names stays."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    org, other_org = unique_org("pg-corrections"), unique_org("pg-corrections")
    seed = [*_people_seed(org), _row(other_org, "a", "elsewhere", people=["Ünn"])]
    spellings = ["u-1", "ünn"]
    await _insert(seed)
    async with stores() as ch:
        for row in seed:
            await corrections.insert_version(row, ch=ch)
        await steps_ledgers.delete_corrections_by_user(org, spellings, ch=ch)
        found = await ch.query_all(
            f"SELECT {', '.join(corrections.COLUMNS)} FROM loom.corrections FINAL"
            " WHERE org IN {orgs:Array(String)}",
            params={"orgs": [org, other_org]},
        )
    assert await steps_pg.delete_pg_corrections_by_user(org, spellings) == 5
    expected = {(r["org"], r["correction_id"]): dict(r) for r in found}
    rows = await admin.fetch(
        f"SELECT {', '.join(pg_corrections.COLUMNS)} FROM loom.corrections"
        " WHERE org = ANY($1::text[])",
        [org, other_org],
    )
    actual = {(r["org"], r["correction_id"]): pg_corrections._out(r) for r in rows}
    assert actual == expected
    assert set(actual) == {(org, c) for c in ("rejected", "cancelled", "other")} | {
        (other_org, "elsewhere")
    }
    assert actual[(org, "rejected")]["reason"] == "the plan"
    assert actual[(org, "cancelled")]["reason"] == ""
    for org_, correction_id in actual:
        if org_ == org:
            assert f"{org}/ünn" not in await _keys(admin, org, correction_id)
            assert f"{org}/u-1" not in await _keys(admin, org, correction_id)


# 100,000 corrections of an org ($1), each opened by its own person or, every $3th, by
# 'u-1', under the user id $2; the keys as the codec computes them for ASCII names.
_SEED_MANY = """
INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt, opened_by,
    people, user_id, inputs, limits, max_idle_s, state, opened_at, updated_at, person_keys)
SELECT $1, 'a', 'c' || lpad(i::text, 6, '0'), 1, 1, 'human:' || person, ARRAY[person], $2,
    '[]', '{}', 900, 'open', $4, $4,
    ARRAY(SELECT DISTINCT $1 || '/' || lower(x) FROM unnest(ARRAY[person, $2]) AS x
    WHERE x <> '-')
FROM generate_series(1, 100000) AS i,
    LATERAL (SELECT CASE WHEN i % $3 = 0 THEN 'u-1' ELSE 'p' || i END AS person) AS r
"""


async def test_a_users_page_reads_only_the_corrections_that_name_the_user(admin: Any) -> None:
    """Planned with the user's keys, as the step plans each page, it reads the GIN index:
    over 100,000 corrections of which 100 name the user, and 100,000 of another org opened
    under the same user id, the page reads 100 rows."""
    org, other_org = unique_org("pg-corrections"), unique_org("pg-corrections")
    at = NOW.replace(tzinfo=UTC)
    await admin.execute(_SEED_MANY, org, "-", 1_000, at)
    await admin.execute(_SEED_MANY, other_org, "u-1", 10**9, at)
    await admin.execute("ANALYZE loom.corrections")
    keys = report_rules.person_keys(org, ["u-1"])
    statement = (steps_pg._CORRECTIONS_USER_PAGE, (org, keys, settings.pg_erasure_page_rows))
    async with pg.dedicated() as conn:  # a session of its own: the plan sets session state
        nodes = await plan_nodes(conn, statement, "force_custom_plan")
    scans = [n for n in nodes if n["Node Type"] == "Bitmap Index Scan"]
    assert [n["Index Name"] for n in scans] == ["corrections_person_keys"]
    heap = next(n for n in nodes if n["Node Type"] == "Bitmap Heap Scan")
    assert heap["Actual Rows"] == 100


async def test_the_census_and_the_failover_guard_count_what_the_step_changes(
    admin: Any,
) -> None:
    """A user's residue is the rows the step changes, counted by name; after it, none. The
    failover guard counts the corrections that rest on the user through `people` or that
    the user decided, written after an erasure, under any spelling, where a count without
    the spellings counts none of them. A correction held only in Postgres holds its
    namespace in use, and so does one the step cleared."""
    org = unique_org("pg-corrections")
    seed = _people_seed(org)
    await _insert(seed)
    spellings = ["u-1", "ünn"]
    residue = await steps_pg.pg_residue(org, "user_id", "u-1", spellings=spellings)
    assert residue["pg:loom.corrections"] == 5
    namespace = await steps_pg.pg_residue(org, "namespace", ["b"])
    assert namespace["pg:loom.corrections"] == 2
    assert await steps_pg.pg_holds_namespace(org, "a")

    done = datetime.now(UTC)
    later = done.replace(tzinfo=None) + timedelta(seconds=5)
    async with pg.transaction() as conn:
        for row in seed:
            moved = {**row, "version": row["version"] + 1, "updated_at": later}
            assert await pg_corrections.update_at_version(conn, moved, row["version"])
    step = {"pg_corrections.delete"}
    count = steps_pg.pg_written_after
    assert await count(org, "user_id", "u-1", done, step, spellings=spellings) == 5
    assert await count(org, "user_id", "u-1", done, step) == 0
    assert await steps_pg.delete_pg_corrections_by_user(org, spellings) == 5
    residue = await steps_pg.pg_residue(org, "user_id", "u-1", spellings=spellings)
    assert residue["pg:loom.corrections"] == 0
    # 'a' held only what rested on the user; 'b' keeps only the corrections the step cleared.
    assert not await steps_pg.pg_holds_namespace(org, "a")
    assert await steps_pg.pg_holds_namespace(org, "b")
