"""The knowledge reports' Postgres table and its erasure step, `pg_reports.delete`
(server/erasure/store/steps_pg.py), against a Postgres database of the test's own
(LOOM_PG_DSN): a row written, changed and copied reads back as ClickHouse answers it with
the keys of its names; a namespace's erasure deletes in pages cut by rows and by stored
size, each under the org's report lock with a bounded wait; a user's erasure reads only
the reports that name the user, through the GIN index, and leaves them as the ClickHouse
step leaves its own rows on the same seed (LOOM_CH_HOST); and the census, the in-use check
and the failover guard find what the step would change."""

from __future__ import annotations

import asyncio
import os
import random
import string
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import pytest

from server.core import pg
from server.erasure.store import steps_ledgers, steps_pg
from server.knowledge.domain import reports as rules
from server.knowledge.store import pg_reports, reports
from server.settings import settings
from tests.integration._in_process import stores
from tests.integration._pg_database import own_database
from tests.integration._pg_plans import plan_nodes
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NOW = datetime(2026, 3, 4, 5, 6, 7, 123_000)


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


def _row(org: str, ns: str, report_id: str, **cols: Any) -> dict[str, Any]:
    """A report row as the ClickHouse store answers it."""
    row: dict[str, Any] = {
        "org": org,
        "namespace": ns,
        "agent": "-",
        "user_id": "-",
        "session_id": "-",
        "report_id": report_id,
        "version": 1,
        "kind": "missing",
        "state": "open",
        "target_kind": "",
        "target_key": "",
        "target_version": 0,
        "target_sha256": "",
        "target_copy": "",
        "problem": "nothing answers this",
        "suggested_correction": "",
        "run_id": "",
        "evidence": [],
        "related": [],
        "reporter": "someone",
        "assignee": "",
        "reason": "",
        "reason_by": "",
        "resolution_revision": "",
        "resolution_kind": "",
        "resolution_key": "",
        "resolution_agent": "",
        "search": "",
        "resolution_action": "",
        "remove_what": "",
        "actor": "human:someone",
        "written_by": "someone",
        "source_class": "user",
        "created_at": NOW,
        "updated_at": NOW,
    }
    return {**row, **cols}


async def _insert(rows: list[dict[str, Any]]) -> None:
    async with pg.transaction() as conn:
        for row in rows:
            assert await pg_reports.insert_new(conn, row) == row["version"]


async def _keys(admin: Any, org: str, report_id: str) -> list[str]:
    return list(
        await admin.fetchval(
            "SELECT person_keys FROM loom.knowledge_reports WHERE org = $1 AND report_id = $2",
            org,
            report_id,
        )
    )


async def test_a_row_reads_back_as_written_through_an_insert_an_update_and_a_copy(
    admin: Any,
) -> None:
    """Every field read back; a NUL in the words round-trips and search is stored as the
    writer gave it; each write keeps `person_keys` equal to the names it stores; a second
    first version and an update at a stale version change nothing; only a copied row is
    `copied`."""
    org = unique_org("pg-reports")
    first = _row(
        org,
        "ns",
        "r1",
        user_id="Ünn",
        problem="nul \x00 and é",
        search='{"op":"memory.search","request_id":"q"}',
        evidence=["gap:1", "run:2"],
    )
    await _insert([first])
    async with pg.transaction() as conn:
        assert await pg_reports.insert_new(conn, {**first, "problem": "again"}) is None
    assert await pg_reports.latest(org, "ns", "r1") == first
    assert (
        await admin.fetchval("SELECT search FROM loom.knowledge_reports WHERE org = $1", org)
        == first["search"]
    )
    assert await _keys(admin, org, "r1") == [f"{org}/someone", f"{org}/ünn"]

    taken = {
        **first,
        "version": 2,
        "state": "taken",
        "assignee": "Bob",
        "written_by": "bob",
        "updated_at": NOW + timedelta(seconds=1),
    }
    async with pg.transaction() as conn:
        assert not await pg_reports.update_at_version(conn, {**taken, "version": 3}, 2)
        assert await pg_reports.update_at_version(conn, taken, 1)
    assert await pg_reports.latest_many(org, "ns", ["r1", "nope", "a\x00"]) == [taken]
    assert await _keys(admin, org, "r1") == [f"{org}/bob", f"{org}/someone", f"{org}/ünn"]

    copied = _row(
        org,
        "ns",
        "r2",
        kind="remove",
        remove_what="my_words",
        state="taken",
        reporter="Cy",
        related=["r1"],
        reason="x\x00",
        resolution_kind="speaker_erasure",
        resolution_action=rules.resolution_action_text("speaker_erasure", "e1", ""),
    )
    async with pg.transaction() as conn:
        assert await pg_reports.copy(conn, [copied, {**taken, "version": 9}]) == 1
    assert await pg_reports.latest(org, "ns", "r2") == copied
    assert await pg_reports.latest(org, "ns", "r1") == taken  # a head keeps itself
    assert await _keys(admin, org, "r2") == [f"{org}/cy", f"{org}/someone"]
    assert await pg_reports.copied(org, "ns", "r2")
    assert not await pg_reports.copied(org, "ns", "r1")
    assert await pg_reports.latest(org, "ns\x00", "r1") is None


def _text(n: int, rng: random.Random) -> str:
    """`n` characters of text that does not compress."""
    return "".join(rng.choices(string.ascii_letters + string.digits, k=n))


async def _seed_large(org: str, ns: str, n: int, rng: random.Random) -> None:
    """`n` reports whose words and search hold about 40 KB of incompressible text."""
    rows = [
        _row(
            org,
            ns,
            f"r{i:05}",
            problem=_text(2_000, rng),
            suggested_correction=_text(4_000, rng),
            search=_text(16_000, rng),
            reason=_text(9_000, rng),
            resolution_revision=_text(9_000, rng),
        )
        for i in range(n)
    ]
    for start in range(0, n, 200):
        async with pg.transaction() as conn:
            await pg_reports.copy(conn, rows[start : start + 200])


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
    """2,000 reports of about 40 KB delete in five pages, each its read's leading rows up
    to ERASE_PAGE_BYTES of stored size; another namespace's reports stay."""
    org = unique_org("pg-reports")
    rng = random.Random(7)
    await _seed_large(org, "a", 2_000, rng)
    await _insert([_row(org, "b", "kept")])
    pages = _record_pages(monkeypatch)
    assert await steps_pg.delete_pg_reports_by_namespace(org, "a") == 2_000
    assert len(pages) == 5 and sum(n for n, _ in pages) == 2_000
    assert all(size <= steps_pg.ERASE_PAGE_BYTES for _, size in pages)
    assert pages[0][1] > steps_pg.ERASE_PAGE_BYTES - 50_000  # cut by bytes, not rows
    left = await admin.fetch(
        "SELECT namespace, report_id FROM loom.knowledge_reports WHERE org = $1", org
    )
    assert [tuple(r) for r in left] == [("b", "kept")]


async def test_a_row_larger_than_the_bound_is_a_page_alone(
    admin: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    org = unique_org("pg-reports")
    rng = random.Random(8)
    monkeypatch.setattr(steps_pg, "ERASE_PAGE_BYTES", 60_000)
    await _seed_large(org, "a", 3, rng)
    pages = _record_pages(monkeypatch)
    assert await steps_pg.delete_pg_reports_by_namespace(org, "a") == 3
    assert [n for n, _ in pages] == [1, 1, 1]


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
    """A page waits for the org's report lock at most `pg_commit_lock_timeout_ms`, then
    fails the step; a writer queued behind the eraser's request takes the lock once the
    eraser gave up; the saga's next run deletes what is left, that writer's row too."""
    org = unique_org("pg-reports")
    monkeypatch.setattr(settings, "pg_commit_lock_timeout_ms", 500)
    await _insert([_row(org, "a", "r1")])
    holder = await asyncpg.connect(settings.pg_dsn)
    queued = await asyncpg.connect(settings.pg_dsn)
    try:
        holder_tx = holder.transaction()
        await holder_tx.start()
        await holder.execute(f"SELECT pg_advisory_xact_lock_shared({pg.REPORTS_LOCK_KEY})", org)
        eraser = asyncio.create_task(steps_pg.delete_pg_reports_by_namespace(org, "a"))
        await _waiting_on_advisory_lock(admin)

        async def _write() -> None:
            async with queued.transaction():
                await queued.execute(
                    f"SELECT pg_advisory_xact_lock_shared({pg.REPORTS_LOCK_KEY})", org
                )
                await pg_reports.insert_new(queued, _row(org, "a", "r2"))

        writer = asyncio.create_task(_write())
        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await eraser
        await asyncio.wait_for(writer, 5)
        await holder_tx.commit()
    finally:
        await holder.close()
        await queued.close()
    assert await steps_pg.delete_pg_reports_by_namespace(org, "a") == 2
    assert not await admin.fetchval(
        "SELECT count(*) FROM loom.knowledge_reports WHERE org = $1", org
    )


def _people_seed(org: str) -> list[dict[str, Any]]:
    """Reports that name the user (`u-1`, also spelled `Ünn`) in each way the rule reads,
    a removal request the user declined among them, and one that does not."""
    return [
        _row(org, "a", "filed", reporter="Ünn", problem="my words"),
        _row(org, "a", "by_id", user_id="U-1", reporter="kim"),
        _row(org, "a", "taken", state="taken", assignee="ünn", reason="zed's", reason_by="zed"),
        _row(
            org,
            "a",
            "reasoned",
            kind="incorrect",
            state="dismissed",
            target_kind="memory",
            target_key="k",
            reason="not wrong",
            reason_by="ÜNN",
        ),
        _row(
            org,
            "b",
            "worded",
            state="resolved",
            reason="answered",
            reason_by="u-1",
            resolution_revision="it is in the guide",
        ),
        _row(
            org,
            "b",
            "referenced",
            state="resolved",
            reason="found",
            reason_by="u-1",
            resolution_kind="memory",
            resolution_key="guide",
            resolution_revision="3",
        ),
        _row(org, "b", "wrote", state="taken", assignee="zed", written_by="U-1", actor="human:u-1"),
        _row(
            org,
            "b",
            "declined",
            kind="remove",
            remove_what="item",
            state="dismissed",
            reason="not a meeting of yours",
            reason_by="Ünn",
            resolution_kind="declined",
            resolution_action=rules.resolution_action_text("declined", "", "not yours"),
        ),
        _row(org, "b", "other", state="taken", assignee="zed", written_by="zed"),
    ]


async def test_a_user_erasure_leaves_what_the_clickhouse_step_leaves(admin: Any) -> None:
    """On one seed in both stores: the reports the user filed go, the user's name and words
    leave the others, a declined action keeps its kind without the reason, a reference
    stays, the reporter's words stay; another org's report of the same name stays."""
    os.environ.get("LOOM_CH_HOST") or pytest.skip("LOOM_CH_HOST not set")
    org, other_org = unique_org("pg-reports"), unique_org("pg-reports")
    seed = [*_people_seed(org), _row(other_org, "a", "elsewhere", reporter="Ünn")]
    spellings = ["u-1", "ünn"]
    await _insert(seed)
    async with stores() as ch:
        for row in seed:
            await reports.insert_version(row, ch=ch)
        await steps_ledgers.delete_knowledge_reports_by_user(org, spellings, ch=ch)
        found = await ch.query_all(
            f"SELECT {', '.join(reports.COLUMNS)} FROM loom.knowledge_reports FINAL"
            " WHERE org IN {orgs:Array(String)}",
            params={"orgs": [org, other_org]},
        )
    assert await steps_pg.delete_pg_reports_by_user(org, spellings) == 8
    expected = {(r["org"], r["report_id"]): dict(r) for r in found}
    rows = await admin.fetch(
        f"SELECT {', '.join(pg_reports.COLUMNS)} FROM loom.knowledge_reports"
        " WHERE org = ANY($1::text[])",
        [org, other_org],
    )
    actual = {(r["org"], r["report_id"]): pg_reports._out(r) for r in rows}
    assert actual == expected
    assert set(actual) == {
        (org, r)
        for r in ("taken", "reasoned", "worded", "referenced", "wrote", "declined", "other")
    } | {(other_org, "elsewhere")}
    assert actual[(org, "worded")]["resolution_revision"] == ""
    assert actual[(org, "referenced")]["resolution_revision"] == "3"
    declined = rules.parse_resolution_action(actual[(org, "declined")]["resolution_action"])
    assert declined is not None and (declined["kind"], declined["reason"]) == ("declined", "")
    # What is left names the user nowhere.
    for org_, report_id in actual:
        if org_ == org:
            assert f"{org}/ünn" not in await _keys(admin, org, report_id)


# 100,000 reports of an org ($1), each filed by its own reporter or, every $3th, by
# 'u-1', under the user id $2; the keys as the codec computes them for ASCII names.
_SEED_MANY = """
INSERT INTO loom.knowledge_reports (org, namespace, report_id, version, kind, state, problem,
    reporter, user_id, created_at, updated_at, person_keys)
SELECT $1, 'a', 'r' || lpad(i::text, 6, '0'), 1, 'missing', 'open', '"words"', reporter, $2,
    $4, $4, ARRAY(SELECT DISTINCT $1 || '/' || lower(x) FROM unnest(ARRAY[reporter, $2]) AS x
    WHERE x <> '-')
FROM generate_series(1, 100000) AS i,
    LATERAL (SELECT CASE WHEN i % $3 = 0 THEN 'u-1' ELSE 'p' || i END AS reporter) AS r
"""


async def test_a_users_page_reads_only_the_reports_that_name_the_user(admin: Any) -> None:
    """Planned with the user's keys, as the step plans each page, it reads the GIN index:
    over 100,000 reports of which 100 name the user, and 100,000 of another org filed under
    the same user id, the page reads 100 rows."""
    org, other_org = unique_org("pg-reports"), unique_org("pg-reports")
    at = NOW.replace(tzinfo=UTC)
    await admin.execute(_SEED_MANY, org, "-", 1_000, at)
    await admin.execute(_SEED_MANY, other_org, "u-1", 10**9, at)
    await admin.execute("ANALYZE loom.knowledge_reports")
    keys = rules.person_keys(org, ["u-1"])
    statement = (steps_pg._REPORTS_USER_PAGE, (org, keys, settings.pg_erasure_page_rows))
    async with pg.dedicated() as conn:  # a session of its own: the plan sets session state
        nodes = await plan_nodes(conn, statement, "force_custom_plan")
    scans = [n for n in nodes if n["Node Type"] == "Bitmap Index Scan"]
    assert [n["Index Name"] for n in scans] == ["knowledge_reports_person_keys"]
    heap = next(n for n in nodes if n["Node Type"] == "Bitmap Heap Scan")
    assert heap["Actual Rows"] == 100


async def test_the_census_and_the_failover_guard_count_what_the_step_changes(
    admin: Any,
) -> None:
    """A user's residue is the rows the step changes, counted by name; after it, none. The
    failover guard counts the reports that name the user written after an erasure, under
    any spelling, where a count of the user id alone counts none of them. A report held
    only in Postgres holds its namespace in use, and so does one the step cleared."""
    org = unique_org("pg-reports")
    seed = _people_seed(org)
    await _insert(seed)
    spellings = ["u-1", "ünn"]
    residue = await steps_pg.pg_residue(org, "user_id", "u-1", spellings=spellings)
    assert residue["pg:loom.knowledge_reports"] == 8
    namespace = await steps_pg.pg_residue(org, "namespace", ["b"])
    assert namespace["pg:loom.knowledge_reports"] == 5
    assert await steps_pg.pg_holds_namespace(org, "b")

    done = datetime.now(UTC)
    later = done.replace(tzinfo=None) + timedelta(seconds=5)
    async with pg.transaction() as conn:
        for row in seed:
            moved = {**row, "version": 2, "updated_at": later}
            assert await pg_reports.update_at_version(conn, moved, 1)
    step = {"pg_reports.delete"}
    count = steps_pg.pg_written_after
    assert await count(org, "user_id", "u-1", done, step, spellings=spellings) == 8
    assert await count(org, "user_id", "u-1", done, step) == 0
    assert await steps_pg.delete_pg_reports_by_user(org, spellings) == 8
    residue = await steps_pg.pg_residue(org, "user_id", "u-1", spellings=spellings)
    assert residue["pg:loom.knowledge_reports"] == 0
    # 'a' keeps only the reports the step cleared: 'b' also holds one naming nobody.
    assert await steps_pg.pg_holds_namespace(org, "a")
