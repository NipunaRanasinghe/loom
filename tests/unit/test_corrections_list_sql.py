"""The listing of corrections, run as real SQL on clickhouse-local: `interrupted` in the
statement is the rule the domain function states, every filter narrows inside the
statement, the latest version is the one listed, and the keyset walks the order. The
Postgres list spells `interrupted` term for term as the ClickHouse one."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pytest

from server.core.datetimes import naive_utc_now
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections as corrections_store
from server.knowledge.store import pg_corrections
from tests.unit.clickhouse_local import CLICKHOUSE, LocalCH, ddl

pytestmark = pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")

# (id, version, opener, state, plan_state, report_ids, max_idle_s, seconds since the write)
ROWS: list[tuple[str, int, str, str, str, str, int, int]] = [
    ("c01", 1, "human:ann", "open", "", "['r1']", 60, 90),
    ("c02", 1, "human:ann", "open", "", "[]", 60, 30),
    ("c03", 1, "human:ben", "open", "", "['r1', 'r2']", 3600, 3700),
    ("c04", 1, "human:ben", "open", "", "[]", 3600, 90),
    ("c05", 1, "human:ann", "closed", "awaiting_review", "[]", 60, 500),
    ("c06", 1, "human:ann", "cancelled", "", "[]", 60, 500),
    # The newer version is the one listed: closed with an applied plan, no longer idle.
    ("c07", 1, "human:ben", "open", "", "['r2']", 60, 900),
    ("c07", 2, "human:ben", "closed", "applied", "['r2']", 60, 10),
]


def _ch() -> LocalCH:
    values = ", ".join(
        f"('o', 'ns', '{cid}', {version}, 1, '{opener}', '[]', '{{}}', {idle_s}, '{state}',"
        f" '{plan}', {reports}, now64(3), now64(3) - toIntervalSecond({age}))"
        for cid, version, opener, state, plan, reports, idle_s, age in ROWS
    )
    return LocalCH(
        ddl("corrections"),
        "INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt,"
        " opened_by, inputs, limits, max_idle_s, state, plan_state, report_ids, opened_at,"
        f" updated_at) SETTINGS optimize_on_insert = 0 VALUES {values},"
        # Another namespace's and another org's row never reach a page.
        " ('o', 'other', 'c90', 1, 1, 'human:ann', '[]', '{}', 60, 'open', '', [], now64(3),"
        " now64(3)), ('p', 'ns', 'c91', 1, 1, 'human:ann', '[]', '{}', 60, 'open', '', [],"
        " now64(3), now64(3))",
    )


async def _ids(**filters: Any) -> list[str]:
    page = await corrections_store.list_corrections("o", "ns", limit=100, ch=_ch(), **filters)
    assert page.resume is None
    return sorted(str(r["correction_id"]) for r in page.rows)


@pytest.mark.asyncio
async def test_interrupted_in_the_statement_is_the_domain_rule() -> None:
    rows = (await corrections_store.list_corrections("o", "ns", limit=100, ch=_ch())).rows
    now = naive_utc_now()
    assert len(rows) == 7
    for row in rows:
        at = datetime.fromisoformat(str(row["updated_at"]))
        expected = rules.interrupted(row["state"], at, int(row["max_idle_s"]), now)
        assert bool(row["interrupted"]) == expected, row
    assert sorted(r["correction_id"] for r in rows if r["interrupted"]) == ["c01", "c03"]
    # No JSON column is read, and the latest version of a correction is the one listed.
    assert set(rows[0]) == {*corrections_store.LIST_COLUMNS, "interrupted"}
    assert {"inputs", "limits", "stages", "plan", "outcomes"}.isdisjoint(rows[0])
    newest = next(r for r in rows if r["correction_id"] == "c07")
    assert (int(newest["version"]), newest["state"], newest["plan_state"]) == (
        2,
        "closed",
        "applied",
    )


@pytest.mark.asyncio
async def test_each_filter_narrows_in_the_statement() -> None:
    assert await _ids(interrupted=True) == ["c01", "c03"]
    assert await _ids(interrupted=False) == ["c02", "c04", "c05", "c06", "c07"]
    assert await _ids(opener="human:ann") == ["c01", "c02", "c05", "c06"]
    assert await _ids(states=["closed", "cancelled"]) == ["c05", "c06", "c07"]
    assert await _ids(plan_states=["awaiting_review", "applied"]) == ["c05", "c07"]
    assert await _ids(report_id="r1") == ["c01", "c03"]
    assert await _ids(report_id="r2") == ["c03", "c07"]
    assert await _ids(opener="human:ben", states=["open"], interrupted=True, report_id="r1") == [
        "c03"
    ]
    assert await _ids(opener="human:cat") == []


@pytest.mark.asyncio
async def test_the_keyset_walks_newest_change_first_and_serves_each_row_once() -> None:
    # Two rows share each millisecond: the id breaks the tie.
    values = ", ".join(
        f"('o', 'ns', 'k{n}', 1, 1, 'human:ann', '[]', '{{}}', 60, 'open', now64(3),"
        f" toDateTime64('2030-01-01 00:00:0{(n + 1) // 2}.250', 3, 'UTC'))"
        for n in range(1, 7)
    )
    ch = LocalCH(
        ddl("corrections"),
        "INSERT INTO loom.corrections (org, namespace, correction_id, version, attempt,"
        f" opened_by, inputs, limits, max_idle_s, state, opened_at, updated_at) VALUES {values}",
    )
    seen: list[list[str]] = []
    after = None
    for _ in range(5):
        rows = (
            await corrections_store.list_corrections("o", "ns", limit=2, after=after, ch=ch)
        ).rows
        if not rows:
            break
        seen.append([str(r["correction_id"]) for r in rows])
        after = (datetime.fromisoformat(str(rows[-1]["updated_at"])), seen[-1][-1])
    assert seen == [["k6", "k5"], ["k4", "k3"], ["k2", "k1"]]
    # A position inside a tie serves the rest of the tie, then the older rows.
    inside = (datetime.fromisoformat("2030-01-01 00:00:02.250"), "k4")
    rest = await corrections_store.list_corrections("o", "ns", limit=10, after=inside, ch=ch)
    assert [r["correction_id"] for r in rest.rows] == ["k3", "k2", "k1"]


def test_the_postgres_list_spells_interrupted_as_the_clickhouse_one() -> None:
    """The two stores' spellings of `domain.corrections.interrupted`, term for term: open,
    and the last write older than the row's own bound on the store's clock."""
    ch_terms = corrections_store.INTERRUPTED.replace("now64(3)", "NOW").replace(
        "toIntervalSecond(max_idle_s)", "IDLE"
    )
    pg_terms = pg_corrections.INTERRUPTED.replace("now()", "NOW").replace(
        "make_interval(secs => max_idle_s)", "IDLE"
    )
    assert ch_terms == pg_terms == "(state = 'open' AND updated_at < NOW - IDLE)"
