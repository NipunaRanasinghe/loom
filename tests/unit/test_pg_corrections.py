"""The corrections' Postgres table (schemas/pg_migrations/088_corrections.sql) and its row
codec (server/knowledge/store/pg_corrections.py): the table holds the ClickHouse columns
with `person_keys` and `copied_at`, its constraints and its waiting index are the domain's
lists, no trigger is created, and a row written and read back is the row ClickHouse
answers, words with a NUL and a plan that quotes one included. What the statements do to
rows is in tests/integration/test_pg_corrections_erasure.py."""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, get_args

import pytest

from server.core.errors import ValidationError
from server.erasure.store import predicates
from server.knowledge.api import models_corrections as wire
from server.knowledge.domain import correction_plan as plan_rules
from server.knowledge.domain import corrections as rules
from server.knowledge.store import corrections, pg_corrections

MIGRATION = Path(__file__).resolve().parents[2] / "schemas/pg_migrations/088_corrections.sql"
SQL = MIGRATION.read_text()
NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901)


def _row(**cols: Any) -> dict[str, Any]:
    """A correction row as the ClickHouse store answers it."""
    row: dict[str, Any] = {
        "org": "o",
        "namespace": "ns",
        "agent": "-",
        "user_id": "U1",
        "session_id": "-",
        "correction_id": "cor-0123456789abcdef0123-01",
        "version": 3,
        "attempt": 1,
        "opened_by": "human:ann",
        "people": ["ann", "Bob"],
        "report_ids": ["r1"],
        "run_id": "",
        "inputs": '[{"kind": "report", "ref": "report:r1"}]',
        "limits": '{"max_refs": 40, "max_stages": 20, "max_usd": 1.0}',
        "max_idle_s": 900,
        "state": "closed",
        "result": "awaiting_review",
        "reason": "the guide says otherwise",
        "stages": "[]",
        "cost_usd": 0.25,
        "plan": "",
        "plan_sha256": "",
        "plan_state": "awaiting_review",
        "plan_items": 1,
        "applied_items": 0,
        "outcomes": "[]",
        "decided_by": "",
        "decision_reason": "",
        "actor": "human:ann",
        "source_class": "user",
        "opened_at": NOW,
        "updated_at": NOW,
    }
    return {**row, **cols}


def _table_body() -> str:
    return SQL.split("CREATE TABLE IF NOT EXISTS loom.corrections (", 1)[1].split("\n)", 1)[0]


def _check(column: str) -> set[str]:
    """The values a column's CHECK admits."""
    match = re.search(
        rf"\b{column} text[^,]*?CHECK \({column} IN \(([^)]*)\)\)", _table_body(), re.S
    )
    assert match, column
    return set(re.findall(r"'([^']*)'", match.group(1)))


def test_the_table_holds_the_clickhouse_columns_and_the_keys() -> None:
    assert pg_corrections.COLUMNS == corrections.COLUMNS
    declared = re.findall(r"^    (\w+) ", _table_body(), re.M)
    assert declared[:-1] == [*corrections.COLUMNS, "person_keys", "copied_at"]
    assert declared[-1] == "PRIMARY"
    assert "PRIMARY KEY (org, namespace, correction_id)" in SQL


def test_the_migration_creates_no_trigger() -> None:
    # A cell in enforced gets its org triggers from `cell_triggers.ensure`, as every table.
    assert "TRIGGER" not in SQL.upper()


def test_each_check_lists_the_domains_values() -> None:
    assert _check("state") == set(get_args(wire.CorrectionStateWire))
    results = {*rules.RESULTS, plan_rules.RESULT}
    assert _check("result") == {"", *results} == {"", *get_args(wire.CorrectionResultWire)}
    plan_states = {
        plan_rules.RESULT,
        plan_rules.REJECTED,
        plan_rules.APPLIED,
        plan_rules.PARTLY_APPLIED,
        plan_rules.STALE,
    }
    assert _check("plan_state") == {"", *plan_states}
    assert plan_states == set(get_args(wire.CorrectionPlanStateWire))


def test_each_number_is_bounded_as_its_clickhouse_type() -> None:
    body = _table_body()
    for column in ("attempt", "max_idle_s"):  # UInt32
        assert f"{column} bigint NOT NULL CHECK ({column} BETWEEN 0 AND 4294967295)" in body
    for column in ("plan_items", "applied_items"):  # UInt8
        assert f"CHECK ({column} BETWEEN 0 AND 255)" in body
        assert f"{column} smallint " in body
    assert "version bigint NOT NULL CHECK (version >= 0)" in body


def test_the_waiting_index_writes_the_waiting_states_as_literals() -> None:
    """A generic plan uses a partial index only when its statement writes the index's
    predicate, so the waiting index spells the open state and the domain's waiting plan
    states."""
    index = SQL.split("corrections_waiting", 1)[1].split(";", 1)[0]
    states = ", ".join(f"'{s}'" for s in sorted(rules.RESUMED_PLAN_STATES))
    assert "(org, namespace, updated_at, correction_id)" in index
    assert index.strip().endswith(f"WHERE state = 'open' OR plan_state IN ({states})")


def test_a_reports_corrections_and_a_users_have_their_gin_indexes() -> None:
    assert re.search(r"ON loom\.corrections USING gin \(report_ids\);", SQL)
    assert re.search(r"ON loom\.corrections USING gin \(person_keys\);", SQL)


def test_the_keys_hold_every_name_the_user_rule_reads() -> None:
    # `p` is each element of `people`.
    assert set(re.findall(r"lowerUTF8\((\w+)\)", predicates.CORRECTION_PERSON)) == {
        "p",
        "user_id",
        "decided_by",
    }
    assert "people)" in predicates.CORRECTION_PEOPLE


def test_a_rows_keys_are_its_names_folded_under_its_org() -> None:
    row = _row(people=["Ünn", "ann", "-"], user_id="ANN", decided_by="Cy")
    assert rules.row_person_keys(row) == ["o/ann", "o/cy", "o/ünn"]
    assert rules.row_person_keys(_row(people=[], user_id="-", decided_by="")) == []


def test_a_row_round_trips_as_clickhouse_answers_it() -> None:
    """The words are JSON text; the plan, whose value quoted a NUL, and the other JSON
    columns are stored as the writer gave them, so `plan_sha256` still hashes the plan."""
    plan = json.dumps([{"item": "a", "value": "nul \x00 here"}], ensure_ascii=False)
    row = _row(
        reason="nul \x00 and é",
        decision_reason="not this way",
        decided_by="Cy",
        plan=plan,
        plan_sha256=plan_rules.plan_sha256(plan),
        stages='[{"stage": "read"}]',
        outcomes='[{"item": "a", "state": "applied"}]',
    )
    stored = dict(zip(pg_corrections._STORED, pg_corrections._values(row), strict=True))
    assert stored["reason"] == json.dumps("nul \x00 and é") and "\x00" not in stored["reason"]
    assert stored["decision_reason"] == '"not this way"'
    for column in ("plan", "inputs", "limits", "stages", "outcomes"):
        assert stored[column] == row[column]
    assert (
        "\x00" not in stored["plan"]
        and plan_rules.plan_sha256(stored["plan"]) == (row["plan_sha256"])
    )
    assert stored["person_keys"] == ["o/ann", "o/bob", "o/cy", "o/u1"]
    # Cut to the millisecond, as DateTime64(3) holds it.
    assert stored["opened_at"].microsecond == 678_000 and stored["opened_at"].tzinfo
    back = pg_corrections._out(stored)
    cut = NOW.replace(microsecond=678_000)
    assert back == {**row, "opened_at": cut, "updated_at": cut}


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("namespace", "a\x00b"),
        ("opened_by", "\ud800"),
        ("people", ["ann", "x\x00"]),
        ("report_ids", ["\x00"]),
        ("plan", "\x00"),
        ("stages", "\ud800"),
    ],
)
def test_text_postgres_cannot_store_is_refused_naming_its_column(column: str, value: Any) -> None:
    row = _row(**{column: value})
    with pytest.raises(ValidationError, match=f"^{column} holds"):
        pg_corrections.refuse_unstorable(row)
    assert not pg_corrections.copyable(row)


def test_words_postgres_cannot_store_as_text_are_written() -> None:
    row = _row(reason="\x00", decision_reason="\ud800")
    pg_corrections.refuse_unstorable(row)
    assert pg_corrections.copyable(row)
    values = pg_corrections._values(row)
    back = pg_corrections._out(dict(zip(pg_corrections._STORED, values, strict=True)))
    assert (back["reason"], back["decision_reason"]) == ("\x00", "\ud800")


def test_a_version_past_bigint_is_refused_and_not_copied() -> None:
    row = _row(version=2**63)
    with pytest.raises(ValidationError, match="^version is larger"):
        pg_corrections.refuse_unstorable(row)
    assert not pg_corrections.copyable(row)
    assert pg_corrections.copyable(_row(version=2**63 - 1, attempt=2**32 - 1))


def test_an_update_binds_every_column_and_matches_the_version_read() -> None:
    sql = pg_corrections._UPDATE_AT_VERSION
    n = len(pg_corrections._STORED)
    for i, column in enumerate(pg_corrections._STORED):
        if column not in pg_corrections.KEY:
            assert f"{column} = ${i + 1}," in sql or f"{column} = ${i + 1} WHERE" in sql
    assert sql.endswith(
        "WHERE org = $1 AND namespace = $2 AND correction_id = $6"
        f" AND version = ${n + 1} RETURNING 1"
    )


def test_the_copy_casts_each_column_to_its_type() -> None:
    sql = pg_corrections._COPY
    for column, kind in (
        ("version", "bigint"),
        ("plan_items", "smallint"),
        ("cost_usd", "double precision"),
        ("opened_at", "timestamptz"),
        ("plan", "text"),
    ):
        i = pg_corrections._STORED.index(column) + 1
        assert f"${i}::{kind}[]" in sql
    for column in ("people", "report_ids", "person_keys"):
        assert f"ARRAY(SELECT jsonb_array_elements_text(r.{column}::jsonb))::text[]" in sql
