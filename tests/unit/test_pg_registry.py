"""The namespace registry's Postgres head (`server.core.pg_registry`): its schema against
the ClickHouse table it mirrors, the values a writer may store, the copy's sanitizing, the
statements it writes, and the per-org snapshots its notices patch by name
(`server.core.registry_snapshots`)."""

from __future__ import annotations

import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.auth.directory import ClassificationUnavailable
from server.core import grant_cache, pg, pg_registry, registry_snapshots
from server.core.errors import ValidationError
from server.identity.app import namespace_classification

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "schemas" / "pg_migrations" / "060_namespaces.sql"


def _clickhouse_columns() -> list[tuple[str, str]]:
    text = (ROOT / "schemas" / "schema.sql").read_text()
    body = text.split("CREATE TABLE IF NOT EXISTS loom.namespaces\n(\n", 1)[1].split("\n)", 1)[0]
    out = []
    for line in body.splitlines():
        m = re.match(r"\s*`(\w+)` (.+?)(?: DEFAULT .*)?,?$", line)
        assert m, line
        out.append((m.group(1), m.group(2).rstrip(",")))
    return out


def _postgres_columns() -> dict[str, str]:
    body = MIGRATION.read_text().split("CREATE TABLE IF NOT EXISTS loom.namespaces (", 1)[1]
    body = body.split("\n);", 1)[0]
    out: dict[str, str] = {}
    column = ""
    for line in body.splitlines():
        m = re.match(r" {4}(\w+) (.+?),?$", line)
        if m and m.group(1) not in ("PRIMARY", "CONSTRAINT"):
            column = m.group(1)
            out[column] = m.group(2)
        elif line.startswith(" " * 8) and column:  # a column's CHECK on a line of its own
            out[column] += " " + line.strip().rstrip(",")
    return out


def _plain(ch_type: str) -> str:
    return re.sub(r"LowCardinality\((.+)\)", r"\1", ch_type)


def test_the_head_has_the_mirror_columns_in_its_order() -> None:
    mirror = _clickhouse_columns()
    assert [c for c, _ in mirror] == list(_postgres_columns())
    assert [(c, _plain(t)) for c, t in mirror] == [(c, _plain(t)) for c, t in pg_registry.COLUMNS]


def test_each_unsigned_column_holds_its_mirror_range() -> None:
    head = _postgres_columns()
    for column, ch_type in pg_registry.COLUMNS:
        if "UInt" not in ch_type:
            continue
        low, high = pg_registry.RANGES[column]
        assert low == 0, column
        if column == "conversation_logging_set_at":
            assert f"CHECK ({column} >= 0)" in head[column]
        else:
            assert f"CHECK ({column} BETWEEN 0 AND {high})" in head[column], column


def test_the_head_is_keyed_and_indexed_as_its_readers_read_it() -> None:
    sql = MIGRATION.read_text()
    assert "PRIMARY KEY (org, namespace)" in sql
    assert "namespaces_by_name ON loom.namespaces (namespace)" in sql
    assert "WHERE classification = 'restricted' OR join_policy = 'closed'" in sql
    assert "WHERE retention_days > 0 OR warm_days > 0" in sql


def _row(**over: Any) -> dict[str, Any]:
    return {"org": "acme", "namespace": "ns", **over}


def test_a_writer_row_takes_the_mirror_ranges() -> None:
    assert (
        pg_registry.head_values(_row(evidence_threshold=3_000_000_000))["evidence_threshold"]
        == 3_000_000_000
    )
    for column, value in (
        ("evidence_threshold", 2**32),
        ("retention_days", -1),
        ("retention_days", 70_000),
        ("warm_days", 65_536),
    ):
        with pytest.raises(ValidationError):
            pg_registry.head_values(_row(**{column: value}))


def test_a_writer_row_refuses_what_postgres_or_the_mirror_cannot_hold() -> None:
    for row in (
        _row(description="a\x00b"),
        _row(title="\ud800"),
        _row(conflict_threshold=float("nan")),
        _row(no_such_column=1),
        {"org": "acme"},
    ):
        with pytest.raises(ValidationError):
            pg_registry.head_values(row)


def test_a_writer_row_keeps_each_time_at_its_column_precision() -> None:
    at = datetime(2030, 1, 2, 3, 4, 5, 678_901)
    values = pg_registry.head_values(_row(created_at=at, retention_changed_at=at))
    assert values["created_at"] == datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert values["retention_changed_at"] == datetime(2030, 1, 2, 3, 4, 5, 678_000, tzinfo=UTC)
    assert pg_registry.as_row(values)["created_at"] == datetime(2030, 1, 2, 3, 4, 5)


def test_the_copy_stores_what_postgres_can_and_says_so() -> None:
    row, changed = pg_registry.sanitized(
        _row(
            owner_email="a\x00@x",
            description="d\x00e\ud800",
            released_aliases=["ok", "b\x00"],
            tags=["t\ud800"],
        )
    )
    assert changed
    assert row["owner_email"] == ""
    assert row["description"] == "de�"
    assert row["released_aliases"] == ["ok"]
    assert row["tags"] == ["t�"]
    assert pg_registry.sanitized(_row(description="plain")) == (_row(description="plain"), False)


def test_a_write_replaces_the_row_whole_and_postgres_sets_its_version() -> None:
    sql = pg_registry._upsert_sql(["org", "namespace", "title"], versioned=False)
    assert "ON CONFLICT (org, namespace) DO UPDATE SET" in sql
    assert "description = EXCLUDED.description" in sql  # a column left out takes its default
    assert "updated_at = GREATEST(n.updated_at + interval '1 second'" in sql
    versioned = pg_registry._upsert_sql(["org", "namespace", "updated_at"], versioned=True)
    assert versioned.rstrip().endswith(
        "WHERE n.updated_at < EXCLUDED.updated_at RETURNING namespace"
    )


async def test_clickhouse_only_reads_the_table_as_ever(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)
    params: dict[str, Any] = {}
    with pg_registry.patching(("org", "namespace"), "active") as registry:
        assert await registry.source(params) == "loom.namespaces FINAL"
        assert await registry.source(params, "loom.namespaces") == "loom.namespaces"
    with pg_registry.skipping("n.org") as skipping:
        assert await skipping.term(params) == ""
    assert params == {}


# -- per-org snapshots patched by name ---------------------------------------------------


class _Reads:
    def __init__(self) -> None:
        self.rows = {"a": 1, "b": 2}
        self.whole = 0
        self.some: list[list[str]] = []
        self.fail = False

    async def read_whole(self, org: str) -> dict[str, int]:
        self.whole += 1
        if self.fail:
            raise ConnectionError("down")
        return dict(self.rows)

    async def read_some(self, org: str, names: list[str]) -> dict[str, int]:
        self.some.append(names)
        if self.fail:
            raise ConnectionError("down")
        return {n: self.rows[n] for n in names if n in self.rows}


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch) -> _Reads:
    monkeypatch.setattr(grant_cache, "_namespace_hooks", [])
    monkeypatch.setattr(grant_cache, "_marks", {})
    return _Reads()


async def test_a_named_change_reads_that_row_alone(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    assert (await snapshots.snapshot("acme")).rows == {"a": 1, "b": 2}
    reads.rows = {"a": 1, "c": 3}
    grant_cache._namespace_changed("acme", "b")
    grant_cache._namespace_changed("acme", "c")
    assert (await snapshots.snapshot("acme")).rows == {"a": 1, "c": 3}
    assert reads.whole == 1 and reads.some == [["b", "c"]]


async def test_a_move_that_names_nothing_drops_the_snapshot(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    await snapshots.snapshot("acme")
    grant_cache._namespace_changed("acme", None)
    assert snapshots.kept("acme") is None
    await snapshots.snapshot("acme")
    assert reads.whole == 2


async def test_a_name_heard_during_a_whole_read_stays_pending(reads: _Reads) -> None:
    snapshots: registry_snapshots.OrgSnapshots[int] = registry_snapshots.OrgSnapshots(
        reads.read_whole, reads.read_some, lambda: 600
    )

    async def whole_hearing_b(org: str) -> dict[str, int]:
        snapshots.heard(org, "b")
        return {"a": 1, "b": 2}

    snapshots._whole = whole_hearing_b
    first = await snapshots.snapshot("acme")
    assert reads.some == [["b"]] and first.pending == set()


async def test_a_failed_patch_leaves_the_name_pending(reads: _Reads) -> None:
    snapshots = registry_snapshots.OrgSnapshots(reads.read_whole, reads.read_some, lambda: 600)
    await snapshots.snapshot("acme")
    snapshots.heard("acme", "b")
    reads.fail = True
    with pytest.raises(ConnectionError):
        await snapshots.snapshot("acme")
    kept = snapshots.kept("acme")
    assert kept is not None and kept.pending == {"b"}
    assert kept.may_stand_in("acme", "a", 600)
    assert not kept.may_stand_in("acme", "b", 600)
    assert not kept.may_stand_in("acme", None, 600)


def test_a_snapshot_lives_long_only_under_a_verified_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(registry_snapshots.pg_listen, "listening", lambda: False)
    assert registry_snapshots.listened_lifetime() == registry_snapshots.SHORT_S
    monkeypatch.setattr(registry_snapshots.pg_listen, "listening", lambda: True)
    stale = registry_snapshots.settings.jwt_revocation_max_stale_seconds
    for _ in range(50):
        assert 0.9 * stale <= registry_snapshots.listened_lifetime() <= stale


# -- restricted_set under Postgres -------------------------------------------------------


@pytest.fixture
def head(monkeypatch: pytest.MonkeyPatch, reads: _Reads) -> Iterator[dict[str, Any]]:
    """The head's restricted rows, read through a stub of `pg_registry.select`."""
    state: dict[str, Any] = {"rows": {"secret": ("restricted", "open")}, "fail": False}

    async def select(columns: Any, where: str, org: str, *names: Any) -> list[dict[str, Any]]:
        if state["fail"]:
            raise ConnectionError("postgres is down")
        rows = state["rows"]
        picked = names[0] if names else list(rows)
        return [
            {"namespace": ns, "classification": rows[ns][0], "join_policy": rows[ns][1]}
            for ns in picked
            if ns in rows
        ]

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(namespace_classification.pg_registry, "select", select)
    namespace_classification.reset()
    grant_cache.on_namespace(namespace_classification._head.heard)
    yield state
    namespace_classification.reset()


async def test_a_restriction_heard_by_name_is_enforced_at_the_next_use(
    head: dict[str, Any],
) -> None:
    assert await namespace_classification.restricted_set("acme") == frozenset({"secret"})
    head["rows"]["plans"] = ("restricted", "open")
    grant_cache._namespace_changed("acme", "plans")
    assert await namespace_classification.is_restricted("acme", "plans")


async def test_a_failed_read_never_answers_for_a_name_it_heard_of(head: dict[str, Any]) -> None:
    await namespace_classification.restricted_set("acme")
    grant_cache._namespace_changed("acme", "plans")
    head["fail"] = True
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "plans")
    # A name no notice named is answered from the snapshot.
    namespace_classification._head.kept("acme").expires = 0.0
    assert await namespace_classification.is_restricted("acme", "secret")


async def test_a_failed_read_stands_in_only_within_the_stale_bound(
    head: dict[str, Any],
) -> None:
    await namespace_classification.restricted_set("acme")
    kept = namespace_classification._head.kept("acme")
    head["fail"] = True
    kept.expires = 0.0
    stale = registry_snapshots.settings.jwt_revocation_max_stale_seconds
    kept.began = time.monotonic() - stale - 1
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "secret")


async def test_a_failed_read_after_a_move_does_not_stand_in(head: dict[str, Any]) -> None:
    await namespace_classification.restricted_set("acme")
    kept = namespace_classification._head.kept("acme")
    head["fail"] = True
    kept.expires = 0.0
    grant_cache._marks[("acme", grant_cache.NAMESPACES)] = 7
    with pytest.raises(ClassificationUnavailable):
        await namespace_classification.is_restricted("acme", "secret")
