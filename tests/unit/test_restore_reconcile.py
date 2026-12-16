"""`loom reconcile` after a restore: what runs again, in which order, and what refuses."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest

from server.cli import restore as cli_restore
from server.core import jobs, leases
from server.erasure.app import replay
from server.erasure.app.saga_steps import (
    CH_AUTHORITY_STEPS,
    NAMESPACE_STEPS,
    PG_AUTHORITY_STEPS,
    PG_ONLY_STEPS,
    USER_STEPS,
)
from server.erasure.store.ledger import trusted_row as _trusted_row
from server.knowledge.app import latch_boot, source_states_boot
from server.knowledge.app import restore_reconcile as knowledge_reconcile
from server.knowledge.domain.restore import RestoreRefused
from server.knowledge.domain.sources import KnowledgeSource
from server.memory.store import pg_memory
from server.settings import settings
from tests.unit import clickhouse_local
from tests.unit.clock_fake import ManualClock

pytestmark = pytest.mark.usefixtures("no_mirrors")

# The function `_restored_reads` stubs, for the case that runs it.
_LATER_WRITES = replay.later_writes


def _names(steps: Any) -> set[str]:
    return {name for name, _ in steps}


async def _zero_knowledge(*a: Any, **k: Any) -> int:
    return 0


@pytest.fixture(autouse=True)
def _restored_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    """No knowledge source held or dataset lost, no restored ClickHouse row and no write
    Postgres holds after an erasure it lost, unless a case says so."""
    from server.erasure.store import ledger

    async def none(*a: Any, **k: Any) -> Any:
        return None

    async def no_sources() -> list[Any]:
        return []

    async def no_lost(after: datetime) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "later_writes", no_lost)
    monkeypatch.setattr(ledger, "trusted_row", none)
    monkeypatch.setattr(ledger, "mirror_mark", none)
    monkeypatch.setattr(ledger, "promote_mirror_mark", none)
    monkeypatch.setattr(knowledge_reconcile, "held_sources", no_sources)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", no_lost)

    # These cases isolate memory and erasure replay participants; their restored
    # store contains no connected accounts or crawl sources, and Postgres holds no
    # worker row.
    from server.knowledge.app import connected_restore, crawl_restore, worker_restore
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def no_private_sources(*a: Any, **k: Any) -> None:
        pass

    async def no_owners(**k: Any) -> list[tuple[str, str]]:
        return []

    monkeypatch.setattr(worker_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(connected_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(crawl_restore, "restore_all", no_private_sources)
    monkeypatch.setattr(worker_accounts, "owner_identities", no_owners)
    # Nor any document source sync row to copy, or source changed past the point.
    monkeypatch.setattr(source_states_boot, "copy_at_boot", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "request_full_listings", _zero_knowledge)


@pytest.fixture(autouse=True)
def _registry_read(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """`reconcile` reads the code registry first; these cases read it."""
    from server.code.app.index import repo_registry

    answer = [True]

    async def read(ch: Any = None) -> bool:
        return answer[0]

    monkeypatch.setattr(repo_registry, "read_registry", read)
    return answer


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_a_clickhouse_restore_runs_every_step_but_each_authoritys_own(
    scope_type: str, steps: Any
) -> None:
    ran = _names(replay._replayed(scope_type, "clickhouse"))
    # Reconcile runs only under Postgres, where no pre-copy exists to reach.
    assert ran == _names(steps) - PG_AUTHORITY_STEPS - CH_AUTHORITY_STEPS
    # No census: Postgres holds the user's later writes, which a census would count.
    assert "verify.residue" not in ran


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_a_postgres_restore_runs_only_the_postgres_steps(scope_type: str, steps: Any) -> None:
    ran = _names(replay._replayed(scope_type, "postgres"))
    # The replay answers' cache has a Postgres copy the restore brought back.
    assert ran == _names(steps) & replay.PG_STEPS
    # Every Postgres-only step but the suites' and the allowlist's, which have no user axis.
    assert PG_ONLY_STEPS - {"pg_suites.delete", "pg_curation.delete"} <= ran
    assert "idempotency.delete" in ran
    # Not the capture of what the removed deliveries landed: ClickHouse holds what the
    # user wrote after the erasure, which would be refused.
    assert "memory.refusals.delivered" not in ran


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_replay_never_asks_a_worker(restored: Any) -> None:
    # A worker's secret mount is not a restored store, and the account rows Postgres
    # holds now may name tokens stored after the erasure.
    assert "worker_credentials.revoke" in _names(NAMESPACE_STEPS)
    assert "worker_credentials.revoke" not in _names(replay._replayed("namespace", restored))
    assert "worker_credentials.revoke" not in PG_ONLY_STEPS


def test_each_restore_replays_its_own_half_of_the_suites_erasure() -> None:
    """The suites' ClickHouse rows and Postgres rows are two steps: a Postgres restore
    undoes only the Postgres deletes, and a ClickHouse restore's replay run over Postgres
    would delete suites written after the erasure."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in NAMESPACE_STEPS]
    assert names.index("knowledge_suites.delete") < names.index("pg_suites.delete")
    assert "pg_suites.delete" in PG_ONLY_STEPS
    pg_tables = ("pg:loom.suite_revisions", "pg:loom.suite_result_sets", "pg:loom.suite_drafts")
    assert {steps_pg.PG_CENSUS[t] for t in pg_tables} == {"pg_suites.delete"}
    on_postgres = _names(replay._replayed("namespace", "postgres"))
    on_clickhouse = _names(replay._replayed("namespace", "clickhouse"))
    assert "pg_suites.delete" in on_postgres and "knowledge_suites.delete" not in on_postgres
    assert "knowledge_suites.delete" in on_clickhouse and "pg_suites.delete" not in on_clickhouse


@pytest.mark.parametrize(
    "scope_type, steps", [("user_id", USER_STEPS), ("namespace", NAMESPACE_STEPS)]
)
def test_each_restore_replays_its_own_half_of_the_working_memory_erasure(
    scope_type: str, steps: Any
) -> None:
    """The blocks' Postgres rows go by a Postgres step before every ClickHouse step: a
    Postgres restore runs it alone, and a ClickHouse restore runs the ClickHouse step
    alone, never deleting a block written after the erasure."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in steps]
    at = names.index("pg_working_memory.delete")
    assert "pg_working_memory.delete" in PG_ONLY_STEPS
    assert at == names.index("pg_cell_jobs.delete") + 1
    assert names.index("working_memory.tombstone") > at
    assert steps_pg.PG_CENSUS["pg:loom.working_memory"] == "pg_working_memory.delete"
    assert "pg:loom.working_memory" in steps_pg.pg_census(scope_type)
    on_postgres = _names(replay._replayed(scope_type, "postgres"))
    on_clickhouse = _names(replay._replayed(scope_type, "clickhouse"))
    assert "pg_working_memory.delete" in on_postgres
    assert "working_memory.tombstone" not in on_postgres
    assert "working_memory.tombstone" in on_clickhouse
    assert "pg_working_memory.delete" not in on_clickhouse


def test_the_working_memory_step_deletes_in_pages_and_marks_its_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each page is its own transaction under the erasure's refusal locks, and only the
    page that found the scope's last blocks marks the step; a user's page holds the user's
    locks, a namespace's page each namespace's own."""
    from server.core import pg
    from server.erasure.store import consent, steps_pg

    events: list[tuple[Any, ...]] = []
    left = {"ns-a": 3, "ns-b": 1, "u1": 3}

    class _Conn:
        @contextlib.asynccontextmanager
        async def transaction(self) -> Any:
            events.append(("begin",))
            yield
            events.append(("commit",))

        async def fetchval(self, sql: str, org: str, arg: str, limit: int) -> int:
            assert "DELETE FROM loom.working_memory" in sql and org == "o"
            deleted = min(left[arg], limit)
            left[arg] -= deleted
            events.append(("delete", arg, deleted))
            return deleted

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def lock_erasure(conn: Any, org: str, user_id: str | None = None) -> None:
        events.append(("lock_erasure", user_id))

    async def lock_namespaces(conn: Any, org: str, names: Any) -> None:
        events.append(("lock_namespaces", list(names)))

    async def mark(conn: Any, org: str) -> None:
        events.append(("mark",))

    policy = type("Policy", (), {"lock_erasure": lock_erasure, "lock_namespaces": lock_namespaces})
    monkeypatch.setattr(consent, "current_policy", lambda: policy)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 2)

    removed = asyncio.run(steps_pg.delete_pg_working_memory_by_namespace("o", ["ns-b", "ns-a"]))
    assert removed == 4
    page_a = [("lock_erasure", None), ("lock_namespaces", ["ns-a"])]
    assert events == [
        ("begin",), *page_a, ("delete", "ns-a", 2), ("commit",),
        ("begin",), *page_a, ("delete", "ns-a", 1), ("commit",),
        ("begin",), ("lock_erasure", None), ("lock_namespaces", ["ns-b"]),
        ("delete", "ns-b", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_working_memory_by_user("o", "u1")) == 3
    assert events == [
        ("begin",), ("lock_erasure", "u1"), ("delete", "u1", 2), ("commit",),
        ("begin",), ("lock_erasure", "u1"), ("delete", "u1", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_working_memory_by_user("o", "u\x00")) == 0
    assert events == []


def test_each_restore_replays_its_own_half_of_the_allowlist_erasure() -> None:
    """The allowlist's Postgres rows go by a Postgres step of the namespace scope before
    every ClickHouse step: a Postgres restore runs it alone, and a ClickHouse restore runs
    `curation.tombstone` alone, never deleting a pair allowed after the erasure. A user
    scope has neither: the pairs have no user."""
    from server.erasure.store import steps_pg

    names = [n for n, _ in NAMESPACE_STEPS]
    at = names.index("pg_curation.delete")
    assert "pg_curation.delete" in PG_ONLY_STEPS
    assert at == names.index("pg_working_memory.delete") + 1
    assert names.index("curation.tombstone") > at
    assert "pg_curation.delete" not in _names(USER_STEPS)
    assert steps_pg.PG_CENSUS["pg:loom.conflict_allowlist"] == "pg_curation.delete"
    assert "pg:loom.conflict_allowlist" in steps_pg.pg_census("namespace")
    assert "pg:loom.conflict_allowlist" not in steps_pg.pg_census("user_id")
    on_postgres = _names(replay._replayed("namespace", "postgres"))
    on_clickhouse = _names(replay._replayed("namespace", "clickhouse"))
    assert "pg_curation.delete" in on_postgres and "curation.tombstone" not in on_postgres
    assert "curation.tombstone" in on_clickhouse and "pg_curation.delete" not in on_clickhouse


def test_the_allowlist_step_deletes_in_pages_and_marks_its_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each page is its own transaction under the erasure's locks and the namespace's own,
    and only the page that found the last pairs marks the step."""
    from server.core import pg
    from server.erasure.store import consent, steps_pg

    events: list[tuple[Any, ...]] = []
    left = {"ns-a": 3, "ns-b": 1}

    class _Conn:
        @contextlib.asynccontextmanager
        async def transaction(self) -> Any:
            events.append(("begin",))
            yield
            events.append(("commit",))

        async def fetchval(self, sql: str, org: str, arg: str, limit: int) -> int:
            assert "DELETE FROM loom.conflict_allowlist" in sql and org == "o"
            assert "namespace = $2" in sql
            deleted = min(left[arg], limit)
            left[arg] -= deleted
            events.append(("delete", arg, deleted))
            return deleted

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def lock_erasure(conn: Any, org: str, user_id: str | None = None) -> None:
        events.append(("lock_erasure", user_id))

    async def lock_namespaces(conn: Any, org: str, names: Any) -> None:
        events.append(("lock_namespaces", list(names)))

    async def mark(conn: Any, org: str) -> None:
        events.append(("mark",))

    policy = type("Policy", (), {"lock_erasure": lock_erasure, "lock_namespaces": lock_namespaces})
    monkeypatch.setattr(consent, "current_policy", lambda: policy)
    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_mark_step", mark)
    monkeypatch.setattr(steps_pg.settings, "pg_erasure_page_rows", 2)

    removed = asyncio.run(steps_pg.delete_pg_curation_by_namespace("o", ["ns-b", "ns-a", "x\x00"]))
    assert removed == 4
    page_a = [("lock_erasure", None), ("lock_namespaces", ["ns-a"])]
    assert events == [
        ("begin",), *page_a, ("delete", "ns-a", 2), ("commit",),
        ("begin",), *page_a, ("delete", "ns-a", 1), ("commit",),
        ("begin",), ("lock_erasure", None), ("lock_namespaces", ["ns-b"]),
        ("delete", "ns-b", 1), ("mark",), ("commit",),
    ]  # fmt: skip
    events.clear()
    assert asyncio.run(steps_pg.delete_pg_curation_by_namespace("o\x00", "ns-a")) == 0
    assert events == []


def _row(**kw: Any) -> dict[str, Any]:
    return {"memory_type": "semantic", "sensitivity": "", **kw}


def test_a_republished_head_owes_its_document_or_the_retirement_below_it() -> None:
    base = pg_memory.MEMORY_ROW | pg_memory.AUDIT_ROW
    assert pg_memory.republish_targets(_row(), is_head=False) == base
    assert pg_memory.republish_targets(_row(), is_head=True) == base | pg_memory.SEARCH_DOC
    # A delete: whatever vectors ClickHouse restored below it are retired.
    deleted = _row(tombstoned_at="2026-01-01 00:00:00")
    targets = pg_memory.republish_targets(deleted, is_head=True)
    assert targets & pg_memory.OLD_VECTORS and not targets & pg_memory.SEARCH_DOC
    decision = _row(memory_type="decision", tombstoned_at="2026-01-01 00:00:00")
    assert pg_memory.republish_targets(decision, is_head=True) & pg_memory.DECISION_RECORD


class _CH:
    def __init__(self, live: int = 0, worker_rows: list[dict[str, Any]] | None = None) -> None:
        # worker_rows: what the worker inventory answers, which leaves assignments out.
        self.live, self.worker_rows = live, worker_rows or []
        self.unread = False  # the inventory read fails
        self.params: Any = None

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "FROM loom.knowledge_sources" in sql and "GROUP BY org, connection_id" in sql
        if self.unread:
            raise ConnectionError("clickhouse unreachable: secret-marker")
        return self.worker_rows

    async def query_one(self, sql: str, params: Any = None) -> dict[str, int] | None:
        assert "worker_status" in sql
        self.params = params
        return {"n": self.live}


def _now() -> datetime:
    return datetime.now(UTC)


def test_a_point_in_the_future_refuses() -> None:
    later = _now() + timedelta(hours=1)
    assert "later than now" in asyncio.run(
        cli_restore._refusal("clickhouse", later, live=True, ch=_CH())
    )


def test_both_stores_restored_refuses() -> None:
    why = asyncio.run(cli_restore._refusal("both", _now(), live=False, ch=_CH()))
    assert "audit export" in why


def test_a_point_older_than_the_ledger_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "erasure_ledger_days", 7)
    old = _now() - timedelta(days=8)
    assert "LOOM_ERASURE_LEDGER_DAYS" in asyncio.run(
        cli_restore._refusal("clickhouse", old, live=False, ch=_CH())
    )


def test_the_ledger_days_stop_inside_what_the_clickhouse_ledger_reads() -> None:
    """Its reads keep `LIVE_LEDGER`'s days: a point past them would miss erasures. The
    catalog cannot import the erasure plane, so its bound is pinned here, as is the table's
    TTL that `pg_ledger.sweep` follows."""
    from server.erasure.domain.ledger_sql import LEDGER_TTL_DAYS, LIVE_LEDGER_DAYS
    from server.erasure.store.ledger import LIVE_LEDGER
    from server.settings.catalog import ErasureSettings

    field = ErasureSettings.model_fields["erasure_ledger_days"]
    most = next(m.le for m in field.metadata if getattr(m, "le", None) is not None)
    assert most == LIVE_LEDGER_DAYS
    assert f"INTERVAL {most} DAY" in LIVE_LEDGER
    assert field.default <= most
    assert f"TTL requested_at + toIntervalDay({LEDGER_TTL_DAYS})," in clickhouse_local.ddl(
        "erasure_requests"
    )


def test_a_live_worker_refuses_unless_allowed() -> None:
    ch = _CH(live=1)
    assert "stop every server" in asyncio.run(
        cli_restore._refusal("postgres", _now(), live=False, ch=ch)
    )
    # A pass within two workers-lease terms counts as live.
    assert ch.params["s"] == 2 * settings.supervisor_lease_ttl_s
    assert asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH(live=1))) == ""


def test_a_write_after_a_lost_erasure_refuses_a_postgres_restore(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A failover's promoted node holds what the deployment wrote on it before it stopped:
    running again an erasure it lost would delete a later write in its scope, so the
    reconcile refuses before it writes anything, and names the erasure."""

    async def later(point: datetime) -> list[Any]:
        return [({"id": "e1", "scope_type": "user_id"}, 3)]

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("the reconcile went on past its refusal")

    monkeypatch.setattr(replay, "later_writes", later)
    monkeypatch.setattr(leases, "forget_rows_after_restore", forbidden)
    monkeypatch.setattr(replay, "completed_since", forbidden)
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "e1 (user_id, 3 rows)" in err and "from a backup instead" in err
    # A ClickHouse restore loses no Postgres write.
    assert asyncio.run(cli_restore._refusal("clickhouse", _now(), live=True, ch=_CH())) == ""


@pytest.mark.parametrize("scope_type", ["user_id", "namespace_list"])
def test_later_writes_counts_from_the_second_after_an_erasure_completed(
    monkeypatch: pytest.MonkeyPatch, scope_type: str
) -> None:
    """Only the steps the restored ledger row does not record run again, so only their
    tables count, in the erasure's scope and after its completion, which the ledger keeps in
    whole seconds; an erasure whose every step is recorded counts nothing."""
    from server.erasure.store import pg_ledger, steps_pg

    done = _now().replace(microsecond=0, tzinfo=None)  # as the ClickHouse ledger reads it
    value = "u1" if scope_type == "user_id" else '["ns-b","ns-a"]'
    entries = [
        {
            "id": "e1",
            "org": "o",
            "scope_type": scope_type,
            "scope_value": value,
            "completed_at": done,
        },
        {
            "id": "e2",
            "org": "o",
            "scope_type": "user_id",
            "scope_value": "u2",
            "completed_at": done,
        },
    ]
    marked = {"e1": {"pg_memory.delete"}, "e2": set(PG_ONLY_STEPS)}
    steps = USER_STEPS if scope_type == "user_id" else NAMESPACE_STEPS
    asked: list[Any] = []

    async def completed_since(restored: str, point: datetime) -> list[dict[str, Any]]:
        assert restored == "postgres"
        return entries

    async def pg_steps(org: str, erasure_id: str) -> set[str]:
        return marked[erasure_id]

    async def written_after(*args: Any) -> int:
        asked.append(args)
        return 4

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(pg_ledger, "pg_steps", pg_steps)
    monkeypatch.setattr(steps_pg, "pg_written_after", written_after)
    found = asyncio.run(_LATER_WRITES(_now()))
    assert found == [(entries[0], 4)]
    kind, scope = ("user_id", "u1") if scope_type == "user_id" else ("namespace", ["ns-a", "ns-b"])
    after = done.replace(tzinfo=UTC) + timedelta(seconds=1)
    left = (PG_ONLY_STEPS & _names(steps)) - {"pg_memory.delete"}
    assert asked == [("o", kind, scope, after, left)]


def test_pg_written_after_counts_only_the_tables_the_steps_delete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each step's tables, by when a row was written, a namespace's source worker and suite
    rows only in a namespace's scope, and the jobs by their enqueue. The learnings step
    counts a namespace's candidates by their proposal or decision and its supporters by
    their creation; in a user scope, the user's supporters and the org's curator drafts
    whose report is gone, whatever the user id. A scope Postgres cannot store holds
    nothing, and no step left to run counts nothing, both without a connection."""
    import contextlib

    from server.core import pg
    from server.erasure.store import steps_pg

    asked: list[tuple[str, tuple[Any, ...]]] = []
    drafts = [
        {"namespace": "a", "candidate_id": "c1", "source_resource_id": "report:held"},
        {"namespace": "a", "candidate_id": "c2", "source_resource_id": "report:gone"},
    ]

    class _Conn:
        async def fetchval(self, sql: str, *args: Any) -> int:
            asked.append((sql, args))
            return 2

        async def fetch(self, sql: str, *args: Any) -> list[dict[str, str]]:
            asked.append((sql, args))
            return drafts

    @contextlib.asynccontextmanager
    async def dedicated(**k: Any) -> Any:
        assert k == {"session_class": "long"}
        yield _Conn()

    async def held_reports(org: str, pairs: list[tuple[str, str]]) -> set[tuple[str, str]]:
        assert org == "o" and pairs == [("a", "gone"), ("a", "held")]
        return {("a", "held")}

    monkeypatch.setattr(pg, "dedicated", dedicated)
    monkeypatch.setattr(steps_pg, "_held_reports", held_reports)
    after = _now()
    count = steps_pg.pg_written_after
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_knowledge.delete"})) == 2
    sql, args = asked.pop()
    assert args == ("o", "u1", after)
    assert "user_id = $2" in sql and "loom.memory_revisions" not in sql
    assert "loom.knowledge_heads WHERE org = $1 AND user_id = $2 AND committed_at > $3" in sql
    assert "loom.knowledge_jobs WHERE org = $1 AND user_id = $2 AND created_at > $3" in sql
    assert "loom.knowledge_datasets WHERE org = $1 AND user_id = $2" in sql
    assert "mcp_worker" not in sql and "loom.jobs" not in sql and "suite" not in sql
    assert "loom.working_memory" not in sql and "loom.conflict_allowlist" not in sql
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_working_memory.delete"})) == 2
    sql, _ = asked.pop()
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.working_memory "
        "WHERE org = $1 AND user_id = $2 AND updated_at > $3)"
    )
    assert asyncio.run(count("o", "namespace", ["a", "b\x00"], after, set(PG_ONLY_STEPS))) == 2
    sql, args = asked.pop()
    assert args == ("o", ["a"], after) and "namespace = ANY($2::text[])" in sql
    assert "loom.memory_revisions WHERE org = $1 AND namespace" in sql
    namespace_rows = {
        "loom.mcp_worker_enrollment_challenges": "to_timestamp(issued_at)",
        "loom.mcp_worker_accounts": "updated_at",
        "loom.mcp_worker_source_readers": "updated_at",
        "loom.suite_revisions": "written_at",
        "loom.suite_result_sets": "recorded_at",
        "loom.suite_drafts": "drafted_at",
        "loom.learning_candidates": "greatest(proposed_at, decided_at)",
        "loom.learning_supporters": "created_at",
        "loom.working_memory": "updated_at",
        "loom.conflict_allowlist": "allowed_at",
    }
    for table, at in namespace_rows.items():
        assert f"{table} WHERE org = $1 AND namespace = ANY($2::text[]) AND {at} > $3" in sql
    assert jobs.NAMESPACE_ENQUEUED_AFTER in sql
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_cell_jobs.delete"})) == 2
    sql, args = asked.pop()
    assert sql == f"SELECT ({jobs.USER_ENQUEUED_AFTER})" and args == ("o", "u1", after)
    # Two supporter rows and the one draft whose report is gone.
    assert asyncio.run(count("o", "user_id", "u1", after, {"pg_learnings.delete"})) == 3
    (sql, args), (drafts_sql, drafts_args) = asked
    asked.clear()
    assert sql == (
        "SELECT (SELECT count(*) FROM loom.learning_supporters "
        "WHERE org = $1 AND user_id = $2 AND created_at > $3)"
    )
    assert args == ("o", "u1", after) and drafts_args == ("o", after)
    assert drafts_sql.startswith(steps_pg._REPORT_DRAFTS)
    assert " AND greatest(proposed_at, decided_at) > $2 ORDER BY " in drafts_sql
    # Postgres holds no supporter row of this user id, but the drafts are the org's.
    assert asyncio.run(count("o", "user_id", "u\x00", after, {"pg_learnings.delete"})) == 1
    assert [args for _, args in asked] == [("o", after)]
    asked.clear()
    assert asyncio.run(count("o", "namespace", ["b\x00"], after, set(PG_ONLY_STEPS))) == 0
    assert asyncio.run(count("o\x00", "user_id", "u1", after, set(PG_ONLY_STEPS))) == 0
    assert asyncio.run(count("o", "user_id", "u1", after, {"idempotency.delete"})) == 0
    assert not asked


def test_allow_live_is_refused_on_a_cell(monkeypatch: pytest.MonkeyPatch) -> None:
    """The org stop wait covers the processes that check the registry per item, not a
    reconcile's publishes run beside live workers."""
    monkeypatch.setattr(settings, "cell", "eu-1")
    why = asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH(live=1)))
    assert "--allow-live on a cell" in why and "org stop wait" in why


@pytest.mark.asyncio
async def test_publish_held_reads_the_registry_once_per_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each batch claims none of a suspended org's deliveries and publishes what it
    claimed; a registry that cannot be read ends the command before a claim."""
    from server.core import org_registry
    from server.core.errors import BackendUnavailableError
    from server.memory.app import pg_delivery, restore_reconcile

    reads: list[int] = []
    sent: list[list[str]] = []
    batches = [[object(), object()], [object()], []]

    async def work_refused() -> list[str]:
        reads.append(1)
        return ["hold"]

    async def claim_due(limit: int, *, refused: list[str]) -> list[Any]:
        sent.append(list(refused))
        return batches.pop(0)

    async def publish_claims(claims: list[Any], *, refused: list[str], worker: bool) -> Any:
        assert refused == ["hold"] and not worker
        return len(claims), 0

    async def released() -> None:
        return None

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    monkeypatch.setattr(pg_memory, "claim_due", claim_due)
    monkeypatch.setattr(pg_memory, "release_held", released)
    monkeypatch.setattr(pg_delivery, "publish_claims", publish_claims)
    assert await restore_reconcile.publish_held() == 3
    assert len(reads) == 3 and sent == [["hold"]] * 3

    async def unreadable() -> list[str]:
        raise BackendUnavailableError("down", operation="org_registry")

    monkeypatch.setattr(org_registry, "work_refused", unreadable)
    with pytest.raises(BackendUnavailableError):
        await restore_reconcile.publish_held()
    assert len(sent) == 3


def test_a_clickhouse_restore_holds_then_erases_then_publishes_then_redacts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Nothing republished lands before the erasures it predates run again, and the
    redactions scrub what was published."""
    from server.memory.app import restore_reconcile

    order: list[str] = []

    async def completed_since(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}]

    async def still_open(restored: str) -> list[dict[str, Any]]:
        return [{"id": "e2", "scope_type": "user_id"}]

    async def requeue(entry: Any, restored: str, point: datetime) -> None:
        order.append(f"requeue:{restored}")

    async def behind(ch: Any) -> int:
        order.append("behind")
        return 0

    async def documents_behind(ch: Any) -> int:
        order.append("documents_behind")
        return 0

    async def redactions(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"memory_id": "m", "version": 1}]

    async def hold(after: datetime) -> int:
        order.append("hold")
        return 1

    class _Out:
        status = "completed"
        redacted = True
        refused_head = False

    async def run(entry: Any, restored: str, point: datetime) -> str:
        order.append(f"erase:{restored}")
        return "completed"

    async def publish() -> int:
        order.append("publish")
        return 1

    async def redact(entry: Any, restored: str) -> str:
        order.append("redact")
        return "redacted"

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(replay, "still_open", still_open)
    monkeypatch.setattr(replay, "requeue", requeue)
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", behind)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", documents_behind)
    monkeypatch.setattr(replay, "replay", run)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    monkeypatch.setattr(restore_reconcile, "hold", hold)
    monkeypatch.setattr(restore_reconcile, "publish_held", publish)
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)
    monkeypatch.setattr(restore_reconcile, "replay_redaction", redact)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0
    assert order == [
        "hold",
        "behind",
        "documents_behind",
        "erase:clickhouse",
        "requeue:clickhouse",
        "publish",
        "redact",
    ]


def _erasure_order(monkeypatch: pytest.MonkeyPatch, order: list[str]) -> None:
    """One completed and one open user erasure, each step adding its name to `order`."""
    from server.memory.app import restore_reconcile

    completed = {"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}
    still_open = {"id": "e2", "org": "o", "scope_type": "namespace", "scope_value": "n"}

    def adding(name: str, answer: Any) -> Any:
        async def step(*a: Any, **k: Any) -> Any:
            order.append(name)
            return answer

        return step

    async def copy(entries: list[dict[str, Any]], point: datetime) -> int:
        assert entries == [completed, still_open]
        order.append("copy")
        return 3

    monkeypatch.setattr(leases, "forget_rows_after_restore", adding("leases", None))
    monkeypatch.setattr(latch_boot, "reassert_after_restore", adding("latch", False))
    monkeypatch.setattr(replay, "completed_since", adding("list", [completed]))
    monkeypatch.setattr(replay, "still_open", adding("list", [still_open]))
    monkeypatch.setattr(replay, "copy_refusals", copy)
    monkeypatch.setattr(replay, "replay", adding("erase", "completed"))
    monkeypatch.setattr(replay, "requeue", adding("requeue", None))
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", adding("list", []))
    monkeypatch.setattr(restore_reconcile, "hold", adding("hold", 0))
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", adding("hold", 0))
    monkeypatch.setattr(restore_reconcile, "publish_held", adding("publish", 0))
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)


@pytest.mark.parametrize("restored", ["postgres", "clickhouse"])
def test_a_postgres_restore_copies_the_refusals_back_before_any_erasure_runs_again(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], restored: str
) -> None:
    """Fails when a replayed or requeued erasure runs before the refusals the restore undid
    are back: a capture run again reads only what ClickHouse still holds, and a replay
    runs none. A ClickHouse restore leaves Postgres's refusals as they are."""
    order: list[str] = []
    _erasure_order(monkeypatch, order)
    rc = asyncio.run(
        cli_restore.reconcile(restored, _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0
    ran = [name for name in order if name not in ("list", "hold", "publish")]
    if restored == "postgres":
        assert ran == ["leases", "latch", "copy", "erase", "requeue"]
        assert "refusal rows in ClickHouse's twin: 3" in capsys.readouterr().out
    else:
        assert ran == ["erase", "requeue"]


def test_refusals_not_copied_back_run_no_erasure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Fails when the reconcile runs an erasure again, or ends as done, without the
    refusals the restore undid."""
    order: list[str] = []
    _erasure_order(monkeypatch, order)

    async def unreachable(entries: list[dict[str, Any]], point: datetime) -> int:
        raise ConnectionError("clickhouse unreachable")

    monkeypatch.setattr(replay, "copy_refusals", unreachable)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 1
    assert "erase" not in order and "requeue" not in order
    assert [step.step for step in steps] == [
        "leases",
        "source_states",
        "mirror_latch",
        "list",
        "source_cleanup",
        "source_requests",
        "refusals",
    ]
    assert "refusals not copied back; run again" in capsys.readouterr().err


def test_each_erasure_copies_back_the_scopes_its_captures_recorded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A user's scope, and each namespace of a namespace scope with its mirrors, as the
    saga's captures ran over them; a session erasure captures nothing. An erasure abandoned
    since the point or left pending by a replay is copied too: this reconcile neither lists
    nor runs it, and its captures may have recorded refusals after the point."""
    from server.erasure.store import ledger, refusals

    copied: list[tuple[str, str, str]] = []
    point = _now()

    async def copy_twin(org: str, scope_kind: str, value: str) -> int:
        copied.append((org, scope_kind, value))
        return 1

    async def mirrors_of(org: str, names: list[str], **_: Any) -> dict[str, str]:
        return {f"{ns}-mirror": ns for ns in names if ns == "b"}

    async def stopped_since(since: datetime) -> list[dict[str, Any]]:
        assert since == point
        return [{"org": "q", "scope_type": "user_id", "scope_value": "abandoned"}]

    monkeypatch.setattr(refusals, "copy_twin", copy_twin)
    monkeypatch.setattr(ledger, "stopped_since", stopped_since)
    monkeypatch.setattr("server.knowledge.app.mirrors.mirrors_of", mirrors_of)
    entries = [
        {"org": "o", "scope_type": "user_id", "scope_value": "u"},
        {"org": "o", "scope_type": "namespace", "scope_value": "n"},
        {"org": "p", "scope_type": "namespace_list", "scope_value": '["b", "a", "b"]'},
        {
            "org": "o",
            "scope_type": "session",
            "scope_value": '{"namespace": "n", "session_id": "s"}',
        },
    ]
    assert asyncio.run(replay.copy_refusals(entries, point)) == 6
    assert copied == [
        ("o", "user_id", "u"),
        ("o", "namespace", "n"),
        ("p", "namespace", "a"),
        ("p", "namespace", "b"),
        ("p", "namespace", "b-mirror"),
        ("q", "user_id", "abandoned"),
    ]


def test_a_dry_run_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """It still names the sources to ingest again and each erasure it would run again with
    its scope, which the operator reads before `--apply`."""
    from server.memory.app import restore_reconcile

    async def lost(after: datetime) -> list[dict[str, Any]]:
        return [{"org": "o", "namespace": "docs", "source_uri": "kb://sales.xlsx"}]

    async def erasures(*a: Any) -> list[dict[str, Any]]:
        return [
            {"id": "e1", "org": "o", "scope_type": "namespace_list", "scope_value": '["a","b"]'},
            {"id": "e2", "org": "p", "scope_type": "namespace", "scope_value": "n"},
        ]

    async def none(*a: Any) -> list[Any]:
        return []

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("a dry run wrote")

    monkeypatch.setattr(replay, "completed_since", erasures)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "hold", forbidden)
    monkeypatch.setattr(replay, "replay", forbidden)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", lost)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=False, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "to ingest again (its datasets may miss rows): org o" in out
    assert '    erasure e1: org o, namespace_list ["a","b"]\n' in out
    assert "    erasure e2: org p, namespace n\n" in out


def _timed_steps(monkeypatch: pytest.MonkeyPatch, clock: ManualClock) -> None:
    """One entry for every step, each stub moving the clock by its own seconds."""
    from server.memory.app import restore_reconcile

    def taking(seconds: float, answer: Any) -> Any:
        async def stub(*a: Any, **k: Any) -> Any:
            clock.advance(seconds)
            return answer

        return stub

    monkeypatch.setattr(cli_restore.time, "monotonic", clock.monotonic)
    erasure = {"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}
    monkeypatch.setattr(replay, "completed_since", taking(1, [erasure]))
    monkeypatch.setattr(replay, "still_open", taking(0, [{"id": "e2", "scope_type": "user_id"}]))
    redaction = {"memory_id": "m", "version": 1}
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", taking(0, [redaction]))
    monkeypatch.setattr(restore_reconcile, "hold", taking(2, 2))
    monkeypatch.setattr(knowledge_reconcile, "hold", taking(0, 1))
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", taking(0, 0))
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", taking(0, 0))
    monkeypatch.setattr(cli_restore, "_restore_private_sources", taking(3, None))
    monkeypatch.setattr(replay, "copy_refusals", taking(8, 12))
    monkeypatch.setattr(replay, "replay", taking(4, "completed"))
    monkeypatch.setattr(replay, "requeue", taking(5, None))
    monkeypatch.setattr(restore_reconcile, "publish_held", taking(6, 2))
    monkeypatch.setattr(knowledge_reconcile, "publish_held", taking(0, 1))
    monkeypatch.setattr(restore_reconcile, "replay_redaction", taking(7, "redacted"))
    monkeypatch.setattr(leases, "forget_rows_after_restore", taking(0, None))
    monkeypatch.setattr(latch_boot, "reassert_after_restore", taking(0, False))
    # The shared copies are not in Postgres yet: their step does not run.
    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", taking(0, False))


def test_a_reconcile_ends_with_each_steps_seconds_and_rows(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A restore drill reads Loom's part of the recovery time from these lines."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 0
    assert capsys.readouterr().out.split("step times:\n")[1].splitlines() == [
        "  list: 1.000 s, rows: 3",
        # No rows: one revision can be held twice.
        "  hold: 2.000 s",
        "  source_cleanup: 3.000 s",
        "  erasures: 4.000 s, rows: 1",
        "  open_erasures: 5.000 s, rows: 1",
        "  publish: 6.000 s, rows: 3",
        "  redactions: 7.000 s, rows: 1",
    ]
    for step in steps:
        assert datetime.fromisoformat(step.started) <= datetime.fromisoformat(step.ended)


def test_a_step_time_keeps_its_width_on_a_whole_second(monkeypatch: pytest.MonkeyPatch) -> None:
    class WholeSecond(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> WholeSecond:
            return cls.fromtimestamp(0, tz)

    monkeypatch.setattr(cli_restore, "datetime", WholeSecond)
    assert cli_restore._utc_now() == "1970-01-01T00:00:00.000+00:00"


@pytest.mark.parametrize(
    "restored, apply, names",
    [
        (
            "postgres",
            True,
            [
                "leases",
                "source_states",
                "mirror_latch",
                "list",
                "source_cleanup",
                "source_requests",
                "refusals",
                "erasures",
                "open_erasures",
                "redactions",
            ],
        ),
        ("clickhouse", False, ["list", "source_cleanup"]),
        ("postgres", False, ["list", "source_cleanup", "source_requests"]),
    ],
)
def test_each_step_that_runs_is_timed(
    monkeypatch: pytest.MonkeyPatch, restored: str, apply: bool, names: list[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile(restored, _now(), apply=apply, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 0
    assert [step.step for step in steps] == names


@pytest.mark.parametrize(
    "restored, apply, ran",
    [("postgres", True, True), ("postgres", False, False), ("clickhouse", True, False)],
)
def test_only_an_applied_postgres_reconcile_sets_the_mirror_latch_again(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    restored: str,
    apply: bool,
    ran: bool,
) -> None:
    """Fails when a Postgres restore that took back the latch leaves it absent beside a live
    mirror, or when a dry run or a ClickHouse restore writes it."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    reassert = AsyncMock(return_value=True)
    monkeypatch.setattr(latch_boot, "reassert_after_restore", reassert)
    ch = _CH()
    rc = asyncio.run(
        cli_restore.reconcile(restored, _now(), apply=apply, live=True, ch=ch, steps=[])
    )
    assert rc == 0
    assert reassert.await_args_list == ([((ch,),)] if ran else [])
    out = capsys.readouterr().out
    assert ("knowledge mirror latch: set, since ClickHouse holds a live mirror" in out) is ran


def test_a_step_that_stops_the_run_is_still_timed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        raise ValueError("a stored value")

    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("postgres", _now(), apply=True, live=True, ch=_CH(), steps=steps)
    )
    assert rc == 1
    assert [step.step for step in steps] == [
        "leases",
        "source_states",
        "mirror_latch",
        "list",
        "source_cleanup",
    ]
    assert "  source_cleanup: 0.000 s" in capsys.readouterr().out


@pytest.mark.parametrize(
    "restored, apply, calls",
    [
        ("postgres", True, ["copy", ("listings", True), "replay"]),
        ("postgres", False, [("listings", False)]),
        ("clickhouse", True, ["replay"]),
        ("clickhouse", False, []),
    ],
)
def test_a_postgres_restore_copies_the_sync_states_before_any_replay(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    restored: str,
    apply: bool,
    calls: list[Any],
) -> None:
    """After a Postgres restore the sync states are copied before an erasure runs again,
    and the sources changed past the point get a full listing; the dry run counts them,
    and a ClickHouse restore runs neither."""
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    seen: list[Any] = []

    async def copy(ch: Any) -> int:
        seen.append("copy")
        return 2

    async def listings(after: datetime, *, apply: bool, ch: Any) -> int:
        seen.append(("listings", apply))
        return 1

    async def replayed(*a: Any, **k: Any) -> str:
        seen.append("replay")
        return "completed"

    monkeypatch.setattr(source_states_boot, "copy_at_boot", copy)
    monkeypatch.setattr(knowledge_reconcile, "request_full_listings", listings)
    monkeypatch.setattr(replay, "replay", replayed)
    rc = asyncio.run(
        cli_restore.reconcile(restored, _now(), apply=apply, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0 and seen == calls
    out = capsys.readouterr().out
    if restored == "postgres" and not apply:
        assert "full listings to request: 1" in out


# The step itself, which `_restored_reads` stubs for every other case.
_request_full_listings = knowledge_reconcile.request_full_listings


def _source(name: str, source_id: str = "", **kw: Any) -> KnowledgeSource:
    return KnowledgeSource(
        org="acme",
        namespace="docs",
        name=name,
        kind="gdrive",
        source_id=source_id or f"id-{name}",
        **kw,
    )


@pytest.mark.parametrize("apply", [True, False])
def test_a_full_listing_goes_to_each_native_or_assigned_source_still_registered(
    monkeypatch: pytest.MonkeyPatch, apply: bool
) -> None:
    """A worker's own source lists from its worker, and a source removed and added again
    since ClickHouse wrote the row is another source: neither gets the request."""
    from server.knowledge.app import sources as source_ops
    from server.knowledge.store import sources as source_store

    native = _source("drive")
    assigned = _source("notes", credential_mode="worker", worker_subject="svc")
    owned = _source("mine", credential_mode="worker", access="mirrored")
    again = _source("wiki")
    current = {s.name: s for s in (native, assigned, owned)}
    current["wiki"] = _source("wiki", source_id="id-new")
    asked: list[str] = []
    point = _now()

    async def changed(after: datetime, *, ch: Any) -> list[KnowledgeSource]:
        assert after == point
        return [native, assigned, owned, again]

    async def get_source(org: str, namespace: str, name: str, *, ch: Any) -> Any:
        return current[name]

    @contextlib.asynccontextmanager
    async def lease(org: str, namespace: str, *, ch: Any) -> AsyncIterator[None]:
        yield

    async def request(src: KnowledgeSource) -> None:
        asked.append(src.name)

    monkeypatch.setattr(source_store, "sources_changed_since", changed)
    monkeypatch.setattr(source_store, "get_source", get_source)
    monkeypatch.setattr(source_ops, "sources_lease", lease)
    monkeypatch.setattr(source_ops, "request_full_turn", request)
    found = asyncio.run(_request_full_listings(point, apply=apply, ch=None))
    assert found == (2 if apply else 3)
    assert asked == (["drive", "notes"] if apply else [])


def _reconcile_json(monkeypatch: pytest.MonkeyPatch, *, apply: bool) -> int:
    """`loom reconcile --json` after a ClickHouse restore, on the stub steps."""
    from server.cli import hygiene
    from server.core import pg

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(hygiene, "_bucket_client_installed", lambda: True)
    monkeypatch.setattr(cli_restore, "run_connected", lambda go, org_free: asyncio.run(go(_CH())))
    args = argparse.Namespace(
        restored="clickhouse",
        point=_now().isoformat(),
        dry_run=not apply,
        allow_live=True,
        json=True,
    )
    return cli_restore._cmd_reconcile(args)


def test_json_prints_the_step_times_alone_on_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _timed_steps(monkeypatch, ManualClock(t=100.0))
    assert _reconcile_json(monkeypatch, apply=False) == 0
    captured = capsys.readouterr()
    steps = json.loads(captured.out)["steps"]
    assert [(s["step"], s["seconds"], s["rows"]) for s in steps] == [
        ("list", 1.0, 3),
        ("source_cleanup", 3.0, None),
    ]
    assert all(s["started"] <= s["ended"] for s in steps)
    # The report goes to stderr.
    assert "restored: clickhouse" in captured.err and "step times:" in captured.err


def test_json_prints_the_step_times_before_a_step_that_raises(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A failed drill still reads the times of the steps that ran."""
    from server.memory.app import restore_reconcile

    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def failing() -> int:
        raise RuntimeError("publish failed")

    monkeypatch.setattr(restore_reconcile, "publish_held", failing)
    with pytest.raises(RuntimeError):
        _reconcile_json(monkeypatch, apply=True)
    steps = json.loads(capsys.readouterr().out)["steps"]
    assert [s["step"] for s in steps] == [
        "list",
        "hold",
        "source_cleanup",
        "erasures",
        "open_erasures",
    ]


def test_a_failed_entry_prints_its_type_and_code_never_its_message(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from server.core.errors import ValidationError

    async def failing() -> None:
        raise ValidationError("a stored value: secret-marker", code="SOURCE_WORKER_OWNED")

    assert asyncio.run(cli_restore._run_entry(failing())) == "failed"
    err = capsys.readouterr().err
    assert "ValidationError" in err and "SOURCE_WORKER_OWNED" in err
    assert "secret-marker" not in err


# A worker row that names an owner and a connection no account row can match.
_UNVERIFIABLE = [{"org": "o", "connection_id": "secret-marker", "unreadable": 2}]


@pytest.mark.parametrize("live", [False, True])
@pytest.mark.parametrize("history", ["unverifiable", "unread"])
@pytest.mark.parametrize("apply", [False, True])
def test_worker_source_history_refuses_before_anything_is_held(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    apply: bool,
    history: str,
    live: bool,
) -> None:
    """After a ClickHouse restore a worker row no account can vouch for refuses, and so
    does an inventory read that fails, on one line that quotes no stored value."""
    from server.memory.app import restore_reconcile

    async def forbidden(*a: Any, **k: Any) -> Any:
        raise AssertionError("the reconcile went on past its refusal")

    monkeypatch.setattr(replay, "completed_since", forbidden)
    monkeypatch.setattr(restore_reconcile, "hold", forbidden)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", forbidden)
    ch = _CH(worker_rows=_UNVERIFIABLE)
    ch.unread = history == "unread"
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=apply, live=live, ch=ch, steps=[])
    )
    assert rc == 2
    err = capsys.readouterr().err
    assert "secret-marker" not in err and len(err.splitlines()) == 1
    if history == "unread":
        assert "source worker history could not be verified" in err
    else:
        assert "2 source worker rows name no owner or no worker account" in err


def test_a_postgres_restore_does_not_read_the_registry_for_a_refusal() -> None:
    """The ClickHouse registry is live after a Postgres restore: a row that refuses a
    ClickHouse restore, and a registry that cannot be read, refuse nothing."""
    ch = _CH(worker_rows=_UNVERIFIABLE)
    ch.unread = True
    assert asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=ch)) == ""


def test_a_deployment_whose_worker_rows_are_all_assignments_reconciles(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An assignment names no owner, so no owner's deletion can have removed it: the
    inventory leaves it out and the reconcile goes on to its listing."""
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=False, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0
    assert "erasures completed since, to run again: 0" in capsys.readouterr().out


def test_an_unread_account_table_refuses_a_clickhouse_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Postgres is the record of which accounts are gone: unread, nothing is verified."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def unread(org: str, connections: Any) -> list[str]:
        raise ConnectionError("postgres unreachable: secret-marker")

    monkeypatch.setattr(worker_accounts, "absent_accounts", unread)
    named = [{"org": "o", "connection_id": "8f14e45f-ceea-467f-a0e6-2b1f3c9d0a11", "unreadable": 0}]
    why = asyncio.run(
        cli_restore._refusal("clickhouse", _now(), live=True, ch=_CH(worker_rows=named))
    )
    assert why == "source worker history could not be verified"


def test_an_unread_account_table_refuses_a_postgres_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The owners whose rows a deletion removed are read from Postgres: unread, nothing
    says whose rows to delete again, and the refusal carries no part of the failure."""
    from server.knowledge.store import pg_mcp_worker_enrollment as worker_accounts

    async def unread() -> list[tuple[str, str]]:
        raise ConnectionError("postgres unreachable: secret-marker")

    monkeypatch.setattr(worker_accounts, "owner_identities", unread)
    why = asyncio.run(cli_restore._refusal("postgres", _now(), live=True, ch=_CH()))
    assert why == "source worker history could not be verified"


@pytest.mark.parametrize("raised", ["refusal", "store", "unavailable"])
def test_a_dry_run_reports_a_private_source_failure_without_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], raised: str
) -> None:
    from server.knowledge.app import connected_restore
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        assert not apply and restored == "clickhouse"
        if raised == "refusal":
            # Connected restore's own refusal when a worker ran recently.
            raise RestoreRefused(await connected_restore.offline_refusal(_CH(live=1)))
        if raised == "unavailable":
            from server.knowledge.app.connected_accounts import unavailable

            raise unavailable()
        raise ValueError("a stored value: secret-marker")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", none)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=False, live=True, ch=_CH(), steps=[])
    )
    err = capsys.readouterr().err
    assert rc == 1
    if raised == "refusal":
        assert "check failed: a worker reported a recent pass" in err
    elif raised == "unavailable":
        assert "ValidationError" in err and "CONNECTION_UNAVAILABLE" in err
    else:
        # Any other error prints its type only: its message can quote a stored value.
        assert "ValueError" in err and "secret-marker" not in err


@pytest.mark.parametrize("raised", ["refusal", "store"])
def test_apply_reports_a_private_source_failure_and_holds_publication(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], raised: str
) -> None:
    from server.knowledge.app import connected_restore
    from server.memory.app import restore_reconcile

    async def none(*a: Any, **k: Any) -> list[Any]:
        return []

    async def zero(*a: Any, **k: Any) -> int:
        return 0

    async def failing(ch: Any, *, apply: bool, restored: str) -> None:
        assert apply and restored == "clickhouse"
        if raised == "refusal":
            raise RestoreRefused(await connected_restore.offline_refusal(_CH(live=1)))
        raise ValueError("a stored value: secret-marker")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "hold", zero)
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(cli_restore, "_restore_private_sources", failing)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    err = capsys.readouterr().err
    assert rc == 1 and "publication remains held" in err
    if raised == "refusal":
        assert "cleanup failed: a worker reported a recent pass" in err
    else:
        assert "cleanup failed: ValueError" in err and "secret-marker" not in err


def test_the_ledger_row_is_written_before_the_clickhouse_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    order: list[str] = []

    async def record(row: Any) -> None:
        order.append("ledger")

    async def checkpoint(**kw: Any) -> None:
        order.append("checkpoint")

    async def emit(**kw: Any) -> None:
        return None

    async def verify() -> None:
        return None

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "verify_deployment", verify)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    monkeypatch.setattr(saga.audit, "emit", emit)
    asyncio.run(
        saga.begin_erasure(
            ErasureRequestInput(org="o", scope_type="user_id", scope_value="u", requester="r")
        )
    )
    assert order == ["ledger", "checkpoint"]


def _open(steps: list[str]) -> dict[str, Any]:
    return {
        "org": "o",
        "id": "00000000-0000-0000-0000-000000000001",
        "scope_type": "user_id",
        "scope_value": "u",
        "requested_at": datetime(2026, 1, 1),
        "steps_completed": steps,
        "attempts": 2,
    }


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_requeued_erasure_reopens_what_the_restore_undid(
    monkeypatch: pytest.MonkeyPatch, restored: str
) -> None:
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete"}  # committed before the point: the copy has it

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    done = ["pg_memory.delete", "pg_knowledge.delete", "idempotency.delete", "memory.tombstone"]
    asyncio.run(replay.requeue(_open(done), restored, _now()))
    (ck,) = written
    assert ck["status"] == "in_progress"
    # The resumed saga's rows name the worker, which a later reconcile does not trust.
    assert ck["row"]["actor"] == "erasure-recovery-worker"
    if restored == "clickhouse":
        assert ck["steps_completed"] == []  # ClickHouse lost them all: every step again
    else:
        # The restore undid the Postgres steps that committed after the point and the
        # replay answers' Postgres copy; the one the restored copy records stays done.
        assert ck["steps_completed"] == ["memory.tombstone", "pg_memory.delete"]
        assert ck["row"]["attempts"] == 2


@pytest.mark.parametrize("kept", [set(), {"pg_memory.delete"}])
def test_a_postgres_restore_requeue_reruns_both_captures(
    monkeypatch: pytest.MonkeyPatch, kept: set[str]
) -> None:
    """The restore may have undone refusal rows a capture recorded after its point while
    ClickHouse's checkpoint still lists the capture, so both captures run again, whether
    or not `pg_memory.delete` does."""
    from server.core import pg
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return kept

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    done = ["memory.refusals", "pg_memory.delete", "memory.refusals.delivered"]
    asyncio.run(replay.requeue(_open(done), "postgres", _now()))
    (ck,) = written
    assert ck["steps_completed"] == sorted(kept)


def _steps(monkeypatch: pytest.MonkeyPatch, order: list[str], fail: bool = False) -> None:
    """Fake saga steps that record their name, or fail."""
    from server.core import namespace_write_marks
    from server.erasure.app import saga_steps

    def step(name: str) -> Any:
        async def run(org: str, scope: Any) -> int:
            order.append(name)
            if fail:
                raise RuntimeError("a mutation timed out")
            return 0

        return run

    async def bump(*a: Any) -> None:
        order.append("bump")

    for steps in ("USER_STEPS", "NAMESPACE_STEPS"):
        fakes = tuple((n, step(n)) for n, _ in getattr(saga_steps, steps))
        monkeypatch.setattr(saga_steps, steps, fakes)
    monkeypatch.setattr(namespace_write_marks, "bump", bump)


def _completed(**kw: Any) -> dict[str, Any]:
    return {**_open([]), "completed_at": datetime(2026, 1, 2), **kw}


def test_a_postgres_replay_runs_only_the_postgres_steps_then_completes_its_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.store import pg_ledger

    order: list[str] = []

    async def record(row: Any) -> None:
        order.append("record")

    async def complete(org: str, erasure_id: str, at: datetime) -> None:
        order.append(f"complete:{at.isoformat()}")

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("a Postgres replay wrote a ClickHouse checkpoint")

    async def no_audit(**kw: Any) -> None:
        raise AssertionError("ClickHouse's audit trail already holds the erasure")

    async def none_marked(org: str, erasure_id: str) -> set[str]:
        return set()

    _steps(monkeypatch, order)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", none_marked)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    monkeypatch.setattr(replay.audit, "emit", no_audit)
    status = asyncio.run(replay.replay(_completed(), "postgres", _now()))
    assert status == "completed"
    # Recorded open, the steps, then completed at the time ClickHouse records.
    assert order[:2] == ["record", "bump"] and order[-1] == "complete:2026-01-02T00:00:00"
    assert set(order[2:-1]) == replay.PG_STEPS & _names(USER_STEPS)


def _clickhouse_replay(
    monkeypatch: pytest.MonkeyPatch, fail: bool, done: list[str] | None = None, **entry: Any
) -> tuple[list[str], list[dict[str, Any]], list[dict[str, Any]]]:
    from server.erasure.store import ledger

    order: list[str] = []
    checkpoints: list[dict[str, Any]] = []
    audits: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        checkpoints.append(kw)
        order.append(f"checkpoint:{kw['status']}")

    async def emit(**kw: Any) -> None:
        audits.append(kw)

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any] | None:
        if not done:
            return None
        return {"status": "in_progress", "completed_at": None, "done": set(done)}

    _steps(monkeypatch, order, fail=fail)
    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(replay.audit, "emit", emit)
    asyncio.run(replay.replay(_completed(**entry), "clickhouse", _now()))
    return order, checkpoints, audits


def test_a_clickhouse_replay_is_pending_until_every_step_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON

    order, checkpoints, audits = _clickhouse_replay(monkeypatch, fail=False)
    pending, done = checkpoints
    assert pending["status"] == "failed" and pending["failure_reason"] == REPLAY_PENDING_REASON
    assert done["status"] == "completed" and done["current_step"] == 99
    assert done["completed_at"] == datetime(2026, 1, 2)
    assert order[0] == "checkpoint:failed" and order[-1] == "checkpoint:completed"
    ((audit,),) = [audits]
    assert audit["event_type"] == "erasure.completed" and audit["actor"] == "loom-reconcile"


def test_a_clickhouse_replay_whose_step_fails_stays_pending_and_names_the_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its row stays the pending one, which the recovery worker never resumes, and no
    census runs: the reconcile reports the step and is run again."""
    from server.erasure.app.saga_steps import USER_STEPS, ErasureStepError

    first = next(n for n, _ in USER_STEPS if n not in PG_AUTHORITY_STEPS)
    with pytest.raises(ErasureStepError) as e:
        _clickhouse_replay(monkeypatch, fail=True)
    assert e.value.step == first


@pytest.mark.parametrize(
    "scope_type, scope_value, scope",
    [
        ("user_id", "u", "u"),
        ("namespace", "n", "n"),
        ("namespace_list", '{"namespaces":["a","b"]}', ["a", "b"]),
    ],
)
def test_the_replay_runs_each_step_over_the_scope_its_saga_did(
    monkeypatch: pytest.MonkeyPatch, scope_type: str, scope_value: str, scope: Any
) -> None:
    from server.erasure.app import saga_steps
    from server.erasure.store import mutations

    seen: list[tuple[Any, str]] = []
    recorded: set[datetime] = set()

    def step(name: str) -> Any:
        async def run(org: str, s: Any) -> int:
            seen.append((s, name))
            recorded.add(mutations.recorded())
            return 0

        return run

    async def none(**kw: Any) -> None:
        return None

    steps = saga_steps.USER_STEPS if scope_type == "user_id" else saga_steps.NAMESPACE_STEPS
    attr = "USER_STEPS" if scope_type == "user_id" else "NAMESPACE_STEPS"
    monkeypatch.setattr(saga_steps, attr, tuple((n, step(n)) for n, _ in steps))
    monkeypatch.setattr(replay, "checkpoint", none)

    async def nothing_done(org: str, erasure_id: str, **kw: Any) -> None:
        return None

    from server.erasure.store import ledger

    monkeypatch.setattr(ledger, "trusted_row", nothing_done)
    monkeypatch.setattr(replay.audit, "emit", none)

    async def bump(*a: Any) -> None:
        return None

    from server.core import namespace_write_marks

    monkeypatch.setattr(namespace_write_marks, "bump", bump)
    entry = _completed(scope_type=scope_type, scope_value=scope_value)
    asyncio.run(replay.replay(entry, "clickhouse", _now()))
    assert seen and all(s == scope for s, _ in seen)
    # And at the time its saga did: the code-index purge refuses on work begun before it.
    assert recorded == {entry["requested_at"].replace(tzinfo=UTC)}


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_no_ledger_read_that_resumes_or_requeues_returns_a_pending_replay() -> None:
    """Of a pending replay, an ordinary failed saga and an abandoned one, the recovery
    worker's reads and `still_open` return the ones they act on, never the pending one."""
    from server.erasure.domain.failure_reason import (
        ABANDONED_REASON_PREFIX,
        REPLAY_PENDING_REASON,
        caller_reason,
    )
    from server.erasure.store import ledger

    rows = {
        "00000000-0000-0000-0000-00000000000a": (REPLAY_PENDING_REASON, 1),
        "00000000-0000-0000-0000-00000000000b": ("memory.tombstone: TIMEOUT", 1),
        "00000000-0000-0000-0000-00000000000c": (f"{ABANDONED_REASON_PREFIX}5) exceeded", 5),
    }
    values = ", ".join(
        f"('{id}', 'o', 'user_id', 'u', 'failed', '{reason}', {attempts}, 1, "
        "now() - INTERVAL 1 HOUR)"
        for id, (reason, attempts) in rows.items()
    )
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
        f"failure_reason, attempts, version, last_checkpoint_at) VALUES {values}",
    ]

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            return clickhouse_local.run(setup, sql, params)

    def ids(found: list[Any]) -> list[str]:
        return sorted(str(r["id"])[-1] for r in found)

    reads = {"st": 60, "ma": 5, "bs": 10}
    stuck = ledger.list_stuck_in_progress(
        stale_threshold_seconds=reads["st"],
        max_attempts=reads["ma"],
        batch_size=reads["bs"],
        ch=_CH(),
    )
    exhausted = ledger.list_unabandoned_exhausted(
        stale_threshold_seconds=reads["st"], max_attempts=1, batch_size=reads["bs"], ch=_CH()
    )
    assert ids(asyncio.run(stuck)) == ["b"]
    assert ids(asyncio.run(exhausted)) == ["b"]  # the abandoned one is already terminal
    assert ids(asyncio.run(ledger.still_open(ch=_CH()))) == ["b"]
    # A requester reads the reason whole.
    assert caller_reason(REPLAY_PENDING_REASON) == REPLAY_PENDING_REASON


def test_re_verify_neither_counts_nor_resumes_a_pending_replay(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Its census would count the user's writes made after the erasure, and a resume
    would delete them: `loom reconcile` owns it."""
    import argparse

    from server.cli import hygiene
    from server.erasure.app import saga
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON
    from server.erasure.store import census, ledger
    from server.erasure.store import health as erasure_health

    row = {**_open([]), "failure_reason": REPLAY_PENDING_REASON, "actor": "loom-reconcile"}

    async def failed(**kw: Any) -> list[Any]:
        return [row]

    async def never(*a: Any, **k: Any) -> Any:
        raise AssertionError("re-verify counted or resumed a pending replay")

    monkeypatch.setattr(ledger, "list_failed_requests", failed)
    monkeypatch.setattr(census, "evidence_census", never)
    monkeypatch.setattr(saga, "run_saga", never)

    async def gauges(**kw: Any) -> dict[str, int]:
        return {"orphan_entity_vectors": 0, "orphan_graph_namespaces": 0}

    monkeypatch.setattr(erasure_health, "integrity_counts", gauges)
    args = argparse.Namespace(
        purge=False,
        completed_since=None,
        org="",
        id=[],
        orphan_graph=False,
        resume=True,
        skip_external=False,
    )
    assert asyncio.run(hygiene._re_verify_run(object(), args)) == 1
    assert REPLAY_PENDING_REASON in capsys.readouterr().out


def test_a_replay_skips_the_steps_the_restored_copy_shows_ran(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The saga was still running at the point: a step done before it has its effect in
    the restored copy, and run again it would delete what the user wrote after it."""
    from server.erasure.app.saga_steps import USER_STEPS
    from server.erasure.store import pg_ledger

    ran = [n for n, _ in USER_STEPS if n not in PG_AUTHORITY_STEPS | CH_AUTHORITY_STEPS]
    done = ran[:3]
    order, checkpoints, _ = _clickhouse_replay(monkeypatch, fail=False, done=done)
    assert checkpoints[0]["steps_completed"] == sorted(done)  # kept for a run again
    assert [n for n in order if n in ran] == ran[3:]

    order = []

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete"}

    async def complete(*a: Any) -> None:
        return None

    _steps(monkeypatch, order)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    asyncio.run(replay.replay(_completed(), "postgres", _now()))
    assert set(order) - {"bump"} == (replay.PG_STEPS & _names(USER_STEPS)) - {"pg_memory.delete"}


def test_a_postgres_step_is_marked_in_the_transaction_it_commits() -> None:
    """`_mark_step` writes on the step's own connection, under the running saga and
    step; outside a saga it writes nothing."""
    from server.erasure.store import mutations, steps_pg

    class _Conn:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple[Any, ...]]] = []

        async def execute(self, sql: str, *args: Any) -> str:
            self.calls.append((sql, args))
            return "UPDATE 1"

    conn = _Conn()
    asyncio.run(steps_pg._mark_step(conn, "o"))
    assert conn.calls == []
    saga = "00000000-0000-0000-0000-000000000001"
    with mutations.saga_scope(saga), mutations.step_scope("pg_memory.delete"):
        asyncio.run(steps_pg._mark_step(conn, "o"))
    ((sql, args),) = conn.calls
    assert "array_append(pg_steps" in sql
    assert args[0] == "o" and str(args[1]) == saga and args[2] == "pg_memory.delete"


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_erasure_completed_in_the_points_second_is_replayed() -> None:
    """`completed_at` keeps whole seconds: one stored at the point's second completed at
    or after it as often as before."""
    from server.erasure.store import ledger

    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
        "completed_at, version) VALUES ('00000000-0000-0000-0000-00000000000a', 'o', "
        "'user_id', 'u', 'completed', '2026-01-02 12:00:00', 1), "
        "('00000000-0000-0000-0000-00000000000b', 'o', 'user_id', 'u', 'completed', "
        "'2026-01-02 11:59:59', 1)",
    ]

    class _CH:
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> list[Any]:
            return clickhouse_local.run(setup, sql, params)

    point = datetime(2026, 1, 2, 12, 0, 0, 500_000, tzinfo=UTC)
    rows = asyncio.run(ledger.completed_since(point, ch=_CH()))
    assert [str(r["id"])[-1] for r in rows] == ["a"]


@pytest.mark.parametrize("restored", ["clickhouse", "postgres"])
def test_a_requeue_keeps_the_postgres_steps_the_authority_records(
    monkeypatch: pytest.MonkeyPatch, restored: str
) -> None:
    """After a ClickHouse restore the live Postgres holds what its committed steps did;
    after a Postgres restore the copy's marks say which committed before the point, a
    mark landing before ClickHouse's checkpoint names its step."""
    from server.erasure.store import pg_ledger

    written: list[dict[str, Any]] = []

    async def checkpoint(**kw: Any) -> None:
        written.append(kw)

    async def record(row: Any) -> None:
        return None

    async def marked(org: str, erasure_id: str) -> set[str]:
        return {"pg_memory.delete", "pg_knowledge.delete"}

    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "pg_steps", marked)
    entry = {**_open(["pg_memory.delete"]), "pg_steps": ["pg_memory.delete"]}
    asyncio.run(replay.requeue(entry, restored, _now()))  # type: ignore[arg-type]
    (ck,) = written
    if restored == "clickhouse":
        assert ck["steps_completed"] == ["pg_memory.delete"]
    else:  # marked in the copy, though ClickHouse's checkpoint had not named it yet
        assert ck["steps_completed"] == ["pg_knowledge.delete", "pg_memory.delete"]


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_erasures_stopped_since_the_point_are_those_abandoned_since_and_any_pending() -> None:
    """Fails when the copy after a Postgres restore leaves out an erasure no reconcile
    runs whose captures may have run after the point: one abandoned since the point, or
    one a replay left pending, whose row is written before the steps it runs. One
    abandoned before the point captured before it; a completed, failed or running one is
    listed with the erasures run again or requeued."""
    from server.erasure.domain.failure_reason import (
        ABANDONED_REASON_PREFIX,
        REPLAY_PENDING_REASON,
    )
    from server.erasure.store import ledger

    before, after = "2026-01-02 11:00:00", "2026-01-02 13:00:00"
    abandoned = f"{ABANDONED_REASON_PREFIX}5) exceeded"
    rows = {
        "abandoned after": ("failed", abandoned, after),
        "abandoned before": ("failed", abandoned, before),
        "pending before": ("failed", REPLAY_PENDING_REASON, before),
        "failed after": ("failed", "a step failed", after),
        "completed after": ("completed", "", after),
        "running after": ("in_progress", "", after),
    }
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        *(
            "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
            f"failure_reason, last_checkpoint_at, version) VALUES (generateUUIDv4(), 'o', "
            f"'namespace', '{value}', '{status}', '{reason}', '{at}', 1)"
            for value, (status, reason, at) in rows.items()
        ),
    ]
    point = datetime(2026, 1, 2, 12, 0, 0, 500_000, tzinfo=UTC)
    stopped = asyncio.run(ledger.stopped_since(point, ch=clickhouse_local.LocalCH(*setup)))
    assert sorted(r["scope_value"] for r in stopped) == ["abandoned after", "pending before"]


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_restored_ledger_is_trusted_only_before_the_point_or_from_the_reconcile() -> None:
    """A `BACKUP` copies its tables one after another from its start: a row checkpointed
    after it may be restored without its deletes in a table copied earlier. A step a
    census reopened is not done."""
    from server.erasure.domain.failure_reason import ABANDONED_REASON_PREFIX

    def row(
        k: str,
        version: int,
        status: str,
        at: str,
        *,
        actor: str = "human:r",
        reason: str = "",
        steps: str = "[]",
        residue: str = "",
    ) -> str:
        return (
            f"('00000000-0000-0000-0000-00000000000{k}', 'o', 'user_id', 'u', '{status}', "
            f"'{reason}', '{at}', {steps}, '{residue}', '{actor}', {version}, '{at}')"
        )  # fmt: skip

    before, after = "2026-01-02 11:00:00", "2026-01-02 13:00:00"
    rows = [
        # a: running before the point, completed after it by the saga: not trusted.
        row("a", 1, "in_progress", before, steps="['memory.retire', 'agent_events.scrub']",
            residue='{"loom.memory": 2}'),
        row("a", 2, "completed", after),
        # b: completed by a run of the reconcile, after the point: trusted.
        row("b", 1, "completed", after, actor="loom-reconcile"),
        # c: abandoned before the point.
        row("c", 1, "failed", before, reason=f"{ABANDONED_REASON_PREFIX}5) exceeded"),
        # d: only after the point.
        row("d", 1, "completed", after),
        # e: a saga a reconcile requeued, which the recovery worker completed after the
        # point: its rows name the worker, and are not trusted.
        row("e", 1, "completed", after, actor="erasure-recovery-worker"),
    ]  # fmt: skip
    # One insert per row, merges stopped: each checkpoint is its own row, as the saga
    # writes them, until a merge keeps only the latest.
    setup = [
        clickhouse_local.ddl("erasure_requests"),
        "SYSTEM STOP MERGES loom.erasure_requests",
        *(
            "INSERT INTO loom.erasure_requests (id, org, scope_type, scope_value, status, "
            "failure_reason, completed_at, steps_completed, residue, actor, version, "
            f"last_checkpoint_at) VALUES {r}"
            for r in rows
        ),
    ]

    class _CH:
        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            got = clickhouse_local.run(setup, sql, params)
            return got[0] if got else None

    def trusted(k: str) -> Any:
        # The real read: the autouse fixture stubs `ledger.trusted_row`.
        return asyncio.run(
            _trusted_row(
                "o",
                f"00000000-0000-0000-0000-00000000000{k}",
                before=datetime(2026, 1, 2, 12, 0, 0, 500_000),
                actor="loom-reconcile",
                ch=_CH(),
            )
        )

    a = trusted("a")
    assert a["status"] == "in_progress"
    assert a["done"] == {"agent_events.scrub"}  # the residue's owner runs again
    assert trusted("b")["status"] == "completed"
    assert trusted("c")["status"] == "abandoned"
    assert trusted("d") is None
    assert trusted("e") is None


def test_a_resumed_saga_registers_its_ledger_row_and_unmarks_what_its_census_reopens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json

    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    calls: list[Any] = []

    async def noop(*a: Any, **k: Any) -> None:
        return None

    async def record(row: Any) -> None:
        calls.append(("record", str(row["id"])))

    async def unmark(org: str, erasure_id: str, steps: Any) -> None:
        calls.append(("unmark", list(steps)))

    async def user_saga(
        org: str, user_id: str, *, completed: Any, row: Any, verify: Any
    ) -> list[Any]:
        calls.append(("steps", completed & {"pg_memory.delete", "memory.refusals.delivered"}))
        verify.update({"per_table": {}, "count": 0, "verified_at": datetime(2026, 1, 1)})
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "verify_deployment", noop)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "unmark_steps", unmark)
    monkeypatch.setattr(pg_ledger, "complete", noop)
    monkeypatch.setattr(saga, "_saga_user_id", user_saga)
    monkeypatch.setattr(saga, "checkpoint", noop)
    monkeypatch.setattr(saga.audit, "emit", noop)
    erasure_id = "00000000-0000-0000-0000-000000000001"
    asyncio.run(
        saga.run_saga(
            input=ErasureRequestInput(
                org="o", scope_type="user_id", scope_value="u", requester="r"
            ),
            row={"id": erasure_id, "org": "o", "actor": "human:r"},  # type: ignore[typeddict-item]
            erasure_id=erasure_id,
            requested_at=datetime(2026, 1, 1),
            previously_completed={"pg_memory.delete", "memory.refusals.delivered"},
            residue=json.dumps({"pg:loom.memory_current": 1}),
        )
    )
    # The capture after `pg_memory.delete`'s wait runs again with it.
    assert calls == [("record", erasure_id), ("unmark", ["pg_memory.delete"]), ("steps", set())]


@pytest.mark.parametrize("ended", ["completed", "abandoned"])
def test_a_requeue_marks_the_ledger_row_of_an_erasure_the_restored_row_ended(
    monkeypatch: pytest.MonkeyPatch, ended: str
) -> None:
    """The Postgres ledger missed how the erasure ended (`saga._complete_ledger_row`,
    `recovery._abandon`): the restored ClickHouse row says so, and it is not run again."""
    from server.erasure.store import ledger, pg_ledger

    marked: list[Any] = []

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any]:
        return {"status": ended, "completed_at": datetime(2026, 1, 2), "done": set()}

    def mark(name: str) -> Any:
        async def run(org: str, erasure_id: str, at: datetime) -> None:
            marked.append((name, at))

        return run

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("requeued an erasure that ended")

    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(pg_ledger, "complete", mark("completed"))
    monkeypatch.setattr(pg_ledger, "abandon", mark("abandoned"))
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    asyncio.run(replay.requeue(_open([]), "clickhouse", _now()))  # type: ignore[arg-type]
    assert marked == [(ended, datetime(2026, 1, 2))]


def test_a_clickhouse_restore_names_each_knowledge_namespace_to_rechunk(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A document's chunks live in ClickHouse alone, so those of a held head are gone."""
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def held(*a: Any) -> int:
        return 2

    async def zero(*a: Any) -> int:
        return 0

    async def published() -> int:
        return 2

    async def sources() -> list[dict[str, Any]]:
        many = [{"org": "o", "namespace": "big", "source_uri": f"kb://{i}"} for i in range(21)]
        odd = {"org": "o", "namespace": "docs", "source_uri": "https://h/d?id=1&rev=2 x"}
        return [{"org": "o", "namespace": "docs", "source_uri": "kb://a"}, odd, *many]

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "hold", held)
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(restore_reconcile, "publish_held", published)
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "held_sources", sources)
    since: list[datetime] = []

    async def lost(after: datetime) -> list[dict[str, Any]]:
        since.append(after)
        return [{"org": "o", "namespace": "docs", "source_uri": "kb://sales.xlsx"}]

    monkeypatch.setattr(knowledge_reconcile, "dataset_sources_lost", lost)
    point = _now()
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", point, apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 0
    out = capsys.readouterr().out
    # A dataset whose catalog row was written after the point may miss rows until an ingest.
    assert since == [point - cli_restore.margin()]
    assert "to ingest again (its datasets may miss rows): org o, namespace docs" in out
    assert "source_uri kb://sales.xlsx" in out
    # A few sources one by one; a namespace with many, whole, saying so.
    assert "loom rechunk --org o --namespace docs --source-uri kb://a --apply" in out
    # Quoted for the shell the operator pastes it into.
    assert "--source-uri 'https://h/d?id=1&rev=2 x' --apply" in out
    assert "loom rechunk --org o --namespace big --apply  (21 sources;" in out


def test_an_unread_code_registry_refuses_before_any_write(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], _registry_read: list[bool]
) -> None:
    from server.code.app.index.repo_registry import REGISTRY_UNREAD_MESSAGE
    from server.memory.app import restore_reconcile

    async def none(*a: Any) -> list[Any]:
        return []

    async def no_write(*a: Any, **k: Any) -> Any:
        raise AssertionError("wrote before the registry was read")

    monkeypatch.setattr(replay, "completed_since", none)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", none)
    monkeypatch.setattr(restore_reconcile, "hold", no_write)
    _registry_read[0] = False
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 2
    assert capsys.readouterr().err == f"loom reconcile: refused: {REGISTRY_UNREAD_MESSAGE}\n"


def test_erasures_are_read_from_the_point_and_revisions_from_before_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An erasure completed before the point is in the restored store: running it again
    would delete what the user wrote after it. Revisions and redactions are read from a
    margin earlier."""
    from server.memory.app import restore_reconcile

    seen: dict[str, datetime] = {}

    async def erasures(restored: str, after: datetime) -> list[Any]:
        seen["erasures"] = after
        return []

    async def redactions(restored: str, after: datetime) -> list[Any]:
        seen["redactions"] = after
        return []

    async def none(*a: Any) -> list[Any]:
        return []

    monkeypatch.setattr(replay, "completed_since", erasures)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    point = _now()
    assert (
        asyncio.run(cli_restore.reconcile("postgres", point, apply=False, ch=_CH(), steps=[])) == 0
    )
    assert seen["erasures"] == point
    assert seen["redactions"] == point - cli_restore.margin()


def test_a_failed_entry_does_not_stop_the_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """What `hold` held is published, and the redactions run, whatever an erasure did."""
    from server.memory.app import restore_reconcile

    order: list[str] = []

    async def completed_since(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"id": "e1", "org": "o", "scope_type": "user_id", "scope_value": "u"}]

    async def none(*a: Any) -> list[Any]:
        return []

    async def boom(entry: Any, restored: str, point: datetime) -> str:
        raise RuntimeError("the erasure failed")

    async def held(*a: Any) -> int:
        order.append("held")
        return 0

    async def zero(ch: Any) -> int:
        return 0

    async def publish() -> int:
        order.append("publish")
        return 0

    async def redactions(restored: str, after: datetime) -> list[dict[str, Any]]:
        return [{"memory_id": "m", "version": 1}]

    async def redact(entry: Any, restored: str) -> str:
        order.append("redact")
        return "redacted"

    monkeypatch.setattr(replay, "completed_since", completed_since)
    monkeypatch.setattr(replay, "still_open", none)
    monkeypatch.setattr(replay, "replay", boom)
    monkeypatch.setattr(restore_reconcile, "hold", held)
    monkeypatch.setattr(restore_reconcile, "hold_heads_behind", zero)
    monkeypatch.setattr(knowledge_reconcile, "hold_documents_behind", zero)
    monkeypatch.setattr(restore_reconcile, "publish_held", publish)
    monkeypatch.setattr(knowledge_reconcile, "hold", _zero_knowledge)
    monkeypatch.setattr(knowledge_reconcile, "publish_held", _zero_knowledge)
    monkeypatch.setattr(restore_reconcile, "redactions_lost_by", redactions)
    monkeypatch.setattr(restore_reconcile, "replay_redaction", redact)
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=True, ch=_CH(), steps=[])
    )
    assert rc == 1
    assert order == ["held", "publish", "redact"]


def test_the_recovery_pass_keeps_the_postgres_ledger_and_marks_an_abandonment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each pass copies ClickHouse's ledger in and sweeps old rows, counting both, and a
    failure there is noted without stopping the pass; an abandoned saga's row is marked
    abandoned, so a reconcile never runs it again."""
    from server.core import pg
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger
    from server.erasure.workers import recovery

    calls: list[Any] = []

    async def copied(limit: int) -> int:
        return 3

    async def swept(limit: int) -> int:
        return 1

    async def noop(*a: Any, **k: Any) -> None:
        return None

    async def abandon(org: str, erasure_id: str, at: datetime) -> None:
        calls.append(("abandon", org, erasure_id))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "backfill", copied)
    monkeypatch.setattr(pg_ledger, "sweep", swept)
    monkeypatch.setattr(pg_ledger, "abandon", abandon)
    monkeypatch.setattr(recovery.audit, "emit", noop)
    monkeypatch.setattr(saga, "checkpoint", noop)
    result, cfg = recovery.RecoveryResult(), recovery.RecoveryConfig()
    asyncio.run(recovery._keep_pg_ledger(result, cfg))
    assert (result.ledger_copied, result.ledger_swept) == (3, 1)

    async def down(limit: int) -> int:
        raise ConnectionError("the authority is unreachable")

    noted: list[str] = []
    monkeypatch.setattr(pg_ledger, "backfill", down)
    monkeypatch.setattr(recovery.pass_context, "note_failure", lambda e, what: noted.append(what))
    asyncio.run(recovery._keep_pg_ledger(recovery.RecoveryResult(), cfg))
    assert noted == ["erasure.ledger"]

    row = {
        **_open(["memory.tombstone"]),
        "actor": "human:r",
        "requester": "r",
        "urgency": "normal",
        "failure_reason": "",
    }
    asyncio.run(
        recovery._abandon(
            row=row,  # type: ignore[arg-type]
            cfg=cfg,
            result=result,
            attempts=5,
            last_error="",
            completed={"memory.tombstone"},
            verify={},
        )
    )
    assert calls == [("abandon", "o", row["id"])]

    async def ledger_down(*a: Any) -> None:
        raise ConnectionError("the authority is unreachable")

    noted.clear()
    monkeypatch.setattr(pg_ledger, "abandon", ledger_down)
    asyncio.run(
        recovery._abandon(
            row=row,  # type: ignore[arg-type]
            cfg=cfg,
            result=result,
            attempts=5,
            last_error="",
            completed={"memory.tombstone"},
            verify={},
        )
    )
    assert noted == ["erasure.ledger"]  # noted; the next pass's `backfill` copies it


def test_a_request_whose_first_checkpoint_fails_closes_its_ledger_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its caller is told it failed: left open, a reconcile after a ClickHouse restore
    would find it and run it; marked ended, a saga that resumes it could never close it."""
    from server.core import pg
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import saga
    from server.erasure.store import pg_ledger

    calls: list[str] = []

    async def record(row: Any) -> None:
        calls.append("record")

    async def forget(org: str, erasure_id: str) -> None:
        calls.append("forget")

    async def checkpoint(**kw: Any) -> None:
        raise ConnectionError("ClickHouse refused the insert")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "forget", forget)
    monkeypatch.setattr(saga, "checkpoint", checkpoint)
    with pytest.raises(ConnectionError):
        asyncio.run(
            saga.begin_erasure(
                ErasureRequestInput(org="o", scope_type="user_id", scope_value="u", requester="r")
            )
        )
    # Deleted, not ended: the insert may have landed, and a resumed saga records the row
    # again (`run_saga`), which its completion then closes.
    assert calls == ["record", "forget"]


def test_a_replay_runs_nothing_for_an_erasure_the_restored_row_completed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every step ran before the point, or an earlier run of the reconcile replayed it:
    no pending row, no steps, no second audit row."""
    from server.erasure.store import ledger

    async def restored(org: str, erasure_id: str, **kw: Any) -> dict[str, Any]:
        return {"status": "completed", "completed_at": datetime(2026, 1, 2), "done": set()}

    async def nothing(**kw: Any) -> None:
        raise AssertionError("replayed an erasure the restored row completed")

    monkeypatch.setattr(ledger, "trusted_row", restored)
    monkeypatch.setattr(replay, "checkpoint", nothing)
    monkeypatch.setattr(replay.audit, "emit", nothing)
    assert asyncio.run(replay.replay(_completed(), "clickhouse", _now())) == "completed"  # type: ignore[arg-type]


def test_the_ledger_sweep_runs_after_a_copy_that_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import pg
    from server.erasure.store import pg_ledger
    from server.erasure.workers import recovery

    async def down(limit: int) -> int:
        raise ConnectionError("ClickHouse is unreachable")

    async def swept(limit: int) -> int:
        return 4

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "backfill", down)
    monkeypatch.setattr(pg_ledger, "sweep", swept)
    monkeypatch.setattr(recovery.pass_context, "note_failure", lambda e, what: None)
    result = recovery.RecoveryResult()
    asyncio.run(recovery._keep_pg_ledger(result, recovery.RecoveryConfig()))
    assert result.ledger_swept == 4


def test_heads_that_hold_leaves_out_are_not_counted_and_are_warned_of(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A head ClickHouse lacks whose revision `hold` leaves out (erased meanwhile) is not
    counted as held, and reconcile warns of it."""
    from server.memory.app import restore_reconcile

    heads = [
        {"org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "-",
         "memory_key": k, "version": 1, "seq": i, "memory_type": "semantic", "sensitivity": ""}
        for i, k in enumerate(("k1", "k2"), start=1)
    ]  # fmt: skip
    pages = [heads, []]

    async def page(after: Any, limit: int) -> list[dict[str, Any]]:
        return pages.pop(0)

    async def hold(seqs: Any, targets: Any) -> int:
        return len(seqs) - 1  # one revision erased meanwhile

    class _Empty:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return []

    monkeypatch.setattr(pg_memory, "head_page", page)
    monkeypatch.setattr(pg_memory, "hold", hold)
    with caplog.at_level(logging.WARNING, logger=restore_reconcile.__name__):
        assert asyncio.run(restore_reconcile.hold_heads_behind(_Empty())) == 1
    assert "heads ClickHouse lacks or holds older that cannot be sent again" in caplog.text
    assert caplog.text.rstrip().endswith(": 1")


def test_the_heads_clickhouse_lacks_or_holds_older_are_held_page_by_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Memory and knowledge alike: a head ClickHouse holds at an older version, or not at
    all, is held; one it holds at the same version is not; the next page starts after
    the last key of the one before."""
    from server.knowledge.store import pg_documents
    from server.memory.app import restore_reconcile
    from server.memory.store.rows import identity_key

    def head(key: str, version: int) -> dict[str, Any]:
        return {
            "org": "o", "namespace": "n", "agent": "a", "user_id": "u", "session_id": "-",
            "memory_key": key, "version": version, "seq": version, "memory_type": "semantic",
            "sensitivity": "",
        }  # fmt: skip

    pages = [[head("k1", 2), head("k2", 3)], [head("k3", 4)], []]
    afters: list[Any] = []

    async def page(after: Any, limit: int) -> list[dict[str, Any]]:
        afters.append(after)
        return pages[len(afters) - 1]

    held: list[Any] = []

    async def hold(seqs: Any, targets: Any) -> int:
        held.extend(zip(seqs, targets, strict=True))
        return len(seqs)

    class _Published:
        """ClickHouse holds k1 at the same version, k2 at an older one, k3 not at all."""

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            got = {"k1": 2, "k2": 1}
            return [
                {**dict(zip(("org", "namespace", "agent", "user_id", "session_id", "memory_key"), k, strict=True)), "v": got[k[5]]}
                for k in params["keys"]
                if k[5] in got
            ]  # fmt: skip

    monkeypatch.setattr(pg_memory, "head_page", page)
    monkeypatch.setattr(pg_memory, "hold", hold)
    assert asyncio.run(restore_reconcile.hold_heads_behind(_Published(), page=2)) == 2
    assert [s for s, _ in held] == [("o", "n", 3), ("o", "n", 4)]
    assert all(t == pg_memory.republish_targets(head("k", 1), is_head=True) for _, t in held)
    assert afters == [None, identity_key(head("k2", 3)), identity_key(head("k3", 4))]

    docs = [[{"org": "o", "namespace": "n", "source_uri": u, "version": v}
             for u, v in (("kb://a", 2), ("kb://b", 3))], []]  # fmt: skip
    doc_afters: list[Any] = []

    async def doc_page(after: Any, limit: int) -> list[dict[str, Any]]:
        doc_afters.append(after)
        return docs[len(doc_afters) - 1]

    held_docs: list[Any] = []

    async def hold_heads(keys: Any) -> int:
        held_docs.extend(keys)
        return len(keys)

    class _Documents:
        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            return [{"org": "o", "namespace": "n", "source_uri": "kb://a", "v": 2}]

    monkeypatch.setattr(pg_documents, "head_page", doc_page)
    monkeypatch.setattr(pg_documents, "hold_heads", hold_heads)
    assert asyncio.run(knowledge_reconcile.hold_documents_behind(_Documents(), page=2)) == 1
    assert held_docs == [("o", "n", "kb://b")]
    assert doc_afters == [None, ("o", "n", "kb://b")]


def test_a_replay_s_audit_row_names_no_mirror_of_its_list_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mirror = "acl-0123456789abcdef01234567"
    scope = json.dumps({"namespaces": ["A", mirror]})
    _, _, audits = _clickhouse_replay(
        monkeypatch, fail=False, scope_type="namespace_list", scope_value=scope
    )
    [audit] = audits
    assert json.loads(audit["subject"]["scope_value"])["namespaces"] == ["A"]


@pytest.mark.parametrize("source", ["entry", "current", "trusted"])
@pytest.mark.parametrize("action", ["replay", "requeue"])
def test_a_restore_preserves_privacy_even_when_it_returns_before_running_steps(
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    action: str,
) -> None:
    from server.core import pg
    from server.erasure.store import ledger, pg_ledger

    order: list[str] = []

    async def current(*a: Any, **kw: Any) -> bool:
        return source == "current"

    async def trusted(*a: Any, **kw: Any) -> Any:
        return {
            "status": "completed",
            "completed_at": _now(),
            "done": set(),
            "mirror_marked": source == "trusted",
        }

    async def promote(*a: Any, **kw: Any) -> None:
        order.append("ch-mark")

    async def record(row: Any) -> None:
        assert row["mirror_marked"]
        order.append("pg-mark")

    async def complete(*a: Any, **kw: Any) -> None:
        order.append("ended")

    async def no_checkpoint(**kw: Any) -> None:
        raise AssertionError("a completed receipt was replaced")

    monkeypatch.setattr(ledger, "mirror_mark", current)
    monkeypatch.setattr(ledger, "trusted_row", trusted)
    monkeypatch.setattr(ledger, "promote_mirror_mark", promote)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(pg_ledger, "complete", complete)
    monkeypatch.setattr(replay, "checkpoint", no_checkpoint)
    entry = _completed(mirror_marked=source == "entry")
    asyncio.run(getattr(replay, action)(entry, "clickhouse", _now()))
    assert order[:2] == ["pg-mark", "ch-mark"]
    assert order == ["pg-mark", "ch-mark"] + (["ended"] if action == "requeue" else [])


def test_a_replay_discovering_a_mirror_keeps_its_pending_fence_until_it_finishes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.erasure.domain.failure_reason import REPLAY_PENDING_REASON
    from server.erasure.store import ledger, pg_ledger
    from server.knowledge.app import mirrors

    order, checkpoints, _ = _clickhouse_replay(monkeypatch, fail=False)
    order.clear()
    checkpoints.clear()
    marks: list[str] = []

    async def found(*a: Any, **kw: Any) -> dict[str, str]:
        return {"acl-" + "a" * 24: "team"}

    async def record(row: Any) -> None:
        assert row["mirror_marked"]
        marks.append("pg")

    async def promote(*a: Any, **kw: Any) -> None:
        assert len(checkpoints) == 1
        assert checkpoints[0]["failure_reason"] == REPLAY_PENDING_REASON
        marks.append("ch")

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_ledger, "record", record)
    monkeypatch.setattr(ledger, "promote_mirror_mark", promote)
    monkeypatch.setattr(mirrors, "mirrors_of", found)
    entry = _completed(scope_type="namespace", scope_value="team")
    asyncio.run(replay.replay(entry, "clickhouse", _now()))
    assert marks == ["pg", "ch"]
    assert checkpoints[-1]["row"]["mirror_marked"]
    assert order[-1] == "checkpoint:completed"


_SESSION = json.dumps({"namespace": "n", "session_id": "s1"}, sort_keys=True)


def test_session_saga_replayed_after_clickhouse_restore(monkeypatch: pytest.MonkeyPatch) -> None:
    """A ClickHouse restore replays a session delete: each of its steps over the session,
    and the completed row names them all."""
    from server.erasure.app import saga_steps
    from server.erasure.app.saga_steps import SESSION_STEPS
    from server.erasure.store import ledger

    assert replay._replayed("session", "clickhouse") == list(SESSION_STEPS)
    seen: list[tuple[str, tuple[str, ...]]] = []
    checkpoints: list[dict[str, Any]] = []

    def step(name: str) -> Any:
        async def run(*args: str) -> int:
            seen.append((name, args))
            return 0

        return run

    async def checkpoint(**kw: Any) -> None:
        checkpoints.append(kw)

    async def none(*a: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr(saga_steps, "SESSION_STEPS", tuple((n, step(n)) for n, _ in SESSION_STEPS))
    monkeypatch.setattr(replay, "checkpoint", checkpoint)
    monkeypatch.setattr(ledger, "trusted_row", none)
    monkeypatch.setattr(replay.audit, "emit", none)
    entry = _completed(scope_type="session", scope_value=_SESSION, purge=True)
    assert asyncio.run(replay.replay(entry, "clickhouse", _now())) == "completed"
    names = [n for n, _ in SESSION_STEPS]
    assert seen == [(n, ("o", "n", "s1")) for n in names]
    assert checkpoints[-1]["steps_completed"] == sorted(names)


def test_session_replay_runs_nothing_after_postgres_restore() -> None:
    """A session's raw turns are only in ClickHouse: a Postgres restore undid none of them."""
    assert replay._replayed("session", "postgres") == []


# -- the shared copies' projection follows their heads -------------------------------------


class _SharedCH:
    """loom.shared of one namespace ("o", "ns") at `projected` versions by key, with a
    partition key when `partitioned`: records each statement, and counts one row for every
    delete it is asked to count."""

    def __init__(self, projected: dict[str, int], *, partitioned: bool = False) -> None:
        self.projected, self.partitioned = projected, partitioned
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.sent.append((sql, dict(params or {})))
        if "SELECT DISTINCT org, namespace FROM loom.shared" in sql:
            return [{"org": "o", "namespace": "ns"}] if self.projected else []
        if "FROM loom.shared FINAL" in sql:
            keys = sorted(k for k in self.projected if k > params["after"])[: params["n"]]
            return [{"memory_key": k, "version": self.projected[k]} for k in keys]
        if "system.parts" in sql:
            return [] if params["after"] else [{"partition_id": "p1"}, {"partition_id": "p2"}]
        if "system.columns" in sql:
            return [
                {"name": name, "type": "String", "default_kind": kind}
                | {"default_expression": "", "compression_codec": ""}
                for name, kind in (("org", ""), ("memory_key", ""), ("digest", "MATERIALIZED"))
            ]
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any] | None:
        self.sent.append((sql, dict(params or {})))
        if "partition_key" in sql:
            return {"partition_key": "(org, namespace)" if self.partitioned else ""}
        if "SHOW CREATE TABLE" in sql:
            return {
                "statement": "CREATE TABLE loom.shared\n(\n    `org` String\n)\n"
                "ENGINE = ReplacingMergeTree(version)\nPARTITION BY (org, namespace)\n"
                "ORDER BY (org, namespace, memory_key)"
            }
        if "dependencies_table" in sql:
            return {"dependencies_table": ["shared_versions_mv"]}
        return {"n": 1}

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.sent.append((sql, dict(params or {})))

    def deletes(self) -> list[tuple[str, dict[str, Any]]]:
        return [(sql.split()[2], p) for sql, p in self.sent if sql.startswith("DELETE FROM")]


@pytest.fixture
def shared_heads(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The heads of ("o", "ns") a case sets (`heads`, the version-only ones also in
    `version_only`), and the keys whose jobs the step enqueued (`enqueued`), each enqueue in
    a transaction of its own."""
    from server.core import pg
    from server.memory.store import pg_shared

    state: dict[str, Any] = {"heads": {}, "version_only": set(), "enqueued": [], "order": []}

    async def head_namespaces() -> set[tuple[str, str]]:
        state["order"].append("heads read")
        return {("o", "ns")} if state["heads"] else set()

    async def head_page(org: str, ns: str, after: str, limit: int) -> list[pg_shared.Head]:
        keys = sorted(k for k in state["heads"] if k > after)[:limit]
        return [pg_shared.Head(k, state["heads"][k], k in state["version_only"]) for k in keys]

    async def enqueue_head_jobs(conn: Any, org: str, keys: list[tuple[str, str]]) -> int:
        assert conn == "conn"
        state["enqueued"].append(list(keys))
        return len(keys)

    @contextlib.asynccontextmanager
    async def transaction(*a: Any, **k: Any) -> AsyncIterator[str]:
        yield "conn"

    monkeypatch.setattr(pg_shared, "head_namespaces", head_namespaces)
    monkeypatch.setattr(pg_shared, "head_page", head_page)
    monkeypatch.setattr(pg_shared, "enqueue_head_jobs", enqueue_head_jobs)
    monkeypatch.setattr(pg, "transaction", transaction)
    return state


def _follow(ch: _SharedCH, restored: str = "clickhouse", **kw: Any) -> tuple[int, int]:
    from server.memory.app import restore_reconcile

    return asyncio.run(restore_reconcile.shared_follow_heads(ch, restored, **kw))  # type: ignore[arg-type]


def test_a_head_clickhouse_lacks_is_republished_and_a_headless_copy_deleted(
    shared_heads: dict[str, Any],
) -> None:
    """After a ClickHouse restore: `a` lost its commit, `b` is current, `c` is a copy an
    erasure removed after the point, which the backup brought back."""
    shared_heads["heads"] = {"a": 5, "b": 3}
    ch = _SharedCH({"a": 4, "b": 3, "c": 2})
    assert _follow(ch) == (1, 2)
    assert shared_heads["enqueued"] == [[("ns", "a")]]
    deletes = ch.deletes()
    assert [table for table, _ in deletes] == ["loom.shared", "loom.memory_embeddings"]
    for _, params in deletes:
        assert (params["above_keys"], params["above_versions"]) == (["a"], [5])
        assert params["gone"] == ["c"]


def test_after_a_postgres_restore_rows_above_the_head_are_deleted_and_it_republished(
    shared_heads: dict[str, Any],
) -> None:
    shared_heads["heads"] = {"a": 5}
    ch = _SharedCH({"a": 9})
    _follow(ch, "postgres")
    assert shared_heads["enqueued"] == [[("ns", "a")]]
    (_, params), _ = ch.deletes()
    assert (params["above_keys"], params["above_versions"], params["gone"]) == (["a"], [5], [])
    # A Postgres restore leaves loom.shared's layout alone.
    assert not any("system.tables" in sql for sql, _ in ch.sent)


def test_a_page_of_many_differing_keys_sends_one_delete_a_table(
    shared_heads: dict[str, Any],
) -> None:
    keys = [f"k{i:04}" for i in range(1000)]
    shared_heads["heads"] = dict.fromkeys(keys, 7)
    ch = _SharedCH(dict.fromkeys(keys, 6))
    assert _follow(ch, page=1000) == (1000, 2)
    deletes = ch.deletes()
    assert [table for table, _ in deletes] == ["loom.shared", "loom.memory_embeddings"]
    assert all(len(p["above_keys"]) == 1000 and p["gone"] == [] for _, p in deletes)
    assert [len(keys) for keys in shared_heads["enqueued"]] == [1000]


def test_a_page_of_long_keys_deletes_in_statements_each_within_one_bound_field(
    shared_heads: dict[str, Any],
) -> None:
    """ClickHouse refuses a bound field past `http_max_field_value_size`: a page whose keys
    do not fit one is cut, each key in one statement a table, with its version."""
    from clickhouse_connect.driver.binding import format_bind_value

    from server.core.ch_params import FIELD_BYTES

    keys = [f"k{i:04}-" + "x" * 200 for i in range(1000)]
    shared_heads["heads"] = dict.fromkeys(keys[:500], 7)
    ch = _SharedCH(dict.fromkeys(keys, 6))
    enqueued, deleted = _follow(ch, page=1000)
    assert enqueued == 500 and deleted == len(ch.deletes())
    shared = [p for table, p in ch.deletes() if table == "loom.shared"]
    assert len(shared) > 1
    assert sorted(k for p in shared for k in p["above_keys"]) == keys[:500]
    assert sorted(k for p in shared for k in p["gone"]) == keys[500:]
    for p in shared:
        assert p["above_versions"] == [7] * len(p["above_keys"])
        for values in (p["gone"], p["above_keys"], p["above_versions"]):
            assert len(format_bind_value(values).encode()) <= FIELD_BYTES


def test_a_version_only_head_with_no_projection_row_matches_it(
    shared_heads: dict[str, Any],
) -> None:
    """A no-publish demote leaves no loom.shared row: its head is not published again on
    every run. A projection row below it still is, so the job deletes it."""
    shared_heads["heads"] = {"demoted": 9, "below": 9}
    shared_heads["version_only"] = {"demoted", "below"}
    ch = _SharedCH({"below": 8})
    enqueued, _ = _follow(ch)
    assert enqueued == 1 and shared_heads["enqueued"] == [[("ns", "below")]]
    assert all(p["above_keys"] == ["below"] and p["gone"] == [] for _, p in ch.deletes())


def test_a_page_with_nothing_to_delete_sends_no_delete(shared_heads: dict[str, Any]) -> None:
    shared_heads["heads"] = {"a": 5, "b": 3}
    ch = _SharedCH({"a": 5, "b": 3})
    assert _follow(ch) == (0, 0)
    assert ch.deletes() == [] and not any("count()" in sql for sql, _ in ch.sent)
    assert shared_heads["enqueued"] == []


def test_pages_end_where_the_first_full_read_ends(shared_heads: dict[str, Any]) -> None:
    """A key past the shorter read's last may be on the other read's next page: no page
    judges it before both reads reached it."""
    shared_heads["heads"] = {"a": 1, "b": 1, "d": 1}
    ch = _SharedCH({"a": 1, "c": 1, "d": 1})
    _follow(ch, page=2)
    # `c` has no head, `b` no projection; `d` is current on both sides.
    assert shared_heads["enqueued"] == [[("ns", "b")]]
    pages = [(p["above_keys"], p["gone"]) for t, p in ch.deletes() if t == "loom.shared"]
    assert pages == [(["b"], []), ([], ["c"])]


def test_a_partitioned_loom_shared_is_rebuilt_before_any_key_is_read(
    shared_heads: dict[str, Any],
) -> None:
    shared_heads["heads"] = {"a": 5}
    ch = _SharedCH({"a": 5}, partitioned=True)
    _follow(ch)
    statements = [sql for sql, _ in ch.sent]
    create = next(sql for sql in statements if sql.startswith("CREATE TABLE loom.shared_rebuild"))
    assert "PARTITION BY" not in create
    copies = [(sql, p) for sql, p in ch.sent if sql.startswith("INSERT INTO loom.shared_rebuild")]
    assert [p for _, p in copies] == [{"ids": ["p1", "p2"]}]
    # Every column an insert may name, by name: a materialized one is computed again.
    assert all(
        sql.startswith("INSERT INTO loom.shared_rebuild (`org`, `memory_key`) SELECT")
        for sql, _ in copies
    )
    exchange = statements.index("EXCHANGE TABLES loom.shared AND loom.shared_rebuild")
    first_read = next(i for i, sql in enumerate(statements) if "FROM loom.shared FINAL" in sql)
    assert exchange < first_read
    assert statements[exchange + 2] == "DROP TABLE IF EXISTS loom.shared_rebuild SYNC"


def test_the_step_runs_only_once_the_boot_copy_has_passed(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.core import mode_steps, pg
    from server.memory.app import restore_reconcile

    open_steps: list[list[str]] = [["shared_copy"]]

    async def opened(steps: list[str]) -> list[str]:
        assert steps == ["shared_copy"]
        return open_steps[0]

    monkeypatch.setattr(mode_steps, "open_steps", opened)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    assert not asyncio.run(restore_reconcile.shared_heads_follow())
    open_steps[0] = []
    assert asyncio.run(restore_reconcile.shared_heads_follow())
    monkeypatch.setattr(pg, "enabled", lambda: False)
    assert not asyncio.run(restore_reconcile.shared_heads_follow())


@pytest.mark.parametrize("follows", [False, True])
def test_a_reconcile_runs_the_shared_step_last_and_only_once_it_follows(
    monkeypatch: pytest.MonkeyPatch, follows: bool
) -> None:
    from server.memory.app import restore_reconcile

    _timed_steps(monkeypatch, ManualClock(t=100.0))

    async def shared_heads_follow() -> bool:
        return follows

    async def shared_follow_heads(ch: Any, restored: str) -> tuple[int, int]:
        return 2, 3

    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", shared_heads_follow)
    monkeypatch.setattr(restore_reconcile, "shared_follow_heads", shared_follow_heads)
    steps: list[cli_restore.StepTime] = []
    rc = asyncio.run(
        cli_restore.reconcile("clickhouse", _now(), apply=True, live=False, ch=_CH(), steps=steps)
    )
    assert rc == 0
    names = [step.step for step in steps]
    assert ("shared_heads" in names) is follows
    if follows:
        assert names[-1] == "shared_heads" and steps[-1].rows == 5
        assert names.index("redactions") < names.index("shared_heads")


def test_allow_live_is_refused_once_the_shared_heads_are_followed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import restore_reconcile

    async def follows() -> bool:
        return True

    monkeypatch.setattr(restore_reconcile, "shared_heads_follow", follows)
    why = asyncio.run(cli_restore._refusal("clickhouse", _now(), live=True, ch=_CH(live=1)))
    assert "--allow-live" in why and "shared copies" in why


def test_the_hold_functions_name_no_shared_table() -> None:
    """No shared commit is a memory revision, so the holds' functions never name one."""
    import inspect

    for fn in (pg_memory.hold_for_republish, pg_memory.release_held, pg_memory.claim_due):
        assert "shared" not in inspect.getsource(fn)


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_restore_delete_takes_rows_above_a_head_and_every_row_of_a_headless_key() -> None:
    from server.memory.store import pg_shared

    rows = [("a", 4), ("a", 5), ("a", 6), ("c", 2), ("c", 3), ("d", 1), ("e", 9)]
    # One part holding every version, as before a merge: by default an insert keeps a key's
    # newest, and a merge of two parts would.
    values = [*(f"('o', 'ns', '{k}', {v})" for k, v in rows), "('o', 'other', 'a', 9)"]
    setup = [
        clickhouse_local.ddl("shared"),
        "INSERT INTO loom.shared (org, namespace, memory_key, version) "
        f"SETTINGS optimize_on_insert = 0 VALUES {', '.join(values)}",
    ]
    params = {"org": "o", "ns": "ns", "gone": ["c"], "above_keys": ["a"], "above_versions": [5]}
    found = clickhouse_local.run(
        setup,
        f"SELECT memory_key, version FROM loom.shared WHERE {pg_shared._OFF_HEADS} "
        "ORDER BY memory_key, version",
        params,
    )
    # A headless key's rows above the version read go too: the embedding worker writes a
    # repaired vector one version above the stub it repairs.
    assert [(r["memory_key"], int(r["version"])) for r in found] == [("a", 6), ("c", 2), ("c", 3)]
    # With one arm empty, as a page with nothing above its heads binds it.
    params = {"org": "o", "ns": "ns", "gone": ["c"], "above_keys": [], "above_versions": []}
    found = clickhouse_local.run(
        setup,
        f"SELECT memory_key, version FROM loom.shared WHERE {pg_shared._OFF_HEADS} "
        "ORDER BY memory_key, version",
        params,
    )
    assert [(r["memory_key"], int(r["version"])) for r in found] == [("c", 2), ("c", 3)]
