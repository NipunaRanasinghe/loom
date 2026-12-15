"""Each worker pick read sends `org_registry.work_refused`'s list as its exclusion
parameter, so a suspended org's queued work takes no slot; a ClickHouse read binds a long
list in several parameters, none over `ch_params.FIELD_BYTES`."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest

from server.core import ch_params, pg

REFUSED = ["hold", "zeta"]
# Enough suspended orgs that one rendered list passes a form field's limit.
MANY = [f"suspended-org-{n:06d}" for n in range(8_000)]


class _CH:
    """Records each statement and its parameters; answers no rows."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def query_all(self, sql: str, params: dict[str, Any] | None = None, **_: Any) -> Any:
        self.sent.append((sql, dict(params or {})))
        return []


def _bound(ch: _CH) -> list[str]:
    """Every org bound into a `NOT IN {...:Array(String)}` or `IN {...}` term."""
    return sorted(
        org
        for sql, params in ch.sent
        for key, value in params.items()
        if isinstance(value, list) and f"{{{key}:Array(String)}}" in sql
        for org in value
        if org in set(REFUSED) | set(MANY)
    )


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


async def _ingestions(refused: list[str], ch: _CH) -> None:
    from server.knowledge.store import ingestions

    await ingestions.due(10, stale_after_s=60, refused=refused, ch=ch)


async def _copy_rules(refused: list[str], ch: _CH) -> None:
    from server.memory.store import copy_rules

    await copy_rules.due(_now(), 10, refused=refused, ch=ch)


async def _tasks(refused: list[str], ch: _CH) -> None:
    from server.tasks.store import repo

    await repo.sweep_candidates(now=_now(), limit=10, refused=refused, ch=ch)


async def _transfers(refused: list[str], ch: _CH) -> None:
    from server.identity.store import instance_transfers

    await instance_transfers.open_transfers(10, _now(), refused=refused, ch=ch)


async def _extraction(refused: list[str], ch: _CH) -> None:
    from server.memory.app import extraction_queue

    await extraction_queue.claim_batch(limit=10, lease_seconds=60, exclude_orgs=refused, ch=ch)


async def _scip(refused: list[str], ch: _CH) -> None:
    from server.code.store.index.scip_staging import ScipStagingMixin

    await ScipStagingMixin(ch).pending_scip_batches(refused=refused)  # type: ignore[arg-type]


async def _paths(refused: list[str], ch: _CH) -> None:
    from server.code.store.index.paths_staging import PathsStagingMixin

    await PathsStagingMixin(ch).pending_paths_batches(refused=refused)  # type: ignore[arg-type]


async def _gaps(refused: list[str], ch: _CH) -> None:
    from server.knowledge.store import gaps

    await gaps.namespaces_to_build(7, 10, refused=refused, min_askers=3, ch=ch)


async def _query_history(refused: list[str], ch: _CH) -> None:
    from server.knowledge.store import query_history

    await query_history.active_after(str(uuid.UUID(int=0)), 10, refused=refused, ch=ch)


READS = [
    _ingestions,
    _copy_rules,
    _tasks,
    _transfers,
    _extraction,
    _scip,
    _paths,
    _gaps,
    _query_history,
]


@pytest.mark.asyncio
@pytest.mark.parametrize("read", READS, ids=lambda r: r.__name__.strip("_"))
async def test_a_clickhouse_pick_sends_the_refused_list(read: Any) -> None:
    ch = _CH()
    await read(REFUSED, ch)
    assert ch.sent
    calls = len(ch.sent)
    assert _bound(ch) == sorted(REFUSED * calls)
    ch = _CH()
    await read([], ch)  # nothing suspended: no exclusion term
    assert _bound(ch) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("read", [_ingestions, _extraction, _transfers])
async def test_a_long_list_binds_in_several_parameters(read: Any) -> None:
    ch = _CH()
    await read(MANY, ch)
    ((sql, params),) = ch.sent
    lists = {k: v for k, v in params.items() if isinstance(v, list) and set(v) <= set(MANY)}
    assert len(lists) > 1 and all(ch_params.fits(v) for v in lists.values())
    assert sorted(o for v in lists.values() for o in v) == MANY
    assert all(f"{{{key}:Array(String)}}" in sql for key in lists)


@pytest.mark.asyncio
async def test_the_postgres_picks_send_the_refused_list(monkeypatch: pytest.MonkeyPatch) -> None:
    from server.knowledge.store import pg_documents, pg_jobs
    from server.memory.store import pg_memory

    sent: list[tuple[str, tuple[Any, ...]]] = []

    async def _fetch(sql: str, *args: Any) -> list[Any]:
        sent.append((sql, args))
        return []

    monkeypatch.setattr(pg, "fetch", _fetch)
    await pg_jobs.due(10, stale_after_s=60, refused=REFUSED)
    await pg_documents.claim_due(10, refused=REFUSED)
    await pg_memory.claim_due(10, refused=REFUSED)
    await pg_memory.claim_outbox(10, refused=REFUSED)
    assert len(sent) == 4
    for sql, args in sent:
        assert REFUSED in [list(a) for a in args if isinstance(a, list)]
        assert "<> ALL(" in sql and "o.state = 'deleted'" in sql


@pytest.mark.asyncio
async def test_the_reembed_count_and_delete_bind_a_long_list_in_several_parameters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.memory.app import reembed

    class _Reembed(_CH):
        async def query_one(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            self.sent.append((sql, dict(params or {})))
            return {"n": 0}

        async def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
            self.sent.append((sql, dict(params or {})))

    async def _cols(ch: Any, table: str) -> list[str]:
        return ["org", "tombstoned_at"]

    monkeypatch.setattr(reembed, "_cols", _cols)
    ch = _Reembed()
    await reembed._waiting(ch, "memory_embeddings", "m", frozenset(MANY), None, None, False)
    await reembed.delete_off_model(ch, "memory_embeddings", "m", keep_orgs=frozenset(MANY))
    for sql, params in ch.sent:
        lists = {k: v for k, v in params.items() if isinstance(v, list)}
        assert len(lists) > 1 and all(ch_params.fits(v) for v in lists.values())
        assert sorted(o for v in lists.values() for o in v) == MANY
        assert all(f"{{{key}:Array(String)}}" in sql for key in lists)
