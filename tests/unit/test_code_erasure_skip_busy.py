"""A code namespace being erased, on best effort (`server.code.app.index.erasing`).

The purge refuses, retryably, while work begun before the erasure was recorded may still
write the namespace, and succeeds once it has ended; a pass that starts after the record
skips the namespace; a refusal on a worker's pass ends at that pass's deadline even when
the worker never reports again. CH-free: the ledger, the leases and the worker-status
rows are fakes, and the purge runs in the scopes its saga binds."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from server.code.app import paths_ingest
from server.code.app.index import erasing
from server.code.app.index import ingest_pass as w
from server.code.app.index import pass_budget as ingest_budget
from server.core import ch, leases
from server.core.errors import OverloadedError
from server.erasure.app import ledger_reads, saga_steps
from server.erasure.store import mutations as erasure_mutations
from server.erasure.store import steps_memory as memory_steps
from server.settings import settings
from server.workers import registry, status_store
from tests.unit.test_code_ingest_pass_budget import _cfg, _Clock, _wire_run

# The real ones: the unit conftest stubs them for every other test.
BEING_ERASED, HOLDER = erasing.being_erased, erasing._holder


class _World:
    """The code index of `indexed`, the staged shipments of `shipped`, the leases held,
    and the workers' newest rows."""

    def __init__(self, recorded: datetime) -> None:
        self.recorded = recorded
        self.indexed = ["code-a"]
        self.shipped: list[str] = []
        self.held: set[str] = set()
        self.rows: list[dict[str, Any]] = []
        self.purged: list[Any] = []
        self.unreadable = False
        self.enabled = ["code_ingest"]  # the enabled code workers

    def ingest_row(self, finished: datetime, **kw: Any) -> None:
        self.rows.append(
            {
                "worker": "code_ingest",
                "pass_finished": finished.isoformat(),
                "status": "ok",
                "trigger": "interval",
                "interval_s": 120.0,
                "deadline_s": 900.0,
                **kw,
            }
        )

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "code_index_state" in sql and "code_paths_batches" in sql
        asked = params["ns"]
        return [{"namespace": ns, "held": "state"} for ns in self.indexed if ns in asked] + [
            {"namespace": ns, "held": "batch"} for ns in self.shipped if ns in asked
        ]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    recorded = datetime.now(UTC) - timedelta(seconds=30)
    world = _World(recorded)
    monkeypatch.setattr(erasing, "_holder", HOLDER)
    monkeypatch.setattr(ch, "get_client", lambda: world)

    async def has_live_holder(name: str, **_: Any) -> bool:
        return name in world.held

    async def latest_rows(**kw: Any) -> list[dict[str, Any]]:
        if world.unreadable:
            if kw.get("strict"):
                raise ConnectionError("status store down")
            return []  # what the lenient read answers
        return list(world.rows)

    def enabled_workers() -> list[Any]:
        return [SimpleNamespace(name=n, deadline_seconds=lambda: 900.0) for n in world.enabled]

    async def purge(org: str, namespace: Any, **_: Any) -> int:
        world.purged.append(namespace)
        return 7

    monkeypatch.setattr(leases, "has_live_holder", has_live_holder)
    monkeypatch.setattr(status_store, "latest_rows", latest_rows)
    monkeypatch.setattr(registry, "enabled_workers", enabled_workers)
    monkeypatch.setattr(registry, "enabled_worker_names", lambda: list(world.enabled))
    monkeypatch.setattr(memory_steps, "purge_code_index_by_namespace", purge)
    return world


async def _purge(world: _World, namespaces: Any = ("code-a",)) -> int:
    with (
        erasure_mutations.saga_scope("00000000-0000-0000-0000-000000000001"),
        # The ledger's `requested_at`: naive UTC, as a resumed saga reads it back.
        erasure_mutations.recorded_scope(world.recorded.replace(tzinfo=None)),
    ):
        return await saga_steps._step_purge_code_index_by_ns("o", list(namespaces))


async def test_a_pass_in_flight_refuses_the_purge_until_it_ends(world: _World) -> None:
    # The incident: the pass began before the erasure was recorded and is still running
    # (its worker's newest row finished more than an interval before the record).
    world.ingest_row(world.recorded - timedelta(seconds=200))
    with pytest.raises(OverloadedError) as refused:
        await _purge(world)
    assert "code_ingest pass that began before the erasure" in refused.value.message
    assert "repeat it" in refused.value.message
    assert world.purged == []
    world.ingest_row(world.recorded + timedelta(seconds=20))  # that pass has ended
    assert await _purge(world) == 7
    assert world.purged == [["code-a"]]


@pytest.mark.parametrize("resumed", [False, True])
async def test_a_first_run_and_a_resume_hold_the_same_passes(world: _World, resumed: bool) -> None:
    """The first run binds the time the erasure was recorded at and a resume the ledger's,
    which holds it to the second. Both read that second: a pass due within it holds the
    purge and one due after it does not."""
    second = world.recorded.replace(microsecond=0)
    world.recorded = second if resumed else second.replace(microsecond=900_000)
    world.ingest_row(second + timedelta(seconds=0.5 - 120))  # its next pass: in the second
    with pytest.raises(OverloadedError, match="code_ingest pass that began before"):
        await _purge(world)
    world.rows.clear()
    world.ingest_row(second + timedelta(seconds=1.5 - 120))  # its next pass: after it
    assert await _purge(world) == 7


@pytest.mark.parametrize("first_pass", [False, True])
async def test_a_hold_lasts_a_deadline_past_the_recorded_second(
    world: _World, monkeypatch: pytest.MonkeyPatch, first_pass: bool
) -> None:
    """A pass that began late in the recorded second may write for its whole deadline, so
    the purge waits that long past the second's end: for a worker's newest row and for an
    enabled worker in its first pass alike."""
    second = world.recorded = world.recorded.replace(microsecond=0)
    if first_pass:
        world.enabled = ["code_ingest", "code_summary"]  # code_summary has no row yet
        world.ingest_row(second + timedelta(seconds=20))  # a supervisor reports
    else:
        world.ingest_row(second - timedelta(seconds=200))  # its pass began before
    monkeypatch.setattr(erasing, "_now", lambda: second + timedelta(seconds=900.5))
    with pytest.raises(OverloadedError, match="pass that began before"):
        await _purge(world)
    monkeypatch.setattr(erasing, "_now", lambda: second + timedelta(seconds=901))
    assert await _purge(world) == 7


@pytest.mark.parametrize(
    ("lease", "says"),
    [("scip_entry:o/code-a", "entry lock"), ("code_refresh:o/code-a", "code.refresh")],
)
async def test_a_lease_on_the_namespace_refuses_the_purge(
    world: _World, lease: str, says: str
) -> None:
    world.ingest_row(world.recorded + timedelta(seconds=20))  # no pass in flight
    world.held.add(lease)
    with pytest.raises(OverloadedError, match=says):
        await _purge(world, ["code-b", "code-a"])
    world.held.clear()
    assert await _purge(world, ["code-b", "code-a"]) == 7


async def test_a_shipment_being_started_refuses_the_purge_of_a_namespace_with_no_row(
    world: _World,
) -> None:
    """An entry's first shipment starts in a namespace that holds no index-state row and
    no batch yet, so the start lease is looked for on every namespace asked."""
    world.indexed = []
    world.held.add(paths_ingest.start_lease_name("o", "code-a"))
    with pytest.raises(OverloadedError) as refused:
        await _purge(world, ["code-b", "code-a"])
    assert "a shipment upload is starting a batch of 'code-a'" in refused.value.message
    assert "repeat it" in refused.value.message and world.purged == []
    world.held.clear()
    assert await _purge(world, ["code-b", "code-a"]) == 7


async def test_a_staged_batch_holds_the_purge_while_a_part_begun_before_it_may_land(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A part upload that passed its check under its lease before the erasure was
    recorded may insert until that lease ends. The purge of a namespace that holds a
    batch waits that long, and the ledger's clock margin, past the recorded second."""
    second = world.recorded = world.recorded.replace(microsecond=0)
    world.indexed, world.shipped = [], ["code-a"]
    world.ingest_row(second + timedelta(seconds=20))  # no pass in flight
    bound = 1 + paths_ingest.PART_LEASE_TTL_S + ledger_reads.LEDGER_CLOCK_MARGIN_S
    assert bound == 121
    monkeypatch.setattr(erasing, "_now", lambda: second + timedelta(seconds=bound - 0.5))
    with pytest.raises(OverloadedError) as refused:
        await _purge(world, ["code-b", "code-a"])
    assert refused.value.message.startswith(
        "a shipment upload that began before the erasure may still be writing 'code-a'; "
    )
    assert world.purged == []
    monkeypatch.setattr(erasing, "_now", lambda: second + timedelta(seconds=bound))
    assert await _purge(world, ["code-b", "code-a"]) == 7


async def test_a_namespace_that_holds_only_a_batch_waits_for_a_pass_begun_before_the_erasure(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The apply worker's pass may be writing an entry's first shipment: the namespace
    holds a batch and no index-state row. The worker passes are asked for it too."""
    second = world.recorded = world.recorded.replace(microsecond=0)
    world.indexed, world.shipped = [], ["code-a"]
    world.enabled = ["code_paths_apply"]
    world.ingest_row(second - timedelta(seconds=200), worker="code_paths_apply", interval_s=60.0)
    # past the bound of a part upload, inside the pass's deadline
    monkeypatch.setattr(erasing, "_now", lambda: second + timedelta(seconds=300))
    with pytest.raises(OverloadedError, match="code_paths_apply pass that began before"):
        await _purge(world)
    assert world.purged == []
    world.shipped = []  # a namespace that holds neither row: no pass is asked for it
    assert await _purge(world) == 7


async def test_a_worker_idle_at_the_record_or_a_memory_namespace_does_not_hold_it(
    world: _World,
) -> None:
    world.ingest_row(world.recorded - timedelta(seconds=60))  # next pass after the record
    assert await _purge(world) == 7
    world.rows.clear()
    world.ingest_row(world.recorded - timedelta(seconds=200))
    world.indexed = []  # no code index: a memory namespace
    assert await _purge(world) == 7


async def test_an_unreadable_status_store_refuses_the_purge_retryably(world: _World) -> None:
    world.ingest_row(world.recorded + timedelta(seconds=20))
    world.unreadable = True
    with pytest.raises(OverloadedError, match="worker state unknown") as refused:
        await _purge(world)
    assert refused.value.extra["retry_after_s"] == 60 and world.purged == []
    world.unreadable = False
    assert await _purge(world) == 7


async def test_an_enabled_worker_with_no_finished_row_holds_the_purge_to_its_deadline(
    world: _World,
) -> None:
    world.enabled = ["code_ingest", "code_summary"]  # its first pass: no row yet
    world.ingest_row(world.recorded + timedelta(seconds=20))
    with pytest.raises(OverloadedError, match="code_summary pass that began before"):
        await _purge(world)
    world.recorded = datetime.now(UTC) - timedelta(seconds=920)  # its deadline is past
    assert await _purge(world) == 7


@pytest.mark.parametrize("manual_row", [False, True])
async def test_no_supervised_row_holds_no_enabled_worker(world: _World, manual_row: bool) -> None:
    # No supervisor runs (a CLI-only install, a test job): no worker can be in a first pass.
    # A pass run outside the supervisor leaves a manual row, which says none runs either.
    world.enabled = ["code_ingest", "code_summary"]
    if manual_row:
        world.ingest_row(world.recorded + timedelta(seconds=20), trigger="manual")
    assert await _purge(world) == 7


async def test_the_refusal_ends_at_the_pass_deadline(world: _World) -> None:
    # A worker that never reports again (crashed, stopped): its pass was cut by now.
    world.recorded = datetime.now(UTC) - timedelta(seconds=880)
    world.ingest_row(world.recorded - timedelta(seconds=200))
    with pytest.raises(OverloadedError):
        await _purge(world)
    world.recorded = datetime.now(UTC) - timedelta(seconds=920)
    assert await _purge(world) == 7


async def test_a_pass_that_starts_after_the_record_skips_the_namespace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(erasing, "being_erased", BEING_ERASED)

    async def unfinished(org: str, ns: str, user: Any, *_: Any, **__: Any) -> list[Any]:
        assert user == ""  # no user scope: a user erasure never purges the code index
        erasure = {"scope_type": "namespace", "scope_value": "code-a", "purge": 1}
        return [erasure] if ns == "code-a" else []

    monkeypatch.setattr(ledger_reads, "unfinished_reaching", unfinished)
    order = _wire_run(monkeypatch, [_cfg("code-a"), _cfg("code-b")], {}, _Clock())
    await w._run(ingest_budget.CodeIngestResult())
    assert order == ["commits:code-b"]


async def test_an_unreadable_ledger_skips_the_namespace(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(erasing, "being_erased", BEING_ERASED)

    async def down(*_: Any, **__: Any) -> list[Any]:
        raise ConnectionError("ledger down")

    monkeypatch.setattr(ledger_reads, "unfinished_reaching", down)
    assert await erasing.being_erased("o", "code-a") is True


def _entries(monkeypatch: pytest.MonkeyPatch) -> None:
    import server.code.domain.index.repos as repos
    from tests.unit.code_fixtures import repo_config

    monkeypatch.setattr(
        repos,
        "configured_repos",
        lambda: [repo_config(org="o", namespace=n) for n in ("code-a", "code-b")],
    )

    async def being_erased(org: str, ns: str) -> bool:
        return ns == "code-a"

    monkeypatch.setattr(erasing, "being_erased", being_erased)


async def test_the_summary_worker_skips_a_namespace_being_erased(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.workers import summary

    _entries(monkeypatch)
    seen: list[str] = []

    async def fake_repo(org: str, ns: str, result: Any, **kw: Any) -> None:
        seen.append(ns)

    monkeypatch.setattr(summary, "_summarize_repo", fake_repo)
    await summary._run(summary.CodeSummaryResult())
    assert seen == ["code-b"]


async def test_embed_recovery_skips_a_namespace_being_erased(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.store import index as code_store
    from server.code.workers import embed_recovery as w
    from server.embedding import embedder

    _entries(monkeypatch)
    monkeypatch.setattr(code_store, "CodeRepo", lambda: object())
    monkeypatch.setattr(embedder, "get_embedder", lambda: object())
    seen: list[list[tuple[str, str]]] = []

    async def fake_recover(table: str, repos: Any, *a: Any, **kw: Any) -> int:
        seen.append(list(repos))
        return 0

    monkeypatch.setattr(w, "_recover_table", fake_recover)
    await w._run(w.CodeEmbedRecoveryResult())
    assert seen and all(r == [("o", "code-b")] for r in seen)


async def test_graph_stats_does_not_refit_the_risk_of_a_namespace_being_erased(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.code.workers import graph_stats as gs

    _entries(monkeypatch)

    async def none_due() -> set[str]:
        return set()

    async def unit_risk(*a: Any, **kw: Any) -> None:
        return None

    refit: list[list[str]] = []

    async def fake_refit(repos: list[Any], result: Any) -> None:
        refit.append([c.namespace for c in repos])

    monkeypatch.setattr(gs, "due_namespaces", none_due)
    monkeypatch.setattr(gs, "_run_unit_risk", unit_risk)
    monkeypatch.setattr(gs, "_refit_jit_risk", fake_refit)
    await gs._run(gs.CodeGraphStatsResult())
    assert refit == [["code-b"]]


def _py_delta_row(world: _World, finished: datetime) -> None:
    world.rows.append(
        {
            "worker": "code_scip_py_delta",
            "pass_finished": finished.isoformat(),
            "status": "ok",
            "trigger": "interval",
            "interval_s": 600.0,
            "deadline_s": 12600.0,
        }
    )


@pytest.mark.parametrize("storage", ["chdb", "clickhouse"])
async def test_lite_does_not_wait_on_a_switched_off_tier(
    world: _World, monkeypatch: pytest.MonkeyPatch, storage: str
) -> None:
    """Under chDB no other process opens the data directory, so a code worker this one
    does not run has no pass in flight. On a server a workers pod may run it."""
    monkeypatch.setattr(settings, "storage", storage)
    monkeypatch.setattr(erasing, "_now", lambda: world.recorded + timedelta(seconds=60))
    world.ingest_row(world.recorded + timedelta(seconds=20))
    _py_delta_row(world, world.recorded - timedelta(days=3))  # written before its switch went off
    if storage == "chdb":
        assert await _purge(world) == 7
    else:
        with pytest.raises(OverloadedError, match="code_scip_py_delta pass that began before"):
            await _purge(world)


async def test_lite_still_waits_on_a_code_worker_it_runs(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(settings, "storage", "chdb")
    world.enabled = ["code_ingest", "code_scip_py_delta"]
    world.ingest_row(world.recorded + timedelta(seconds=20))
    _py_delta_row(world, world.recorded - timedelta(seconds=700))
    with pytest.raises(OverloadedError, match="code_scip_py_delta pass that began before"):
        await _purge(world)
