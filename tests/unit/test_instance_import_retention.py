"""An org-bundle import lands a created namespace's own retention as `namespace.register`
writes one: the change times are the landing's, judged against the target; on a
ClickHouse-only deployment the values pass the max_query_size admission, at the plan and
under the claim at the landing, a warm_days the target has no volume for is cleared, and
the memories wait for the TTL that carries a value lengthening the memory or
search-document default. Under the Postgres authority a landing takes no hold entry, no
admission and no wait."""

from __future__ import annotations

from contextlib import asynccontextmanager, nullcontext
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from server.cli import instance_import as imp
from server.cli.instance_bundle import Bundle, BundleWriter, TransferRefused
from server.cli.instance_plan import NsDecision, Plan, TargetOrg
from server.core import pg, pg_registry
from server.core.retention_stamps import EPOCH, FOREVER_DAYS
from server.settings import settings
from server.storage import retention_admission, retention_overrides, retention_state
from tests.unit.clickhouse_local import CLICKHOUSE, run
from tests.unit.clock_fake import ManualClock
from tests.unit.test_instance_consolidation import SOURCE, _finish, _in_use

EMPTY = TargetOrg({}, frozenset())
NOW = datetime(2026, 2, 1)
# The source's change times, judged against its own defaults.
THEN = datetime(2025, 6, 1)
SOURCE_TIMES = {
    "retention_changed_at": THEN,
    "retention_lowered_at": THEN,
    "retention_lengthened_at": THEN,
}


def _row(name: str, days: int = 0, warm: int = 0) -> dict[str, Any]:
    return {
        "org": "acme",
        "namespace": name,
        "owner_email": "alice",
        "created_at": "2025-03-04T05:06:07Z",
        "retention_days": days,
        "warm_days": warm,
        **SOURCE_TIMES,
    }


class _Calls:
    """Records each retention function the import reaches, by name."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, postgres: bool) -> None:
        from server.identity.app import namespace
        from server.identity.store import retention as retention_repo

        self.names: list[str] = []
        self.org_days = {"acme": 30}
        self.warm: frozenset[str] = frozenset()
        monkeypatch.setattr(pg, "enabled", lambda: postgres)

        @asynccontextmanager
        async def claim() -> Any:
            self.names.append("claim")
            yield

        async def admit(*_: Any) -> None:
            self.names.append("admit")

        async def admit_named(ch: Any, org: str, ns: str, days: int, warm: int) -> None:
            self.names.append(f"admit_named {ns} {days} {warm}")

        async def org_days(orgs: list[str], **_: Any) -> dict[str, int]:
            self.names.append("org_days")
            return {o: self.org_days[o] for o in orgs if o in self.org_days}

        async def warm_volume_tables(*_: Any) -> frozenset[str]:
            self.names.append("warm_volume_tables")
            return self.warm

        async def held_tables(*_: Any) -> list[str]:
            self.names.append("held_tables")
            return []

        monkeypatch.setattr(namespace, "retention_clauses_change", claim)
        monkeypatch.setattr(retention_admission, "admit", admit)
        monkeypatch.setattr(retention_admission, "admit_named", admit_named)
        monkeypatch.setattr(retention_admission, "held_tables", held_tables)
        monkeypatch.setattr(retention_repo, "org_days", org_days)
        monkeypatch.setattr(retention_overrides, "warm_volume_tables", warm_volume_tables)


def _land_run(monkeypatch: pytest.MonkeyPatch, held: dict[str, Any] | None = None) -> Any:
    """A run whose `_land` writes into `written`; the target holds `held` as the row of
    every created name, else none."""
    from server.auth import grant_claims, self_signup
    from server.core import grant_cache
    from server.identity.store import namespaces as repo

    written: list[dict[str, Any]] = []
    counts: dict[str, int] = {}

    @asynccontextmanager
    async def change(*_: Any, **__: Any) -> Any:
        yield

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    async def fetch_row(*_: Any, **__: Any) -> Any:
        return held

    async def typed(run: Any, table: str, rows: list[Any]) -> Any:
        return rows

    async def insert(table: str, rows: list[Any], **_: Any) -> None:
        written.extend(rows)

    async def write(rows: list[Any], **_: Any) -> pg_registry.Written:  # the registry's head
        written.extend(rows)
        return pg_registry.Written()

    def count(d: NsDecision, what: str, n: int = 1) -> None:
        counts[what] = counts.get(what, 0) + n

    monkeypatch.setattr(grant_claims, "account_change", change)
    monkeypatch.setattr(pg_registry, "write", write)
    monkeypatch.setattr(repo, "fetch_row", fetch_row)
    monkeypatch.setattr(self_signup, "refuse_empowered", nothing)
    _in_use(monkeypatch)
    monkeypatch.setattr(grant_cache, "changed", nothing)
    monkeypatch.setattr(imp, "_typed", typed)
    monkeypatch.setattr(imp, "_identity", nullcontext)
    landed = {("ns", f"{SOURCE}/acme/ns"): "2025-03-04T05:06:07Z"}
    return SimpleNamespace(
        key=lambda o, n: f"{SOURCE}/{o}/{n}",
        targets={"acme": TargetOrg({}, frozenset(), landed=landed)},
        audit=nothing,
        subject=lambda o, s: s,
        actor="process:cli:instance",
        now=NOW,
        revoked=set(),
        ch=SimpleNamespace(insert=insert),
        count=count,
        counts=counts,
        written=written,
        org_days={},
    )


def _create(name: str) -> NsDecision:
    return NsDecision("acme", name, "acme", name, "create")


@pytest.mark.parametrize("postgres", [False, True])
async def test_a_landed_row_takes_change_times_of_its_own_judged_against_the_target(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    """The source's change times were judged against its own defaults: the row lands
    with the landing's time and nothing lengthened. Under the Postgres authority 60 days
    against the target org's default of 30 lowers nothing; on a ClickHouse-only
    deployment no org default exists (none is read), and 60 against tables that keep
    rows forever is a lowering, which the recalculation worker follows."""
    calls = _Calls(monkeypatch, postgres=postgres)
    run = _land_run(monkeypatch)
    assert await imp._land(run, _create("team"), _row("team", 60)) == 60
    [row] = run.written
    lowered = EPOCH if postgres else NOW
    assert {k: row[k] for k in ("retention_days", "warm_days", *SOURCE_TIMES)} == {
        "retention_days": 60,
        "warm_days": 0,
        "retention_changed_at": NOW,
        "retention_lowered_at": lowered,
        "retention_lengthened_at": EPOCH,
    }
    # Each mode runs only its own mechanism.
    assert calls.names == (["org_days"] if postgres else ["claim", "admit_named team 60 0"])


@pytest.mark.parametrize("postgres", [False, True])
async def test_a_landing_with_no_value_a_merge_and_a_resume_reach_no_retention_check(
    monkeypatch: pytest.MonkeyPatch, postgres: bool
) -> None:
    calls = _Calls(monkeypatch, postgres=postgres)
    run = _land_run(monkeypatch)
    assert await imp._land(run, _create("plain"), _row("plain")) == 0
    assert run.written[0]["retention_changed_at"] == EPOCH
    merge = NsDecision("acme", "ns", "acme", "ns", "merge")
    assert await imp._land(run, merge, _row("ns", 60)) == 0
    # An earlier run's row: the value it landed then, admitted then.
    earlier = _land_run(monkeypatch, held={**_row("ns", 45), "kind": "memory"})
    earlier.targets["acme"] = TargetOrg(
        {}, frozenset(), landed={("ns", f"{SOURCE}/acme/ns"): datetime(2025, 3, 4, 5, 6, 7)}
    )
    assert await imp._land(earlier, _create("ns"), _row("ns", 60)) == 45
    assert earlier.written == []
    assert calls.names == []


async def test_a_value_past_max_query_size_at_the_landing_writes_no_row(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The plan passed, and the target took more values since: the landing refuses, under
    the claim, and writes no row. A rerun resumes. The limit is one byte under the clauses
    with the landed value: they fit without it."""
    from server.identity.app import namespace
    from tests.unit.test_retention_fixed_clause import _Directory, _overrides

    claims: list[str] = []

    @asynccontextmanager
    async def claim() -> Any:
        claims.append("claim")
        yield

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(namespace, "retention_clauses_change", claim)
    run = _land_run(monkeypatch)
    many = _overrides(2_000)
    landed = {"org": "acme", "namespace": "team", "retention_days": 60, "warm_days": 0}
    limit = _largest_alter([*many, landed]) - 1
    assert _largest_alter(many) <= limit
    directory = _Directory(many, limit)
    run.ch = SimpleNamespace(
        insert=run.ch.insert, query_all=directory.query_all, query_one=directory.query_one
    )
    with pytest.raises(TransferRefused, match="^acme/team: .*max_query_size.*: plan again$"):
        await imp._land(run, _create("team"), _row("team", 60))
    assert run.written == []
    assert claims == ["claim"]


@pytest.mark.parametrize("volume", [False, True])
async def test_warm_days_lands_only_where_the_target_has_the_warm_volume(
    monkeypatch: pytest.MonkeyPatch, volume: bool
) -> None:
    calls = _Calls(monkeypatch, postgres=True)
    calls.warm = frozenset({"loom.memory"}) if volume else frozenset()
    run = _land_run(monkeypatch)
    await imp._land(run, _create("cold"), _row("cold", warm=7))
    assert run.written[0]["warm_days"] == (7 if volume else 0)
    assert run.counts.get("warm_days_cleared", 0) == (0 if volume else 1)
    # A cleared value is a change on the target only when a value is left.
    changed = NOW if volume else EPOCH
    assert run.written[0]["retention_changed_at"] == changed
    calls.names.clear()
    await imp._land(run, _create("hot"), _row("hot"))
    assert calls.names == []  # no warm_days: the storage policies are not read


async def test_under_the_postgres_authority_a_landing_takes_no_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A namespace's retention reaches no table the import writes there: 600 lengthening
    landings of one org take no hold admission, no claim and no wait, and none lands with
    a lengthening the hold lists would read."""
    calls = _Calls(monkeypatch, postgres=True)
    calls.org_days = {"acme": 30}
    run = _land_run(monkeypatch)
    landed = []
    for i in range(600):
        d = _create(f"ns-{i}")
        landed.append((d, await imp._land(run, d, _row(f"ns-{i}", 365))))
    clock = ManualClock()
    monkeypatch.setattr(imp, "_sleep", clock.async_sleep)
    await imp._await_clauses(run, landed, owns_store=False)
    assert clock.sleeps == []
    assert all(r["retention_lengthened_at"] == EPOCH for r in run.written)
    assert calls.names == ["org_days"]  # once for the org


def _largest_alter(overrides: list[dict[str, Any]]) -> int:
    return max(
        len(retention_overrides.alter_statement(sql).encode())
        for _, sql, _ in retention_overrides.compute_alters(settings, namespace_overrides=overrides)
    )


def _check_ch(directory: Any) -> Any:
    async def query_all(sql: str, *a: Any, **k: Any) -> Any:
        if "loom.namespaces FINAL" in sql:
            return await directory.query_all(sql)
        return []

    return SimpleNamespace(query_all=query_all, query_one=directory.query_one)


async def test_the_plan_refuses_created_values_past_max_query_size(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a ClickHouse-only deployment, two created namespaces whose values would render a
    TTL one byte past the target's max_query_size refuse the plan; one byte more fits.
    A name the target holds a row of was admitted when it was written."""
    from tests.unit.test_retention_fixed_clause import _Directory, _overrides

    monkeypatch.setattr(pg, "enabled", lambda: False)
    _in_use(monkeypatch)
    w = BundleWriter(tmp_path / "b")
    with w.section("namespaces") as sink:
        for name in ("a", "b", "held"):
            sink.write(_row(name, 400))
        sink.write(_row("none"))
    _finish(w, {"source": {"deployment_id": SOURCE}, "namespaces": {"acme": []}})
    many = _overrides(2_000)
    created = [{"org": "acme", "namespace": n, "retention_days": 400, "warm_days": 0} for n in "ab"]
    limit = _largest_alter([*many, *created]) - 1
    target = TargetOrg({"held": {"kind": "memory"}}, frozenset())

    def plan() -> Plan:
        names = ("a", "b", "held", "none")
        return Plan(
            bundle="b",
            orgs={"acme": "acme"},
            namespaces=[_create(n) for n in names],
            subjects=[],
            problems=[],
            proposals={},
        )

    p = plan()
    await imp.check(
        _check_ch(_Directory(many, limit)), Bundle.open(tmp_path / "b"), p, {"acme": target}
    )
    assert len(p.problems) == 1, p.problems
    assert p.problems[0] == (
        "2 created namespaces with their own retention_days or warm_days would render the "
        f"TTL of loom.memory past the target's max_query_size ({limit} bytes): raise "
        "max_query_size, or clear on the source the values its namespaces no longer need and "
        "export again (a cleared value that lengthened leaves that namespace's rows to the "
        "table's shorter default), then plan again"
    )
    fits = plan()
    await imp.check(
        _check_ch(_Directory(many, limit + 1)), Bundle.open(tmp_path / "b"), fits, {"acme": target}
    )
    assert fits.problems == []
    # Under the Postgres authority the clauses read the stamps: nothing is read.
    monkeypatch.setattr(pg, "enabled", lambda: True)
    stamped = plan()
    await imp.check(
        SimpleNamespace(query_all=_none), Bundle.open(tmp_path / "b"), stamped, {"acme": target}
    )
    assert stamped.problems == []


async def _none(*_: Any, **__: Any) -> list[Any]:
    return []


class _Ttl:
    """The installed TTL of each table: carries a case from the `n`th check on (never
    when None)."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, n: int | None, recorded: int = 0) -> None:
        self.checks: list[str] = []
        self.states = 0
        self.applied = 0
        self.recorded = imp._SOURCE_TIMED  # the tables whose default reads `recorded`

        async def table_states(_ch: Any) -> dict[str, Any]:
            self.states += 1
            return {t: retention_state.TableState(t, default_days=recorded) for t in self.recorded}

        async def retention_case(_ch: Any, table: str, org: str, ns: str, days: int) -> str:
            return f"{table}:{org}/{ns}:{days}"

        async def installed_ttl(_ch: Any, table: str) -> str:
            self.checks.append(table)
            rounds = self.checks.count(table)
            case = f"{table}:acme/long:365" if n is not None and rounds >= n else "other"
            return f"multiIf({case}, default)"

        async def apply(*_: Any, **__: Any) -> int:
            self.applied += 1
            return 1

        monkeypatch.setattr(retention_state, "table_states", table_states)
        monkeypatch.setattr(retention_overrides, "retention_case", retention_case)
        monkeypatch.setattr(retention_overrides, "installed_ttl", installed_ttl)
        monkeypatch.setattr(retention_overrides, "apply", apply)


def _clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    clock = ManualClock(t=1000.0)
    monkeypatch.setattr(imp, "_sleep", clock.async_sleep)
    monkeypatch.setattr(imp, "_clock", clock.monotonic)
    return clock


async def test_memories_wait_for_the_ttl_that_carries_a_lengthening(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With a 30-day memory default, a created namespace at 365 days waits until both
    memory tables' installed TTL gives it its own value: its memories keep the source's
    created_at, and the default would delete those older than 30 days."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "retention_memory_days", 30)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 0)
    ttl = _Ttl(monkeypatch, 3)
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    await imp._await_clauses(run, [(_create("long"), 365)], owns_store=False)
    assert clock.sleeps == [imp._CHECK_EVERY_S] * 2
    assert ttl.checks == ["loom.memory", "loom.memory_versions"] * 3
    assert ttl.applied == 0


@pytest.mark.parametrize(
    ("recorded", "tables"),
    [
        (0, "loom.memory, loom.memory_versions"),
        (
            30,
            "loom.memory, loom.memory_embeddings, loom.memory_vectors, loom.memory_versions",
        ),
    ],
)
async def test_a_ttl_that_never_carries_it_refuses_after_three_reconcile_intervals(
    monkeypatch: pytest.MonkeyPatch, recorded: int, tables: str
) -> None:
    """The leader's recorded default counts as the process's setting does: a CLI may run
    without the servers' settings."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "retention_memory_days", 0 if recorded else 30)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 0)
    monkeypatch.setattr(settings, "retention_reconcile_interval_seconds", 300)
    _Ttl(monkeypatch, None, recorded=recorded)
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    said = f"^the retention TTL of {tables} does not yet carry .* 1 created"
    with pytest.raises(TransferRefused, match=said):
        await imp._await_clauses(run, [(_create("long"), 365)], owns_store=False)
    assert sum(clock.sleeps) == 900


async def test_search_documents_wait_where_only_their_default_is_shorter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Memories kept forever, search documents for 30 days: the documents and vectors of
    an imported memory copy its created_at, so a namespace at 365 days waits on their
    tables alone."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "retention_memory_days", 0)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 30)
    ttl = _Ttl(monkeypatch, 2, recorded=FOREVER_DAYS)
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    await imp._await_clauses(run, [(_create("long"), 365)], owns_store=False)
    assert clock.sleeps == [imp._CHECK_EVERY_S]
    assert ttl.checks == ["loom.memory_embeddings", "loom.memory_vectors"] * 2


async def test_a_process_that_owns_the_store_installs_the_ttl_itself(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The CLI on chDB is the only process on the store: no reconcile pass would come."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "retention_memory_days", 30)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 0)
    ttl = _Ttl(monkeypatch, 1)
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    await imp._await_clauses(run, [(_create("long"), 365)], owns_store=True)
    assert (ttl.applied, clock.sleeps) == (1, [])
    ttl = _Ttl(monkeypatch, None)
    with pytest.raises(TransferRefused, match="the ALTER this run sent did not install it"):
        await imp._await_clauses(run, [(_create("long"), 365)], owns_store=True)
    assert (ttl.applied, clock.sleeps) == (1, [])


@pytest.mark.parametrize("cli_days", [0, 7])
async def test_a_process_that_owns_the_store_refuses_defaults_other_than_the_servers(
    monkeypatch: pytest.MonkeyPatch, cli_days: int
) -> None:
    """Its pass rewrites the TTL of every table for every namespace: run with the
    server's 30-day memory default unset, it would install a forever default the server
    then lowers; run with 7 days, it would delete rows the server keeps. It sends no
    ALTER. With the server's settings it installs the TTL."""
    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 0)
    ttl = _Ttl(monkeypatch, 1, recorded=30)
    ttl.recorded = ("loom.memory", "loom.memory_versions")
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    monkeypatch.setattr(settings, "retention_memory_days", cli_days)
    said = "^this run's retention defaults for loom.memory, loom.memory_versions differ"
    with pytest.raises(TransferRefused, match=said):
        await imp._await_clauses(run, [(_create("long"), 365)], owns_store=True)
    assert (ttl.applied, ttl.checks, clock.sleeps) == (0, [], [])
    monkeypatch.setattr(settings, "retention_memory_days", 30)
    await imp._await_clauses(run, [(_create("long"), 365)], owns_store=True)
    assert ttl.applied == 1


@pytest.mark.parametrize(
    ("postgres", "default", "days"),
    [
        (False, 30, 10),  # shorter than the default
        (False, 30, 30),  # the default
        (False, 0, 365),  # the default keeps rows forever
        (True, 30, 365),  # no namespace retention reaches the memory tables
    ],
)
async def test_no_wait_where_nothing_lengthens_the_memory_or_search_document_default(
    monkeypatch: pytest.MonkeyPatch, postgres: bool, default: int, days: int
) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: postgres)
    monkeypatch.setattr(settings, "retention_memory_days", default)
    monkeypatch.setattr(settings, "retention_memory_embeddings_days", 0)
    ttl = _Ttl(monkeypatch, None, recorded=FOREVER_DAYS)
    clock = _clock(monkeypatch)
    run: Any = SimpleNamespace(ch=None)
    await imp._await_clauses(run, [(_create("x"), days)], owns_store=True)
    await imp._await_clauses(run, [], owns_store=False)
    assert (ttl.checks, ttl.applied, clock.sleeps) == ([], 0, [])
    assert ttl.states == (0 if postgres else 1)


async def test_the_apply_writes_memories_only_after_the_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []

    async def land(run: Any, d: NsDecision, row: Any) -> int:
        events.append(f"land {d.target}")
        return int(row["retention_days"])

    async def wait(run: Any, landed: list[Any], *, owns_store: bool) -> None:
        events.append(f"wait {[(d.target, n) for d, n in landed]} {owns_store}")

    def step(name: str) -> Any:
        async def record(*_: Any, **__: Any) -> None:
            events.append(name)

        return record

    monkeypatch.setattr(imp, "_land", land)
    monkeypatch.setattr(imp, "_await_clauses", wait)
    for name in ("_carry", "_blacklist", "_grants", "_memories", "_documents"):
        monkeypatch.setattr(imp, name, step(name))
    monkeypatch.setattr(imp, "_deletion_refusals", step("_deletion_refusals"))
    monkeypatch.setattr(imp._Run, "audit", step("audit"))
    w = BundleWriter(tmp_path / "b")
    with w.section("namespaces") as sink:
        sink.write(_row("long", 365))
        sink.write(_row("row-only", 365))  # carried for its grants: no content lands
        sink.write(_row("plain"))
    _finish(
        w,
        {
            "source": {"deployment_id": SOURCE},
            "namespaces": {"acme": ["long", "row-only", "plain"]},
            "content": {"acme": ["long", "plain"]},
        },
    )
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[_create(n) for n in ("long", "row-only", "plain")],
        subjects=[],
        problems=[],
        proposals={},
    )
    await imp.apply(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY}, owns_store=True)
    at = events.index("wait [('long', 365)] True")
    assert events.index("land plain") < at < events.index("_memories")


def _formatted_ch() -> Any:
    """A client that answers `formatQuerySingleLine` and the TTL lookup through
    clickhouse-local, on a table that carries `ttl` once `install` ran."""
    state: dict[str, str] = {"ttl": ""}

    async def query_one(sql: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        if "engine_full" in sql:
            ttl = state["ttl"]
            return {"engine_full": f"ReplacingMergeTree ORDER BY x TTL {ttl} SETTINGS a = 1"}
        [row] = run([], sql, params)
        return row

    return SimpleNamespace(query_one=query_one, state=state)


@pytest.mark.skipif(CLICKHOUSE is None, reason="needs the clickhouse binary")
async def test_a_case_is_found_in_the_ttl_the_reconcile_pass_renders() -> None:
    """The case of one namespace, formatted alone, is found in the formatted clause of
    every namespace whatever comes before and after it, and not for another day count or
    a name it prefixes."""
    overrides = [
        {"org": "acme", "namespace": n, "retention_days": d, "warm_days": 0}
        for n, d in (("a", 10), ("long", 365), ("z", 20))
    ]
    ch = _formatted_ch()
    for table in ("loom.memory", "loom.memory_versions"):
        [sql] = [
            s
            for t, s, _ in retention_overrides.compute_alters(
                SimpleNamespace(**{**settings.model_dump(), "retention_memory_days": 30}),
                namespace_overrides=overrides,
            )
            if t.table == table
        ]
        ch.state["ttl"] = sql.split(" MODIFY TTL ", 1)[1]
        installed = await retention_overrides.installed_ttl(ch, table)
        for org, ns, days, found in (
            ("acme", "long", 365, True),
            ("acme", "a", 10, True),
            ("acme", "z", 20, True),
            ("acme", "long", 30, False),
            ("acme", "lon", 365, False),
            ("acm", "long", 365, False),
        ):
            case = await retention_overrides.retention_case(ch, table, org, ns, days)
            assert retention_overrides.carries(installed, case) is found, (table, ns, days)
