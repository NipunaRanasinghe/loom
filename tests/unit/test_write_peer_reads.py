"""A bulk write reads each fact's conflict peers, and the value-update linking each row's
peers, as `memory.set` does: stage A ranks the namespace's vectors with a bare distance
ORDER BY + LIMIT, which the Quantized codec answers from its codes, and stage B reads the
candidates' rows by sort key. A bulk call reads the namespace policy and each type's
threshold once."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from server.memory.app import conflicts, value_updates
from server.memory.app.namespace_types import TypeConfig


class StubCH:
    def __init__(self) -> None:
        self.query_all_calls: list[tuple[str, dict[str, Any]]] = []
        self.query_all_returns: list[list[dict[str, Any]]] = []
        self.query_one_calls: list[tuple[str, dict[str, Any]]] = []

    async def query_all(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        self.query_all_calls.append((sql, params or {}))
        return self.query_all_returns.pop(0) if self.query_all_returns else []

    async def query_one(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        self.query_one_calls.append((sql, params or {}))
        return None


def _codes_first(sql: str) -> bool:
    """Stage A's shape: no join, the size guard that keeps the codes path, no full decode."""
    return "JOIN" not in sql and "embedding.size0" in sql and "length(embedding)" not in sql


@pytest.mark.asyncio
async def test_value_update_peers_are_read_codes_first_then_by_key(monkeypatch) -> None:
    from datetime import datetime

    from server.memory import store as memory_repo

    writes: list[list[str]] = []

    async def fake_write(
        org: str, ids: list[str], update: Any, *, ch: Any = None, **_kw: Any
    ) -> int:
        writes.append(ids)
        _kw["on_written"]([{"memory_id": ids[0], "memory_key": "k"}])
        return len(ids)

    monkeypatch.setattr(memory_repo, "write_versions_by_ids", fake_write)
    ch = StubCH()
    peer = {
        "agent": "a",
        "user_id": "u",
        "session_id": "-",
        "memory_key": "user_running_personal_best",
    }
    ch.query_all_returns = [
        [],  # k0: no candidate
        [{**peer, "dist": 0.18}],  # stage A for the second row
        [
            {
                **peer,
                "scope_tags": [],
                "memory_id": "p1",
                "value": "User's personal best for 5k is 25 minutes",
                "pinned": 0,
                "run_id": "-",
                "valid_at": datetime(2023, 5, 23),
            }
        ],
    ]
    rows = [
        {
            "memory_id": "n0",
            "memory_key": "k0",
            "memory_type": "semantic",
            "value": "x",
            "valid_at": datetime(2023, 5, 30),
        },
        {
            "memory_id": "n1",
            "memory_key": "user_5k_personal_best_time",
            "memory_type": "semantic",
            "value": "User's personal best for 5k is 22 minutes",
            "valid_at": datetime(2023, 5, 30),
        },
    ]
    rep = await value_updates.link_value_updates(
        org="o",
        namespace="ns",
        rows=rows,
        embeddings_by_key={"k0": [0.1, 0.2], "user_5k_personal_best_time": [0.3, 0.4]},
        agent="a",
        ch=ch,
    )
    stage_a = [sql for sql, _ in ch.query_all_calls if "LIMIT {k:UInt32}" in sql]
    assert len(stage_a) == 2  # one per row
    assert all(_codes_first(sql) for sql in stage_a)
    stage_a_params = [p for sql, p in ch.query_all_calls if "LIMIT {k:UInt32}" in sql]
    assert all(p["max_dist"] == pytest.approx(0.25) for p in stage_a_params)
    assert rep.checked == 2 and len(rep.links) == 1 and writes == [["p1"]]


_EARLIER = '"User\'s personal best for 5k is 25 minutes"'
_PORTO = '"User moved to Porto"'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ch_holds", "head_holds", "stored_at_write", "retired"),
    [
        (_EARLIER, _PORTO, _PORTO, False),  # revised before the peer read
        (_PORTO, _EARLIER, _EARLIER, True),  # judged on the head, not ClickHouse's copy
        (_PORTO, _EARLIER, _PORTO, False),  # revised between the read and the write
        (_PORTO, _EARLIER, "scoped", False),  # rescoped between the read and the write
    ],
)
async def test_a_value_update_retires_its_peer_only_as_the_postgres_head_holds_it(
    monkeypatch, ch_holds: str, head_holds: str, stored_at_write: str, retired: bool
) -> None:
    """Under the Postgres authority stage B reads the candidates' heads, and the retirement
    lands only on a row that still holds the value judged: ClickHouse's copy of a key can
    trail its head, and a revision can commit before the write reads the row again."""
    import json
    from datetime import datetime

    from server.memory import store as memory_repo
    from server.memory.store import pg_memory
    from server.settings import settings

    peer = {"agent": "a", "user_id": "u", "session_id": "-", "memory_key": "user_running_pb"}
    writes: list[str] = []

    async def fake_write(org: str, ids: list[str], update: Any, **kw: Any) -> int:
        row = SimpleNamespace(
            **peer,
            memory_id=ids[0],
            namespace="ns",
            memory_type="semantic",
            value=json.loads(_EARLIER if stored_at_write == "scoped" else stored_at_write),
            pinned=0,
            tags=["scope:session"] if stored_at_write == "scoped" else [],
            status="active",
            superseded_by="",
        )
        if kw["skip"](row):
            return 0
        writes.append(row.memory_id)
        kw["on_written"]([{"memory_id": row.memory_id, "memory_key": row.memory_key}])
        return 1

    async def heads(keys: Any, **_k: Any) -> dict[Any, Any]:
        head = {**peer, "memory_id": "p1", "value": head_holds, "tags": []}
        return {0: {**head, "memory_type": "semantic", "valid_at": datetime(2023, 5, 23)}}

    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg_memory, "heads_by_keys", heads)
    monkeypatch.setattr(memory_repo, "write_versions_by_ids", fake_write)
    ch = StubCH()
    ch.query_all_returns = [
        [{**peer, "dist": 0.18}],  # stage A: ClickHouse's vectors
        [  # ClickHouse's copy of the row
            {
                **peer,
                "scope_tags": [],
                "memory_id": "p1",
                "value": ch_holds,
                "pinned": 0,
                "run_id": "-",
                "valid_at": datetime(2023, 5, 23),
            }
        ],
    ]
    row = {
        "memory_id": "n1",
        "memory_key": "user_5k_personal_best_time",
        "memory_type": "semantic",
        "value": '"User\'s personal best for 5k is 22 minutes"',
        "valid_at": datetime(2023, 5, 30),
        "source_class": "agent",
    }
    rep = await value_updates.link_value_updates(
        org="o",
        namespace="ns",
        rows=[row],
        embeddings_by_key={row["memory_key"]: [0.3, 0.4]},
        agent="a",
        ch=ch,
    )
    assert (rep.checked, rep.errors) == (1, 0)
    assert writes == (["p1"] if retired else [])
    assert [ln.older_id for ln in rep.links] == (["p1"] if retired else [])


def _bulk(entries: int) -> tuple[Any, list[Any], list[Any], list[list[float]]]:
    """`_bulk_conflict_verdicts`' arguments for `entries` semantic facts."""
    put = SimpleNamespace(
        org="o", namespace="n", agent="bot", user_id="-", session_id="-", run_id="-", valid_at=None
    )
    metas = [
        (
            SimpleNamespace(memory_type="semantic", memory_key=f"k{i}", valid_at=None),
            "U lives in Lisbon",
            [],
            None,
            None,
        )
        for i in range(entries)
    ]
    return put, metas, [(i, None, None, None) for i in range(entries)], [[0.1, 0.2]] * entries


def _no_reads(monkeypatch: pytest.MonkeyPatch, policy: str) -> list[str]:
    """The namespace's write configuration without ClickHouse: `policy`, a 0.85 conflict
    threshold, no allow-list. Returns the policy reads it served."""
    reads: list[str] = []

    async def read_policy(org: str, namespace: str, **_: Any) -> str:
        reads.append(namespace)
        return policy

    async def threshold(*_a: Any, **_k: Any) -> float:
        return 0.85

    async def no_allowlist(*_a: Any) -> dict[str, tuple[str, str]]:
        return {}

    monkeypatch.setattr(conflicts, "namespace_conflict_policy", read_policy)
    monkeypatch.setattr(conflicts, "_resolve_threshold", threshold)
    monkeypatch.setattr(conflicts, "_resolve_duplicate_threshold", threshold)
    monkeypatch.setattr(conflicts, "_allowlisted_keys", no_allowlist)
    return reads


@pytest.mark.asyncio
async def test_a_bulk_type_threshold_that_cannot_be_read_is_read_by_each_fact(
    monkeypatch,
) -> None:
    """The batch reads each type's threshold once; when that read fails, every fact's
    check reads it again rather than going unchecked."""
    from server.memory.app import bulk_set

    ch = StubCH()
    monkeypatch.setattr(conflicts, "get_client", lambda: ch)
    _no_reads(monkeypatch, "auto_reinforce")
    calls: list[str] = []

    async def threshold(
        org: str, namespace: str, memory_type: str | None = None, **_: Any
    ) -> float:
        calls.append(namespace)
        if len(calls) == 1:
            raise RuntimeError("the batch's read fails")
        return 0.85

    monkeypatch.setattr(conflicts, "_resolve_threshold", threshold)
    put, metas, pending, vectors = _bulk(2)
    out = await bulk_set._bulk_conflict_verdicts(
        put, [{}] * 2, metas, pending, vectors, floors={}, ns_row=None
    )
    assert set(out) == {0, 1}  # both checked
    assert len(calls) == 3  # the batch's failed read, then one per fact


@pytest.mark.asyncio
async def test_an_append_only_bulk_write_clears_every_entry_without_a_peer_read(
    monkeypatch,
) -> None:
    """Under `append_only` every entry of a bulk write is its own row, even beside a live
    row with its text, which any other policy would merge into: the batch reads the policy
    once and no entry issues a peer statement, as for a single write."""
    from server.memory.app import bulk_set

    ch = StubCH()
    same_text = {
        "memory_id": "p1",
        "memory_key": "earlier",
        "value": "U lives in Lisbon",
        "pinned": 0,
        "agent": "bot",
        "user_id": "-",
        "session_id": "-",
        "run_id": "-",
        "valid_at": None,
        "dist": 0.01,
        "scope_tags": [],
    }
    ch.query_all_returns = [[same_text]] * 20  # every peer statement would find it
    monkeypatch.setattr(conflicts, "get_client", lambda: ch)
    reads = _no_reads(monkeypatch, "append_only")
    put, metas, pending, vectors = _bulk(3)
    row = {"default_conflict_policy": "append_only"}
    out = await bulk_set._bulk_conflict_verdicts(
        put, [{}] * 3, metas, pending, vectors, floors={}, ns_row=row
    )
    assert [out[i].verdict for i in range(3)] == ["clear"] * 3
    assert reads == []  # the call's one namespace row decides it for every fact
    assert not [sql for sql, _ in ch.query_all_calls if "cosineDistance" in sql]


@pytest.mark.asyncio
async def test_a_bulk_write_naming_its_user_writes_a_restatement_of_another_users_pin(
    monkeypatch,
) -> None:
    """Bob's restatement of Alice's pinned value contradicts nothing and is written (the
    fake serves Alice's row to every statement)."""
    from server.memory.app import bulk_set

    ch = StubCH()
    pinned = {
        "memory_id": "p1",
        "memory_key": "earlier",
        "value": "U lives in Lisbon",
        "pinned": 1,
        "agent": "bot",
        "user_id": "alice",
        "session_id": "-",
        "run_id": "-",
        "valid_at": None,
        "dist": 0.01,
        "scope_tags": [],
    }
    ch.query_all_returns = [[pinned]] * 20
    monkeypatch.setattr(conflicts, "get_client", lambda: ch)
    _no_reads(monkeypatch, "auto_reinforce")
    put, metas, pending, vectors = _bulk(2)
    put.user_id = "bob"
    out = await bulk_set._bulk_conflict_verdicts(
        put, [{}] * 2, metas, pending, vectors, floors={}, ns_row=None
    )
    assert [out[i].verdict for i in range(2)] == ["clear", "clear"]


@pytest.mark.asyncio
async def test_a_policy_the_batch_cannot_read_is_read_by_each_fact(monkeypatch) -> None:
    """When the bulk call's one read of the namespace row fails (`ns_row=None`), every
    fact's check reads the policy itself, so an append_only namespace still keeps every
    entry."""
    from server.memory.app import bulk_set

    ch = StubCH()
    monkeypatch.setattr(conflicts, "get_client", lambda: ch)
    _no_reads(monkeypatch, "auto_reinforce")
    reads: list[str] = []

    async def read_policy(org: str, namespace: str, **_: Any) -> str:
        reads.append(namespace)
        return "append_only"

    monkeypatch.setattr(conflicts, "namespace_conflict_policy", read_policy)
    put, metas, pending, vectors = _bulk(2)
    out = await bulk_set._bulk_conflict_verdicts(
        put, [{}] * 2, metas, pending, vectors, floors={}, ns_row=None
    )
    assert [out[i].verdict for i in (0, 1)] == ["clear", "clear"]
    assert len(reads) == 2  # one per fact
    assert not [sql for sql, _ in ch.query_all_calls if "cosineDistance" in sql]


@pytest.mark.asyncio
async def test_the_postgres_gap_reach_resolves_from_the_calls_namespace_row(monkeypatch) -> None:
    """A type the verdicts left unresolved is resolved for the gap check from the row the
    call read (`_BulkWriteState.namespace_row`), with no second read of it."""
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState

    async def no_read(*_a: Any, **_k: Any) -> dict[str, Any]:
        raise AssertionError("the namespace row was read again")

    async def type_config(org: str, namespace: str, memory_type: str) -> TypeConfig:
        return TypeConfig(retention_days=0, dedup_threshold=None, hot_quota=0, conflict_policy="")

    monkeypatch.setattr("server.memory.store.conflicts.namespace_write_row", no_read)
    monkeypatch.setattr("server.memory.app.namespace_types.get_type_config", type_config)
    state = _BulkWriteState(namespace_row={"conflict_threshold": 0.7})
    row = {"org": "o", "namespace": "n", "memory_type": "semantic", "memory_key": "k"}
    state.embedding_rows = [{**row, "embedding": [0.1, 0.2], "tags": [], "session_id": "-"}]
    ((mt, key, _vector, reach, _scope),) = await bulk_set._reach_of(state)
    assert (mt, key) == ("semantic", "k")
    assert state.floors["semantic"] == (0.7, reach)


@pytest.mark.asyncio
async def test_a_bulk_entry_is_judged_at_the_gap_in_its_own_scope_key() -> None:
    """Each entry carries its row's scope key to the gap check, which pairs it only with
    gap rows of that key: a session's or a branch's entry is not judged as one that holds
    everywhere."""
    from server.memory.app import bulk_set
    from server.memory.app.bulk_rows import _BulkWriteState
    from server.memory.domain.fact_scope import EVERYWHERE_KEY

    state = _BulkWriteState()
    state.floors = {"semantic": (0.8, 0.2)}
    row = {"org": "o", "namespace": "n", "memory_type": "semantic", "session_id": "s"}
    state.embedding_rows = [
        {**row, "memory_key": key, "tags": tags, "embedding": [0.6, 0.8]}
        for key, tags in [
            ("a", []),
            ("b", ["scope:session"]),
            ("c", ["scope:branch", "repo:r", "branch:main"]),
        ]
    ]
    scopes = [e.scope for e in await bulk_set._reach_of(state)]
    assert scopes == [EVERYWHERE_KEY, ("session", "s"), ("branch", "r", "main")]


@pytest.mark.asyncio
async def test_a_bulk_call_reads_its_configuration_once_and_each_facts_peers_codes_first(
    monkeypatch,
) -> None:
    """The call reads the policy and the type's threshold once, and each fact its own
    peers codes-first: no statement serves several facts."""
    from server.memory.app import bulk_set

    ch = StubCH()
    monkeypatch.setattr(conflicts, "get_client", lambda: ch)
    # The threshold resolves for real, from the call's row and the type read below.
    resolve_threshold = conflicts._resolve_threshold
    reads = _no_reads(monkeypatch, "auto_reinforce")
    monkeypatch.setattr(conflicts, "_resolve_threshold", resolve_threshold)
    types: list[str] = []

    async def type_config(org: str, namespace: str, memory_type: str) -> TypeConfig:
        types.append(memory_type)
        return TypeConfig(retention_days=0, dedup_threshold=None, hot_quota=0, conflict_policy="")

    monkeypatch.setattr("server.memory.app.namespace_types.get_type_config", type_config)
    put, metas, pending, vectors = _bulk(3)
    row = {
        "default_conflict_policy": "auto_reinforce",
        "conflict_threshold": 0.85,
        "duplicate_threshold": 0.95,
    }
    out = await bulk_set._bulk_conflict_verdicts(
        put, [{}] * 3, metas, pending, vectors, floors={}, ns_row=row
    )
    assert set(out) == {0, 1, 2}
    # The namespace row the call read once serves the policy; the type is read once.
    assert reads == [] and types == ["semantic"]
    peer_reads = [(sql, p) for sql, p in ch.query_all_calls if "cosineDistance" in sql]
    assert sorted(p["self_key"] for _, p in peer_reads) == ["k0", "k1", "k2"]
    assert all(_codes_first(sql) for sql, _ in peer_reads)
    assert not [sql for sql, _ in ch.query_all_calls if "qidx" in sql]


@pytest.mark.asyncio
async def test_a_value_update_row_whose_peer_read_fails_counts_one_error_and_the_rest_link(
    monkeypatch,
) -> None:
    from datetime import datetime

    from server.memory import store as memory_repo

    writes: list[list[str]] = []

    async def fake_write(
        org: str, ids: list[str], update: Any, *, ch: Any = None, **_kw: Any
    ) -> int:
        writes.append(ids)
        _kw["on_written"]([{"memory_id": ids[0], "memory_key": "k"}])
        return len(ids)

    monkeypatch.setattr(memory_repo, "write_versions_by_ids", fake_write)
    old = {
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "user_running_personal_best",
        "memory_id": "p1",
        "value": "User's personal best for 5k is 25 minutes",
        "pinned": 0,
        "run_id": "-",
        "valid_at": datetime(2023, 5, 23),
    }

    class _CH(StubCH):
        async def query_all(self, sql: str, params: dict[str, Any] | None = None) -> Any:
            p = params or {}
            self.query_all_calls.append((sql, p))
            if p.get("self_key") == "broken":
                raise RuntimeError("the read fails")
            if "LIMIT {k:UInt32}" in sql:
                return [{**old, "dist": 0.18}]
            return [{**old, "scope_tags": []}] if "IN {ids:" in sql else []

    new = "User's personal best for 5k is 22 minutes"
    rows = [
        {
            "memory_id": f"n{i}",
            "memory_key": key,
            "memory_type": "semantic",
            "value": new,
            "valid_at": datetime(2023, 5, 30),
        }
        for i, key in enumerate(["broken", "user_5k_best", "user_5k_record"])
    ]
    ch = _CH()
    rep = await value_updates.link_value_updates(
        org="o",
        namespace="ns",
        rows=rows,
        embeddings_by_key={r["memory_key"]: [0.1, 0.2] for r in rows},
        agent="a",
        ch=ch,
    )
    assert rep.errors == 1 and [ln.newer_id for ln in rep.links] == ["n2"]
    assert writes == [["p1"]]


@pytest.mark.asyncio
async def test_a_set_fact_with_an_end_and_no_start_is_dated_by_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`memory.set` hands the conflict check the same date as `memory.bulk_set`: a fact
    with an end and no start, past or still to come, is dated a second before its end,
    so it does not retire a peer that starts at or after that end. Fails when an end
    still to come reaches the check undated."""
    from datetime import datetime

    from server.memory.app import set_commit

    seen: list[Any] = []

    class _Stop(Exception):
        pass

    async def check(**kw: Any) -> Any:
        seen.append(kw["new_valid_at"])
        raise _Stop

    async def cfg() -> Any:
        return SimpleNamespace(check_kwargs=lambda: {})

    monkeypatch.setattr(conflicts, "check_on_commit", check)
    for end in (datetime(2026, 3, 1), datetime(2099, 3, 1)):
        inp = SimpleNamespace(
            org="o",
            namespace="n",
            agent="bot",
            user_id="-",
            session_id="-",
            run_id="-",
            memory_type="semantic",
            memory_key="k0",
            tags=[],
            valid_at=None,
            valid_to=end,
        )
        w = SimpleNamespace(
            input=inp,
            retyped_from=None,
            memory_id="m",
            new_sha="s",
            serialized_value="Checkout uses Adyen until March",
            embedding=[0.1, 0.2],
            peer_rows=None,
        )
        with pytest.raises(_Stop):
            await set_commit._set_conflict_verdict(w, cfg())
    assert seen == [datetime(2026, 2, 28, 23, 59, 59), datetime(2099, 2, 28, 23, 59, 59)]


@pytest.mark.asyncio
async def test_a_bulk_fact_with_an_end_and_no_start_is_dated_by_its_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The conflict check orders a new fact against its peers by date, and keeps a peer
    dated after it. A fact with an end and no start, past or still to come, is dated a
    second before its end, so it does not retire a peer that starts at or after that
    end: the fact that replaced it, or a later plan. Fails when it reaches the check
    undated, which falls back to arrival order."""
    from datetime import datetime

    from server.memory.app import bulk_set

    seen: list[Any] = []

    async def check(**kw: Any) -> Any:
        seen.append(kw["new_valid_at"])
        return SimpleNamespace(verdict="clear", peers=[])

    async def no_floor(*_a: Any, **_k: Any) -> None:
        return None

    monkeypatch.setattr(conflicts, "check_on_commit", check)
    monkeypatch.setattr(bulk_set, "_type_floor", no_floor)
    put = SimpleNamespace(
        org="o", namespace="n", agent="bot", user_id="-", session_id="-", run_id="-"
    )
    for end in (datetime(2026, 3, 1), datetime(2099, 3, 1)):
        entry = SimpleNamespace(
            memory_type="semantic", memory_key="k0", valid_at=None, valid_to=end
        )
        await bulk_set._bulk_conflict_verdicts(
            put,
            [{}],
            [(entry, "Checkout uses Adyen until March", [], None, None)],
            [(0, None, None, None)],
            [[0.1, 0.2]],
            floors={},
            ns_row=None,
        )
    # An end still to come dates it too: a plan that starts after it is not retired.
    assert seen == [datetime(2026, 2, 28, 23, 59, 59), datetime(2099, 2, 28, 23, 59, 59)]
