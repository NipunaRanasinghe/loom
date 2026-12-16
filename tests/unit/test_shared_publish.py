"""The `shared.publish` jobs under the Postgres authority (server/memory/store/pg_shared.py)
and their send (server/memory/app/shared_publish.py): how a payload is indexed, what a
scrub leaves sendable, and what one send writes to ClickHouse. The scrubs' statements run
against Postgres in tests/integration/test_shared_heads_pg.py."""

from __future__ import annotations

import asyncio
import base64
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import numpy as np
import pytest
from clickhouse_connect.driver.binding import format_bind_value

from server.core import ch, jobs
from server.core.ch_params import FIELD_BYTES
from server.core.ch_writes import mirrored_insert_settings
from server.core.errors import ValidationError
from server.memory.app import shared_publish
from server.memory.store import pg_shared, vector_index
from server.memory.store.shared import SHARED_PERSISTED_COLS
from server.workers import pg_publish_jobs
from tests.unit import clickhouse_local

HEAD = UUID("00000000-0000-0000-0000-0000000000aa")
SOURCE = UUID("00000000-0000-0000-0000-0000000000bb")
ENTRY = "o/ns/agent/alice/-/k"
PROMOTED = datetime(2026, 1, 1)  # naive UTC, as a payload decodes it
MODEL = "model-a"


def _row(version: int = 5, **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(SHARED_PERSISTED_COLS, "")
    row.update(
        org="o",
        namespace="ns",
        memory_key="k",
        value="the shared value",
        memory_type="fact",
        confidence=0.9,
        promoted_from=[ENTRY],
        promoted_from_candidate_id=None,
        promoted_at=PROMOTED,
        reversible_until=None,
        superseded_by=None,
        tombstoned_at=None,
        version=version,
    )
    row.update(over)
    return row


def _vector(version: int = 5, *, floats: Sequence[float] = (0.5, -0.25)) -> dict[str, Any]:
    return {
        "org": "o",
        "namespace": "ns",
        "agent": "_shared",
        "user_id": "-",
        "session_id": "-",
        "memory_key": "k",
        "memory_type": "fact",
        "scope": "shared",
        "content_excerpt": "the shared value",
        "content_sha256": "sha",
        "embedding_model": MODEL,
        "embedding_dim": len(floats),
        "embedding": list(floats),
        "confidence": 0.9,
        "tombstoned_at": None,
        "created_at": PROMOTED,
        "source_class": "user",
        "version": version,
    }


def _job(payload: dict[str, Any], namespace: str = "ns") -> jobs.Job:
    return jobs.Job(
        org="o",
        id=uuid4(),
        kind=pg_shared.KIND,
        namespace=namespace,
        payload=payload,
        attempts=1,
        token=1,
        created_at=PROMOTED,
        deadline=10**9,
    )


def _payload(row: dict[str, Any] | None = None, **kw: Any) -> dict[str, Any]:
    kw.setdefault("sources", {ENTRY: SOURCE})
    return pg_shared.job_payload("ns", HEAD, row or _row(), **kw)


class _CH:
    """A ClickHouse that records each insert and statement, answers the vectors a case
    says it holds, and counts one row for every delete."""

    def __init__(self, *, live: Sequence[dict[str, Any]] = (), newest: int | None = None) -> None:
        self.inserts: list[tuple[str, list[dict[str, Any]], dict[str, Any] | None]] = []
        self.statements: list[tuple[str, dict[str, Any]]] = []
        self.live = list(live)
        self.newest = newest

    async def insert(self, table: str, rows: Any, settings: Any = None) -> None:
        self.inserts.append((table, list(rows), settings))

    async def query_all(self, sql: str, params: Any = None, **_: Any) -> list[dict[str, Any]]:
        self.statements.append((sql, dict(params or {})))
        if "max(version)" in sql:
            if self.newest is None:
                return []
            return [{"namespace": "ns", "memory_key": "k", "v": self.newest}]
        if "tombstoned_at IS NULL" in sql:
            return self.live
        return []

    async def query_one(self, sql: str, params: Any = None, **_: Any) -> dict[str, Any]:
        self.statements.append((sql, dict(params or {})))
        return {"n": 1}

    async def execute(self, sql: str, params: Any = None, **_: Any) -> None:
        self.statements.append((sql, dict(params or {})))

    def rows(self, table: str) -> list[dict[str, Any]]:
        return [r for t, rows, _ in self.inserts if t == table for r in rows]


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> _CH:
    """The send's ClickHouse, with each key's head at version 5 and the index off."""
    fake = _CH()
    monkeypatch.setattr(ch, "get_client", lambda: fake)
    monkeypatch.setattr(shared_publish, "_model", lambda: MODEL)

    async def no_targets(rows: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(vector_index, "read_targets", no_targets)
    heads(monkeypatch, 5)
    return fake


def heads(monkeypatch: pytest.MonkeyPatch, version: int | None) -> None:
    async def head_versions(keys: Any) -> dict[tuple[str, str, str], int]:
        return {} if version is None else dict.fromkeys(keys, version)

    monkeypatch.setattr(pg_shared, "head_versions", head_versions)


# -- the payload ---------------------------------------------------------------------------


def test_a_job_is_indexed_under_its_head_and_its_source_with_the_sources_user() -> None:
    index = jobs._indexed(_payload(vector=_vector()))
    assert sorted(zip(index.memory_ids, index.memory_users, strict=True)) == [
        (HEAD, "alice"),
        (SOURCE, "alice"),
    ]
    assert set(index.memory_namespaces) == {"ns"}


def test_a_version_only_head_is_indexed_under_no_user() -> None:
    row = _row(promoted_from=[], value="", tombstoned_at=PROMOTED)
    index = jobs._indexed(pg_shared.job_payload("ns", HEAD, row))
    assert (index.memory_ids, index.memory_users) == ([HEAD], ["-"])


def test_head_and_sources_are_named_outside_the_maps_the_scrubs_edit() -> None:
    payload = _payload()
    assert payload["head"] == str(HEAD) and payload["sources"] == [str(SOURCE)]
    # The scrubs set `memories` alone (`jobs._SCRUB_MEMORIES`, `_SCRUB_USER`).
    for sql in (jobs._SCRUB_MEMORIES, jobs._SCRUB_USER):
        assert "'{memories}'" in sql.replace("{{", "{").replace("}}", "}")
        assert "'head'" not in sql and "'sources'" not in sql


@pytest.mark.parametrize(
    "scrub",
    [
        pytest.param(lambda m: m["ns"]["alice"].pop(str(HEAD)), id="the key's"),
        pytest.param(lambda m: m["ns"]["alice"].pop(str(SOURCE)), id="the source's"),
        pytest.param(lambda m: m["ns"].pop("alice"), id="the user's"),
        pytest.param(lambda m: m.pop("ns"), id="the namespace's"),
    ],
)
def test_a_job_any_scrub_reached_sends_nothing(scrub: Any) -> None:
    payload = _payload(vector=_vector())
    assert pg_shared.unpack(_job(payload)) is not None
    scrub(payload["memories"])
    assert pg_shared.unpack(_job(payload)) is None


@pytest.mark.skipif(clickhouse_local.CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_packed_vector_is_the_bfloat16_clickhouse_narrows_each_float32_to() -> None:
    # Float32 bit patterns whose lower half is past a half, a tie above an odd upper half,
    # negative, and zero: rounding to nearest would raise the first two.
    bits = [0x3F808001, 0x3F818000, 0xBF80FFFF, 0x3F800000]
    floats = np.asarray(bits, dtype="<u4").view("<f4").tolist()
    (narrowed,) = clickhouse_local.run(
        [],
        "SELECT arrayMap(x -> reinterpretAsUInt16(toBFloat16(x)), {v:Array(Float32)}) AS h",
        {"v": floats},
    )
    packed = pg_shared.pack_vector(floats)
    assert np.frombuffer(base64.b64decode(packed), dtype="<u2").tolist() == narrowed["h"]
    # A second pack of what came back is the same bytes: every resend sends one vector.
    assert pg_shared.pack_vector(pg_shared.unpack_vector(packed)) == packed


def test_a_value_postgres_cannot_store_is_refused() -> None:
    with pytest.raises(ValidationError, match="NUL"):
        _payload(_row(value="a\x00b"))


# -- the send ------------------------------------------------------------------------------


async def test_a_send_is_one_shared_insert_and_one_vector_and_nothing_else(client: _CH) -> None:
    await shared_publish.send([_job(_payload(vector=_vector()))])
    assert [t for t, _, _ in client.inserts] == ["loom.memory_embeddings", "loom.shared"]
    shared = client.inserts[1]
    assert shared[2] == mirrored_insert_settings()
    assert shared[1][0]["value"] == "the shared value" and shared[1][0]["version"] == 5
    (vector,) = client.rows("loom.memory_embeddings")
    assert vector["embedding_dim"] == 2 and vector["version"] == 5
    assert vector["scope"] == "shared" and vector["agent"] == "_shared"
    assert vector["embedding"] == [0.5, -0.25]


async def test_a_resend_inserts_the_same_vector_at_the_same_version(client: _CH) -> None:
    job = _job(_payload(vector=_vector()))
    await shared_publish.send([job])
    await shared_publish.send([job])
    first, second = client.rows("loom.memory_embeddings")
    assert first["embedding"] == second["embedding"] and first["version"] == second["version"]
    assert second["embedding_dim"] > 0


@pytest.mark.parametrize("held, sent", [(None, True), (4, True), (5, False), (6, False)])
async def test_a_stub_goes_only_where_clickhouse_holds_no_vector_at_its_version_or_above(
    client: _CH, held: int | None, sent: bool
) -> None:
    client.newest = held
    stub = {**_vector(), "embedding": [], "embedding_dim": 0, "embedding_model": ""}
    await shared_publish.send([_job(_payload(vector=stub))])
    vectors = client.rows("loom.memory_embeddings")
    assert bool(vectors) is sent
    if sent:
        assert vectors[0]["embedding_model"] == MODEL and vectors[0]["embedding_dim"] == 0
    assert client.rows("loom.shared")  # the row goes whatever the vector does


async def test_a_live_row_no_longer_its_keys_head_goes_without_its_vector(
    client: _CH, monkeypatch: pytest.MonkeyPatch
) -> None:
    heads(monkeypatch, 6)
    await shared_publish.send([_job(_payload(vector=_vector()))])
    assert client.rows("loom.shared") and not client.rows("loom.memory_embeddings")
    heads(monkeypatch, None)  # the head is gone
    await shared_publish.send([_job(_payload(vector=_vector()))])
    assert not client.rows("loom.memory_embeddings")


async def test_a_tombstone_retires_the_current_models_vector_at_its_own_version(
    client: _CH,
) -> None:
    gone = datetime(2026, 2, 1)
    await shared_publish.send([_job(_payload(_row(7, tombstoned_at=gone)))])
    (retired,) = client.rows("loom.memory_embeddings")
    assert (retired["version"], retired["embedding_model"]) == (7, MODEL)
    assert retired["tombstoned_at"] == gone and retired["embedding_dim"] == 0
    # In the month the key's vector was written, where the live one is.
    assert retired["created_at"] == PROMOTED
    (row,) = client.rows("loom.shared")
    assert row["tombstoned_at"] == gone and row["value"] == "the shared value"


async def test_a_tombstone_retires_every_live_vector_below_it(client: _CH) -> None:
    gone = datetime(2026, 2, 1)
    other = {**_vector(4), "embedding_model": "model-b", "embedding": [0.1, 0.2]}
    later = {**_vector(9), "embedding_model": "model-c"}
    client.live = [other, later]
    await shared_publish.send([_job(_payload(_row(7, tombstoned_at=gone)))])
    vectors = client.rows("loom.memory_embeddings")
    by_model = {v["embedding_model"]: v for v in vectors}
    # Another model's vector is sent again retired at the tombstone's version, the current
    # model's retired row beside it; a newer write's vector is left alone.
    assert set(by_model) == {"model-b", MODEL}
    assert by_model["model-b"]["version"] == 7 and by_model["model-b"]["tombstoned_at"] == gone
    assert by_model["model-b"]["embedding"] == [0.1, 0.2]


async def test_a_version_only_head_deletes_below_it_and_retires_the_vector(client: _CH) -> None:
    row = _row(8, promoted_from=[], value="", tombstoned_at=datetime(2026, 2, 1))
    await shared_publish.send([_job(pg_shared.job_payload("ns", HEAD, row))])
    assert not client.rows("loom.shared")
    (retired,) = client.rows("loom.memory_embeddings")
    assert retired["version"] == 8 and retired["tombstoned_at"] is not None
    deletes = [(sql, p) for sql, p in client.statements if sql.startswith("DELETE")]
    assert [sql.split()[2] for sql, _ in deletes] == ["loom.shared", "loom.shared_versions"]
    assert all(p["keys"] == ["k"] and p["versions"] == [8] for _, p in deletes)
    assert all("version < transform(" in sql for sql, _ in deletes)
    # The counts that decide each delete see what another replica just wrote.
    counts = [sql for sql, _ in client.statements if sql.startswith("SELECT count()")]
    assert len(counts) == 2 and all("select_sequential_consistency = 1" in s for s in counts)


async def test_many_long_keys_go_in_statements_each_within_one_bound_field(client: _CH) -> None:
    """ClickHouse refuses a bound field past `http_max_field_value_size`."""
    pins = {f"key-{i:05}-" + "x" * 40: i for i in range(4000)}
    await pg_shared.delete_below("o", "ns", pins, ch=client)
    deletes = [p for sql, p in client.statements if sql.startswith("DELETE FROM loom.shared ")]
    assert len(deletes) > 1
    assert {k: v for p in deletes for k, v in zip(p["keys"], p["versions"], strict=True)} == pins
    client.statements.clear()
    await pg_shared.live_vectors([("o", "ns", k) for k in pins], ch=client)
    reads = [p["keys"] for _, p in client.statements]
    assert len(reads) > 1 and sum(len(keys) for keys in reads) == len(pins)
    for p in [*deletes, *({"keys": keys} for keys in reads)]:
        assert len(format_bind_value(p["keys"]).encode()) <= FIELD_BYTES


async def test_a_scrubbed_job_and_a_repairs_job_send_nothing(client: _CH) -> None:
    scrubbed = _payload(vector=_vector())
    scrubbed["memories"]["ns"]["alice"].pop(str(SOURCE))
    repair = {"head": str(HEAD), "memories": {"ns": {"-": {str(HEAD): {}}}}}
    await shared_publish.send([_job(scrubbed), _job(repair)])
    assert client.inserts == [] and client.statements == []


async def test_a_batch_of_many_namespaces_is_one_insert_a_table(client: _CH) -> None:
    batch = []
    for i in range(150):
        ns = f"ns{i}"
        row = _row(namespace=ns, promoted_from=[f"o/{ns}/agent/alice/-/k"])
        vector = {**_vector(), "namespace": ns}
        batch.append(_job(pg_shared.job_payload(ns, uuid4(), row, vector=vector), ns))
    await shared_publish.send(batch)
    assert [t for t, _, _ in client.inserts] == ["loom.memory_embeddings", "loom.shared"]
    assert all(len(rows) == 150 for _, rows, _ in client.inserts)
    # One read of the batch's heads.
    assert all("max(version)" not in sql for sql, _ in client.statements)


async def test_a_failed_insert_fails_the_send(client: _CH, monkeypatch: pytest.MonkeyPatch) -> None:
    """A marker insert that fails after the rows landed fails `ch.insert`, so the send,
    and the loop retries the job."""

    async def refused(table: str, rows: Any, settings: Any = None) -> None:
        raise RuntimeError("the markers' transaction failed")

    monkeypatch.setattr(client, "insert", refused)
    with pytest.raises(RuntimeError):
        await shared_publish.send([_job(_payload(vector=_vector()))])


def test_a_row_short_of_a_column_is_refused_before_the_insert() -> None:
    fake = _CH()
    row = _row()
    del row["rationale"]
    with pytest.raises(ValueError, match="not a full version row"):
        asyncio.run(pg_shared.insert_rows([row], ch=fake))
    assert fake.inserts == []


async def test_the_publish_loop_retries_a_batch_whose_send_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    retried: list[Any] = []

    async def send(batch: Sequence[jobs.Job]) -> None:
        raise RuntimeError("ClickHouse refused the insert")

    async def fail_many(batch: Sequence[jobs.Job], error: str, delays: Any) -> int:
        retried.append((list(batch), error))
        return len(batch)

    async def complete_many(batch: Sequence[jobs.Job]) -> int:
        raise AssertionError("a failed send completes nothing")

    async def refused_nothing(e: BaseException, *, probe: bool) -> bool:
        return False

    from server.core import ch_errors

    monkeypatch.setattr(jobs, "fail_many", fail_many)
    monkeypatch.setattr(jobs, "complete_many", complete_many)
    monkeypatch.setattr(ch_errors, "refused_nothing", refused_nothing)
    job = _job(_payload(vector=_vector()))
    publisher = pg_publish_jobs.Publisher(pg_shared.KIND, "loom.shared", send=send)
    result = pg_publish_jobs.PublishRun()
    assert await pg_publish_jobs._publish(publisher, [job], result)
    assert retried == [([job], "RuntimeError")]
