"""Async embedding worker — fills stub rows with computed embeddings."""

from __future__ import annotations

import asyncio
import logging
import sys
import uuid
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
sys.path.insert(0, str(ROOT))

from server.core.hashing import sha256_value  # noqa: E402
from server.core.vectors.placeholders import placeholder  # noqa: E402
from server.memory.workers.embedding import (  # noqa: E402
    EmbeddingWorkerConfig,
    run_pass,
)
from server.settings import settings  # noqa: E402
from tests.integration._resources import unique_org  # noqa: E402

# A stub's vectors: the zero placeholder at the served width, as async writes store it.
PLACEHOLDER = placeholder(settings.embedding_dim)

ORG = unique_org("embwk")


# ch_client fixture comes from tests/conftest.py (env-aware so Cloud runs work)


@pytest.fixture(autouse=True)
async def _ch_connected():
    """Function-scoped — see test_auto_promote. pytest-asyncio's per-test
    loop closes the async CH singleton's connection under module
    scoping.

    Also resets the embedder cache: OpenAIEmbedder holds a
    httpx.AsyncClient bound to the test's event loop; without reset
    the second test reuses a closed client and the worker's
    embedder.embed() raises 'Event loop is closed', which
    embedding_worker catches and tags as 'retry' — leaving the stub
    unfilled and the search-after assertion failing."""
    from server.core.ch import get_client
    from server.embedding import embedder as _embedder_mod

    _embedder_mod.reset()
    ch = get_client()
    await ch.connect()
    yield
    await ch.disconnect()


def _embedding_dim(ch_client, ns: str, memory_key: str) -> int:
    """Return the LARGEST embedding_dim seen across all rows for this
    (org, ns, memory_key) tuple.

    The stub inserts under `embedding_model='fake-ngram-1024'` (the dev
    value); the worker writes the replacement under whatever the
    live embedder reports (`text-embedding-3-small` in production).
    Because `embedding_model` is part of ORDER BY for
    loom.memory_embeddings, those two rows DON'T collapse under FINAL.
    Returning the max means "did the worker fill ANY row" rather than
    "did the stub get rewritten in place."
    """
    rows = ch_client.query(
        """
        SELECT max(embedding_dim) FROM loom.memory_embeddings FINAL
        WHERE org = {org:String} AND namespace = {ns:String}
          AND memory_key = {k:String}
        """,
        parameters={"org": ORG, "ns": ns, "k": memory_key},
    ).result_rows
    return int(rows[0][0]) if rows and rows[0][0] is not None else -1


@pytest.mark.asyncio
async def test_stub_inserted_directly_gets_embedded(
    control_plane_url: str,
    ch_client,
) -> None:
    """Insert a stub embedding row directly (simulating what the async-mode
    memory.set writes), then run the worker, verify it's filled in."""
    ns = f"emb-{uuid.uuid4().hex[:6]}"
    await _seed_memory_row(ns, "pending_k", "clickhouse columnar speed")
    ch_client.command(
        """
        INSERT INTO loom.memory_embeddings
          (org, namespace, agent, user_id, session_id, memory_key,
           memory_type, scope, content_excerpt, content_sha256, embedding_model,
           embedding_dim, embedding, memory_key_embedding, tombstoned_at, created_at)
        VALUES ({org:String}, {ns:String}, 'w', '-', '-', 'pending_k',
                'semantic', 'private', 'clickhouse columnar speed', {sha:FixedString(64)},
                'fake-ngram-1024', 0, {ph:Array(BFloat16)}, {ph:Array(BFloat16)}, NULL,
                now() - INTERVAL 1 MINUTE)
        """,
        parameters={
            "org": ORG,
            "ns": ns,
            "ph": PLACEHOLDER,
            "sha": sha256_value("clickhouse columnar speed"),
        },
    )
    assert _embedding_dim(ch_client, ns, "pending_k") == 0  # stub

    result = await run_pass(
        EmbeddingWorkerConfig(
            org_filter=ORG,
            namespace_filter=ns,
        )
    )
    # The CI control plane boots with LOOM_BACKGROUND_WORKERS=off: nothing else
    # drains stubs, so THIS pass is the one that embeds the row and the count
    # is exact.
    assert result.embedded_count >= 1, f"the pass embedded nothing: {result!r}"

    # CH Cloud ReplacingMergeTree(created_at) FINAL needs a beat after
    # the worker writes the replacement row before the read collapses
    # to the populated version. Spin until embedding_dim > 0 or 5s.
    import time as _time

    deadline = _time.monotonic() + 5.0
    while _time.monotonic() < deadline:
        if _embedding_dim(ch_client, ns, "pending_k") > 0:
            break
        await asyncio.sleep(0.1)
    assert _embedding_dim(ch_client, ns, "pending_k") > 0


async def _seed_memory_row(ns: str, key: str, value: str, /, **over: Any) -> None:
    """The memory row an async-mode memory.set writes beside its stub: the worker
    fills only stubs whose head may keep a vector, and a stub with no head is an
    orphan. `over` replaces columns of the row."""
    import json
    from datetime import UTC, datetime

    from server.core.ch import get_client
    from server.memory import store as M

    ch = get_client()
    await ch.connect()  # the shared client the worker pass uses next: left connected
    row = M.build_first_version_row(
        {
            "org": ORG,
            "namespace": ns,
            "agent": "w",
            "user_id": "-",
            "session_id": "-",
            "memory_key": key,
            "memory_type": "semantic",
            "value": json.dumps(value),
            "value_json": "{}",
            "content_sha256": sha256_value(value),
            "confidence": 1.0,
            "actor": "process:itest",
            "source_class": "asserted",
            "version": M.next_version(),
            **over,
        },
        now=datetime.now(UTC).replace(tzinfo=None),
    )
    await M.insert_memory_versions([row], ch=ch)


@pytest.mark.asyncio
async def test_stub_invisible_to_search_until_embedded(
    control_plane_url: str,
    ch_client,
) -> None:
    """memory.search filter `embedding_dim > 0` hides stubs.

    With LOOM_BACKGROUND_WORKERS=off on the CI server no worker tick races the
    `before == []` read: the stub stays a stub until this test's own `run_pass`.
    """
    from loom import Agent

    ns = f"emb-srch-{uuid.uuid4().hex[:6]}"
    await _seed_memory_row(ns, "pending", "distinctive query content here")
    ch_client.command(
        """
        INSERT INTO loom.memory_embeddings
          (org, namespace, agent, user_id, session_id, memory_key,
           memory_type, scope, content_excerpt, content_sha256, embedding_model,
           embedding_dim, embedding, memory_key_embedding, tombstoned_at, created_at)
        VALUES ({org:String}, {ns:String}, 'w', '-', '-', 'pending',
                'semantic', 'private', 'distinctive query content here', {sha:FixedString(64)},
                'fake-ngram-1024', 0, {ph:Array(BFloat16)}, {ph:Array(BFloat16)}, NULL, now())
        """,
        parameters={
            "org": ORG,
            "ns": ns,
            "ph": PLACEHOLDER,
            "sha": sha256_value("distinctive query content here"),
        },
    )

    async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
        # Pre-worker: no hits because embedding_dim=0 filtered out
        before = await a.memory.search("distinctive query content")
        assert before == []

    await run_pass(
        EmbeddingWorkerConfig(
            org_filter=ORG,
            namespace_filter=ns,
        )
    )

    # Spin on memory.search until the worker's replacement row collapses
    # via FINAL — ReplacingMergeTree visibility lag on Cloud, ~100-500ms.
    found = False
    for _ in range(50):
        async with Agent(org=ORG, namespace=ns, agent="w", base_url=control_plane_url) as a:
            after = await a.memory.search("distinctive query content")
        if any(h.memory_key == "pending" for h in after):
            found = True
            break
        await asyncio.sleep(0.1)
    assert found, "embedded stub never surfaced in memory.search within 5s"


@pytest.mark.asyncio
async def test_empty_pending_queue_is_safe() -> None:
    """run_pass with no pending stubs returns 0, doesn't error."""
    result = await run_pass(
        EmbeddingWorkerConfig(
            org_filter=f"isolated-{uuid.uuid4().hex[:6]}",
        )
    )
    assert result.embedded_count == 0


@pytest.mark.asyncio
async def test_records_worker_status() -> None:
    from server.workers.status import get_registry

    reg = get_registry()
    reg.reset()
    await run_pass(
        EmbeddingWorkerConfig(
            org_filter=f"x-{uuid.uuid4().hex[:6]}",
        )
    )
    snap = reg.snapshot()
    assert "embedding_worker" in snap
    s = snap["embedding_worker"]
    assert s["last_run_at"] is not None
    assert "embedded_count" in s["last_outcome"]


@pytest.mark.asyncio
async def test_worker_replacement_never_outranks_a_later_write(
    control_plane_url: str,
    ch_client,
) -> None:
    """The fence: a memory rewritten between the worker's stub SELECT and its
    INSERT must win under FINAL. Simulated by handing the worker a stale
    snapshot of the stub after a newer row for the same key has landed."""
    from server.memory import store as memory_repo

    ns = f"emb-fence-{uuid.uuid4().hex[:6]}"
    model = "fake-ngram-1024"

    def _insert(text: str, version: int) -> None:
        ch_client.command(
            """
            INSERT INTO loom.memory_embeddings
              (org, namespace, agent, user_id, session_id, memory_key,
               memory_type, scope, content_excerpt, content_sha256, embedding_model,
               embedding_dim, embedding, memory_key_embedding, tombstoned_at, created_at,
               version)
            VALUES ({org:String}, {ns:String}, 'w', '-', '-', 'fenced_k',
                    'semantic', 'private', {text:String}, {sha:FixedString(64)}, {model:String},
                    0, {ph:Array(BFloat16)}, {ph:Array(BFloat16)}, NULL,
                    now() - INTERVAL 1 MINUTE, {v:UInt64})
            """,
            parameters={
                "org": ORG,
                "ns": ns,
                "text": text,
                "sha": sha256_value(text),
                "model": model,
                "v": version,
                "ph": PLACEHOLDER,
            },
        )

    _insert("v1 text", 1_000_000)
    # The worker reads the stub now...
    snapshot = await memory_repo.find_embedding_stubs(
        batch_size=10, max_attempts=5, org_filter=ORG, namespace_filter=ns, exclude_orgs=frozenset()
    )
    assert [r["content_excerpt"] for r in snapshot] == ["v1 text"]
    # ...and a memory.set rewrites the memory before the worker writes.
    _insert("v2 text", 2_000_000)

    async def _stale(**kw):
        return [dict(r) for r in snapshot]

    original = memory_repo.find_embedding_stubs
    memory_repo.find_embedding_stubs = _stale  # type: ignore[assignment]
    try:
        await run_pass(EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns))
    finally:
        memory_repo.find_embedding_stubs = original  # type: ignore[assignment]

    rows = ch_client.query(
        """
        SELECT content_excerpt, embedding_dim, version FROM loom.memory_embeddings FINAL
        WHERE org = {org:String} AND namespace = {ns:String} AND memory_key = 'fenced_k'
          AND embedding_model = {model:String}
        """,
        parameters={"org": ORG, "ns": ns, "model": model},
    ).result_rows
    # Only the embedder the control plane runs may differ in model name; with
    # the fake embedder the replacement lands under the same key and must lose.
    assert rows, "the row vanished"
    text, dim, version = rows[0]
    assert text == "v2 text", f"stale re-embed won: {rows}"
    # The fence's invariant is that the STALE replacement (v1 text at
    # 1_000_001) never outranks the later write. With no other worker on the
    # table (the CI server runs LOOM_BACKGROUND_WORKERS=off)
    # the v2 stub is untouched and the surviving version is exactly its own.
    assert int(version) == 2_000_000, f"stale re-embed won or a later write was outranked: {rows}"


# ------------------------------------------- a write that stores no vector queues its row


def _model() -> str:
    """The model the deployment embeds under: a stub of another model is never filled."""
    from server.embedding import get_embedder

    return get_embedder().model_name


_HEADS = """
SELECT memory_key, agent, memory_type, value, tags, status, source_class,
       toString(content_sha256) AS content_sha256, created_at, version
FROM loom.memory FINAL
WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
ORDER BY memory_key
"""
_VECTORS = """
SELECT memory_key, agent, memory_type, content_excerpt AS value, tags, status, source_class,
       toString(content_sha256) AS content_sha256, created_at, version,
       embedding_model, embedding_dim, embed_attempts
FROM loom.memory_embeddings FINAL
WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
ORDER BY memory_key, embedding_model
"""
# What a stub carries from its memory row, column for column.
_MIRRORED = (
    "memory_key",
    "agent",
    "memory_type",
    "value",
    "tags",
    "status",
    "source_class",
    "content_sha256",
    "created_at",
    "version",
)


def _rows(ch_client: Any, sql: str, org: str, ns: str) -> list[dict[str, Any]]:
    found = ch_client.query(sql, parameters={"org": org, "ns": ns}).named_results()
    return [dict(row) for row in found]


def _queued_by_the_writer(ch_client: Any, org: str, ns: str) -> list[dict[str, Any]]:
    """The namespace's live embedding rows, each checked as the stub of its memory row:
    no vector, no attempt, the deployment's model, and every mirrored column the head's."""
    heads = {h["memory_key"]: h for h in _rows(ch_client, _HEADS, org, ns)}
    stubs = _rows(ch_client, _VECTORS, org, ns)
    for stub in stubs:
        assert (stub["embedding_dim"], stub["embed_attempts"]) == (0, 0), stub
        assert stub["embedding_model"] == _model(), stub
        head = heads[stub["memory_key"]]
        assert {c: stub[c] for c in _MIRRORED} == {c: head[c] for c in _MIRRORED}
    return stubs


def _excerpt_of(head: dict[str, Any]) -> str:
    """The `content_excerpt` `memory.set` stores for a memory row: its value clipped,
    with its key."""
    from server.memory.domain.embed_text import embedding_texts
    from server.memory.store.rows import parse_memory_value

    raw = head["value"]
    return embedding_texts(head["memory_type"], parse_memory_value(raw), raw, head["memory_key"])[0]


async def _one_pass_embeds(
    ch_client: Any, org: str, ns: str, keys: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    """One worker pass fills every stub of `keys` one version above it, and the orphan
    scan finds nothing to repair."""
    stubs = {s["memory_key"]: s for s in _rows(ch_client, _VECTORS, org, ns)}
    with caplog.at_level(logging.WARNING, logger="server.memory.workers.embedding"):
        result = await run_pass(EmbeddingWorkerConfig(org_filter=org, namespace_filter=ns))
    assert result.reconciled == [] and "NO embedding row" not in caplog.text
    embedded = sorted(row["memory_key"] for row in result.embedded)
    assert embedded == sorted(keys), f"the pass did not embed the queued rows: {result!r}"
    filled = _rows(ch_client, _VECTORS, org, ns)
    assert [(v["memory_key"], v["embedding_dim"] > 0) for v in filled] == [
        (key, True) for key in sorted(keys)
    ]
    for vector in filled:
        assert vector["version"] == stubs[vector["memory_key"]]["version"] + 1


def _embedded_by_the_writer(ch_client: Any, org: str, ns: str) -> list[dict[str, Any]]:
    """The namespace's live embedding rows, each checked as the search document memory.set
    writes for its memory row: a vector under the deployment's model, the head's version
    and served columns, and the head's text as memory.set stores it."""
    heads = {h["memory_key"]: h for h in _rows(ch_client, _HEADS, org, ns)}
    vectors = _rows(ch_client, _VECTORS, org, ns)
    served = [c for c in _MIRRORED if c != "value"]
    for vector in vectors:
        assert vector["embedding_dim"] > 0 and vector["embedding_model"] == _model(), vector
        head = heads[vector["memory_key"]]
        assert {c: vector[c] for c in served} == {c: head[c] for c in served}
        assert vector["value"] == _excerpt_of(head)
    return vectors


async def _nothing_left_to_embed(ch_client: Any, org: str, ns: str) -> None:
    """A worker pass finds no stub to fill and no orphan to repair in `ns`."""
    result = await run_pass(EmbeddingWorkerConfig(org_filter=org, namespace_filter=ns))
    assert (result.embedded, result.reconciled) == ([], []), result


@pytest.mark.asyncio
async def test_a_copied_memory_is_embedded_by_its_writer(
    control_plane_url: str, ch_client: Any
) -> None:
    """memory.copy_to stores the copy with its search document, as memory.set does: a
    search finds it when the call answers, with no worker pass and no stub to fill."""
    from tests.integration.test_copy_rule_preview import _Pair

    pair = _Pair(control_plane_url)
    pair.write("share/deploy", "the staging cluster drains before a deploy")
    pair.copy("share/deploy")

    vectors = _embedded_by_the_writer(ch_client, pair.org, pair.team)
    assert [v["memory_key"] for v in vectors] == ["share/deploy"]
    assert vectors[0]["source_class"] == "imported" and vectors[0]["status"] == "active"
    await _nothing_left_to_embed(ch_client, pair.org, pair.team)


@pytest.mark.asyncio
async def test_a_promoted_memory_is_embedded_by_its_writer(
    control_plane_url: str, ch_client: Any
) -> None:
    """memory.cross_promote, the administrator's copy addressed by id."""
    from tests.integration.test_copy_rule_preview import _Pair, ok, person

    pair = _Pair(control_plane_url)
    source_id = pair.write("share/pager", "the pager escalates after ten minutes")["memory_id"]
    admin = person(pair.org, [pair.team, pair.source], "alice", "admin")
    body = {
        "from_org": pair.org,
        "from_namespace": pair.source,
        "from_memory_id": source_id,
        "to_namespace": pair.team,
        "target_key": "promoted/pager",
    }
    assert ok(control_plane_url, admin, "memory.cross_promote", body)["promoted"] is True

    vectors = _embedded_by_the_writer(ch_client, pair.org, pair.team)
    assert [v["memory_key"] for v in vectors] == ["promoted/pager"]
    await _nothing_left_to_embed(ch_client, pair.org, pair.team)


@pytest.mark.asyncio
async def test_a_copy_rule_run_queues_each_proposal(
    control_plane_url: str, ch_client: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """A copy rule's run proposes each match. The proposal's stub carries `proposed`, so
    its vector is not served before a review accepts it."""
    from tests.integration.test_copy_rule_run import _Run

    pair = _Run(control_plane_url, ch_client)
    pair.write("share/deploys", "deploys go out on tuesdays")
    pair.write("share/invoices", "invoices close on the last business day of the month")
    pair.enable()
    assert pair.real()["applied"] == 2

    stubs = _queued_by_the_writer(ch_client, pair.org, pair.team)
    assert [(s["memory_key"], s["status"]) for s in stubs] == [
        ("share/deploys", "proposed"),
        ("share/invoices", "proposed"),
    ]
    keys = ["share/deploys", "share/invoices"]
    await _one_pass_embeds(ch_client, pair.org, pair.team, keys, caplog)


@pytest.mark.asyncio
async def test_a_restored_namespace_is_queued_by_its_restore(
    control_plane_url: str, ch_client: Any, mint_test_token: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """namespace.restore writes the snapshot's memories without their vectors."""
    from tests.integration.test_copy_rule_preview import ok

    org, tag = unique_org("embwk-restore"), uuid.uuid4().hex[:6]
    source, target = f"src-{tag}", f"copy-{tag}"
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer", "admin", "org_admin"])
    for key, text in (("deploy", "deploys go out on tuesdays"), ("pager", "the pager is loud")):
        row = {"namespace": source, "agent": "a", "memory_key": key, "value": text}
        ok(control_plane_url, token, "memory.set", {"org": org, **row})
    snapshot = ok(control_plane_url, token, "namespace.snapshot", {"org": org, "namespace": source})
    restore = {"org": org, "target_namespace": target, "payload": snapshot}
    assert ok(control_plane_url, token, "namespace.restore", restore)["restored"] is True

    stubs = _queued_by_the_writer(ch_client, org, target)
    assert [s["memory_key"] for s in stubs] == ["deploy", "pager"]
    await _one_pass_embeds(ch_client, org, target, ["deploy", "pager"], caplog)


# The newest row of each key, read without FINAL: no merge has to have run.
_SEARCH_DOCUMENTS = """
SELECT memory_key, memory_type, content_excerpt, content_excerpt_lemma, embedding_model,
       embedding_dim, embedding, memory_key_embedding_dim, memory_key_embedding,
       tombstoned_at
FROM loom.memory_embeddings
WHERE org = {org:String} AND namespace = {ns:String}
ORDER BY memory_key, version DESC
LIMIT 1 BY memory_key
"""


@pytest.mark.asyncio
async def test_a_restored_memory_is_filled_as_memory_set_wrote_it(
    control_plane_url: str, ch_client: Any, mint_test_token: Any
) -> None:
    """The worker fills a restored memory's stub with the texts and vectors `memory.set`
    stored for the source: the clipped `value (#key)` excerpt and its lemmas, the vector
    of that text (a procedure's situation, not its JSON) and the key-axis vector. A fill
    of the stub's own field, the whole stored value, differs on every one of them, so
    search ranks the restored row unlike the row it was restored from."""
    from server.memory.domain.excerpt import EXCERPT_LIMIT
    from tests.integration.test_copy_rule_preview import ok

    org, tag = unique_org("embwk-texts"), uuid.uuid4().hex[:6]
    source, target = f"src-{tag}", f"copy-{tag}"
    token = mint_test_token(org=org, namespaces=["*"], roles=["writer", "admin", "org_admin"])
    procedure = {
        "situation": f"a deploy of service {tag} fails its health check",
        "name": "roll_back_deploy",
        "steps": ["stop the rollout", "restore the last release"],
    }
    long_text = " ".join(f"step {n} of the {tag} runbook drains one more node" for n in range(80))
    assert len(long_text) > 2 * EXCERPT_LIMIT
    facts: list[tuple[str, str, Any]] = [
        ("deploy_window", "semantic", f"deploys of {tag} go out on tuesdays"),
        ("drain_runbook", "semantic", long_text),
        ("roll_back_deploy", "procedural", procedure),
    ]
    for key, memory_type, value in facts:
        row = {"namespace": source, "agent": "a", "memory_key": key, "value": value}
        ok(control_plane_url, token, "memory.set", {"org": org, "memory_type": memory_type, **row})
    snapshot = ok(control_plane_url, token, "namespace.snapshot", {"org": org, "namespace": source})
    restore = {"org": org, "target_namespace": target, "payload": snapshot}
    assert ok(control_plane_url, token, "namespace.restore", restore)["restored"] is True
    keys = sorted(key for key, _, _ in facts)
    assert [s["memory_key"] for s in _queued_by_the_writer(ch_client, org, target)] == keys

    result = await run_pass(EmbeddingWorkerConfig(org_filter=org, namespace_filter=target))

    assert sorted(row["memory_key"] for row in result.embedded) == keys, result
    written = _rows(ch_client, _SEARCH_DOCUMENTS, org, source)
    filled = _rows(ch_client, _SEARCH_DOCUMENTS, org, target)
    assert [row["memory_key"] for row in written] == keys
    for by_set, by_fill in zip(written, filled, strict=True):
        assert by_fill == by_set, by_fill["memory_key"]
        assert by_fill["tombstoned_at"] is None
        assert by_fill["embedding_dim"] == by_fill["memory_key_embedding_dim"] > 0
        assert by_fill["content_excerpt"].endswith(f" (#{by_fill['memory_key']})")
    by_key = {row["memory_key"]: row for row in filled}
    assert len(by_key["drain_runbook"]["content_excerpt"]) == EXCERPT_LIMIT
    assert by_key["roll_back_deploy"]["content_excerpt"].startswith(procedure["situation"])


async def _copy(source: str, target: str, key: str) -> None:
    from server.memory.api.models_lifecycle import MemoryCopyToInput
    from server.memory.app import copy_ops

    body = MemoryCopyToInput(
        from_org=ORG, from_namespace=source, memory_key=key, to_namespace=target
    )
    assert (await copy_ops.handle_memory_copy_to(body)).copied is True


async def _restore(source: str, target: str) -> None:
    """namespace.restore of a snapshot of `source` into `target`, run in this process: it
    writes the memories without their vectors, and queues a stub for each."""
    from server.identity.api.models import NamespaceRestoreInput, NamespaceSnapshotInput
    from server.identity.app.namespace_snapshot import (
        handle_namespace_restore,
        handle_namespace_snapshot,
    )

    snapshot = await handle_namespace_snapshot(
        NamespaceSnapshotInput(org=ORG, namespace=source, include_audit_tail_n=0)
    )
    restore = NamespaceRestoreInput(org=ORG, target_namespace=target, payload=snapshot)
    assert (await handle_namespace_restore(restore)).restored is True


@pytest.fixture
def signed_in() -> Any:
    """Sets an administrator of the named namespaces as the caller of a handler run in
    this process."""
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.operations.base import Role

    def _as_admin_of(*namespaces: str) -> None:
        set_current_auth(
            AuthInfo(
                subject="alice",
                org=ORG,
                namespaces=tuple(namespaces),
                roles=(Role.ADMIN,),
                is_service_account=False,
            )
        )

    yield _as_admin_of
    set_current_auth(None)


@pytest.mark.asyncio
async def test_a_high_row_and_an_unsearchable_type_get_no_stub(ch_client: Any) -> None:
    """A `high` row stays out of search by having no embedding row, and an episodic row
    is never embedded: a stub for either would be a live embedding row."""
    from server.core.ch import get_client
    from server.memory import store as memory_repo

    ns = f"emb-fence-{uuid.uuid4().hex[:6]}"
    await _seed_memory_row(ns, "plain", "the build cache lives on the shared volume")
    await _seed_memory_row(ns, "secret", "the vault token rotates weekly", sensitivity="high")
    await _seed_memory_row(ns, "step", "ran the migration", memory_type="episodic")

    keys = [(ORG, ns, "w", "-", "-", key) for key in ("plain", "secret", "step", "absent")]
    queued = await memory_repo.queue_for_embedding(keys, embedding_model=_model(), ch=get_client())

    assert [q["memory_key"] for q in queued] == ["plain"]
    assert [s["memory_key"] for s in _queued_by_the_writer(ch_client, ORG, ns)] == ["plain"]
    # A second call finds the stub that mirrors the head and writes nothing.
    assert await memory_repo.queue_for_embedding(keys, embedding_model=_model()) == []


@pytest.mark.asyncio
async def test_a_stub_the_insert_refuses_is_counted(
    ch_client: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """The embeddings insert admits a live row only under the hash of its head's value.
    A head stored with the placeholder hash gives its stub the placeholder, so the insert
    refuses the stub: the queue writes the rest and says how many it left out."""
    from server.core.ch import get_client
    from server.memory import store as memory_repo

    ns = f"emb-unhashed-{uuid.uuid4().hex[:6]}"
    await _seed_memory_row(ns, "hashed", "the release branch is cut on mondays")
    await _seed_memory_row(ns, "unhashed", "the changelog is written by hand", content_sha256="0")

    keys = [(ORG, ns, "w", "-", "-", key) for key in ("hashed", "unhashed")]
    with caplog.at_level(logging.WARNING, logger="server.memory.store.embeddings"):
        queued = await memory_repo.queue_for_embedding(
            keys, embedding_model=_model(), ch=get_client()
        )

    assert [q["memory_key"] for q in queued] == ["hashed"]
    assert [s["memory_key"] for s in _queued_by_the_writer(ch_client, ORG, ns)] == ["hashed"]
    assert "1 of 2 embedding stubs were not admitted" in caplog.text


@pytest.mark.asyncio
async def test_a_failed_stub_write_does_not_fail_the_restore(
    ch_client: Any, signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restored memory is stored before its stub is written: a stub that fails leaves
    the op's answer as it is, and the worker's orphan scan queues and embeds the row once
    it is older than the grace."""
    from server.memory import store as memory_repo

    tag = uuid.uuid4().hex[:6]
    source, target = f"emb-src-{tag}", f"emb-dst-{tag}"
    await _seed_memory_row(source, "runbook", "restart the ingest pods one at a time")
    signed_in(source, target)

    async def _down(*_: Any, **__: Any) -> None:
        raise RuntimeError("the embeddings insert is down")

    with monkeypatch.context() as broken:
        broken.setattr(memory_repo, "queue_for_embedding", _down)
        await _restore(source, target)

    assert [h["memory_key"] for h in _rows(ch_client, _HEADS, ORG, target)] == ["runbook"]
    assert _rows(ch_client, _VECTORS, ORG, target) == []
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=target)
    assert (await run_pass(cfg)).reconciled == []  # inside the grace: perhaps in flight
    assert _rows(ch_client, _VECTORS, ORG, target) == []
    _a_grace_later(monkeypatch)
    result = await run_pass(cfg)
    assert result.reconciled == [{"namespace": target, "memory_key": "runbook"}]
    vectors = _rows(ch_client, _VECTORS, ORG, target)
    assert [(v["memory_key"], v["embedding_dim"] > 0) for v in vectors] == [("runbook", True)]


async def _stub_write_down(*_: Any, **__: Any) -> None:
    raise RuntimeError("the embeddings insert is down")


def _tombstones(ch_client: Any, ns: str) -> int:
    """How many embedding rows of the namespace are tombstones, of any version."""
    counted = ch_client.query(
        "SELECT count() FROM loom.memory_embeddings"
        " WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NOT NULL",
        parameters={"org": ORG, "ns": ns},
    ).result_rows
    return int(counted[0][0])


@pytest.mark.asyncio
async def test_a_restore_over_a_vector_of_other_text_is_repaired(
    ch_client: Any, signed_in: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A restore lands on a key that holds the vector of its earlier text, and its stub
    write fails. The key holds a live embedding row, so a join on the identity alone
    never returns it and search serves the key by the earlier text's vector and excerpt.
    The windowed pass queues it once its head is older than the grace and fills it in
    the same pass: the live embedding row carries the head's excerpt and hash. Inside
    the grace the head may be a write between its two inserts and is left alone, and the
    walk's slice, which joins on the identity, does not return it."""
    from server.memory import store as memory_repo

    tag = uuid.uuid4().hex[:6]
    source, target = f"emb-src-{tag}", f"emb-dst-{tag}"
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=target)
    signed_in(source, target)
    await _seed_memory_row(source, "runbook", "restart the ingest pods one at a time")
    await _restore(source, target)
    assert (await run_pass(cfg)).embedded_count == 1
    earlier = _rows(ch_client, _VECTORS, ORG, target)
    assert [(v["memory_key"], v["embedding_dim"] > 0) for v in earlier] == [("runbook", True)]

    await _seed_memory_row(source, "runbook", "drain the ingest queue before a restart")
    with monkeypatch.context() as broken:
        broken.setattr(memory_repo, "queue_for_embedding", _stub_write_down)
        await _restore(source, target)
    (head,) = _rows(ch_client, _HEADS, ORG, target)
    assert "drain the ingest queue" in head["value"]
    assert head["content_sha256"] != earlier[0]["content_sha256"]
    assert _rows(ch_client, _VECTORS, ORG, target) == earlier

    _orphan_scan(monkeypatch, "window")
    assert (await run_pass(cfg)).reconciled == []  # inside the grace: perhaps in flight
    _a_grace_later(monkeypatch)
    _orphan_scan(monkeypatch, "walk")
    assert (await run_pass(cfg)).reconciled == []  # the walk's slice joins on the identity
    assert _rows(ch_client, _VECTORS, ORG, target) == earlier

    _orphan_scan(monkeypatch, "window")
    result = await run_pass(cfg)

    repaired = [{"namespace": target, "memory_key": "runbook"}]
    assert (result.reconciled, result.embedded) == (repaired, repaired)
    (vector,) = _rows(ch_client, _VECTORS, ORG, target)
    assert (vector["embedding_dim"] > 0, vector["embedding_model"]) == (True, _model())
    assert vector["version"] == head["version"] + 1  # the stub at the head's version
    served = [c for c in _MIRRORED if c not in ("version", "value")]
    assert {c: vector[c] for c in served} == {c: head[c] for c in served}
    assert vector["value"] == _excerpt_of(head)  # the head's text as memory.set stores it
    assert _tombstones(ch_client, target) == 0
    again = await run_pass(cfg)
    assert (again.reconciled, again.embedded) == ([], [])


@pytest.mark.asyncio
async def test_a_stale_vector_under_a_row_that_is_not_embedded_gets_no_stub(
    ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The repair queues a stub and retires nothing. A `high` head, a head of a type
    with no vector and a head with an empty value, each over a live vector of the key's
    earlier text, get no stub: one would be a live embedding row of a memory that has
    none. The vector under them is its writer's to retire: the pass tombstones no row.
    The memory beside them whose vector mirrors its text is not returned either."""
    from server.core.ch import get_client
    from server.memory import store as memory_repo

    ns = f"emb-unserved-{uuid.uuid4().hex[:6]}"
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns)
    keys = ["current", "emptied", "secret", "stale", "step"]
    for key in keys:
        await _seed_memory_row(ns, key, f"the first text of {key}")
    identities = [(ORG, ns, "w", "-", "-", key) for key in keys]
    await memory_repo.queue_for_embedding(identities, embedding_model=_model(), ch=get_client())
    assert (await run_pass(cfg)).embedded_count == len(keys)
    earlier = {v["memory_key"]: v for v in _rows(ch_client, _VECTORS, ORG, ns)}

    await _seed_memory_row(ns, "stale", "the text a failed stub write left unembedded")
    await _seed_memory_row(ns, "secret", "the vault token rotates weekly", sensitivity="high")
    await _seed_memory_row(ns, "step", "ran the migration", memory_type="episodic")
    await _seed_memory_row(ns, "emptied", "", value="")
    _a_grace_later(monkeypatch)
    _orphan_scan(monkeypatch, "window")

    result = await run_pass(cfg)

    assert result.reconciled == [{"namespace": ns, "memory_key": "stale"}]
    vectors = {v["memory_key"]: v for v in _rows(ch_client, _VECTORS, ORG, ns)}
    assert sorted(vectors) == keys
    assert {k: v for k, v in vectors.items() if k != "stale"} == {
        k: v for k, v in earlier.items() if k != "stale"
    }
    assert "failed stub write" in vectors["stale"]["value"]
    assert vectors["stale"]["embedding_dim"] > 0
    assert _tombstones(ch_client, ns) == 0


@pytest.mark.asyncio
async def test_copies_racing_the_worker_end_embedded_once(ch_client: Any, signed_in: Any) -> None:
    """100 copies while the worker passes run. Each copy writes its own vector while the
    passes look for stubs and orphans: each ends with one live vector, and none is left
    queued or doubled."""
    tag = uuid.uuid4().hex[:6]
    source, target = f"emb-src-{tag}", f"emb-dst-{tag}"
    keys = [f"fact/{n:03d}" for n in range(100)]
    copying = asyncio.Semaphore(8)

    async def seed(key: str) -> None:
        async with copying:
            await _seed_memory_row(source, key, f"note {key} of the release checklist")

    await seed(keys[0])  # connects the shared client once
    await asyncio.gather(*(seed(key) for key in keys[1:]))
    signed_in(source, target)
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=target, batch_size=25)
    done = asyncio.Event()

    async def copy(key: str) -> None:
        async with copying:
            await _copy(source, target, key)

    async def worker() -> None:
        while not done.is_set():
            await run_pass(cfg)

    passes = asyncio.create_task(worker())
    try:
        await asyncio.gather(*(copy(key) for key in keys))
    finally:
        done.set()
        await passes
    for _ in range(12):  # what the racing passes left: at most 100 rows, 25 a pass
        if (await run_pass(cfg)).embedded_count == 0:
            break

    vectors = _rows(ch_client, _VECTORS, ORG, target)
    assert [v["memory_key"] for v in vectors] == keys, "a copy has no vector, or two"
    assert {v["embedding_model"] for v in vectors} == {_model()}
    assert [v["memory_key"] for v in vectors if v["embedding_dim"] == 0] == []


# ------------------------------------------------ the orphan scan leaves a write in flight

_NS_PER_S = 1_000_000_000
# Each identity's live embedding row, with the resolver's mark as a Unix time.
_SESSION_VECTORS = """
SELECT memory_key, session_id, embedding_dim, memory_key_embedding, version,
       toUnixTimestamp(conflict_checked_at) AS mark
FROM loom.memory_embeddings FINAL
WHERE org = {org:String} AND namespace = {ns:String} AND tombstoned_at IS NULL
ORDER BY memory_key, session_id
SETTINGS select_sequential_consistency = 1
"""
_OWED = 1  # `OWED_MARK` as a Unix time


def _a_grace_later(monkeypatch: pytest.MonkeyPatch) -> None:
    """Moves the orphan scan's clock past the grace: every head stored so far is old
    enough to be an orphan."""
    import time

    from server.memory.store import sweeps

    ahead = (settings.orphan_vector_reconcile_grace_seconds + 1) * _NS_PER_S
    monkeypatch.setattr(sweeps, "next_version", lambda: time.time_ns() + ahead)


@pytest.fixture(autouse=True)
def _fresh_walk(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each test's passes start a walk of their own, at the first org."""
    from server.memory.workers import embedding, repair_walk

    monkeypatch.setattr(embedding, "_walk", repair_walk.Walk("embedding_worker"))


class _NoSlice:
    async def next_slice(self, **_: Any) -> None:
        return None


def _orphan_scan(monkeypatch: pytest.MonkeyPatch, scan: str) -> None:
    """The passes read only the window of fresh heads (`window`), or only the walk's next
    slice (`walk`)."""
    from server.memory.workers import embedding, repair_walk

    if scan == "window":
        monkeypatch.setattr(settings, "embedding_worker_orphan_recent_seconds", 900)
        monkeypatch.setattr(embedding, "_walk", _NoSlice())
    else:
        monkeypatch.setattr(settings, "embedding_worker_orphan_recent_seconds", 0)
        monkeypatch.setattr(embedding, "_walk", repair_walk.Walk("embedding_worker"))


@pytest.fixture
def judged_across_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    """The conflict resolver on, under a policy that owes a judgement to a write whose
    key another session of its user holds."""
    from server.memory.app import conflicts

    async def policy(org: str, namespace: str, ch: Any = None) -> str:
        return "auto_reinforce"

    monkeypatch.setattr(settings, "memory_conflict_resolver_enabled", True)
    monkeypatch.setattr(conflicts, "namespace_conflict_policy", policy)


async def _bulk_set(ns: str, session: str, facts: dict[str, str]) -> None:
    """memory.bulk_set of `{key: value}` by one user in `session`."""
    from server.memory.api.models_bulk import MemoryBulkSetInput
    from server.memory.app.bulk_set import handle_memory_bulk_set

    entries = [{"memory_key": k, "value": v, "memory_type": "semantic"} for k, v in facts.items()]
    await handle_memory_bulk_set(
        MemoryBulkSetInput(
            org=ORG, namespace=ns, agent="w", user_id="u1", session_id=session, entries=entries
        )
    )


def _unlike_any_other() -> str:
    """A value with no close peer: a judgement is owed for the shared key alone."""
    return f"{uuid.uuid4().hex} {uuid.uuid4().hex}"


async def _owed(ns: str) -> list[tuple[str, str]]:
    """The (memory_key, session_id) of the rows of `ns` in the conflict resolver's queue."""
    from server.core.ch import get_client
    from server.memory.store import conflict_resolver as queue
    from tests.integration.test_conflict_resolver_ch import _OnlyOrgs

    rows = await queue.owed_rows(limit=1000, ch=_OnlyOrgs(get_client(), [ORG]))
    return sorted((r["memory_key"], r["session_id"]) for r in rows if r["namespace"] == ns)


@pytest.mark.asyncio
@pytest.mark.parametrize("scan", ["walk", "window"])
async def test_an_orphan_older_than_the_grace_is_stubbed_and_embedded(
    ch_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    scan: str,
) -> None:
    """A write that lost its embedding insert is repaired once its head is older than the
    grace, by the walk's slice and by the windowed read. The same pass leaves a head younger
    than the grace with no embedding row, also where an older version of its key is past
    the grace: its writer may be between its two inserts."""
    from server.memory import store as memory_repo

    ns = f"emb-grace-{uuid.uuid4().hex[:6]}"
    grace = settings.orphan_vector_reconcile_grace_seconds
    old = memory_repo.next_version() - (grace + 5) * _NS_PER_S
    await _seed_memory_row(ns, "lost", "the stub of this write was never stored", version=old)
    await _seed_memory_row(ns, "rewritten", "the first text of the key", version=old)
    await _seed_memory_row(ns, "rewritten", "the text its writer is storing")
    await _seed_memory_row(ns, "young", "a write between its two inserts")
    _orphan_scan(monkeypatch, scan)

    with caplog.at_level(logging.WARNING, logger="server.memory.workers.embedding"):
        result = await run_pass(EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns))

    assert result.reconciled == [{"namespace": ns, "memory_key": "lost"}]
    assert "reconciled 1 memories that had NO embedding row" in caplog.text
    vectors = _rows(ch_client, _VECTORS, ORG, ns)
    assert [(v["memory_key"], v["embedding_dim"] > 0) for v in vectors] == [("lost", True)]
    assert vectors[0]["version"] == old + 1  # the stub at the head's version, its fill above


@pytest.mark.asyncio
@pytest.mark.parametrize("scan", ["walk", "window"])
async def test_an_orphan_whose_object_holds_a_null_member_is_stubbed_and_embedded(
    ch_client: Any, monkeypatch: pytest.MonkeyPatch, scan: str
) -> None:
    """A memory stored without its embedding row is repaired when its value is an object
    the JSON column does not render as written. Fails when the embeddings insert admits a
    row only under the hash of the object as a read serves it: the stub carries the hash
    the write stored, of the value sent, and is refused on every pass."""
    import json

    from server.memory import store as memory_repo

    ns = f"emb-shape-{uuid.uuid4().hex[:6]}"
    grace = settings.orphan_vector_reconcile_grace_seconds
    old = memory_repo.next_version() - (grace + 5) * _NS_PER_S
    sent = {"note": None, "topic": "the stub of this write was never stored"}
    text = json.dumps(sent)
    # The row as `memory.set` stores an object: its text in both columns, the hash of
    # the value sent.
    await _seed_memory_row(
        ns, "lost", "", value=text, value_json=text, content_sha256=sha256_value(sent), version=old
    )
    _orphan_scan(monkeypatch, scan)

    result = await run_pass(EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns))

    assert result.reconciled == [{"namespace": ns, "memory_key": "lost"}]
    vectors = _rows(ch_client, _VECTORS, ORG, ns)
    assert [(v["memory_key"], v["embedding_dim"] > 0) for v in vectors] == [("lost", True)]
    assert vectors[0]["content_sha256"] == sha256_value(sent) and text in vectors[0]["value"]


@pytest.mark.asyncio
async def test_a_revision_written_during_a_pass_keeps_its_mark(
    ch_client: Any,
    judged_across_sessions: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A user's second session rewrites a key the first holds. The write's embedding row
    carries the resolver's mark, which queues the judgement that retires the first value.
    A worker pass between the write's memory insert and its embedding insert leaves the
    head alone: a stub for it would be filled one version above the writer's row, from
    columns that hold no mark and no key vector, and the pair would never be judged."""
    from server.memory import store as memory_repo
    from server.memory.app import after_write

    ns = f"emb-revise-{uuid.uuid4().hex[:6]}"
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns)
    await _bulk_set(ns, "s1", {"office": f"the office is in Paris {_unlike_any_other()}"})
    await after_write.drain()
    stored = memory_repo.insert_embedding_rows
    written: list[dict[str, Any]] = []
    between: list[Any] = []

    async def a_pass_first(rows: list[dict[str, Any]], **kw: Any) -> list[dict[str, Any]]:
        if not written:  # the revision's embedding insert: its memory row is stored
            written.extend(dict(r) for r in rows)
            between.append(await run_pass(cfg))
        return await stored(rows, **kw)

    with caplog.at_level(logging.WARNING, logger="server.memory.workers.embedding"):
        with monkeypatch.context() as racing:
            racing.setattr(memory_repo, "insert_embedding_rows", a_pass_first)
            await _bulk_set(ns, "s2", {"office": f"the office moved to Rome {_unlike_any_other()}"})
        await after_write.drain()
        after = await run_pass(cfg)

    assert [(r["memory_key"], r["session_id"]) for r in written] == [("office", "s2")]
    assert between[0].reconciled == [] and after.reconciled == []
    assert "NO embedding row" not in caplog.text
    heads = {h["session_id"]: h for h in _rows(ch_client, _SESSION_VECTORS, ORG, ns)}
    head = heads["s2"]
    assert (head["embedding_dim"] > 0, head["version"]) == (True, written[0]["version"])
    key_vector = [float(x) for x in written[0]["memory_key_embedding"]]
    assert any(key_vector)
    assert [float(x) for x in head["memory_key_embedding"]] == pytest.approx(key_vector, abs=0.01)
    assert (heads["s1"]["mark"], head["mark"]) == (None, _OWED)
    assert await _owed(ns) == [("office", "s2")]


class _StoppedEmbedder:
    """The deployment's embedder, answering no call."""

    def __init__(self) -> None:
        from server.embedding import get_embedder

        real = get_embedder()
        self.model_name, self.dim = real.model_name, real.dim

    async def embed(self, text: str) -> list[float]:
        raise RuntimeError("the embedding provider is stopped")

    async def embed_many(self, texts: list[str]) -> list[list[float]]:
        raise RuntimeError("the embedding provider is stopped")


@pytest.mark.slow
@pytest.mark.asyncio
@pytest.mark.parametrize("worker_embeds", [True, False])
async def test_revisions_racing_the_worker_are_all_owed(
    ch_client: Any,
    judged_across_sessions: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    worker_embeds: bool,
) -> None:
    """200 revisions of 50 keys, eight writes at a time, while worker passes run with no
    pause. No pass takes a write in flight for an orphan: none logs a repair, every
    revision keeps its writer's vector and the resolver's mark, and all 200 are in the
    resolver's queue. With the worker's embedder stopped for the length of the loop, a
    stub would stay unfilled over its writer's vector: no head is left without one."""
    from server.memory.app import after_write
    from server.memory.workers import embedding as worker

    ns = f"emb-race-{uuid.uuid4().hex[:6]}"
    keys = [f"fact/{n:02d}" for n in range(50)]
    sessions = [f"s{n}" for n in range(1, 5)]
    cfg = EmbeddingWorkerConfig(org_filter=ORG, namespace_filter=ns)
    await _bulk_set(ns, "s0", {key: _unlike_any_other() for key in keys})
    await after_write.drain()
    if not worker_embeds:
        monkeypatch.setattr(worker, "get_embedder", _StoppedEmbedder)
    writing = asyncio.Semaphore(8)
    done = asyncio.Event()
    repaired: list[dict[str, str]] = []

    async def revise(session: str, key: str) -> None:
        async with writing:
            await _bulk_set(ns, session, {key: _unlike_any_other()})

    async def passes() -> None:
        while not done.is_set():
            repaired.extend((await run_pass(cfg)).reconciled)

    with caplog.at_level(logging.WARNING, logger="server.memory.workers.embedding"):
        looping = asyncio.create_task(passes())
        try:
            await asyncio.gather(*(revise(s, key) for s in sessions for key in keys))
        finally:
            done.set()
            await looping
    await after_write.drain()

    assert repaired == [] and "NO embedding row" not in caplog.text
    vectors = _rows(ch_client, _SESSION_VECTORS, ORG, ns)
    assert len(vectors) == 250
    assert [v for v in vectors if v["embedding_dim"] == 0] == []
    revisions = [(key, session) for key in keys for session in sessions]
    marked = [(v["memory_key"], v["session_id"]) for v in vectors if v["mark"] == _OWED]
    assert marked == revisions
    assert await _owed(ns) == revisions
