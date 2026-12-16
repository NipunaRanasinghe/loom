"""Under the Postgres authority every read of a shared copy by key or by namespace reads the
shared heads (`loom.shared_current`, server/memory/store/pg_shared.py) and sends no
ClickHouse statement: a search's bodies, use guidance and named definitions,
memory.definitions.list, memory.lineage, the accepted-revision and definition-review checks,
run retention and the instance export's count. Under ClickHouse-only each sends its
loom.shared statement and nothing reaches Postgres. The statements themselves run against
Postgres in tests/integration/test_shared_heads_pg.py."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from server.core import ch, pg
from server.core.hashing import served_content_sha256, sha256_value
from server.memory.api.models_graph import MemoryLineageInput
from server.memory.api.models_lifecycle import MemoryDefinitionsListInput
from server.memory.api.models_search import _MemorySearchHit
from server.memory.app import accepted_revision, definition_review, definitions, run_retention
from server.memory.app.dedup import handle_memory_lineage
from server.memory.app.search import term_leg
from server.memory.app.search.payload import _expand_unit_bodies
from server.memory.domain.memory_types import DEFINITION
from server.memory.domain.promotion_source import promotion_source
from server.memory.store import learnings as learnings_repo
from server.memory.store import pg_shared
from server.memory.store import shared as shared_repo
from server.memory.store.rows import SHARED_PERSISTED_COLS
from server.settings import settings
from tests.unit.ch_fake import RecordingCH

pytestmark = pytest.mark.asyncio

NOW = datetime(2026, 10, 1)
ENTRY = "o/n/agent/alice/-/k"


def _row(key: str, value: Any, *, version: int = 3, **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = dict.fromkeys(SHARED_PERSISTED_COLS, "")
    row.update(
        org="o",
        namespace="n",
        memory_key=key,
        value=json.dumps(value),
        memory_type="fact",
        confidence=0.9,
        promoted_from=[ENTRY],
        promotion_event=str(uuid4()),
        promoted_from_candidate_id=None,
        promoted_by="alice",
        promoted_at=NOW,
        reversible_until=NOW + timedelta(days=1),
        superseded_by=None,
        tombstoned_at=None,
        version=version,
    )
    row.update(over)
    return row


def _definition(key: str, term: str, *, days: int, **over: Any) -> dict[str, Any]:
    return _row(
        key,
        {"term": term, "aliases": []},
        memory_type=DEFINITION,
        promoted_from=[promotion_source("o", "n", "-", "-", "-", key)],
        promoted_at=NOW - timedelta(days=days),
        **over,
    )


def _shared_hit(key: str, excerpt: str) -> _MemorySearchHit:
    hit = _MemorySearchHit(
        memory_key=key,
        memory_type="semantic",
        content_excerpt=excerpt,
        distance=0.2,
        similarity=0.8,
    )
    hit._row_identity = ("_shared", "-", "-")
    return hit


class Heads:
    """Postgres's shared heads behind a fake that answers pg_shared's reads by their
    statements, recording each."""

    def __init__(self) -> None:
        self.heads: dict[tuple[str, str, str], dict[str, Any]] = {}
        self.statements: list[tuple[str, tuple[Any, ...]]] = []

    def put(self, *rows: dict[str, Any]) -> None:
        for row in rows:
            key = (row["org"], row["namespace"], row["memory_key"])
            self.heads[key] = pg_shared.encode_row(row)

    def _live(self, key: tuple[str, str, str]) -> bool:
        return key in self.heads and self.heads[key]["tombstoned_at"] is None

    def _definitions(self, args: tuple[Any, ...]) -> list[dict[str, Any]]:
        org, ns, start, end, memory_type = args
        return [
            row
            for (o, n, k), row in self.heads.items()
            if (o, n) == (org, ns) and start <= k < end and self._live((o, n, k))
            if row["memory_type"] == memory_type
        ]

    async def fetch(self, sql: str, *args: Any) -> list[dict[str, Any]]:
        self.statements.append((sql, args))
        if sql == pg_shared._ROWS:
            org, nss, keys = args
            return [
                {
                    "namespace": ns,
                    "memory_key": k,
                    "row": self.heads[(org, ns, k)],
                    "content_key": None,
                }
                for ns, k in zip(nss, keys, strict=True)
                if (org, ns, k) in self.heads
            ]
        if sql == pg_shared._LIVE_KEYS:
            org, ns, keys = args
            return [{"memory_key": k} for k in keys if self._live((org, ns, k))]
        if sql == pg_shared._DEFINITIONS:
            return [{"row": row, "content_key": None} for row in self._definitions(args)]
        if sql == pg_shared._DEFINITION_NAMES:
            # A plain row's names alone, as the statement takes them out of its value.
            return [
                {
                    "memory_key": row["memory_key"],
                    "promoted_from": row["promoted_from"],
                    "promoted_at": row["promoted_at"],
                    "promotion_event": row["promotion_event"],
                    "names": {k: json.loads(row["value"]).get(k) for k in ("term", "aliases")},
                    "row": None,
                    "content_key": None,
                }
                for row in self._definitions(args)
            ]
        if sql.startswith("SELECT org, namespace, count(*) AS n FROM "):
            return []  # the export's count
        raise AssertionError(f"an unexpected Postgres read: {sql}")

    async def fetchrow(self, sql: str, *args: Any) -> dict[str, Any] | None:
        self.statements.append((sql, args))
        assert sql == pg_shared._HEAD
        row = self.heads.get(args)
        if row is None:
            return None
        return {
            "memory_id": uuid4(),
            "version": row["version"],
            "row": row,
            "content_sha256": "",
            "source_class": "user",
            "content_key": None,
        }


@pytest.fixture
def heads(monkeypatch: pytest.MonkeyPatch) -> Heads:
    """The Postgres authority over the fake heads, with a ClickHouse that fails on every
    statement."""
    store = Heads()
    monkeypatch.setattr(settings, "storage_authority", "postgres")
    monkeypatch.setattr(pg, "fetch", store.fetch)
    monkeypatch.setattr(pg, "fetchrow", store.fetchrow)
    monkeypatch.setattr(ch, "_ch", RecordingCH())
    return store


async def test_a_search_reads_shared_bodies_and_values_from_the_heads(heads: Heads) -> None:
    # Fails when a search's body read of a shared hit, or the term leg's value read, reads
    # loom.shared under Postgres.
    heads.put(_row("k", "the promoted value", version=4), _row("gone", "old", tombstoned_at=NOW))
    hit, gone = (_shared_hit("k", "x" * 1200), _shared_hit("gone", "clip"))
    reader = SimpleNamespace(
        org="o", namespace="n", agent="*", user_id="-", session_id="-", bodies="unit"
    )
    await _expand_unit_bodies([hit, gone], reader)
    assert hit.content_excerpt == "the promoted value"
    assert gone.content_excerpt == "clip"
    assert await shared_repo.shared_values("o", "n", ["k", "gone", "never"]) == {
        "k": (json.dumps("the promoted value"), 4)
    }


async def test_use_guidance_reads_each_shared_hits_head_a_tombstone_included(
    heads: Heads,
) -> None:
    heads.put(
        _row("k", "the promoted value", version=4),
        _row("old", "x", version=7, tombstoned_at=NOW, superseded_by="k"),
    )
    got = await shared_repo.guidance_heads("o", [("n", "k"), ("n", "old"), ("n", "never")])
    assert got == {
        ("n", "k"): {
            "namespace": "n",
            "memory_key": "k",
            "version": 4,
            "superseded_by": None,
            "tombstoned_at": None,
            # as `shared_embedding_source` hashes the body a shared hit serves
            "content_sha256": sha256_value("the promoted value"),
        },
        ("n", "old"): {
            "namespace": "n",
            "memory_key": "old",
            "version": 7,
            "superseded_by": "k",
            "tombstoned_at": NOW,
            "content_sha256": sha256_value("x"),
        },
    }
    # One statement for the window's keys.
    assert [s for s, _ in heads.statements] == [pg_shared._ROWS]


async def test_the_term_leg_names_definitions_from_the_heads(
    heads: Heads, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def governed(org: str, namespace: str, defs: list[Any], **_: Any) -> dict[str, Any]:
        return dict.fromkeys((d.memory_key for d in defs), None)

    monkeypatch.setattr(term_leg, "source_reasons", governed)
    heads.put(
        _definition("definition/arr", "Annual revenue", days=1),
        _definition("definition/gone", "Annual revenue", days=0, tombstoned_at=NOW),
        _row("other", "not a definition"),
    )
    named = await term_leg.named_definitions("o", "n", "annual revenue")
    assert [d.memory_key for d in named.definitions] == ["definition/arr"]
    assert named.definitions[0].version == 3
    # The listing reads the definitions' names, never their whole rows.
    sent = [sql for sql, _ in heads.statements]
    assert pg_shared._DEFINITION_NAMES in sent and pg_shared._DEFINITIONS not in sent


async def test_the_definitions_list_reads_the_heads_with_their_count(
    heads: Heads, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def governed(org: str, namespace: str, defs: list[Any], **_: Any) -> dict[str, Any]:
        return dict.fromkeys((d.memory_key for d in defs), None)

    monkeypatch.setattr(definitions, "source_reasons", governed)
    monkeypatch.setattr(settings, "memory_shared_definitions_max", 1)
    heads.put(
        _definition("definition/new", "ARR", days=1),
        _definition("definition/old", "Annual revenue", days=5),
        _definition("definition/gone", "Gone", days=0, tombstoned_at=NOW),
    )
    out = await definitions.handle_memory_definitions_list(
        MemoryDefinitionsListInput(org="o", namespace="n")
    )
    assert out.count == 2
    assert [(d.memory_key, d.capped) for d in out.definitions] == [
        ("definition/new", False),
        ("definition/old", True),
    ]
    rows = await pg_shared.definition_rows("o", "n", 1)
    assert [r["value"] for r in rows] == [json.dumps({"term": "ARR", "aliases": []}), ""]


async def test_key_reads_of_a_shared_copy_read_its_head(heads: Heads) -> None:
    # accepted_revision and definition_review read the key's head.
    value = {"term": "ARR", "aliases": []}
    heads.put(
        _row("definition/arr", value, version=6, memory_type=DEFINITION),
        _row("demoted", "x", tombstoned_at=NOW),
    )
    assert await accepted_revision.shared_revision("o", "n", "definition/arr") == 6
    assert await accepted_revision.shared_revision("o", "n", "demoted") is None
    assert await accepted_revision.shared_revision("o", "n", "never") is None
    sha = served_content_sha256(value)
    assert await definition_review.shared_holds("o", "n", "definition/arr", sha)
    assert not await definition_review.shared_holds("o", "n", "demoted", sha)
    # A key Postgres cannot store has no head, and no statement is sent for it.
    sent = len(heads.statements)
    assert await shared_repo.fetch_shared("o", "n", "k\x00") is None
    assert len(heads.statements) == sent


async def test_memory_lineage_traces_the_head(
    heads: Heads, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.insights.store import audit as audit_repo

    async def no_audit(*_: Any, **__: Any) -> list[Any]:
        return []

    async def no_candidate(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(audit_repo, "list_by_request_id", no_audit)
    monkeypatch.setattr(learnings_repo, "find_candidate_for_promotion", no_candidate)
    heads.put(_row("k", "the promoted value", promoted_by="auto"))
    out = await handle_memory_lineage(
        MemoryLineageInput(org="o", namespace="n", agent="a", memory_key="k")
    )
    assert (out.found, out.mechanism) == (True, "auto")
    assert [(s.agent, s.user_id) for s in out.supporters] == [("agent", "alice")]


async def test_run_retention_keeps_the_keys_with_a_live_shared_head(heads: Heads) -> None:
    heads.put(_row("kept", "v"), _row("demoted", "v", tombstoned_at=NOW))
    got = await run_retention.promoted_keys_of(
        None, org="o", namespace="n", keys=["kept", "demoted", "never", "kept"]
    )
    assert got == {"kept"}


async def test_an_export_counts_the_live_shared_heads_it_leaves_behind(heads: Heads) -> None:
    from server.cli import instance_export

    class Counts:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            assert "loom.shared FINAL" not in sql
            return []

    await instance_export._left_behind(Counts(), ["o"], {"o": ["n"]})
    [(count, args)] = [s for s in heads.statements if "loom.shared_current" in s[0]]
    assert "row->>'tombstoned_at' IS NULL" in count and "count(*)" in count
    assert args == (["o"], ["o/n", "o/"])


async def test_under_clickhouse_only_the_readers_read_loom_shared_and_never_postgres(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def no_postgres(*_: Any, **__: Any) -> Any:
        raise AssertionError("a ClickHouse-only shared read reached Postgres")

    monkeypatch.setattr(settings, "storage_authority", "clickhouse")
    for name in ("fetch", "fetchrow", "fetchval", "transaction"):
        monkeypatch.setattr(pg, name, no_postgres)
    row = _row("k", "the promoted value", version=4)
    recording = RecordingCH().on("FROM loom.shared FINAL", [row])
    monkeypatch.setattr(ch, "_ch", recording)
    assert await shared_repo.shared_values("o", "n", ["k"]) == {
        "k": (json.dumps("the promoted value"), 4)
    }
    assert ("n", "k") in await shared_repo.guidance_heads("o", [("n", "k")])
    assert await shared_repo.fetch_shared("o", "n", "k") == row
    await shared_repo.shared_definitions("o", "n", 5)
    await shared_repo.definition_rows("o", "n", 5)
    assert await run_retention.promoted_keys_of(recording, org="o", namespace="n", keys=["k"]) == {
        "k"
    }
    assert len(recording.calls) == 6
    assert all("FROM loom.shared FINAL" in c.sql for c in recording.calls)
