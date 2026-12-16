"""The ClickHouse authority sends the registry, push setup and mirror statements it sent
before they had a Postgres twin, byte for byte, and opens no Postgres pool: every store
function that branches on `pg.enabled()` (`server/knowledge/store/sources.py`,
`source_push.py`, `mirrors.py`, `source_access.active_sources`, the census's counts of
registry rows, the namespace census, an instance export's registry reads and the reseal of
the registry's credentials) runs against a recorder, and what it sent is compared with
`fixtures/knowledge_sources_ch_statements.json`.

Regenerate the golden file with
`python -m tests.unit.test_knowledge_sources_ch_path --capture` only when a ClickHouse
statement of these functions changes on purpose."""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Awaitable, Callable
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli import instance_export, secrets
from server.core import pg
from server.erasure.store import census
from server.identity.store import namespace_census
from server.knowledge.domain.source_push import PushRegistration
from server.knowledge.domain.sources import KnowledgeSource
from server.knowledge.store import mirrors, source_access, source_push, sources
from tests.unit.ch_fake import RecordingCH

GOLDEN = Path(__file__).parent / "fixtures" / "knowledge_sources_ch_statements.json"
ORG, NS = "acme", "team"
AT = datetime(2026, 1, 2, 3, 4, 5)

SOURCE = KnowledgeSource(
    org=ORG,
    namespace=NS,
    name="docs",
    kind="gdrive",
    source_id="00000000-0000-4000-8000-000000000001",
    items=[{"type": "folder", "id": "f1"}],
    credential_enc="sealed",
    created_by="ana",
    created_at=AT,
)
PUSH = PushRegistration(ORG, NS, "docs", SOURCE.source_id, "gdrive", "g1", "fp")

Call = Callable[[RecordingCH], Awaitable[Any]]

CALLS: dict[str, Call] = {
    "crawl_approval_page": lambda ch: sources.crawl_approval_page(("", "", ""), maximum=5, ch=ch),
    "crawl_approval_values": lambda ch: sources.crawl_approval_values(
        ORG, NS, "docs", maximum=5, ch=ch
    ),
    "reseal_crawl_approval": lambda ch: sources.reseal_crawl_approval(
        ORG, NS, SOURCE.source_id, "old", "new", ch=ch
    ),
    "crawl_history": lambda ch: sources.crawl_history(ORG, maximum=5, ch=ch),
    "crawl_orgs": lambda ch: sources.crawl_orgs(maximum=5, ch=ch),
    "invalidate_crawl_approvals": lambda ch: sources.invalidate_crawl_approvals(ORG, ch=ch),
    "list_sources": lambda ch: sources.list_sources(ORG, NS, ch=ch),
    "reads_through": lambda ch: sources.reads_through(ORG, NS, ["c1"], ch=ch),
    "sources_in": lambda ch: sources.sources_in(ORG, [NS], ch=ch),
    "active_sources_in": lambda ch: sources.active_sources_in(ORG, [NS], ch=ch),
    "collection_sources": lambda ch: sources.collection_sources(
        ORG, hidden=["c/x"], limit=5, ch=ch
    ),
    "connected_sources": lambda ch: sources.connected_sources(ORG, "sub", ch=ch),
    "all_active_sources": lambda ch: sources.all_active_sources(ch=ch),
    "pending_delete_sources": lambda ch: sources.pending_delete_sources(ch=ch),
    "get_source": lambda ch: sources.get_source(ORG, NS, "docs", ch=ch),
    "latest_source": lambda ch: sources.latest_source(ORG, NS, "docs", ch=ch),
    "active_count": lambda ch: sources.active_count(ORG, NS, ch=ch),
    "active_count_owner": lambda ch: sources.active_count(
        ORG, NS, connected=True, owner_subject="sub", ch=ch
    ),
    "connected_owner_namespaces": lambda ch: sources.connected_owner_namespaces(
        ORG, "sub", "gdrive", ch=ch
    ),
    "erase_connected_owner": lambda ch: sources.erase_connected_owner(
        ORG, NS, "sub", "gdrive", ch=ch
    ),
    "worker_owner_namespaces": lambda ch: sources.worker_owner_namespaces(
        ORG, "sub", before=None, ch=ch
    ),
    "worker_owner_namespaces_before": lambda ch: sources.worker_owner_namespaces(
        ORG, "sub", before=100, ch=ch
    ),
    "worker_owner_sources": lambda ch: sources.worker_owner_sources(
        ORG, NS, "sub", before=100, ch=ch
    ),
    "erase_worker_owner": lambda ch: sources.erase_worker_owner(ORG, NS, "sub", before=None, ch=ch),
    "holds_assigned": lambda ch: sources.holds_assigned(ORG, NS, ch=ch),
    "assigned_in": lambda ch: sources.assigned_in(ORG, [NS], limit=5, ch=ch),
    "assigned_to": lambda ch: sources.assigned_to(ORG, NS, "w", limit=5, ch=ch),
    "assigned_across": lambda ch: sources.assigned_across(ORG, "w", ch=ch),
    "assigned_sources_page": lambda ch: sources.assigned_sources_page(("", "", ""), ch=ch),
    "insert_source": lambda ch: sources.insert_source(SOURCE, ch=ch),
    "sources_with_gap_above": lambda ch: sources.sources_with_gap_above(5, limit=3, ch=ch),
    "failing_sources": lambda ch: sources.failing_sources(
        ORG, sample=3, scope="", scope_params={}, ch=ch
    ),
    "sources_changed_since": lambda ch: sources.sources_changed_since(AT, ch=ch),
    "worker_restore_inventory": lambda ch: sources.worker_restore_inventory(ch=ch),
    "worker_account_sources": lambda ch: sources.worker_account_sources(ORG, ["c1"], ch=ch),
    "erase_worker_accounts": lambda ch: sources.erase_worker_accounts(ORG, NS, ["c1"], ch=ch),
    "worker_history_owners": lambda ch: sources.worker_history_owners(ch=ch),
    "worker_history_owners_org": lambda ch: sources.worker_history_owners(org=ORG, ch=ch),
    "connected_history": lambda ch: sources.connected_history(ch=ch),
    "connected_history_owner": lambda ch: sources.connected_history(
        owner=(ORG, "sub", "gdrive"), ch=ch
    ),
    "push_get": lambda ch: source_push.get(ORG, NS, SOURCE.source_id, ch=ch),
    "push_put": lambda ch: source_push.put(PUSH, ch=ch),
    "push_drive_page": lambda ch: source_push.drive_page(("", "", ""), ch=ch),
    "push_sealed_page": lambda ch: source_push.sealed_page(("", "", ""), ch=ch),
    "mirrors_of": lambda ch: mirrors.mirrors_of(ORG, [NS], ch=ch),
    "mirrors_of_live": lambda ch: mirrors.mirrors_of(ORG, [NS], live_only=True, ch=ch),
    "mirrors_any_live": lambda ch: mirrors.any_live(ch=ch),
    "forget_mirrors": lambda ch: mirrors.forget_mirrors(ORG, {"acl-1": NS}, ch=ch),
    "add_mirror": lambda ch: mirrors.add_mirror(ORG, NS, "acl-1", ch=ch),
    "active_sources": lambda ch: source_access.active_sources(ORG, [NS], ch=ch),
    "active_sources_workers": lambda ch: source_access.active_sources(
        ORG, [NS], workers=True, ch=ch
    ),
    "connected_source_residue": lambda ch: census.connected_source_residue(
        ORG, NS, "sub", "gdrive", ch=ch
    ),
    "worker_source_residue": lambda ch: census.worker_source_residue(
        ORG, "sub", before=None, ch=ch
    ),
    "worker_account_residue": lambda ch: census.worker_account_residue(ORG, ["c1"], ch=ch),
    "connected_restore_residue": lambda ch: census.connected_restore_residue(ch=ch),
    "namespace_in_use": lambda ch: namespace_census.in_use(
        ORG, NS, ["loom.knowledge_source_push"], ch=ch
    ),
    "export_left_behind": lambda ch: instance_export._left_behind(ch, [ORG], None),
    "export_left_behind_only": lambda ch: instance_export._left_behind(ch, [ORG], {ORG: [NS]}),
    "reseal_credentials": lambda ch: secrets._reseal_registry(
        "loom.knowledge_sources",
        "credential_enc",
        "knowledge_sources.credential",
        dry_run=True,
        ch=ch,
    ),
    "reseal_push": lambda ch: secrets._reseal_registry(
        "loom.knowledge_source_push",
        "secret_enc",
        "knowledge_source_push.secret",
        dry_run=True,
        ch=ch,
    ),
}


def _plain(value: Any) -> Any:
    return value.isoformat() if isinstance(value, datetime) else value


def _sent(ch: RecordingCH) -> list[Any]:
    return [
        [s.kind, s.sql, s.table or "", {k: _plain(v) for k, v in sorted(s.params.items())}]
        + ([[{k: _plain(v) for k, v in sorted(r.items())} for r in s.rows]] if s.rows else [])
        for s in ch.calls
    ]


def _recorded() -> dict[str, list[Any]]:
    out: dict[str, list[Any]] = {}
    for label, call in CALLS.items():
        ch = RecordingCH(strict=False).on("count() AS n", [{"n": 0}])
        asyncio.run(call(ch))
        out[label] = json.loads(json.dumps(_sent(ch), default=str))
    return out


def _clickhouse_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pg, "enabled", lambda: False)

    def refuse(*_: Any, **__: Any) -> Any:
        raise AssertionError("the ClickHouse authority sent a Postgres statement")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction", "dedicated"):
        monkeypatch.setattr(pg, name, refuse)
    monkeypatch.setattr(sources, "naive_utc_now_seconds", lambda: AT)


# `assigned_in` runs as itself, not as the stand-in other unit tests read it through.
@pytest.mark.copy_stamps
def test_each_function_sends_the_recorded_statements_and_no_postgres_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clickhouse_alone(monkeypatch)
    golden = json.loads(GOLDEN.read_text(encoding="utf-8"))
    recorded = _recorded()
    assert recorded.keys() == golden.keys()
    for label, sent in recorded.items():
        assert sent == golden[label], label


def _capture() -> None:
    with pytest.MonkeyPatch.context() as mp:
        _clickhouse_alone(mp)
        GOLDEN.write_text(json.dumps(_recorded(), indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    if "--capture" in sys.argv:
        _capture()
