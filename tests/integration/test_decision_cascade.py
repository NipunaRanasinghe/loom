"""The decision cascade on the real schema, under either memory authority: a document
deleted by a person retires the decisions mined from it alone (a tombstone with the
cascade's trace and no content refusal, edges `retired`), keeps each one a person stood
behind (pinned, attested, edited, outcome recorded) with that reason and leaves another
writer's decision citing it as it was, lists the document as recently deleted with the
decisions a restore brings back, and its restore brings them back with their ids; a
privacy removal purges the unpinned decision and keeps the pinned one with no quote, of
a document at an address of a PR's shape too, before and after the document purge;
`decisions_of` and the namespace report count them. A delete under a deferred privacy
record retires them as `deleted`, and once the record is cancelled the restore brings
them back. A document an older build deletes and restores (its own tombstone and row)
retires and revives them; a move retires them as `moved`; a decision a person restores
while its document is gone is kept; a restore past the window answers `expired`, and one
whose key another writer took answers `replaced`. A key mined again from a second
document follows that document: a privacy removal of the first keeps a pinned row with
the second's edge untouched, an erasure of the first's uploader purges the key, and a
key an older build wrote again is retired with the second document. A privacy purge
deferred behind running mutations takes the decision out of `memory.get` and
`memory.search` at once and purges it once they drain; a document whose TTL dropped its
rows retires its decisions as `ttl` (ClickHouse authority); a delete whose delivery is
parked retires them only once the delivery lands (Postgres authority).

A defect these fail on: a statement the schema refuses (the candidate read, the cause
reads, the deleted list's reads), a retire that records a refusal or names another
trace, a frozen decision retired, a restore that leaves a decision tombstoned or gives
it a new id, a privacy removal that leaves a row or a quote, a preview that counts what
a removal would not touch, a keep that empties the quotes of a live document, a key
selected again once settled, a row the cascade writes for another writer, a deferred
record read as a privacy removal, an earlier row's edge read as a person's restore, a
deferred purge that leaves the row served, and a cascade that acts on a document
ClickHouse still serves.

Documents, decisions and the cascade run in-process on this process's stores. The
cascade reads ClickHouse's copy of the rows and documents, so under the Postgres
authority each pass first waits until the copy holds every memory revision the namespace
committed; a document write publishes its own row before it answers. Skips without
LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from server.core import pg
from server.core.ch import get_client
from server.knowledge.api.models_inspect import CascadeCounts, KnowledgeInspectInput
from server.knowledge.api.models_knowledge import KnowledgeListInput, KnowledgeRestoreInput
from server.knowledge.app import document_state
from server.knowledge.app.document_reads import handle_knowledge_list
from server.knowledge.app.inspect import handle_knowledge_inspect
from server.knowledge.app.restore import handle_knowledge_restore
from server.memory.app import decision_cascade
from server.memory.domain.lineage import EXTRACTOR_AGENT
from server.memory.store import memory_rows_by_identity_keys
from tests.integration import _lineage as lineage
from tests.integration._eventually import wait_until
from tests.integration._resources import unique_org

pytestmark = pytest.mark.asyncio

NS = "decisions"
URI = "design/storage.md"
ANA = lineage.ANA
PAGE_OUTCOME = "Readers fetch one page of rows at a time."
RETRY_OUTCOME = "Writes retry three times with backoff."
PAGE_READS = "Storage > Page reads"  # the section the fake model names the decision by
COPY = "design/storage-copy.md"
# Four sections of two sentences each: the fake model mines one decision from each.
FOUR_SECTIONS = lineage.DOC + (
    "\n## Compaction\n\n"
    "Parts merge once a night. "
    "A merge in working hours would slow the readers down.\n\n"
    "## Backups\n\n"
    "Backups run every hour. "
    "A daily backup would lose a day of writes.\n"
)


@pytest.fixture
async def org(ch_client: Any, monkeypatch: pytest.MonkeyPatch) -> str:
    """A fresh org, with this process's client connected and the fake model chosen on
    purpose (the extractor refuses one it fell back to)."""
    from server.settings import Settings, settings

    await get_client().connect()
    monkeypatch.setattr(settings, "llm_provider", "fake")
    monkeypatch.setattr(Settings, "llm_provider_inferred", lambda self: False)
    monkeypatch.setattr(settings, "decision_cascade_enabled", True)
    return unique_org("cascade")


async def _mined(org: str) -> tuple[str, str]:
    """The document written by ana and its two decisions mined; the keys, sorted."""
    with lineage.as_person(org, [NS], ANA):
        await lineage.add(org, NS, URI)
    keys = sorted(await lineage.mine(org, NS, URI))
    assert len(keys) == 2
    return keys[0], keys[1]


async def _pass(org: str, ns: str = NS, doc_namespaces: tuple[str, ...] = (NS,)) -> Counter[str]:
    """One cascade sweep of the namespace, as the lineage worker runs it, once ClickHouse
    holds every revision the authority committed."""
    await lineage.projected(org, ns)
    counts: Counter[str] = Counter()
    await decision_cascade.cascade_namespace(org, ns, list(doc_namespaces), counts)
    return counts


async def _effects(org: str) -> tuple[int, int]:
    """What removing the document would do to its decisions (unfrozen, frozen), once
    ClickHouse holds every revision the authority committed: a decision counts only once
    its first version names its author (`loom.memory_versions`)."""
    await lineage.projected(org, NS)
    out = await handle_knowledge_inspect(
        KnowledgeInspectInput(org=org, namespace=NS, decisions_of=[URI])
    )
    (effect,) = out.removal_effects
    return effect.decisions_unfrozen, effect.decisions_frozen


async def _refusals(org: str) -> int:
    """The org's content refusals, where the authority keeps them."""
    if pg.enabled():
        n = await pg.fetchval("SELECT count(*) FROM loom.memory_refusals WHERE org = $1", org)
        return int(n or 0)
    row = await get_client().query_one(
        "SELECT count() AS n FROM loom.memory_refusals WHERE org = {org:String}", {"org": org}
    )
    return int((row or {}).get("n") or 0)


async def _heads(org: str, keys: list[str], ns: str = NS) -> dict[str, dict[str, Any]]:
    """key -> the extractor's head of each key as the authority holds it, a tombstone
    included."""
    idents = [(org, ns, EXTRACTOR_AGENT, "-", "-", k) for k in keys]
    found = await memory_rows_by_identity_keys(idents, sequential=True, include_tombstoned=True)
    return {
        row.memory_key: {
            "memory_id": str(row.memory_id),
            "tombstoned_at": row.tombstoned_at,
            "source_trace": row.source_trace or "",
        }
        for row in found.values()
    }


def _section(row: dict[str, Any]) -> str:
    """The section a mined row cites."""
    return str(row["source_resource_id"]).rpartition("#")[2]


def _by_key(edges: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for e in edges:
        out.setdefault(e["memory_key"], []).append(e)
    return out


def _as_ana(base: str, token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
    """ana's call through the server: the op writes its own audit row."""
    r = httpx.post(
        f"{base}/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"}, timeout=120
    )
    assert r.status_code == 200, r.text
    out: dict[str, Any] = r.json()
    return out


async def test_a_delete_retires_the_decisions_and_a_restore_brings_them_back(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """AC-G6 and the pinned part of AC-G7: the unpinned decision is retired with the
    cascade's trace and no refusal, the pinned one is kept, the namespace report counts
    both, the deleted list names what a restore brings back, and the restore brings the
    retired one back under its own id."""
    retired, pinned = await _mined(org)
    assert await _effects(org) == (2, 0)
    await lineage.pin(org, NS, pinned)
    assert await _effects(org) == (1, 1)
    ids = {k: r["memory_id"] for k, r in (await lineage.rows(org, NS)).items()}
    refusals = await _refusals(org)

    token = mint_test_token(
        org=org, namespaces=[NS], roles=["writer"], subject=ANA, is_service_account=False
    )
    _as_ana(
        control_plane_url,
        token,
        "knowledge.delete",
        {"org": org, "namespace": NS, "source_uri": URI},
    )
    counts = await _pass(org)
    assert (counts["retired"], counts["kept"]) == (1, 1)
    heads = await _heads(org, [retired, pinned])
    assert heads[retired]["tombstoned_at"] is not None
    assert heads[retired]["source_trace"] == "decision_cascade:deleted"
    assert heads[pinned]["tombstoned_at"] is None
    assert await _refusals(org) == refusals
    by_key = {e["memory_key"]: e for e in await lineage.edges(org, namespace=NS)}
    assert (by_key[retired]["state"], by_key[retired]["cause"]) == ("retired", "deleted")
    assert (by_key[pinned]["state"], by_key[pinned]["kept_by"]) == ("kept", "pinned")
    report = await handle_knowledge_inspect(KnowledgeInspectInput(org=org, namespace=NS))
    assert report.cascade == CascadeCounts(retired=1, kept=1), report.skipped
    # A second pass finds nothing to do.
    assert +await _pass(org) == Counter()

    async def deleted() -> Any:
        with lineage.as_person(org, [NS], ANA):
            listed = await handle_knowledge_list(
                KnowledgeListInput(org=org, namespace=NS, deleted_only=True)
            )
        return listed.rows[0] if listed.rows and listed.rows[0].deleted_reason else None

    # The delete's audit row lands after its answer.
    for _ in range(60):
        if (row := await deleted()) is not None:
            break
        await asyncio.sleep(0.5)
    assert row is not None
    assert (row.source_uri, row.deleted_reason, row.decisions_restorable) == (URI, "person", 1)
    assert row.deleted_by == ANA
    assert row.decisions_restorable_ids == [ids[retired]]
    assert row.decisions_restorable_until is not None

    out = await handle_knowledge_restore(
        KnowledgeRestoreInput(org=org, namespace=NS, source_uri=URI)
    )
    assert out.restored and out.decisions_restored == 1, out
    heads = await _heads(org, [retired])
    assert heads[retired]["tombstoned_at"] is None
    assert heads[retired]["memory_id"] == ids[retired]
    by_key = {e["memory_key"]: e for e in await lineage.edges(org, namespace=NS)}
    assert by_key[retired]["state"] == "live"
    # The document is live again: the kept edge goes back to live at the next pass.
    await _pass(org)
    by_key = {e["memory_key"]: e for e in await lineage.edges(org, namespace=NS)}
    assert by_key[pinned]["state"] == "live"
    assert (
        await handle_knowledge_list(KnowledgeListInput(org=org, namespace=NS, deleted_only=True))
    ).rows == []


async def test_a_delete_keeps_each_decision_a_person_stood_behind_and_no_other_writer_s(
    org: str,
) -> None:
    """AC-G7: of four decisions mined from the document, the pinned, the attested, the
    edited and the one with a recorded outcome are each kept with that reason, and a
    decision another agent recorded citing the document is left as it was. Fails when a
    frozen decision is retired or kept under another reason, or when the cascade writes
    a row or an edge for a writer other than the extractor."""
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app.decision import handle_decision_record

    with lineage.as_person(org, [NS], ANA):
        await lineage.add(org, NS, URI, FOUR_SECTIONS)
    assert len(await lineage.mine(org, NS, URI)) == 4
    rows = await lineage.rows(org, NS)
    key_of = {_section(r): k for k, r in rows.items()}
    reasons = {
        "Storage > Page reads": "pinned",
        "Storage > Retries": "attested",
        "Storage > Compaction": "edited",
        "Storage > Backups": "outcome",
    }
    for section, how in reasons.items():
        key = key_of[section]
        # A person's outcome reads `edited` (its text is theirs); the tag alone freezes one
        # whose text is the extractor's.
        actor = SYNC_WORKER_ACTOR if how == "outcome" else lineage.PERSON
        await lineage.freeze(org, NS, key, rows[key]["memory_id"], how, actor=actor)
    other = await handle_decision_record(
        DecisionRecordInput(
            org=org,
            namespace=NS,
            agent="planner",
            category="design:fake",
            scenario="Storage engine",
            reasoning="The planner read the storage design.",
            outcome="The store keeps every row in one table.",
            confidence=0.9,
            source_resource_id=f"knowledge:{NS}/{URI}#Storage",
        )
    )
    planner = (org, NS, "planner", "-", "-", other.memory_key)
    (before,) = (await memory_rows_by_identity_keys([planner], sequential=True)).values()

    await lineage.delete(org, NS, URI)
    want = {key_of[s]: [("kept", how, "deleted")] for s, how in reasons.items()}
    for _ in range(30):  # a pass leaves a key whose author ClickHouse does not hold yet
        await _pass(org)
        edges = _by_key(await lineage.edges(org, namespace=NS))
        got = {k: [(e["state"], e["kept_by"], e["cause"]) for e in edges[k]] for k in want}
        if got == want:
            break
        await asyncio.sleep(0.5)
    assert got == want
    assert {e["agent"] for es in edges.values() for e in es} == {EXTRACTOR_AGENT}
    heads = await _heads(org, list(want))
    assert all(h["tombstoned_at"] is None for h in heads.values()), heads
    found = await memory_rows_by_identity_keys([planner], sequential=True, include_tombstoned=True)
    (after,) = found.values()
    assert (after.version, after.tombstoned_at) == (before.version, None)
    assert +await _pass(org) == Counter()


async def test_a_privacy_removal_purges_the_unpinned_decision_and_keeps_no_quote(
    org: str,
) -> None:
    gone, pinned = await _mined(org)
    await lineage.pin(org, NS, pinned)
    await lineage.privacy_remove(org, NS, URI)
    for _ in range(30):
        await _pass(org)
        states = {e["memory_key"]: e for e in await lineage.edges(org, namespace=NS)}
        if states[gone]["state"] == "deleted":
            break
    assert (states[gone]["state"], states[gone]["cause"], states[gone]["quotes"]) == (
        "deleted",
        "retention",
        "[]",
    )
    assert gone not in await lineage.rows(org, NS)
    kept = states[pinned]
    assert (kept["state"], kept["kept_by"], kept["cause"]) == ("kept", "pinned", "retention")
    assert (kept["quotes"], kept["check_flags"]) == ("[]", "[]")
    assert kept["source_uri"] == URI
    heads = await _heads(org, [pinned])
    assert heads[pinned]["tombstoned_at"] is None
    out = await handle_knowledge_restore(
        KnowledgeRestoreInput(org=org, namespace=NS, source_uri=URI)
    )
    assert (out.restored, out.reason) == (False, "purged")


@pytest.mark.parametrize("purged", [False, True], ids=["removed", "purged"])
async def test_a_privacy_removal_of_a_document_at_a_pr_address_purges_its_decisions(
    org: str, purged: bool
) -> None:
    """A document stored at an address of a PR's shape reads as any document: its privacy
    removal purges the decisions mined from it, and so does the removal record once the
    document purge has taken every row of it."""
    from server.knowledge.app import document_removals
    from server.knowledge.workers import document_purge

    uri = "pr:github.com/acme/shop#7"
    with lineage.as_person(org, [NS], ANA):
        await lineage.add(org, NS, uri)
    keys = await lineage.mine(org, NS, uri)
    assert keys
    await lineage.privacy_remove(org, NS, uri)
    if purged:
        records = await document_removals.removals_where(org, NS, state="removed", limit=10)
        assert await document_purge._purge_batch(org, NS, records, "p_pr") == (1, 0, 0)
        assert await document_state.head_facts(org, NS, [uri]) == {}
    for _ in range(30):
        await _pass(org)
        states = {e["memory_key"]: e for e in await lineage.edges(org, namespace=NS)}
        if all(states[k]["state"] == "deleted" for k in keys):
            break
    assert {(states[k]["state"], states[k]["cause"], states[k]["quotes"]) for k in keys} == {
        ("deleted", "retention", "[]")
    }
    assert not set(keys) & set(await lineage.rows(org, NS))


async def test_a_delete_whose_privacy_removal_was_deferred_then_cancelled_restores_its_decisions(
    org: str,
) -> None:
    """Deferred, then cancelled (R-G6): a legal hold defers the document's privacy
    removal and a person deletes it. The pass retires both decisions as `deleted` and
    purges nothing; once the record is cancelled, `knowledge.restore` brings both back
    under their ids. Fails when a deferred record is read as a privacy removal."""
    first, second = await _mined(org)
    ids = {k: r["memory_id"] for k, r in (await lineage.rows(org, NS)).items()}
    await lineage.privacy_remove(org, NS, URI, held=True)
    await lineage.delete(org, NS, URI)
    counts = await _pass(org)
    assert (counts["retired"], counts["privacy_retired"]) == (2, 0)
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {(e["state"], e["cause"]) for k in (first, second) for e in edges[k]} == {
        ("retired", "deleted")
    }
    await lineage.cancel_privacy(org, NS, URI)
    out = await handle_knowledge_restore(
        KnowledgeRestoreInput(org=org, namespace=NS, source_uri=URI)
    )
    assert out.restored and out.decisions_restored == 2, out
    heads = await _heads(org, [first, second])
    assert {k: (h["tombstoned_at"], h["memory_id"]) for k, h in heads.items()} == {
        k: (None, ids[k]) for k in (first, second)
    }
    assert +await _pass(org) == Counter()


async def test_a_document_an_older_build_deletes_and_restores_retires_and_revives(
    org: str,
) -> None:
    """AC-G8 and the revive (R3): the cascade reads the tombstone whichever build wrote
    it (cause `deleted`, no audit row naming the address), and a restore an older build
    writes, which brings no decision back itself, revives them at the next pass."""
    first, second = await _mined(org)
    ids = {k: r["memory_id"] for k, r in (await lineage.rows(org, NS)).items()}
    await lineage.older_build_write(org, NS, URI, deleted=True)
    assert (await _pass(org))["retired"] == 2
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {(e["state"], e["cause"]) for k in (first, second) for e in edges[k]} == {
        ("retired", "deleted")
    }
    await lineage.older_build_write(org, NS, URI, deleted=False)
    assert (await _pass(org))["restored"] == 2
    heads = await _heads(org, [first, second])
    assert {k: (h["tombstoned_at"], h["memory_id"]) for k, h in heads.items()} == {
        first: (None, ids[first]),
        second: (None, ids[second]),
    }
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {e["state"] for k in (first, second) for e in edges[k]} == {"live"}
    assert +await _pass(org) == Counter()


async def test_a_decision_a_person_restores_while_its_document_is_gone_is_kept(
    org: str,
) -> None:
    """AC-G35: the person's restore stands. Fails when the next pass retires the row
    again, or when a later pass selects the kept key."""
    from server.memory.api.models_crud import MemoryRestoreInput
    from server.memory.app.restore import handle_memory_restore

    restored, _other = await _mined(org)
    await lineage.delete(org, NS, URI)
    assert (await _pass(org))["retired"] == 2
    with lineage.as_person(org, [NS], ANA):
        out = await handle_memory_restore(
            MemoryRestoreInput(
                org=org,
                namespace=NS,
                agent=EXTRACTOR_AGENT,
                user_id="-",
                session_id="-",
                memory_key=restored,
            )
        )
    assert out.restored, out
    assert (await _pass(org))["kept"] == 1
    (edge,) = _by_key(await lineage.edges(org, namespace=NS))[restored]
    assert (edge["state"], edge["kept_by"], edge["cause"]) == ("kept", "restored", "deleted")
    for _ in range(2):
        assert +await _pass(org) == Counter()
    assert (await _heads(org, [restored]))[restored]["tombstoned_at"] is None


async def test_a_move_retires_the_decisions_as_moved_and_keeps_a_pinned_one(
    org: str, control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    """AC-G34: a move out of the namespace leaves every read there. Fails when the
    retire's cause is not `moved` (the move's own row is written where the document
    went) or when the pinned decision is retired."""
    retired, pinned = await _mined(org)
    await lineage.pin(org, NS, pinned)
    token = mint_test_token(
        org=org,
        namespaces=[NS, "elsewhere"],
        roles=["writer"],
        subject=ANA,
        is_service_account=False,
    )
    moved_at = datetime.now(UTC)
    move = {"org": org, "namespace": NS, "to_namespace": "elsewhere", "source_uris": [URI]}
    assert _as_ana(control_plane_url, token, "knowledge.move", move)["results"][0]["moved"]
    # The move's audit row lands after its answer; the cause is read from it.
    for _ in range(60):
        if URI in await document_state.removal_events(org, NS, {URI: moved_at}):
            break
        await asyncio.sleep(0.5)
    counts = await _pass(org)
    assert (counts["retired"], counts["kept"]) == (1, 1)
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert [(e["state"], e["cause"]) for e in edges[retired]] == [("retired", "moved")]
    assert [(e["state"], e["kept_by"]) for e in edges[pinned]] == [("kept", "pinned")]


async def test_a_restore_past_the_window_and_one_another_writer_took_bring_nothing_back(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A decision another agent recorded under the key while the document was gone
    answers `replaced` and its extractor row stays tombstoned (served once, R3r); the
    other answers `expired` once its tombstone is older than 14 days."""
    from server.memory.api.models_decision import DecisionRecordInput
    from server.memory.app import restore as memory_restore
    from server.memory.app.decision import handle_decision_record

    await lineage.add(org, NS, URI)
    keys = {}
    for section, outcome in (("Page reads", PAGE_OUTCOME), ("Retries", RETRY_OUTCOME)):
        citation = f"knowledge:{NS}/{URI}#{section}"
        keys[section] = await lineage.record_as_extractor(org, NS, citation, section, outcome)
        await lineage.record_mined(org, NS, keys[section], NS, URI, section, outcome)
    taken, aged = keys["Page reads"], keys["Retries"]
    await lineage.delete(org, NS, URI)
    assert (await _pass(org))["retired"] == 2
    out = await handle_decision_record(
        DecisionRecordInput(
            org=org,
            namespace=NS,
            agent="planner",
            category="design:fake",
            scenario="Page reads",
            reasoning="The planner decided it again.",
            outcome=PAGE_OUTCOME,
            confidence=0.9,
        )
    )
    assert out.memory_key == taken

    class _Later(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            return datetime.now(tz) + timedelta(days=15)

    # memory.restore reads the tombstone's age with this clock; only the aged key's.
    real = memory_restore.handle_memory_restore

    async def restore(input: Any) -> Any:
        if input.memory_key == aged:
            monkeypatch.setattr(memory_restore, "datetime", _Later)
        try:
            return await real(input)
        finally:
            monkeypatch.setattr(memory_restore, "datetime", datetime)

    monkeypatch.setattr(memory_restore, "handle_memory_restore", restore)
    out = await handle_knowledge_restore(
        KnowledgeRestoreInput(org=org, namespace=NS, source_uri=URI)
    )
    assert out.restored and out.decisions_restored == 0, out
    assert (out.decisions_not_restored.replaced, out.decisions_not_restored.expired) == (1, 1)
    heads = await _heads(org, [taken, aged])
    assert heads[taken]["tombstoned_at"] is not None and heads[aged]["tombstoned_at"] is not None
    # The document is live again and the row retired 0 days ago: R3r leaves it.
    assert (await _pass(org))["restored"] == 0
    assert (await _heads(org, [taken]))[taken]["tombstoned_at"] is not None


async def test_a_key_mined_again_from_another_document_follows_it_and_a_privacy_removal_of_the_first_keeps_a_pinned_row(
    org: str,
) -> None:
    """K mined from A (m1), retired with A, mined again from B (m2). Two passes select
    nothing for A's gone document. A privacy removal of A purges the unpinned key though
    B is live, and keeps the pinned m2 with its own edge at B untouched (live, quotes
    kept) and A's edge `kept` without its quotes; the next pass selects nothing."""
    first, pinned = await _mined(org)
    await lineage.delete(org, NS, URI)
    assert (await _pass(org))["retired"] == 2
    await lineage.add(org, NS, COPY)
    assert sorted(await lineage.mine(org, NS, COPY)) == [first, pinned]
    rows = await lineage.rows(org, NS)
    edges = _by_key(await lineage.edges(org, namespace=NS))
    for key in (first, pinned):
        by_uri = {e["source_uri"]: e for e in edges[key]}
        assert (
            by_uri[COPY]["state"] == "live" and by_uri[COPY]["memory_id"] == rows[key]["memory_id"]
        )
        assert (
            by_uri[URI]["state"] == "retired" and by_uri[URI]["memory_id"] != rows[key]["memory_id"]
        )
    for _ in range(2):
        assert +await _pass(org) == Counter()
    await lineage.pin(org, NS, pinned)
    await lineage.privacy_remove(org, NS, URI)
    for _ in range(30):
        await _pass(org)
        edges = _by_key(await lineage.edges(org, namespace=NS))
        if all(e["state"] == "deleted" for e in edges.get(first, [])):
            break
    assert first not in await lineage.rows(org, NS)
    by_uri = {e["source_uri"]: e for e in edges[pinned]}
    assert (by_uri[COPY]["state"], by_uri[COPY]["cause"]) == ("live", "")
    assert by_uri[COPY]["quotes"] != "[]"
    kept = by_uri[URI]
    assert (kept["state"], kept["kept_by"], kept["cause"], kept["quotes"]) == (
        "kept",
        "pinned",
        "retention",
        "[]",
    )
    assert (await _heads(org, [pinned]))[pinned]["tombstoned_at"] is None
    assert +await _pass(org) == Counter()


async def test_a_key_an_older_build_writes_again_from_another_document_is_retired_with_it(
    org: str,
) -> None:
    """Re-mined under N-1: K is mined from A and retired with it, then a build without
    lineage writes K again citing B, with no edge. The backfill gives the new row a
    `live` edge at B and leaves A's edge as it was, and B's delete retires the row (R10):
    A's `retired` edge names the earlier row, so it is not read as a person's restore
    (R7). Fails when the new row is kept, or A's edge is rewritten."""
    await _mined(org)
    rows = await lineage.rows(org, NS)
    (key,) = [k for k, r in rows.items() if _section(r) == PAGE_READS]
    await lineage.delete(org, NS, URI)
    assert (await _pass(org))["retired"] == 2
    await lineage.add(org, NS, COPY)
    citation = f"knowledge:{NS}/{COPY}#{PAGE_READS}"
    assert await lineage.record_as_extractor(org, NS, citation, PAGE_READS, PAGE_OUTCOME) == key
    assert await lineage.backfill(org, NS) == 1
    row = (await lineage.rows(org, NS))[key]
    by_uri = {e["source_uri"]: e for e in _by_key(await lineage.edges(org, namespace=NS))[key]}
    assert (by_uri[COPY]["state"], by_uri[COPY]["memory_id"]) == ("live", row["memory_id"])
    assert (by_uri[URI]["state"], by_uri[URI]["cause"]) == ("retired", "deleted")
    assert by_uri[URI]["memory_id"] != row["memory_id"]
    earlier = by_uri[URI]["version"]
    assert +await _pass(org) == Counter()

    await lineage.delete(org, NS, COPY)
    assert (await _pass(org))["retired"] == 1
    head = (await _heads(org, [key]))[key]
    assert (head["memory_id"], head["source_trace"]) == (
        row["memory_id"],
        "decision_cascade:deleted",
    )
    assert head["tombstoned_at"] is not None
    by_uri = {e["source_uri"]: e for e in _by_key(await lineage.edges(org, namespace=NS))[key]}
    assert (by_uri[COPY]["state"], by_uri[COPY]["cause"], by_uri[COPY]["kept_by"]) == (
        "retired",
        "deleted",
        "",
    )
    assert by_uri[URI]["version"] == earlier


async def test_an_erasure_of_the_first_document_s_uploader_purges_a_key_mined_again_elsewhere(
    org: str,
) -> None:
    """Re-mined, then privacy, by an erasure: K is mined from A, retired with it, and
    mined again from B. An erasure of A's uploader stamps A's edges `erasure` with no
    quote, and the pass purges K though B is live (the mark): the row's words may repeat
    the erased text. Fails when the erasure leaves A's quotes, or K stays served."""
    from server.erasure.api.erasure import ErasureRequestInput
    from server.erasure.app import handlers as erasure

    user = "u-cascade"
    with lineage.as_person(org, [NS], ANA, user):
        await lineage.add(org, NS, URI)
    keys = sorted(await lineage.mine(org, NS, URI))
    await lineage.delete(org, NS, URI)
    assert (await _pass(org))["retired"] == 2
    await lineage.add(org, NS, COPY)
    assert sorted(await lineage.mine(org, NS, COPY)) == keys
    out = await erasure.handle_erasure_request(
        ErasureRequestInput(
            org=org, scope_type="user_id", scope_value=user, requester="cascade-test"
        )
    )
    assert out.status == "completed", out
    first = [e for e in await lineage.edges(org, namespace=NS, source_uri=URI)]
    assert {(e["memory_key"], e["cause"], e["quotes"]) for e in first} == {
        (k, "erasure", "[]") for k in keys
    }
    # A purge waits for running mutations, and its edges for the purge's confirmation.
    for _ in range(30):
        await _pass(org)
        left = await lineage.edges(org, namespace=NS)
        if all(e["state"] == "deleted" for e in left):
            break
        await asyncio.sleep(0.5)
    assert {(e["state"], e["quotes"]) for e in left} <= {("deleted", "[]")}, left
    assert not set(keys) & set(await lineage.rows(org, NS))


async def test_a_privacy_purge_deferred_behind_running_mutations_tombstones_at_once(
    org: str,
    control_plane_url: str,
    mint_test_token: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """While the mutation tables are behind, phase 1 alone runs: the decision leaves every
    read at once (`memory.get` finds no row and `memory.search` no hit, so no hit carries
    its `use_guidance`; the tombstone has the privacy trace), its edges carry the cause
    and stay selected, a pass that waits writes nothing and counts no phase 1 again, and
    the purge runs once the mutations drain. Fails when a deferred purge leaves the row
    served, or the next pass does not purge it.

    The gate is stubbed: holding a real `loom.memory_versions` mutation open takes
    `SYSTEM STOP MERGES` on a table every test of the suite writes, and
    tests/unit/test_decision_purge.py reads the gate itself."""
    gone, _other = await _mined(org)
    section = _section((await lineage.rows(org, NS))[gone])
    query = {PAGE_READS: PAGE_OUTCOME, "Storage > Retries": RETRY_OUTCOME}[section]
    token = mint_test_token(org=org, namespaces=[NS], roles=["writer"])

    def served() -> tuple[bool, bool]:
        """Whether memory.get and memory.search answer the decision."""
        get = {"org": org, "namespace": NS, "agent": EXTRACTOR_AGENT, "memory_key": gone}
        search = {"org": org, "namespace": NS, "agent": "*", "query": query, "top_k": 5}
        hits = _as_ana(control_plane_url, token, "memory.search", search)["results"]
        return (
            bool(_as_ana(control_plane_url, token, "memory.get", get)["found"]),
            any(h["memory_key"] == gone for h in hits),
        )

    wait_until(lambda: served() == (True, True), max_wait=60, description="the decision served")
    behind = [True]

    async def mutations_behind() -> bool:
        return behind[0]

    monkeypatch.setattr(decision_cascade.decision_purge, "mutations_behind", mutations_behind)
    await lineage.privacy_remove(org, NS, URI)
    counts = await _pass(org)
    assert (counts["privacy_retired"], counts["purge_deferred"]) == (2, 2)
    head = (await _heads(org, [gone]))[gone]
    assert head["tombstoned_at"] is not None
    assert head["source_trace"] == "decision_cascade:privacy:retention"
    assert served() == (False, False)
    (edge,) = _by_key(await lineage.edges(org, namespace=NS))[gone]
    assert (edge["state"], edge["cause"]) == ("live", "retention")
    # Still behind: the key stays selected and nothing more is written.
    counts = await _pass(org)
    assert (counts["privacy_retired"], counts["purge_deferred"]) == (0, 2)
    behind[0] = False
    for _ in range(30):
        await _pass(org)
        (edge,) = _by_key(await lineage.edges(org, namespace=NS))[gone]
        if edge["state"] == "deleted":
            break
    assert (edge["state"], edge["quotes"]) == ("deleted", "[]")
    assert gone not in await lineage.rows(org, NS)


async def test_a_document_its_ttl_dropped_retires_its_decisions_as_ttl(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-G8's TTL: the document's rows are gone with no tombstone, in a deployment
    whose documents expire. Fails when the cascade misses a document with no row, or
    names another cause."""
    if pg.enabled():
        pytest.skip("the Postgres authority refuses a document TTL")
    from server.settings import settings

    first, second = await _mined(org)
    monkeypatch.setattr(settings, "retention_documents_days", 30)
    await get_client().execute(
        "DELETE FROM loom.documents WHERE org = {org:String} AND namespace = {ns:String}"
        " AND source_uri = {uri:String} SETTINGS lightweight_deletes_sync = 2",
        {"org": org, "ns": NS, "uri": URI},
    )
    assert (await _pass(org))["retired"] == 2
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {(e["state"], e["cause"]) for k in (first, second) for e in edges[k]} == {
        ("retired", "ttl")
    }
    heads = await _heads(org, [first, second])
    assert {h["source_trace"] for h in heads.values()} == {"decision_cascade:ttl"}


async def test_a_delete_whose_delivery_is_parked_retires_once_it_lands(
    org: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AC-G8 under the Postgres authority: an older build's delete is committed, but its
    loom.documents row is parked, so the candidate read still finds the document live and
    nothing is retired; once the delivery lands, the next pass retires both decisions as
    `deleted`. Fails when the cascade acts on a document ClickHouse still serves, or
    misses the delete once it is published."""
    if not pg.enabled():
        pytest.skip("deliveries exist under the Postgres authority only")
    from server.core.pg_lease import PublicationPending
    from server.knowledge.app import pg_delivery
    from server.knowledge.store import documents

    first, second = await _mined(org)

    async def refused(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("ClickHouse refused the publication")

    with monkeypatch.context() as patched:
        patched.setattr(documents, "publish", refused)
        with pytest.raises(PublicationPending):
            await lineage.older_build_write(org, NS, URI, deleted=True)
    # Parked as a delivery past its attempts is: an endless lease, fenced from now.
    where = "org = $1 AND namespace = $2 AND source_uri = $3 AND NOT settled"
    await pg.execute(
        "UPDATE loom.knowledge_deliveries SET lease_until = 'infinity', fenced_until = now()"
        f" WHERE {where}",
        org,
        NS,
        URI,
    )
    assert await _live_in_clickhouse(org)
    assert +await _pass(org) == Counter()
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {e["state"] for k in (first, second) for e in edges[k]} == {"live"}

    await pg.execute(
        f"UPDATE loom.knowledge_deliveries SET lease_until = now() WHERE {where}", org, NS, URI
    )
    for _ in range(30):
        await pg_delivery.publish_due(100)
        if not await _live_in_clickhouse(org):
            break
        await asyncio.sleep(0.5)
    assert (await _pass(org))["retired"] == 2
    edges = _by_key(await lineage.edges(org, namespace=NS))
    assert {(e["state"], e["cause"]) for k in (first, second) for e in edges[k]} == {
        ("retired", "deleted")
    }


async def _live_in_clickhouse(org: str) -> bool:
    """Whether ClickHouse's copy of the document, which the candidate read joins, is
    live."""
    row = await get_client().query_one(
        "SELECT superseded_at IS NULL AS live FROM loom.documents FINAL"
        " WHERE org = {org:String} AND namespace = {ns:String} AND source_uri = {uri:String}",
        {"org": org, "ns": NS, "uri": URI},
    )
    return bool(row and row["live"])
