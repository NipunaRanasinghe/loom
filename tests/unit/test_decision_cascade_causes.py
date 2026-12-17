"""Why a mined decision's document is gone, as the cascade reads it
(`server.memory.app.decision_causes`, the cause map of docs/architecture/decision-lineage.md):
one case per rule, a deferred privacy record that is never a privacy cause, a newer record
that does not hide an older privacy removal, a record of another document at the address,
and a move answered by the destination's audit row alone."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from server.knowledge.app.document_state import HeadFacts, RemovalEvent
from server.knowledge.domain.removals import Removal
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR
from server.memory.app import decision_causes
from server.memory.domain.lineage import REMOVAL_CAUSES, LineageEdge
from server.settings import settings

ORG, NS = "acme", "eng"
URI = "meetings/q3.md"
T0 = datetime(2026, 12, 1, 10, tzinfo=UTC)
DOC_A = "00000000-0000-0000-0000-00000000000a"
DOC_B = "00000000-0000-0000-0000-00000000000b"


def _edge(cause: str = "") -> LineageEdge:
    return LineageEdge(
        org=ORG,
        key=(NS, "decision-extractor", "-", "-", "decision:k1"),
        doc_namespace=NS,
        source_uri=URI,
        memory_id="00000000-0000-0000-0000-0000000000a1",
        section="",
        doc_revision=1,
        origin="meeting",
        item_type="",
        item_time=None,
        quotes=(),
        outcome_quote_sha256="",
        check_flags=(),
        state="live",
        cause=cause,
        kept_by="",
        pass_id="",
    )


def _head(doc_id: str = DOC_A, *, deleted: bool = True) -> HeadFacts:
    return HeadFacts(
        version=2,
        deleted=deleted,
        superseded_at=T0 if deleted else None,
        user_id="-",
        doc_id=doc_id,
        revision=1,
        metadata={},
        tags=(),
    )


def _record(
    kind: str, cause: str, state: str = "removed", doc_id: str = DOC_A, at: datetime = T0
) -> Removal:
    return Removal(
        removal_id=f"{kind}-{cause}-{state}-{doc_id[-1]}",
        kind=kind,
        cause=cause,
        state=state,
        source_name="",
        item_type="",
        item_time=None,
        hold_ids=(),
        pass_id="",
        doc_id=doc_id,
        changed_at=at,
    )


class _World:
    """The audit rows and the namespace retention the causes read."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.events: dict[str, RemovalEvent] = {}
        self.event_reads: list[tuple[str, dict[str, datetime]]] = []
        self.retention_days = 0
        self.postgres = False

        async def removal_events(org: str, ns: str, deleted_at: Any) -> Any:
            self.event_reads.append((ns, dict(deleted_at)))
            return {u: self.events[u] for u in deleted_at if u in self.events}

        async def retention(org: str, ns: str) -> int:
            return self.retention_days

        monkeypatch.setattr(decision_causes.document_state, "removal_events", removal_events)
        monkeypatch.setattr(decision_causes.registration, "namespace_retention_days", retention)
        monkeypatch.setattr(decision_causes.pg, "enabled", lambda: self.postgres)
        monkeypatch.setattr(settings, "retention_documents_days", 0)

    async def cause(
        self,
        head: HeadFacts | None,
        records: Sequence[Removal] = (),
        *,
        edge: LineageEdge | None = None,
    ) -> tuple[str, datetime | None]:
        e = edge or _edge()
        facts = {e.address: head} if head is not None else {}
        got = await decision_causes.causes(ORG, [e], facts, {e.address: records})
        return got[("decision:k1", NS, URI)]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> _World:
    return _World(monkeypatch)


def _event(event_type: str, actor: str = "human:ana", at: datetime = T0) -> RemovalEvent:
    return RemovalEvent(event_type=event_type, actor=actor, ts=at)


# Each case: the head, the address's records (newest first), the newest audit row, the
# edge's own cause, the namespace's retention; the cause and whether it came with a time.
CASES: list[tuple[str, Any, list[Removal], RemovalEvent | None, str, int, str, bool]] = [
    *[
        (f"privacy {c}", _head(), [_record("privacy", c)], None, "", 0, c, True)
        for c in ("retention", "store_deleted", "rule", "channel_change", "optout")
    ],
    (
        "purged, no row left",
        None,
        [_record("privacy", "rule", "purged")],
        None,
        "",
        0,
        "rule",
        True,
    ),
    ("edge's own erasure", _head(), [], None, "erasure", 0, "erasure", False),
    (
        "restorable source_retired",
        _head(),
        [_record("restorable", "source_retired")],
        None,
        "",
        0,
        "source_retired",
        False,
    ),
    (
        "restorable store_retired",
        _head(),
        [_record("restorable", "store_retired")],
        None,
        "",
        0,
        "store_retired",
        False,
    ),
    (
        "the sync's delete",
        _head(),
        [],
        _event("knowledge.delete", SYNC_WORKER_ACTOR),
        "",
        0,
        "store_retired",
        False,
    ),
    ("a move", _head(), [], _event("knowledge.move"), "", 0, "moved", False),
    (
        "a person's bulk delete",
        _head(),
        [],
        _event("knowledge.bulk_delete"),
        "",
        0,
        "deleted",
        False,
    ),
    ("a tombstone with no row", _head(), [], None, "", 0, "deleted", False),
    ("no row, documents expire", None, [], None, "", 30, "ttl", False),
    ("no row", None, [], None, "", 0, "unknown", False),
]


@pytest.mark.parametrize(
    ("name", "head", "records", "event", "own", "days", "want", "timed"),
    CASES,
    ids=[c[0] for c in CASES],
)
@pytest.mark.asyncio
async def test_each_rule_gives_its_cause(
    world: _World,
    name: str,
    head: HeadFacts | None,
    records: list[Removal],
    event: RemovalEvent | None,
    own: str,
    days: int,
    want: str,
    timed: bool,
) -> None:
    if event is not None:
        world.events[URI] = event
    world.retention_days = days
    cause, at = await world.cause(head, records, edge=_edge(own))
    assert cause == want
    assert (at == T0) is timed


def test_the_only_causes_no_rule_gives_are_the_two_only_a_listing_reads() -> None:
    """Fails when a cause is added to REMOVAL_CAUSES that no rule here gives and that is
    not named as left to the deleted list."""
    produced = {c[6] for c in CASES}
    assert set(REMOVAL_CAUSES) - produced == {"copy_expired", "excluded"}


@pytest.mark.asyncio
async def test_a_deferred_privacy_record_is_no_privacy_cause(world: _World) -> None:
    deferred = _record("privacy", "retention", "deferred")
    assert await world.cause(_head(), [deferred]) == ("deleted", None)
    older = _record("privacy", "rule", at=T0 - timedelta(days=1))
    assert await world.cause(_head(), [deferred, older]) == ("rule", T0 - timedelta(days=1))


@pytest.mark.asyncio
async def test_a_newer_restorable_record_does_not_hide_a_privacy_removal(world: _World) -> None:
    newer = _record("restorable", "store_retired", at=T0 + timedelta(hours=1))
    assert await world.cause(_head(), [newer, _record("privacy", "retention")]) == (
        "retention",
        T0,
    )


@pytest.mark.asyncio
async def test_a_record_of_an_earlier_document_at_the_address_does_not_count(
    world: _World,
) -> None:
    assert await world.cause(_head(DOC_B), [_record("privacy", "retention", doc_id=DOC_A)]) == (
        "deleted",
        None,
    )


@pytest.mark.asyncio
async def test_no_row_under_postgres_is_unknown_and_reads_no_retention(world: _World) -> None:
    world.postgres = True
    world.retention_days = 30
    assert await world.cause(None) == ("unknown", None)


@pytest.mark.asyncio
async def test_a_live_document_has_no_cause_and_reads_no_audit_row(world: _World) -> None:
    e = _edge()
    got = await decision_causes.causes(ORG, [e], {e.address: _head(deleted=False)}, {})
    assert got == {} and world.event_reads == []
