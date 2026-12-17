"""The state of a namespace's documents by address: what a reader that holds a stored
reference to a document compares it with. `head_states` answers shared documents alone,
`head_facts` every owner's, and `removal_events` how an address last left. No title and no
text is read."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any, NamedTuple

from server.core import ch_params
from server.core.datetimes import as_aware_utc
from server.knowledge.app import copy_freshness
from server.knowledge.domain.assigned_source import is_copy_address
from server.knowledge.domain.sources import json_object


class HeadState(NamedTuple):
    """A shared document's head: its row version, its stored `content_sha256` over the
    title and the text ('' on a row stored without one) and whether it is deleted."""

    version: int
    content_sha256: str
    deleted: bool


async def head_states(org: str, namespace: str, keys: Iterable[str]) -> dict[str, HeadState]:
    """The head of each shared document of the namespace among `keys`, a deleted head
    included and marked. A key with no row is absent, and so are a key whose head
    belongs to one user and a copy of an assigned source nobody verified within the
    bound: a caller cannot tell either from an address that holds nothing. Copy stamps
    that cannot be read raise `StampsUnread` when a key is a copy address: an unread
    stamp is no deleted document. The keys are read where their last write is, one
    statement for each list of keys a parameter carries, one after the other."""
    from server.core.ch import own_write_reads
    from server.knowledge.store import documents as documents_repo

    served = sorted(set(keys))
    if any(is_copy_address(key) for key in served):
        held = await copy_freshness.withheld(org, [namespace])
        if namespace in held.unread:
            raise copy_freshness.StampsUnread("the namespace's copy stamps were not read")
        served = [key for key in served if not held.hides(namespace, key)]
    states: dict[str, HeadState] = {}
    with own_write_reads():
        for part in ch_params.chunks(served):
            heads = await documents_repo.document_heads(org, namespace, part, deleted=True)
            states.update(
                (key, HeadState(head.version, head.content_sha256, head.deleted))
                for key, head in heads.items()
                if head.user_id == "-"
            )
    return states


class HeadFacts(NamedTuple):
    """A document's head, whoever owns it: its row version, whether it is deleted and
    when, its owner (`-` a shared document), its id, revision, metadata and tags."""

    version: int
    deleted: bool
    superseded_at: datetime | None
    user_id: str
    doc_id: str
    revision: int
    metadata: dict[str, Any]  # {} when unreadable
    tags: tuple[str, ...]


def _stamp(raw: Any) -> datetime | None:
    """A head's `superseded_at`: a datetime from ClickHouse, ISO text from a Postgres head."""
    if raw is None or isinstance(raw, datetime):
        return raw
    try:
        at = datetime.fromisoformat(str(raw))
    except ValueError:
        return None
    return at.replace(tzinfo=UTC) if at.tzinfo is None else at


def _facts(row: dict[str, Any]) -> HeadFacts:
    metadata = row.get("metadata")
    superseded_at = _stamp(row.get("superseded_at"))
    return HeadFacts(
        version=int(row["version"]),
        deleted=row.get("superseded_at") is not None,
        superseded_at=superseded_at,
        user_id=str(row.get("user_id") or "-"),
        doc_id=str(row.get("doc_id") or ""),
        revision=int(row.get("revision") or 0),
        metadata=metadata if isinstance(metadata, dict) else json_object(str(metadata or "")),
        tags=tuple(row.get("tags") or ()),
    )


async def head_facts(org: str, namespace: str, keys: Iterable[str]) -> dict[str, HeadFacts]:
    """Every head among `keys`, any owner, a deleted one marked; a key with no row is
    absent. Read where the last write is, one statement for each list of keys a parameter
    carries."""
    from server.core.ch import own_write_reads
    from server.knowledge.store import documents as documents_repo

    facts: dict[str, HeadFacts] = {}
    with own_write_reads():
        for part in ch_params.chunks(sorted(set(keys))):
            rows = await documents_repo.head_facts(org, namespace, part)
            facts.update((uri, _facts(row)) for uri, row in rows.items())
    return facts


class RemovalEvent(NamedTuple):
    """How an address last left its namespace, by its audit row: a `knowledge.delete`,
    `knowledge.bulk_delete` or `knowledge.move`, who wrote it and when (UTC), and for a move
    the namespace it went to ('' for a delete)."""

    event_type: str
    actor: str
    ts: datetime
    moved_to: str = ""


async def removal_events(
    org: str, namespace: str, deleted_at: Mapping[str, datetime]
) -> dict[str, RemovalEvent]:
    """The newest delete, bulk delete or move of each address that counts for its
    tombstone at `deleted_at[address]` (`deletions.removal_events`): the source
    namespace's rows, and each move's own row, written where the documents went, that
    names this namespace as where they came from. An address with none is absent."""
    from server.knowledge.store import deletions

    rows = await deletions.removal_events(org, namespace, deleted_at)
    return {
        str(r["source_uri"]): RemovalEvent(
            str(r["event_type"]), str(r["actor"]), as_aware_utc(r["ts"]), str(r["moved_to"])
        )
        for r in rows
    }
