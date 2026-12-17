"""memory.cross_promote and memory.copy_to: a memory copied into another
namespace as a fresh row that names its source, stored with its search document. `copy_one`
is the write of a copy rule's run: one source memory proposed as the destination's copy of
it, which the embedding worker embeds."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import datetime
from typing import TYPE_CHECKING, Any

from server.core import pg, pg_lease
from server.core.datetimes import naive_utc_now
from server.core.vectors import codes_state
from server.embedding import get_embedder
from server.embedding.documents import document_vectors
from server.identity.app.policy_gate import gate_row
from server.identity.app.request_scope import request_scope
from server.memory.api.models_lifecycle import (
    MemoryCopyToInput,
    MemoryCopyToOutput,
    MemoryCrossPromoteInput,
    MemoryCrossPromoteOutput,
)
from server.memory.app import after_write
from server.memory.app.provenance import acting_actor
from server.memory.domain import lock, trust
from server.memory.domain.copy_outcome import Outcome, destination_outcome, source_exclusion
from server.memory.domain.delete_marks import copied_trace, copy_rule_of
from server.memory.domain.embed_text import embedding_texts
from server.memory.domain.grounding import CITED
from server.memory.domain.memory_types import is_embedded
from server.memory.store.lifecycle import hear_new_rows
from server.memory.store.rows import next_version, search_document_row, version_over

if TYPE_CHECKING:
    from server.identity.domain.read_scope import ReadFilters
    from server.memory.store import MemoryRow

# What a copy into another namespace resets: the row is a new memory there,
# so its lifecycle, usage, lock and expiry start over, and it holds no capture
# origin (no capture token for that namespace wrote it); everything else —
# facets, validity anchors, sensitivity, grounding (a `cited` source's excepted, see
# `copied_memory_row`), attestation (bound to the content, which is the same) — is
# carried from the source.
_COPY_RESETS: dict[str, Any] = {
    "user_id": "-",
    "session_id": "-",
    "run_id": "-",
    "tombstoned_at": None,
    "expires_at": None,
    "pinned": 0,
    "status": "active",
    "conflict_with": [],
    "duplicate_of": "",
    "superseded_by": "",
    "rejection_reason": "",
    "invalid_at": None,
    "redacted_at": None,
    "redaction_reason": "",
    "recall_count": 0,
    "last_recalled_at": None,
    "evidence_count": 1,
    "reinforcement_count": 1,
    "lock_mode": "",
    "lock_reason": "",
    "lock_until": None,
    "locked_by": "",
    "locked_at": None,
    "on_expire": "",
    "expire_reason": "",
    "source_class": "imported",
    "capture_origin": "",
    "capture_sha256": "",
}


def copied_memory_row(
    src: MemoryRow,
    *,
    org: str,
    namespace: str,
    agent: str,
    memory_key: str,
    memory_id: str,
    version: int,
    value: str,
    from_memory_id: str | None,
    from_namespace: str,
    actor: str,
    now: datetime | None = None,
    proposed: bool = False,
    origin: str | None = None,
) -> dict[str, Any]:
    """The loom.memory row memory.copy_to / memory.cross_promote write: every persisted
    column through the builder, so a copy keeps the source's `sensitivity`, validity
    anchors, grounding and attestation; the references of a `cited` source are dropped
    with its grade, unless the source is namespace-wide and the copy stays in its
    namespace. `proposed` stores the copy as a proposal, which is served only once a
    review accepts it. `origin` is stored as the copy's
    `source_trace`; without it the source's trace is carried, less a marker only the
    server writes (`copied_trace`)."""
    from server.memory.store import build_memory_version_row, uuid_or_none

    stamp = now or naive_utc_now()
    review: dict[str, Any] = {"status": "proposed", "requires_review": 1} if proposed else {}
    if getattr(src, "grounding", "") == CITED and not (
        namespace == src.namespace and (src.user_id, src.session_id) == ("-", "-")
    ):
        # A copy is read by every reader of its namespace. The references name documents
        # of the source's namespace, and those of a user's or a session's row may name
        # another namespace's or one user's: only a copy of a namespace-wide row inside
        # its namespace keeps them and the grade.
        review.update(grounding="", evidence="")
    trace = copied_trace(getattr(src, "source_trace", "")) if origin is None else origin
    return build_memory_version_row(
        src,
        org=org,
        namespace=namespace,
        agent=agent,
        memory_key=memory_key,
        memory_id=memory_id,
        version=version,
        value=value,
        source_trace=trace,
        actor=actor,
        created_at=stamp,
        updated_at=stamp,
        last_reinforced_at=stamp,
        cross_promoted_from_memory_id=uuid_or_none(from_memory_id),
        cross_promoted_from_namespace=from_namespace,
        **{**_COPY_RESETS, **review},
    )


async def _search_document(row: dict[str, Any], value: Any) -> dict[str, Any] | None:
    """The search document of the copy `row`, whose value is `value`, embedded now from the
    texts memory.set embeds (`embedding_texts`) under this deployment's embedder; None for
    a copy no search leg serves, a 'high' one or a type with no vector (`is_embedded`). A
    failed embedding raises, before anything is written."""
    if not is_embedded(row["memory_type"], str(row.get("sensitivity") or "")):
        return None
    embedder = get_embedder()
    # Before the version row lands beside an embedding the coded table refuses.
    await codes_state.refuse_width("memory_embeddings", embedder.dim)
    excerpt, embed_text, key_text = embedding_texts(
        row["memory_type"], value, row["value"], row["memory_key"]
    )
    vectors = await document_vectors(embedder, [embed_text, key_text] if key_text else [embed_text])
    return search_document_row(
        row,
        embedding_model=embedder.model_name,
        embedding=vectors[0],
        key_embedding=vectors[1] if key_text else [0.0] * embedder.dim,
        key_text=key_text,
        excerpt=excerpt,
    )


async def _write_copy(row: dict[str, Any], value: Any, *, ch: Any) -> bool:
    """Store a copy a person asked for with its search document (`_search_document`), so a
    search finds it as soon as the call answers, as one memory.set wrote; a copy that has
    none is stored alone. Whether it reached ClickHouse: False while its publication is
    pending under the Postgres authority, which the caller answers after its audit."""
    import server.memory.store as memory_repo

    document = await _search_document(row, value)
    if document is None:
        await memory_repo.insert_memory_versions([row], ch=ch)
        return True
    published = await memory_repo.insert_documented_versions([row], [document], ch=ch)
    # Its version was drawn before the embedding call: a slow one indexes its own BM25
    # stats, as memory.set's does (under Postgres the lane that sends it does).
    if not pg.enabled():
        after_write.index_late_rows([document], ch=ch)
    return published


async def copy_one(
    read: MemoryRow,
    *,
    namespace: str,
    origin: str,
    selects: Callable[[MemoryRow], bool],
    scope: ReadFilters,
    actor: str,
    audit_actor: str,
    trigger: str,
    now: datetime,
    ch: Any,
) -> Outcome:
    """Propose `read`, a source memory an evaluation judged new, as `namespace`'s copy of
    it under the trace `origin`: `applied` with the copy's id, or the outcome that wrote
    nothing.

    The run's caller names who it runs for and reads no request state here: the source
    is read in `scope`, the proposal is stored under `actor`, the rule's owner, and the
    audit row is written under `audit_actor`, the subject that asked for the run, with
    `trigger`, what started it.

    The source is read again in that scope: one that is gone, holds another
    text, is excluded or that `selects` no longer selects is `refused: changed`. The
    head at the copy's identity is read with sequential consistency and judged again
    (`destination_outcome`), and the insert holds the key to that head, so two runs at
    once write one copy. The destination's blacklist, a lock on a row the copy would
    replace and the fences of the insert funnel refuse by raising."""
    import server.memory.store as memory_repo
    from server.memory.app.blacklist_guard import enforce_on_insert
    from server.memory.app.embed_queue import queue_written
    from server.observability import audit

    at = memory_repo.Identity(
        org=read.org,
        namespace=read.namespace,
        agent=read.agent,
        user_id=read.user_id,
        session_id=read.session_id,
    )
    src = await memory_repo.get_by_key(at, read.memory_key, fresh=True, scope=scope)
    if (
        src is None
        or (src.memory_id, src.content_sha256) != (read.memory_id, read.content_sha256)
        or source_exclusion(src, now=now) is not None
        or not selects(src)
    ):
        return Outcome("refused", "changed", "")
    key = (src.org, namespace, "-", "-", "-", src.memory_key)
    heads = await memory_repo.memory_rows_by_identity_keys(
        [key], ch=ch, sequential=True, include_tombstoned=True
    )
    head = heads.get(key)
    outcome = destination_outcome(src, [head.model_dump()] if head is not None else [])
    if outcome.status != "would_apply":
        return outcome
    value = json.dumps(src.value)
    await enforce_on_insert(org=src.org, namespace=namespace, value=value)
    # A live head the copy replaces is this source's undecided or rejected copy: the
    # new row keeps its id, as a write to a held key does. The copy resets the lock
    # columns, so it never lands over a locked row.
    replaced = head if head is not None and head.tombstoned_at is None else None
    lock.assert_unlocked(replaced, "value", op="memory.copy_rule.run")
    memory_id = str(replaced.memory_id) if replaced is not None else str(uuid.uuid4())
    row = copied_memory_row(
        src,
        org=src.org,
        namespace=namespace,
        agent="-",
        memory_key=src.memory_key,
        memory_id=memory_id,
        version=version_over(head) if head is not None else next_version(),
        value=value,
        from_memory_id=src.memory_id,
        from_namespace=src.namespace,
        actor=actor,
        now=now,
        proposed=True,
        origin=origin,
    )
    # `exact`: the key is held to the head read, under the fences every memory insert
    # takes (a deleted value's refusal, an unfinished erasure, the review fence).
    await memory_repo.insert_versions_over_heads([row], [head], ch=ch, exact=True)
    # The copy is stored without a vector: its stub queues it for the embedding worker.
    await queue_written([row], ch=ch)
    await audit.emit(
        event_type="memory.copy_to",
        org=src.org,
        namespace=namespace,
        actor=audit_actor,
        subject={
            "from_namespace": src.namespace,
            "from_memory_key": src.memory_key,
            "to_namespace": namespace,
            "to_memory_id": memory_id,
            "memory_key": src.memory_key,
            "memory_type": src.memory_type,
            "rationale": "",
            "proposed": True,
            "copy_rule": copy_rule_of(origin),
            "trigger": trigger,
            "executed_as": origin,
            "authorized_by": trust.subject_of(actor),
        },
        request_id=memory_id,
    )
    return Outcome("applied", "", memory_id)


async def handle_memory_cross_promote(
    input: MemoryCrossPromoteInput,
) -> MemoryCrossPromoteOutput:
    """Copy a source memory into the target namespace with cross_promoted_from_*
    lineage set. Requires admin on both source and target, and enforces the
    target's blacklist. The copy is stored with its search document, embedded in the
    call under this deployment's embedder (`_write_copy`).
    """
    import uuid as _uuid

    import server.memory.store as memory_repo
    from server.auth.authz import Role as _Role
    from server.auth.authz import row_in_scope, scope_refusal
    from server.core.ch import get_client as _get_client
    from server.core.errors import NotFoundError
    from server.memory.app.blacklist_guard import enforce_on_insert

    ch = _get_client()
    caller = _resolve_subject_local()

    # ADMIN on both ends, by the canonical check: a scoped token's ns_roles
    # entry is its ceiling there, whatever its flat roles say.
    for ns in (input.from_namespace, input.to_namespace):
        if not await row_in_scope(
            input.from_org, ns, _Role.ADMIN, files_row=ns == input.to_namespace
        ):
            raise await scope_refusal(
                f"{caller!r} is not an admin of {input.from_org}/{ns}; cannot cross-promote",
                _Role.ADMIN,
                input.from_org,
                ns,
            )
    await gate_row("memory.cross_promote")

    # In from_namespace, the one the ADMIN check above covered: a row of the id in any
    # other namespace reads as not found, so the answer doesn't confirm it exists.
    src = await memory_repo.get_by_id(
        input.from_memory_id,
        org=input.from_org,
        namespace=input.from_namespace,
        fresh=True,
        scope=request_scope(),
    )
    if src is None:
        raise NotFoundError(
            f"source memory {input.from_memory_id!r} not found in "
            f"{input.from_org}/{input.from_namespace}"
        )

    import json as _json

    target_key = input.target_key or src.memory_key
    target_memory_id = str(_uuid.uuid4())
    version = next_version()
    serialized_value = _json.dumps(src.value)

    await enforce_on_insert(
        org=input.from_org,
        namespace=input.to_namespace,
        value=serialized_value,
    )

    # A full version row through the builder: the copy keeps the source's facets and
    # attestation and resets its lifecycle.
    row = copied_memory_row(
        src,
        org=input.from_org,
        namespace=input.to_namespace,
        agent=input.target_agent,
        memory_key=target_key,
        memory_id=target_memory_id,
        version=version,
        value=serialized_value,
        from_memory_id=input.from_memory_id,
        from_namespace=input.from_namespace,
        actor=acting_actor(),
    )
    published = await _write_copy(row, src.value, ch=ch)
    # A copied hypothesis holds status tags set against the source namespace's evidence.
    await hear_new_rows([row])

    from server.observability import audit as _audit

    await _audit.emit(
        event_type="memory.cross_promote",
        org=input.from_org,
        namespace=input.to_namespace,
        actor=caller,
        subject={
            "from_namespace": input.from_namespace,
            "from_memory_id": input.from_memory_id,
            "to_namespace": input.to_namespace,
            "to_memory_id": target_memory_id,
            "memory_key": target_key,
            "memory_type": src.memory_type,
            "rationale": _audit.digest(input.rationale) if input.rationale else "",
        },
        request_id=target_memory_id,
    )
    if not published:
        raise pg_lease.PublicationPending()

    return MemoryCrossPromoteOutput(
        promoted=True,
        target_memory_id=target_memory_id,
        target_namespace=input.to_namespace,
        target_key=target_key,
        cross_promoted_from_memory_id=input.from_memory_id,
    )


async def handle_memory_copy_to(
    input: MemoryCopyToInput,
) -> MemoryCopyToOutput:
    """Self-service copy of a memory into another namespace.

    Unlike memory.cross_promote (operator-only: ADMIN on BOTH ends, addressed by
    UUID), this lets any user copy a memory they can READ into any namespace they
    can WRITE — no ADMIN required — and is addressed by (namespace, memory_key)
    the way the UI holds memories. Non-destructive: the source row stays; the
    target row records cross_promoted_from_* lineage and is stored with its search
    document, embedded in the call under this deployment's embedder (`_write_copy`).
    """
    import json as _json
    import uuid as _uuid

    import server.memory.store as memory_repo
    from server.auth.authz import Role as _Role
    from server.auth.authz import row_in_scope, scope_refusal
    from server.core.ch import get_client as _get_client
    from server.core.errors import NotFoundError
    from server.memory.app.blacklist_guard import enforce_on_insert
    from server.observability import audit as _audit

    ch = _get_client()
    caller = _resolve_subject_local()

    # READ on the source, WRITE on the target (the guard that keeps a user
    # from injecting into a namespace they can't write), by the canonical
    # check: a scoped token's ns_roles entry is its ceiling there.
    if not await row_in_scope(input.from_org, input.from_namespace, _Role.VIEWER):
        raise await scope_refusal(
            f"{caller!r} cannot read {input.from_org}/{input.from_namespace}; cannot copy from it",
            _Role.VIEWER,
            input.from_org,
            input.from_namespace,
        )
    if not await row_in_scope(input.from_org, input.to_namespace, _Role.WRITER, files_row=True):
        raise await scope_refusal(
            f"{caller!r} is not a writer of "
            f"{input.from_org}/{input.to_namespace}; cannot copy into it",
            _Role.WRITER,
            input.from_org,
            input.to_namespace,
        )
    await gate_row("memory.copy_to")

    identity = memory_repo.Identity(
        org=input.from_org,
        namespace=input.from_namespace,
        agent=input.from_agent,
        user_id=input.from_user_id,
        session_id=input.from_session_id,
    )
    src = await memory_repo.get_by_key(
        identity, input.memory_key, fresh=True, scope=request_scope()
    )
    if src is None:
        raise NotFoundError(
            f"source memory {input.memory_key!r} not found in "
            f"{input.from_org}/{input.from_namespace}"
        )

    target_key = input.target_key or src.memory_key
    target_memory_id = str(_uuid.uuid4())
    version = next_version()
    serialized_value = _json.dumps(src.value)

    await enforce_on_insert(
        org=input.from_org,
        namespace=input.to_namespace,
        value=serialized_value,
    )

    # A full version row through the builder.
    row = copied_memory_row(
        src,
        org=input.from_org,
        namespace=input.to_namespace,
        agent=input.target_agent,
        memory_key=target_key,
        memory_id=target_memory_id,
        version=version,
        value=serialized_value,
        from_memory_id=getattr(src, "memory_id", None),
        from_namespace=input.from_namespace,
        actor=acting_actor(),
    )
    published = await _write_copy(row, src.value, ch=ch)
    # A copied hypothesis holds status tags set against the source namespace's evidence.
    await hear_new_rows([row])

    await _audit.emit(
        event_type="memory.copy_to",
        org=input.from_org,
        namespace=input.to_namespace,
        actor=caller,
        subject={
            "from_namespace": input.from_namespace,
            "from_memory_key": input.memory_key,
            "to_namespace": input.to_namespace,
            "to_memory_id": target_memory_id,
            "memory_key": target_key,
            "memory_type": src.memory_type,
            "rationale": _audit.digest(input.rationale) if input.rationale else "",
        },
        request_id=target_memory_id,
    )
    if not published:
        raise pg_lease.PublicationPending()

    return MemoryCopyToOutput(
        copied=True,
        target_memory_id=target_memory_id,
        target_namespace=input.to_namespace,
        target_key=target_key,
    )


def _resolve_subject_local() -> str:
    """The caller's subject (`acting_subject`: the token's, or the single user of a
    single-user server only this machine reaches); refuses a caller with none."""
    from server.auth.single_user import acting_subject
    from server.core.errors import ValidationError

    subject = acting_subject()
    if subject:
        return subject
    raise ValidationError(
        "copying between namespaces needs an authenticated caller; enable LOOM_AUTH_REQUIRED=true"
    )
