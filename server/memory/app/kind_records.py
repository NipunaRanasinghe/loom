"""The record ops of the kinds of development knowledge, and the writes they share with
`decision.record`: the fleet gate on reserved tags, each kind's built-in record schema, the
live rows of a key's record writers and the checks a record's text passes before it is
written.

`requirement.record`, `hypothesis.record` and `experiment.record` write, in order, the
writer's row (its value is `record_kinds.row_text` of the record's fields), the writer's
own record at the key (restated whole, superseding only that writer's active record), and
the watched edges to the keys it rests on. A hypothesis's status is then written through
`kind_status.recompute` when its writer stated one, or when its row was not live and
assessed before: a first record, or one over a deleted or retired row, reads the evidence
already at its key.

An experiment's row holds its status (`kind-status:planned` or `done`). It then writes, in
one insert, an evidence edge to each hypothesis it tests that the caller can read
(`supports`, `refutes`, or `tests` for an inconclusive outcome), removing any other
evidence edge it held to that hypothesis, and recomputes the status of each hypothesis
whose edge it wrote, or whose rows do not read an edge it restates, as after a recompute
that failed. Each edge names the record's assessment id (`record_kinds.ASSESSMENT`),
which the record keeps while its result and evidence do, so a done experiment writes a
live edge again, as a new assessment, only when either changed. A planned experiment
supports or refutes nothing.

`memory.set_aside` writes the set-aside tags, or with `restore` removes them, on every live
row at a key that the caller may change (`may_write`): a team row or one of the caller's
own user. The row stays served with its status; only the set-aside family of its tags
changes.

An accepted kind suggestion retypes its row in one write for every row (`adopt_kinds`):
the kind, and an experiment's status tag. It writes no record and states no status, so a
hypothesis reads what its evidence decides.

A reserved tag (`record_kinds.RESERVED`) is written only once every live replica runs
`KINDS_MIGRATION`: an older build replaces a row's whole tag list on its next write, so it
would drop the kind status and set-aside tags it does not know.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, NamedTuple

from fastapi import HTTPException

from server.core.ch import get_client, own_write_reads, sequential_reads
from server.core.datetimes import utc_now
from server.core.errors import AuthInsufficientError, OverloadedError, ValidationError
from server.core.naming import SENTINEL, named
from server.core.ttl_cache import TtlCache
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters, row_in_read_scope
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_kinds import (
    ExperimentRecordInput,
    ExperimentRecordOutput,
    HypothesisRecordInput,
    HypothesisRecordOutput,
    KindRecordInput,
    KindState,
    MemorySetAsideInput,
    MemorySetAsideOutput,
    RequirementRecordInput,
    RequirementRecordOutput,
    SetAsideRow,
    StatusSet,
)
from server.memory.api.models_records import (
    MemoryRecordWriteInput,
    MemorySchemaRegisterInput,
    RecordFieldInput,
    SchemaFieldInput,
)
from server.memory.app import kind_status, upstream_settle
from server.memory.app.kind_edges import edge_input, edge_keys, link_structural, not_linked
from server.memory.app.provenance import writer_actor
from server.memory.app.sensitivity_level import decoded_text, detect_level, resolve_level
from server.memory.app.set_commit import count_attribute_tags, count_write
from server.memory.app.upstream import RowRef
from server.memory.domain.delete_marks import carried_trace, set_aside_trace
from server.memory.domain.memory_types import KIND_TYPES
from server.memory.domain.record_kinds import (
    ASSESSED_FIELDS,
    ASSESSMENT,
    EVIDENCE,
    EVIDENCE_RELATIONS,
    KINDS,
    KINDS_MIGRATION,
    OUTCOME_RELATION,
    OUTCOME_RELATIONS,
    PLANNED_HAS_OUTCOME,
    SCHEMA_FIELDS,
    STATED_FIELDS,
    STATUS,
    STATUS_BY,
    STATUS_FAMILY,
    KindHead,
    KindSpec,
    clean_note,
    is_reserved,
    record_key,
    row_text,
    state_of,
    state_writer,
    tag_value,
    with_set_aside,
    without_set_aside,
)
from server.memory.domain.sensitivity import HIGH, Sensitivity, attribute_tags
from server.memory.domain.upstream import watches_upstream
from server.memory.store import (
    MemoryRow,
    assessed_fields,
    memory_rows_by_identity_keys,
    next_version,
    operator_edges,
    tombstone_kind_records,
    write_versions_by_ids,
)
from server.memory.store.lifecycle import CONTENDED_TRIES, is_live
from server.memory.store.pg_memory import AdmissionContendedError
from server.memory.store.reads import heads_by_ids, kind_heads

log = logging.getLogger(__name__)


async def kinds_open() -> bool:
    """Every live replica runs KINDS_MIGRATION: no build that drops reserved tags serves.
    An unread fleet reads closed."""
    from server.auth.machines import fleet_at

    return await fleet_at(get_client(), KINDS_MIGRATION)


async def require_kinds_open() -> None:
    """Refuse a write of reserved tags while the fleet is not open. Every caller checks
    before it writes anything, so the refusal is resendable on an op that is not
    idempotent too (`retryable`)."""
    if not await kinds_open():
        raise OverloadedError(
            "not every replica keeps the state of requirements, hypotheses, experiments and "
            "decisions yet; retry after the rollout",
            retry_after_s=30,
            retryable=True,
        )


# The active built-in kind schemas that hold every optional field of their kind, after any
# missing ones were added, by (org, namespace, schema_id): their fields are not read again
# for ten minutes. An operator's `process_cache_entries` caps it by this name.
_COMPLETE: TtlCache[tuple[str, str, str], bool] = TtlCache(
    600.0, name="memory.decision_schema_fields", maxsize=10_000
)


async def ensure_kind_schema(org: str, namespace: str, spec: KindSpec) -> None:
    """Register the built-in schema of `spec`'s kind the first time a namespace records
    one, or add to its active schema the optional fields it lacks (a build that predates
    them registered it). Never by registering the schema again: a re-registration mints a
    new schema_id that replaces the old one, and until its field rows land a record write
    reads a schema with no fields. A caller that writes a record next reads under
    `own_write_reads()`, so the record write's schema read sees the rows this call
    inserted."""
    from server.memory.app.records import (
        _schema_by_name,
        _schema_fields,
        add_schema_fields,
        handle_memory_schema_register,
    )

    fields = SCHEMA_FIELDS[spec.kind]
    existing = await _schema_by_name(org, namespace, spec.schema)
    if existing and str(existing.get("status")) == "active":
        sid = str(existing["schema_id"])
        if _COMPLETE.get((org, namespace, sid)):
            return
        stored = {str(f["field_name"]) for f in await _schema_fields(org, namespace, sid)}
        # Optional fields only: a schema that lacks a required one was registered by hand
        # under the name, and the record write refuses its records as it always has.
        missing = [
            SchemaFieldInput(**f)
            for f in fields
            if f["name"] not in stored and not (f.get("required") or f.get("identity"))
        ]
        if missing:
            await add_schema_fields(org, namespace, sid, missing)
        _COMPLETE.put((org, namespace, sid), True)
        return
    registered = await handle_memory_schema_register(
        MemorySchemaRegisterInput(
            org=org,
            namespace=namespace,
            name=spec.schema,
            description=f"Built-in: a {spec.kind} as a first-class record.",
            fields=[SchemaFieldInput(**f) for f in fields],
            created_by=f"loom:{spec.kind}",
            status="active",
        )
    )
    _COMPLETE.put((org, namespace, registered.schema_id), True)


async def writer_heads(
    org: str, namespace: str, recs: Mapping[str, Mapping[str, Any]]
) -> dict[str, MemoryRow]:
    """The live row of each record's writer (`rec["_identity"]`), by memory key, in one
    read. A record whose writer's row is gone, or lies outside the read scope, is absent:
    that row is never read, since its id would tell of it."""
    idents = {key: (org, namespace, *rec["_identity"], key) for key, rec in recs.items()}
    scope = request_scope()
    found = await memory_rows_by_identity_keys(
        [i for i in idents.values() if row_in_read_scope(scope, i[3], i[4])]
    )
    return {key: found[i] for key, i in idents.items() if i in found}


async def checked_text(
    org: str,
    namespace: str,
    statement: str,
    *,
    blacklist_text: str,
    labels: Sequence[str],
    tags: Sequence[str],
    declared: Sensitivity | None = None,
) -> tuple[Sensitivity, list[str]]:
    """Run memory.set's blacklist, sensitivity and attribute checks on a whole record
    before it is written, since the row's `statement` leaves some of its fields out: the
    blacklist over `blacklist_text`, the level of `labels` and the statement unless
    `declared` names one, and the attribute labels of each of `labels` beside `tags`.
    Returns (sensitivity, attribute labels to add). A blacklisted record raises."""
    from server.memory.app.blacklist_guard import enforce_on_insert

    try:
        await enforce_on_insert(org=org, namespace=namespace, value=blacklist_text)
    except HTTPException:
        count_write("blacklisted")
        raise
    except Exception:
        # An accounting hook, as in memory.set: an outage counts as `error`, re-raised.
        count_write("error")
        raise
    sensitivity = await resolve_level(declared or "", await decoded_text([*labels, statement]))
    added: list[str] = []
    for label in labels:
        added += attribute_tags(label, [*tags, *added])
    return sensitivity, added


class RecordedKind(NamedTuple):
    """What `record_kind` wrote, as a record op answers it."""

    memory_key: str
    memory_id: str
    record_id: str
    superseded_prior: bool
    linked: list[str]
    check: upstream_settle.DependsOnCheck
    watches_upstream: bool
    kind_state: KindState
    status_set: list[StatusSet]
    # The fields of the record written, and of the writer's own record this call
    # superseded (None for none).
    record_fields: dict[str, Any]
    prior_fields: dict[str, Any] | None


def kind_key(spec: KindSpec, input: KindRecordInput) -> str:
    """The key a record op writes: the caller's, else the kind's prefix and the name's
    words. A name with none and no key refuses the call."""
    key = record_key(spec, input.memory_key, input.name)
    if not key:
        raise HTTPException(
            status_code=400,
            detail={
                "code": "MISSING_IDENTITY_FIELD",
                "message": "name needs a letter or digit (a-z, 0-9) to key on; or send memory_key",
                "fields": ["name"],
            },
        )
    return key


async def record_kind(
    spec: KindSpec,
    input: KindRecordInput,
    fields: dict[str, str],
    *,
    op: str,
    edges: Mapping[str, Sequence[str]],
    status: str | None = None,
    status_tags: Sequence[str] = (),
) -> RecordedKind:
    """Write a requirement, hypothesis or experiment from `fields` (its record's, by
    schema field): the writer's row, then the writer's own record, then the watched edges
    `edges` names by relation, then for a hypothesis its status (`status` is the one its
    writer states; None keeps the stated one). `status_tags` are the row's own status tags
    (an experiment's), which replace the head's. Nothing is written for a key the writer
    holds a row of another type at. The caller has checked the kinds gate
    (`require_kinds_open`)."""
    from server.memory.app.records import write_record
    from server.memory.app.write import handle_memory_set

    key = kind_key(spec, input)
    by_relation = {rel: edge_keys(keys, key, field=rel) for rel, keys in edges.items()}
    wanted = [(k, rel) for rel, keys in by_relation.items() for k in keys]
    org, namespace = input.org, input.namespace
    identity = (input.agent, input.user_id or SENTINEL, input.session_id or SENTINEL)
    # Read sequentially, as memory.set reads its head: a lagging replica could show a
    # deleted or retired row as live and assessed, which would skip the recompute below.
    with own_write_reads():
        head = (await writer_heads(org, namespace, {key: {"_identity": identity}})).get(key)
    if head is not None and head.memory_type != spec.kind:
        # A silent retype would turn a fact into a kind.
        raise ValidationError(
            f"{key} is a {head.memory_type} row; record the {spec.kind} under another key",
            reason="field_invalid",
            field="memory_key",
        )
    live = head is not None and is_live(head.status, head.tombstoned_at)
    assessed = head is not None and live and bool(tag_value(head.tags, STATUS_BY))
    # The caller's text, checked below; the stated status the server stamps is not.
    texts = [v for v in fields.values() if v]
    record_fields = fields if status is None else {**fields, **_stated_now(status)}
    text = row_text(spec.kind, record_fields)
    writer = RowRef(namespace, *identity, key)
    check = await upstream_settle.check_edges(org, writer, wanted, text, op=op)
    with own_write_reads():
        await ensure_kind_schema(org, namespace, spec)
    tags = [t for t in input.tags if t and not is_reserved(t)]
    sensitivity, added = await checked_text(
        org,
        namespace,
        text,
        blacklist_text="\n".join(texts),
        labels=texts,
        tags=tags,
        declared=input.sensitivity,
    )
    run_id = named(input.run_id)
    # A hypothesis over no live row drops that row's status tags, set against older
    # evidence: the row holds none until the recompute below writes them.
    if spec.kind == "hypothesis" and not live:
        owned: tuple[str, ...] = STATUS_FAMILY
    else:
        owned = (STATUS,) if status_tags else ()
    # This call sets its hypothesis's status below, after its record and edges; what the
    # liveness hook sets meanwhile (an experiment that starts counting) is `heard`.
    with state_writer(owned), kind_status.caller_sets_status() as heard:
        written = await handle_memory_set(
            MemorySetInput(
                org=org,
                namespace=namespace,
                agent=identity[0],
                user_id=identity[1],
                session_id=identity[2],
                run_id=run_id or SENTINEL,
                memory_key=key,
                memory_type=spec.kind,
                value=text,
                tags=[*tags, *added, *status_tags],
                source_trace=f"run:{run_id}" if run_id else spec.kind,
                sensitivity=sensitivity,
            )
        )
    count_attribute_tags(added)
    with own_write_reads():
        record = await write_record(
            MemoryRecordWriteInput(
                org=org,
                namespace=namespace,
                schema_name=spec.schema,
                memory_key=key,
                agent=identity[0],
                user_id=identity[1],
                session_id=identity[2],
                fields={
                    name: (
                        RecordFieldInput(value=v)
                        if (v := record_fields.get(name))
                        else RecordFieldInput(state="absent")
                    )
                    for name in (f["name"] for f in SCHEMA_FIELDS[spec.kind])
                    # An unstated status names no stated field, which keeps the writer's.
                    if name in record_fields or name not in STATED_FIELDS
                },
            )
        )
    # Retire the record if the writer's row was deleted before the record landed.
    try:
        await tombstone_kind_records(
            org, namespace, [key], schema=spec.schema, version=next_version()
        )
    except Exception as e:  # noqa: BLE001 — the row and record are written
        log.warning("%s: closing record check failed for %s: %s", op, key, e)
    failed: dict[str, dict[str, BaseException]] = {}
    for rel, keys in by_relation.items():
        if missed := await link_structural(
            org,
            namespace,
            key,
            keys,
            rel,
            op=op,
            # No text of the call on the edge: an edge's text has no user to erase it by.
            explanation=lambda _: "",
            evidence=[op],
            confidence=1.0,
            run_id=run_id or SENTINEL,
            live=check.live,
        ):
            failed[rel] = missed
    # A stated status; a row with no live, served row of its writer before (a first
    # record, or one over a deleted or retired row), whose key may already hold evidence;
    # or a live row never assessed, as a failed recompute leaves it. A re-record of a live,
    # assessed row keeps its tags.
    status_set = (
        await kind_status.recompute(org, namespace, [key], actor=writer_actor(), writer=identity)
        if spec.kind == "hypothesis" and (status is not None or not assessed)
        else []
    )
    if failed:
        raise not_linked(
            {k: e for missed in failed.values() for k, e in missed.items()},
            key,
            record.record_id,
            kind=spec.kind,
            op=op,
            fields=" and ".join(failed),
        )
    return RecordedKind(
        memory_key=key,
        memory_id=written.memory_id,
        record_id=record.record_id,
        superseded_prior=bool(record.superseded_record_id),
        linked=list(dict.fromkeys(k for k, _ in wanted)),
        check=check,
        watches_upstream=any(
            watches_upstream(rel, key, run_id or SENTINEL)
            for rel, keys in by_relation.items()
            if keys
        ),
        kind_state=await _written_state(org, namespace, key, identity, spec.kind),
        status_set=kind_status.merged(heard, status_set),
        record_fields=record._fields,
        prior_fields=record._prior_fields,
    )


def _stated_now(status: str) -> dict[str, str]:
    """A hypothesis's stated `status`, at the server's time and as the caller's actor from
    its token (`writer_actor`)."""
    return {
        "stated_status": status,
        "stated_at": datetime.now(UTC).isoformat(),
        "stated_by": writer_actor(),
    }


async def _written_state(
    org: str, namespace: str, key: str, identity: tuple[str, str, str], kind: str
) -> KindState:
    """The kind state of the writer's row at `key`, read back by its identity as the
    caller may read it, however many other rows the key holds."""
    with own_write_reads():
        head = (await writer_heads(org, namespace, {key: {"_identity": identity}})).get(key)
    state = state_of(kind, head.tags if head else ())
    assert state is not None  # a kind's row reads a state
    return KindState.of(state)


def _answer(done: RecordedKind) -> dict[str, Any]:
    """The answer fields every record op shares."""
    return {
        "memory_key": done.memory_key,
        "memory_id": done.memory_id,
        "record_id": done.record_id,
        "superseded_prior": done.superseded_prior,
        "depends_on_linked": done.linked,
        "depends_on_unknown": list(done.check.unknown),
        "upstream_not_live": list(done.check.not_live),
        "watches_upstream": done.watches_upstream,
        "notes_settled": done.check.settled(),
        "kind_state": done.kind_state,
        "status_set": done.status_set,
    }


async def handle_hypothesis_record(input: HypothesisRecordInput) -> HypothesisRecordOutput:
    """Record a hypothesis: its row, its writer's record and its depends_on edges, and the
    status its writer states or its evidence gives."""
    await require_kinds_open()
    done = await record_kind(
        KINDS["hypothesis"],
        input,
        {
            "name": input.name,
            "claim": input.claim,
            "refutation_criterion": input.refutation_criterion,
            "rationale": input.rationale,
        },
        op="hypothesis.record",
        edges={"depends_on": input.depends_on},
        status=input.status,
    )
    return HypothesisRecordOutput(
        **_answer(done),
        next=(
            f"hypothesis {done.memory_key} recorded. Record an experiment that tests it with "
            "experiment.record(tests=[{key, outcome}]); its status follows the latest "
            "assessment."
        ),
    )


async def handle_requirement_record(input: RequirementRecordInput) -> RequirementRecordOutput:
    """Record a standing requirement: its row, its writer's record and its depends_on and
    derived_from edges."""
    await require_kinds_open()
    done = await record_kind(
        KINDS["requirement"],
        input,
        {
            "name": input.name,
            "statement": input.statement,
            "rationale": input.rationale,
            "source": input.source,
            "exception": input.exception,
        },
        op="requirement.record",
        edges={"depends_on": input.depends_on, "derived_from": input.derived_from},
    )
    return RequirementRecordOutput(
        **_answer(done),
        next=(
            f"requirement {done.memory_key} recorded. Rows that rest on it are told when it "
            "changes."
        ),
    )


async def handle_memory_set_aside(input: MemorySetAsideInput) -> MemorySetAsideOutput:
    """Set aside every live requirement, hypothesis, experiment or decision row at the key
    that the caller may change (a team row, or one of the caller's own user) for a reason
    and a note, or with `restore` take each back; its status stays. A row already as asked
    is left as it is. Every version written carries `SET_ASIDE_TRACE`, and the head's
    `source_class`: the claim is unchanged. Refused before any read when the note is
    blacklisted or reads as high sensitivity; a key with no row the caller can read
    answers as missing, one with no kind row `not_a_kind`, and one whose kind rows are all
    another person's `not_permitted`."""
    await require_kinds_open()
    org, namespace, key = input.org, input.namespace, input.memory_key
    reason, note = "", ""
    if not input.restore:
        if input.reason is None:
            raise ValidationError(
                "reason is required unless restore is true", reason="field_missing", field="reason"
            )
        reason, note = input.reason, clean_note(input.note)
        if reason == "other" and not note:
            # Its label words are the note's first words.
            raise ValidationError(
                "note is required when reason is other", reason="field_missing", field="note"
            )
        if note:
            await _check_note(org, namespace, note)
    scope = request_scope()
    own_user = _acting_user(scope, input.user_id)
    caller = (input.agent, own_user, input.session_id)
    with sequential_reads():
        heads = await kind_heads(org, namespace, [key], scope=scope, first=caller)
    if not heads:
        raise _missing(key)
    kinds = [h for h in heads if h.memory_type in KIND_TYPES]
    if not kinds:
        raise ValidationError(
            f"{key} is a {heads[0].memory_type} row; only a requirement, hypothesis, "
            "experiment or decision can be set aside",
            reason="not_a_kind",
        )
    # On the row, not on the caller's role: an admin cannot set aside another person's row.
    permitted = [h for h in kinds if may_write(h.user_id, scope=scope, declared_user=input.user_id)]
    if not permitted:
        raise AuthInsufficientError(
            f"{key} belongs to another person; ask them to set it aside", reason="not_permitted"
        )
    actor, today = writer_actor(), utc_now().date()
    # Each row the write re-read, by memory id: its type and the tags asked of it.
    asked: dict[str, tuple[str, list[str]]] = {}
    written: set[str] = set()

    def skip(row: MemoryRow) -> bool:
        if row.memory_type not in KIND_TYPES:  # retyped since the read
            return True
        tags = (
            without_set_aside(row.tags)
            if input.restore
            else with_set_aside(row.tags, reason, note, today)
        )
        asked[str(row.memory_id)] = (row.memory_type, tags)
        return set(tags) == set(row.tags)

    def update(row: MemoryRow) -> dict[str, Any]:
        mid = str(row.memory_id)
        written.add(mid)
        return {
            "tags": asked[mid][1],
            "actor": actor,
            "source_trace": set_aside_trace(carried_trace(row.source_trace)),
        }

    for tried in range(1, CONTENDED_TRIES + 1):
        asked.clear()
        written.clear()
        try:
            await write_versions_by_ids(
                org,
                [h.memory_id for h in permitted],
                update,
                namespace=namespace,
                skip=skip,
                exact=True,
                strong=True,
                carry=("tags", "memory_type"),
            )
            break
        except AdmissionContendedError:
            # A head moved since the write re-read it; nothing was written.
            if tried == CONTENDED_TRIES:
                raise
    found = [h for h in permitted if h.memory_id in asked]
    if not found:  # every row was deleted or retyped since the read
        raise _missing(key)
    own = min(
        found,
        key=lambda h: (h.user_id != own_user, (h.agent, h.session_id) != (caller[0], caller[2])),
    )
    # The row's state whatever its kind: a restored decision still answers it.
    state = state_of(*asked[own.memory_id])
    assert state is not None  # a kind's row reads a state
    return MemorySetAsideOutput(
        memory_key=key,
        rows=[
            SetAsideRow(
                memory_id=h.memory_id,
                agent=h.agent,
                user_id=h.user_id,
                session_id=h.session_id,
                changed=h.memory_id in written,
            )
            for h in found
        ],
        kind_state=KindState.of(state),
    )


def _acting_user(scope: ReadFilters, declared_user: str) -> str:
    """The user a call acts as: the token's when it is narrowed to one, else the one the
    call declares."""
    return (scope.user_id or SENTINEL) if scope.narrowed else declared_user


def may_write(head_user_id: str, *, scope: ReadFilters, declared_user: str) -> bool:
    """Whether the caller may set the kind state of a row of `head_user_id`: a team row, or
    one of the user the call acts as (`_acting_user`). On the row, not on the caller's
    role: an admin cannot change another person's row."""
    return head_user_id in (SENTINEL, _acting_user(scope, declared_user))


@dataclass(frozen=True, slots=True)
class Adopted:
    """A kind an accept set on a row, or found there."""

    kind: str
    status: str
    # False when the row already held the kind: a retry, or another acceptor.
    changed: bool


def _adoptable(kind: str, status: str) -> bool:
    """Whether a row may take `kind` with `status`: an experiment's status is written as
    its tag, so it names one of the kind's; another kind's is written nowhere and may be
    empty."""
    spec = KINDS.get(kind)
    return spec is not None and (status in spec.statuses or (not status and kind != "experiment"))


def _adopted_tags(row: MemoryRow, kind: str, status: str) -> list[str]:
    """The row's tags once it takes `kind`: an experiment's status tag replaces its status
    family; every other tag is kept."""
    if kind != "experiment":
        return list(row.tags)
    kept = [t for t in row.tags if not t.startswith(STATUS_FAMILY)]
    return [*kept, f"{STATUS}{status}"]


async def adopt_kinds(
    org: str, namespace: str, items: Sequence[tuple[MemoryRow, str, str]], *, actor: str
) -> dict[str, Adopted | None]:
    """Set each `(row, kind, status)`'s kind on its row in one write, as `actor`: by memory
    id, what the row holds now, or None when it took another kind or other text since the
    caller read it. A row named twice takes its first kind. The write carries every other
    column and tag of the head, its `source_class` included: the claim is unchanged. It
    writes no record and states no status: a hypothesis reads what its evidence decides,
    and an experiment's retype is heard by the liveness hook, which sets the status of the
    hypotheses its edges reach. Refused while the kinds gate is closed (503)."""
    if bad := [(kind, status) for _, kind, status in items if not _adoptable(kind, status)]:
        raise ValidationError(f"no such kind and status: {bad}", reason="field_invalid")
    out: dict[str, Adopted | None] = {}
    want: dict[str, tuple[MemoryRow, str, str]] = {}
    for row, kind, status in items:
        mid = str(row.memory_id)
        if mid in out or mid in want:
            continue
        if row.memory_type == kind:
            out[mid] = Adopted(kind, status, changed=False)
        elif row.memory_type in KIND_TYPES:
            out[mid] = None
        else:
            want[mid] = (row, kind, status)
    if not want:
        return out
    await require_kinds_open()
    with own_write_reads():
        for kind in sorted({kind for _, kind, _ in want.values()}):
            await ensure_kind_schema(org, namespace, KINDS[kind])
    written: set[str] = set()

    def update(head: MemoryRow) -> dict[str, Any]:
        _, kind, status = want[str(head.memory_id)]
        return {"memory_type": kind, "tags": _adopted_tags(head, kind, status), "actor": actor}

    def skip(head: MemoryRow) -> bool:
        return (
            head.memory_type in KIND_TYPES
            or head.content_sha256 != want[str(head.memory_id)][0].content_sha256
        )

    for tried in range(1, CONTENDED_TRIES + 1):
        written.clear()
        try:
            await write_versions_by_ids(
                org,
                list(want),
                update,
                namespace=namespace,
                skip=skip,
                exact=True,
                strong=True,
                carry=("tags", "memory_type"),
                on_written=lambda rows: written.update(str(r["memory_id"]) for r in rows),
            )
            break
        except AdmissionContendedError:
            # A head moved since the write read it; nothing was written.
            if tried == CONTENDED_TRIES:
                raise
    out |= {mid: Adopted(*want[mid][1:], changed=True) for mid in written}
    if rest := [mid for mid in want if mid not in written]:
        # Left by the write: another acceptor's kind is no change, anything else is None.
        heads = await heads_by_ids(org, namespace, rest, strong=True)
        for mid in rest:
            head, (_, kind, status) = heads.get(mid), want[mid]
            same = head is not None and head.memory_type == kind
            out[mid] = Adopted(kind, status, changed=False) if same else None
    return out


async def _check_note(org: str, namespace: str, note: str) -> None:
    """Refuse a set-aside note a blacklist pattern matches (422 `BLACKLISTED`, as memory.set
    answers it) or that reads as high sensitivity: it is served to every reader of the row
    and copied to its vector rows."""
    from server.memory.app.blacklist_guard import enforce_on_insert

    await enforce_on_insert(org=org, namespace=namespace, value=note)
    if await detect_level(note) == HIGH:
        raise ValidationError(
            "the note reads as a secret or other high-sensitivity text; set it aside without "
            "it or reword it",
            reason="note_sensitive",
            field="note",
        )


def _missing(key: str) -> HTTPException:
    """The answer for a key with no live row the caller can read, as memory.move's: it never
    says whether the key holds a row outside the caller's read scope."""
    return HTTPException(
        status_code=404, detail={"code": "NOT_FOUND", "message": f"no live row under {key!r}"}
    )


def _reads_outcome(heads: Sequence[KindHead], key: str, experiment: str, relation: str) -> bool:
    """Whether every hypothesis row at `key` holds what the live `relation` edge from
    `experiment` sets: its status, by `experiment`, or for `tests`, which sets none, no
    status by `experiment`. A row may not once a recompute failed after the edge landed. A
    row that a later assessment set, or that the experiment cannot label, does not either,
    and its recompute writes nothing."""
    status = EVIDENCE[relation]
    for h in heads:
        if h.memory_key != key or h.memory_type != "hypothesis":
            continue
        by = tag_value(h.tags, STATUS_BY)
        if status and (by, tag_value(h.tags, STATUS)) != (experiment, status):
            return False
        if not status and by == experiment:
            return False
    return True


# The evidence entry of an `experiment.record` edge that names the assessment it asserts:
# this prefix and the record's assessment id (`record_kinds.ASSESSMENT`).
_ASSESSED: Final = "assessed:"


def _assessment(evidence: Sequence[str]) -> str | None:
    """The assessment id a live edge's `evidence` names; None for none, as on an edge
    memory.link wrote."""
    return next((e[len(_ASSESSED) :] for e in evidence if e.startswith(_ASSESSED)), None)


def _assessed(fields: Mapping[str, Any]) -> tuple[str, ...]:
    """What an assessment id stands for in an experiment record's `fields`: a field left
    out is empty, as `records._with_assessment` reads it when it keeps or mints the id."""
    return tuple(fields.get(name) or "" for name in ASSESSED_FIELDS)


async def _restated(
    input: ExperimentRecordInput,
    held: Mapping[str, Mapping[str, list[str]]],
    readable: set[str],
    fields: Mapping[str, Any],
    done: RecordedKind,
    scope: ReadFilters,
) -> set[str]:
    """The tested keys in `readable` whose standing outcome edge (in `held`) the
    experiment record `done`, of `fields`, writes again: a new assessment, declared now.
    A done experiment recorded again with a new result or new evidence ran again, so it
    restates each. Else an edge is restated when the record holding the
    assessment it names held another result, whichever writer or key wrote it (an edge is
    its key pair's, and memory.move carries it), so a resend after a failed edge insert
    still restates and another writer's same result does not, nor does an edge that names
    none (memory.link wrote it). An assessment no record the caller can read holds is
    restated: an erasure purged it, or it is another user's, whose result a match would
    tell."""
    if input.status != "done":
        return set()
    stated: dict[str, str | None] = {}  # the assessment each standing outcome names, by key
    for t in input.tests:
        want, live = OUTCOME_RELATION[t.outcome], held.get(t.key, {})
        if t.key in readable and want in live:
            stated[t.key] = _assessment(live[want])
    after, prior = _assessed(fields), done.prior_fields or {}
    if prior.get("status") == "done" and _assessed(prior) != after:
        return set(stated)
    known = {done.record_fields[ASSESSMENT]: after}  # what each assessment id stands for
    if prior.get(ASSESSMENT):
        known[prior[ASSESSMENT]] = _assessed(prior)
    if unknown := {a for a in stated.values() if a is not None and a not in known}:
        # Read sequentially, as the edges were: a lagging replica could miss a record.
        with own_write_reads():
            read = await assessed_fields(
                input.org, input.namespace, KINDS["experiment"].schema, unknown, scope=scope
            )
        known |= {a: _assessed(f) for a, f in read.items()}
    return {k for k, a in stated.items() if a is not None and known.get(a) != after}


async def handle_experiment_record(input: ExperimentRecordInput) -> ExperimentRecordOutput:
    """Record an experiment: its row with its status, its writer's record and its
    depends_on edges, then an evidence edge to each hypothesis it tests that the caller can
    read, and the status of each hypothesis whose edge it wrote or that does not read an
    edge it restates (`_reads_outcome`). A planned experiment takes only inconclusive
    outcomes, and is refused over a live outcome edge of its own."""
    from server.memory.app.ops import edge_author, edge_row, link_edge

    await require_kinds_open()
    spec = KINDS["experiment"]
    if input.status == "planned" and any(t.outcome != "inconclusive" for t in input.tests):
        raise ValidationError(PLANNED_HAS_OUTCOME, reason="planned_has_outcome", field="tests")
    key = kind_key(spec, input)
    tested = [t.key for t in input.tests]
    if again := sorted({k for k in tested if k == key or tested.count(k) > 1}):
        raise ValidationError(
            "tests names each hypothesis once, never the experiment's own key; nothing was written",
            reason="field_invalid",
            field="tests",
            keys=again,
        )
    org, namespace = input.org, input.namespace
    # The experiment's live evidence edges by hypothesis and relation, with what each
    # asserts, before anything is written: what the tests change, and for a planned record
    # the outcomes that would stand. Read sequentially, as every read that decides a write:
    # a lagging replica could miss the edge a resend replaces.
    held: dict[str, dict[str, list[str]]] = {}
    if input.tests or input.status == "planned":
        with own_write_reads():
            stored = await operator_edges.edge_rows_out(
                org, namespace, [key], relations=EVIDENCE_RELATIONS
            )
        for r in stored:
            if r["tombstoned_at"] is None:
                held.setdefault(str(r["to_key"]), {})[str(r["relation"])] = list(r["evidence"])
    if input.status == "planned" and any(
        rel in OUTCOME_RELATIONS for rels in held.values() for rel in rels
    ):
        # The stored outcome stands until its link is removed.
        raise ValidationError(
            f"{PLANNED_HAS_OUTCOME}; or remove its supports, validates or refutes links first "
            "with memory.link(tombstone=true)",
            reason="planned_has_outcome",
            field="status",
        )
    fields = {
        "name": input.name,
        "tried": input.tried,
        "conditions": input.conditions,
        "result": input.result,
        "status": input.status,
        "tests": json.dumps([t.model_dump() for t in input.tests]),
        "evidence_refs": "\n".join(input.evidence_refs),
    }
    done = await record_kind(
        spec,
        input,
        fields,
        op="experiment.record",
        edges={"depends_on": input.depends_on},
        status_tags=[f"{STATUS}{input.status}"],
    )
    scope = request_scope()
    with own_write_reads():
        heads = await kind_heads(org, namespace, tested, scope=scope)
    readable = {h.memory_key for h in heads}
    restated = await _restated(input, held, readable, fields, done, scope)
    aid = done.record_fields[ASSESSMENT]
    author, run_id = edge_author(), named(input.run_id) or SENTINEL
    rows: list[dict[str, Any]] = []
    written: list[str] = []
    stale: list[str] = []
    for t in input.tests:
        if t.key not in readable:
            continue
        want, live = OUTCOME_RELATION[t.outcome], held.get(t.key, {})
        if want in live and t.key not in restated:
            # The edge stands. A hypothesis that does not read it, as after this call's
            # recompute failed once the edge landed, has its status set again.
            if not _reads_outcome(heads, t.key, key, want):
                stale.append(t.key)
            continue
        for rel in [*(r for r in live if r != want), want]:
            link = edge_input(
                org,
                namespace,
                from_key=key,
                to_key=t.key,
                relation=rel,
                explanation="",
                evidence=["experiment.record", f"{_ASSESSED}{aid}"],
                confidence=1.0,
                run_id=run_id,
                tombstone=rel != want,
            )
            rows.append(edge_row(link, key, t.key, rel, author))
        written.append(t.key)
    if rows:
        # One insert: each outcome removed lands with the edge that replaces it.
        await link_edge(*rows)
    status_set = (
        await kind_status.recompute(org, namespace, [*written, *stale], actor=writer_actor())
        if written or stale
        else []
    )
    return ExperimentRecordOutput(
        # With what the liveness hook set during the row's write: an experiment that starts
        # counting again, as after a delete, sets the hypotheses its standing edges reach.
        **_answer(done)
        | {
            "status_set": kind_status.merged(done.status_set, status_set),
            "edges_written": len(written),
        },
        tests_missing=[k for k in tested if k not in readable],
        next=(
            f"experiment {done.memory_key} recorded. A supports or refutes outcome sets the "
            "status of the hypothesis it tests; record it again with status done and its "
            "result once it has run."
            if input.status == "planned"
            else f"experiment {done.memory_key} recorded. Each hypothesis it supports or "
            "refutes now reads that status, naming this experiment, until a later "
            "assessment."
        ),
    )
