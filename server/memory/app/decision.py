"""Decision handlers: record, precedents, chain, outcome.

Composition over new storage: a decision is a typed record (schema
`decision`, registered on first use per namespace) plus a searchable memory
row under the same key plus authored edges. Precedents = memory.search over
memory_type="decision"; the chain = `chain.walk` over its four relations of
loom.operator_edges; the outcome = a record revision that also credits the
deciding run's memories.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, NamedTuple

from fastapi import HTTPException

from server.core import scan_slots
from server.core.ch import get_client, own_write_reads, sequential_reads
from server.core.datetimes import naive_utc_now as _now
from server.core.errors import (
    BackendUnavailableError,
    LoomServerError,
    NotFoundError,
    PreconditionFailedError,
    ValidationError,
)
from server.core.naming import SENTINEL, named
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import row_in_read_scope
from server.knowledge.app.readable import readable_namespaces
from server.knowledge.app.resting_documents import (
    NONE_RESTING,
    RestingDocuments,
    resting_documents,
)
from server.memory.api.models_crud import MemorySetInput
from server.memory.api.models_decision import (
    ChainNodeRow,
    DecisionChainInput,
    DecisionChainOutput,
    DecisionOutcomeInput,
    DecisionOutcomeOutput,
    DecisionPrecedentsInput,
    DecisionPrecedentsOutput,
    DecisionRecordInput,
    DecisionRecordOutput,
    DecisionRow,
)
from server.memory.api.models_records import MemoryRecordWriteInput
from server.memory.api.models_search import MemorySearchInput
from server.memory.app import chain, upstream_settle
from server.memory.app import decisions as svc
from server.memory.app.answer_provenance import record_provenance
from server.memory.app.auto_resolution import Follow, follow_beside_response
from server.memory.app.chain import Direction
from server.memory.app.decision_supersede import SupersedeResult, named_keys, supersede_keys
from server.memory.app.kind_edges import (
    edge_input,
    edge_keys,
    link_structural,
    not_linked,
    write_status,
)
from server.memory.app.kind_records import checked_text, ensure_kind_schema, writer_heads
from server.memory.app.set_commit import count_attribute_tags
from server.memory.app.upstream import RowRef
from server.memory.domain.decision_digest import NO_OUTCOME, claims_digest, outcome_digest
from server.memory.domain.decision_provenance import DecisionProvenance, known_answered_via
from server.memory.domain.decision_schema import (
    DECISION_TAG,
    FAILURE_TAG,
    OUTCOME_KNOWN_TAG,
    PROPOSED_TAG,
    SCHEMA_NAME,
    SUCCESS_TAG,
)
from server.memory.domain.decision_statement import alternatives, memory_value
from server.memory.domain.provenance import DeclaredSourceClass, is_declarable
from server.memory.domain.record_kinds import KINDS
from server.memory.domain.sensitivity import (
    ATTRIBUTE_TAG_PREFIX,
    SENSITIVITY_TAG_PREFIX,
)
from server.memory.domain.upstream import watches_upstream
from server.memory.store import (
    Identity,
    MemoryRow,
    WriterRecord,
    active_decision_records,
    active_record,
    decision_keys_for_runs,
    decision_record_versions,
    get_by_key,
    live_writer_record,
    next_version,
    operator_edges,
    tombstone_kind_records,
)
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape

log = logging.getLogger(__name__)


# -------------------------------------------------------------------- reads


async def _decision_records(
    ch: Any, org: str, namespace: str, keys: list[str]
) -> dict[str, dict[str, Any]]:
    """Active decision records by key: {memory_key: record_json + made_at + stage}.
    `made_at` is when the decision was made (`DecisionRecord.made_at`), an ISO string."""
    if not keys:
        return {}
    rows = await active_decision_records(org, namespace, keys, ch=ch)
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        rec = svc.parse_record_json(r.record_json)
        rec["made_at"] = r.made_at.isoformat()
        rec["stage"] = svc.stage_of(r.proposed, rec)
        rec["record_id"] = r.record_id
        # The writer's, read by `_decision_rows` and `decisions_at_keys`; `_row` drops it.
        rec["_identity"] = r.identity
        out[r.memory_key] = rec
    return out


async def _decision_rows(
    org: str,
    namespace: str,
    recs: Mapping[str, dict[str, Any]],
    sims: Mapping[str, float],
    heads: Mapping[str, MemoryRow] | None = None,
) -> dict[str, DecisionRow]:
    """The decisions read from `recs` with their writers' live rows' ids and trust fields:
    one `trust_fields` call for the page, over `heads` (`writer_heads` of `recs`, read
    here when None). A record with no head serves `memory_id` '', and its origin from its
    edges when the extractor wrote it."""
    from server.memory.app.decision_trust import apply_trust, trust_fields, unread_row_origins
    from server.memory.app.write import served_sha256

    if heads is None:
        heads = await writer_heads(org, namespace, recs)
    headless = {k: (namespace, *rec["_identity"], k) for k, rec in recs.items() if k not in heads}
    trust, unread = await asyncio.gather(
        trust_fields(org, [heads[key] for key in recs if key in heads], with_links=True),
        unread_row_origins(org, list(headless.values())),
    )
    rows: dict[str, DecisionRow] = {}
    for key, rec in recs.items():
        rows[key] = row = _row(key, rec, sims.get(key, 0.0), namespace=namespace)
        head = heads.get(key)
        if head is None:
            apply_trust(row, unread.get(headless[key]))
            continue
        row.memory_id, row.version = str(head.memory_id), head.version
        row.content_sha256 = served_sha256(head)
        apply_trust(row, trust.get(row.memory_id))
    return rows


def _row(key: str, rec: dict[str, Any], similarity: float = 0.0, *, namespace: str) -> DecisionRow:
    """The decision read from `rec`, an active record `_decision_records` read in
    `namespace`."""
    conf = rec.get("confidence")
    succ = rec.get("success")
    return DecisionRow(
        memory_key=key,
        namespace=namespace,
        category=str(rec.get("category") or ""),
        scenario=str(rec.get("scenario") or ""),
        reasoning=str(rec.get("reasoning") or ""),
        outcome=str(rec.get("outcome") or ""),
        alternatives=alternatives(rec),
        confidence=float(conf) if isinstance(conf, (int, float)) else None,
        decision_maker=str(rec.get("decision_maker") or ""),
        run_id=str(rec.get("run_id") or ""),
        realized_outcome=str(rec.get("realized_outcome") or ""),
        success=bool(succ) if isinstance(succ, bool) else None,
        made_at=str(rec.get("made_at") or ""),
        stage=rec["stage"],
        similarity=float(similarity),
        answered_via=known_answered_via(rec.get("answered_via")),
        addressed_to=str(rec.get("addressed_to") or ""),
        question_id=str(rec.get("question_id") or ""),
        record_id=str(rec.get("record_id") or ""),
    )


async def decisions_for_runs(
    org: str, namespace: str, run_ids: Sequence[str], *, per_run: int = 50
) -> dict[str, list[DecisionRow]]:
    """The decisions recorded under each of `run_ids` in the namespace, the `per_run` made
    last a run, newest made first (`made_at`, as the key read caps them); a run with none
    has no entry. Call this once per namespace with all of its runs, never once per run."""
    if not run_ids:
        return {}
    ch = get_client()
    keys = await decision_keys_for_runs(org, namespace, run_ids, per_run=per_run, ch=ch)
    records = await _decision_records(ch, org, namespace, list(dict.fromkeys(k for _, k in keys)))
    decisions = await _decision_rows(org, namespace, records, {})
    found: dict[str, list[DecisionRow]] = {}
    for run_id, key in keys:
        if key in decisions:
            found.setdefault(run_id, []).append(decisions[key])
    for rows in found.values():
        rows.sort(key=lambda row: row.made_at, reverse=True)
    return found


class AtKey(NamedTuple):
    row: DecisionRow  # the key's current decision, read from its active record
    writer: tuple[str, str, str]  # (agent, user_id, session_id) that wrote that record


async def decisions_at_keys(org: str, namespace: str, keys: Sequence[str]) -> dict[str, AtKey]:
    """The current decision at each of `keys` in the namespace (its active record) with the
    identity that wrote it, from one record read; a key with none has no entry. No writer
    head and no trust field is read (`decisions_for_runs` reads both)."""
    records = await _decision_records(get_client(), org, namespace, sorted(set(keys)))
    return {
        key: AtKey(_row(key, rec, namespace=namespace), rec["_identity"])
        for key, rec in records.items()
    }


async def decision_versions(
    org: str, namespace: str, refs: Sequence[tuple[str, str]]
) -> dict[str, DecisionRow]:
    """The decision record versions `refs` name as `(memory_key, record_id)` pairs, by
    record id as `refs` spell it: active or superseded, never tombstoned. Each is the
    version one answer wrote, which a later answer to the same question text supersedes
    but leaves readable. A plain read first; the ids it missed are read once more with
    sequential consistency, for a version written a moment ago on another replica."""
    wanted = {(k, r) for k, r in refs if k and r}
    if not wanted:
        return {}
    found = await decision_record_versions(org, namespace, sorted(wanted))
    found_ids = {v.record_id for v in found}
    missed = sorted((k, r) for k, r in wanted if r not in found_ids)
    if missed:
        with sequential_reads():
            found += await decision_record_versions(org, namespace, missed)
    out: dict[str, DecisionRow] = {}
    for v in found:
        rec = svc.parse_record_json(v.record_json)
        rec["made_at"] = v.made_at.isoformat()
        rec["stage"] = "decided"
        rec["record_id"] = v.record_id
        out[v.record_id] = _row(v.memory_key, rec, namespace=namespace)
    return out


# ------------------------------------------------------------------ tags


# The server-set tags an outcome's rewrite drops from the row before rebuilding: those of
# `_decision_tags`, and the stage tag, since an outcome records that the decision was acted
# on. The caller's tags are kept as the row carries them.
_OUTCOME_DROPPED_TAGS = (DECISION_TAG, OUTCOME_KNOWN_TAG, SUCCESS_TAG, FAILURE_TAG, PROPOSED_TAG)


def _category_tag(category: str) -> str:
    return f"decision:category:{category.strip().lower()}"


def _decision_tags(
    category: str, *, outcome_known: bool = False, success: bool | None = None
) -> list[str]:
    """The `decision` tags of a decision's memory row: the marker and the category, and
    after `decision.outcome` the outcome-known mark and its success or failure."""
    tags = [DECISION_TAG, _category_tag(category)]
    if outcome_known:
        tags.append(OUTCOME_KNOWN_TAG)
        if success is not None:
            tags.append(SUCCESS_TAG if success else FAILURE_TAG)
    return tags


# ------------------------------------------------------------------ handlers


def _pin_refusal(e: HTTPException) -> dict[str, Any] | None:
    """The refusal's detail when memory.set refused because the writer's row is pinned. A
    decision's conflict check never refuses for a pinned peer, so it is always that row."""
    detail: dict[str, Any] = e.detail if isinstance(e.detail, dict) else {}
    return detail if detail.get("code") == "PINNED_CONFLICT" else None


class WrittenDecision(NamedTuple):
    """The record and the memory row a decision write left."""

    record_id: str
    # The memory row as stored, never empty: a decision never merges into a row under
    # another key (`KEY_IDENTIFIED_TYPES`), so memory.set always stores it.
    row: Mapping[str, Any]


async def _write_decision(
    *,
    org: str,
    namespace: str,
    agent: str,
    user_id: str,
    session_id: str,
    run_id: str,
    key: str,
    payload: dict[str, Any],
    tags: list[str],
    valid_at: datetime | None,
    files: list[str] | None,
    source_class: DeclaredSourceClass | None,
    source_resource_id: str,
    if_match_sha256: str = "",
    pinned: bool = False,
    revises: WriterRecord | None = None,
) -> WrittenDecision:
    """Memory row + record under one key; returns the record's id and the row as stored.
    The row goes first: a delete keeps the record only while its writer's row is live, so
    that row must exist before the record does. `if_match_sha256` makes the row write
    conditional on the live row's hash (memory.set answers 409 PRECONDITION_FAILED
    otherwise); `pinned` keeps a pinned row's pin. `revises` is the record an outcome
    read: a re-record since then may leave the row's hash as it was, so the record is
    checked again before the row and before the record are written.

    The record holds every SCHEMA_FIELDS name, so the schema gains the fields it lacks
    first, for an outcome as for a record. The schema reads, there and in the record
    write, are sequential: the record write validates against the field rows a moment's
    evolution inserted, in this process or another."""
    from server.memory.app.records import handle_memory_record_write
    from server.memory.app.write import handle_memory_set

    with own_write_reads():
        await ensure_kind_schema(org, namespace, KINDS[SCHEMA_NAME])
    # The stage rides the row's tag, not the record.
    statement = memory_value(payload, proposed=PROPOSED_TAG in tags)
    sensitivity, added = await checked_text(
        org,
        namespace,
        statement,
        # Every field: the statement leaves out the category, maker and run.
        blacklist_text="\n".join(svc.blacklist_fields(payload)),
        labels=svc.label_fields(payload),
        tags=tags,
    )

    async def check_revised() -> None:
        if revises is None:
            return
        live = await live_writer_record(org, namespace, key, ch=get_client())
        if live is None:
            raise _no_active_decision(org, namespace, key)
        if live != revises:
            raise _decision_changed()

    await check_revised()
    conf = payload.get("confidence")
    stored = await handle_memory_set(
        MemorySetInput(
            org=org,
            namespace=namespace,
            agent=agent,
            user_id=user_id or "-",
            session_id=session_id or "-",
            run_id=run_id or "-",
            memory_key=key,
            memory_type="decision",
            value=statement,
            tags=[*tags, *added],
            confidence=float(conf) if isinstance(conf, (int, float)) and conf > 0 else 1.0,
            source_trace=f"run:{run_id}" if named(run_id) else "decision",
            valid_at=valid_at,
            files=files,
            source_class=source_class,
            source_resource_id=source_resource_id,
            sensitivity=sensitivity,
            if_match_sha256=if_match_sha256,
            pinned=pinned,
        )
    )
    count_attribute_tags(added)
    await check_revised()
    with own_write_reads():
        rec_out = await handle_memory_record_write(
            MemoryRecordWriteInput(
                org=org,
                namespace=namespace,
                schema_name=SCHEMA_NAME,
                memory_key=key,
                agent=agent,
                user_id=user_id or "-",
                session_id=session_id or "-",
                fields=svc.record_fields(payload),  # type: ignore[arg-type]
                valid_at=valid_at,
            )
        )
    # Retire the record if the writer's row was deleted before the record landed.
    try:
        await tombstone_kind_records(
            org, namespace, [key], schema=SCHEMA_NAME, version=next_version()
        )
    except Exception as e:  # noqa: BLE001 — the decision is written
        log.warning("decision: closing record check failed for %s: %s", key, e)
    return WrittenDecision(str(rec_out.record_id), stored._row)


def _edge_options(input: DecisionRecordInput) -> dict[str, Any]:
    """The confidence and run of a decision's edges: the call's."""
    return {
        "confidence": float(input.confidence) if input.confidence > 0 else 1.0,
        "run_id": named(input.run_id) or SENTINEL,
    }


async def _link_causes(
    input: DecisionRecordInput, key: str, outcome: str, evidence: list[str]
) -> int:
    """Write the `caused` and `influenced` edges into the decision; how many were written.
    A failed one is logged and skipped."""
    from server.memory.app.ops import handle_memory_link

    edges = 0
    for rel, keys in (("caused", input.caused_by), ("influenced", input.influenced_by)):
        for src in dict.fromkeys(k.strip() for k in keys if k and k.strip()):
            if src == key:
                continue
            why = f"{src} {rel} the decision {outcome[:120]!r}"
            link = edge_input(
                input.org,
                input.namespace,
                from_key=src,
                to_key=key,
                relation=rel,
                explanation=why,
                evidence=evidence,
                **_edge_options(input),
            )
            try:
                await handle_memory_link(link)
                edges += 1
            except Exception as e:  # noqa: BLE001 — an edge never fails the record
                log.warning("decision.record: edge %s -%s-> %s failed: %s", src, rel, key, e)
    return edges


def _resting_detail(key: str, resting: RestingDocuments) -> tuple[str, dict[str, Any]]:
    """What a failure after the write says of the documents resting on `key`, whose
    claims the call revised: the same call sent again finds those claims stored and names
    none. The message's last sentence ('' for none) and the answer's two fields."""
    fields = {
        "resting_documents": [d.model_dump() for d in resting.listed],
        "resting_documents_total": resting.total,
    }
    return (f". {resting.sentence([key])}" if resting.total else ""), fields


async def handle_decision_record(
    input: DecisionRecordInput, *, provenance: DecisionProvenance | None = None
) -> DecisionRecordOutput:
    """Record a decision. The transport passes `input` alone, and the server works out how
    the answer came from the call (`record_provenance`); a handler that answers a
    question in process passes the `provenance` it proved."""
    if input.supersedes and input.stage == "proposed":
        # An undecided row retires nothing (`key_supersession.same_key_victims`).
        raise ValidationError(_SUPERSEDES_PROPOSED, reason="supersedes_proposed")
    empty = svc.fields_without_key_text(input.category, input.scenario)
    if empty:
        raise HTTPException(
            status_code=400,
            detail={
                "code": "MISSING_IDENTITY_FIELD",
                "message": f"category and scenario need a letter or digit to key on: {empty}",
                "fields": empty,
            },
        )
    key = svc.decision_key(input.category, input.scenario)
    depends_on = edge_keys(input.depends_on, key, field="depends_on")
    not_applied: list[str] = []
    if provenance is None:
        provenance, not_applied = await record_provenance(
            input.org, input.namespace, input.run_id, input.answered_via
        )
    ch = get_client()
    # superseded_prior needs only whether an active record exists; a revision of its claims
    # names the documents resting on it.
    prior = await active_record(input.org, input.namespace, SCHEMA_NAME, key, ch=ch)
    prior_claims = claims_digest(svc.parse_record_json(prior.record_json)) if prior else ""
    made_at = (input.valid_at or _now()).isoformat()
    payload: dict[str, Any] = {
        "category": input.category.strip(),
        "scenario": input.scenario.strip(),
        "reasoning": input.reasoning.strip(),
        "outcome": input.outcome.strip(),
        "alternatives": svc.clean_alternatives(input.alternatives),
        "confidence": float(input.confidence) if input.confidence > 0 else None,
        "decision_maker": provenance.decision_maker or input.decision_maker.strip() or input.agent,
        "run_id": named(input.run_id),
        "made_at": made_at,
        # Absent from the record when not known (`record_fields`).
        "answered_via": provenance.answered_via or None,
        "addressed_to": provenance.addressed_to or None,
        "question_id": provenance.question_id or None,
    }
    # A caller's own decision:proposed tag never stands in for the stage.
    # Compared as a later tags-only write stores it: in lower case.
    caller_tags = [t for t in input.tags if t and t.strip().lower() != PROPOSED_TAG]
    stage_tags = [PROPOSED_TAG] if input.stage == "proposed" else []
    tags = [*_decision_tags(payload["category"]), *caller_tags, *stage_tags]
    writer = RowRef(
        input.namespace, input.agent, input.user_id or "-", input.session_id or "-", key
    )
    statement = memory_value(payload, proposed=PROPOSED_TAG in tags)
    check = await upstream_settle.check_edges(
        input.org,
        writer,
        [(k, "depends_on") for k in depends_on],
        statement,
        op="decision.record",
    )
    written = await _record(input, key, payload, tags)
    # Decided before a step that can fail: the same call sent again finds these claims stored.
    revised = [key] if prior is not None and prior_claims != claims_digest(payload) else []
    evidence = [f"decision.record: {payload['scenario'][:200]}"]
    outcome = payload["outcome"][:120]
    failed = await link_structural(
        input.org,
        input.namespace,
        key,
        depends_on,
        "depends_on",
        op="decision.record",
        explanation=lambda dep: f"the decision {outcome!r} rests on {dep}",
        evidence=evidence,
        live=check.live,
        **_edge_options(input),
    )
    edges = await _link_causes(input, key, payload["outcome"], evidence)
    if failed:
        resting = await _resting(input.org, input.namespace, revised)
        sentence, fields = _resting_detail(key, resting)
        raise not_linked(
            failed,
            key,
            written.record_id,
            kind="decision",
            op="decision.record",
            sentence=sentence,
            **fields,
        )
    supersede = await _supersede(input, key, written, revised)
    changed = [*supersede.superseded_keys, *revised]
    resting = await _resting(input.org, input.namespace, changed)
    return DecisionRecordOutput(
        memory_key=key,
        record_id=written.record_id,
        superseded_prior=prior is not None,
        edges_written=edges,
        depends_on_linked=depends_on,
        depends_on_unknown=list(check.unknown),
        upstream_not_live=list(check.not_live),
        watches_upstream=bool(depends_on)
        and watches_upstream("depends_on", key, named(input.run_id) or SENTINEL),
        notes_settled=check.settled(),
        answered_via=provenance.answered_via,
        addressed_to=provenance.addressed_to,
        superseded_keys=supersede.superseded_keys,
        supersedes_skipped=supersede.skipped,
        resting_documents=resting.listed,
        resting_documents_total=resting.total,
        ignored_args=not_applied,
        next=" ".join(
            [
                f"decision {key} recorded. When the outcome is known, call "
                "decision.outcome(memory_key, realized_outcome, success) — it also credits "
                "the memories the run relied on. Before a similar decision, call "
                "decision.precedents.",
                *([resting.sentence(changed)] if resting.total else []),
            ]
        ),
    )


_SUPERSEDES_PROPOSED = (
    "supersedes needs a decided decision: a proposed one supersedes nothing. Record it "
    "with stage decided, or leave supersedes out."
)


async def _supersede(
    input: DecisionRecordInput, key: str, written: WrittenDecision, revised: list[str]
) -> SupersedeResult:
    """The keys of `input.supersedes` the decision `key` superseded, and why each other
    was not. The rows it retired are followed beside the response. A failure names the
    documents resting on `revised`, the call's own key when it revised its claims."""
    if not input.supersedes:
        return SupersedeResult([], [])
    follows: list[Follow] = []
    try:
        return await supersede_keys(input, new_key=key, new_row=written.row, follows=follows)
    except Exception as e:  # re-raised: the decision is recorded, and the answer names it
        named = named_keys(input.supersedes, key)
        log.warning("decision.record: superseding %s failed for %s: %s", named, key, e)
        resting = await _resting(input.org, input.namespace, revised)
        raise _supersede_failed(e, key, named, resting) from e
    finally:
        follow_beside_response(
            org=input.org,
            namespace=input.namespace,
            pairs=follows,
            op="decision.record",
            agent=input.agent,
            user_id=input.user_id,
        )


def _supersede_failed(
    e: BaseException, key: str, keys: list[str], resting: RestingDocuments
) -> LoomServerError:
    """The answer to a supersede of `keys` that failed once the decision `key` was
    recorded, naming it, the op and the documents `resting` on its revised claims: a
    server error's own code, status and detail (a retry hint, a timeout's bound), 503
    BACKEND_UNAVAILABLE when the store did not answer, else 500 (`write_status`)."""
    sentence, fields = _resting_detail(key, resting)
    message = (
        f"decision {key} is recorded; superseding {', '.join(keys)} failed: call "
        f"decision.record again with the same fields{sentence}"
    )
    status = write_status(e)
    if isinstance(e, LoomServerError) and e.status_code == status:
        cause = e
    else:
        cause = BackendUnavailableError() if status == 503 else LoomServerError()
    failed = LoomServerError(message, **{**cause.extra, "operation": "decision.record", **fields})
    # The cause's class contract on this message: the transports answer the instance's.
    failed.code, failed.status_code = cause.code, cause.status_code
    return failed


async def _resting(org: str, namespace: str, keys: list[str]) -> RestingDocuments:
    """The documents the caller can read that rest on `keys`, which this call changed;
    none when no key changed or the read failed."""
    if not keys:
        return NONE_RESTING
    try:
        return await resting_documents(org, namespace, keys)
    except Exception as e:  # noqa: BLE001 — the decision is recorded; this only lists documents
        log.warning("decision: resting documents of %s not read: %s", keys, e)
        degradations.partial("decision", "resting_documents_unread", e)
        return NONE_RESTING


async def _record(
    input: DecisionRecordInput, key: str, payload: dict[str, Any], tags: list[str]
) -> WrittenDecision:
    """The decision's row and record, written; their ids. A pinned row refuses with the
    advice to unpin it."""
    try:
        return await _write_decision(
            org=input.org,
            namespace=input.namespace,
            agent=input.agent,
            user_id=input.user_id,
            session_id=input.session_id,
            run_id=input.run_id,
            key=key,
            payload=payload,
            tags=tags,
            valid_at=input.valid_at,
            # Unset: the files the decision's text names, never its realized outcome's.
            files=input.files if input.files is not None else svc.decision_files(payload),
            source_class=input.source_class,
            source_resource_id=input.source_resource_id,
        )
    except HTTPException as e:
        refusal = _pin_refusal(e)
        if refusal is None:
            raise
        # memory.set's advice (memory.update, a pinned memory.set) would change the row,
        # not the record.
        raise HTTPException(
            status_code=409,
            detail={
                **refusal,
                "message": f"decision {key!r} is pinned; an admin unpins it with memory.unpin "
                "before it can be recorded again",
            },
        ) from None


async def handle_decision_precedents(input: DecisionPrecedentsInput) -> DecisionPrecedentsOutput:
    """The decisions of `namespace` and of each readable namespace `namespaces` names most
    like the query, searched side by side and merged by similarity; a tie keeps the
    namespace order, then each search's rank. AuthInsufficientError for the first named
    namespace the caller may not read."""
    names = await readable_namespaces(input.org, input.namespace, input.namespaces)
    if len(names) > 1:
        note_budget_shape("namespaces")
    # Under the Postgres authority every namespace's search counts on one scan slot claim.
    with scan_slots.counting(input.org):
        found = await asyncio.gather(*(_precedents_in(input, ns) for ns in names))
    rows = sorted((r for rs, _ in found for r in rs), key=lambda r: -r.similarity)
    return DecisionPrecedentsOutput(precedents=rows[: input.top_k], embedding_model=found[0][1])


async def _precedents_in(
    input: DecisionPrecedentsInput, namespace: str
) -> tuple[list[DecisionRow], str]:
    """The `top_k` precedents of one namespace, most similar first, and the embedder its
    search used."""
    from server.memory.app.search import handle_memory_search
    from server.memory.app.search.scoring import one_per_key, per_key_fetch

    ch = get_client()
    tags = [_category_tag(input.category)] if input.category.strip() else []
    want = max(input.top_k * 2, 10)  # room for records without an outcome
    res = await handle_memory_search(
        MemorySearchInput(
            org=input.org,
            namespace=namespace,
            agent=input.agent or "*",
            query=input.query,
            top_k=per_key_fetch(want),
            memory_type="decision",
            tags=tags,
            namespace_scope="this",
            auto_touch=False,
        )
    )
    best = one_per_key(res.results, namespace, want)
    sims = {h.memory_key: float(getattr(h, "similarity", 0.0) or 0.0) for h in best}
    records = await _decision_records(ch, input.org, namespace, list(sims))
    kept = {
        key: records[key]
        for key in sims
        if key in records and (records[key].get("realized_outcome") or not input.with_outcome_only)
    }
    heads = await writer_heads(input.org, namespace, kept)
    # A record whose writer's row is gone is no precedent to act on. The trust read, with
    # its links, is made for the served `top_k` alone.
    served = [key for key in kept if key in heads][: input.top_k]
    rows = await _decision_rows(input.org, namespace, {k: kept[k] for k in served}, sims, heads)
    return list(rows.values()), res.embedding_model


async def seed_decision(org: str, namespace: str, key: str) -> DecisionRow | None:
    """The decision recorded at `key`, as a chain serves its seed's: None when the key
    holds no active decision record, or when its writer lies outside the caller's read
    scope."""
    scope = request_scope()
    records = {
        k: rec
        for k, rec in (await _decision_records(get_client(), org, namespace, [key])).items()
        if row_in_read_scope(scope, *rec["_identity"][1:])
    }
    return (await _decision_rows(org, namespace, records, {})).get(key)


async def _every_key(keys: list[str]) -> list[str]:
    """decision.chain shows and expands every key it reaches: the op is refused to a token
    bounded below the namespace (`read_scope.SCOPED_OPS` does not name it), so its caller
    reads every row there."""
    return keys


async def handle_decision_chain(input: DecisionChainInput) -> DecisionChainOutput:
    async def fetch(
        keys: Sequence[str], *, from_skip: Collection[str], to_skip: Collection[str]
    ) -> operator_edges.ChainEdgeRead:
        # Its four relations alone: `supersedes`, `contradicts` and the rest stay out of it.
        read = await operator_edges.chain_edges(
            input.org, input.namespace, keys, from_skip, to_skip, only=svc.CHAIN_RELATIONS
        )
        # The answer has no `cut` to mark a hop read in part, so the walk reads on past a
        # full leg rather than end there unmarked.
        return read._replace(cut=False)

    directions: list[Direction] = (
        ["why", "impact"]
        if input.direction == "both"
        else ["why" if input.direction == "upstream" else "impact"]
    )
    # `both` shares one node cap between its two walks: the answer holds at most
    # MAX_CHAIN_NODES nodes.
    hops: list[chain.Hop] = []
    for d in directions:
        if len(hops) >= chain.MAX_CHAIN_NODES:
            break
        walked = await chain.walk(
            input.memory_key,
            fetch=fetch,
            shown=_every_key,
            direction=d,
            depth=input.max_hops,
            at_to=svc.UPSTREAM_IS_TO,
            at_from=frozenset(svc.CHAIN_RELATIONS) - svc.UPSTREAM_IS_TO,
            max_nodes=chain.MAX_CHAIN_NODES - len(hops),
        )
        hops += walked.hops
    records = await _decision_records(
        get_client(), input.org, input.namespace, [input.memory_key, *(h.key for h in hops)]
    )
    rows = await _decision_rows(input.org, input.namespace, records, {})
    return DecisionChainOutput(
        seed=input.memory_key,
        seed_decision=rows.get(input.memory_key),
        nodes=[
            ChainNodeRow(
                memory_key=h.key,
                hop=h.hop,
                relation=h.relation,
                direction="upstream" if h.direction == "why" else "downstream",
                via=h.via,
                decision=rows.get(h.key),
            )
            for h in hops
        ],
    )


def _outcome_payload(input: DecisionOutcomeInput, writer: WriterRecord) -> dict[str, Any]:
    """The writer's record with the outcome applied."""
    payload = svc.parse_record_json(writer.record_json)
    payload["realized_outcome"] = input.realized_outcome.strip()
    if input.success is not None:
        payload["success"] = input.success
    payload["made_at"] = writer.created_at.isoformat()
    return payload


def _outcome_tags(row: MemoryRow, payload: dict[str, Any]) -> list[str]:
    """The decision tags rebuilt for the outcome, then the caller's tags the row carries,
    without the stage tag (an outcome means the decision was acted on); the server's
    sensitivity and attribute labels are worked out again on the write."""
    category = str(payload.get("category") or "")
    rebuilt = {*_OUTCOME_DROPPED_TAGS, _category_tag(category)}
    server_labels = (SENSITIVITY_TAG_PREFIX, ATTRIBUTE_TAG_PREFIX)
    kept = [t for t in row.tags if t not in rebuilt and not t.startswith(server_labels)]
    success = payload.get("success")
    return [*_decision_tags(category, outcome_known=True, success=success), *kept]


async def rewrite_decision(
    row: MemoryRow,
    writer: WriterRecord,
    payload: dict[str, Any],
    *,
    tags: list[str],
    if_match_sha256: str,
) -> WrittenDecision:
    """Write `payload` as a new version of the decision `row`, under the identity of its
    live record `writer`, committed only over the hash `if_match_sha256` of `row`.
    When the decision took effect (a mined meeting decision: when it was said) stays, and
    so do its files, source and pin: the record holds none of them, so a rewrite of its
    text cannot swap them. decision.outcome and a reviewer's correction (decision.review)
    write through it. Returns what it wrote."""
    return await _write_decision(
        org=row.org,
        namespace=row.namespace,
        agent=writer.agent,
        user_id=writer.user_id,
        session_id=writer.session_id,
        run_id=str(payload.get("run_id") or "-"),
        key=row.memory_key,
        payload=payload,
        tags=tags,
        valid_at=row.valid_at,
        files=row.files,
        source_class=row.source_class if is_declarable(row.source_class) else None,
        source_resource_id=row.source_resource_id,
        if_match_sha256=if_match_sha256,
        pinned=row.pinned,
        revises=writer,
    )


def _decision_changed() -> PreconditionFailedError:
    return PreconditionFailedError(
        "the decision changed while its outcome was being written; call decision.outcome again"
    )


def _no_active_decision(org: str, namespace: str, key: str) -> NotFoundError:
    return NotFoundError(f"no active decision {key!r} in {org}/{namespace}", memory_key=key)


async def handle_decision_outcome(input: DecisionOutcomeInput) -> DecisionOutcomeOutput:
    from server.memory.app.write import served_sha256

    ch = get_client()

    # Only the record's live writer revises it; record and writer come from one read.
    writer = await live_writer_record(input.org, input.namespace, input.memory_key, ch=ch)
    if writer is None:
        raise _no_active_decision(input.org, input.namespace, input.memory_key)
    payload = _outcome_payload(input, writer)
    identity = Identity(
        org=input.org,
        namespace=input.namespace,
        agent=writer.agent,
        user_id=writer.user_id,
        session_id=writer.session_id,
    )

    async def read_row() -> Any:
        row = await get_by_key(
            identity, input.memory_key, fresh=True, strong=True, scope=request_scope()
        )
        # A superseded row keeps its record but is out of service: a write over it would
        # serve it again and undo the resolution that kept another row.
        return None if row is None or row.status == "superseded" else row

    row = await read_row()
    if row is None:
        raise _no_active_decision(input.org, input.namespace, input.memory_key)
    # Conditional on the row read with the record, so a delete since then is not written back.
    try:
        await rewrite_decision(
            row,
            writer,
            payload,
            tags=_outcome_tags(row, payload),
            if_match_sha256=served_sha256(row),
        )
    except HTTPException as e:
        # memory.set's hash mismatch, its write fence finding the key deleted since the
        # check, or a pin since the read; the lease's busy PreconditionFailedError passes.
        mismatch = isinstance(e.detail, dict) and e.detail.get("code") == "PRECONDITION_FAILED"
        if not mismatch and _pin_refusal(e) is None:
            raise
        if await read_row() is None:
            raise _no_active_decision(input.org, input.namespace, input.memory_key) from None
        raise _decision_changed() from None

    # Close the loop: the memories the deciding run relied on earn (or lose)
    # credit from the realized outcome — the feedback every decision log lacks.
    credited = 0
    run_id = str(payload.get("run_id") or "")
    if input.success is not None and named(run_id):
        try:
            from server.memory.api.models_temporal import MemoryOutcomeRunInput
            from server.memory.app.ops import handle_memory_outcome_run

            run_row = await ch.query_one(
                """
                SELECT memories_used FROM loom.agent_runs FINAL
                WHERE org = {org:String} AND namespace = {ns:String} AND run_id = {rid:String}
                LIMIT 1
                """,
                params={"org": input.org, "ns": input.namespace, "rid": run_id},
            )
            used = [str(k) for k in ((run_row or {}).get("memories_used") or [])]
            if used:
                out = await handle_memory_outcome_run(
                    MemoryOutcomeRunInput(
                        org=input.org,
                        namespace=input.namespace,
                        outcome="positive" if input.success else "negative",
                        memory_keys=used,
                        run_id=run_id,
                        source=f"decision:{input.memory_key}",
                    )
                )
                credited = int(getattr(out, "applied", 0) or 0) if input.success else len(used)
        except Exception as e:  # noqa: BLE001 — credit is additive
            log.warning("decision.outcome: run credit skipped for %s: %s", run_id, e)
    # A new outcome changes what the documents resting on the decision rest on.
    after = outcome_digest(payload)
    before = outcome_digest(svc.parse_record_json(writer.record_json))
    moved = [input.memory_key] if after not in (before, NO_OUTCOME) else []
    resting = await _resting(input.org, input.namespace, moved)
    return DecisionOutcomeOutput(
        memory_key=input.memory_key,
        updated=True,
        memories_credited=credited,
        resting_documents=resting.listed,
        resting_documents_total=resting.total,
        next=resting.sentence(moved) if resting.total else "",
    )
