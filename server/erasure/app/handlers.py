"""Erasure plane handlers — the four `erasure.*` ops. They validate the
request and authorize the caller against its scope, then delegate: the saga
engine (steps, checkpoints, resume, residue census) lives in
`server.erasure.app.saga`; export, status and list read the erasure
store directly.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, cast

from server.auth import authz, machines, sharing
from server.auth import context as auth_context
from server.auth.jwt import AuthInfo
from server.code.app.groups import listed_members
from server.core import ch, pg
from server.core.ch_params import has_one_of, one_of
from server.core.cursors import decode_bound_cursor, encode_bound_cursor
from server.core.errors import AuthInsufficientError, OverloadedError, ValidationError
from server.core.hashing import valid_unicode
from server.core.naming import RESERVED_REFUSED, is_reserved_name
from server.core.principals import COLLECTION_PREFIX, personal_name
from server.erasure.api.erasure import (
    ErasureExportInput,
    ErasureExportOutput,
    ErasureExportSection,
    ErasureListInput,
    ErasureListOutput,
    ErasureListRow,
    ErasureRequestInput,
    ErasureRequestOutput,
    ErasureStatus,
    ErasureStatusInput,
    ErasureStatusOutput,
    SourceWithoutReader,
    WaitingOnHold,
)
from server.erasure.app import hold_waits, speaker_saga
from server.erasure.app.saga import (
    audit_namespace,
    begin_erasure,
    run_erasure_detached,
    run_saga,
    saga_session,
)
from server.erasure.app.speaker_authz import saga_visible
from server.erasure.domain.failure_reason import caller_audit_subject, shown_reason
from server.erasure.domain.person_hash import person_hash
from server.erasure.domain.receipts import codes_only
from server.erasure.domain.scopes import (
    SESSION_ERASURE_MIGRATION,
    SPEAKER_ERASURE_MIGRATION,
    names_purge,
    names_reserved,
    only_reserved,
    parse_namespace_list,
    parse_session_scope,
    parse_speaker_scope,
    shown_scope,
    speaker_summary_of,
)
from server.erasure.store import exports as erasure_exports
from server.erasure.store import ledger as erasure_ledger
from server.erasure.store.rows import RequestStatusRow
from server.erasure.store.stamped import may_have_tombstoned
from server.identity.app.policy_gate import gate_row
from server.knowledge.app import removal_requests
from server.knowledge.app.sources_unread import sources_without_reader
from server.memory.app.copy_rule_audit import readable_sources
from server.memory.app.provenance import session_owner, writer_actor
from server.memory.domain.sensitivity import reads_high
from server.observability import audit, degradations
from server.operations.base import Role
from server.settings import settings

log = logging.getLogger(__name__)


def _scope_for_reader(auth: AuthInfo | None, scope_type: str, scope_value: str) -> str:
    """A saga's scope as its reader gets it: whole to a platform admin, the only reader of
    a mirror's saga; without its mirrors (`shown_scope`) to everyone else; a speaker
    scope as its summary to every reader."""
    if authz.is_platform_admin(auth) and scope_type != "speaker":
        return scope_value
    return shown_scope(scope_type, scope_value)


async def _admin_of_scope_namespace(input: ErasureRequestInput) -> bool:
    """Whether the caller is ADMIN on the one namespace a namespace or session scope names
    (a scoped token's ns_roles entry is its ceiling there); False for another scope."""
    if input.scope_type == "namespace":
        return await authz.row_in_scope(input.org, input.scope_value, Role.ADMIN)
    if input.scope_type == "session":
        namespace = parse_session_scope(input.scope_value).namespace
        return await authz.row_in_scope(input.org, namespace, Role.ADMIN)
    return False


async def require_session_rollout() -> None:
    """A `session` scope is written only once every live replica runs the migration that
    knows it: a build before it refuses the scope type on every ledger read (rolling-upgrade
    rule 3). Until then a retryable 503."""
    if not await machines.fleet_at(ch.get_client(), SESSION_ERASURE_MIGRATION):
        raise OverloadedError(
            "not every replica erases a session yet; retry once the rollout is done",
            retry_after_s=30,
        )


async def require_speaker_rollout() -> None:
    """A `speaker` scope is written only once every live replica runs the migration that
    knows it (rolling-upgrade rule): a build before it reads no speaker scope and would
    rewrite the row without its counts. Until then a retryable 503."""
    if not await machines.fleet_at(ch.get_client(), SPEAKER_ERASURE_MIGRATION):
        raise OverloadedError(
            "Speaker erasure is not available until every Loom replica runs the same "
            "version; retry in a minute.",
            retry_after_s=30,
        )


async def require_reference_rollout() -> None:
    """A request's `reference` is stored only once every live replica keeps it: a build
    before the migration would drop it on its next checkpoint of the saga."""
    if not await machines.fleet_at(ch.get_client(), SPEAKER_ERASURE_MIGRATION):
        raise OverloadedError(
            "Not every Loom replica stores an erasure's reference yet; retry in a minute, "
            "or send the request without a reference.",
            retry_after_s=30,
        )


def _require_encodable_names(input: ErasureRequestInput) -> None:
    """Refuse a request whose `session` or `namespace_list` scope spells, inside its own
    JSON, a name holding a lone surrogate: no stored row holds one and no statement can
    bind it, so its saga could not finish. The request is checked, not the scope parsers:
    they also read a stored saga's scope, which stays readable so its saga can end."""
    if input.scope_type == "session":
        session = parse_session_scope(input.scope_value)
        names = [session.namespace, session.session_id]
    elif input.scope_type == "namespace_list":
        names = parse_namespace_list(input.scope_value)
    elif input.scope_type == "speaker":
        scope = parse_speaker_scope(input.scope_value)
        names = [*scope.namespaces, *scope.emails, *scope.slack_user_ids, *scope.speaker_names]
        # Every address the scope names: the saga hashes each one before it writes.
        for by_uri in (scope.selection, scope.preview_turns, scope.titles):
            names += [u for docs in by_uri.values() for u in docs]
        names += [
            x for docs in scope.selection.values() for labels in docs.values() for x in labels
        ]
    else:
        return  # the scope value is the name itself, which the model refuses
    if not all(valid_unicode(name) for name in names):
        raise ValidationError(
            "`scope_value` names a namespace or session id holding a lone surrogate (half "
            "of a UTF-16 pair), which UTF-8 cannot encode",
            field="scope_value",
        )


async def handle_erasure_request(input: ErasureRequestInput) -> ErasureRequestOutput:
    _require_encodable_names(input)
    # Scope-specific authz beyond the wire-level WRITER check: erasure needs
    # admin on the target. namespace and session scopes → ADMIN on the namespace;
    # user_id and namespace_list span namespaces → the org-wide view.
    auth = auth_context.current_auth()
    if input.scope_type == "speaker":
        return await _request_speaker(input, auth)
    # Only a platform admin's token names a mirror or a code store; with auth off nobody does.
    if names_reserved(input.scope_type, input.scope_value) and not authz.is_platform_admin(auth):
        refused = f"{RESERVED_REFUSED}: only a platform admin erases one"
        raise AuthInsufficientError(
            authz.unwielded_note(refused, authz.wielding_admits(auth), auth)
        )
    if auth is not None:
        allowed = authz.org_wide_admin(auth, input.org) or await _admin_of_scope_namespace(input)
        if not allowed:
            # A platform admin erases any scope (`authz.org_wide_admin`): the role alone decides.
            raise AuthInsufficientError(
                authz.unwielded_note(
                    f"erasure on scope_type={input.scope_type!r} requires admin on the target "
                    f"{input.scope_value!r}; principal {auth.subject!r} doesn't have it",
                    authz.wielding_admits(auth),
                    auth,
                )
            )
    if input.scope_type == "session":
        await require_session_rollout()
    if input.reference:
        await require_reference_rollout()
    await hold_waits.require_holds_rollout(input.org, input.scope_type, input.scope_value)

    ignored = _removed_purge(input)
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        out = await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )
    out.ignored_args = ignored
    return (
        ErasureRequestOutput.model_validate(codes_only(out.model_dump()))
        if row.get("mirror_marked")
        else out
    )


async def _request_speaker(
    input: ErasureRequestInput, auth: AuthInfo | None
) -> ErasureRequestOutput:
    """A speaker erasure: authorized and checked against its preview before anything is
    written, then registered and run detached (it outlives any call); the answer is the
    saga's id, `in_progress`."""
    ignored = _removed_purge(input)  # before prepare, which loses model_fields_set
    reach = await speaker_saga.authorize(input, auth)
    await require_speaker_rollout()
    report = None
    if input.report_id:
        namespaces = parse_speaker_scope(input.scope_value).namespaces
        report = await removal_requests.report_for_erasure(input.org, namespaces, input.report_id)
    input = await speaker_saga.prepare(
        input,
        decisions_reach=reach,
        report=("", "") if report is None else (report["namespace"], report["report_id"]),
    )
    erasure_id = await _run_for_report(input, report)
    with ch.sequential_reads():
        row = await erasure_ledger.fetch_request_status(erasure_id)
    return ErasureRequestOutput(
        erasure_id=erasure_id,
        status="in_progress",
        steps=[],
        requested_at=row["requested_at"] if row is not None else datetime.now(UTC),
        ignored_args=ignored,
    )


async def _run_for_report(input: ErasureRequestInput, report: dict[str, Any] | None) -> str:
    """Register and start the saga; a removal request it answers is taken for it first,
    under the saga's id, and handed back as it was when the registration fails."""
    if report is None:
        return await run_erasure_detached(input)
    erasure_id = str(uuid.uuid4())
    await removal_requests.take_for_erasure(report, erasure_id)
    try:
        return await run_erasure_detached(input, erasure_id=erasure_id)
    except Exception:
        await removal_requests.release_for_erasure(report, erasure_id)
        raise


async def speaker_status_as_caller(erasure_id: str) -> ErasureStatusOutput | None:
    """`erasure.status` of a speaker saga as the current caller reads it
    (`_authorize_status_read` decides); None when it is not found, not readable to the
    caller, or no speaker saga. Read with sequential consistency: a removal request
    decides on it right after its own write, while the saga may complete on another
    replica."""
    with ch.sequential_reads():
        out = await handle_erasure_status(ErasureStatusInput(erasure_id=erasure_id))
    return out if out.found and out.scope_type == "speaker" else None


def _removed_purge(input: ErasureRequestInput) -> list[str]:
    """`["purge"]` when the request sent the removed field, or a namespace list's object
    carries it: every erasure deletes, whatever it says."""
    in_list = input.scope_type == "namespace_list" and names_purge(input.scope_value)
    return ["purge"] if "purge" in input.model_fields_set or in_list else []


async def erase_session(
    org: str, namespace: str, session_id: str, *, requester: str
) -> ErasureRequestOutput:
    """The erasure of one session's raw turns, for an op that deletes a session (its
    caller authorized the delete). Refused with a retryable 503 until every replica knows
    the scope (`require_session_rollout`)."""
    input = ErasureRequestInput(
        org=org,
        scope_type="session",
        scope_value=json.dumps({"namespace": namespace, "session_id": session_id}, sort_keys=True),
        requester=requester,
    )
    await require_session_rollout()
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        return await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )


async def erase_namespace(org: str, namespace: str, *, requester: str) -> ErasureRequestOutput:
    """An erasure of one namespace, as a one-name `namespace_list` scope, for an op
    that deletes it with what it holds (`collection.delete`, whose transport checked
    admin on it)."""
    input = ErasureRequestInput(
        org=org,
        scope_type="namespace_list",
        scope_value=json.dumps({"namespaces": [namespace]}),
        requester=requester,
    )
    await hold_waits.require_holds_rollout(org, input.scope_type, input.scope_value)
    async with saga_session():
        input, row, erasure_id, now = await begin_erasure(input)
        out = await run_saga(
            input=input,
            row=row,
            erasure_id=erasure_id,
            requested_at=now,
            previously_completed=set(),
        )
    return (
        ErasureRequestOutput.model_validate(codes_only(out.model_dump()))
        if row.get("mirror_marked")
        else out
    )


def _serialize_row(row: Mapping[str, object]) -> dict[str, object]:
    """Bytes decoded; datetimes, UUIDs and Decimals stay for Pydantic's JSON dump."""
    return {
        k: v.decode("utf-8", errors="replace") if isinstance(v, bytes) else v
        for k, v in row.items()
    }


def _page(rows: list[Any], limit: int) -> tuple[list[dict[str, object]], int, bool]:
    """(serialized rows, count, truncated) of a read that asked for `limit + 1`."""
    truncated = len(rows) > limit
    kept = [_serialize_row(r) for r in rows[:limit]]
    return kept, len(kept), truncated


async def _export_memory(
    org: str,
    scope_type: str,
    scope_value: str,
    *,
    include_tombstoned: bool,
    limit: int,
    shown: erasure_exports.Shown,
) -> tuple[list[dict[str, object]], int, bool]:
    # Under Postgres the authority's heads: ClickHouse may trail it.
    read = erasure_exports.export_memory_heads if pg.enabled() else erasure_exports.export_memory
    rows = await read(
        org,
        scope_type,
        scope_value,
        include_tombstoned=include_tombstoned,
        limit=limit + 1,
        shown=shown,
    )
    return _page(rows, limit)


_MEMORY_SUBJECT = ("memory_key", "memory_id", "version")
# Conversation rows carry no label; their text decides, as for raw evidence.
_CONVERSATION_TEXT = ("content", "reasoning", "metadata")
_CONVERSATION_SUBJECT = ("agent", "thread_id", "msg_id")
_THREAD_TEXT = ("title", "metadata")
_THREAD_SUBJECT = ("agent", "thread_id")
_HELD_SUBJECT = ("memory_key", "held_id")


async def _audit_high_rows(
    org: str, rows: list[dict[str, object]], subject: tuple[str, ...] = _MEMORY_SUBJECT
) -> None:
    """The export serves high rows on purpose; each one it serves is audited as a key read is."""
    by_ns: dict[str, list[dict[str, object]]] = {}
    for r in rows:
        if r.get("sensitivity") == "high":
            by_ns.setdefault(str(r["namespace"]), []).append({k: r[k] for k in subject})
    for ns, subjects in by_ns.items():
        await audit.emit_many(
            "memory.sensitive_read",
            org=org,
            namespace=ns,
            actor=writer_actor("-"),
            subjects=subjects,
        )


async def _export_knowledge(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    """The chunks of one namespace, or every chunk one user wrote."""
    # person-only: an erasure export returns the stored text whole
    rows = await erasure_exports.export_knowledge(
        org, scope_type, scope_value, limit=limit + 1, shown=shown
    )
    return _page(rows, limit)


def _label_high(rows: list[dict[str, object]], fields: tuple[str, ...]) -> None:
    """Set `sensitivity` to 'high' on each row whose text reads as high, as a
    labelled memory row carries it, so the export audits it the same way."""
    for r in rows:
        r["sensitivity"] = "high" if any(reads_high(str(r[f])) for f in fields) else ""


def _label_held_high(rows: list[dict[str, object]]) -> None:
    """`_label_high` for held writes, whose request is an object: its text is its JSON, as
    a committed row's value is stored, so a secret in an object value reads as high."""
    for r in rows:
        text = json.dumps(r.get("request"), default=str, ensure_ascii=False)
        r["sensitivity"] = "high" if reads_high(text) else ""


async def _export_held_writes(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    """The writes the Postgres authority holds or held in scope; none under ClickHouse."""
    if not pg.enabled():
        return [], 0, False
    rows = await erasure_exports.export_held_writes(
        org, scope_type, scope_value, limit=limit + 1, shown=shown
    )
    return _page(rows, limit)


async def _export_agent_events(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    rows = await erasure_exports.export_agent_events(
        org, scope_type, scope_value, limit=limit + 1, shown=shown
    )
    return _page(rows, limit)


async def _export_audit_log(
    org: str, scope_type: str, scope_value: str, *, limit: int, shown: erasure_exports.Shown
) -> tuple[list[dict[str, object]], int, bool]:
    """Audit rows about this subject. namespace scope filters by tag; user_id
    scope filters by substring over the JSON `subject` blob (no native user_id
    column) — coarse but adequate for an export."""
    if scope_type == "namespace":
        rows = await erasure_exports.export_audit_namespace(
            org, scope_value, limit=limit + 1, shown=shown
        )
    else:
        rows = await erasure_exports.export_audit_by_subject_substring(
            org, scope_value, limit=limit + 1, shown=shown
        )
    # An erasure failure an older build wrote with the driver's text is cut here too, a
    # copy rule run's source counts go only to a caller who reads that source, and a
    # repository group's members only to one `code.repos` lists them to.
    events = [(str(r.get("event_type")), str(r.get("subject"))) for r in rows]
    readable = await readable_sources(org, events, op="erasure.export")
    listed = await listed_members(org, events)
    rows = [
        {
            **r,
            "subject": caller_audit_subject(
                event, subject, readable_sources=readable, listed_members=listed
            ),
        }
        for r, (event, subject) in zip(rows, events, strict=True)
    ]
    return _page(rows, limit)


async def handle_erasure_export(input: ErasureExportInput) -> ErasureExportOutput:
    now = datetime.now(UTC).replace(tzinfo=None)
    # The export reads every scope but a user id as one namespace's name.
    if input.scope_type != "user_id" and is_reserved_name(input.scope_value):
        raise AuthInsufficientError(f"{RESERVED_REFUSED}: no export names one")

    # The input carries no `namespace`, so the transport bound an org-only check. A
    # namespace export is authorized against the namespace itself (a restricted one needs
    # the two-factor ADMIN check); a subject export spans every namespace of the org and
    # needs the org-wide view, less the restricted namespaces and the collections this
    # caller may not read (an org admin may erase what it may not read).
    auth = auth_context.current_auth()
    hidden: set[str] = set()
    # The collections the export may show; None: every one (no auth, a platform admin).
    readable_collections: set[str] | None = None
    if auth is not None:
        if input.scope_type == "namespace":
            try:
                await authz.check_authorized(
                    auth, Role.ADMIN, org=input.org, namespace=input.scope_value
                )
            except PermissionError as e:
                raise AuthInsufficientError(str(e)) from e
        else:
            if not authz.org_wide_admin(auth, input.org):
                raise AuthInsufficientError(
                    authz.unwielded_note(
                        f"erasure.export scope_type={input.scope_type!r} requires org admin",
                        authz.wielding_admits(auth),
                        auth,
                    )
                )
            hidden = set(await auth_context.restricted_namespaces_hidden_from(input.org))
            if "*" in hidden:
                raise AuthInsufficientError(
                    f"cannot export {input.org}: namespace classification unavailable"
                )
            if not authz.is_platform_admin(auth):
                readable_collections = set(await sharing.readable(auth, input.org))
                if input.scope_type == "user_id":
                    # The subject's own collection is theirs to have exported.
                    readable_collections.add(personal_name(input.org, "user:" + input.scope_value))

    # Applied in each read, before its LIMIT: a hidden row never takes the
    # place of one the caller may see.
    shown = erasure_exports.Shown(
        hidden=tuple(sorted(hidden)),
        collections=None if readable_collections is None else tuple(sorted(readable_collections)),
    )
    mem_rows, mem_count, mem_trunc = await _export_memory(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit,
        shown=shown,
    )
    know_rows, know_count, know_trunc = await _export_knowledge(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    turns, conv_trunc = await erasure_exports.export_conversations(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit,
        max_bytes=settings.erasure_export_conversation_max_bytes,
        as_of=now,
        shown=shown,
    )
    # The read is already capped at `section_limit` and says whether it cut rows.
    conv_rows = [_serialize_row(r) for r in turns]
    conv_count = len(conv_rows)
    # Under Postgres the thread heads: ClickHouse holds their projection.
    read_threads = (
        erasure_exports.export_conversation_thread_heads
        if pg.enabled()
        else erasure_exports.export_conversation_threads
    )
    threads = await read_threads(
        input.org,
        input.scope_type,
        input.scope_value,
        include_tombstoned=input.include_tombstoned,
        limit=input.section_limit + 1,
        shown=shown,
    )
    thread_rows, thread_count, thread_trunc = _page(threads, input.section_limit)
    # A turn can be megabytes long, so the check runs off the event loop.
    await asyncio.to_thread(_label_high, conv_rows, _CONVERSATION_TEXT)
    await asyncio.to_thread(_label_high, thread_rows, _THREAD_TEXT)
    evt_rows, evt_count, evt_trunc = await _export_agent_events(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    held_rows, held_count, held_trunc = await _export_held_writes(
        input.org, input.scope_type, input.scope_value, limit=input.section_limit, shown=shown
    )
    await asyncio.to_thread(_label_held_high, held_rows)
    aud_rows, aud_count, aud_trunc = await _export_audit_log(
        input.org,
        input.scope_type,
        input.scope_value,
        limit=input.section_limit,
        shown=shown,
    )
    await _audit_high_rows(input.org, mem_rows)
    await _audit_high_rows(input.org, conv_rows, _CONVERSATION_SUBJECT)
    await _audit_high_rows(input.org, thread_rows, _THREAD_SUBJECT)
    await _audit_high_rows(input.org, held_rows, _HELD_SUBJECT)

    counts = {
        "memory": mem_count,
        "knowledge": know_count,
        "conversations": conv_count,
        "conversation_threads": thread_count,
        "agent_events": evt_count,
        "audit_log": aud_count,
        "held_writes": held_count,
    }
    await audit.emit(
        event_type="erasure.exported",
        org=input.org,
        namespace=audit_namespace(input.scope_type, input.scope_value),
        actor=writer_actor(input.requester) or "-",
        subject={
            "scope_type": input.scope_type,
            "scope_value": input.scope_value,
            "requester": input.requester,
            "counts": counts,
        },
        request_id=str(uuid.uuid4()),
    )

    return ErasureExportOutput(
        exported_at=now,
        org=input.org,
        scope_type=input.scope_type,
        scope_value=input.scope_value,
        requester=input.requester,
        counts=counts,
        memory=ErasureExportSection(rows=mem_rows, count=mem_count, truncated=mem_trunc),
        knowledge=ErasureExportSection(rows=know_rows, count=know_count, truncated=know_trunc),
        conversations=ErasureExportSection(rows=conv_rows, count=conv_count, truncated=conv_trunc),
        conversation_threads=ErasureExportSection(
            rows=thread_rows, count=thread_count, truncated=thread_trunc
        ),
        agent_events=ErasureExportSection(rows=evt_rows, count=evt_count, truncated=evt_trunc),
        audit_log=ErasureExportSection(rows=aud_rows, count=aud_count, truncated=aud_trunc),
        held_writes=ErasureExportSection(rows=held_rows, count=held_count, truncated=held_trunc),
    )


async def _authorize_status_read(row: RequestStatusRow) -> bool:
    """Whether the current principal may read this saga's status.

    The op is addressed by erasure_id alone — no org in the body for the
    transport authz to scope — so the saga row itself is the authority.
    Namespace-scoped sagas require the token to cover (org, scope_value),
    grant fallback included. A user_id saga's status names the erased user,
    and its id reaches every memory webhook of the org that takes
    `memory.erased`, so it needs the org-wide view that requesting one needs,
    held by a token of the saga's org. A session saga names a namespace, a
    session and who deleted it: its requester reads it while they may read the
    namespace, and so does an admin of the namespace. Other scopes need flat
    membership of the saga's org. False on refusal, so the caller answers found=False
    exactly as for an unknown id — a 403 would confirm the id exists and name
    its org. With auth disabled (LOOM_AUTH_REQUIRED=false) a namespace or a session
    saga goes through the same row check, which admits a call with no principal and
    notes the saga's namespace, so that namespace's history rules judge the read; any
    other saga is True, but one whose scope names mirrors and code stores only, which
    only a platform admin's token reads.
    """
    auth = auth_context.current_auth()
    if only_reserved(str(row["scope_type"]), str(row["scope_value"])):
        return authz.is_platform_admin(auth)
    row_org = str(row["org"])
    if str(row["scope_type"]) == "namespace":
        namespace = str(row["scope_value"])
        # An org admin may erase a collection its grants do not open (a deleted
        # one's documents go no other way), so it sees that erasure's status.
        if (
            auth is not None
            and sharing.is_collection(namespace)
            and authz.org_wide_admin(auth, row_org)
        ):
            return True
        return await authz.row_in_scope(row_org, namespace, Role.VIEWER, files_row=True)
    if str(row["scope_type"]) == "session":
        namespace = parse_session_scope(str(row["scope_value"])).namespace
        # With no principal the row check admits at either role: the viewer's is asked.
        if auth is None or str(row["requester"]) == session_owner():
            return await authz.row_in_scope(row_org, namespace, Role.VIEWER, files_row=True)
        return await authz.row_in_scope(row_org, namespace, Role.ADMIN, files_row=True)
    if auth is None:
        return True
    if str(row["scope_type"]) == "speaker":
        try:
            namespaces: list[str] | None = sorted(
                parse_speaker_scope(str(row["scope_value"])).namespaces
            )
        except ValueError:
            namespaces = None
        return await saga_visible(auth, row_org, namespaces)
    if str(row["scope_type"]) == "user_id":
        return auth.org in ("*", row_org) and authz.org_wide_admin(auth, row_org)
    # A namespace list spans namespaces, and a scoped token's authority is its
    # namespaces — org membership is a flat token's gate, never a scoped one's.
    return auth.org in ("*", row_org) and not auth.has_ns_roles()


async def handle_erasure_status(input: ErasureStatusInput) -> ErasureStatusOutput:
    row = await erasure_ledger.fetch_request_status(input.erasure_id)
    if row is None:
        return ErasureStatusOutput(found=False, erasure_id=input.erasure_id)
    if not await _authorize_status_read(row):
        return ErasureStatusOutput(found=False, erasure_id=input.erasure_id)
    await gate_row("erasure.status")
    auth = auth_context.current_auth()
    out = ErasureStatusOutput(
        found=True,
        erasure_id=str(row["id"]),
        org=row["org"],
        scope_type=row["scope_type"],
        scope_value=_scope_for_reader(auth, str(row["scope_type"]), str(row["scope_value"])),
        requester=row["requester"],
        status=cast("ErasureStatus", row["status"]),
        current_step=int(row["current_step"]),
        requested_at=row["requested_at"],
        completed_at=row["completed_at"],
        # A build from before the upgrade stored the driver's text; it is cut here.
        failure_reason=shown_reason(str(row["failure_reason"] or "")) or None,
        residue_count=int(row.get("residue_count") or 0),
        residue=_parse_counts(row.get("residue")) or {},
        verified_at=row.get("verified_at"),
        census=_parse_counts(row.get("census")),
        storage_clear_at=row.get("storage_clear_at"),
        purge=not may_have_tombstoned(row, completed=row["status"] == "completed"),
        reference=str(row.get("reference") or ""),
    )
    if str(row["scope_type"]) == "speaker":
        _set_speaker_counts(out, _detail_counts(str(row.get("detail") or "")))
    if str(row["scope_type"]) == "user_id":
        out.sources_without_reader, out.sources_without_reader_truncated = await _sources_left(
            str(row["org"])
        )
    # `codes_only` keeps the sources: they are the organization's present collections,
    # name no mirror or code store, and are no part of the receipt.
    if row.get("mirror_marked") and not authz.is_platform_admin(auth):
        return ErasureStatusOutput.model_validate(codes_only(out.model_dump()))
    fields = (
        await _hold_fields(
            str(row["org"]), [(out.erasure_id, str(row["scope_type"]), str(row["scope_value"]))]
        )
    ).get(out.erasure_id)
    if fields is not None:
        _set_hold_fields(out, fields)
    return out


async def _hold_fields(
    org: str, erasures: list[tuple[str, str, str]]
) -> dict[str, hold_waits.HoldFields]:
    """The legal-hold fields of the erasures for the caller; none, noted in `degraded`,
    when they cannot be read: a status read never fails on holds."""
    erasures = [
        e for e in erasures if e[1] in ("user_id", "namespace", "namespace_list", "speaker")
    ]
    if not erasures:
        return {}
    try:
        return await hold_waits.hold_fields(org, erasures)
    except Exception as e:  # noqa: BLE001 — a status read never fails on holds
        log.warning("erasure hold fields unread: %s", type(e).__name__)
        degradations.partial("erasure.status", "hold_fields_unread", e)
        return {}


def _set_hold_fields(
    out: ErasureStatusOutput | ErasureListRow, fields: hold_waits.HoldFields
) -> None:
    out.held_skipped = fields.held_skipped
    out.waiting_on_holds = (
        None
        if fields.waiting_on_holds is None
        else [WaitingOnHold(**w) for w in fields.waiting_on_holds]
    )
    out.holds_partial = fields.holds_partial


async def _sources_left(org: str) -> tuple[list[SourceWithoutReader] | None, bool]:
    """The organization's sources in collections no one reads now, and whether more exist
    than are listed; `(None, False)` when a read failed: never a partial list or "none"."""
    try:
        sources, truncated = await sources_without_reader(org)
    except Exception as e:  # noqa: BLE001 — the status answers without the list
        log.warning("erasure.status: sources without a reader unread (%s)", type(e).__name__)
        degradations.partial("erasure.status", "sources_without_reader_unread")
        return None, False
    listed = [SourceWithoutReader(namespace=ns, name=name, kind=kind) for ns, name, kind in sources]
    return listed, truncated


_SPEAKER_COUNTS = (
    "documents_rewritten",
    "turns_removed",
    "titles_rewritten",
    "titles_kept",
    "decisions_purged",
    "decisions_outside_scope",
    "found_after_preview",
    "name_only_not_erased",
    "deleted_documents_purged",
)


def _detail_counts(detail: str) -> dict[str, int]:
    """The counts a speaker saga's `detail` holds; {} for none."""
    try:
        counts = json.loads(detail).get("counts") if detail else None
    except (ValueError, AttributeError):
        return {}
    return {str(k): int(v) for k, v in counts.items()} if isinstance(counts, dict) else {}


def _set_speaker_counts(
    out: ErasureStatusOutput | ErasureListRow, counts: Mapping[str, int]
) -> None:
    for key in _SPEAKER_COUNTS:
        if hasattr(out, key):
            setattr(out, key, int(counts.get(key, 0)))


def _parse_counts(raw: str | None) -> dict[str, int] | None:
    """A ledger column of per-table counts; None when it is empty or does not parse."""
    try:
        data = json.loads(raw) if raw else None
    except (TypeError, ValueError):
        return None
    return {str(k): int(v) for k, v in data.items()} if isinstance(data, dict) else None


_SPEAKER_NS = "JSONExtract(scope_value, 'namespaces', 'Array(String)')"
# The most namespaces a caller's speaker-saga admin test reads, 16 grants at a time.
_ADMIN_NAMESPACES_MAX = 2000  # not a setting: bounds the grant checks of one read


async def _admin_namespaces(org: str) -> list[str]:
    """The member namespaces the caller administers, the first _ADMIN_NAMESPACES_MAX."""
    names = (await auth_context.rollup_member_namespaces(org))[:_ADMIN_NAMESPACES_MAX]
    out: list[str] = []
    for i in range(0, len(names), 16):
        part = names[i : i + 16]
        held = await asyncio.gather(*(authz.row_in_scope(org, ns, Role.ADMIN) for ns in part))
        out += [ns for ns, ok in zip(part, held, strict=True) if ok]
    return out


async def _speaker_view(
    auth: AuthInfo, org: str, hidden: list[str], params: dict[str, object]
) -> str:
    """The set form of `speaker_authz.saga_visible`'s view test: no speaker saga naming a
    restricted namespace hidden from the caller, or a collection it may not read."""
    named, bound = has_one_of(_SPEAKER_NS, hidden, "sp_hidden")
    where = f" AND NOT (scope_type = 'speaker' AND {named})"
    params.update(bound)
    if not authz.is_platform_admin(auth):
        where += (
            f" AND NOT (scope_type = 'speaker' AND arrayExists(n -> startsWith(n, "
            f"{{sp_col_prefix:String}}) AND NOT has({{sp_col_readable:Array(String)}}, n), "
            f"{_SPEAKER_NS}))"
        )
        params["sp_col_prefix"] = COLLECTION_PREFIX
        params["sp_col_readable"] = await sharing.readable(auth, org)
    return where


async def _list_scope(org: str) -> tuple[str, dict[str, Any]] | None:
    """The erasure.list rows the caller may see, as (WHERE fragment, params); None = none.

    The org-wide view (every scope type, user_id sagas included) is erasure.request's.
    Even that view leaves out the restricted namespaces the caller holds no grant +
    claim for, session sagas in them included. A namespace-wildcard flat token sees
    every namespace's sagas under the same restricted rule; everyone else sees the
    namespace sagas of the namespaces it may read (restricted ones only with the grant).
    Outside the org-wide view a caller sees only its own session sagas
    (`session_owner`), in namespaces it may see. Only a platform admin sees a saga
    whose scope names mirrors and code stores only. A speaker saga is listed exactly when
    `speaker_authz.saga_visible` serves it: to an org-wide admin or an admin of one of its
    namespaces, whose view reaches all of them."""
    auth = auth_context.current_auth()
    if auth is None:
        return erasure_ledger.NOT_ONLY_RESERVED, {}
    me = session_owner()
    admin_view = authz.org_wide_admin(auth, org)
    if admin_view or _flat_wildcard(auth):
        hidden = await auth_context.restricted_namespaces_hidden_from(org)
        if hidden == ["*"]:
            return None
        params: dict[str, object] = {}
        where = "" if authz.is_platform_admin(auth) else erasure_ledger.NOT_ONLY_RESERVED
        if not admin_view:
            # Namespace sagas and the caller's own session sagas, and with the admin role
            # (which every namespace grants such a token) speaker sagas whose scope names
            # namespaces: one that does not parse is an org-wide admin's to read. A
            # collection's erasures show only to whom the collection shows, and to an org
            # admin, who may request them.
            speaker = (
                f" OR (scope_type = 'speaker' AND notEmpty({_SPEAKER_NS}))"
                if auth.has_role(Role.ADMIN)
                else ""
            )
            where += (
                " AND (scope_type = 'namespace'"
                f" OR (scope_type = 'session' AND requester = {{me:String}}){speaker})"
                " AND (scope_type != 'namespace'"
                " OR NOT startsWith(scope_value, {col_prefix:String})"
                " OR scope_value IN {col_readable:Array(String)})"
            )
            params["me"] = me
            params["col_prefix"] = COLLECTION_PREFIX
            params["col_readable"] = await sharing.readable(auth, org)
        if hidden:
            # Both terms read the one set of parameters.
            named, bound = one_of("scope_value", hidden, "hidden")
            in_session, _ = one_of("JSONExtractString(scope_value, 'namespace')", hidden, "hidden")
            where += (
                f" AND NOT ((scope_type = 'namespace' AND {named})"
                f" OR (scope_type = 'session' AND {in_session}))"
            )
            params.update(bound)
        where += await _speaker_view(auth, org, hidden, params)
        return where, params
    ns_list = await auth_context.rollup_member_namespaces(org)
    if not ns_list:
        return None
    hidden = await auth_context.restricted_namespaces_hidden_from(org)
    params = {"nslist": ns_list, "me": me}
    speaker = ""
    if hidden != ["*"]:
        speaker = (
            f" OR (scope_type = 'speaker' AND hasAny({_SPEAKER_NS}, {{admin_ns:Array(String)}}))"
        )
        params["admin_ns"] = await _admin_namespaces(org)
    where = (
        " AND ((scope_type = 'namespace' AND scope_value IN {nslist:Array(String)})"
        " OR (scope_type = 'session' AND requester = {me:String}"
        f" AND JSONExtractString(scope_value, 'namespace') IN {{nslist:Array(String)}}){speaker})"
    )
    if speaker:
        where += await _speaker_view(auth, org, hidden, params)
    return where, params


def _person_where(org: str, email: str, org_admin: bool, params: dict[str, Any]) -> str:
    """The rows of one person's erasures: speaker sagas whose stored scope holds the
    email's hash, and (for an org-wide admin) user sagas of that user id."""
    try:
        params["person"] = person_hash(org, "email", email)
    except ValueError:
        params["person"] = ""
    params["person_email"] = email.strip().lower()
    params["org_admin"] = org_admin
    return (
        " AND ((scope_type = 'speaker' AND has(JSONExtract(scope_value, 'identifiers', 'emails',"
        " 'Array(String)'), {person:String}))"
        " OR (scope_type = 'user_id' AND lowerUTF8(scope_value) = {person_email:String}"
        " AND {org_admin:Bool}))"
    )


def _flat_wildcard(auth: AuthInfo) -> bool:
    """A flat token whose namespaces are `*`: it reaches every namespace with its roles."""
    return not auth.has_ns_roles() and "*" in (auth.namespaces or ())


async def _administers_any(auth: AuthInfo | None, org: str, params: Mapping[str, Any]) -> bool:
    """Whether the caller is admin anywhere in `org`; `params` are `_list_scope`'s, whose
    admin namespaces are not read twice."""
    if auth is None or authz.org_wide_admin(auth, org):
        return True
    if _flat_wildcard(auth):
        return auth.has_role(Role.ADMIN)
    if "admin_ns" in params:
        return bool(params["admin_ns"])
    return bool(await _admin_namespaces(org))


def _person_key(input: ErasureListInput) -> str:
    """What binds a list cursor to its `person_email`: the email's hash, '' for none."""
    if not input.person_email:
        return ""
    try:
        return person_hash(input.org, "email", input.person_email)
    except ValueError:
        return "-"  # a blank email lists nothing, and its cursor fits no other list


def _shown_scope_of_row(auth: AuthInfo | None, r: Mapping[str, Any]) -> str:
    if str(r["scope_type"]) == "speaker":
        return speaker_summary_of(
            list(r.get("speaker_namespaces") or []),
            int(r.get("n_emails") or 0),
            int(r.get("n_slack") or 0),
            int(r.get("n_names") or 0),
        )
    return _scope_for_reader(auth, str(r["scope_type"]), str(r["scope_value"]))


async def handle_erasure_list(input: ErasureListInput) -> ErasureListOutput:
    """Audit-shaped roll-up of the org's erasures the caller may see: the
    org-wide view for an org admin, the namespace sagas of the caller's own
    namespaces otherwise."""
    # A person's list binds the email's hash too; a list without one keeps the scope a
    # build before `person_email` issued its cursors under.
    person = _person_key(input)
    cursor_scope = ("erasure.list", input.org, input.status or "", *([person] if person else []))
    after = decode_bound_cursor(input.cursor, cursor_scope) if input.cursor else None
    scope = await _list_scope(input.org)
    if scope is None:
        return ErasureListOutput(rows=[])
    auth = auth_context.current_auth()
    where, params = scope[0], dict(scope[1])
    if input.person_email:
        if not await _administers_any(auth, input.org, params):
            return ErasureListOutput(rows=[])
        org_admin = auth is None or authz.org_wide_admin(auth, input.org)
        where += _person_where(input.org, input.person_email, org_admin, params)
    read = await erasure_ledger.list_requests(
        input.org,
        status=input.status or None,
        limit=input.limit + 1,
        scope_where=where,
        scope_params=params,
        after=after,
    )
    rows = read[: input.limit]
    next_cursor = None
    if len(read) > input.limit:
        next_cursor = encode_bound_cursor(
            cursor_scope, rows[-1]["requested_at"], str(rows[-1]["id"])
        )
    if not authz.is_platform_admin(auth):
        rows = [codes_only(r) if r.get("mirror_marked") else r for r in rows]
    # One read of the page's wait rows; a withheld mirror receipt carries no hold field.
    fields = await _hold_fields(
        input.org,
        [
            (str(r["id"]), str(r["scope_type"]), str(r["scope_value"]))
            for r in rows
            if not (r.get("mirror_marked") and not authz.is_platform_admin(auth))
        ],
    )
    out = ErasureListOutput(
        rows=[
            ErasureListRow(
                erasure_id=str(r["id"]),
                scope_type=str(r["scope_type"]),
                scope_value=_shown_scope_of_row(auth, r),
                requester=str(r["requester"]),
                reference=str(r.get("reference") or ""),
                status=cast("ErasureStatus", r["status"]),
                requested_at=r["requested_at"],
                completed_at=r["completed_at"],
                failure_reason=shown_reason(str(r.get("failure_reason") or "")),
                steps_completed_count=int(r.get("steps_completed_count") or 0),
                reversals_count=int(r.get("reversals_count") or 0),
                residue_count=int(r.get("residue_count") or 0),
                verified_at=r.get("verified_at"),
            )
            for r in rows
        ],
        next_cursor=next_cursor,
        truncated=next_cursor is not None,
    )
    for row_out, r in zip(out.rows, rows, strict=True):
        if row_out.scope_type == "speaker":
            _set_speaker_counts(row_out, dict(r.get("speaker_counts") or {}))
        if (f := fields.get(row_out.erasure_id)) is not None:
            _set_hold_fields(row_out, f)
    return out
