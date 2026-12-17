"""HTTP/JSON transport — auto-generated from the operation registry.

Each request flow:
    1. Extract + verify bearer JWT if present (required when auth_required=True)
    2. Parse body, then draw the early rate charge (the token's org and credential
       buckets) and one of the org's in-flight slots, before any gate reads a store
    3. On a single-user server, for a call with no token, fill the install's
       identity (`gates.with_single_user_identity`); validate the body
       (Pydantic via op.input_model)
    4. Authz: role + namespace ACL check (if auth present + payload has identity),
       then the namespace rate tier, then the audit row and first-write registration
    5. Run handler
    6. Emit one row to loom.agent_events (success or failure)
    7. Return response with X-Request-Id / X-Schema-Version / Server-Timing

Error codes are listed in docs/reference/errors.md.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from dataclasses import dataclass, field
from typing import Any

from fastapi import APIRouter, FastAPI, HTTPException, Request, Response
from pydantic import ValidationError
from starlette.requests import ClientDisconnect

from server.auth.authz import ActedForRefused
from server.auth.bearer import missing_bearer, verify_bearer_header
from server.auth.fail_closed import answered_unverified
from server.auth.jwt import AuthInfo
from server.clients._http_errors import ConfigurationRefused, provider_refusal
from server.code.app.common import (
    schedule_code_trace_validation_failure,
)
from server.core import admission, idempotency, llm_free, ratelimit, request_work, tenant_slots
from server.core.errors import (
    AuthInsufficientError,
    IdentityIncompleteError,
    LoomServerError,
    RateLimitedError,
    UnknownBranchError,
    handler_failure_detail,
    unverified_class,
)
from server.core.naming import present
from server.identity.app.me_callers import route_operation
from server.memory.domain.request_repo import (
    set_request_branch,
    set_request_client,
    set_request_lineage,
    set_request_repo,
)
from server.observability import capture_consent, genai, invocation, otel
from server.observability.consumer import (
    bind_current_consumer,
    explicit_consumer,
    set_current_consumer,
)
from server.observability.ledger import (
    current_trace_id,
    emit_agent_event,
    required_call_exit,
    run_id_of,
    set_hint_context,
)
from server.observability.traffic_class import (
    bind_claimed_class,
    current_traffic_class,
    header_value,
    set_current_traffic_class,
)
from server.operations.base import Operation
from server.operations.capabilities import SCHEMA_VERSION
from server.operations.registry import ALL_OPERATIONS
from server.settings import settings
from server.transport import access_refusal as ar
from server.transport import gates
from server.transport._common import (
    bind_request,
    errors_more,
    ledger_arguments,
    ledger_identity,
    ledger_keeps_error_message,
    ledger_keeps_result_names,
    op_audit_actor,
    request_id_from,
    sli_columns,
    validation_errors,
    validation_note,
)
from server.transport.arg_check import header_value as arg_header_value
from server.transport.arg_check import named_argument_error, unencodable_identity
from server.transport.arg_check import response_body as arg_response_body
from server.transport.post_rows import post_handler_rows

SENTINEL = "-"

log = logging.getLogger("server.transport.http")


# An op model's nested models are referenced from the document's
# components/schemas: the `#/$defs/...` pointers Pydantic writes by default
# resolve against the document root, where there is no `$defs`, and ReDoc
# refuses the spec.
_REF_TEMPLATE = "#/components/schemas/{model}"


def _op_schema(model: type[Any], components: dict[str, Any]) -> dict[str, Any]:
    """`model`'s JSON Schema with its nested models moved into `components`."""
    schema: dict[str, Any] = model.model_json_schema(ref_template=_REF_TEMPLATE)
    for name, sub in schema.pop("$defs", {}).items():
        if components.setdefault(name, sub) != sub:
            raise RuntimeError(f"two op models named {name!r} have different schemas")
    return schema


def build_router(components: dict[str, Any] | None = None) -> APIRouter:
    """One POST route per op. The nested models its schemas reference are
    collected into `components` (the OpenAPI components/schemas)."""
    components = {} if components is None else components
    router = APIRouter()
    for op in ALL_OPERATIONS:
        router.add_api_route(
            op.http_path,
            _make_endpoint(op),
            methods=["POST"],
            name=op.name,
            summary=f"{op.name} — budget p99 {op.budget_p99_ms}ms",
            openapi_extra={
                "requestBody": {
                    "required": True,
                    "content": {
                        "application/json": {"schema": _op_schema(op.input_model, components)}
                    },
                },
                "responses": {
                    "200": {
                        "description": "Success",
                        "content": {
                            "application/json": {"schema": _op_schema(op.output_model, components)}
                        },
                    }
                },
            },
        )
    return router


async def _extract_auth(request: Request) -> AuthInfo | None:
    """Pull a bearer token from the Authorization header and verify it.

    Returns None if no token is present (allowed only when auth_required=False).
    Raises HTTPException(401) on present-but-invalid tokens, or on missing
    tokens when auth_required=True.
    """
    # Counts its own refusals; an end-user token is served here.
    auth = await verify_bearer_header(
        request.headers.get("Authorization"), acts_for_end_users=True, surface="op"
    )
    if auth is None:
        if settings.auth_actually_required():
            raise missing_bearer(surface="op")
        return None

    from server.auth.gateway import effective_auth

    try:
        return effective_auth(auth, request.headers.get("X-Loom-On-Behalf-Of") or "")
    except PermissionError as e:
        raise _refused_assertion(e) from e


def _refused_assertion(e: PermissionError) -> HTTPException:
    """403 for an `X-Loom-On-Behalf-Of` the bearer may not send, counted as an auth refusal."""
    from server.observability.metrics import record_auth_refusal

    record_auth_refusal(e, transport="http", surface="op")
    return HTTPException(status_code=403, detail={"code": "AUTH_INSUFFICIENT", "message": str(e)})


def _resolve_personal(
    op: Operation, call: _HttpCall, payload: Any, raw_body: dict[str, Any], auth: AuthInfo | None
) -> tuple[Any, dict[str, Any]]:
    """`namespace: "@me"` is the asserted end user's personal collection, which
    only the server names; any other caller is refused. The gate then
    authorizes it as any namespace."""
    from server.auth.gateway import personal_namespace
    from server.auth.sharing import PERSONAL_ALIAS
    from server.core.errors import ValidationError as RequestInvalid

    if getattr(payload, "namespace", None) != PERSONAL_ALIAS:
        return payload, raw_body
    org = getattr(payload, "org", None) or (auth.org if auth is not None else "")
    try:
        namespace = personal_namespace(auth, org, PERSONAL_ALIAS)
    except ValueError as e:
        raise _refuse(
            op, call, 400, error_code="VALIDATION_FAILED", e=RequestInvalid(str(e))
        ) from e
    return payload.model_copy(update={"namespace": namespace}), {**raw_body, "namespace": namespace}


def server_timing_header(elapsed_ms: int, handler_ms: int | None = None) -> str:
    """`Server-Timing` for this request: `app` is its time from the outermost ASGI layer;
    `handler` the handler's own part of it; `provider` its waits on model providers, which
    its budget leaves out of `app`; `ch` is the ClickHouse time the work bag summed from
    every statement's summary, with the statement count and bytes read in its description;
    `pg` is the time of the statements on pooled Postgres connections, with their count.
    Absent bag → `app` (and `handler`) alone. Never raises."""
    parts = [f"app;dur={int(elapsed_ms)}"]
    if handler_ms is not None:
        parts.append(f"handler;dur={int(handler_ms)}")
    try:
        from server.core.request_work import current

        bag = current()
        if bag is not None and bag.provider_wait_ms:
            parts.append(f"provider;dur={bag.provider_wait_ms:.1f}")
        if bag is not None and bag.ch_statements:
            mb = bag.ch_read_bytes / 1e6
            size = f"{mb:.1f} MB" if mb >= 1 else f"{bag.ch_read_bytes / 1e3:.0f} kB"
            n = bag.ch_statements
            plural = "s" if n != 1 else ""
            parts.append(f'ch;dur={bag.ch_elapsed_ms:.1f};desc="{n} statement{plural}, {size}"')
        if bag is not None and bag.pg_statements:
            n = bag.pg_statements
            plural = "s" if n != 1 else ""
            parts.append(f'pg;dur={bag.pg_elapsed_ms:.1f};desc="{n} statement{plural}"')
    except Exception:  # noqa: BLE001 — a header is never worth a failed response
        pass
    return ", ".join(parts)


def _stamp_timing(response: Response, elapsed_ms: int, handler_ms: int | None = None) -> None:
    """`Server-Timing` on a successful answer, which the browser's network
    panel renders and the SDKs read (`server_timing_header`)."""
    response.headers["Server-Timing"] = server_timing_header(elapsed_ms, handler_ms)


@dataclass(slots=True)
class _HttpCall:
    """What one request's phases hand each other: its id, the body as admitted
    (parsed, plus the single-user fill and the `@me` mapping), the verified
    token (None when anonymous) and, in `identity`, the org and namespace the gate
    resolved in `_authorize`. A row's agent, user and session are read from
    `ledger_identity` once the call is admitted."""

    request_id: str
    raw_body: dict[str, Any] = field(default_factory=dict)
    auth: AuthInfo | None = None
    identity: dict[str, str] = field(default_factory=dict)
    target: gates.Target | None = None
    # The early charge's answer (`_charge`), whose budget headers the namespace tier's
    # replace when tighter.
    early: ratelimit.CheckResult | None = None


def _begin_request(op: Operation, request: Request, response: Response) -> str:
    """Set the request id, the schema and trace headers, and the per-request
    context vars, before the body is read. Runs inside the call span, so
    `X-Trace-Id` names the call's trace. Returns the request id."""
    request_id = request_id_from(request.headers.get("X-Request-Id"))
    response.headers["X-Request-Id"] = request_id
    response.headers["X-Schema-Version"] = SCHEMA_VERSION
    # The call's trace id (Langfuse traceId, ClickStack TraceId), refusals included.
    trace_id = current_trace_id()  # never raises
    if trace_id:
        response.headers["X-Trace-Id"] = trace_id
    bind_request(op.name, request_id)

    # Fresh per-op cost accumulator so one op's spend doesn't leak into
    # another's tally; _emit_event drains it at op end.
    from server.transport._common import begin_request

    begin_request()  # + degradation notes and the work bag

    # The consumer column defaults to the token's subject
    # class; before the token is verified only the body's own value is
    # known. Reset per request so a worker-less process never carries
    # the previous request's value forward.
    set_current_consumer("")
    set_current_traffic_class("")
    return request_id


async def _parse_body(op: Operation, request: Request, request_id: str) -> Any:
    """The parsed JSON body, or a 400 (not JSON), ledgered with an empty body: it runs
    before the early rate charge, so it reads no store."""
    try:
        body = await request.body()
    except ClientDisconnect as e:
        # The caller closed the connection before the body arrived: the request was
        # never invalid, so its row says so; nobody is left to read the answer.
        _emit_event(op, request_id, {}, 0, success=False, error_code="CLIENT_DISCONNECTED", error=e)
        raise HTTPException(
            status_code=400,
            detail={
                "code": "CLIENT_DISCONNECTED",
                "message": "The client closed the connection before the body arrived",
            },
        ) from e
    # Its parsed size is reserved before it is parsed: 429 SERVER_BUSY or 413 when the
    # process cannot hold it.
    admission.reserve_json(body)
    try:
        parsed = json.loads(body)
    except Exception as e:
        _emit_event(op, request_id, {}, 0, success=False, error_code="VALIDATION_FAILED", error=e)
        raise HTTPException(
            status_code=400,
            detail={"code": "VALIDATION_FAILED", "message": "Body is not valid JSON"},
        ) from e
    return parsed


def _checked_body(op: Operation, request_id: str, parsed: Any) -> dict[str, Any]:
    """The parsed body as a JSON object: JSON that is not an object is the op's
    validation 422, an identity field UTF-8 cannot encode is a 422 that names the field,
    ledgered with an empty body before any gate after the early charge reads the identity,
    and a field removed from the wire is a named 422. A call whose unread argument names
    cannot all be listed is a 422 that names no key (`named_argument_error`), ledgered
    with an empty body by an op that retains no payload."""
    if not isinstance(parsed, dict):
        # Every op's input is an object, so the model refuses it; the ledger
        # and identity readers here and below read the body as a dict.
        _validate_payload(op, request_id, parsed)
    raw_body: dict[str, Any] = parsed

    unencodable = unencodable_identity(raw_body)
    if unencodable is not None:
        _emit_event(op, request_id, {}, 0, success=False, error_code=unencodable.code)
        raise HTTPException(status_code=422, detail=unencodable.to_detail())
    set_current_consumer(explicit_consumer(raw_body))
    # A write's misspelled argument is refused by name, not dropped.
    refused = named_argument_error(op, raw_body)
    if refused is not None:
        _emit_event(
            op,
            request_id,
            refused.ledger_body(raw_body),
            0,
            success=False,
            error_code=refused.error_detail()["code"],
        )
        raise HTTPException(status_code=422, detail=refused.error_detail())
    return raw_body


async def _idempotency_gate(
    op: Operation,
    request: Request,
    response: Response,
    call: _HttpCall,
    target: gates.Target,
    payload: Any,
) -> gates.Replay:
    """The replay decision (`gates.idempotency_check`) for the call's
    Idempotency-Key, rendered: a key reused with another body is a 409, one
    whose first request still runs a retryable 503; a stored answer replays
    with its headers."""
    request_id, raw_body = call.request_id, call.raw_body
    replay = await gates.idempotency_check(
        op,
        call.auth,
        target,
        request.headers.get("Idempotency-Key") or "",
        payload,
        transport="http",
    )
    if replay.conflict:
        # Each code a literal: the errors reference finds the codes the server answers by them.
        if replay.in_progress:
            _emit_event(
                op, request_id, raw_body, 0, success=False, error_code="IDEMPOTENT_IN_PROGRESS"
            )
            # A 503, so every client that retries 5xx after Retry-After
            # gets the stored answer.
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "IDEMPOTENT_IN_PROGRESS",
                    "message": gates.IN_PROGRESS_MESSAGE,
                    "in_progress": True,
                },
                headers={"Retry-After": "1"},
            )
        _emit_event(op, request_id, raw_body, 0, success=False, error_code="IDEMPOTENT_CONFLICT")
        raise HTTPException(
            status_code=409,
            detail={
                "code": "IDEMPOTENT_CONFLICT",
                "message": "Idempotency-Key reused with different body",
            },
        )
    if replay.hit is not None:
        for hk, hv in replay.hit.headers.items():
            response.headers[hk] = hv
        response.headers["X-Idempotent-Replay"] = "true"
        # Timed from the request's start, as a handler's run is.
        elapsed_ms = request_work.ms_since(request_work.request_began())
        request_work.mark_replayed()  # no handler ran: the usage meter bills it once
        _emit_event(op, request_id, raw_body, elapsed_ms, success=True, error_code="")
    return replay


def _validate_payload(op: Operation, request_id: str, raw_body: Any) -> Any:
    """The body as the op's input model, or a 422 naming the failing field. The refusal
    is recorded, and traced, under the identity its ledger row takes (`ledger_identity`):
    one naming an org the token may not act in is in the token's org."""
    try:
        payload = op.input_model.model_validate(raw_body)
    except ValidationError as e:
        # The row names the failing field, and a code.*
        # request leaves a trace row with error_code / error_text.
        errors = validation_errors(e)
        body = raw_body if isinstance(raw_body, dict) else {}
        _emit_event(
            op,
            request_id,
            body,
            0,
            success=False,
            error_code="VALIDATION_FAILED",
            error=validation_note(errors),
        )
        schedule_code_trace_validation_failure(
            op.name,
            ledger_arguments(op.name, body, failed=True),
            errors,
            ledger_identity(op.name, body, failed=True),
        )
        left_out = errors_more(e, errors)
        raise HTTPException(
            status_code=422,
            detail={
                "code": "VALIDATION_FAILED",
                "message": "Input validation failed",
                "errors": errors,
                **({"errors_more": left_out} if left_out else {}),
            },
        ) from e
    return payload


async def _resolve_branch_name(
    op: Operation, call: _HttpCall, args: dict[str, Any]
) -> dict[str, Any]:
    """The body with a `<repository>@<branch>` namespace resolved
    (`gates.with_branch_name`), as `_resolve_personal` resolves `@me`: the request
    identity, the ledger rows and the gates after validation read the namespace the
    call runs on. A branch the caller cannot read is a 404 UNKNOWN_BRANCH naming those
    it can; a read check that could not run is the gate's 403 for a failed check."""
    try:
        return await gates.with_branch_name(op, args, call.auth)
    except UnknownBranchError as e:
        raise _refuse(op, call, e.status_code, error_code=e.code, e=e, detail=e.extra) from e
    except ActedForRefused as e:  # a refused subject, answered as `_authorize` answers it
        raise _refuse(op, call, 403, error_code=gates.ROLE_REFUSAL_CODE, e=e) from e
    except PermissionError as e:
        # Refused as `_authorize` refuses a code index whose check could not run: the
        # server's failure, worth a retry, never a branch that is not there.
        why = ar.reason_fields(str(args.get("namespace") or ""), unverified=True)
        raise _refuse(op, call, 403, error_code=gates.ROLE_REFUSAL_CODE, e=e, detail=why) from e
    except LoomServerError as e:
        # A read the check could not make past its cache (a 503): counted against the
        # server, then answered as raised.
        _emit_event(
            op, call.request_id, call.raw_body, 0, success=False, error_code=e.code, error=e
        )
        raise


def _refuse(
    op: Operation,
    call: _HttpCall,
    status: int,
    *,
    error_code: str,
    e: BaseException | None = None,
    **extra: Any,
) -> HTTPException:
    """Record a gate's refusal on the ledger and build its HTTP error."""
    _emit_event(
        op, call.request_id, call.raw_body, 0, success=False, error_code=error_code, error=e
    )
    detail: dict[str, Any] = {"code": error_code, "message": str(e) if e is not None else ""}
    detail.update(extra.pop("detail", {}))
    return HTTPException(status_code=status, detail=detail, **extra)


def _budget_headers(rl: ratelimit.CheckResult) -> dict[str, str]:
    """The X-RateLimit-* headers of a limiter answer; they help SDKs pace."""
    return {
        "X-RateLimit-Limit": str(int(rl.limit)),
        "X-RateLimit-Remaining": str(int(rl.remaining)),
        "X-RateLimit-Reset": str(max(1, int(rl.reset_s + 0.99))),
    }


def _charge(
    op: Operation, response: Response, call: _HttpCall, body: Any
) -> ratelimit.CallerCharge:
    """The early rate charge (`gates.charge_call`), from the token and the parsed body
    alone: a 429 when the org's or the credential's bucket is empty, ledgered with an
    empty body before session protection or any other gate reads a store."""
    charge = gates.charge_call(op.name, call.auth, body)
    call.early = rl = charge.result
    if rl is None:
        return charge
    headers = _budget_headers(rl)
    response.headers.update(headers)
    if charge.refused:
        wait = charge.retry_after_s
        raise _refuse(
            op,
            call,
            429,
            error_code="RATE_LIMITED",
            detail={"message": f"{op.name} rate limit exceeded", "retry_after_s": wait},
            headers={"Retry-After": str(wait), **headers},
        )
    return charge


def _hold_tenant_slot(
    op: Operation, call: _HttpCall, target: gates.Target | None, slots: ExitStack
) -> None:
    """One of the org's in-flight slots (`gates.tenant_slot`), held in `slots` until the
    call ends; a 429 when the org's share is all in use."""
    try:
        slots.enter_context(gates.tenant_slot(call.auth, target))
    except RateLimitedError as e:
        wait = int(e.extra.get("retry_after_s") or 1)
        raise _refuse(
            op,
            call,
            429,
            error_code=e.code,
            e=e,
            detail=e.to_detail(),
            headers={"Retry-After": str(wait)},
        ) from e


async def _authorize(
    op: Operation, response: Response, call: _HttpCall, payload: Any
) -> gates.Target:
    """The authorization target — the validated input's org and namespace,
    which the handler reads, as MCP authorizes them — then (for an
    authenticated request, fail closed) the role + namespace gate — 400
    IDENTITY_INCOMPLETE / 403 AUTH_INSUFFICIENT — then the traffic class. Fills the
    resolved org and namespace into `call.identity`, as the handler will default them."""
    auth, identity = call.auth, call.identity
    try:
        target = gates.authz_target(
            op,
            org=getattr(payload, "org", None),
            namespace=getattr(payload, "namespace", None),
            auth=auth,
        )
        identity["org"] = target.org or SENTINEL
        identity["namespace"] = target.register_namespace or SENTINEL
        await gates.authorize(op, auth, target, transport="http")
    except IdentityIncompleteError as e:
        # NOT a permissions failure — the request did not say which
        # namespace or org it is for. A code call's refusal lists the ones to name.
        raise _refuse(op, call, 400, error_code="IDENTITY_INCOMPLETE", e=e, detail=e.extra) from e
    except PermissionError as e:
        # A code/tracker index says why, as MCP's refusal does; a subject a trusted
        # caller may not act for is not an index's refusal.
        ns = target.namespace
        indexed = ar.is_plane_op(op.name) and not isinstance(e, ActedForRefused)
        unverified = bool(getattr(e, "unverified", False))
        why: dict[str, object] = (
            ar.reason_fields(ns, unverified=unverified)
            if ns and indexed
            else unverified_class(gates.ROLE_REFUSAL_CODE, unverified)
        )
        raise _refuse(op, call, 403, error_code=gates.ROLE_REFUSAL_CODE, e=e, detail=why) from e
    except LoomServerError as e:
        # A read the gate could not make past its cache (a 503): counted
        # against the server, then answered as raised.
        _emit_event(
            op, call.request_id, call.raw_body, 0, success=False, error_code=e.code, error=e
        )
        raise
    await gates.traffic_class(op, auth, target, call.raw_body)
    response.headers["X-Loom-Traffic-Class"] = header_value()
    return target


def _rate_limit(op: Operation, response: Response, call: _HttpCall, target: gates.Target) -> None:
    """The per-namespace and actor buckets (and the org's, when the early charge did not
    draw it), after authorization and before anything an admitted call leaves — a 429
    when one is empty. A request that names no namespace skips this tier; a limiter that
    fails admits the call (gates.rate_limit)."""
    rl = gates.rate_limit(op, call.auth, target, current_traffic_class())
    if rl is None:
        return
    # The headers show the bucket with the least room left: this tier's, or the early one's.
    early = call.early
    shown = rl
    if rl.allowed and early is not None and _fill(early) < _fill(rl):
        shown = early
    headers = {**_budget_headers(shown), "X-Loom-Traffic-Class": header_value()}
    response.headers.update(headers)
    if not rl.allowed:
        wait = gates.retry_after_s(rl)
        raise _refuse(
            op,
            call,
            429,
            error_code="RATE_LIMITED",
            detail={
                "message": gates.rate_limited_message(op, target),
                "retry_after_s": wait,
            },
            headers={"Retry-After": str(wait), **headers},
        )


def _fill(rl: ratelimit.CheckResult) -> float:
    return rl.remaining / max(rl.limit, 1)


async def _bind_context_and_policy(
    op: Operation, request: Request, call: _HttpCall, target: gates.Target, payload: Any
) -> Any:
    """The verified caller on `request.state` and the ambient run id,
    then the read scope, then the history policy gate (a structured 403 when
    it denies) on the scoped input. Returns the input the handler runs with."""
    request_id, raw_body, auth = call.request_id, call.raw_body, call.auth
    # For handlers that take Request; the ContextVar is bound at verification.
    request.state.auth = auth
    # The SDK's ambient run labels reads through a header rather than the
    # body's `run_id` (which would filter the read to the run's own rows).
    # Bound to this request's context; the ledger rows (agent_events,
    # memory_exposures) fall back to it.
    from server.observability.run_context import set_claimed_run, set_ledger_run

    set_ledger_run(request.headers.get("X-Loom-Run-Id") or "")
    # The same header is the run an op that takes its run from it resolves.
    set_claimed_run(request.headers.get("X-Loom-Run-Id") or "")
    # The coding-agent plugins name the checkout's repository and their client: a memory
    # the repository's instruction file already carries for that client is not served.
    set_request_repo(request.headers.get("X-Loom-Repo"))
    set_request_client(request.headers.get("X-Loom-Client"))
    # And their line of work: a memory scoped to a session or a branch is served on
    # the automatic surfaces only on that line.
    set_request_lineage(request.headers.get("X-Loom-Lineage"))
    set_request_branch(request.headers.get("X-Loom-Branch"))

    # Read scope first: a body naming another user than the token's pin is refused
    # before any rule is evaluated for that user, and the policy sees the pinned input.
    try:
        payload = gates.read_scope(op, auth, payload)
    except IdentityIncompleteError as e:
        raise _refuse(op, call, 400, error_code="IDENTITY_INCOMPLETE", e=e) from e
    except AuthInsufficientError as e:
        raise _refuse(op, call, 403, error_code=gates.ROLE_REFUSAL_CODE, e=e) from e
    # History policy: after the role check, before the
    # handler. No-op when LOOM_POLICY_MODE=off or no rule applies; in
    # shadow it only records; in enforce a denial is a structured 403
    # whose `errors` tell "denied by policy" from "could not evaluate".
    from server.identity.app.policy_gate import PolicyForbiddenError as _PolicyForbidden

    try:
        await gates.policy(op, target, payload, raw_body, request_id=request_id)
    except _PolicyForbidden as e:
        _emit_event(
            op,
            request_id,
            raw_body,
            0,
            success=False,
            error_code="POLICY_FORBIDDEN",
            error=e,
        )
        raise HTTPException(status_code=403, detail=e.to_detail()) from e
    return payload


def _stamp_admitted_tenant(op: Operation, call: _HttpCall) -> None:
    """Publish the admitted call's identity on the call span and the span it runs
    under, for every span and model call of the request: the tenant the gate
    authorized, and the agent, user and session of the call's op ledger row
    (`ledger_identity`). Runs once the read scope is bound, so a token pinned to a
    user is published as that user, whatever the body names."""
    request_id, auth, identity = call.request_id, call.auth, call.identity
    filed = ledger_identity(op.name, call.raw_body)
    # A ledger user that is unset (SENTINEL) is published as the token's subject, so
    # a federated token's traces carry the real user.
    effective_user_id = filed["user_id"]
    if (not effective_user_id or effective_user_id == SENTINEL) and auth is not None:
        effective_user_id = auth.subject
    # SENTINEL ("-") means the caller sent no session, and must not become a literal
    # session named "-".
    span_session_id: str | None = filed["session_id"]
    if not span_session_id or span_session_id == SENTINEL:
        span_session_id = None

    otel.set_loom_attributes(
        op_name=op.name,
        org=identity["org"],
        namespace=identity["namespace"],
        agent=filed["agent"],
        user_id=effective_user_id,
        request_id=request_id,
        session_id=span_session_id,
        capture_level="off",
    )


async def _grant_capture_level(op: Operation, call: _HttpCall) -> None:
    """Set the call's capture level to its namespace's consent. Runs after the
    replay gate, so a replay makes no consent lookup. An op that retains no
    payload keeps the stamped "off" level."""
    if op.retains_no_payload:
        return
    level = await capture_consent.resolve_or_off(call.identity["org"], call.identity["namespace"])
    genai.set_capture_level(level)


async def _call_handler(op: Operation, payload: Any, call: _HttpCall) -> Any:
    """The handler's result, with what its handler's own admission leaves
    (`gates.handled`); a provider's refused key or unknown model is raised as the
    PROVIDER_REFUSED it is answered as, as the MCP transport answers it
    (`gates.handler_refusal`)."""
    try:
        return await gates.handled(op, call.auth, call.target, payload, transport="http")
    except ConfigurationRefused as refused:
        raise provider_refusal(refused) from refused


async def _run_handler(op: Operation, payload: Any, call: _HttpCall) -> tuple[Any, int, int]:
    """The handler call, then the audit row of the restricted namespace the handler's own
    check admitted the caller on (`gates.handled`). A failure leaves its ledger row (which
    ticks the request metrics), and answers with its status: the handler's own
    HTTPException as raised, a LoomServerError as its code, anything else a
    500 INTERNAL_ERROR. Returns the result, the request's milliseconds from the
    outermost ASGI layer (what its budget and ledger row count) and the handler's."""
    request_id, raw_body, identity = call.request_id, call.raw_body, call.identity
    start = time.perf_counter()
    began = request_work.request_began()
    ratelimit.keep_charge()  # the handler runs: the early charge is spent
    try:
        with llm_free.serving(op):
            result = await _call_handler(op, payload, call)
    except HTTPException as he:
        elapsed_ms = request_work.ms_since(began)
        _emit_event(
            op,
            request_id,
            raw_body,
            elapsed_ms,
            success=False,
            error_code="HANDLER_HTTP_ERROR",
            # The row names the status and the detail's code, so a refused
            # request is not a mute row.
            error=_http_exception_note(he),
            answered=he,
        )
        detail = handler_failure_detail(he.detail, he.status_code, op.idempotent)
        raise HTTPException(he.status_code, detail=detail, headers=he.headers) from he
    except LoomServerError as le:
        le = await gates.handler_refusal(op, le, call.auth)
        elapsed_ms = request_work.ms_since(began)
        _emit_event(
            op,
            request_id,
            raw_body,
            elapsed_ms,
            success=False,
            error_code=le.code,
            # A LoomError row names its message too, so VALIDATION_FAILED /
            # HANDLER_HTTP_ERROR rows say what failed.
            error=le,
        )
        detail = handler_failure_detail(le.to_detail(), le.status_code, op.idempotent)
        raise HTTPException(status_code=le.status_code, detail=detail, headers=le.headers()) from le
    except Exception as e:
        elapsed_ms = request_work.ms_since(began)
        # Full traceback at ERROR — the response carries only the request
        # id, so without this a handler bug is undiagnosable from the logs.
        log.exception(
            "op.internal_error %s ns=%s request_id=%s: %s",
            op.name,
            identity["namespace"],
            request_id,
            e,
        )
        _emit_event(
            op,
            request_id,
            raw_body,
            elapsed_ms,
            success=False,
            error_code="INTERNAL_ERROR",
            error=e,
        )
        raise HTTPException(
            status_code=500,
            detail={
                "code": "INTERNAL_ERROR",
                # Never str(e): it carries ClickHouse / SQL text. The log above has it.
                "message": f"internal error; request_id={request_id}",
                "request_id": request_id,
            },
        ) from e
    return result, request_work.ms_since(began), request_work.ms_since(start)


async def _finish_success(
    op: Operation,
    call: _HttpCall,
    payload: Any,
    result: Any,
    elapsed_ms: int,
    idem: tuple[idempotency.Scope | None, str | None],
) -> Any:
    """After a successful handler: the ledger row (which ticks the request metrics), the
    retrieval-quality metrics, the op.ok log line, the response body (with
    its ignored_args) and the post-handler rows. Returns
    the response body."""
    request_id, raw_body, auth, identity = call.request_id, call.raw_body, call.auth, call.identity
    from server.observability import metrics as _metrics

    _emit_event(
        op,
        request_id,
        raw_body,
        elapsed_ms,
        success=True,
        error_code="",
        result=result,
    )
    # Retrieval-quality metrics. Duck-typed on the response, so every
    # search-shaped op is covered without a per-op branch here; a no-op for
    # everything else. Latency and error rate say nothing about whether
    # retrieval actually worked — this is what does. Inside the read's mark: an
    # LLM-free read queues no judge.
    with llm_free.serving(op):
        _metrics.record_search_quality(
            op.name,
            namespace=identity["namespace"],
            result=result,
            org=identity["org"],
            # The judge needs the query; nothing else here does.
            query=str(getattr(payload, "query", "") or ""),
        )
    # One INFO log per successful op, carrying the span's trace_id so the
    # log source correlates each line back to its trace.
    log.info(
        "op.ok %s ns=%s elapsed_ms=%d",
        op.name,
        identity["namespace"],
        elapsed_ms,
        extra={
            "loom.operation": op.name,
            "loom.org": identity["org"],
            "loom.namespace": identity["namespace"],
            "loom.elapsed_ms": elapsed_ms,
            "loom.request_id": request_id,
        },
    )

    response_body = arg_response_body(op, raw_body, result)  # + ignored_args

    # The budget-violation, audit and replay rows, in one concurrent round.
    await post_handler_rows(
        op,
        transport="http",
        request_id=request_id,
        org=identity["org"],
        namespace=identity["namespace"],
        # The ledger row's agent, read once the gate admitted the call.
        agent=ledger_identity(op.name, raw_body)["agent"],
        actor=op_audit_actor(auth),
        input_obj=payload,
        elapsed_ms=elapsed_ms,
        response_body=response_body,
        idem=idem,
        replay_headers={"X-Schema-Version": SCHEMA_VERSION},
    )
    return response_body


def _with_error_headers(
    endpoint: Callable[[Request, Response], Awaitable[Any]],
) -> Callable[[Request, Response], Awaitable[Any]]:
    async def respond(request: Request, response: Response) -> Any:
        try:
            return await endpoint(request, response)
        except (HTTPException, LoomServerError) as error:
            detail: Any
            if isinstance(error, HTTPException):
                status, detail, headers = error.status_code, error.detail, dict(error.headers or {})
            else:
                status, detail, headers = (
                    error.status_code,
                    error.to_detail(),
                    dict(error.headers() or {}),
                )
            # FastAPI replaces the injected response on errors. Copy only
            # diagnostic metadata, never body framing or cookies.
            for name in (
                "X-Request-Id",
                "X-Schema-Version",
                "X-Trace-Id",
                "X-RateLimit-Limit",
                "X-RateLimit-Remaining",
                "X-RateLimit-Reset",
            ):
                if value := response.headers.get(name):
                    headers[name] = value
            raise HTTPException(status, detail=detail, headers=headers) from error

    return respond


def _make_endpoint(op: Operation) -> Callable[[Request, Response], Awaitable[Any]]:
    async def endpoint(request: Request, response: Response) -> Any:
        # The phases run in this order and each refusal raises its own HTTP
        # error: token, body parse, early rate charge and the org's in-flight slot,
        # session protection, body checks, validation, authorization, namespace rate
        # tier, what an admitted call leaves, read scope and policy, idempotency replay,
        # then the handler. Nothing after a gate runs when it refuses; a replay is served
        # only to an admitted caller, and that of a call by a row's id only to one who
        # holds the op's role on the namespace it records.
        call = _HttpCall(request_id=_begin_request(op, request, response))
        request_id = call.request_id

        # The token first. A request the deployment would refuse as
        # anonymous 401s before its body is read: it leaves no ledger or
        # code-trace row (the body and validation refusals write both),
        # learns no field errors, and never touches a tenant's rate-limit
        # bucket by naming its namespace.
        call.auth = auth = await _extract_auth(request)
        # Bound before the body is read, as MCP binds it before validation:
        # a refusal's ledger row reads the token's org and pins from it.
        from server.auth.context import bind_http_op_call, set_current_auth
        from server.auth.single_user import bind_http_peer

        set_current_auth(auth)
        bind_http_op_call(True)
        # The peer as uvicorn reports it, after the X-Forwarded-For of a trusted proxy
        # (`single_user.reachable_only_locally`): whether the single user decides here.
        bind_http_peer(request.client.host if request.client else "")
        otel.stamp_token_identity(auth, op.name, request_id)
        bind_claimed_class(auth)
        # The token's org holds the request's slot and its body's bytes from here, so a
        # process pool's tenant reserve refuses a heavy org before its body is read.
        admission.identify(ratelimit.caller_org(auth))
        # The parse runs before the charge: the body carries the class hint, so a bench
        # sweep draws the bench bucket. Nothing before the charge reads a store.
        body = await _parse_body(op, request, request_id)
        with ExitStack() as slots:
            slots.callback(request_work.drop_policy_call)  # the call ends with this block
            slots.enter_context(ratelimit.charged(_charge(op, response, call, body)))
            token_org = ratelimit.caller_org(auth)
            if token_org:
                _hold_tenant_slot(op, call, None, slots)
            await gates.session_content(op, auth)
            body = _checked_body(op, request_id, body)
            call.raw_body = raw_body = await gates.with_single_user_identity(op, body, auth)

            call.raw_body = raw_body = await _resolve_branch_name(op, call, raw_body)
            payload = _validate_payload(op, request_id, gates.with_resolved_org(op, raw_body, auth))
            payload, raw_body = _resolve_personal(op, call, payload, raw_body, auth)
            call.raw_body = raw_body

            # The token is verified: its `consumer` claim, else the body's field, else its class.
            bind_current_consumer(raw_body, auth)

            # The shared admission sequence (server/transport/gates.py): authorization,
            # the namespace tier, what an admitted call leaves, read scope, policy.
            call.target = target = await _authorize(op, response, call, payload)
            if not token_org:
                # A wildcard-org token's slot is its target org's, known once authorized.
                _hold_tenant_slot(op, call, target, slots)
            tenant_slots.hold_long_poll(op, payload)  # once the org's slot is held
            payload = gates.with_target(op, payload, target)
            _rate_limit(op, response, call, target)
            await gates.admitted(op, auth, target, transport="http")
            payload = await _bind_context_and_policy(op, request, call, target, payload)
            _stamp_admitted_tenant(op, call)
            replay = await _idempotency_gate(op, request, response, call, target, payload)
            if replay.hit is not None:
                ratelimit.keep_charge()
                return replay.hit.body

            await _grant_capture_level(op, call)

            with required_call_exit(
                op_name=op.name,
                # Read only for the `REQUEST_INTERRUPTED` row, a call that did not succeed.
                identity=ledger_identity(op.name, raw_body, failed=True),
                request_id=request_id,
                run_id=run_id_of(
                    ledger_arguments(op.name, raw_body, failed=True),
                    op.input_model.model_fields,
                ),
                impersonated_by=(auth.impersonated_by or "") if auth is not None else "",
                **sli_columns(op.name, "http"),
            ):
                result, elapsed_ms, handler_ms = await _run_handler(op, payload, call)
                _success_headers(response, elapsed_ms, handler_ms, op, raw_body, result)
                return await _finish_success(
                    op, call, payload, result, elapsed_ms, (replay.scope, replay.body_hash)
                )

    async def observed(request: Request, response: Response) -> Any:
        with invocation.http_call(request.headers, op.name) as span:
            result = await endpoint(request, response)
            invocation.record_outcome(span, "success")
            return result

    return _with_error_headers(observed)


def _success_headers(
    response: Response,
    elapsed_ms: int,
    handler_ms: int,
    op: Operation,
    raw_body: dict[str, Any],
    result: Any,
) -> None:
    """Headers a successful answer carries: the timing pair, the mentor's
    hint when one fires for this call, and the ignored-args header."""
    _stamp_timing(response, elapsed_ms, handler_ms)
    _mentor_headers(op, raw_body, result, response)
    ignored = arg_header_value(op, raw_body, result)
    if ignored:
        response.headers["X-Loom-Ignored-Args"] = ignored


def _mentor_headers(
    op: Operation, raw_body: dict[str, Any], result: Any, response: Response
) -> None:
    """The mentor's one hint for this call as `X-Loom-Hint` /
    `X-Loom-Hint-Code` (the body is unchanged; the SDKs log the header), and
    the code on the request context so the ledger row carries
    `out_hint_code`. Never raises, never reads the store."""
    try:
        from server.insights.app import mentor as _mentor

        # The tenant the call's ledger row names. The mentor is handed that row's
        # namespace, which the gate checked or a handler's check noted: none for a call
        # no check admitted on a namespace, which is then told nothing.
        tenant = ledger_identity(op.name, raw_body)
        hint = _mentor.call_hint(
            op.name,
            raw_body,
            result,
            session_key=_mentor.session_key_for("", {**raw_body, **tenant}),
            org=present(tenant["org"]) or "",
            namespace=present(tenant["namespace"]) or "",
            agent=tenant["agent"] or "-",
            user_id=tenant["user_id"] or "-",
        )
        set_hint_context(hint[0] if hint else "")
        if hint is not None:
            response.headers["X-Loom-Hint-Code"] = hint[0]
            response.headers["X-Loom-Hint"] = hint[1].encode("ascii", "replace").decode("ascii")
    except Exception:  # noqa: BLE001 — advice never fails a request
        pass


def _http_exception_note(he: HTTPException) -> HTTPException:
    """The ledger's copy of a handler's HTTPException: same class and
    status, the detail reduced to its `code` (or its first 80 characters) so
    `bounded_error` keeps a readable `403: AUTH_INSUFFICIENT` instead of a
    redacted dict."""
    detail = he.detail
    code = detail.get("code") if isinstance(detail, dict) else None
    text = str(code) if code else " ".join(str(detail or "").split())[:80]
    note = HTTPException(status_code=he.status_code, detail=text)
    note.__cause__ = he  # status_class reads an unverified refusal through the chain
    return note


def _emit_event(
    op: Operation,
    request_id: str,
    raw_body: dict[str, Any],
    latency_ms: int,
    *,
    success: bool,
    error_code: str,
    result: Any = None,
    error: BaseException | None = None,
    answered: BaseException | None = None,
) -> None:
    identity = ledger_identity(op.name, raw_body, failed=not success)
    # What the row holds of the call beside its identity (`ledger_arguments`).
    filed = ledger_arguments(op.name, raw_body, failed=not success)
    # memory_key (memory.* family) lets cost.summary roll up per key; empty for ops
    # without one and for a key the row does not take.
    memory_key = filed.get("memory_key", "")
    from server.auth.context import current_auth as _current_auth

    auth = _current_auth()
    impersonated_by = auth.impersonated_by or "" if auth is not None else ""
    emit_agent_event(
        op_name=op.name,
        identity=identity,
        request_id=request_id,
        latency_ms=latency_ms,
        success=success,
        error_code=error_code,
        memory_key=memory_key,
        impersonated_by=impersonated_by,
        raw_args=filed,
        result=result,
        error=error,
        keep_error_message=ledger_keeps_error_message(op.name),
        keep_result_names=ledger_keeps_result_names(op.name),
        answered=answered,
        server_fault=answered_unverified(),
        **sli_columns(op.name, "http"),
    )


def attach(app: FastAPI) -> None:
    components: dict[str, Any] = {}
    app.include_router(build_router(components))
    app.middleware("http")(me_route_measured)
    # Outermost: what a request deferred is committed before its answer starts.
    from server.core.request_tail import RequestTailMiddleware
    from server.identity.app.policy_witness import hold_event
    from server.observability.ledger import set_event_hold

    app.add_middleware(RequestTailMiddleware)
    set_event_hold(hold_event)
    base_openapi = app.openapi

    def openapi() -> dict[str, Any]:
        if app.openapi_schema is None:
            schema = base_openapi()
            defined = schema.setdefault("components", {}).setdefault("schemas", {})
            for name, sub in components.items():
                if defined.setdefault(name, sub) != sub:
                    raise RuntimeError(f"op model {name!r} collides with a route model")
        return app.openapi_schema or base_openapi()

    app.openapi = openapi  # type: ignore[method-assign]


async def me_route_measured(request: Request, call_next: Any) -> Response:
    """A `/v1/me/*` route is an operation. Every request under `/v1/me/` gets
    the request id, the work bag, `Server-Timing` (`server_timing_header`) and
    the query tag `me <request_id>`, which the matched route's `tag_route`
    dependency replaces with `<operation> <request_id>` for its handler. A
    request a route answers, whatever its status, files one ledger row
    (`_file_me_row`), the same as every registered operation. So does a request
    whose route raises an error no handler of the app turns into an answer: the
    row is `HTTP_500` and the error is raised unchanged, so the server's
    outermost layer answers it 500, with no request id and no `Server-Timing`.
    A request no route answers (no template matches, or a layer inside this one
    answered before routing) files none. Other paths pass straight through."""
    # The scope's path is the one the router and the layers inside this one match on.
    if not request.scope["path"].startswith("/v1/me/"):
        passthrough: Response = await call_next(request)
        return passthrough
    from server.transport._common import begin_request

    request_id = request_id_from(request.headers.get("X-Request-Id"))
    bind_request("me", request_id)
    begin_request()
    set_current_consumer("")
    set_current_traffic_class("")
    began = request_work.request_began()
    try:
        response: Response = await call_next(request)
    except Exception:  # re-raised: a route's failure still files the route's own row
        _file_me_row(request, request_id, request_work.ms_since(began), 500)
        raise
    elapsed_ms = request_work.ms_since(began)
    response.headers["X-Request-Id"] = request_id
    _stamp_timing(response, elapsed_ms)
    _file_me_row(request, request_id, elapsed_ms, response.status_code)
    return response


def _file_me_row(request: Request, request_id: str, elapsed_ms: int, status: int) -> None:
    """The ledger row of a request the router matched to a caller-API route:
    `operation` from the route's path template (`route_operation`),
    `kind = request`, the outcome from `status`, and the verified caller the
    handler recorded on `request.state.loom_caller`. The row is under the org
    the route acted in for that caller: a caller the handler recorded under
    the org-wide `*` acted in no single org, so its row is under `-`, as the
    row of its op call that names no org is. A scope that holds no caller-API
    route files nothing."""
    # The router leaves the route it matched in the scope: its template names the row.
    template = getattr(request.scope.get("route"), "path", "")
    if not template.startswith("/v1/me/"):
        return
    op_name = route_operation(template)
    subject, org = getattr(request.state, "loom_caller", ("", "")) or ("", "")
    try:
        emit_agent_event(
            op_name=op_name,
            identity={
                "org": org if org and org != "*" else "-",
                "namespace": "-",
                "agent": "-",
                "user_id": subject or "-",
                "session_id": "-",
            },
            request_id=request_id,
            latency_ms=elapsed_ms,
            success=status < 400,
            error_code="" if status < 400 else f"HTTP_{status}",
            subject=subject or None,
        )
    except Exception as e:  # noqa: BLE001 — telemetry never fails a caller-API answer
        log.debug("me route %s: ledger row not written: %s", op_name, e)
