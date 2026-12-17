"""Handlers for session.brief_*.

`session.brief_save` reads the stored brief, revises it with the new events
(one model call per condensed window, or the deterministic builder) or with
sections the agent wrote, and writes the next revision. The revisions table
records it through the materialized view on the same INSERT. The model calls
run unlocked; the head read, the revision check and the insert run under a
claim per brief, and a head another save wrote meanwhile is rebased onto, so
two concurrent saves keep both sessions' history.
`session.brief_close` records a person's close or reopen of a workstream brief
as a mark beside it, which `session.brief_get` and `session.brief_list` read.
`session.brief_list` reads in three phases: narrow columns of each brief's newest
version, filtered and cut to the page, then the page's sections, branch history and
marks by key.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fastapi import HTTPException

from server.auth import machines
from server.code.domain.index.remote import stored_reference
from server.core import leases
from server.core.ch import get_client
from server.core.datetimes import ago, naive_utc_now, naive_utc_now_ms
from server.core.errors import (
    BackendUnavailableError,
    NotFoundError,
    OverloadedError,
    caller_text,
)
from server.core.naming import named
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters
from server.llm import customer
from server.memory.api.models_session_brief import (
    SessionBriefCloseInput,
    SessionBriefCloseOutput,
    SessionBriefDeleteInput,
    SessionBriefDeleteOutput,
    SessionBriefGetInput,
    SessionBriefGetOutput,
    SessionBriefListInput,
    SessionBriefListOutput,
    SessionBriefSaveInput,
    SessionBriefSaveOutput,
    SessionBriefStats,
    SessionBriefSummary,
)
from server.memory.domain import session_brief as sb
from server.memory.domain import session_brief_render as sb_render
from server.memory.domain.extraction_policy import with_policy
from server.memory.store import session_briefs as repo
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.observability.genai import staged
from server.settings import settings
from server.settings.budgets import llm_max_tokens

log = logging.getLogger(__name__)

_MAX_SOURCE_SESSIONS = 20
# The claim's block ends about 5.5 s after its take: this TTL less send_bound_s (about 24.5 s).
# not a setting: a value under send_bound_s fails every save
SAVE_CLAIM_TTL_S = 30
# not a setting: the 10 s wait the OVERLOADED answer and its docs name
SAVE_CLAIM_WAIT_S = 10
# A list summary names at most this many branches and repositories, first reached first.
_LIST_BRANCHES = 10
_LIST_REPOS = 5


def resolve_key(inp: Any) -> str:
    key = (inp.brief_key or "").strip()
    if key:
        return key
    if inp.project or inp.branch:
        return sb.auto_brief_key(inp.project, inp.branch)
    sid = named((inp.session_id or "").strip())
    if sid:
        return f"session/{sid}"[:160]
    raise HTTPException(
        status_code=422,
        detail={
            "code": "BRIEF_KEY_REQUIRED",
            "message": "session.brief_save needs brief_key, or project/branch, or session_id",
        },
    )


def _age(ts: Any) -> int:
    if not isinstance(ts, datetime):
        return 0
    t = ts if ts.tzinfo else ts.replace(tzinfo=UTC)
    return max(0, int((datetime.now(UTC) - t).total_seconds()))


def _iso(ts: Any) -> str:
    return ts.strftime("%Y-%m-%d %H:%MZ") if isinstance(ts, datetime) else ""


@dataclass
class _Revision:
    sections: sb.BriefSections
    author: str
    windows: int = 0
    dropped: int = 0
    tokens_in: int = 0
    tokens_out: int = 0
    llm_model: str = ""


def _use_llm(inp: Any) -> tuple[bool, Any]:
    """(use the model, client). The fake provider never runs: its echo is
    not a brief, and the deterministic builder is the honest fallback."""
    wanted = inp.use_llm if inp.use_llm is not None else bool(settings.session_brief_llm)
    if not wanted:
        return False, None
    from server.llm.client import get_llm_client_for_model

    # The brief model first (a keyless provider resolves to the fake client),
    # then the deployment's LLM; the deterministic builder when neither is real.
    for model in dict.fromkeys([settings.session_brief_llm_model or None, None]):
        client = get_llm_client_for_model(model)
        if str(getattr(client, "provider", "fake")) != "fake":
            return True, client
    return False, None


def _context_line(inp: Any) -> str:
    bits = [
        f"project {inp.project}" if inp.project else "",
        f"branch {inp.branch}" if inp.branch else "",
        f"head {inp.head_sha[:12]}" if inp.head_sha else "",
    ]
    bits = [b for b in bits if b]
    return ("Session context: " + ", ".join(bits) + ".") if bits else ""


@staged("session_brief")
async def _revise_window(
    client: Any,
    prev: sb.BriefSections | None,
    events: list[sb.BriefEvent],
    *,
    index: int,
    total: int,
    budget: int,
    context_line: str,
    operator_policy: str,
) -> tuple[sb.BriefSections, int, int, int, bool]:
    """One window through the model. Returns (merged sections, dropped,
    tokens_in, tokens_out, used_model). A failed or unparseable call falls
    back to the deterministic builder for this window only, or, under an
    operator's policy, keeps `prev`: the builder copies the raw events. Under a
    policy, a call for an org whose model calls are switched off raises
    `customer.ModelCallsDisabled`."""
    condensed, _stats = sb.condense_events(events, budget)

    def fallback() -> sb.BriefSections:
        if operator_policy:
            return prev or sb.BriefSections()
        return sb.merge_sections(prev, sb.deterministic_revision(events))

    try:
        result = await client.complete(
            system=with_policy(sb.SYSTEM_PROMPT, operator_policy),
            user=sb.user_prompt(
                prev, condensed, window=index, windows=total, context_line=context_line
            ),
            max_tokens=llm_max_tokens("session_brief_revision"),
            response_format={"type": "json_object"},
        )
    except Exception as e:  # a failed call costs this window only
        if operator_policy and isinstance(e, customer.ModelCallsDisabled):
            raise  # a switched-off org stops the save under a policy
        degradations.partial("session.brief_save", "window_model_dropped", e)
        log.warning(
            "session.brief_save: model call failed (%s); window revised without the model",
            e,
        )
        return fallback(), 0, 0, 0, False
    rejected: object = "unparseable reply"
    try:
        parsed = sb.parse_revision(result.text)
    except Exception as e:  # noqa: BLE001 — a rejected reply costs this window only
        rejected, parsed = caller_text(e), None
    if parsed is None:
        degradations.partial("session.brief_save", "window_model_dropped", rejected)
        log.warning(
            "session.brief_save: model reply rejected (%s); window revised without the model",
            rejected,
        )
        return (
            fallback(),
            0,
            int(result.tokens_in),
            int(result.tokens_out),
            False,
        )
    grounded, dropped = sb.ground_sections(
        parsed.state,
        sb_render.evidence_text(prev, events, condensed),
        sb.rule_sources(prev, events),
    )
    parsed.state = grounded
    merged = sb.merge_sections(prev, parsed)
    return merged, dropped, int(result.tokens_in), int(result.tokens_out), True


async def _revise_from_events(
    inp: Any, prev: sb.BriefSections | None, policy: str
) -> _Revision | None:
    """The brief revised with `inp.events`. Under an operator's `policy` the
    deterministic builder, which copies the raw events, never runs: with no
    model to call (no real model, `use_llm` false, or the org's model calls
    switched off before the first window was revised) the answer is None and
    nothing is written. An org switched off later keeps the windows already
    revised and stops there, like a failed window. Under a policy, when every
    window's call failed, was held by an unread switch or did not parse, it
    raises BackendUnavailableError: a save of events alone is refused (503) so
    the client sends them again, and one with the agent's sections saves those."""
    budget = int(settings.session_brief_window_chars)
    windows = sb.split_windows(
        list(inp.events), budget * 3, max(1, int(settings.session_brief_max_windows))
    )
    use, client = _use_llm(inp)
    if not use:
        if policy:
            return None
        cur = prev
        for w in windows:
            cur = sb.merge_sections(cur, sb.deterministic_revision(w))
        return _Revision(
            sections=cur or sb.BriefSections(), author="deterministic", windows=len(windows)
        )
    note_budget_shape("model")
    rev = _Revision(
        sections=prev or sb.BriefSections(),
        author="llm",
        windows=len(windows),
        llm_model=str(getattr(client, "model", "")),
    )
    cur = prev
    any_model = False
    ctx = _context_line(inp)
    for i, w in enumerate(windows, 1):
        try:
            cur, dropped, t_in, t_out, used = await _revise_window(
                client,
                cur,
                w,
                index=i,
                total=len(windows),
                budget=budget,
                context_line=ctx,
                operator_policy=policy,
            )
        except customer.ModelCallsDisabled:  # raised only under a policy
            if not any_model:
                return None
            break
        rev.dropped += dropped
        rev.tokens_in += t_in
        rev.tokens_out += t_out
        any_model = any_model or used
    if not any_model and policy:
        raise BackendUnavailableError(
            "the brief could not be revised under the operator's extraction policy; try again"
        )
    rev.sections = cur or sb.BriefSections()
    if not any_model:
        rev.author = "deterministic"
    return rev


def _conflict(stored: int, wanted: int) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "BRIEF_REVISION_MISMATCH",
            "message": f"brief is at revision {stored}, not {wanted}; re-read and retry",
            "revision": stored,
        },
    )


# Saves the client makes on its own. They follow the namespace owner's Record
# conversations switch: a brief is condensed from the transcript, so with recording off an
# automatic save stores nothing. A save the person asked for ("save this session") is
# their own act, like memory.set.
_AUTOMATIC_TRIGGERS = frozenset({"precompact", "session_end", "stop"})


async def _recording_off(inp: Any) -> bool:
    if inp.trigger not in _AUTOMATIC_TRIGGERS:
        return False
    from server.knowledge.app.conversations import namespace_recording_enabled

    return not await namespace_recording_enabled(inp.org, inp.namespace)


# A brief key is one row per namespace. A token bounded to one user (or session) stores
# its briefs under a prefix naming that owner, so two users saving the same key get two
# briefs, and neither can see or overwrite the other's. A namespace-wide token uses the
# key as given, and may name a stored `~<user>~…` key as session.brief_list shows it.
def _key_prefix(scope: ReadFilters) -> str:
    if not scope.narrowed:
        return ""
    session = scope.session_id if scope.scope == "own_session" else None
    return sb.owner_key_prefix(scope.user_id or "", session)


def _stored_key(key: str, scope: ReadFilters) -> str:
    if key.startswith("~") and scope.narrowed:
        raise HTTPException(status_code=422, detail={"code": "BAD_BRIEF_KEY", "message": key})
    return _key_prefix(scope) + key


def _shown_key(stored: str, scope: ReadFilters) -> str:
    return stored.removeprefix(_key_prefix(scope))


def _row_owner(inp: Any, key: str, live: dict[str, Any] | None) -> tuple[str, str]:
    """The user_id / session_id the saved row carries. A namespace-wide save to an
    owner's `~<user>~…` key keeps that owner, so the owner's own reads still find it."""
    owner = sb.key_owner(key)
    if owner is None:
        return inp.user_id, inp.session_id
    user, session = owner
    if session is None:
        session = str(live["session_id"]) if live else "-"
    return user, session


def _source_sessions(live: dict[str, Any] | None, session_id: str) -> tuple[list[str], str]:
    """The sessions the brief was written from, the saving one last, at most
    `_MAX_SOURCE_SESSIONS`, and the saving session's id ('' when it names none)."""
    sessions = list(live.get("source_sessions") or []) if live else []
    sid = named(session_id) or ""
    if sid and sid not in sessions:
        sessions.append(sid)
    return sessions[-_MAX_SOURCE_SESSIONS:], sid


async def _fill_run_summary(
    inp: SessionBriefSaveInput, prev: sb.BriefSections | None, saved: sb.BriefSections
) -> None:
    """Add what this save added to the brief (its new done items and dead ends) to the
    change summary of the run the save names, if any (`fill_summary_from_brief`). The
    brief of a branch holds the work of every session on it, so only the save's own
    additions are the run's."""
    if not named(inp.run_id):
        return
    from server.tasks.app.run import fill_summary_from_brief

    old = prev or sb.BriefSections()
    done = [d.what for d in sb.added_history(old.done, saved.done, "what")]
    dropped = [d.tried for d in sb.added_history(old.dead_ends, saved.dead_ends, "tried")]
    try:
        await fill_summary_from_brief(inp.org, inp.namespace, inp.run_id, done, dropped)
    except Exception as e:  # noqa: BLE001 — the brief is stored; the run's summary never fails it
        log.warning("session.brief_save: the summary of run %s was not filled: %s", inp.run_id, e)
        degradations.partial("session.brief_save", "run_summary_failed", e)


def _save_claim(org: str, namespace: str, stored_key: str) -> AbstractAsyncContextManager[bool]:
    """The claim a save holds from its head read to its insert. A key has no fencing
    token, so `settle_writes` keeps it while an unanswered insert may still land: the
    next holder must not rebase on a head that insert is about to replace."""
    digest = hashlib.sha256(stored_key.encode()).hexdigest()
    return leases.holding(
        f"session.brief/{org}/{namespace}/{digest}",
        ttl_s=SAVE_CLAIM_TTL_S,
        wait_s=SAVE_CLAIM_WAIT_S,
        settle_writes=True,
    )


def _version(row: dict[str, Any] | None) -> int:
    return int(row["version"]) if row else 0


def _already_saved(inp: SessionBriefSaveInput, live: dict[str, Any]) -> bool:
    """A resend of the events `live`, the brief's newest revision, already holds."""
    return bool(
        inp.event_cursor
        and inp.sections is None
        and live.get("event_cursor") == inp.event_cursor
        and live.get("session_id") == inp.session_id
    )


def _unchanged(key: str, live: dict[str, Any] | None, reason: str) -> SessionBriefSaveOutput:
    return SessionBriefSaveOutput(
        brief_key=key,
        revision=int(live.get("revision") or 0) if live else 0,
        changed=False,
        reason=reason,
        rendered=str(live.get("rendered") or "") if live else "",
    )


def _next_row(
    inp: SessionBriefSaveInput,
    key: str,
    stored_key: str,
    *,
    base: dict[str, Any] | None,
    head: dict[str, Any] | None,
    rev: _Revision,
) -> tuple[SessionBriefSaveOutput, dict[str, Any] | None]:
    """The answer and the row to insert (None: nothing to write) for `rev`, built on
    the `base` row read before the model calls, against the `head` read under the claim.
    A head that moved since is rebased onto. A live base whose brief the head read shows
    deleted, or deleted and created again, refuses, so its content is not revived."""
    from server.memory.app.provenance import writer_actor

    live = head if head and head.get("tombstoned_at") is None else None
    live_base = base if base and base.get("tombstoned_at") is None else None
    head_rev = int(head.get("revision") or 0) if head else 0
    if inp.if_revision is not None and inp.if_revision != (head_rev if live else 0):
        raise _conflict(head_rev if live else 0, inp.if_revision)
    # A save stamps a new `created_at` only on a brief with no live head: another value
    # is a brief created again after the base's was deleted.
    if live_base and (not live or live["created_at"] != live_base["created_at"]):
        raise _conflict(head_rev if live else 0, int(live_base["revision"]))
    sections = rev.sections
    if live and _version(head) != _version(base):
        if _already_saved(inp, live):
            return _unchanged(key, live, "already-saved"), None
        sections = sb.rebase_sections(
            sb_render.sections_from_json(live["sections"]),
            sb_render.sections_from_json(live_base["sections"]) if live_base else None,
            rev.sections,
            files_written=bool(inp.sections and inp.sections.files),
        )

    events_in = len(inp.events)
    events_total = int(live.get("events_total") or 0) + events_in if live else events_in
    source_chars = (int(live.get("source_chars") or 0) if live else 0) + sb.event_chars(inp.events)
    sessions, sid = _source_sessions(live, inp.session_id)
    revision = head_rev + 1
    stamp = naive_utc_now()
    meta = sb_render.RenderMeta(
        brief_key=key,
        revision=revision,
        updated_at=_iso(stamp),
        trigger=inp.trigger,
        project=inp.project or (live or {}).get("project", ""),
        branch=inp.branch or (live or {}).get("branch", ""),
        head_sha=inp.head_sha or (live or {}).get("head_sha", ""),
        checkout=inp.checkout if inp.head_sha else None,
        sessions=len(sessions),
        events_total=events_total,
        source_chars=source_chars,
        latest_session=sid,
    )
    rendered = sb_render.render_brief(sections, meta)
    user_id, session_id = _row_owner(inp, key, live)
    new_row = repo.build_brief_row(
        live,
        # Above a deleted head too, whose version `live` does not carry.
        version_after=_version(head),
        org=inp.org,
        namespace=inp.namespace,
        brief_key=stored_key,
        agent=inp.agent,
        user_id=user_id,
        session_id=session_id,
        source_sessions=sessions,
        project=meta.project,
        # A stored value is carried forward as the wire type reads it, as a sent one is:
        # one the type refuses is carried as ''.
        repo=inp.repo or stored_reference(str((live or {}).get("repo", ""))),
        branch=meta.branch,
        head_sha=meta.head_sha,
        revision=revision,
        trigger=inp.trigger,
        author=rev.author,
        goal=sb_render.one_line(sections.goal, 300),
        sections=sb_render.sections_json(sections),
        rendered=rendered,
        event_cursor=inp.event_cursor,
        events_total=events_total,
        source_chars=source_chars,
        brief_chars=len(rendered),
        dropped_ungrounded=min(65535, rev.dropped),
        prompt_version=sb.PROMPT_VERSION,
        llm_model=rev.llm_model,
        tokens_in=rev.tokens_in,
        tokens_out=rev.tokens_out,
        actor=writer_actor(fallback="process:session_brief"),
        source_class="derived",
        created_at=(live or {}).get("created_at") or stamp,
        updated_at=stamp,
        tombstoned_at=None,
    )
    out = SessionBriefSaveOutput(
        brief_key=key,
        revision=revision,
        changed=True,
        author=rev.author,
        rendered=rendered,
        stats=SessionBriefStats(
            events_in=events_in,
            windows=rev.windows,
            events_total=events_total,
            source_chars=source_chars,
            brief_chars=len(rendered),
            compression_ratio=round(source_chars / len(rendered), 1) if rendered else 0.0,
            dropped_ungrounded=rev.dropped,
            tokens_in=rev.tokens_in,
            tokens_out=rev.tokens_out,
            llm_model=rev.llm_model,
        ),
    )
    return out, new_row


async def handle_session_brief_save(inp: SessionBriefSaveInput) -> SessionBriefSaveOutput:
    key = resolve_key(inp)
    if not sb.stored_key_ok(key):
        raise HTTPException(status_code=422, detail={"code": "BAD_BRIEF_KEY", "message": key})
    ch = get_client()
    stored_key = _stored_key(key, request_scope())
    # An owner prefix built from long ids could store a key get and delete refuse.
    if not sb.stored_key_ok(stored_key):
        raise HTTPException(
            status_code=422,
            detail={"code": "BAD_BRIEF_KEY", "message": "user_id or session_id is too long"},
        )
    # The stored key names its owner, so the row under it is the caller's own.
    base = await repo.current(ch, inp.org, inp.namespace, stored_key, scope=WHOLE_NAMESPACE)
    live = base if base and base.get("tombstoned_at") is None else None
    stored_rev = int(live.get("revision") or 0) if live else 0
    # Checked again under the claim; this one spares the model calls of a stale save.
    if inp.if_revision is not None and inp.if_revision != stored_rev:
        raise _conflict(stored_rev, inp.if_revision)
    prev = sb_render.sections_from_json(live["sections"]) if live else None

    if not inp.events and inp.sections is None:
        return _unchanged(key, live, "nothing-to-save")
    if await _recording_off(inp):
        return _unchanged(key, live, "recording_off")
    if live and _already_saved(inp, live):
        return _unchanged(key, live, "already-saved")

    # The brief is written from the session's own events, so the model is given
    # the operator's extraction policy; one this process cannot read refuses
    # the save (503), and the client sends the events again.
    from server.memory.app import extraction_policy

    policy = await extraction_policy.effective(inp.org, inp.namespace) if inp.events else ""
    if inp.sections is not None:
        start = prev
        if inp.events:
            # The agent's own sections are saved even when no window could be
            # revised under the policy, as when there is no model to call.
            try:
                revised = await _revise_from_events(inp, prev, policy)
            except BackendUnavailableError:
                revised = None
            start = revised.sections if revised is not None else prev
        rev = _Revision(sections=sb.overlay_sections(start, inp.sections), author="model")
    else:
        revised = await _revise_from_events(inp, prev, policy)
        if revised is None:
            return _unchanged(key, live, "not-revised")
        rev = revised
    # A client's compaction summary is raw text: under a policy none is taken from
    # this save's events, and the brief keeps the one it held.
    summaries = [] if policy else inp.events
    rev.sections = sb_render.keep_client_summary(prev, rev.sections, summaries)

    insert_sent = False
    try:
        async with _save_claim(inp.org, inp.namespace, stored_key) as held:
            if not held:
                raise OverloadedError(
                    "another save of this brief holds its claim; send it again", retry_after_s=2
                )
            head = await repo.current(ch, inp.org, inp.namespace, stored_key, scope=WHOLE_NAMESPACE)
            out, new_row = _next_row(inp, key, stored_key, base=base, head=head, rev=rev)
            if new_row is not None:
                # Before the await: a timeout can cut the send after it left.
                insert_sent = True
                await repo.insert_committed(ch, new_row)
    except Exception as e:  # a sent insert may be committed: never answer it as refused
        if not insert_sent:
            raise
        # An unanswered insert keeps the claim until it can no longer land, at most its
        # TTL: a resend after that reads the stored head.
        raise BackendUnavailableError(
            "the brief save was sent and not confirmed, so it may be stored",
            operation="session.brief_save",
            outcome_unknown=True,
            retry_after_s=SAVE_CLAIM_TTL_S,
        ) from e
    if new_row is not None:
        # Outside the claim, since it may take seconds; its items are this save's own.
        await _fill_run_summary(inp, prev, rev.sections)
    return out


async def _find(inp: SessionBriefGetInput) -> dict[str, Any] | None:
    ch = get_client()
    scope = request_scope()
    if inp.brief_key:
        if inp.snapshot_id and inp.brief_key.startswith("~"):
            key = inp.brief_key
            if scope.narrowed and not sb.brief_key_ok(_shown_key(key, scope)):
                return None
        else:
            key = _stored_key(inp.brief_key, scope)
        return await repo.current(ch, inp.org, inp.namespace, key, scope=scope)
    filters = repo.ListFilters(
        owner_prefix=_key_prefix(scope), project=inp.project, from_session=inp.from_session
    )
    heads = await repo.listing(ch, inp.org, inp.namespace, filters=filters, limit=1, scope=scope)
    if not heads:
        return None
    # The listing reads narrow columns; the get serves the whole row.
    return await repo.current(ch, inp.org, inp.namespace, heads[0]["brief_key"], scope=scope)


async def handle_session_brief_get(inp: SessionBriefGetInput) -> SessionBriefGetOutput:
    if not (inp.brief_key or inp.from_session or inp.project):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "BRIEF_SELECTOR_REQUIRED",
                "message": "pass brief_key, from_session or project (session.brief_list "
                "shows the briefs this namespace holds)",
            },
        )
    snapshot: tuple[int, str] | None = None
    if inp.snapshot_id:
        version_text, digest = inp.snapshot_id.split(".", 1)
        version = int(version_text)
        if not inp.brief_key or not 0 < inp.revision < 2**32 or version >= 2**64:
            return SessionBriefGetOutput(found=False)
        snapshot = version, digest
    row = await _find(inp)
    if row is None:
        return SessionBriefGetOutput(found=False, brief_key=inp.brief_key)
    scope = request_scope()
    key = str(row["brief_key"])
    ch = get_client()
    revisions = await repo.revision_count(ch, inp.org, inp.namespace, key)
    base: dict[str, Any] = {
        "brief_key": _shown_key(key, scope),
        "project": str(row.get("project") or ""),
        "branch": str(row.get("branch") or ""),
        "source_sessions": list(row.get("source_sessions") or []),
        "revisions": revisions,
    }
    # A deleted brief serves nothing, not even an earlier revision: its writer
    # asked for it to be forgotten. The rows stay until erasure (like
    # memory_versions under memory.delete); reads stop here.
    if row.get("tombstoned_at") is not None:
        return SessionBriefGetOutput(
            found=False, deleted=True, revision=int(row["revision"]), **base
        )
    head = row
    if inp.revision:
        past = await repo.by_revision(
            ch,
            inp.org,
            inp.namespace,
            key,
            inp.revision,
            scope=scope,
            snapshot=snapshot,
        )
        if past is None:
            return SessionBriefGetOutput(found=False, **base)
        row = {**row, **past}
    deleted = False
    sections = sb_render.sections_from_json(str(row.get("sections") or "{}"))
    rendered = str(row.get("rendered") or "")
    if inp.full:
        rendered = sb_render.with_client_summary(rendered, sections)
    history = repo.branch_rows(ch, inp.org, inp.namespace, {key: head["created_at"]})
    closed_at, closed_by = None, ""
    name = sb.work_name(key)
    if name is None:
        branches, repos = sb.branch_history(await history, head)
    else:
        rows, marks = await asyncio.gather(
            history, repo.marks_for(ch, inp.org, inp.namespace, [key])
        )
        branches, repos = sb.branch_history(rows, head)
        closed_at, closed_by = sb.closed_mark(marks.get(key), head)
        header = sb_render.workstream_header(name, branches, repos, closed_at is not None)
        rendered = f"{header}\n{rendered}"
    return SessionBriefGetOutput(
        found=True,
        revision=int(row.get("revision") or 0),
        snapshot_id=repo.snapshot_id(row),
        snapshot_key=key,
        rendered=rendered,
        sections=sections if inp.include_sections else None,
        head_sha=str(row.get("head_sha") or ""),
        author=str(row.get("author") or ""),
        trigger=str(row.get("trigger") or ""),
        actor=str(row.get("actor") or ""),
        updated_at=row.get("updated_at"),
        age_seconds=_age(row.get("updated_at")),
        events_total=int(row.get("events_total") or 0),
        source_chars=int(row.get("source_chars") or 0),
        brief_chars=int(row.get("brief_chars") or 0),
        deleted=deleted,
        closed_at=closed_at,
        closed_by=closed_by,
        branches=branches,
        repos=repos,
        **base,
    )


async def _listed(
    ch: Any, org: str, namespace: str, heads: list[dict[str, Any]], scope: ReadFilters
) -> list[SessionBriefSummary]:
    """The summaries of the briefs phase 1 listed, from one read each of their sections,
    branch history and marks (phases 2 and 3)."""
    from server.memory.app.provenance import others_writer

    keys = [str(h["brief_key"]) for h in heads]
    created = {str(h["brief_key"]): h["created_at"] for h in heads}
    sections, rows, marks = await asyncio.gather(
        repo.sections_for(ch, org, namespace, keys),
        repo.branch_rows(ch, org, namespace, created),
        # Only a workstream brief can hold a mark.
        repo.marks_for(ch, org, namespace, [k for k in keys if sb.work_name(k)]),
    )
    by_key: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        by_key.setdefault(str(r["brief_key"]), []).append(r)
    items: list[SessionBriefSummary] = []
    for h in heads:
        key = str(h["brief_key"])
        branches, repos = sb.branch_history(by_key.get(key, []), h)
        closed_at, closed_by = sb.closed_mark(marks.get(key), h)
        status = sb_render.sections_from_json(sections.get(key, "{}")).status
        items.append(
            SessionBriefSummary(
                brief_key=_shown_key(key, scope),
                revision=int(h["revision"]),
                project=str(h["project"]),
                branch=str(h["branch"]),
                agent=str(h["agent"]),
                goal=sb_render.one_line(str(h["goal"]), 160),
                status=sb_render.one_line(status, 200),
                author=str(h["author"]),
                actor=str(h["actor"]),
                updated_at=h["updated_at"],
                age_seconds=_age(h["updated_at"]),
                brief_chars=int(h["brief_chars"]),
                repo=stored_reference(str(h["repo"])),
                branches_count=len(branches),
                branches=branches[:_LIST_BRANCHES],
                repos=repos[:_LIST_REPOS],
                closed_at=closed_at,
                closed_by=closed_by,
                # Phase 1's join: the newest revision from the branch, never one from history.
                branch_saved_at=h.get("branch_saved_at"),
                # The caller's save, and on a server without sign-in every save.
                mine=others_writer(str(h["actor"])) == "",
            )
        )
    return items


async def handle_session_brief_list(inp: SessionBriefListInput) -> SessionBriefListOutput:
    ch = get_client()
    scope = request_scope()
    filters = repo.ListFilters(
        owner_prefix=_key_prefix(scope),
        key_prefixes=tuple(inp.key_prefixes),
        project=inp.project,
        agent=inp.agent if inp.mine_only else "",
        from_session=inp.from_session,
        repo=inp.repo,
        branch=inp.branch,
        saved_within_days=inp.saved_within_days,
        state=inp.state,
    )
    heads = await repo.listing(
        ch, inp.org, inp.namespace, filters=filters, limit=inp.limit, scope=scope
    )
    if not heads:
        return SessionBriefListOutput()
    items = await _listed(ch, inp.org, inp.namespace, heads, scope)
    lines = [
        f"- {item.brief_key} (rev {item.revision}, {ago(item.age_seconds)}"
        + (f", {item.agent}" if item.agent and item.agent != "-" else "")
        + f"): {item.goal or item.status or '(no goal recorded)'}"
        for item in items
    ]
    return SessionBriefListOutput(briefs=items, rendered="\n".join(lines))


async def handle_session_brief_delete(inp: SessionBriefDeleteInput) -> SessionBriefDeleteOutput:
    ch = get_client()
    scope = request_scope()
    key = _stored_key(inp.brief_key, scope)
    row = await repo.current(ch, inp.org, inp.namespace, key, scope=scope)
    if row is None or row.get("tombstoned_at") is not None:
        return SessionBriefDeleteOutput(deleted=False, brief_key=inp.brief_key)
    from server.memory.app.provenance import writer_actor

    stamp = naive_utc_now()
    await repo.insert(
        ch,
        repo.build_brief_row(
            row,
            tombstoned_at=stamp,
            updated_at=stamp,
            actor=writer_actor(fallback="process:session_brief"),
            # The row copies the head's columns: its repository is written as read.
            repo=stored_reference(str(row.get("repo") or "")),
        ),
    )
    return SessionBriefDeleteOutput(
        deleted=True, brief_key=inp.brief_key, revision=int(row.get("revision") or 0)
    )


async def handle_session_brief_close(inp: SessionBriefCloseInput) -> SessionBriefCloseOutput:
    from server.memory.app.provenance import writer_actor

    ch = get_client()
    scope = request_scope()
    key = _stored_key(inp.brief_key, scope)
    if sb.work_name(key) is None:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "NOT_A_WORKSTREAM",
                "message": "only a workstream brief (work/<name>) can be closed or reopened",
            },
        )
    row = await repo.current(ch, inp.org, inp.namespace, key, scope=scope)
    # A brief outside the caller's read scope reads as a missing one.
    if row is None or row.get("tombstoned_at") is not None:
        raise NotFoundError("no workstream brief with this key")
    if not await machines.fleet_at(ch, sb.BRIEF_MARKS_MIGRATION):
        raise OverloadedError(
            "a replica runs a build without workstream marks; retry once the rollout is done",
            retry_after_s=30,
        )
    user_id, session_id = _row_owner(inp, key, row)
    # Whole milliseconds, as the mark's DateTime64(3) keeps it: `at` is the `closed_at` a
    # later get reads.
    stamp = naive_utc_now_ms()
    actor = writer_actor(fallback="process:session_brief")
    await repo.insert_mark(
        ch,
        {
            "org": inp.org,
            "namespace": inp.namespace,
            "brief_key": key,
            "state": inp.state,
            "actor": actor,
            "agent": inp.agent,
            "user_id": user_id,
            "session_id": session_id,
            "at": stamp,
        },
    )
    return SessionBriefCloseOutput(brief_key=inp.brief_key, state=inp.state, at=stamp, by=actor)
