"""Handlers for memory.proposals and memory.proposal_decide."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime
from typing import Any

from server.core import ch_params
from server.core.ch import get_client
from server.core.cursors import decode_bound_cursor, encode_bound_cursor
from server.core.datetimes import naive_utc_now as _now
from server.core.datetimes import parse_iso_dt
from server.core.errors import ValidationError
from server.core.hashing import hash_text
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters, row_in_read_scope
from server.knowledge.app import suite_checks
from server.knowledge.domain import citation_pointer
from server.memory.api.models_proposals import (
    REPLACES_SHOWN,
    MemoryProposal,
    MemoryProposalDecideInput,
    MemoryProposalDecideOutput,
    MemoryProposalDecision,
    MemoryProposalsInput,
    MemoryProposalsOutput,
    ProposalAdviceReason,
    ProposalChecks,
    ReplacedMemory,
)
from server.memory.app import capture_review, proposal_citations, proposal_sources
from server.memory.app.conflicts_ops import forget_review_counts
from server.memory.app.provenance import deciding_actor
from server.memory.domain import memory_stage, proposal_advice, served_label
from server.memory.domain.capture_review import (
    DAY_SECONDS,
    epoch_seconds,
    expiring_before,
    is_capture,
    live_peers,
    split_peers,
)
from server.memory.domain.delete_marks import copy_rule_of
from server.memory.domain.proposal_policy import ProposalPolicy
from server.memory.domain.trust import hash_is_set
from server.memory.store import proposals as proposals_repo
from server.memory.store.usage import usage_totals
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)


def _asked_keys(input: MemoryProposalsInput) -> list[str]:
    """The distinct keys the caller named, in one order whatever order they came in."""
    return sorted(set(input.memory_keys))


def _cursor_scope(
    input: MemoryProposalsInput, scope: ReadFilters, asked_keys: list[str], me: str
) -> tuple[str, ...]:
    """What a cursor of this listing is bound to: the op, the namespace, the order,
    `only`, the caller's read scope and a digest of the filters, which are too long to
    name. A `mine` listing also binds the caller (`me`), whose rows it pages. `limit` is
    left out: a later page may ask for another size."""
    named: list[Any] = [input.prefix, sorted(set(input.tags)), asked_keys]
    if input.mine:
        named.append(["mine", me])
    filters = json.dumps(named)
    return (
        "memory.proposals",
        input.org,
        input.namespace,
        input.order,
        input.only,
        scope.scope,
        scope.user_id or "",
        scope.session_id or "",
        hashlib.sha256(filters.encode()).hexdigest(),
    )


def _position(row: Mapping[str, Any]) -> tuple[datetime, str]:
    """Where a located row stands in the listing: its `created_at` and its id."""
    created = parse_iso_dt(row["created"])
    if created is None:
        raise ValueError("a located proposal carries no created_at")
    return created, str(row["mid"])


def _next_cursor(
    bound: tuple[str, ...],
    located: list[dict[str, Any]],
    returned: list[dict[str, Any]],
    *,
    left_over: bool,
    cap: int,
) -> str:
    """The cursor of an answer: after the last returned row when rows the answer could
    have returned were left over; else after the last located row when the locate stopped
    at the scan cap, so a filter that empties a page still moves on; else none, the queue
    ended. A full page below the cap therefore continues after its last returned row,
    never after the last located one."""
    if left_over:
        last = returned[-1]
    elif located and len(located) >= cap:
        last = located[-1]
    else:
        return ""
    return encode_bound_cursor(bound, *_position(last))


async def _page_rows(
    ch: Any,
    input: MemoryProposalsInput,
    located: list[dict[str, Any]],
    policy: ProposalPolicy,
    scope: ReadFilters,
) -> tuple[list[dict[str, Any]], dict[str, Any], bool]:
    """The located rows this answer returns, their graded counts by key, and whether rows
    it could have returned were left over. Without `only` the rows are cut to `limit`
    first and the counts are read for that page alone. With `only: "ready"` the counts
    are read for every located row, which is what tells the ready ones, and those are
    cut to `limit`. The counts are of each row's current text: the history of the same
    rows is read first (`text_floors`), and a history that cannot be read fails the
    listing, as a failed count read does."""
    from server.memory.app import proposals as _p

    counted = located if input.only == "ready" else located[: input.limit]
    floors = await _p.text_floors(ch, input.org, input.namespace, counted)
    keys = [str(r["memory_key"]) for r in counted]
    counts = await _p.graded_counts(ch, input.org, input.namespace, keys, scope, floors=floors)
    if input.only != "ready":
        return counted, counts, len(located) > input.limit
    ready = [
        r
        for r in located
        if _p.policy_verdict(policy, counts.get(str(r["memory_key"]), _p.GradedCounts()))
    ]
    return ready[: input.limit], counts, len(ready) > input.limit


async def _captures(input: MemoryProposalsInput, me: str) -> str | None:
    """Whose captures a `mine` listing holds (`capture_review.captures_of`); None for a
    listing of every proposal."""
    if not input.mine:
        return None
    return await capture_review.captures_of(input.org, input.namespace, me)


def _expiring_cutoff(input: MemoryProposalsInput) -> int:
    """For a `mine` listing, the epoch second before which a waiting capture last written
    is dropped by the expiry rule within 3 days (`capture_review.expiring_before`); 0, so
    none is expiring, for any other listing or with no `offered_before`."""
    if not input.mine:
        return 0
    return expiring_before(
        epoch_seconds(input.offered_before),
        now=epoch_seconds(_now()),
        ttl_days=settings.memory_capture_proposal_ttl_days,
    )


async def _count(
    ch: Any,
    input: MemoryProposalsInput,
    asked_keys: list[str],
    scope: ReadFilters,
    me: str,
    visible_to: str | None,
) -> MemoryProposalsOutput:
    """The `count_only` answer. Of a listing of every proposal: the pending ones the caller
    sees. Of a `mine` listing: the captures it holds (`total`), those the expiry rule drops
    within 3 days (`expiring_3d`), and with `corrected` those deleted in the last 7 days
    (`corrected_7d`), read beside the first."""
    from server.memory.app import proposals as _p

    if not input.mine:
        return MemoryProposalsOutput(
            total=await proposals_repo.count_pending(
                ch,
                input.org,
                input.namespace,
                prefix=input.prefix,
                tags=input.tags,
                keys=asked_keys,
                scope=scope,
                visible_to=visible_to,
            ),
            policy=await _p.policy_for(input.org, input.namespace, ch=ch),
        )
    captures_of = await capture_review.captures_of(input.org, input.namespace, me)
    waiting = proposals_repo.count_captures(
        ch,
        input.org,
        input.namespace,
        prefix=input.prefix,
        tags=input.tags,
        keys=asked_keys,
        scope=scope,
        captures_of=captures_of,
        expiring_before=_expiring_cutoff(input),
    )
    if input.corrected:
        since = epoch_seconds(_now()) - 7 * DAY_SECONDS
        deleted = proposals_repo.count_deleted_captures(
            ch, input.org, input.namespace, scope=scope, captures_of=captures_of, since=since
        )
        (total, expiring), corrected = await asyncio.gather(waiting, deleted)
    else:
        (total, expiring), corrected = await waiting, 0
    return MemoryProposalsOutput(
        total=total,
        expiring_3d=expiring,
        corrected_7d=corrected,
        capture_ttl_days=settings.memory_capture_proposal_ttl_days,
        policy=await _p.policy_for(input.org, input.namespace, ch=ch),
    )


def _refuse_a_paged_count(input: MemoryProposalsInput) -> None:
    """A count counts every pending proposal: it takes no `only` and no cursor."""
    if input.count_only and input.only:
        raise ValidationError("count_only counts every pending proposal; leave `only` empty")
    if input.count_only and input.cursor:
        raise ValidationError("count_only counts every pending proposal; send no cursor")


async def handle_memory_proposals(input: MemoryProposalsInput) -> MemoryProposalsOutput:
    from server.memory.app import proposals as _p

    # Checked here, after the namespace grant, so a caller outside it is refused first.
    _refuse_a_paged_count(input)
    # The keys travel as one bound parameter, which ClickHouse refuses past its field limit.
    asked_keys = _asked_keys(input)
    if not ch_params.fits(asked_keys):
        raise ValidationError("memory_keys is too long for one read; send fewer or shorter keys")
    me = deciding_actor()
    if input.mine and not me:
        # No writer behind the call: no session memory waits for its review.
        return MemoryProposalsOutput()
    ch = get_client()
    scope = request_scope()
    # A capture waits for its own writer's review: it is hidden from anyone else, unless
    # the namespace is the caller's own.
    visible_to = await capture_review.visible_to(input.org, input.namespace)
    if input.count_only:
        return await _count(ch, input, asked_keys, scope, me, visible_to)
    # Before any read of proposals: a cursor that does not verify reads no page.
    bound = _cursor_scope(input, scope, asked_keys, me)
    after = decode_bound_cursor(input.cursor, bound) if input.cursor else None
    cap = settings.memory_proposals_scan_cap
    located = await proposals_repo.locate_pending(
        ch,
        input.org,
        input.namespace,
        prefix=input.prefix,
        tags=input.tags,
        keys=asked_keys,
        scope=scope,
        cap=cap,
        oldest_first=input.order == "oldest",
        after=after,
        captures_of=await _captures(input, me),
        visible_to=visible_to,
    )
    policy = await _p.policy_for(input.org, input.namespace, ch=ch)
    rows, counts, left_over = await _page_rows(ch, input, located, policy, scope)
    usage = await _usage_counts(ch, input.org, input.namespace, [str(r["mid"]) for r in rows])
    expiring_cut = _expiring_cutoff(input)
    # Each proposal beside the version its row was located at.
    kept: list[tuple[MemoryProposal, int]] = []
    # Each row's stored hash by memory id: the checks of a high row are read with the
    # hash its proposal does not serve.
    stored: dict[str, str] = {}
    # Each row's stated source by memory id: its class and its trace.
    stated: dict[str, tuple[str, str]] = {}
    for r in rows:
        key, mid = str(r["memory_key"]), str(r["mid"])
        c = counts.get(key, _p.GradedCounts())
        used, harm, evidence = (usage or {}).get(mid, (0, 0, 0))
        sensitivity = str(r.get("sensitivity") or "")
        copied_from, copy_rule = _copy_origin(r)
        stored[mid] = hash_text(r.get("content_sha256"))
        stated[mid] = (str(r.get("source_class") or ""), str(r.get("source_trace") or ""))
        said_by = memory_stage.said_by_of(r.get("tags") or ())
        stage = memory_stage.row_stage(r)
        proposal = MemoryProposal(
            memory_key=key,
            memory_id=mid,
            # A short secret's hash can be guessed, and this read leaves no audit row.
            content_sha256="" if sensitivity == "high" else stored[mid],
            agent=str(r.get("agent") or ""),
            actor=str(r.get("actor") or ""),
            memory_type=str(r.get("memory_type") or ""),
            sensitivity=sensitivity,
            tags=[str(t) for t in (r.get("tags") or [])],
            created_at=str(r.get("created") or ""),
            graded_passes=c.passes,
            graded_fails=c.fails,
            last_graded_at=c.last_graded_at,
            graded_set_aside=c.set_aside,
            used_count=used,
            harm_count=harm,
            # Said once when written, then once for each repeat folded into it; 0 unread.
            seen_count=0 if usage is None else 1 + evidence,
            ready=_p.policy_verdict(policy, c) or "",
            conflict_with=[str(x) for x in (r.get("conflict_with") or []) if x],
            copied_from=copied_from,
            copy_rule=copy_rule,
            # The tags a keep of the capture writes, so an edit of it writes the same.
            kept_tags=(
                memory_stage.adopted_tags(r.get("tags") or [], roles=("user",))
                if input.mine
                else []
            ),
            # Last written before the cutoff: the expiry rule drops it within 3 days.
            expiring=int(r.get("updated") or 0) < expiring_cut,
            said_by=said_by,
            stage=stage,
            # A proposal is served as one, never as a current row.
            label=served_label.label(stage, said_by, not_current=""),
        )
        kept.append((proposal, int(r["version"])))
    # The text is read for the rows this answer returns; a high value is readable by key
    # only, so its row is never named.
    previews = await proposals_repo.fetch_previews(
        ch,
        input.org,
        input.namespace,
        [(p.memory_id, version) for p, version in kept if p.sensitivity != "high"],
        scope,
    )
    # As the text: the checks are read for the rows this answer returns.
    contents = [(p.memory_key, stored[p.memory_id]) for p, _ in kept]
    checks = await _checks(ch, input.org, input.namespace, contents, scope)
    page: list[MemoryProposal] = []
    cited: list[list[dict[str, Any]] | None] = []
    for p, version in kept:
        preview = previews.get((p.memory_id, version))
        p.value_preview = preview.text if preview else ""
        p.checks = checks.get((p.memory_key, stored[p.memory_id]))
        page.append(p)
        cited.append(_references(p, preview, input.namespace))
    # One quote check for the page, under the caller's token; none for a page that
    # cites nothing.
    counted = await proposal_citations.checked(
        input.org,
        input.namespace,
        cited,
        op="memory.proposals",
        shape=proposal_citations.CITATIONS_SHAPE,
    )
    # As the text and the checks: the sources are read for the rows this answer returns.
    read = await proposal_sources.sources(
        input.org, input.namespace, [stated[p.memory_id] for p in page], scope
    )
    for p, check, source in zip(page, counted, read, strict=True):
        p.citation_check = check
        p.source = source
    # As the sources: the keys that hold the same text are read for the rows this answer
    # returns, across the caller's scope and not the page or the listing's filter.
    await _name_same_text(ch, input.org, input.namespace, page, scope, visible_to)
    # A capture is shown to anyone but its writer only where the namespace is the
    # caller's own (`visible_to` None), which is where a keep of it replaces.
    await _name_peers(ch, input.org, input.namespace, page, rows, scope, own=visible_to is None)
    # Last, from the fields this answer serves: a conflict outside the caller's scope
    # gives no reason, and a row beyond the page is not advised.
    _advise_page(page, usage_read=usage is not None)
    return MemoryProposalsOutput(
        proposals=page,
        total=len(located),
        policy=policy,
        next_cursor=_next_cursor(bound, located, rows, left_over=left_over, cap=cap),
        capture_ttl_days=settings.memory_capture_proposal_ttl_days if input.mine else 0,
        legend=served_label.legend(p.label for p in page),
    )


def _references(
    p: MemoryProposal, preview: proposals_repo.Preview | None, namespace: str
) -> list[dict[str, Any]] | None:
    """The references the listed `p` keeps, from the `preview` read for it: none for a
    row that cites nothing and for a `high` row, which is never read. None for any
    other row with no preview: the second read did not answer the version the listing
    located (as when the row is written again and merged between the two), so whether
    it cites is not known, and it is not served as a row that cites nothing."""
    if preview is not None:
        return citation_pointer.parse(preview.grounding, preview.evidence, namespace)
    return [] if p.sensitivity == "high" else None


def _copy_origin(row: Mapping[str, Any]) -> tuple[str, str]:
    """`(copied_from, copy_rule)` of a located row: the source namespace and the
    `<rule_id>@<revision>` of the copy rule's run that wrote its text, or two blanks.

    A run stores the source namespace with its marker, and the answer names both or
    neither. A row with the lineage alone holds text written at a copy's key, which
    keeps the copy's lineage under the writer's trace, or is a restored copy, which is
    the restorer's import. The marker on a row that names no source is not a rule's."""
    source, rule = str(row.get("copied_from") or ""), copy_rule_of(row.get("source_trace"))
    return (source, rule) if source and rule else ("", "")


def _advise_page(page: list[MemoryProposal], *, usage_read: bool) -> None:
    """Sets the advice on each proposal of `page`, judged at one instant."""
    now = _now()
    for p in page:
        _advise(p, usage_read=usage_read, now=now)


def _advise(p: MemoryProposal, *, usage_read: bool, now: datetime) -> None:
    """Sets the advice on `p` and the reasons for it, from the fields `p` serves. A
    conflict counts when an accept flags a row beside it (`flagged_total`): a peer
    retired since, or one a keep replaces, is in `conflict_with` and is not flagged."""
    p.advice, reasons = proposal_advice.advise(
        ready=p.ready,
        graded_passes=p.graded_passes,
        graded_fails=p.graded_fails,
        conflicted=p.flagged_total > 0,
        harm_count=p.harm_count,
        used_count=p.used_count,
        sensitivity=p.sensitivity,
        usage_read=usage_read,
        created_at=parse_iso_dt(p.created_at),
        now=now,
        checks_held=(p.checks is not None and p.checks.required and p.checks.state != "satisfied"),
        source_unavailable=p.source is not None and p.source.state == "unavailable",
        same_text=p.same_text_total > 0,
        set_aside=p.graded_set_aside,
    )
    p.advice_reasons = [ProposalAdviceReason(code=r.code, title=r.title) for r in reasons]


async def _keep_visible_conflicts(
    ch: Any, org: str, namespace: str, page: list[MemoryProposal], scope: ReadFilters
) -> None:
    """Under a scope below the namespace, drops from each row of `page` the contradicting
    rows outside the scope: such a row is not named, not even by its id."""
    from server.memory.store import conflicts as conflicts_repo

    if not scope.narrowed:
        return
    visible = await conflicts_repo.ids_in_scope(
        ch, org, namespace, [i for p in page for i in p.conflict_with], scope
    )
    for p in page:
        p.conflict_with = [i for i in p.conflict_with if i in visible]


# A replaced row's text is cut as a proposal's own preview is.
_PREVIEW_CHARS = 400


async def _name_peers(
    ch: Any,
    org: str,
    namespace: str,
    page: list[MemoryProposal],
    rows: list[dict[str, Any]],
    scope: ReadFilters,
    *,
    own: bool,
) -> None:
    """The peers each row of `page` names: its `conflict_with` inside the caller's
    scope, then what a keep of it replaces and flags (`_name_replaced`)."""
    await _keep_visible_conflicts(ch, org, namespace, page, scope)
    await _name_replaced(org, namespace, page, rows, scope, own=own, ch=ch)


async def _name_replaced(
    org: str,
    namespace: str,
    page: list[MemoryProposal],
    rows: list[dict[str, Any]],
    scope: ReadFilters,
    *,
    own: bool,
    ch: Any = None,
) -> None:
    """Sets `replaces`, `replaces_total` and `flagged_total` on each row of `page`, built
    from the located `rows` in the same order, over one read of the current versions of
    the peers they name. Where the namespace is the caller's own (`own`), a capture's
    peers split as a keep of it splits them (`split_peers`), and only those inside the
    caller's read scope are named. Any other row counts the peers of its
    `conflict_with` still live or waiting, which an accept of it flags (`live_peers`). A
    read that fails fails the listing: a keep would replace rows the answer did not name."""
    heads = await capture_review.peer_heads(org, namespace, rows, follow=own, ch=ch)
    visible = {
        memory_id: head
        for memory_id, head in heads.items()
        if row_in_read_scope(scope, head.user_id, head.session_id)
    }
    for p, r in zip(page, rows, strict=True):
        if not (own and is_capture(r)):
            p.flagged_total = len(live_peers(p, heads))
            continue
        gone, edit_only, flagged = split_peers(r, visible)
        roles = [t for t in p.tags if t.startswith(memory_stage.ROLE_PREFIX)]
        shown = [(h, False) for h in gone] + [(h, True) for h in edit_only]
        p.replaces = [_replaced(h, roles, by_edit=e) for h, e in shown[:REPLACES_SHOWN]]
        p.replaces_total = len(shown)
        p.flagged_total = len(flagged)


def _replaced(head: Any, capture_roles: list[str], *, by_edit: bool) -> ReplacedMemory:
    """A row a keep replaces, as the listing names it: a `high` row with neither its
    text nor its hash, so it is never revised in bulk. `kept_tags` are its own tags with
    the capture's roles, adopted as a keep adopts the capture's."""
    memory_id = str(head.memory_id)
    if head.sensitivity == "high":
        return ReplacedMemory(memory_id=memory_id, by_edit=by_edit)
    text = head.value if isinstance(head.value, str) else json.dumps(head.value)
    return ReplacedMemory(
        memory_id=memory_id,
        content_sha256=hash_text(head.content_sha256),
        value_preview=text[:_PREVIEW_CHARS],
        by_edit=by_edit,
        kept_tags=memory_stage.adopted_tags([*head.tags, *capture_roles], roles=("user",)),
    )


# The other keys a row names; one more is read, so the row's own key can be dropped.
_SAME_TEXT_KEYS = 5


async def _name_same_text(
    ch: Any,
    org: str,
    namespace: str,
    page: list[MemoryProposal],
    scope: ReadFilters,
    visible_to: str | None,
) -> None:
    """Sets `same_text_keys` and `same_text_total` on each row of `page` whose stored
    hash another key's pending proposal inside `scope` holds too, leaving out the
    captures `visible_to` hides: one read for the rows this answer returns, by the
    hashes it serves. A `high` row serves none, so it is never compared, and neither is
    a row whose hash is unset. Unread, no row is marked: the listing never fails on a
    comparison."""
    hashes = sorted({p.content_sha256 for p in page if hash_is_set(p.content_sha256)})
    try:
        groups = await proposals_repo.same_text(ch, org, namespace, hashes, scope, visible_to)
    except Exception as e:  # noqa: BLE001 — the listing never fails on a comparison
        degradations.partial("memory.proposals", "same_text_unread", e)
        log.warning("memory.proposals: same text unreadable for %s: %s", namespace, e)
        return
    for p in page:
        if p.content_sha256 not in groups:
            continue
        count, first = groups[p.content_sha256]
        p.same_text_keys = [key for key in first if key != p.memory_key][:_SAME_TEXT_KEYS]
        # A row decided since it was located is not in its group: the total never falls
        # below the keys named.
        p.same_text_total = max(count - 1, len(p.same_text_keys))


async def _usage_counts(
    ch: Any, org: str, namespace: str, memory_ids: list[str]
) -> dict[str, tuple[int, int, int]] | None:
    """(used, harm, evidence) per memory id from the usage totals; None when unreadable
    (the listing never fails on a counter, and an unread counter is not a zero)."""
    try:
        return await usage_totals(org, namespace, memory_ids, ch=ch)
    except Exception as e:  # noqa: BLE001 — proposals list without usage
        degradations.partial("memory.proposals", "usage_unread", e)
        log.warning("memory.proposals: usage counts unreadable for %s: %s", namespace, e)
        return None


async def _checks(
    ch: Any, org: str, namespace: str, contents: list[tuple[str, str]], scope: ReadFilters
) -> dict[tuple[str, str], ProposalChecks]:
    """The suite checks of each (memory key, stored hash) whose key a regression suite
    covers. None under a scope below the namespace: a result set names no user and no
    session, so a set for another user's content of the key would show in the caller's
    state. None when unreadable: the listing never fails on a counter, and a state that
    was not read is not served."""
    if scope.narrowed:
        return {}
    try:
        read = await suite_checks.for_keys(org, namespace, contents, ch=ch)
    except Exception as e:  # noqa: BLE001 — the listing never fails on a counter
        degradations.partial("memory.proposals", "checks_unread", e)
        log.warning("memory.proposals: suite checks unreadable for %s: %s", namespace, e)
        return {}
    return {content: ProposalChecks(**asdict(c)) for content, c in read.items()}


async def handle_memory_proposal_decide(
    input: MemoryProposalDecideInput,
) -> MemoryProposalDecideOutput:
    from server.memory.app import proposals as _p

    actor = deciding_actor() or "-"
    decider = await _p.decider_for(input.org, input.namespace, input.decision, actor)
    results = await _p.decide(
        input.org,
        input.namespace,
        list(input.memory_keys),
        input.decision,
        actor=actor,
        decider=decider,
        reason=input.reason,
        approved_sha256=input.approved_sha256,
    )
    # The Review queue badge counts the proposals: its cached counts are stale now.
    forget_review_counts(input.org, input.namespace)
    # After the decisions are written: the counts report on an accepted row and hold
    # nothing back. One quote check for the batch, none when no accepted row cites.
    counted = await proposal_citations.checked(
        input.org,
        input.namespace,
        [r.references if r.decided else [] for r in results],
        op="memory.proposal_decide",
    )
    return MemoryProposalDecideOutput(
        decided=sum(1 for r in results if r.decided),
        results=[
            MemoryProposalDecision(
                memory_key=r.memory_key,
                decided=r.decided,
                status=r.status,
                reason=r.reason,
                code=r.code,
                memory_id=r.memory_id,
                self_accepted=r.self_accepted,
                citation_check=check,
            )
            for r, check in zip(results, counted, strict=True)
        ],
    )
