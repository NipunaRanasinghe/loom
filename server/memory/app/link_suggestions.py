"""The link and kind suggestions the suggestion pass made, read and decided in the
caller's read scope: the review list and its count (`memory.suggestions`), the pending
suggestions naming some keys (the chain read), and their acceptance or rejection
(`memory.suggestion_decide`).

A suggestion names its ends by row id, at the revisions it was made from
(`memory_sha256`, `target_sha256`). It is shown only while the caller can read both ends
at those revisions, each served, or held for review where the caller sees the held row;
any other is counted in `hidden` and never named. An end's held state is its current
status. The list and its count leave out a suggestion whose stored `held` column is set
unless the caller sees every held row, so any other caller lists a kept row's
suggestions once that column is cleared.

A suggestion with a `high` end is listed with neither that end's excerpt nor the
suggestion's reason or quote, which copy or paraphrase its text.

A decision reads each id's ends by id in the caller's read scope before any other check,
so an id naming a row the caller cannot read answers `not_found` whatever its state. A
reject records the refusal, whatever the ends hold now. An accept takes the hash the
reviewer read and both ends at the revisions the suggestion was made from, then writes
as the caller, one write per group: every kind, then the structural links, then the
evidence links, then the status of each hypothesis they touch. An edge already live is
accepted as it stands, never written again, since writing a live watched edge again
settles its note. A link is accepted only by a token that reads the whole namespace,
since an edge has no user axis. Every decided version blanks the reason and the quote.
A held row's suggestions follow it: dropped when it is rejected in review, listed to
every member once it is kept. A redaction drops the suggestions bound to the redacted
text and deletes every older version that still holds it.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from itertools import batched, chain
from typing import Any, Final

from server.core.ch import own_write_reads
from server.core.cursors import decode_bound_key, encode_bound_key
from server.core.datetimes import as_aware_utc, naive_utc_now, to_naive_utc
from server.core.error_summary import error_summary
from server.core.errors import ValidationError
from server.core.hashing import hash_text
from server.core.secrets_at_rest import open_sealed, seal
from server.identity.app.request_scope import request_scope
from server.identity.domain.read_scope import ReadFilters, row_in_read_scope
from server.memory.api.models_graph import MemoryLinkInput
from server.memory.api.models_suggestions import (
    MemorySuggestionDecideInput,
    MemorySuggestionsInput,
    MemorySuggestionsOutput,
    Suggestion,
    SuggestionDecided,
    SuggestionEdge,
)
from server.memory.app import capture_review, kind_records, kind_status
from server.memory.app.provenance import deciding_actor, session_owner, writer_actor
from server.memory.domain import link_suggestions as domain
from server.memory.domain import record_kinds, trust
from server.memory.domain.edge_relations import canonical_edge
from server.memory.domain.temporal_sql import PROPOSED_STATUS, SERVED_STATUSES
from server.memory.store import link_suggestions as store
from server.memory.store import operator_edges, reads
from server.memory.store.rows import Identity, MemoryRow
from server.observability import degradations, metrics
from server.settings import settings

log = logging.getLogger(__name__)

# A cursor's position is sealed: the last suggestion a page examined may be one the caller
# cannot read, and its fingerprint hashes that suggestion's keys.
_POSITION = "suggestions.cursor"


@dataclass(frozen=True, slots=True)
class _Shown:
    """A stored suggestion the caller may be shown, with its ends as read."""

    row: Mapping[str, Any]
    memory: MemoryRow
    target: MemoryRow | None


async def heads_in_scope(
    org: str, namespace: str, ids: Iterable[str], scope: ReadFilters, *, strong: bool = False
) -> dict[str, MemoryRow]:
    """The live head of each of `ids` inside `scope`, by id. A suggestion names its ends by
    id, so another identity's row at the same key never answers for one. A deleted row, a
    row no longer the head of its key and a row outside `scope` are absent."""
    heads = await reads.heads_by_ids(org, namespace, sorted(set(ids)), strong=strong)
    return {
        mid: head
        for mid, head in heads.items()
        if row_in_read_scope(scope, head.user_id, head.session_id)
    }


def _me() -> str | None:
    """The caller as a suggestion's owners name them: the person behind the credential.
    None on a server without sign-in, where every row is the one user's."""
    return session_owner() if settings.auth_actually_required() else None


def _seen(row: MemoryRow | None, held_seen: str | None) -> MemoryRow | None:
    """`row`, unless it is held for a review the caller does not see
    (`capture_review.visible_to`: None sees every held row)."""
    if row is None or (
        row.status == PROPOSED_STATUS and held_seen is not None and row.actor != held_seen
    ):
        return None
    return row


def _bound(row: MemoryRow, sha: str) -> bool:
    """Whether an end still holds the revision its suggestion was made from, served or
    held for review."""
    return row.content_sha256 == sha and (
        row.status in SERVED_STATUSES or row.status == PROPOSED_STATUS
    )


def _live(row: MemoryRow | None, sha: str, held_seen: str | None) -> bool:
    """Whether a suggestion's end may be shown: read, at the revision the suggestion was
    made from, and served, or held for review where the caller sees the held row."""
    seen = _seen(row, held_seen)
    return seen is not None and _bound(seen, sha)


def _end_ids(rows: Iterable[Mapping[str, Any]]) -> list[str]:
    return [mid for r in rows for mid in (r["memory_id"], r["target_memory_id"]) if mid]


def _visible(
    rows: Sequence[Mapping[str, Any]],
    ends: Mapping[str, MemoryRow],
    held_seen: str | None,
    limit: int | None = None,
) -> tuple[list[_Shown], int]:
    """The rows whose ends may be shown, in order, up to `limit`, and how many rows were
    examined to find them."""
    shown: list[_Shown] = []
    examined = 0
    for r in rows:
        if limit is not None and len(shown) == limit:
            break
        examined += 1
        memory = ends.get(r["memory_id"])
        target = ends.get(r["target_memory_id"]) if r["target_memory_id"] else None
        if (
            memory is not None
            and _live(memory, r["memory_sha256"], held_seen)
            and (r["type"] == "kind" or _live(target, r["target_sha256"], held_seen))
        ):
            shown.append(_Shown(r, memory, target))
    return shown, examined


def _direction(s: _Shown) -> domain.Direction | None:
    """Which way a link runs from the row it is listed under; None for a kind suggestion."""
    if s.target is None:
        return None
    return "out" if s.row["memory_key"] == s.row["from_key"] else "in"


def _lacking_kinds(s: _Shown) -> list[tuple[MemoryRow, str]]:
    """The ends of an evidence link that do not hold the kind its relation joins, each with
    that kind; none for a kind suggestion or a structural link."""
    kinds = domain.EVIDENCE_KINDS.get(s.row["relation"])
    if kinds is None or s.target is None:
        return []
    ends = (s.memory, s.target) if _direction(s) == "out" else (s.target, s.memory)
    return [
        (end, kind)
        for end, kind in zip(ends, kinds, strict=True)
        if kind and end.memory_type != kind
    ]


def _said_by(r: Mapping[str, Any], me: str | None) -> tuple[str, bool]:
    """Who said the rows a suggestion rests on, and whether it was the caller: the caller
    when the caller's session captured them, else the first capture's writer; nobody when
    the assistant alone said them."""
    owners = list(r["owners"])
    if r["said_by"] == "assistant" or not owners:
        return "", False
    if me is not None and me in owners:
        return trust.subject_of(me), True
    return trust.subject_of(owners[0]), False


def _suggestion(s: _Shown, me: str | None, kind_rows: Sequence[Mapping[str, Any]]) -> Suggestion:
    r, memory, target = s.row, s.memory, s.target
    said_by_person, said_by_you = _said_by(r, me)
    # An end labelled `high` after the suggestion was made keeps its revision, so the
    # stored quote and reason may hold its words.
    high = memory.sensitivity == "high" or (target is not None and target.sensitivity == "high")
    state = record_kinds.state_of(target.memory_type, target.tags) if target is not None else None
    return Suggestion(
        id=r["id"],
        content_sha256=domain.content_sha256(r),
        type=r["type"],
        memory_key=r["memory_key"],
        memory_excerpt="" if memory.sensitivity == "high" else domain.excerpt(memory.value),
        suggested_kind=r["suggested_kind"],
        suggested_status=r["suggested_status"],
        relation=r["relation"],
        direction=_direction(s),
        target_key=r["target_key"],
        target_excerpt=""
        if target is None or target.sensitivity == "high"
        else domain.excerpt(target.value),
        target_kind=state.kind if state else "",
        target_status=state.status if state else "",
        target_set_aside=state.set_aside.reason if state and state.set_aside else "",
        reason="" if high else r["reason"],
        quote="" if high else r["quote"],
        said_by=r["said_by"],
        said_by_person=said_by_person,
        said_by_you=said_by_you,
        workstream=r["workstream"],
        held=memory.status == PROPOSED_STATUS,
        # A pending kind suggestion on the very row and revision the link needs a kind on.
        needs_kind=[
            k["id"]
            for end, kind in _lacking_kinds(s)
            for k in kind_rows
            if k["type"] == "kind"
            and k["suggested_kind"] == kind
            and k["memory_id"] == end.memory_id
            and k["memory_sha256"] == end.content_sha256
        ],
        suggested_at=as_aware_utc(r["suggested_at"]),
        expires_at=as_aware_utc(r["expires_at"]),
    )


def _cursor_scope(org: str, namespace: str, scope: ReadFilters) -> tuple[str, ...]:
    """What a cursor of this list is bound to: the op, the namespace and the caller's read
    scope. A cursor sent with other filters reads on from the same point under them."""
    return (
        "memory.suggestions",
        org,
        namespace,
        scope.scope,
        scope.user_id or "",
        scope.session_id or "",
    )


def _cursor(bound: tuple[str, ...], row: Mapping[str, Any]) -> str:
    """The cursor that reads on after `row`: its `suggested_at` and fingerprint, sealed."""
    at = as_aware_utc(row["suggested_at"]).isoformat()
    return encode_bound_key(bound, seal(_POSITION, json.dumps([at, hash_text(row["fingerprint"])])))


def _after(cursor: str, bound: tuple[str, ...]) -> tuple[datetime, str] | None:
    """The position (`suggested_at`, fingerprint) a cursor of this list names. The cursor
    MAC and the seal are both keyed by the root secret, so a position that opens is one
    `_cursor` wrote."""
    if not cursor:
        return None
    try:
        position = open_sealed(_POSITION, decode_bound_key(cursor, bound))
    except ValidationError:
        position = None
    if position is None:
        raise ValidationError(
            "cursor is not one memory.suggestions answered for this request; read the first "
            "page without it",
            reason="bad_cursor",
        )
    at, fingerprint = json.loads(position)
    return to_naive_utc(datetime.fromisoformat(at)), fingerprint


async def _listed(
    org: str, namespace: str, shown: Sequence[_Shown], me: str | None, now: datetime
) -> list[Suggestion]:
    """`shown` as the answer lists them, with `needs_kind` filled from one read of the kind
    suggestions on the ends that lack a kind, whichever keys the caller asked for. No
    statement when no end lacks one."""
    lacking = sorted({end.memory_key for s in shown for end, _ in _lacking_kinds(s)})
    kind_rows = await store.pending_for_keys(org, namespace, lacking, now=now, kinds_only=True)
    return [_suggestion(s, me, kind_rows) for s in shown]


async def _readable_keys(
    org: str, namespace: str, keys: list[str], scope: ReadFilters
) -> list[str]:
    """Those of `keys` that hold a row inside `scope`."""
    anyone = Identity(org=org, namespace=namespace, agent="*", user_id="*", session_id="*")
    return sorted({r.memory_key for r in await reads.get_many_by_keys(anyone, keys, scope=scope)})


async def list_page(
    org: str, namespace: str, input: MemorySuggestionsInput
) -> MemorySuggestionsOutput:
    """One page of the pending suggestions the filters match, newest first, with their
    whole count; or the count alone. The page scans at most `LIST_SCAN` stored
    suggestions, and its cursor reads on after the last one it examined, so a caller who
    cannot read most ends still moves through the list."""
    now = naive_utc_now()
    scope = request_scope()
    me = _me()
    held_seen = await capture_review.visible_to(org, namespace)
    keys: list[str] = []
    if input.memory_keys:
        # A key the caller cannot read counts nothing, as a missing one does.
        keys = await _readable_keys(org, namespace, sorted(set(input.memory_keys)), scope)
        if not keys:
            return MemorySuggestionsOutput()
    filters: dict[str, Any] = {
        "now": now,
        "owner": me if input.mine else None,
        "since": to_naive_utc(input.since),
        "keys": keys,
        "workstream": input.workstream,
        # A held row's suggestions are read only for who sees every held row.
        "include_held": held_seen is None,
    }
    if input.count_only:
        return MemorySuggestionsOutput(total=await store.pending_count(org, namespace, **filters))
    bound = _cursor_scope(org, namespace, scope)
    rows = await store.pending_page(
        org, namespace, **filters, after=_after(input.cursor, bound), scan=domain.LIST_SCAN
    )
    total, ends = await asyncio.gather(
        store.pending_count(org, namespace, **filters),
        heads_in_scope(org, namespace, _end_ids(rows), scope),
    )
    shown, examined = _visible(rows, ends, held_seen, input.limit)
    more = examined < len(rows) or len(rows) == domain.LIST_SCAN
    last = rows[examined - 1] if more else None
    return MemorySuggestionsOutput(
        suggestions=await _listed(org, namespace, shown, me, now),
        total=total,
        next_cursor="" if last is None else _cursor(bound, last),
        hidden=examined - len(shown),
    )


async def pending_for_keys(org: str, namespace: str, keys: Sequence[str]) -> list[Suggestion]:
    """The live pending suggestions naming one of `keys` at either end that the caller may
    be shown, newest first, as the store's key read answers them. Any other is left out
    uncounted: the chain read counts the rows the caller cannot read itself."""
    now = naive_utc_now()
    rows = await store.pending_for_keys(org, namespace, keys, now=now)
    if not rows:
        return []
    held_seen = await capture_review.visible_to(org, namespace)
    ends = await heads_in_scope(org, namespace, _end_ids(rows), request_scope())
    return await _listed(org, namespace, _visible(rows, ends, held_seen)[0], _me(), now)


# The metric event each decided state counts as.
_EVENTS: Final[Mapping[str, str]] = {
    "accepted": "accepted",
    "rejected": "rejected",
    "stale": "dropped",
    "dropped": "dropped",
}


def _counted(versions: Iterable[Mapping[str, Any]]) -> None:
    """Count the suggestion versions written, by their state's event, type and relation."""
    counts = Counter((_EVENTS[v["state"]], v["type"], v["relation"]) for v in versions)
    for (event, type_, relation), n in counts.items():
        metrics.record_link_suggestions(event, type=type_, relation=relation, n=n)


def _required_kinds(edge: tuple[str, str, str]) -> list[tuple[str, str]]:
    """The kind each end of an evidence edge must hold, by key: the hypothesis it settles,
    and the experiment of `tests`. Empty for a structural edge."""
    from_key, to_key, relation = edge
    from_kind, to_kind = domain.EVIDENCE_KINDS.get(relation, ("", ""))
    return [(key, kind) for key, kind in ((from_key, from_kind), (to_key, to_kind)) if kind]


@dataclass
class _Call:
    """One decision: who decides, and the answers and suggestion versions it makes."""

    org: str
    namespace: str
    input: MemorySuggestionDecideInput
    now: datetime
    decider: str
    out: dict[str, SuggestionDecided] = field(default_factory=dict)
    versions: list[dict[str, Any]] = field(default_factory=list)

    def undecided(self, r: Mapping[str, Any], code: str) -> None:
        """Answer that `r` is left as it is, for `code`; `row_changed` writes it stale."""
        state = str(r["state"])
        if code == "row_changed":
            self.versions.append(
                store.suggestion_version(
                    r, state="stale", now=self.now, decided_at=self.now, decision_code=code
                )
            )
            state = "stale"
        self.out[r["id"]] = SuggestionDecided(id=r["id"], decided=False, state=state, code=code)

    def decided(
        self, r: Mapping[str, Any], state: domain.SuggestionState, answer: SuggestionDecided
    ) -> None:
        """Record `r` decided: its version in `state`, naming the decider and the note."""
        self.versions.append(
            store.suggestion_version(
                r,
                state=state,
                now=self.now,
                decided_by=self.decider,
                decided_at=self.now,
                decision_note=self.input.note,
            )
        )
        self.out[r["id"]] = answer


def _picked(
    ids: Sequence[str], stored: Sequence[Mapping[str, Any]], approved: Mapping[str, str]
) -> dict[str, Mapping[str, Any] | None]:
    """The stored suggestion each id names: of two whose fingerprints share the id, the
    one the reviewer's hash names, else the first."""
    by_id: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for r in stored:
        by_id[r["id"]].append(r)
    return {
        sid: next(
            (r for r in by_id[sid] if domain.content_sha256(r) == approved.get(sid)),
            by_id[sid][0] if by_id[sid] else None,
        )
        for sid in ids
    }


def _code(
    r: Mapping[str, Any],
    memory: MemoryRow | None,
    target: MemoryRow | None,
    input: MemorySuggestionDecideInput,
    now: datetime,
    scope: ReadFilters,
) -> str:
    """Why a found suggestion is left as it is, in the codes' order; "" when a reject
    records it or an accept goes on to write it. Every code but `not_found` tells the id
    exists, so the ends are checked first; then the state and the expiry, before the hash,
    which every decided version changes by blanking the text."""
    if memory is None or (r["type"] == "link" and target is None):
        return "not_found"
    if r["state"] != "pending":
        return "not_pending"
    if r["expires_at"] <= now:
        return "expired"
    sha = input.approved_sha256.get(r["id"])
    if input.decision == "reject":
        # A reject refuses the pair, which the fingerprint holds whatever the text.
        return "changed" if sha is not None and sha != domain.content_sha256(r) else ""
    if sha != domain.content_sha256(r):
        return "changed"
    if not _bound(memory, r["memory_sha256"]) or (
        target is not None and not _bound(target, r["target_sha256"])
    ):
        return "row_changed"
    if PROPOSED_STATUS in (memory.status, target.status if target else ""):
        return "row_held"
    # An edge has no user axis: it reaches every identity's rows at its keys.
    if r["type"] == "link" and scope.narrowed:
        return "not_permitted"
    if r["type"] == "kind" and not kind_records.may_write(
        memory.user_id, scope=scope, declared_user=input.user_id
    ):
        return "not_permitted"
    return ""


async def decide(
    org: str, namespace: str, input: MemorySuggestionDecideInput
) -> list[SuggestionDecided]:
    """Accept or reject each suggestion `input.ids` names, one answer per id in the order
    sent. The writes are a fixed number whatever the ids: a reject records the refusal
    first, so a failed version insert leaves the id pending and the pair refused."""
    now, scope = naive_utc_now(), request_scope()
    call = _Call(org, namespace, input, now, decider=deciding_actor())
    held_seen = await capture_review.visible_to(org, namespace)
    ids = list(dict.fromkeys(input.ids))
    # Read sequentially, as every read that decides a write: a retry must see its own
    # earlier decision.
    with own_write_reads():
        picked = _picked(ids, await store.by_ids(org, namespace, ids), input.approved_sha256)
    found = [r for r in picked.values() if r is not None]
    ends = await heads_in_scope(org, namespace, _end_ids(found), scope, strong=True)
    refusals: list[dict[str, Any]] = []
    queue: list[tuple[Mapping[str, Any], MemoryRow, MemoryRow | None]] = []
    for sid in ids:
        r = picked[sid]
        if r is None:
            call.out[sid] = SuggestionDecided(id=sid, decided=False, code="not_found")
            continue
        memory = _seen(ends.get(r["memory_id"]), held_seen)
        target = _seen(ends.get(r["target_memory_id"]), held_seen) if r["type"] == "link" else None
        code = _code(r, memory, target, input, now, scope)
        if code == "not_found":
            call.out[sid] = SuggestionDecided(id=sid, decided=False, code=code)
        elif code:
            if code == "expired":
                metrics.record_link_suggestions("expired", type=r["type"], relation=r["relation"])
            call.undecided(r, code)
        elif input.decision == "reject":
            call.decided(r, "rejected", SuggestionDecided(id=sid, decided=True, state="rejected"))
            refusals.append(store.rejection_row(r, now=now))
        else:
            assert memory is not None  # `_code` answers not_found without it
            queue.append((r, memory, target))
    if queue:
        await _accept(call, queue, scope)
    await store.put_rejections(refusals)
    await store.put_suggestions(call.versions)
    _counted(call.versions)
    return [call.out[sid] for sid in ids]


@dataclass
class _Accepted:
    """What an accept stands on as its groups write: the kind each end's key holds, stored
    then as adopted, each id's answer once its effect stands, and the ids whose answer
    waits on each hypothesis key's status."""

    kind_at: dict[str, str]
    done: dict[str, SuggestionDecided] = field(default_factory=dict)
    recheck: defaultdict[str, list[str]] = field(default_factory=lambda: defaultdict(list))


async def _accept(
    call: _Call,
    queue: Sequence[tuple[Mapping[str, Any], MemoryRow, MemoryRow | None]],
    scope: ReadFilters,
) -> None:
    """Write the accepted suggestions as the caller, one write per group: the kinds, the
    structural links, the evidence links, then the status of every hypothesis they touch.
    A group whose write fails answers `write_failed` for its own ids, and the others stand.
    The rule `memory.link` and `experiment.record` keep holds here too, while the kinds gate
    is open: a planned experiment neither supports nor refutes."""
    writer = writer_actor()
    edges = {r["id"]: _edge(r) for r, _, _ in queue if r["type"] == "link"}
    with own_write_reads():
        live = {
            (e["from_key"], e["to_key"], e["relation"])
            for e in await operator_edges.live_between(
                call.org, call.namespace, list(edges.values())
            )
        }
    acc = _Accepted(
        kind_at={end.memory_key: end.memory_type for _, m, t in queue for end in (m, t) if end}
    )
    gate = (
        any(r["type"] == "kind" or r["relation"] in domain.EVIDENCE for r, _, _ in queue)
        and await kind_records.kinds_open()
    )
    kinds = [(r, m) for r, m, _ in queue if r["type"] == "kind"]
    if gate:
        kinds = await _not_planned_over_outcomes(call, kinds)
    if kinds:
        await _adopt(call, kinds, acc, writer)
    planned = await _planned_sources(call, edges.values(), scope) if gate else set()
    for group in (domain.STRUCTURAL, domain.EVIDENCE):
        await _link(
            call, [r for r, _, _ in queue if r["relation"] in group], edges, live, planned, acc
        )
    rows = {r["id"]: r for r, _, _ in queue}
    if acc.recheck and gate:
        await _recompute(call, acc, rows, writer)
    for sid, answer in acc.done.items():
        call.decided(rows[sid], "accepted", answer)


async def _adopt(
    call: _Call, kinds: list[tuple[Mapping[str, Any], MemoryRow]], acc: _Accepted, writer: str
) -> None:
    """Set the accepted kinds in one write. A row that took another kind or text answers
    `row_changed`; a failed write answers `write_failed` and the links still write."""
    try:
        got = await kind_records.adopt_kinds(
            call.org,
            call.namespace,
            [(m, r["suggested_kind"], r["suggested_status"]) for r, m in kinds],
            actor=writer,
        )
    except Exception as e:  # noqa: BLE001 — the links of this call still write
        log.warning(
            "suggested kinds not adopted in %s/%s: %s", call.org, call.namespace, error_summary(e)
        )
        for r, _ in kinds:
            call.undecided(r, "write_failed")
        return
    for r, m in kinds:
        adopted = got.get(str(m.memory_id))
        if adopted is None or adopted.kind != r["suggested_kind"]:
            call.undecided(r, "row_changed")
            continue
        acc.kind_at[m.memory_key] = adopted.kind
        acc.done[r["id"]] = SuggestionDecided(
            id=r["id"], decided=True, state="accepted", recorded_kind=adopted.kind
        )
        if adopted.kind == "hypothesis":
            acc.recheck[m.memory_key].append(r["id"])


async def _link(
    call: _Call,
    group: Sequence[Mapping[str, Any]],
    edges: Mapping[str, tuple[str, str, str]],
    live: set[tuple[str, str, str]],
    planned: set[str],
    acc: _Accepted,
) -> None:
    """Write one group's accepted links in one insert, as `memory.link` writes an edge with
    no live row. A link whose end lacks its kind answers `needs_kind`, and an outcome link
    from a planned experiment `planned_has_outcome`. A live edge is accepted as it stands:
    writing it again would settle its note."""
    from server.memory.app.ops import edge_author, edge_row, link_edge

    batch: list[Mapping[str, Any]] = []
    for r in group:
        edge = edges[r["id"]]
        from_key, _, relation = edge
        if any(acc.kind_at.get(key) != kind for key, kind in _required_kinds(edge)):
            call.undecided(r, "needs_kind")
        elif relation in record_kinds.OUTCOME_RELATIONS and from_key in planned:
            call.undecided(r, "planned_has_outcome")
        else:
            batch.append(r)
    if new := [r for r in batch if edges[r["id"]] not in live]:
        author = edge_author()
        try:
            await link_edge(
                *(
                    edge_row(_link_input(call, r, edges[r["id"]]), *edges[r["id"]], author)
                    for r in new
                )
            )
        except Exception as e:  # noqa: BLE001 — one group's write must not undo the others
            log.warning(
                "suggested links not written in %s/%s: %s",
                call.org,
                call.namespace,
                error_summary(e),
            )
            for r in new:
                call.undecided(r, "write_failed")
            failed = {r["id"] for r in new}
            batch = [r for r in batch if r["id"] not in failed]
    for r in batch:
        from_key, to_key, relation = edges[r["id"]]
        acc.done[r["id"]] = SuggestionDecided(
            id=r["id"],
            decided=True,
            state="accepted",
            edge=SuggestionEdge(from_key=from_key, to_key=to_key, relation=relation),
        )
        if relation in domain.EVIDENCE:
            acc.recheck[to_key].append(r["id"])


async def _recompute(
    call: _Call, acc: _Accepted, rows: Mapping[str, Mapping[str, Any]], writer: str
) -> None:
    """Set the status of every hypothesis the accept touched, `EDGE_KEYS` keys a call.
    Edges found live and kinds found adopted count too, so a retry after a failed part
    sets the status; a failed part answers `write_failed` for its own ids."""
    for part in batched(sorted(acc.recheck), operator_edges.EDGE_KEYS):
        try:
            await kind_status.recompute(call.org, call.namespace, part, actor=writer)
        except Exception as e:  # noqa: BLE001 — the edges and kinds stand; their ids stay pending, so a retry recomputes
            log.warning(
                "hypothesis status not set in %s/%s: %s",
                call.org,
                call.namespace,
                error_summary(e),
            )
            for sid in chain.from_iterable(acc.recheck[key] for key in part):
                acc.done.pop(sid, None)
                call.undecided(rows[sid], "write_failed")


def _edge(r: Mapping[str, Any]) -> tuple[str, str, str]:
    """A link suggestion's edge as `memory.link` stores it: `(from_key, to_key, relation)`."""
    e = canonical_edge(r["from_key"], r["to_key"], r["relation"])
    return e.from_key, e.to_key, e.relation


def _link_input(call: _Call, r: Mapping[str, Any], edge: tuple[str, str, str]) -> MemoryLinkInput:
    """What `memory.link` takes to write an accepted link with no live edge: keys only,
    never the model's reason, since an edge's text has no user-axis erasure."""
    from_key, to_key, relation = edge
    return MemoryLinkInput(
        org=call.org,
        namespace=call.namespace,
        from_key=from_key,
        to_key=to_key,
        relation=relation,
        label="suggested",
        explanation="",
        evidence=[f"suggestion:{r['id']}", f"capture:{r['capture_id']}"],
        confidence=1.0,
    )


# A kind suggestion of an experiment not run yet.
_PLANNED: Final = ("experiment", "planned")


async def _not_planned_over_outcomes(
    call: _Call, kinds: list[tuple[Mapping[str, Any], MemoryRow]]
) -> list[tuple[Mapping[str, Any], MemoryRow]]:
    """`kinds` but each `experiment (planned)` on a key with a live supports, validates or
    refutes edge out, which answers `planned_has_outcome`, as `experiment.record` refuses
    a planned record over one. No read without such a kind."""
    plans = [(r, m) for r, m in kinds if (r["suggested_kind"], r["suggested_status"]) == _PLANNED]
    if not plans:
        return kinds
    with own_write_reads():
        stored = await operator_edges.edge_rows_out(
            call.org,
            call.namespace,
            sorted({m.memory_key for _, m in plans}),
            relations=record_kinds.OUTCOME_RELATIONS,
        )
    outcomes = {str(e["from_key"]) for e in stored if e["tombstoned_at"] is None}
    refused = {r["id"] for r, m in plans if m.memory_key in outcomes}
    for r, _ in plans:
        if r["id"] in refused:
            call.undecided(r, "planned_has_outcome")
    return [(r, m) for r, m in kinds if r["id"] not in refused]


async def _planned_sources(
    call: _Call, edges: Iterable[tuple[str, str, str]], scope: ReadFilters
) -> set[str]:
    """The `from_key`s of the outcome links among `edges` whose experiment rows the caller
    can read are all planned, as `memory.link` refuses them: a planned kind this call
    adopted included, since the read follows its write. A key with no readable experiment
    row passes, and the read tells nothing of a row the caller cannot read."""
    froms = sorted({f for f, _, rel in edges if rel in record_kinds.OUTCOME_RELATIONS})
    if not froms:
        return set()
    with own_write_reads():
        heads = await reads.kind_heads(call.org, call.namespace, froms, scope=scope)
    experiments = [h for h in heads if h.memory_type == "experiment"]
    done = {
        h.memory_key
        for h in experiments
        if not record_kinds.planned_experiment(h.memory_type, h.tags)
    }
    return {h.memory_key for h in experiments} - done


async def drop_for_rows(org: str, namespace: str, memory_ids: Sequence[str], *, code: str) -> None:
    """Drop the pending suggestions whose new-row end is one of `memory_ids`, for `code`:
    a held row rejected in review, whose suggestions nobody may accept."""
    try:
        # Read sequentially, as every read that decides a write: a version written over a
        # decision this replica has not seen yet would undo it.
        with own_write_reads():
            rows = await store.pending_for_rows(org, namespace, memory_ids)
        now = naive_utc_now()
        dropped = [
            store.suggestion_version(r, state="dropped", now=now, decision_code=code) for r in rows
        ]
        await store.put_suggestions(dropped)
    except Exception as e:  # noqa: BLE001 — a rejected capture stays rejected; the read filter hides its suggestions
        log.warning(
            "suggestions of rejected rows not dropped in %s/%s: %s",
            org,
            namespace,
            error_summary(e),
        )
        degradations.partial("memory.proposal_decide", "suggestions_not_dropped", type(e).__name__)
        return
    _counted(dropped)


async def release_held(org: str, namespace: str, memory_ids: Sequence[str]) -> None:
    """Clear `held` on the pending suggestions whose new-row end is one of `memory_ids`: a
    held row kept in review, whose suggestions every member of the namespace now lists."""
    try:
        # Read sequentially, as `drop_for_rows`: a stale read would undo a reject.
        with own_write_reads():
            rows = [
                r for r in await store.pending_for_rows(org, namespace, memory_ids) if r["held"]
            ]
        now = naive_utc_now()
        await store.put_suggestions(
            [store.suggestion_version(r, state="pending", now=now, held=0) for r in rows]
        )
    except Exception as e:  # noqa: BLE001 — a kept capture stays kept; its suggestions list to whoever sees every held row
        log.warning(
            "suggestions of kept rows not released in %s/%s: %s", org, namespace, error_summary(e)
        )
        degradations.partial("memory.proposal_decide", "suggestions_not_released", type(e).__name__)


async def scrub_redacted(org: str, namespace: str, memory_key: str, sha256: str) -> int:
    """Drop the pending suggestions bound to the redacted revision `sha256` of `memory_key`
    at either end, with their reason and quote blanked, then delete every older version
    that still holds them, a retry's included; the count dropped. Raises: a redaction that
    left the text in place is not done."""
    # Read sequentially, as `drop_for_rows`: a stale read would drop a decided suggestion.
    with own_write_reads():
        rows = await store.pending_naming(org, namespace, memory_key, sha256)
    now = naive_utc_now()
    dropped = [
        store.suggestion_version(r, state="dropped", now=now, decision_code="redacted")
        for r in rows
    ]
    await store.put_suggestions(dropped)
    await store.purge_redacted_text(org, namespace, memory_key, sha256)
    _counted(dropped)
    return len(dropped)
