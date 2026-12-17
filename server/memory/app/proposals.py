"""Fact proposals: written for trial, decided on graded outcomes.

A proposal is a `loom.memory` row with `status='proposed'`. The served set
leaves it out (`temporal_sql.SERVED_STATUSES`); a read that passes
`include_proposed` gets it, and a run that relies on it names it in
`run.complete(memories_used=…)`. When a run is graded (`run.grade`), every
proposal among its `memories_used` gains a pass or a fail. The counts are
derived, never stored: `graded_counts` reads them from `loom.agent_runs`,
where a regrade replaces the run's verdict, so a count can never drift from
the grades it was made of.

An authenticated human administrator independent of the proposer accepts with
`memory.proposal_decide`. Where the namespace's review rule is off, the proposer accepts
their own proposal too on their own call (`reviewers.reviews_own`): such an acceptance
attests nothing, and its audit rows say `self_accepted`. On a single-user server only
this machine reaches, the one user does, from the HTTP op transport, with no proposer to
be independent of (`reviewers.Reviewer.single_user`), and its audit rows say
`single_user`. An administrator rejects and reopens any proposal. In a namespace that is
the caller's own (`capture_review.own`), a writer also keeps, drops and reopens the
session memories it wrote (captures, `server.memory.domain.capture_review`): its keep
attests nothing and its audit rows say `self_review` (`Decider`). The namespace's
automatic policy only rejects proposals at `reject_after_fails` fails (0 = never). Pass
thresholds mark a proposal ready for review. A decision writes a full version and
mirrors its status and tags onto embeddings.

Where the regression suite that covers a proposal's key is required, an acceptance
also needs the suite's checks satisfied for the exact content accepted, at the suite's
current revision (`_required_checks`). Satisfied checks accept nothing: every other
refusal still applies.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import Any, Literal

from fastapi import HTTPException

from server.core.ch import sequential_reads
from server.core.errors import ChecksRequiredError, ValidationError
from server.core.hashing import hash_text, sha256_value
from server.core.repo_base import query_all_sliced
from server.core.ttl_cache import TtlCache
from server.identity.app.reviewers import NotAReviewer, Reviewer, reviewer_subjects, reviews_own
from server.identity.domain.read_scope import WHOLE_NAMESPACE, ReadFilters, scope_and
from server.knowledge.app import suite_checks
from server.knowledge.domain import citation_pointer
from server.memory.app import graph_write_marks, webhooks
from server.memory.domain import proposal_triage as triage
from server.memory.domain.capture_review import is_capture, live_peers, split_peers
from server.memory.domain.proposal_policy import ProposalPolicy, parse_policy
from server.memory.domain.temporal_sql import VALUE_STATUSES
from server.memory.domain.trust import hash_is_set, is_valid_actor, subject_of
from server.observability import degradations
from server.settings import settings

log = logging.getLogger(__name__)

PROPOSED = "proposed"
REJECTED = "rejected"
Decision = Literal["accept", "reject", "reopen"]
# A decision that attests nothing, named as its audit row marks it: the writer's keep of
# its own capture, and an acceptance by the proposer where the review rule is off.
SELF_REVIEW = "self_review"
SELF_ACCEPTED = "self_accepted"

# The 403s of a caller who may decide no row. Every refusal is one answer: it does not
# say which test failed.
_ACCEPT_REFUSED = "A human administrator must review the proposal."
_DECIDE_REFUSED = (
    "An administrator of the namespace decides its proposals; in a namespace that is yours "
    "alone, you decide the session memories you wrote."
)


@dataclass(frozen=True)
class Decider:
    """Who decides, read once per call (`decider_for`).

    - `reviewer`: an attesting reviewer, an independent person with ADMIN or the single
      user; read for an accept only.
    - `admin`: ADMIN on the namespace, or the single user; rejects and reopens any row.
    - `own_actor`: the caller's actor where the namespace is its own, else ''; it decides
      the captures that actor wrote (rule (c)).
    - `internal`: a server pass that chose its rows itself (owner policy, capture expiry);
      it never accepts."""

    reviewer: Reviewer | None = None
    admin: bool = False
    own_actor: str = ""
    internal: bool = False

    @property
    def writer_only(self) -> bool:
        """Decides only the captures `own_actor` wrote: an own namespace, no admin reach."""
        return bool(self.own_actor) and not self.admin and self.reviewer is None


INTERNAL = Decider(internal=True)


async def decider_for(org: str, namespace: str, decision: Decision, actor: str) -> Decider:
    """The caller of `memory.proposal_decide`, deciding under `actor`. A failed grant or
    alias read raises, refusing the call."""
    from server.auth import context
    from server.auth.authz import CachedGate
    from server.auth.single_user import single_user_person
    from server.memory.app import capture_review
    from server.memory.app.provenance import deciding_actor
    from server.operations.base import Role

    auth = context.current_auth()
    reviewer = None
    if decision == "accept":
        try:
            reviewer = await reviewer_subjects(org, namespace, actor)
        except NotAReviewer:
            reviewer = None
    # single_user_person() is a str, '' for anyone but the single user: test its truth.
    admin = (
        reviewer is not None
        or bool(single_user_person())
        or (auth is not None and await CachedGate(auth, org).admits(namespace, Role.ADMIN))
    )
    own = bool(actor) and actor == deciding_actor() and await capture_review.own(org, namespace)
    return Decider(reviewer=reviewer, admin=admin, own_actor=actor if own else "")


def _forbidden(message: str) -> HTTPException:
    return HTTPException(status_code=403, detail={"code": "AUTH_INSUFFICIENT", "message": message})


def _gate(decision: Decision, decider: Decider) -> None:
    """Refuse a caller who may decide no row, before any read (fail closed)."""
    if decider.internal:
        if decision == "accept":
            raise ValueError("a server pass never accepts a proposal")
        return
    if decision == "accept" and decider.reviewer is None and not decider.own_actor:
        raise _forbidden(_ACCEPT_REFUSED)
    if decision != "accept" and not decider.admin and not decider.own_actor:
        raise _forbidden(_DECIDE_REFUSED)


# (org, namespace) -> (read's start, its policy); the reader checks the start against the
# live TTL too.
_POLICY_CACHE: TtlCache[tuple[str, str], tuple[float, ProposalPolicy]] = TtlCache(
    lambda: settings.memory_proposals_policy_ttl_s, name="memory.proposal_policies", maxsize=50_000
)


async def policy_for(
    org: str, namespace: str, *, ch: Any = None, fresh: bool = False
) -> ProposalPolicy:
    """The namespace's policy, cached a minute per process (`fresh` skips the
    cache: a decision path reads the owner's current rule)."""
    key = (org, namespace)
    hit = _POLICY_CACHE.get(key)
    now = time.monotonic()
    if hit is not None and not fresh and now - hit[0] < settings.memory_proposals_policy_ttl_s:
        return hit[1]
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    try:
        row = await ch.query_one(
            """
            SELECT proposal_policy FROM loom.namespaces FINAL
            WHERE org = {org:String} AND namespace = {ns:String}
            LIMIT 1
            """,
            params={"org": org, "ns": namespace},
        )
    except Exception as e:  # noqa: BLE001 — unreadable reads as manual
        log.warning("proposals: policy read failed for %s/%s: %s", org, namespace, e)
        return ProposalPolicy()
    policy = parse_policy((row or {}).get("proposal_policy"))
    _POLICY_CACHE.put(key, (now, policy), started=now)
    return policy


def invalidate_policy(org: str, namespace: str) -> None:
    _POLICY_CACHE.pop((org, namespace), None)


@dataclass(frozen=True)
class GradedCounts:
    """The graded runs of one key: the passes and fails of the runs that started at or
    after the key's floor, the newest grade among them, and the runs before the floor,
    which are set aside."""

    passes: int = 0
    fails: int = 0
    last_graded_at: str = ""
    set_aside: int = 0


# A run counts when it started in the floor's second or later: a version's write time
# holds whole seconds. The floor of a key with none is 0, which every run is at or after.
_GRADED_COUNTS_SQL = """
    WITH {pairs:Array(Tuple(String, UInt32))} AS pairs,
         arrayMap(p -> p.1, pairs) AS ks, arrayMap(p -> p.2, pairs) AS fs
    SELECT key,
           countIf(grade = 'pass' AND at >= floor) AS passes,
           countIf(grade = 'fail' AND at >= floor) AS fails,
           countIf(at < floor) AS set_aside,
           toString(maxIf(graded_at, at >= floor)) AS last_graded_at
    FROM (
        SELECT key, grade, graded_at, toUnixTimestamp(started_at) AS at,
               fs[indexOf(ks, key)] AS floor
        FROM loom.agent_runs FINAL
        ARRAY JOIN memories_used AS key
        WHERE org = {org:String} AND namespace = {ns:String}
          AND grade IN ('pass', 'fail') AND has(ks, key)"""


async def graded_counts(
    ch: Any,
    org: str,
    namespace: str,
    keys: list[str],
    scope: ReadFilters,
    *,
    floors: Mapping[str, int] | None = None,
) -> dict[str, GradedCounts]:
    """Graded runs inside `scope` that relied on each key: `memories_used` of every
    such run with a pass / fail grade. A run counts once per key. `floors` gives, in
    epoch seconds, when the current text of a key's proposal was written (`text_floors`):
    a run that started before it is set aside and counts as neither a pass nor a fail.
    Each key is bound with its floor, a slice at a time, so a full listing of long keys
    stays under the field limit; a key is in one slice, which answers its whole count."""
    wanted = sorted({k for k in keys if k})
    if not wanted:
        return {}
    pairs = [(k, int((floors or {}).get(k, 0))) for k in wanted]
    params: dict[str, Any] = {"org": org, "ns": namespace, "pairs": pairs}
    sql = f"{_GRADED_COUNTS_SQL}{scope_and(scope, params)}\n    )\n    GROUP BY key"
    rows = await query_all_sliced(ch, sql, params, "pairs")
    return {
        str(r["key"]): GradedCounts(
            passes=int(r.get("passes") or 0),
            fails=int(r.get("fails") or 0),
            last_graded_at=str(r.get("last_graded_at") or ""),
            set_aside=int(r.get("set_aside") or 0),
        )
        for r in rows
    }


async def text_floors(
    ch: Any, org: str, namespace: str, rows: Iterable[Mapping[str, Any]]
) -> dict[str, int]:
    """For each key of the pending `rows` that held other text before, the floor of its
    graded counts in epoch seconds: when the row's current text was first written in its
    present unbroken run of versions (`proposals_repo.text_floors`). Each row names its
    `agent`, `user_id`, `session_id`, `memory_key` and stored `content_sha256`. A key
    that never held other text has no entry, and neither has a row with no stored hash:
    every run of such a key counts. The graded counts are by key, so when several pending
    rows share one the latest floor among them decides. A history that cannot be read
    raises: counts of unknown text are not served."""
    from server.memory.store import proposals as proposals_repo

    identities = sorted(
        {
            (str(r["agent"]), str(r["user_id"]), str(r["session_id"]), str(r["memory_key"]), sha)
            for r in rows
            # A fixed-width hash read as text keeps its padding.
            if hash_is_set(sha := hash_text(r.get("content_sha256")).rstrip("\x00"))
        }
    )
    floors: dict[str, int] = {}
    # A key's rows may fall in two slices of the read, so the latest is taken here.
    for key, floor in await proposals_repo.text_floors(ch, org, namespace, identities):
        floors[key] = max(floors.get(key, 0), floor)
    return floors


def policy_verdict(
    policy: ProposalPolicy, counts: GradedCounts
) -> Literal["accept", "reject"] | None:
    """What the policy's thresholds say about one proposal (whatever the
    mode — `memory.proposals` shows it as `ready`). Rejection is checked
    first: a proposal that crossed the fail limit is never accepted."""
    if policy.reject_after_fails and counts.fails >= policy.reject_after_fails:
        return "reject"
    if counts.passes >= policy.min_passes and counts.fails <= policy.max_fails:
        return "accept"
    return None


@dataclass
class DecideResult:
    memory_key: str
    decided: bool
    status: str  # the row's status after the call ('' when not found)
    reason: str = ""  # why nothing changed
    code: str = ""  # the name of `reason` (`proposal_triage`), '' when decided
    memory_id: str = ""  # the row decided or judged ('' when none)
    self_accepted: bool = False  # its proposer accepted it (`SELF_ACCEPTED`)
    # The references an accepted row keeps to the documents it cites, as stored.
    references: list[dict[str, Any]] = field(default_factory=list)


def _undecided(
    key: str,
    code: str,
    row: Any = None,
    checks: suite_checks.Checks | None = None,
    *,
    status: str = PROPOSED,
) -> DecideResult:
    """`key` left as it is under `code`, in `status` (`rejected` for a reopen); `row` is
    the row that was judged, when one was, and `checks` the checks of its content, which
    word `checks_required`."""
    memory_id = "" if row is None else str(row.memory_id)
    if code == triage.CHECKS_REQUIRED and checks is not None:
        reason = triage.checks_reason(
            checks.suite, checks.revision, checks.state, checks.failed, checks.unavailable
        )
    else:
        reason = triage.REASONS[code]
    return DecideResult(key, False, status, reason, code, memory_id)


async def _required_checks(
    org: str, namespace: str, picked: dict[str, Any], decision: Decision, *, ch: Any
) -> dict[str, suite_checks.Checks]:
    """The suite checks of each picked row's content, by key, for an acceptance: the
    state of the hash an acceptance binds, under the suite that covers the key. Empty for
    a rejection, which reads no suite. Both reads are sequentially consistent, so a
    failing set or a revision another replica just wrote is seen; a read that fails
    fails the call, and nothing is accepted on checks that were not read."""
    if decision != "accept":
        return {}
    hashes = {
        key: sha256_value(row.value)
        for key, row in picked.items()
        if not isinstance(row, DecideResult)
    }
    with sequential_reads():
        read = await suite_checks.for_keys(org, namespace, list(hashes.items()), ch=ch)
    return {key: checks for (key, _), checks in read.items()}


async def decide(
    org: str,
    namespace: str,
    keys: list[str],
    decision: Decision,
    *,
    actor: str,
    decider: Decider,
    reason: str = "",
    policy: ProposalPolicy | None = None,
    approved_sha256: dict[str, str] | None = None,
    ch: Any = None,
) -> list[DecideResult]:
    """Accept (→ `active`) or reject (→ `rejected`) one pending proposal under each of
    `keys`, or reopen (→ `proposed`) one rejected proposal: the one whose content hash
    `approved_sha256` names (`_picked`). `decider` says who decides (`decider_for`,
    `INTERNAL`): a caller who may decide no row is refused with 403 before any read, and
    a writer that decides in its own namespace reaches only the captures it wrote.

    Only rows still `proposed` (`rejected` for a reopen) change; anything else is reported
    as it is. Each decided row is a new version carrying every column
    (`build_memory_version_row` over a whole-row read),
    mirrored onto `memory_embeddings` in the same call, with one audit insert for the
    batch (`policy`: the owner policy that decided, which each row records and which
    names no hash: it judges a key's graded record, not a text).
    A row whose value an earlier deletion refuses stays pending (`_write_unrefused`).
    An accepted proposal that recorded a contradiction while on trial enters the
    ordinary conflict flow now (`mark_peers_conflicted`)."""
    import server.memory.store as memory_repo

    _gate(decision, decider)
    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    wanted = list(dict.fromkeys(k for k in keys if k))
    # Only a rejection by the owner policy names no text; every other decision does. An
    # unset hash names none: it would equal the stored hash of a row that has none.
    sent = (
        {k: sha for k, sha in (approved_sha256 or {}).items() if hash_is_set(sha)}
        if policy is None or decision != "reject"
        else None
    )
    want = REJECTED if decision == "reopen" else PROPOSED
    writer = decider.own_actor if decider.writer_only else ""
    picked = await _picked(org, namespace, wanted, sent, ch=ch, status=want, writer=writer)
    checks = await _required_checks(org, namespace, picked, decision, ch=ch)
    # Every keep of a capture where the namespace is the decider's own is a person's
    # adoption of it, an attesting keep included, and replaces its writer's older rows.
    replacing = decision == "accept" and bool(decider.own_actor)
    peers = (
        await _accept_peers(org, namespace, picked, follow=replacing, ch=ch)
        if decision == "accept"
        else {}
    )
    own = decision == "accept" and await _accepts_own(org, namespace, decider, picked)
    to_write: list[dict[str, Any]] = []
    decided: list[Any] = []
    # Each decided row's memory id -> how it attests nothing (`SELF_REVIEW`, `SELF_ACCEPTED`).
    unattested: dict[str, str] = {}
    # Each decided row's memory id -> what its keep does to its peers (`_keep_effects`).
    effects: dict[str, tuple[list[Any], list[str]]] = {}
    out: list[DecideResult] = []
    for key in wanted:
        row = picked[key]
        if isinstance(row, DecideResult):
            out.append(row)
            continue
        key_sent = None if sent is None else sent.get(key, "")
        code, kind = _refusal(row, decision, decider, key_sent, checks.get(key), own=own)
        if code:
            out.append(_undecided(key, code, row, checks.get(key), status=want))
            continue
        adopt = replacing and is_capture(row)
        gone, flagged = _keep_effects(row, peers, replaces=adopt)
        effects[str(row.memory_id)] = (gone, flagged)
        to_write.append(
            _decided_version(row, decision, actor, reason, flagged=flagged, kind=kind, adopt=adopt)
        )
        if kind:
            unattested[str(row.memory_id)] = kind
        decided.append(row)
        out.append(
            DecideResult(
                key,
                True,
                str(to_write[-1]["status"]),
                memory_id=str(row.memory_id),
                self_accepted=kind == SELF_ACCEPTED,
                references=_references(row, decision),
            )
        )
    to_write, decided = await _write_unrefused(to_write, decided, decision, out, ch=ch)
    if not to_write:
        return out
    if decision == "accept":
        # The accepted row is the key's first served one: a proposal may not land on a
        # key that holds a fact. A rejected proposal was never served or announced.
        await webhooks.announce([("memory.written", r) for r in to_write])
    # Every decided row, `active` included: write_versions_by_ids mirrors only
    # non-active flips, and an accepted proposal's mirror still says proposed. A keep of a
    # capture changes its tags too, which a search filters on.
    await memory_repo.mirror_status_to_embeddings(to_write, ch=ch, carry=("tags",))
    await _audit_decisions(
        org,
        namespace,
        decided,
        decision,
        checks,
        actor=actor,
        reason=reason,
        policy=policy,
        single_user=decider.reviewer is not None and decider.reviewer.single_user,
        unattested=unattested,
    )
    if decision == "accept":
        # Only the rows that landed: a refused row neither flags nor replaces anything.
        landed = [(row, *effects[str(row.memory_id)]) for row in decided]
        await _surface_conflicts(org, [(row, flagged) for row, _gone, flagged in landed])
        await _retire_replaced(org, namespace, [(row, gone) for row, gone, _ in landed if gone])
    return out


async def _accepts_own(org: str, namespace: str, decider: Decider, picked: dict[str, Any]) -> bool:
    """Whether the reviewer accepts the proposals they made (`reviewers.reviews_own`):
    asked only of a person's own call when a picked row names the reviewer as its
    proposer, so any other acceptance reads no rule."""
    reviewer = decider.reviewer
    if reviewer is None or not reviewer.own_call:
        return False
    proposers = {
        subject_of(actor)
        for row in picked.values()
        if not isinstance(row, DecideResult) and is_valid_actor(actor := str(row.actor or ""))
    }
    if all(reviewer.independent_of({proposer}) for proposer in proposers):
        return False
    return await reviews_own(reviewer, org, namespace)


async def _accept_peers(
    org: str, namespace: str, picked: dict[str, Any], *, follow: bool, ch: Any
) -> dict[str, Any]:
    """The current versions of the peers the picked rows name, for `_keep_effects`: read
    strongly, since an accept decides on them, and with the rows a retired peer's chain
    leads to where a keep may replace (`follow`). No picked row with a peer reads
    nothing."""
    from server.memory.app import capture_review

    rows = [r for r in picked.values() if not isinstance(r, DecideResult)]
    return await capture_review.peer_heads(org, namespace, rows, strong=True, follow=follow, ch=ch)


def _keep_effects(
    row: Any, peers: Mapping[str, Any], *, replaces: bool
) -> tuple[list[Any], list[str]]:
    """What accepting `row` does to the rows its `conflict_with` names: the rows it
    supersedes and the ids it flags as conflicting beside it. A keep that `replaces` (a
    capture, where the namespace is the decider's own) supersedes its writer's live rows
    under the same base key and flags the rest (`split_peers`); any other accept flags
    every peer still live or waiting (`live_peers`), so a row whose peers all retired
    lands `active`."""
    if not replaces:
        return [], live_peers(row, peers)
    gone, _edit_only, flagged = split_peers(row, peers)
    return gone, flagged


def _references(row: Any, decision: Decision) -> list[dict[str, Any]]:
    """The references the accepted `row` keeps to the documents it cites; none for a
    rejection, whose row is never served."""
    if decision != "accept":
        return []
    return citation_pointer.parse(
        str(getattr(row, "grounding", "") or ""), getattr(row, "evidence", ""), str(row.namespace)
    )


async def _write_unrefused(
    to_write: list[dict[str, Any]],
    decided: list[Any],
    decision: Decision,
    out: list[DecideResult],
    *,
    ch: Any,
) -> tuple[list[dict[str, Any]], list[Any]]:
    """Insert the decided versions and answer the ones written, beside their rows.

    The deletion fence refuses a whole insert and names no row. On that refusal the
    ledger names the rows whose value an earlier deletion refuses
    (`refusals.refused_rows`): each stays pending as `value_refused` in `out`, and the
    rest are inserted once. A refusal of that second insert means the ledger changed
    under the call, and fails it; so does a refusal the ledger attributes to no row.

    A required suite refuses a whole insert too, and names the rows it holds: a
    requirement or a revision published after `_required_checks` read. Each held row
    stays pending as `checks_required`, and the rest are inserted once."""
    import server.memory.store as memory_repo
    from server.memory.domain.proposal_review import reviewed_changes
    from server.memory.store import refusals

    async def insert(rows: list[dict[str, Any]], heads: list[Any]) -> None:
        if not rows:
            return
        with reviewed_changes(heads, rows) if decision == "accept" else nullcontext():
            await memory_repo.insert_versions_over_heads(rows, heads, ch=ch, exact=True)
        if decision == "accept":
            graph_write_marks.note_rows(rows)  # an accepted row holds its pairs

    # A row left undecided keeps the status it was decided from.
    kept = REJECTED if decision == "reopen" else PROPOSED
    try:
        await insert(to_write, decided)
        return to_write, decided
    except ValidationError as e:
        if e.extra.get("reason") != "forgotten":
            raise
        left = {
            n: _undecided(str(decided[n].memory_key), triage.VALUE_REFUSED, decided[n], status=kept)
            for n in await refusals.refused_rows(ch, to_write)
        }
        if not left:
            raise
    except ChecksRequiredError as e:
        held = {entry.identity: entry for entry in e.held}
        left = {
            n: _undecided(
                entry.memory_key, triage.CHECKS_REQUIRED, decided[n], _checks_of(entry), status=kept
            )
            for n, row in enumerate(to_write)
            if (entry := held.get(memory_repo.identity_key(row))) is not None
        }
        if not left:
            raise
    at = {result.memory_key: n for n, result in enumerate(out)}
    for result in left.values():
        out[at[result.memory_key]] = result
    to_write = [row for n, row in enumerate(to_write) if n not in left]
    decided = [row for n, row in enumerate(decided) if n not in left]
    await insert(to_write, decided)
    return to_write, decided


def _checks_of(entry: Any) -> suite_checks.Checks:
    """The checks a held entry of a suite's refusal carries, as an acceptance words them."""
    return suite_checks.Checks(
        suite=entry.suite,
        revision=entry.revision,
        state=entry.state,
        passed=entry.passed,
        failed=entry.failed,
        unavailable=entry.unavailable,
        required=True,
    )


async def _picked(
    org: str,
    namespace: str,
    keys: list[str],
    sent: dict[str, str] | None,
    *,
    ch: Any,
    status: str = PROPOSED,
    writer: str = "",
) -> dict[str, Any]:
    """For each key the whole row in `status` a decision is made on (a pending proposal,
    or a rejected one for a reopen), or the `DecideResult` that leaves the key as it is.
    `sent` maps a key to the hash its reviewer read; None for a decision that names no
    text (`proposal_triage.pick`). With `writer`, only the captures that actor wrote are
    candidates: a key whose rows in `status` are all another writer's, or not captures,
    answers `not_writer`, and another writer's row of the same text makes no pick
    `ambiguous`.

    One strong read locates every head of the keys in `status` under every identity with
    no value; only the picked rows are read whole. A key with no such row, or whose
    located version another write replaced before the whole read, is answered from its
    newest row (`_not_pending`)."""
    import server.memory.store as memory_repo

    cap = settings.memory_proposals_scan_cap
    heads = await memory_repo.pending_heads_by_keys(
        org, namespace, keys, cap=cap, status=status, ch=ch
    )
    if len(heads) > cap:
        raise ValidationError(
            f"memory_keys hold more than {cap} pending proposals; send fewer keys"
        )
    pending: dict[str, list[Any]] = {}
    for head in heads:
        pending.setdefault(str(head["memory_key"]), []).append(head)
    out: dict[str, Any] = {}
    chosen: dict[str, Any] = {}
    for key, of_key in pending.items():
        if writer:
            of_key = [h for h in of_key if str(h.get("actor") or "") == writer and is_capture(h)]
            if not of_key:
                out[key] = _undecided(key, triage.NOT_WRITER, status=status)
                continue
        named, code = triage.pick(of_key, (sent or {}).get(key, ""), sent is not None)
        if named is None:
            out[key] = _undecided(key, code, status=status)
        else:
            chosen[key] = named
    whole = await memory_repo.whole_rows(org, namespace, list(chosen.values()), ch=ch)
    for key, named in chosen.items():
        if (row := whole.get(str(named["memory_id"]))) is not None:
            out[key] = row
    missing = [k for k in keys if k not in out]
    if missing:
        out.update(await _not_pending(org, namespace, missing, want=status, ch=ch))
    return out


async def _not_pending(
    org: str, namespace: str, keys: list[str], *, want: str, ch: Any
) -> dict[str, Any]:
    """The result for each key that held no row in `want` when the heads were located, or
    whose located version another write replaced before the whole read, from the key's
    newest live row: `not_found` without one, `changed` for a row in `want`, else
    `not_proposed` (`not_rejected` for a reopen), each with that row's status and id."""
    import server.memory.store as memory_repo

    ident = memory_repo.Identity(
        org=org, namespace=namespace, agent="*", user_id="-", session_id="-"
    )
    rows = await memory_repo.get_many_by_keys(
        ident, keys, ch=ch, strong=True, scope=WHOLE_NAMESPACE
    )
    newest = {r.memory_key: r for r in rows}
    out: dict[str, Any] = {}
    for key in keys:
        row = newest.get(key)
        status = "" if row is None else str(getattr(row, "status", "") or "")
        if row is None:
            out[key] = DecideResult(
                key, False, "", triage.REASONS[triage.NOT_FOUND], triage.NOT_FOUND
            )
        elif status == want:
            # In `want` since the heads were located, or rewritten since and still in it:
            # nobody read this text.
            out[key] = _undecided(key, triage.CHANGED, row, status=want)
        elif want == REJECTED:
            out[key] = DecideResult(
                key,
                False,
                status,
                triage.REASONS[triage.NOT_REJECTED],
                triage.NOT_REJECTED,
                str(row.memory_id),
            )
        else:
            out[key] = DecideResult(
                key,
                False,
                status,
                f"not a proposal (status {status})",
                triage.NOT_PROPOSED,
                str(row.memory_id),
            )
    return out


def _refusal(
    row: Any,
    decision: Decision,
    decider: Decider,
    sent: str | None,
    checks: suite_checks.Checks | None = None,
    *,
    own: bool = False,
) -> tuple[str, str]:
    """The code that leaves the picked `row` as it is ('' when the decision stands), and
    how a decision that stands attests nothing ('' when it attests, or is no acceptance):
    `SELF_REVIEW` for the writer's own keep of its capture (rule (c)), `SELF_ACCEPTED`
    for the proposer's acceptance where `own` (`_accepts_own`). `sent` is the hash the
    reviewer read; None for a decision that names no text. `checks` is the state of the
    row's content under the suite that covers its key, None when no suite does.

    An attesting reviewer accepts a row it is independent of (`Reviewer.independent_of`,
    which an unknown proposer never passes but the single user always does). Otherwise
    only the writer of a capture accepts it, where the namespace is its own: an
    administrator who wrote it keeps it without attesting. A reviewer who proposed any
    other row accepts it where `own`, without attesting; else it answers
    `not_independent`, and an unknown proposer `proposer_unknown`; a caller who is no
    reviewer answers `not_writer`. An administrator, the single user and a server pass
    reject and reopen any row; a writer only its own captures.

    An acceptance binds the whole value, and a required suite refuses it last, after the
    reviewer and the hash. A rejection and a reopen are bound by the hash
    (`_bound_by_hash`)."""
    proposer = str(row.actor or "")
    mine = bool(decider.own_actor) and proposer == decider.own_actor and is_capture(row)
    if decision == "accept":
        if decider.reviewer is not None:
            known = is_valid_actor(proposer)
            if decider.reviewer.independent_of({subject_of(proposer)} if known else ()):
                return _bound_accept(row, sent, checks), ""
            if not mine and known and own:
                return _bound_accept(row, sent, checks), SELF_ACCEPTED
            if not mine:
                return (triage.NOT_INDEPENDENT if known else triage.PROPOSER_UNKNOWN), ""
        elif not mine:
            return triage.NOT_WRITER, ""
        return _bound_accept(row, sent, checks), SELF_REVIEW
    if not (decider.internal or decider.admin or mine):
        return triage.NOT_WRITER, ""
    return _bound_by_hash(row, sent), ""


def _bound_accept(row: Any, sent: str | None, checks: suite_checks.Checks | None) -> str:
    """An acceptance binds the whole value the reviewer read; then a required suite's
    checks must be satisfied for it: they hold an acceptance the other rules allow and
    allow none they refuse."""
    if row.value_truncated or sent != sha256_value(row.value):
        return triage.CHANGED
    held = checks is not None and checks.required and checks.state != "satisfied"
    return triage.CHECKS_REQUIRED if held else ""


def _bound_by_hash(row: Any, sent: str | None) -> str:
    """A rejection or a reopen is bound by the stored hash, which the listing serves, or
    by the hash of the served value, which a full read serves: the two differ for an
    object with a null field, which the JSON column drops."""
    from server.core.hashing import hash_text, served_content_sha256

    if sent is None or sent == hash_text(row.content_sha256):
        return ""
    bound = not row.value_truncated and sent == served_content_sha256(row.value)
    return "" if bound else triage.CHANGED


def _decided_version(
    row: Any,
    decision: Decision,
    actor: str,
    reason: str,
    *,
    flagged: list[str] | None = None,
    kind: str = "",
    adopt: bool = False,
) -> dict[str, Any]:
    """The version that records `decision` on `row`. `flagged`: the peers an accept
    flags as conflicting beside it (`_keep_effects`), which land it `conflicted`.
    `kind`: how an acceptance attests nothing (`_refusal`): it records no verifier.
    `adopt`: the keep is a person's adoption of a capture, so the row drops
    `decision:proposed` and its roles join the user's (`memory_stage.adopted_tags`); a
    self-keep (`SELF_REVIEW`) always adopts."""
    import server.memory.store as memory_repo
    from server.core.datetimes import naive_utc_now

    overrides: dict[str, Any] = {"version": memory_repo.version_over(row)}
    if decision == "reject":
        overrides.update(status=REJECTED, rejection_reason=(reason or "proposal rejected")[:512])
        return memory_repo.build_memory_version_row(row, **overrides)
    if decision == "reopen":
        # Waiting again from now: the expiry clock of a capture is its `updated_at`.
        overrides.update(
            status=PROPOSED, requires_review=1, rejection_reason="", updated_at=naive_utc_now()
        )
        return memory_repo.build_memory_version_row(row, **overrides)
    from server.memory.domain import memory_stage
    from server.memory.domain.trust import row_content_sha256

    # An accepted proposal that met a contradiction on trial lands as a conflicted fact
    # in the same version (no re-read that a lagging replica could answer with the
    # proposal); `_surface_conflicts` flags its peers.
    overrides.update(status="conflicted" if flagged else "active", requires_review=0)
    if kind:
        overrides.update(verified_by="", verified_at=None, verified_sha256="")
    else:
        overrides.update(
            verified_by=actor,
            verified_at=naive_utc_now(),
            verified_sha256=row_content_sha256(row),
        )
    if kind == SELF_REVIEW or adopt:
        overrides["tags"] = memory_stage.adopted_tags(row.tags or [], roles=("user",))
    return memory_repo.build_memory_version_row(row, **overrides)


async def _audit_decisions(
    org: str,
    namespace: str,
    rows: list[Any],
    decision: Decision,
    checks: dict[str, suite_checks.Checks],
    *,
    actor: str,
    reason: str,
    policy: ProposalPolicy | None,
    single_user: bool,
    unattested: dict[str, str],
) -> None:
    """One audit row per decided row. `checks` holds the suite checks an acceptance read,
    by key: the row of a key a suite covers records the suite, its revision and the
    state the content was accepted in. `single_user` marks an acceptance by the one user
    of a single-user server, which no independent person reviewed; `unattested` maps the
    memory id of a row its writer kept itself to `self_review`, and of one its proposer
    accepted to `self_accepted`, each marked true."""
    from server.observability import audit as _audit

    # A caller's reason is kept on a rejected row (`rejection_reason`), which erasure
    # reaches; the audit row, which it does not, holds its hash and length. A policy
    # decision records the policy's mode and thresholds: configuration, not content.
    why: dict[str, Any] = (
        {"policy": policy.model_dump()}
        if policy is not None
        else {"reason": _audit.digest(reason) if reason else ""}
    )
    # One insert for the batch: its rows are audited together or not at all.
    await _audit.emit_many(
        f"memory.proposal_{decision}",
        org=org,
        namespace=namespace,
        actor=actor,
        subjects=[
            {
                "memory_key": row.memory_key,
                "memory_id": str(row.memory_id),
                "content_sha256": str(getattr(row, "content_sha256", "") or ""),
                **why,
                **({"single_user": True} if single_user else {}),
                **(
                    {unattested[str(row.memory_id)]: True}
                    if str(row.memory_id) in unattested
                    else {}
                ),
                **(
                    {"checks": {"suite": c.suite, "revision": c.revision, "state": c.state}}
                    if (c := checks.get(str(row.memory_key))) is not None
                    else {}
                ),
            }
            for row in rows
        ],
    )


async def _surface_conflicts(org: str, landed: list[tuple[Any, list[str]]]) -> None:
    """An accepted proposal that met a contradiction on trial is now a fact that
    contradicts others: its row landed `conflicted` (see `decide`), and each peer it
    flags (`landed`: the row and those peers' ids) is flagged and cross-linked the way
    `mark_peers_conflicted` does. A peer that is neither live nor waiting is left as it
    is: a retired row is never flagged back to `conflicted`."""
    import server.memory.store as memory_repo

    def _flag(new_id: str) -> Any:
        def _update(peer: Any) -> dict[str, Any]:
            links = [str(x) for x in (peer.conflict_with or []) if x]
            return {
                "status": PROPOSED
                if str(getattr(peer, "status", "")) == PROPOSED
                else "conflicted",
                "conflict_with": links if new_id in links else [*links, new_id],
            }

        return _update

    def _retired(peer: Any) -> bool:
        return str(peer.status) not in VALUE_STATUSES

    for row, peers in landed:
        if not peers:
            continue
        try:
            await memory_repo.write_versions_by_ids(
                org, peers, _flag(str(row.memory_id)), namespace=row.namespace, skip=_retired
            )
        except Exception as e:  # noqa: BLE001 — the decision already landed
            log.warning("proposals: conflict surfacing failed for %s: %s", row.memory_key, e)


async def _retire_replaced(org: str, namespace: str, kept: list[tuple[Any, list[Any]]]) -> None:
    """A capture kept where the namespace is the decider's own replaces its writer's live
    rows under the same base key (`kept`: each kept row and those rows, `split_peers`'
    `gone`): each is superseded behind it, never deleted, so `memory.restore` brings it
    back. It is the writer's decision on rows it was shown, so their standing is not read
    (`apply_refines(by_decision=True)`); a pin, a lock or a definition still refuses,
    which is why `split_peers` flags those instead. `kept` holds only rows that landed.

    In key order. Two siblings of one old row kept in one call: the later replaces the
    earlier, which already replaced the old row, so one stays served."""
    from server.memory.app.auto_resolution import KEPT_IN_REVIEW
    from server.memory.app.conflicts import apply_refines
    from server.memory.domain.conflicts import conflict_peer

    # A replaced row's id -> the row this call last kept over it.
    holder: dict[str, Any] = {}
    for row, gone in sorted(kept, key=lambda k: str(k[0].memory_key)):
        # A sibling kept earlier in this call stands for the row it replaced. It is passed
        # as its proposal: `conflict_peer` reads only its identity and pin, and
        # `apply_refines` reads it again, by then the kept version.
        replaced = {str(p.memory_id): p for p in (holder.get(str(g.memory_id), g) for g in gone)}
        holder.update({str(g.memory_id): row for g in gone})
        try:
            # `apply_refines` first reads the kept row, which must not answer the proposal.
            with sequential_reads():
                await apply_refines(
                    org=org,
                    namespace=namespace,
                    new_memory_id=str(row.memory_id),
                    new_memory_key=str(row.memory_key),
                    refined_peers=[conflict_peer(p) for p in replaced.values()],
                    expected_sha256=str(row.content_sha256 or ""),
                    reason=KEPT_IN_REVIEW,
                    by_decision=True,
                )
        except Exception as e:  # noqa: BLE001 — the keep already landed; the old row stays live
            log.warning("proposals: replaced rows not retired for %s: %s", row.memory_key, e)
            degradations.partial("memory", "replaced_not_retired", e)


async def apply_policy(
    org: str, namespace: str, keys: list[str], *, ch: Any = None
) -> list[tuple[str, Decision, GradedCounts]]:
    """After a grade: under an owner-set `auto` mode, reject the proposals
    among `keys` whose failed graded runs reach `reject_after_fails`
    (0 = never). It accepts nothing: `decide` takes an acceptance only from
    a human administrator who is not the proposer. The policy names no text,
    so a key that several pending proposals hold is left to a person. The
    failed runs are those of a proposal's current text, as `memory.proposals`
    counts them (`text_floors`); a history that cannot be read raises, and
    nothing is rejected. A key whose pending row the capped read did not answer
    is not judged at this grade. Returns what was rejected; nothing under
    `manual`."""
    import server.memory.store as memory_repo

    if ch is None:
        from server.core.ch import get_client

        ch = get_client()
    policy = await policy_for(org, namespace, ch=ch, fresh=True)
    if policy.mode != "auto" or not keys:
        return []
    # The pending rows under the graded keys, of every identity: each names the text
    # whose runs count.
    heads = await memory_repo.pending_heads_by_keys(
        org, namespace, keys, cap=settings.memory_proposals_scan_cap, ch=ch
    )
    if not heads:
        return []
    floors = await text_floors(ch, org, namespace, heads)
    # The read of the pending rows is capped. A key with no row in its answer has no known
    # text: counted without a floor, the fails of text it replaced would reject it.
    judged = sorted({str(h["memory_key"]) for h in heads})
    # The owner's rule judges for the namespace, whatever scope the grading request reads.
    counts = await graded_counts(ch, org, namespace, judged, WHOLE_NAMESPACE, floors=floors)
    rejected = [
        key for key in judged if policy_verdict(policy, counts.get(key, GradedCounts())) == "reject"
    ]
    if not rejected:
        return []
    results = await decide(
        org,
        namespace,
        rejected,
        "reject",
        actor="process:proposal_policy",
        decider=INTERNAL,
        reason=f"owner policy: {policy.model_dump_json()}",
        policy=policy,
        ch=ch,
    )
    return [
        (r.memory_key, "reject", counts.get(r.memory_key, GradedCounts()))
        for r in results
        if r.decided
    ]
