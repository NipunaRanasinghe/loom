"""Exhaustive model: the conversation message heads under the Postgres authority
(server/knowledge/store/pg_conversation_states.py), their publication
(server/knowledge/app/state_publish.py), their erasure (server/erasure/store/steps_pg.py)
and their retention (server/knowledge/app/state_retention.py) keep one message from
being both saved and compacted, land no tombstone short, and leave nothing an erasure or
retention removed.

One message key, each step atomic as one Postgres statement or one ClickHouse insert or
delete runs. A transaction that writes the head holds its row lock until it commits, and
another writer of the key waits for it; a statement reads what committed before it began
(READ COMMITTED). A head's version rises with every write. The projection is the set of
rows its publications sent; a tombstone in it counts as the message's.

- Claim (`claim_saved`): the upsert claims a head nobody else owns and no tombstone holds,
  or inserts one when there is none; then, as statements of their own in the same
  transaction, the check that no unfinished erasure recorded the key (`erased_messages`)
  and the read of ClickHouse for a tombstone; then the commit. Either check rolls back.
  A compaction (`upsert_tombstones`) tombstones a head neither saved nor tombstoned, or
  inserts a tombstone head; its publication sends the head and its completion deletes
  the unclaimed tombstone head it sent while the head is still at the version sent
  (`delete_landed`). A user erasure's page deletes the user's head and records its key
  in the same transaction, then deletes the user's projection rows and completes.
  Guarantees: no claim commits between a user erasure's page and its end
  (CLAIM_AFTER_PAGE); a message never ends both saved and tombstoned (SAVED_AND_TOMBSTONED);
  once every step ran, the projection holds the last compaction's tombstone
  (TOMBSTONE_LOST). Variants that must fail: the erasure check inside the upsert, which
  reads what committed before it waited on the page's lock (`check_in_upsert`); no
  ClickHouse read, so a tombstone whose head its landing deleted does not stop a claim
  (`no_ch_check`); a landing delete by key alone, which takes a newer tombstone head that
  retention and a later compaction left before its row landed (`no_version_guard`).
- A released head (`release_saved`), whose turn an earlier summary skipped while it was
  saved and which keeps a row another writer appended since, against a later compaction, its
  releaser's erasure and a Postgres restore: the landing keeps a released head, and the
  erasure replaces the release with one that names no user and fences the jobs naming its
  user. The same from a flag-clearing unsave by the saver '-' (`clear_saved`), which keeps a
  release that names no user. A publication sends whether the head holds a release. The
  Postgres restore, before the erasure and with no tombstone pending, puts the saved head
  back, or none, and writes the projection's latest version into it: a version that holds a
  release keeps the head's release or takes one that names no user, and a tombstone nobody
  claimed or released leaves no head. Once the erasure ended, a ClickHouse restore may lose
  the later compaction's summary, with its publication landed or pending: the restore takes
  that tombstone back, keeping a head that holds a claim or a release and deleting any
  other, then tombstones under the earlier summary a turn with no head. Guarantees:
  TOMBSTONE_LOST; no head names the user once the erasure ends (NAMES_ERASED); no landing
  takes a release the erasure has not (RELEASE_LOST); no unclaimed tombstone head with no
  release outlives its landing (STRANDED); the restore leaves the turn live, as
  ClickHouse-only does (SKIPPED_TOMBSTONED). Variants: the erasure deletes the head under
  its pending tombstone (`delete_held_release`), once its tombstone landed
  (`delete_landed_release`) or with no tombstone (`delete_skipped_release`); it clears the
  release instead, of a head no tombstone holds (`clear_skipped_release`) or under a pending
  tombstone (`clear_held_release`), which a landing then deletes, or of a landed tombstone
  (`clear_landed_release`); a released head's job naming the releaser once a tombstone holds
  it, which the erasure fences (`release_names_saver`); a landing that deletes a released
  head (`landing_takes_release`); the saver '-' keeping no release
  (`dash_clear_no_release`); the write-back giving a version that holds a release none
  (`write_back_drops_release`); a publication that does not send the release, so the restore
  reads a released tombstone as one nobody released (`projection_drops_release`).
- The session erasure: it deletes the thread's heads, fences the thread's jobs, waits out
  their leases, then deletes the thread's projection rows. An inline publication read
  the head before the step and sends while its lease holds. Guarantee: nothing lands after
  the erasure's delete (LANDED_AFTER_ERASURE). Variant: no lease wait (`no_lease_wait`).
- Retention: a round visits the namespace when a head or a projection row is past the
  window, deletes the projection rows below its (C, V0), then the heads. A publication
  that read the head before the round lands its row at any time before the next round.
  Guarantee: after two rounds no row of the gone message is left (LEFT_BEHIND). Variant: a
  probe of the heads alone (`probe_heads_only`).

Runs under `python3 -I tests/unit/test_conversation_states_model.py` as well as under
pytest.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import NamedTuple

CLAIM_AFTER_PAGE = "a claim committed after a user erasure's page recorded the key"
SAVED_AND_TOMBSTONED = "the message ended both saved and tombstoned"
TOMBSTONE_LOST = "a compaction's tombstone never reached the projection"
NAMES_ERASED = "a head names the erased user once the erasure ended"
RELEASE_LOST = "a landing deleted a release its user's erasure had not taken"
STRANDED = "an unclaimed tombstone head outlived its landed publication"
SKIPPED_TOMBSTONED = "a ClickHouse restore tombstoned a turn its kept summary skipped"
LANDED_AFTER_ERASURE = "a row landed after the session erasure's ClickHouse delete"
LEFT_BEHIND = "a projection row of the gone message outlived two retention rounds"

BROKEN = {
    "check_in_upsert": CLAIM_AFTER_PAGE,
    "no_ch_check": SAVED_AND_TOMBSTONED,
    "no_version_guard": TOMBSTONE_LOST,
    "delete_held_release": TOMBSTONE_LOST,
    "delete_landed_release": SKIPPED_TOMBSTONED,
    "delete_skipped_release": SKIPPED_TOMBSTONED,
    "clear_skipped_release": SKIPPED_TOMBSTONED,
    "clear_held_release": SKIPPED_TOMBSTONED,
    "clear_landed_release": STRANDED,
    "release_names_saver": TOMBSTONE_LOST,
    "landing_takes_release": RELEASE_LOST,
    "dash_clear_no_release": SKIPPED_TOMBSTONED,
    "write_back_drops_release": SKIPPED_TOMBSTONED,
    "projection_drops_release": SKIPPED_TOMBSTONED,
    "no_lease_wait": LANDED_AFTER_ERASURE,
    "probe_heads_only": LEFT_BEHIND,
}

U = "U"
NOBODY = "-"


class Head(NamedTuple):
    user: str
    saved: bool
    tomb: bool
    released: str  # '' for none, '-' for a release that names no user, else its user
    version: int


class Row(NamedTuple):
    user: str
    saved: bool
    tomb: bool
    released: bool  # the head holds a release
    version: int


def _row(head: Head, variant: str | None = None) -> Row:
    released = bool(head.released) and variant != "projection_drops_release"
    return Row(head.user, head.saved, head.tomb, released, head.version)


def _saver(head: Head, variant: str | None) -> str:
    if head.user == NOBODY and variant == "release_names_saver" and head.released:
        return head.released
    return head.user


def _explore[S](
    start: S, steps: Callable[[S], list[tuple[S, str | None]]], end: Callable[[S], str | None]
) -> set[str]:
    """Every guarantee some interleaving breaks: on a step, or in a state with none left."""
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        nxt = steps(s)
        if not nxt and (bad := end(s)):
            broken.add(bad)
        for n, bad in nxt:
            if bad:
                broken.add(bad)
            if n not in seen:
                seen.add(n)
                stack.append(n)
    return broken


# --- claims, compactions and user erasures -----------------------------------------------


class Tomb(NamedTuple):
    pc: str  # idle, written, sent, done
    wrote: int  # the version it wrote, 0 for none
    sent: int  # the unclaimed tombstone version its send picked, 0 for none


class Claims(NamedTuple):
    head: Head | None
    lock: str  # the actor whose transaction holds the head's row lock, '' for none
    rows: frozenset[Row]
    clock: int
    claim: str  # '', idle, started, applied, checked, read, done
    seen: bool  # what the claim's upsert read of the erasure record
    new: Head | None  # the claim's uncommitted head
    tombs: tuple[Tomb, ...]
    expire: str  # '', idle, done: retention deletes the head, the message re-appended
    erased: bool  # the erasure's page recorded the key
    erasure: str  # '', idle, paged, done


def _set[T](items: tuple[T, ...], i: int, item: T) -> tuple[T, ...]:
    return items[:i] + (item,) + items[i + 1 :]


def _claim_steps(s: Claims, variant: str | None) -> list[tuple[Claims, str | None]]:
    if s.claim == "idle":
        return [(s._replace(claim="started", seen=s.erased), None)]
    if s.claim == "started" and not s.lock:
        h = s.head
        if h is not None and (h.user not in (NOBODY, U) or h.tomb):
            return [(s._replace(claim="done"), None)]  # the upsert matches nothing
        if variant == "check_in_upsert" and s.seen:
            return [(s._replace(claim="done"), None)]
        new = Head(U, True, False, "", s.clock + 1)
        return [(s._replace(claim="applied", lock="claim", new=new, clock=s.clock + 1), None)]
    rollback = s._replace(claim="done", lock="", new=None)
    if s.claim == "applied":
        if variant != "check_in_upsert" and s.erased:
            return [(rollback, None)]
        return [(s._replace(claim="checked"), None)]
    if s.claim == "checked":
        if variant != "no_ch_check" and any(r.tomb for r in s.rows):
            return [(rollback, None)]
        return [(s._replace(claim="read"), None)]
    if s.claim == "read":
        bad = CLAIM_AFTER_PAGE if s.erased and s.erasure != "done" else None
        return [(s._replace(claim="done", lock="", head=s.new, new=None), bad)]
    return []


def _tomb_steps(s: Claims, i: int, variant: str | None) -> list[tuple[Claims, str | None]]:
    t = s.tombs[i]
    if i > 0 and s.expire != "done":
        return []  # the message is compacted again only after it was re-appended
    if t.pc == "idle" and not s.lock:
        h = s.head
        if h is not None and (h.saved or h.tomb):
            return [(s._replace(tombs=_set(s.tombs, i, t._replace(pc="done"))), None)]
        user = NOBODY if h is None else h.user
        released = "" if h is None else h.released
        head = Head(user, False, True, released, s.clock + 1)
        t = t._replace(pc="written", wrote=head.version)
        return [(s._replace(head=head, clock=s.clock + 1, tombs=_set(s.tombs, i, t)), None)]
    if t.pc == "written":
        h = s.head
        rows = s.rows
        sent = 0
        if h is not None and h.tomb:
            rows = rows | {_row(h)}
            sent = h.version if h.user == NOBODY else 0
        return [
            (s._replace(rows=rows, tombs=_set(s.tombs, i, t._replace(pc="sent", sent=sent))), None)
        ]
    if t.pc == "sent" and not s.lock:
        h = s.head
        head = h
        if t.sent and h is not None and h.tomb and h.user == NOBODY:
            if variant == "no_version_guard" or h.version == t.sent:
                head = None
        return [(s._replace(head=head, tombs=_set(s.tombs, i, t._replace(pc="done"))), None)]
    return []


def _erasure_steps(s: Claims) -> list[tuple[Claims, str | None]]:
    if s.erasure == "idle" and not s.lock:
        if s.head is not None and s.head.user == U:
            return [(s._replace(head=None, erased=True, erasure="paged"), None)]
        return [(s._replace(erasure="paged"), None)]
    if s.erasure == "paged":
        rows = frozenset(r for r in s.rows if r.user != U)
        return [(s._replace(rows=rows, erasure="done"), None)]
    return []


def _claims_steps(s: Claims, variant: str | None) -> list[tuple[Claims, str | None]]:
    out = _claim_steps(s, variant) + _erasure_steps(s)
    for i in range(len(s.tombs)):
        out += _tomb_steps(s, i, variant)
    if s.expire == "idle" and not s.lock and s.tombs[0].pc != "idle":
        out.append((s._replace(head=None, expire="done"), None))
    return out


def _claims_end(s: Claims) -> str | None:
    if s.head is not None and s.head.saved and any(r.tomb for r in s.rows):
        return SAVED_AND_TOMBSTONED
    last = next((t for t in reversed(s.tombs) if t.wrote), None)
    if last is not None and not any(r.tomb and r.version == last.wrote for r in s.rows):
        return TOMBSTONE_LOST
    return None


def claims_broken(variant: str | None) -> set[str]:
    saved = Head(U, True, False, "", 1)
    idle = Tomb("idle", 0, 0)
    starts = [
        # A repeat save racing its saver's erasure.
        Claims(saved, "", frozenset({_row(saved)}), 1, "idle", False, None, (), "", False, "idle"),
        # A save racing a compaction of the same message.
        Claims(None, "", frozenset(), 0, "idle", False, None, (idle,), "", False, ""),
        # A landing that completes after retention and a later compaction of the key.
        Claims(None, "", frozenset(), 0, "", False, None, (idle, idle), "idle", False, ""),
    ]
    broken: set[str] = set()
    for start in starts:
        broken |= _explore(start, lambda s: _claims_steps(s, variant), _claims_end)
    return broken


def test_claims_keep_their_guarantees() -> None:
    assert claims_broken(None) == set()


# --- a released head, a later compaction, its releaser's erasure and a restore ----------


class Release(NamedTuple):
    head: Head | None
    rows: frozenset[Row]
    clock: int
    tomb: str  # idle, written, sent, done
    job: str  # the saver the compaction's job names
    fenced: bool
    wrote: int
    erasure: str  # idle, paged, done
    restored: bool  # the Postgres restore ran


def _erase_release(h: Head, pending: bool, variant: str | None) -> Head | None:
    """The releaser's erasure of a head it released: the release replaced by one that
    names no user, or what a broken variant does instead."""
    case = "skipped" if not h.tomb else "held" if pending else "landed"
    if variant == f"delete_{case}_release":
        return None
    if variant == f"clear_{case}_release":
        return h._replace(released="")
    return h._replace(released=NOBODY)


def _written_back(restored: Head | None, latest: Row, variant: str | None) -> Head | None:
    """The head a Postgres restore put back, `restored`, with the projection's latest
    version written into it: a version that holds a release keeps the head's release or
    takes one that names no user, and a tombstone nobody claimed or released leaves no head,
    as its landing does."""
    if latest.tomb and latest.user == NOBODY and not latest.released:
        return None
    released = ""
    if latest.released and variant != "write_back_drops_release":
        released = (restored.released if restored is not None else "") or NOBODY
    return Head(latest.user, latest.saved, latest.tomb, released, latest.version)


def _restored(s: Release) -> str | None:
    """A ClickHouse restore that loses the later compaction's summary, in a state once the
    erasure ended: the undo deletes an unclaimed tombstone head with no release and
    untombstones any other, then a turn with no head is tombstoned under the earlier
    summary."""
    h = s.head
    if h is not None and h.tomb and h.user == NOBODY and not h.released:
        h = None
    return SKIPPED_TOMBSTONED if s.erasure == "done" and h is None else None


def _release_steps(s: Release, variant: str | None) -> list[tuple[Release, str | None]]:
    out: list[tuple[Release, str | None]] = []
    h = s.head
    head: Head | None
    if s.tomb == "idle":
        if h is not None and not h.saved and not h.tomb:
            head = h._replace(tomb=True, version=s.clock + 1)
            job = _saver(head, variant)
            nxt = s._replace(
                head=head, clock=s.clock + 1, tomb="written", job=job, wrote=head.version
            )
            out.append((nxt, None))
    elif s.tomb == "written":
        rows, sent = s.rows, False
        if not s.fenced and h is not None and _saver(h, variant) == s.job:
            rows, sent = rows | {_row(h, variant)}, h.user == NOBODY
        head, bad = h, None
        if sent and h is not None and h.tomb:
            if not h.released or variant == "landing_takes_release":
                head, bad = None, RELEASE_LOST if h.released else None
        out.append((s._replace(rows=rows, head=head, tomb="done"), bad))
    if not s.restored and s.tomb != "written" and s.erasure == "idle":
        latest = max(s.rows, key=lambda r: r.version)
        for restored in (Head(U, True, False, "", 0), None):  # restored to the save, or before
            head = _written_back(restored, latest, variant)
            out.append((s._replace(head=head, restored=True), None))
    if s.erasure == "idle":
        head = h
        if h is not None and h.released == U:
            head = _erase_release(h, s.tomb == "written", variant)
        fenced = s.fenced or (s.tomb == "written" and s.job == U)
        out.append((s._replace(head=head, fenced=fenced, erasure="paged"), None))
    elif s.erasure == "paged":
        out.append(
            (s._replace(rows=frozenset(r for r in s.rows if r.user != U), erasure="done"), None)
        )
    return [(n, bad or _restored(n)) for n, bad in out]


def _release_end(s: Release) -> str | None:
    h = s.head
    if h is not None and U in (h.user, h.released):
        return NAMES_ERASED
    if s.wrote and not any(r.tomb for r in s.rows):
        return TOMBSTONE_LOST
    if h is not None and h.tomb and h.user == NOBODY and not h.released and s.tomb == "done":
        return STRANDED
    return None


def release_broken(variant: str | None) -> set[str]:
    # U's removing unsave, and the flag-clearing unsave of the saver '-'.
    dash = "" if variant == "dash_clear_no_release" else NOBODY
    broken: set[str] = set()
    for released in (U, dash):
        head = Head(NOBODY, False, False, released, 1)
        start = Release(
            head, frozenset({_row(head, variant)}), 1, "idle", "", False, 0, "idle", False
        )
        broken |= _explore(start, lambda s: _release_steps(s, variant), _release_end)
    return broken


# --- the session erasure's fence -----------------------------------------------------------


class Session(NamedTuple):
    head: bool
    rows: frozenset[int]
    job: str  # read, done: the inline publication read the head before the step
    live: bool  # its lease holds
    fenced: bool
    erasure: str  # idle, fenced, waited, done


def _session_steps(s: Session, variant: str | None) -> list[tuple[Session, str | None]]:
    out: list[tuple[Session, str | None]] = []
    if s.job == "read":
        if s.live:
            bad = LANDED_AFTER_ERASURE if s.erasure == "done" else None
            out.append((s._replace(rows=s.rows | {1}, job="done"), bad))
            out.append((s._replace(live=False), None))  # its lease ends first
        else:
            out.append((s._replace(job="done"), None))
    if s.erasure == "idle":
        out.append((s._replace(head=False, fenced=True, erasure="fenced"), None))
    elif s.erasure == "fenced":
        if variant == "no_lease_wait" or s.job == "done" or not s.live:
            out.append((s._replace(erasure="waited"), None))
    elif s.erasure == "waited":
        out.append((s._replace(rows=frozenset(), erasure="done"), None))
    return out


def session_broken(variant: str | None) -> set[str]:
    start = Session(True, frozenset(), "read", True, False, "idle")
    return _explore(start, lambda s: _session_steps(s, variant), lambda _: None)


# --- retention rounds against a late publication -----------------------------------------


class Retention(NamedTuple):
    head: bool
    rows: frozenset[int]  # versions
    late: str  # pending, landed: a publication that read the head (version 1) earlier
    rounds: int  # rounds ended
    pc: str  # idle, collected, swept: the round in progress
    visit: bool


def _retention_steps(s: Retention, variant: str | None) -> list[tuple[Retention, str | None]]:
    out: list[tuple[Retention, str | None]] = []
    if s.late == "pending":
        out.append((s._replace(rows=s.rows | {1}, late="landed"), None))
    if s.rounds == 2 or (s.rounds == 1 and s.late == "pending"):
        return out  # rounds are a day apart: the publication lands before the next
    if s.pc == "idle":
        visit = s.head or (variant != "probe_heads_only" and bool(s.rows))
        out.append((s._replace(pc="collected", visit=visit), None))
    elif s.pc == "collected":
        # V0 was read before the round: every row here is older.
        rows = frozenset() if s.visit else s.rows
        out.append((s._replace(rows=rows, pc="swept"), None))
    else:
        head = s.head and not s.visit
        out.append((s._replace(head=head, pc="idle", rounds=s.rounds + 1, visit=False), None))
    return out


def retention_broken(variant: str | None) -> set[str]:
    start = Retention(True, frozenset({1}), "pending", 0, "idle", False)
    return _explore(
        start,
        lambda s: _retention_steps(s, variant),
        lambda s: LEFT_BEHIND if s.rows else None,
    )


def broken(variant: str | None) -> set[str]:
    return (
        claims_broken(variant)
        | release_broken(variant)
        | session_broken(variant)
        | retention_broken(variant)
    )


def test_the_heads_keep_their_guarantees() -> None:
    assert broken(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in broken(variant), variant


if __name__ == "__main__":
    test_claims_keep_their_guarantees()
    test_the_heads_keep_their_guarantees()
    test_each_broken_variant_breaks_its_guarantee()
    print("conversation states model: the guarantees hold, and each broken variant fails")
