"""Exhaustive model: the publication of a conversation thread's Postgres head to its
ClickHouse projection (server/knowledge/app/thread_publish.py, run by the publish loop of
server/workers/pg_publish_jobs.py) converges on the head, and lands no row of content an
erasure removed once that erasure has deleted its scope's projection rows.

The mechanism modelled, each step atomic as one Postgres transaction or one ClickHouse
insert runs. A thread has at most one head: its content (a commit number), its user and
its `updated_at`, in seconds of the Postgres clock, which may tick between any two steps.
A write of the head sets `updated_at` to the clock, or a second past the head's last when
the clock is not later, and enqueues a publish job naming the head's user, folded into a
ready job of that user no run has started (`jobs_dedup`). A run claims a ready job, reads
the head, and sends its row while the run's lease holds; a run whose lease ended first
sends nothing, and its job is ready again. A run sends the head only when the head's user
is the job's. The retention walk deletes a head unchanged for the window (two seconds
here) and enqueues the removal of its row: a job with no dedup key whose row carries no
content, at a second past the head's last `updated_at`. The projection serves, of the
key's rows, the one with the highest `updated_at`, the last inserted on a tie
(ReplacingMergeTree(updated_at) read with FINAL).

An erasure starts once the writes are done. It deletes its scope's head, then fences the
jobs: a namespace or user erasure locks every job naming its namespace or its user,
cancels the ready and running ones and waits out the runs of all of them
(`pg_cell_jobs.delete`); a session erasure cancels the thread's ready and running jobs in
the transaction that deletes the head, and also takes the thread's jobs another erasure
cancelled whose run may still send (`jobs.fence_thread`). It waits until no run it took
can send, then deletes its scope's projection rows (`conversations.tombstone`). A cancel
keeps a running job's lease: its run may still send until the lease ends.

Guarantees: once every job has ended, the projection serves the head as it stands, or no
content when there is no head (STALE); no row of content an erasure covered lands after
that erasure deleted its scope's projection rows (LANDED_AFTER_ERASURE). Variants that
must fail: versions written at the clock alone, which tie within a second
(`versions_at_clock`); a removal versioned at the clock of its send (`removal_at_clock`);
a removal job with a dedup key, which folds into a ready job of the key or takes in a
later publication (`removal_deduped`); an erasure that fences no job (`no_fence`) or does
not wait out their leases (`no_lease_wait`); a run that sends the head whatever its user
(`no_user_check`); and a session fence that reads only ready and running jobs
(`session_fence_ready_running`).

The switch to the heads adds four mechanisms, each modelled apart below with its own
guarantee and broken variants (`SWITCH_BROKEN`):

- The boot copy (server/knowledge/app/threads_boot.py): two processes walk ClickHouse's
  rows, a page of one row at a time, each page locking the walk row, reading past its
  position, inserting the heads and saving the position, or the end. An erasure of a
  thread deletes its head (refusing while the copy has not ended), then its ClickHouse
  row. No copied head of an erased thread may exist once the erasure is done
  (COPIED_BACK), and no two pages may wait on each other (DEADLOCK). Variants: an erasure
  step with no check of the walk (`copy_unchecked`); pages that lock the walk row FOR
  SHARE and then update it (`pages_share_lock`).
- The titler's guarded write: one transaction holding the scope's thread lock shared
  writes the head, reads a live turn in ClickHouse and commits only when one is left. An
  erasure deletes the heads, then the turns, then counts the heads under the lock held
  exclusive and runs again while it finds one. No head may exist once the erasure is done
  (TITLED_AFTER_CENSUS). Variant: a count that takes no lock (`census_unlocked`), in the
  namespace scope and in the user scope alike, since the user's count takes the user's
  lock the titler holds for a head of that user.
- The retention delete: it reads a head's `updated_at`, then deletes the head only while
  that is unchanged. A write between the two must be kept (WRITE_EXPIRED). Variant: a
  delete by key alone (`expire_unchecked`).
- The reconcile's rebuild of the projection from the projected heads: it runs only once
  the copy has ended, else it restarts the walk; and it refuses `--allow-live`, so no
  erasure runs while the twin fills. A thread's metadata may not be lost from both stores
  (METADATA_LOST), and no erased thread's row may come back after its erasure
  (REBUILT_BACK). Variants: a rebuild before the copy's end (`rebuild_before_copy`), and
  one beside a live erasure (`rebuild_live`).

Runs under `python3 -I tests/unit/test_conversation_threads_model.py` as well as under
pytest.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import NamedTuple

WINDOW = 2  # seconds a head stays unchanged before the retention walk deletes it
EXPIRIES = 1  # leases that end before their run sends

STALE = "every job ended, and the projection does not serve the head as it stands"
LANDED_AFTER_ERASURE = "a row of erased content landed after its erasure's ClickHouse delete"

BROKEN = {
    "versions_at_clock": STALE,
    "removal_at_clock": STALE,
    "removal_deduped": STALE,
    "no_fence": LANDED_AFTER_ERASURE,
    "no_lease_wait": LANDED_AFTER_ERASURE,
    "no_user_check": LANDED_AFTER_ERASURE,
    "session_fence_ready_running": LANDED_AFTER_ERASURE,
}

# A removal row's version is the clock at its send (`removal_at_clock`).
AT_SEND = -1
NO_CONTENT = -1


class Head(NamedTuple):
    commit: int
    user: str
    version: int


class Row(NamedTuple):
    version: int
    user: str
    commit: int  # NO_CONTENT for a removal


class Job(NamedTuple):
    user: str
    removal: int | None  # a removal: its row's version; None for a publication
    deduped: bool  # it has a dedup key
    state: str  # ready, running, cancelled, done
    started: bool  # a run has claimed it
    run: str  # none, claimed, read
    live: bool  # its run's lease holds
    read: Row | None  # the row its run read, None for nothing to send


class Saga(NamedTuple):
    scope: str  # namespace, user or session
    user: str  # a user scope's user
    pc: str  # idle, deleted, fenced, waited, done
    covers: frozenset[int]  # the commits it erases
    fenced: frozenset[int]  # the jobs whose runs it waits out


class State(NamedTuple):
    clock: int
    head: Head | None
    commits: tuple[str, ...]  # each commit's user
    script: int  # the next scripted write or expiry
    jobs: tuple[Job, ...]
    rows: tuple[Row, ...]  # the projection, in insert order
    sagas: tuple[Saga, ...]
    expiries: int


class Scenario(NamedTuple):
    # ("write", user) or ("expire",), in order.
    script: tuple[tuple[str, ...], ...]
    # Each erasure's (scope, user).
    sagas: tuple[tuple[str, str], ...]
    max_clock: int


def _set[T](items: tuple[T, ...], i: int, item: T) -> tuple[T, ...]:
    return items[:i] + (item,) + items[i + 1 :]


def _enqueue(jobs: tuple[Job, ...], job: Job) -> tuple[Job, ...]:
    """Insert `job`, or fold it into a ready job of its dedup key no run has started."""
    for other in jobs:
        if job.deduped and other.deduped and other.user == job.user:
            if other.state == "ready" and not other.started:
                return jobs
    return (*jobs, job)


def _new(user: str, removal: int | None, deduped: bool) -> Job:
    return Job(user, removal, deduped, "ready", False, "none", False, None)


def _script_step(s: State, sc: Scenario, variant: str | None) -> list[State]:
    if s.script == len(sc.script):
        return []
    op = sc.script[s.script]
    nxt = s.script + 1
    if op[0] == "write":
        user = op[1]
        version = s.clock
        if s.head is not None and variant != "versions_at_clock":
            version = max(s.clock, s.head.version + 1)
        head = Head(len(s.commits), user, version)
        jobs = _enqueue(s.jobs, _new(user, None, True))
        return [s._replace(head=head, commits=(*s.commits, user), script=nxt, jobs=jobs)]
    if s.head is None or s.clock < s.head.version + WINDOW:
        return []  # the walk waits for the window
    at = AT_SEND if variant == "removal_at_clock" else s.head.version + 1
    removal = _new(s.head.user, at, variant == "removal_deduped")
    return [s._replace(head=None, script=nxt, jobs=_enqueue(s.jobs, removal))]


def _run_steps(s: State, i: int, variant: str | None) -> list[tuple[State, str | None]]:
    job = s.jobs[i]
    if job.run == "none":
        if job.state != "ready":
            return []
        claimed = job._replace(state="running", started=True, run="claimed", live=True)
        return [(s._replace(jobs=_set(s.jobs, i, claimed)), None)]
    if job.run == "claimed":
        row = None
        if job.removal is not None:
            row = Row(job.removal, job.user, NO_CONTENT)
        elif s.head is not None and (s.head.user == job.user or variant == "no_user_check"):
            row = Row(s.head.version, s.head.user, s.head.commit)
        return [(s._replace(jobs=_set(s.jobs, i, job._replace(run="read", read=row))), None)]
    # The send, then the run's end: done while it still holds the job; ready again when its
    # lease ended first, since nothing was sent.
    ended = job._replace(run="none", live=False, read=None)
    if not job.live:
        if job.state == "running":
            ended = ended._replace(state="ready")
        return [(s._replace(jobs=_set(s.jobs, i, ended)), None)]
    if job.state == "running":
        ended = ended._replace(state="done")
    rows = s.rows
    bad = None
    if job.read is not None:
        row = job.read
        if row.version == AT_SEND:
            row = row._replace(version=s.clock)
        rows = (*rows, row)
        if any(g.pc == "done" and row.commit in g.covers for g in s.sagas):
            bad = LANDED_AFTER_ERASURE
    return [(s._replace(jobs=_set(s.jobs, i, ended), rows=rows), bad)]


def _in_scope(saga: Saga, user: str) -> bool:
    return saga.scope != "user" or user == saga.user


def _sending(job: Job) -> bool:
    return job.run != "none" and job.live


def _saga_steps(s: State, n: int, variant: str | None) -> list[State]:
    g = s.sagas[n]
    if g.pc == "idle":
        covers = frozenset(c for c, user in enumerate(s.commits) if _in_scope(g, user))
        head = s.head
        if head is not None and _in_scope(g, head.user):
            head = None
        s = s._replace(head=head)
        if g.scope != "session":
            return [s._replace(sagas=_set(s.sagas, n, g._replace(pc="deleted", covers=covers)))]
        # The session step: the head's delete and the thread's fence in one transaction.
        fenced = {i for i, j in enumerate(s.jobs) if j.state in ("ready", "running")}
        if variant != "session_fence_ready_running":
            fenced |= {i for i, j in enumerate(s.jobs) if j.state == "cancelled" and _sending(j)}
        jobs = tuple(
            j._replace(state="cancelled") if j.state in ("ready", "running") else j for j in s.jobs
        )
        g = g._replace(pc="fenced", covers=covers, fenced=frozenset(fenced))
        return [s._replace(jobs=jobs, sagas=_set(s.sagas, n, g))]
    if g.pc == "deleted":
        if variant == "no_fence":
            return [s._replace(sagas=_set(s.sagas, n, g._replace(pc="fenced")))]
        # Every job of the scope is locked and waited out, whatever its state; the ready and
        # running ones are cancelled.
        taken = frozenset(i for i, j in enumerate(s.jobs) if _in_scope(g, j.user))
        jobs = tuple(
            j._replace(state="cancelled") if i in taken and j.state in ("ready", "running") else j
            for i, j in enumerate(s.jobs)
        )
        g = g._replace(pc="fenced", fenced=taken)
        return [s._replace(jobs=jobs, sagas=_set(s.sagas, n, g))]
    if g.pc == "fenced":
        if variant != "no_lease_wait" and any(_sending(s.jobs[i]) for i in g.fenced):
            return []  # waits out the leases
        return [s._replace(sagas=_set(s.sagas, n, g._replace(pc="waited")))]
    if g.pc == "waited":
        rows = tuple(r for r in s.rows if not _in_scope(g, r.user))
        return [s._replace(rows=rows, sagas=_set(s.sagas, n, g._replace(pc="done")))]
    return []


def _steps(s: State, sc: Scenario, variant: str | None) -> list[tuple[State, str | None]]:
    out: list[tuple[State, str | None]] = [(n, None) for n in _script_step(s, sc, variant)]
    for i in range(len(s.jobs)):
        out += _run_steps(s, i, variant)
    if s.script == len(sc.script):
        for n in range(len(s.sagas)):
            out += [(nxt, None) for nxt in _saga_steps(s, n, variant)]
    if s.clock < sc.max_clock:
        out.append((s._replace(clock=s.clock + 1), None))
    if s.expiries:
        for i, job in enumerate(s.jobs):
            if _sending(job):
                lapsed = s._replace(jobs=_set(s.jobs, i, job._replace(live=False)))
                out.append((lapsed._replace(expiries=s.expiries - 1), None))
    return out


def _served(rows: tuple[Row, ...]) -> Row | None:
    """The row FINAL serves: the highest version, the last inserted on a tie."""
    best = None
    for row in rows:
        if best is None or row.version >= best.version:
            best = row
    return best


def _stale(s: State) -> bool:
    served = _served(s.rows)
    if s.head is None:
        return served is not None and served.commit != NO_CONTENT
    return served is None or served.commit != s.head.commit


def explore(sc: Scenario, variant: str | None) -> set[str]:
    """Every guarantee some interleaving of the scenario breaks."""
    start = State(
        clock=0,
        head=None,
        commits=(),
        script=0,
        jobs=(),
        rows=(),
        sagas=tuple(
            Saga(scope, user, "idle", frozenset(), frozenset()) for scope, user in sc.sagas
        ),
        expiries=EXPIRIES,
    )
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        steps = _steps(s, sc, variant)
        ended = all(j.run == "none" and j.state != "ready" for j in s.jobs)
        if not sc.sagas and ended and s.script == len(sc.script) and _stale(s):
            broken.add(STALE)
        for nxt, bad in steps:
            if bad:
                broken.add(bad)
            if nxt not in seen:
                seen.add(nxt)
                stack.append(nxt)
    return broken


SCENARIOS = (
    # Two writes of one head, whose publications may land in either order.
    Scenario((("write", "u"), ("write", "u")), (), 1),
    # A head expires and the key gets a later head.
    Scenario((("write", "u"), ("expire",), ("write", "u")), (), 3),
    # A head written twice, then expired.
    Scenario((("write", "u"), ("write", "u"), ("expire",)), (), 3),
    # A namespace erasure beside a publication.
    Scenario((("write", "u"),), (("namespace", ""),), 0),
    # A create gives the head another user, whose erasure runs beside the first user's job.
    Scenario((("write", "u"), ("write", "v")), (("user", "v"),), 0),
    # A session erasure beside a namespace erasure that cancelled a run in flight.
    Scenario((("write", "u"),), (("namespace", ""), ("session", "")), 0),
)


def broken_by(variant: str | None) -> set[str]:
    return set().union(*(explore(sc, variant) for sc in SCENARIOS))


def test_the_publication_converges_and_lands_nothing_erased() -> None:
    assert broken_by(None) == set()


def test_each_broken_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in BROKEN.items():
        assert guarantee in broken_by(variant), variant


# --- the switch to the heads ------------------------------------------------------------

COPIED_BACK = "a head of an erased thread was copied back after its erasure"
DEADLOCK = "two copy pages wait on each other"
TITLED_AFTER_CENSUS = "a titler head committed after its erasure's census passed"
WRITE_EXPIRED = "the retention delete removed a head written after its read"
METADATA_LOST = "a thread's metadata is in neither store"
REBUILT_BACK = "the rebuild brought an erased thread's row back after its erasure"

SWITCH_BROKEN = {
    "copy_unchecked": COPIED_BACK,
    "pages_share_lock": DEADLOCK,
    "census_unlocked": TITLED_AFTER_CENSUS,
    "expire_unchecked": WRITE_EXPIRED,
    "rebuild_before_copy": METADATA_LOST,
    "rebuild_live": REBUILT_BACK,
}

type Steps[S] = list[tuple[S, str | None]]


def _explore[S](start: S, steps: Callable[[S], Steps[S]], *, stuck: str = "") -> set[str]:
    """Every guarantee some interleaving breaks; `stuck` names a state with no step whose
    run has not ended (`steps` returns None for an ended state)."""
    broken: set[str] = set()
    seen = {start}
    stack = [start]
    while stack:
        s = stack.pop()
        nxt = steps(s)
        if stuck and not nxt and not _ended(s):
            broken.add(stuck)
        for n, bad in nxt:
            if bad:
                broken.add(bad)
            if n not in seen:
                seen.add(n)
                stack.append(n)
    return broken


def _ended(s: object) -> bool:
    return bool(getattr(s, "ended", lambda: True)())


class Copy(NamedTuple):
    """Two threads, 0 and 1, in ClickHouse; the erasure removes thread 0."""

    rows: frozenset[int]  # ClickHouse's rows
    heads: frozenset[int]  # Postgres's heads
    position: int  # the next thread the walk copies
    copied: bool  # the walk's end
    # Each walker: idle, locked or done, and the lock it holds on the walk row (none, share
    # or update).
    walkers: tuple[tuple[str, str], ...]
    erasure: str  # idle, deleted, done

    def ended(self) -> bool:
        return all(w[0] == "done" for w in self.walkers) and self.erasure == "done"


def _copy_steps(s: Copy, variant: str | None) -> Steps[Copy]:
    out: Steps[Copy] = []
    share = variant == "pages_share_lock"
    for i, (pc, lock) in enumerate(s.walkers):
        others = [w[1] for j, w in enumerate(s.walkers) if j != i]
        if pc == "idle":
            # FOR NO KEY UPDATE waits for any holder; FOR SHARE only for an update lock.
            if ("update" not in others) if share else others == ["none"]:
                held = ("locked", "share" if share else "update")
                out.append((s._replace(walkers=_set(s.walkers, i, held)), None))
        elif lock == "share":
            # The page's update of the walk row waits for every other holder.
            if others == ["none"]:
                out.append((s._replace(walkers=_set(s.walkers, i, ("locked", "update"))), None))
        elif pc == "locked":
            # One page, under the lock: the read past the position, the insert, the save.
            page = [t for t in sorted(s.rows) if t >= s.position][:1]
            if s.copied:
                walk, after = s, "done"
            elif page:
                walk, after = s._replace(heads=s.heads | set(page), position=page[0] + 1), "idle"
            else:
                walk, after = s._replace(copied=True), "done"
            out.append((walk._replace(walkers=_set(s.walkers, i, (after, "none"))), None))
    if s.erasure == "idle" and (s.copied or variant == "copy_unchecked"):
        out.append((s._replace(heads=s.heads - {0}, erasure="deleted"), None))
    elif s.erasure == "deleted":
        out.append((s._replace(rows=s.rows - {0}, erasure="done"), None))
    if s.erasure == "done" and 0 in s.heads:
        out = [(n, COPIED_BACK) for n, _ in out] or [(s._replace(heads=s.heads - {0}), COPIED_BACK)]
    return out


def copy_broken(variant: str | None) -> set[str]:
    walker = ("idle", "none")
    start = Copy(frozenset({0, 1}), frozenset(), 0, False, (walker, walker), "idle")
    return _explore(start, lambda s: _copy_steps(s, variant), stuck=DEADLOCK)


class Titled(NamedTuple):
    head: bool  # a committed head
    turns: bool  # ClickHouse holds a live turn
    titler: str  # idle, locked, written, read, committed, rolled_back
    saw_turn: bool  # the titler's live-turn read found one
    erasure: str  # idle, deleted, tombstoned, counting, done
    count_locked: bool  # the census holds the lock exclusive


def _titled_steps(s: Titled, variant: str | None) -> Steps[Titled]:
    out: Steps[Titled] = []
    if s.titler == "idle" and not s.count_locked:
        out.append((s._replace(titler="locked"), None))
    elif s.titler == "locked":
        out.append((s._replace(titler="written"), None))
    elif s.titler == "written":
        out.append((s._replace(titler="read", saw_turn=s.turns), None))
    elif s.titler == "read":
        if s.saw_turn:
            bad = TITLED_AFTER_CENSUS if s.erasure == "done" else None
            out.append((s._replace(titler="committed", head=True), bad))
        else:
            out.append((s._replace(titler="rolled_back"), None))
    holds = s.titler in ("locked", "written", "read")
    if s.erasure == "idle":
        out.append((s._replace(head=False, erasure="deleted"), None))
    elif s.erasure == "deleted":
        out.append((s._replace(turns=False, erasure="tombstoned"), None))
    elif s.erasure == "tombstoned":
        if variant == "census_unlocked":
            out.append((s._replace(erasure="counting"), None))
        elif not holds:
            out.append((s._replace(erasure="counting", count_locked=True), None))
    elif s.erasure == "counting":
        # A head counted sends the saga back to its delete.
        back = "idle" if s.head else "done"
        out.append((s._replace(erasure=back, count_locked=False), None))
    return out


def titled_broken(variant: str | None) -> set[str]:
    start = Titled(False, True, "idle", False, "idle", False)
    return _explore(start, lambda s: _titled_steps(s, variant))


class Expiry(NamedTuple):
    version: int | None  # the head's updated_at, None once deleted
    seen: int | None  # the version the walk read
    wrote: bool  # the one write of the head ran
    written: bool  # it ran after the walk's read
    walk: str  # idle, read, done


def _expiry_steps(s: Expiry, variant: str | None) -> Steps[Expiry]:
    out: Steps[Expiry] = []
    if not s.wrote and s.version is not None:
        out.append((s._replace(version=s.version + 1, wrote=True, written=s.walk == "read"), None))
    if s.walk == "idle":
        out.append((s._replace(walk="read", seen=s.version), None))
    elif s.walk == "read":
        keep = variant != "expire_unchecked" and s.version != s.seen
        bad = WRITE_EXPIRED if s.written and not keep else None
        out.append((s._replace(walk="done", version=s.version if keep else None), bad))
    return out


def expiry_broken(variant: str | None) -> set[str]:
    return _explore(Expiry(0, None, False, False, "idle"), lambda s: _expiry_steps(s, variant))


class Rebuild(NamedTuple):
    """Threads 0 and 1 in ClickHouse; the copy has read thread 0 only. The erasure removes
    thread 0 once the copy has ended."""

    rows: frozenset[int]  # the live projection
    twin: frozenset[int] | None  # the twin being filled
    heads: frozenset[int]
    copied: bool
    rebuild: str  # idle, filled, done
    erasure: str  # idle, deleted, done


def _rebuild_steps(s: Rebuild, variant: str | None) -> Steps[Rebuild]:
    out: Steps[Rebuild] = []
    live = variant == "rebuild_live"
    if s.rebuild == "idle" and (s.erasure in ("idle", "done") or live):
        if s.copied or variant == "rebuild_before_copy":
            out.append((s._replace(twin=s.heads, rebuild="filled"), None))
        else:
            out.append((s._replace(rebuild="done"), None))  # the walk restarts instead
    elif s.rebuild == "filled" and (s.erasure in ("idle", "done") or live):
        bad = REBUILT_BACK if s.erasure == "done" and 0 in (s.twin or ()) else None
        out.append((s._replace(rows=s.twin or frozenset(), twin=None, rebuild="done"), bad))
    if not s.copied and s.rebuild != "filled":
        # The walk's next page: whatever ClickHouse holds past thread 0.
        out.append((s._replace(heads=s.heads | (s.rows - {0}), copied=True), None))
    # Without --allow-live no erasure runs while the twin fills.
    if s.copied and (live or s.rebuild != "filled"):
        if s.erasure == "idle":
            out.append((s._replace(heads=s.heads - {0}, erasure="deleted"), None))
        elif s.erasure == "deleted":
            out.append((s._replace(rows=s.rows - {0}, erasure="done"), None))
    if s.copied and s.rebuild == "done" and not {1} <= s.heads | s.rows:
        out = [(n, METADATA_LOST) for n, _ in out] or [(s._replace(rebuild="lost"), METADATA_LOST)]
    return out


def rebuild_broken(variant: str | None) -> set[str]:
    start = Rebuild(frozenset({0, 1}), None, frozenset({0}), False, "idle", "idle")
    return _explore(start, lambda s: _rebuild_steps(s, variant))


def switch_broken(variant: str | None) -> set[str]:
    return (
        copy_broken(variant)
        | titled_broken(variant)
        | expiry_broken(variant)
        | (rebuild_broken(variant))
    )


def test_the_switch_keeps_its_guarantees() -> None:
    assert switch_broken(None) == set()


def test_each_broken_switch_variant_breaks_its_guarantee() -> None:
    for variant, guarantee in SWITCH_BROKEN.items():
        assert guarantee in switch_broken(variant), variant


if __name__ == "__main__":
    test_the_publication_converges_and_lands_nothing_erased()
    test_each_broken_variant_breaks_its_guarantee()
    test_the_switch_keeps_its_guarantees()
    test_each_broken_switch_variant_breaks_its_guarantee()
    print("conversation threads model: the guarantees hold, and each broken variant fails")
