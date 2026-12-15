"""Apply the indexes other Loom instances ship.

`code.paths_ingest` stages a shipment for an entry whose `indexer` is `external`; this
loop applies each namespace's pending batches whose every part arrived, in the order
they were created (`server.code.app.index.paths_apply`): a delta only on the commit it
follows, a complete snapshot at any head. A batch larger than a pass continues at its
cursor in the next one, and an apply that runs twice writes the same rows once.

Two copies of the worker can overlap (a lease handover, two colours during a deploy).
A namespace's batches are applied under its lease, and only under it: the lease orders
the applies of one namespace. A lease another worker holds, or one the lease store
cannot give, leaves the namespace's batches for the next pass. So does a pass whose
budget is spent: it takes no further lease and reads no further batch, so a batch it
did not reach is as its upload left it.

The list a pass reads before it holds a lease says which namespaces to visit, and
nothing else. The pass reads it a page at a time, the namespace with the oldest ready
batch first, until no namespace is left or its budget is spent, and visits a namespace
once, so the namespaces whose batches wait every pass (a lease held elsewhere, model
calls switched off, an erasure) keep it from no other namespace. Under the lease the
worker reads the namespace's oldest ready batch (a pending one whose every part is
stored, or whose apply has begun), takes it, and reads again, up to `_BATCHES_PER_PASS`
batches a pass. So a batch whose last part arrived after the list was read, or while
another batch was being applied, is taken in its turn, and a batch that another worker
settled is not taken at all. Under the lease, too, a batch that a later one of its
namespace has overtaken is failed, and so are the batches of a namespace that the
registry, read then, gives no externally indexed entry.

A delta is refused when the index is not at the commit it follows, and a refused batch
stays failed. So a delta is not refused while an older batch of its namespace is ready,
which is one whose last part arrived after the worker took the delta: the delta waits,
and the next pass takes the older batch first. An older batch that still lacks a part
holds nothing back, and a delta that follows it is refused. That is by design: a
shipment's parts are uploaded before the next shipment starts.

An org that is not active on this cell takes no work (the rule is in
server/workers/registry.py). A pass reads the refused orgs once, before its list, and
both its list and its reads under a lease leave them out; a pass whose cell gate is
shut takes nothing. Before a namespace's lease is taken, and so before any of its
batches is read, the pass asks whether its org takes work, and again before each
further batch. A refused org's batches are not taken, applied or failed: they stay as
they are, and the first pass after the org is active again applies them. A batch whose
apply has begun waits too, at its cursor, unlike a begun batch the fleet check lets go
on: the entry's state names it as unfinished, which is what an answer reads to say
that the index is half applied, and the suspended org's calls are refused meanwhile.

Under the Postgres authority a batch is a `code_paths` job (`pg_paths_jobs`), and the pass
claims due jobs one at a time until none is due or its budget is spent. The job's serial
key, its namespace, replaces the apply lease: one job of a namespace runs at a time, and
the claim takes the namespace's oldest created due job. Each run holds the job under a
lease it renews (`jobs.renewed`), makes the checks above in their order on the job and
applies it through a store that is the job (`pg_paths_jobs.JobBatches`): every ClickHouse
write goes under the lease renewed for it, so an erasure that fences the job waits for its
last insert, and the cursor is saved in the job under its token. A run that stops without
settling the batch, at the budget or at a wait, hands the job back at its cursor: due at
once at the budget, when an older batch of its namespace is due for the other waits, and
otherwise a pass interval later. A batch whose runs stopped `_ATTEMPTS` times before they
ended (a lost lease, a process that stopped) is failed; a hand-back does not count.
"""

from __future__ import annotations

import contextlib
import logging
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import cast
from urllib.parse import quote
from uuid import UUID

from server.auth.context import current_caller
from server.code.app.index import erasing, history_bound, repo_registry
from server.code.app.index.paths_apply import apply_batch
from server.code.app.index.registry import ensure_registered
from server.code.app.paths_ingest import fleet_takes_shipments
from server.code.domain.index.paths_jobs import KIND
from server.code.domain.index.repos import (
    RepoConfig,
    configured_repos,
    externally_indexed,
    repo_for_namespace,
)
from server.code.domain.index.state import SHIPMENT_CHAIN_KEY, chain_of
from server.code.store.index import CodeRepo, pg_paths_jobs
from server.code.store.index.paths_staging import PathsBatch
from server.core import jobs, leases, org_registry, pg
from server.core.ch import sequential_reads
from server.core.errors import ValidationError, caller_text
from server.llm import customer
from server.workers import pass_context
from server.workers.status import record_pass, set_worker_identity

logger = logging.getLogger("loom.workers.code_paths_apply")

# not a setting: a first index is cut into passes of this length; the cursor continues it
MAX_PASS_SECONDS = 900.0
# The share of a pass in which a namespace may be visited, a batch read and a round
# started; the rest is for the round under way.
_START_SHARE = 0.75
# A namespace's apply lease: what orders its applies. A dead holder's lease expires.
_LEASE_TTL_S = 120  # not a setting: the lease takeover protocol between workers
# How many namespaces one read of the list returns. A pass reads the page after it
# once it has gone through this one.
# not a setting: a pass reads every page; this bounds the rows of one statement
_NAMESPACES_PER_PAGE = 150
# How many batches of one namespace a pass takes, applied or failed; the rest wait for
# the next pass. The loop reads the next batch from the store after each one.
# not a setting: the pass's budget paces the apply; this ends a loop the store feeds
_BATCHES_PER_PASS = 3
# The error of a batch that became complete after the apply of a later batch of its
# namespace had begun, as `code.paths_status` returns it.
_OVERTAKEN = (
    "VALIDATION_FAILED: index shipment refused: the batch was started before a shipment "
    "that is already applied or being applied; ship it again"
)
_UNOWNED = "VALIDATION_FAILED: the namespace has no externally indexed entry"
# Under the Postgres authority: a run's lease on its job, renewed before each write.
_LEASE_S = 120.0  # not a setting: what an erasure waits for a run's last insert
# A batch whose runs stopped this often before they ended is failed; a hand-back does not
# count, so a first index cut into any number of passes is not.
_ATTEMPTS = 3  # not a setting: a bound on the runs of one shipment
# How long a job that waits is left before a claim takes it again: the pass interval.
_WAIT_S = 60.0  # not a setting: the pass a ClickHouse-only batch waits
_STOPPED = (
    f"the apply stopped {_ATTEMPTS} times before it ended (its lease lost or its process stopped)"
)
_NO_WORK = "the org takes no work on this cell"


@dataclass
class CodePathsApplyResult:
    batches_applied: int = 0
    batches_failed: int = 0
    paths: int = 0
    embedded: int = 0
    embed_stubs: int = 0
    partial: bool = False
    errors: list[str] = field(default_factory=list)
    # whether the fleet lets this pass take a batch (`_fleet_takes`); None until asked
    fleet_takes: bool | None = None


def apply_lease_name(org: str, ns: str) -> str:
    return f"code_paths_apply:{quote(org, safe='')}/{quote(ns, safe='')}"


async def run_pass() -> CodePathsApplyResult:
    result = CodePathsApplyResult()
    with record_pass("code_paths_apply") as rec:
        await _run(result)
        rec.outcome = {
            "batches_applied": result.batches_applied,
            "batches_failed": result.batches_failed,
            "paths": result.paths,
            "embedded": result.embedded,
            "embed_stubs": result.embed_stubs,
            "partial": result.partial,
        }
    return result


async def _run(result: CodePathsApplyResult) -> None:
    from server.code.app.index.repo_registry import refresh_db_repos

    stop_after = time.monotonic() + _START_SHARE * MAX_PASS_SECONDS
    await refresh_db_repos()  # an entry added a moment ago is known
    repo = CodeRepo()
    seen: set[tuple[str, str]] = set()
    refused = await org_registry.work_refused()
    if refused is None:
        pass  # the cell gate is shut: nothing is taken
    elif pg.enabled():
        await _run_jobs(result, refused, stop_after)
    else:
        async with contextlib.aclosing(_listed(repo, refused)) as listed:
            async for pair in listed:
                if time.monotonic() >= stop_after:
                    result.partial = True  # what the list names from here waits
                    break
                if pair not in seen:  # a later page can name a namespace again (`_listed`)
                    seen.add(pair)
                    await _visit(repo, *pair, refused, result, stop_after)
    await _publish_bounds(repo, refused)


async def _listed(repo: CodeRepo, refused: list[str]) -> AsyncGenerator[tuple[str, str], None]:
    """The namespaces that hold a ready batch, the one with the oldest ready batch
    first. The list holds each namespace's oldest ready batch, which says where the
    namespace stands in that order and no more than that. It is read a page at a time,
    each page after the last batch of the one before it, until a page is not full. The
    pass asks its budget at every namespace named, and stops reading when it is spent.

    A namespace's oldest ready batch can change while the pass runs: the pass applied
    it, or another worker did. A later page then names the namespace a second time, by
    a younger batch, and the pass, which visits a namespace once, passes it over. The
    `refused` orgs' namespaces are not named."""
    after: PathsBatch | None = None
    while True:
        page = await repo.pending_paths_batches(
            namespaces=_NAMESPACES_PER_PAGE, after=after, refused=refused
        )
        for row in page:
            yield str(row["org"]), str(row["namespace"])
        if len(page) < _NAMESPACES_PER_PAGE:
            return
        after = page[-1]


async def _visit(
    repo: CodeRepo,
    org: str,
    ns: str,
    refused: list[str],
    result: CodePathsApplyResult,
    stop_after: float,
) -> None:
    """One namespace of a pass. What ends its visit early is the namespace's own, and
    the pass goes on with the next one."""
    pass_context.set_namespace(ns)
    set_worker_identity("code_paths_apply", org=org, namespace=ns)
    try:
        await _apply_namespace(repo, org, ns, refused, result, stop_after)
    except customer.HOLDS:
        return  # the org's model calls are held: its batches wait
    except leases.LeaseLost:
        logger.warning("code_paths_apply: lease of %s/%s lost; its batches wait", org, ns)
    except Exception as e:  # one namespace must not stop the others
        logger.exception("code_paths_apply: %s/%s failed", org, ns)
        result.errors.append(f"{org}/{ns}: {type(e).__name__}")
        pass_context.note_failure(e, ns)


async def _take_lease(org: str, ns: str) -> leases.Lease | None:
    """The namespace's apply lease; None while another worker holds it, and when the
    lease store cannot be asked, which is logged. Either way the namespace's batches
    wait for the next pass: none is applied or failed without the lease."""
    name = apply_lease_name(org, ns)
    try:
        return await leases.take(name, ttl_s=_LEASE_TTL_S)
    except leases.LeaseUnavailable as e:
        logger.warning("code_paths_apply lease %s: %s; its batches wait", name, e.__cause__ or e)
        return None


async def _next_ready(repo: CodeRepo, org: str, ns: str, refused: list[str]) -> PathsBatch | None:
    """The namespace's oldest ready batch (`pending_paths_batches`), as its row is now;
    None when it has none. It is read under the namespace's lease, before each batch a
    pass takes, because an earlier read can be behind in two ways. A batch whose last
    part arrived since is older than the one that read gave. And another worker may
    have applied the batch that read gave: a complete snapshot applied again would take
    the index back to its commit. The row carries the cursor the apply continues at.
    None too when the org is one of the `refused`."""
    with sequential_reads():
        ready = await repo.pending_paths_batches(org, ns, refused=refused)
    return ready[0] if ready else None


async def _fleet_takes(result: CodePathsApplyResult) -> bool:
    """Whether the pass may take a batch: every live replica runs a build that knows a
    shipped index (`fleet_takes_shipments`, which also refuses an upload), asked once a
    pass. A replica of an earlier build cannot say that a shipment is half applied, so
    while one is live, or the fleet cannot be read, a batch that is not taken stays as
    its upload left it: ready, neither taken nor failed. A batch whose row has a cursor
    is not asked about: its apply has begun, and held there it would leave rows of two
    commits under that replica. It is carried to its end."""
    if result.fleet_takes is None:
        result.fleet_takes = await fleet_takes_shipments()
        if not result.fleet_takes:
            logger.warning(
                "code_paths_apply: a live replica runs a build without the shipped index, "
                "or the fleet could not be read: ready batches wait, a begun one goes on"
            )
    return result.fleet_takes


async def _overtaken(repo: CodeRepo, batch: PathsBatch) -> bool:
    """Whether the apply of a batch that `batch`'s namespace created after it has begun.
    A batch that lacks a part is passed over, so one created earlier can become complete
    later. Applied then, a complete snapshot would take the head back behind an applied
    batch, or rewrite paths that a half-applied one has written and does not visit
    again."""
    org, ns = str(batch["org"]), str(batch["namespace"])
    with sequential_reads():
        return await repo.later_paths_batch_begun(org, ns, batch["created_at"])


async def _fail_unowned(
    repo: CodeRepo, org: str, ns: str, refused: list[str], result: CodePathsApplyResult
) -> None:
    """The batches of a namespace that has no externally indexed entry (it was removed,
    or turned local, since the upload): nothing applies them. They are failed under the
    namespace's lease, each as it is then (`_next_ready`): a worker that still applies
    one holds the lease, and would write the row it has in memory over the failed one.
    Before each one is read, and again once it is read, the pass asks whether the org
    still takes work: an org suspended since the visit began has no further batch
    failed, and the rest stay ready.

    The entry's state is left as it is. It names a batch from right before that
    batch's first write to the index (`SHIPMENT_UNFINISHED_KEY`), so the rounds that a
    batch failed here had applied stay under its name, and an entry that takes
    shipments again takes no delta over them."""
    for _ in range(_BATCHES_PER_PASS):
        if not org_registry.takes_work(org, refused):
            return  # its org was suspended since the visit began: the rest waits
        batch = await _next_ready(repo, org, ns, refused)
        if batch is None or not org_registry.takes_work(org, refused):
            return  # none left, or its org was suspended while the batch was read
        await repo.write_paths_batch(batch, status="failed", error=_UNOWNED)
        result.batches_failed += 1


async def _apply_owned(
    repo: CodeRepo,
    cfg: RepoConfig,
    refused: list[str],
    result: CodePathsApplyResult,
    stop_after: float,
) -> None:
    """Apply an entry's ready batches in the order they were created, one at a time:
    the oldest is read, taken, and the oldest is read again (`_next_ready`), so a batch
    that became ready while another was applied is not passed by a later one. A batch
    that is cut by the budget or has to wait ends the namespace for this pass: the
    batches after it follow its commit. So does a batch that is read a second time: its
    row could not be settled, and the next pass takes it again. Once the pass's budget
    is spent no further batch is read. One that a later batch has overtaken is failed,
    on its row alone, since the index is at the later shipment and nothing is wrong
    with it. A batch that is not taken yet waits, and ends the namespace for this pass,
    while the fleet does not take shipments (`_fleet_takes`). Whether the org still
    takes work is asked before each batch is read and again once it is read, before
    the batch is taken or failed: a refused org's batch stays as it is."""
    org, ns = cfg.org, cfg.namespace
    counters: dict[str, int] = {}
    if not org_registry.takes_work(org, refused):
        return  # suspended while the lease and the entry were read: nothing is written
    await ensure_registered(cfg)
    taken: set[str] = set()
    for _ in range(_BATCHES_PER_PASS):
        if time.monotonic() >= stop_after:
            result.partial = True  # the batches not read wait for the next pass
            break
        if not org_registry.takes_work(org, refused):
            break  # its org was suspended since the visit began: the rest waits
        batch = await _next_ready(repo, org, ns, refused)
        if batch is None or str(batch["batch_id"]) in taken:
            break
        if not batch["cursor"] and not await _fleet_takes(result):
            break  # the batches after it follow it
        overtaken = await _overtaken(repo, batch)
        if not org_registry.takes_work(org, refused):
            break  # its org was suspended while the batch was read: it stays as it is
        taken.add(str(batch["batch_id"]))
        if overtaken:
            await repo.write_paths_batch(batch, status="failed", error=_OVERTAKEN)
            result.batches_failed += 1
            continue
        with customer.for_org(org, namespace=ns, subject=current_caller()[0]):
            outcome = await apply_batch(repo, cfg, batch, stop_after=stop_after, counters=counters)
        result.batches_applied += outcome == "applied"
        result.batches_failed += outcome == "failed"
        result.partial = result.partial or outcome == "partial"
        if outcome in ("partial", "waiting"):
            break
    result.paths += counters.get("paths", 0)
    result.embedded += counters.get("embedded", 0)
    result.embed_stubs += counters.get("embed_stubs", 0)


async def _entry_now(org: str, ns: str) -> tuple[RepoConfig | None, bool]:
    """(the namespace's externally indexed entry, whether the answer may be acted on).
    This process's registry snapshot can be `code_repos_refresh_seconds` older than an
    entry that was added, or turned external, a moment ago, and another replica may have
    taken a shipment for it already. So before the namespace is said to have no such
    entry the registry is read now. When that read fails the answer is (None, False):
    no batch is failed on a snapshot that may be behind."""
    cfg = repo_for_namespace(org, ns)
    if externally_indexed(cfg):
        return cfg, True
    if not await repo_registry.read_registry():
        return None, False
    cfg = repo_for_namespace(org, ns)
    return (cfg if externally_indexed(cfg) else None), True


async def _apply_namespace(
    repo: CodeRepo,
    org: str,
    ns: str,
    refused: list[str],
    result: CodePathsApplyResult,
    stop_after: float,
) -> None:
    """One namespace's ready batches, under its lease: applied for an entry another
    Loom instance indexes, failed for a namespace that has no such entry any more
    (`_entry_now`), and left as they are while the fleet does not take shipments
    (`_fleet_takes`). The entry and the batches are read under the lease. Nothing is
    done for an org that takes no work (`org_registry.takes_work`): no lease is taken
    and no batch read."""
    if not org_registry.takes_work(org, refused):
        return  # its org is not active on this cell: its batches wait as they are
    if await erasing.being_erased(org, ns):
        return  # nothing is written: the purge deletes its batches
    lease = await _take_lease(org, ns)
    if lease is None:
        return  # another worker is applying it, or the lease store did not answer
    async with lease.renewed():
        cfg, known = await _entry_now(org, ns)
        if cfg is None:
            if known and await _fleet_takes(result):
                await _fail_unowned(repo, org, ns, refused, result)
        elif not await customer.switched_off(org):
            # new chunks are embedded: the batches wait while its model calls are off
            await _apply_owned(repo, cfg, refused, result, stop_after)


@dataclass
class _Served:
    """Under the Postgres authority, the org the claim served last, across passes: the
    next claim starts past it."""

    after: str | None = None


_served = _Served()


@dataclass(frozen=True)
class _End:
    """How a run ends its job: `done`, `failed` for good with `text`, or handed `back`
    with `text` as its reason, due again `delay_s` from now."""

    how: str
    text: str = ""
    delay_s: float = _WAIT_S


async def _run_jobs(result: CodePathsApplyResult, refused: list[str], stop_after: float) -> None:
    """Claim and run due `code_paths` jobs one at a time until none is due or the pass's
    budget is spent. A job claimed a second time in a pass (handed back and due again at
    once) is handed back unrun and ends the pass, so no pass loops on one job."""
    seen: set[UUID] = set()
    while True:
        if time.monotonic() >= stop_after:
            result.partial = True  # the jobs not claimed wait for the next pass
            return
        pass_context.check_stop()
        org, taken = await jobs.claim(
            KIND, limit=1, lease_s=_LEASE_S, after=_served.after, refused=refused
        )
        if org is not None:
            _served.after = org
        if not taken:
            return
        job = taken[0]
        if job.id in seen:
            await _end(job, _End("back", "claimed twice in one pass", 0))
            return
        seen.add(job.id)
        await _run_job(job, refused, result, stop_after)


async def _run_job(
    job: jobs.Job, refused: list[str], result: CodePathsApplyResult, stop_after: float
) -> None:
    """Run one claimed job under its renewed lease and end it under its token. A run
    that loses the job (an erasure fenced it, its renewals failed) leaves it to its
    lease."""
    pass_context.set_namespace(job.namespace)
    set_worker_identity("code_paths_apply", org=job.org, namespace=job.namespace)
    if job.attempts - int(job.payload.get("handed_back") or 0) > _ATTEMPTS:
        if not org_registry.takes_work(job.org, refused):
            await _end(job, _End("back", _NO_WORK))  # failed once its org takes work again
            return
        result.batches_failed += 1
        await _end(job, _End("failed", caller_text(ValidationError(_STOPPED))))
        return
    try:
        async with jobs.renewed(job, _LEASE_S) as held:
            end = await _settle(held, refused, result, stop_after)
            held.stop()
            await _end(held.job, end)
    except jobs.JobLost:
        logger.info("code_paths_apply: job %s lost its claim (fenced, or not renewed)", job.id)


async def _end(job: jobs.Job, end: _End) -> None:
    try:
        if end.how == "done":
            await jobs.complete(job)
        elif end.how == "failed":
            await jobs.fail(job, end.text[:500])
        else:
            await pg_paths_jobs.hand_back(job, end.text, delay_s=end.delay_s)
    except jobs.JobLost:
        logger.info("code_paths_apply: job %s lost its claim before it ended", job.id)


async def _settle(
    held: jobs.Held, refused: list[str], result: CodePathsApplyResult, stop_after: float
) -> _End:
    """What a run does with its job: the checks a namespace's visit makes, in their order,
    then the apply (`apply_batch`) through the job's store. A namespace being erased, an
    entry that cannot be read, held model calls, a fleet that does not take shipments
    (for a batch not taken yet) and an org that takes no work hand the job back; a
    namespace with no externally indexed entry and a batch a later one has overtaken
    fail it. Whether the org takes work is asked first, and again right before the job
    is failed or applied, as a visit asks it once a batch is read: an org suspended
    meanwhile has its job handed back, not failed. An error outside the apply hands the
    job back, as a visit's leaves its namespace's batches as they are."""
    job = held.job
    org, ns = job.org, job.namespace
    try:
        if not org_registry.takes_work(org, refused):
            return _End("back", _NO_WORK)
        if await erasing.being_erased(org, ns):
            return _End("back", "the namespace is being erased")
        cfg, known = await _entry_now(org, ns)
        if cfg is None:
            if not known or not await _fleet_takes(result):
                return _End("back", "the entry was not read, or the fleet takes no shipment yet")
            if not org_registry.takes_work(org, refused):
                return _End("back", _NO_WORK)
            result.batches_failed += 1
            return _End("failed", _UNOWNED)
        if await customer.switched_off(org):
            return _End("back", "the org's model calls are switched off")
        if "cursor" not in job.payload and not await _fleet_takes(result):
            return _End("back", "not every replica takes a shipped index yet")
        overtaken = await pg_paths_jobs.overtaken(job)
        if not org_registry.takes_work(org, refused):
            return _End("back", _NO_WORK)
        if overtaken:
            result.batches_failed += 1
            return _End("failed", _OVERTAKEN)
        await ensure_registered(cfg)
        store = pg_paths_jobs.JobBatches(held, _LEASE_S)
        counters: dict[str, int] = {}
        with customer.for_org(org, namespace=ns, subject=current_caller()[0]):
            batch = await store.batch()
            outcome = await apply_batch(
                cast(CodeRepo, store), cfg, batch, stop_after=stop_after, counters=counters
            )
        result.paths += counters.get("paths", 0)
        result.embedded += counters.get("embedded", 0)
        result.embed_stubs += counters.get("embed_stubs", 0)
        if outcome == "applied":
            result.batches_applied += 1
            return _End("done")
        if outcome == "failed":
            result.batches_failed += 1
            return _End("failed", store.ended[1] if store.ended else "")
        if outcome == "partial":
            result.partial = True
            return _End("back", "the pass's budget is spent", 0)
        # the next claim takes an older ready batch first, once it is due
        older = await pg_paths_jobs.older_ready(held.job)
        return _End("back", "the apply waits", _WAIT_S if older is None else older.due_in_s)
    except customer.HOLDS:
        return _End("back", "the org's model calls are held")
    except jobs.JobLost:
        raise
    except Exception as e:  # one job must not stop the others
        logger.exception("code_paths_apply: job %s of %s/%s failed", job.id, org, ns)
        result.errors.append(f"{org}/{ns}: {type(e).__name__}")
        pass_context.note_failure(e, ns)
        return _End("back", type(e).__name__)


async def _shipped_chain(repo: CodeRepo, org: str, ns: str) -> list[tuple[str, int]]:
    """The first-parent chain the entry's last applied shipment carried, from the state
    row the apply keeps it in: the batch row expires, and the bound of a head that ships
    nothing for longer is still resolved. Empty before a shipment, when the row is of
    another commit than the indexed head or holds no chain, and while the namespace is
    being erased."""
    state = await repo.all_state(org, ns)
    row = state.get(SHIPMENT_CHAIN_KEY) or {}
    head = str((state.get("git_head") or {}).get("value") or "")
    chain = chain_of(str(row.get("detail") or "")) if head and row.get("value") == head else []
    if not chain or await erasing.being_erased(org, ns):
        return []
    return chain


async def _publish_bounds(repo: CodeRepo, refused: list[str] | None) -> None:
    """Resolve again where each externally indexed entry's head sits in the merged-PR
    ledger, from the chain of the shipment it last applied: the ledger can gain the
    head's own change after the shipment, and the built-in pass resolves the bound
    every pass for the same reason. Only for the orgs that take work."""
    for cfg in org_registry.taken(configured_repos(), refused, lambda c: c.org):
        if not externally_indexed(cfg):
            continue
        try:
            chain = await _shipped_chain(repo, cfg.org, cfg.namespace)
            await history_bound.publish_shipped(cfg, repo, chain)
        except Exception as e:  # noqa: BLE001 — an advisory row never fails the pass
            logger.warning("code_paths_apply: bound of %s not resolved: %s", cfg.label, e)
