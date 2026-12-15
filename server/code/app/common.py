"""Shared plumbing for the code.* handlers: kill switch, namespace
defaulting, calibration resolution and fire-and-forget trace logging. The
code plane's span helpers live in `server.code.app.spans`."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
import uuid
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, TypedDict

from server.code.app.call_identity import code_call_identity
from server.code.app.spans import (
    current_otel_ids,
    set_code_span_attributes,
)
from server.core.background import create_deferred_task
from server.core.errors import PreconditionFailedError, ValidationError, caller_text
from server.core.relative_paths import without_dot_slashes
from server.core.ttl_cache import TtlCache
from server.observability import degradations
from server.observability.consumer import current_consumer
from server.settings import settings

logger = logging.getLogger(__name__)

_TRACE_TASKS: set[asyncio.Task[None]] = set()


def repo_relative(path: str) -> str:
    """A path as the index stores it: `./src/x` and `/src/x` → `src/x`, and
    `.github/workflows/ci.yml` KEPT. `str.lstrip("./")` would strip characters, not a
    prefix, and eat the dot of every dot-directory path."""
    p = path.strip().replace("\\", "/")
    p = without_dot_slashes(p)
    return p.lstrip("/")


def tier_of(rows: list[Any]) -> str:
    """Bounded tier summary for a result set: 'scip' when every row is
    compiler-indexed, 'treesitter' when none is, 'mixed' otherwise, '' for
    no rows. Rows may be dicts or objects with a `tier` attribute."""
    tiers: set[str] = set()
    for r in rows:
        t = r.get("tier") if isinstance(r, dict) else getattr(r, "tier", "")
        tiers.add(str(t or ""))
    tiers.discard("")
    if not tiers:
        return ""
    if tiers == {"scip"}:
        return "scip"
    if "scip" not in tiers:
        return "treesitter"
    return "mixed"


def risk_for(rows: list[Any]) -> str:
    """Retrieval-risk convention for structural (graph/symbol) answers:
    nothing -> 'abstain'; every row compiler-indexed -> 'low'; any
    parser-tier row -> 'medium' (name-resolved edges can be wrong)."""
    if not rows:
        return "abstain"
    return "low" if tier_of(rows) == "scip" else "medium"


if TYPE_CHECKING:
    from server.code.domain.index.repos import RepoConfig
    from server.code.domain.index.state import IndexState
    from server.code.store.index import CodeRepo


def require_code_intel() -> None:
    """Kill switch (rollback level 1): every code.* handler but `code.repo.remove` and
    `code.repo.remove_all` calls this first."""
    if not settings.code_intel_enabled:
        raise PreconditionFailedError(
            "code intelligence is disabled on this deployment (LOOM_CODE_INTEL_ENABLED=false)"
        )


def plane_org_for(op_name: str) -> str:
    """The org an op is authorized against — and its handler reads — when the
    body names none. code.* defaults to the code plane (its handler's
    `resolve_code_identity`), tracker.* to the tracker org (which falls back to
    the code org: the two planes mirror one repository). Every
    other op returns "", and an absent org is the verified token's own single
    org (`server.transport.gates.resolve_org`)."""
    if op_name.startswith("code."):
        return str(settings.code_org)
    if op_name.startswith("tracker."):
        return str(settings.tracker_org or settings.code_org or "")
    return ""


# The gate's refusal of the default code namespace for this request, if any: the
# handler then refuses to default too, never reading a namespace the gate did not check.
_GATE_DEFAULT_REFUSED: ContextVar[Exception | None] = ContextVar(
    "code_gate_default_refused", default=None
)


def plane_namespace_for(op_name: str, org: str | None = None) -> str:
    """The namespace a code.* op in `org` (default: the code org) is authorized
    against — and its handler reads — when the body names none: the deployment's
    code namespace (`repos.default_code_namespace`, which may refuse it). "" for
    every other op."""
    if not op_name.startswith("code."):
        return ""
    from server.code.domain.index.repos import default_code_namespace

    return default_code_namespace(org or str(settings.code_org))


def note_gate_default_refused(refused: Exception | None) -> None:
    """What the request gate decided about the default namespace, for this request's
    handler (`resolve_code_identity`); the gate sets it on every call."""
    _GATE_DEFAULT_REFUSED.set(refused)


def gate_default_refused() -> Exception | None:
    """The request gate's refusal of the default namespace for this request, if any."""
    return _GATE_DEFAULT_REFUSED.get()


# The most code namespaces a refusal names; `code.repos` lists the rest.
NAMESPACES_NAMED = 20


def name_a_namespace(readable: Sequence[str] | None = None) -> str:
    """What a code call that names no namespace is told to do: name one of `readable`,
    the code namespaces its caller reads (the first `NAMESPACES_NAMED`, then how many
    more), or, with none or where they were not read (None), find one in `code.repos`."""
    if not readable:
        return "name the code namespace to read (code.repos lists them)"
    more = len(readable) - NAMESPACES_NAMED
    rest = f" and {more} more; code.repos lists them" if more > 0 else ""
    named = ", ".join(readable[:NAMESPACES_NAMED])
    return f"name one of the code namespaces you can read: {named}{rest}"


def namespaces_field(readable: Sequence[str] | None) -> dict[str, list[str]]:
    """The `namespaces` the body of such a refusal carries: the names its message gives,
    possibly none. No field where the names were not read (None): an empty list would
    say the caller reads none."""
    return {} if readable is None else {"namespaces": list(readable[:NAMESPACES_NAMED])}


class NoCodeNamespaceError(ValidationError):
    """A code call in `org` names no namespace and the deployment sets no default. Its
    body lists as `namespaces` the code namespaces the caller reads there, where they
    were read. A handler does not know them and raises it without: the transport that
    answers it reads them, within the caller's budget (`gates.handler_refusal`)."""

    def __init__(self, org: str, readable: Sequence[str] | None = None) -> None:
        super().__init__(
            "no code namespace given and this deployment sets no default "
            f"(LOOM_CODE_NAMESPACE); {name_a_namespace(readable)}",
            **namespaces_field(readable),
        )
        self.org = org


def resolve_code_identity(org: str, namespace: str) -> tuple[str, str]:
    """Default empty org/namespace to the deployment's code namespace so a
    caller on a personal namespace lands on the indexed repo without knowing
    its name. Explicit values pass through (authz already ran on them). A
    deployment that sets no default (LOOM_CODE_ORG / LOOM_CODE_NAMESPACE empty)
    refuses a request naming none: a read of namespace "" answers nothing."""
    from server.code.domain.index.repos import default_code_namespace

    org = org or settings.code_org
    if not namespace and (refused := gate_default_refused()) is not None:
        raise refused  # the gate checked no namespace: a registry read since changes nothing
    namespace = namespace or default_code_namespace(org)
    if org and not namespace:
        raise NoCodeNamespaceError(org)
    if not org:
        missing = "org" if namespace else "org and namespace"
        raise ValidationError(
            f"no code {missing} given and this deployment sets no default (LOOM_CODE_ORG); "
            f"{name_a_namespace()}"
        )
    return org, namespace


async def resolve_code_thresholds(org: str, ns: str) -> tuple[float, float, float]:
    """(abstain_threshold, noise_floor, confident_similarity): the last is the cosine
    of a confident hit, the top of the scale `retrieval_confidence` is read on.
    Per-namespace calibration when present (code.calibrate seeds it), else the
    embedder's boot calibration, else the scalar fallbacks."""
    from server.memory.app.embedder_calibration import (
        effective_abstain_threshold,
        effective_noise_floor,
        effective_rerank_skip_above,
        resolve_calibration,
    )

    calibration = await resolve_calibration(org, ns)
    return (
        effective_abstain_threshold(settings.memory_search_abstain_threshold, calibration),
        effective_noise_floor(settings.memory_search_min_similarity, calibration),
        effective_rerank_skip_above(settings.llm_rerank_skip_above, calibration),
    )


def new_trace_run_id() -> str:
    return uuid.uuid4().hex


def freshness_status(lag: int, stale: bool) -> str:
    """One word an agent can read without arithmetic:
    `fresh` (at the tip), `behind` (trails by a few merged commits, under the
    stale threshold), `stale` (over it), `unknown` (no watermark or the clone
    was unreadable, lag -1). A block whose `stale_reason` is `shipment_unfinished`
    says `stale` whatever its lag, which is then -1 (`index_as_of`)."""
    if lag < 0:
        return "unknown"
    if stale:
        return "stale"
    return "fresh" if lag == 0 else "behind"


# (org, ns) -> (as_of block, the failed lag read's text or "", the shipment the block
# was built under for an entry another Loom instance indexes and None for any other).
# The block is one point read of code_index_state plus a cached rev-list, and a
# code.search fan-out asks for it once per namespace per call. 30 s per namespace per
# worker; code.refresh and the ingest pass invalidate it when git_head moves. The head
# of an entry another Loom instance indexes moves in the process that applies its
# shipments, and a shipment can end at the head's own commit with another remote tip
# and lag, so `index_as_of` reads that head and the last shipment on every call.
_AsOf = tuple[dict[str, Any], str, str | None]
_AS_OF_CACHE: TtlCache[tuple[str, str], _AsOf] = TtlCache(30.0, name="code.as_of", maxsize=2000)


def invalidate_index_as_of(org: str, ns: str) -> None:
    _AS_OF_CACHE.pop((org, ns))


@dataclass(frozen=True)
class ShipmentWatch:
    """The shipment marks of an entry another Loom instance indexes, as one statement
    read them: whether its state names a shipment that is not applied to its end, its
    head, and the shipment it last applied.

    An answer takes them before it reads index rows (`shipment_watch`) and again when
    it makes its freshness block. A shipment writes its rows between naming itself and
    moving the head, and it records itself as the last one applied at its end, so one
    that wrote any row between the two reads shows in one of them (`moved`). `unread`
    is the marks that could not be read: nothing is known of the rows read after.
    `later` keeps the marks of each block made from these, the last one last."""

    unfinished: bool = False
    head: str = ""
    applied: str = ""
    unread: bool = False
    later: list[ShipmentWatch] = field(default_factory=list, compare=False, repr=False)

    def moved(self, later: ShipmentWatch) -> bool:
        """Whether a shipment was being applied at this read or at `later`, or was
        applied whole between them: one that begins and ends in between names no
        shipment at either read, and leaves another last shipment, and another head
        unless it is a snapshot of the head's own commit."""
        named = self.unfinished or later.unfinished
        return named or (self.head, self.applied) != (later.head, later.applied)


def _marks_of(state: IndexState) -> ShipmentWatch:
    """The marks in state rows read by one statement."""
    from server.code.domain.index.state import SHIPMENT_KEY, shipment_unfinished

    return ShipmentWatch(
        unfinished=shipment_unfinished(state, external=True),
        head=str((state.get("git_head") or {}).get("value") or ""),
        applied=str((state.get(SHIPMENT_KEY) or {}).get("value") or ""),
    )


async def shipment_watch(repo: CodeRepo, org: str, ns: str) -> ShipmentWatch | None:
    """The marks an answer takes before its first read of index rows, to hand to its
    freshness block after the last one. None for an entry this deployment indexes
    itself, which reads nothing: the registry entry in memory decides. The read is
    fail-open, as the block is: marks that cannot be read are noted and returned as
    `unread`, and the answer's block is then unknown."""
    from server.code.domain.index.repos import externally_indexed, repo_for_namespace

    if not externally_indexed(repo_for_namespace(org, ns)):
        return None
    try:
        return await shipment_marks(repo, org, ns)
    except Exception as err:  # noqa: BLE001 — unknown freshness, not an error
        degradations.partial("code_index", "as_of_unread", err)
        return ShipmentWatch(unread=True)


# (org, ns) -> (note, failed read's text or ""). Sixty seconds per namespace; the count
# behind it is `table_counts`' fingerprint-cached scan, held a minute while the entry is
# building and ten otherwise (code_context).
_COVERAGE_NOTE_CACHE: TtlCache[tuple[str, str], tuple[str, str]] = TtlCache(
    60.0, name="code.coverage_note", maxsize=256
)


def coverage_note_text(coverage: float) -> str:
    """The sentence code.search carries below the ready threshold; "" at or
    above it."""
    from server.code.app.index.bootstrap import is_searchable

    if is_searchable(coverage):
        return ""
    return f"lexical only until embeddings finish ({int(coverage * 100)}% embedded)"


async def embedding_coverage_note(repo: CodeRepo, org: str, ns: str) -> str:
    """The note "lexical only until embeddings finish (41% embedded)" while the
    namespace's vector leg covers less than the ready threshold of its chunks, ""
    otherwise. Fail-open to "": a note must never sink a served answer."""
    hit = _COVERAGE_NOTE_CACHE.get((org, ns))
    if hit is None:
        hit = await _coverage_note(repo, org, ns)
        _COVERAGE_NOTE_CACHE.put((org, ns), hit)
    if hit[1]:  # each answer served from a failed read names it
        degradations.partial("code_index", "coverage_note_unread", hit[1])
    return hit[0]


async def _coverage_note(repo: CodeRepo, org: str, ns: str) -> tuple[str, str]:
    note = ""
    try:
        from server.code.app.index_status import _counts_max_age_s, coverage_fields
        from server.code.domain.index.repos import externally_indexed, repo_for_namespace
        from server.code.domain.index.state import shipment_unfinished
        from server.code.store.index import counts_fingerprint, state_fingerprint
        from server.core.ch import sequential_reads

        shipped = externally_indexed(repo_for_namespace(org, ns))
        with sequential_reads() if shipped else contextlib.nullcontext():
            state = await repo.all_state(org, ns)
        unfinished = shipment_unfinished(state, external=shipped)
        if unfinished and not (state.get("table_counts") or {}).get("value"):
            # a first shipment half applied: no published counts, and none is scanned for
            return "", ""
        counts = await repo.table_counts(
            org,
            ns,
            # a shipped entry's key holds its shipment marks; one half applied keeps nothing
            fingerprint=counts_fingerprint(state, shipped=True)
            if shipped
            else state_fingerprint(state),
            max_age_s=_counts_max_age_s(state),
            # the published row read with the state answers while a shipment is half applied
            **({"shared_state": state.get("table_counts")} if unfinished else {}),
            keep=not unfinished,
        )
        note = coverage_note_text(float(coverage_fields(counts)["embedding_coverage"]))
    except Exception as e:  # noqa: BLE001 — the note is advisory
        logger.debug("code coverage note unavailable for %s/%s: %s", org, ns, e)
        return note, caller_text(e)
    return note, ""


async def index_as_of(
    repo: CodeRepo, org: str, ns: str, *, since: ShipmentWatch | None = None
) -> dict[str, Any]:
    """Provenance + freshness block for conversational responses: which
    branch/commit the index reflects, when it got there, how many merged
    commits it trails the fetched tip by (`lag_commits`, -1 unknown), one
    `stale` bool an agent can gate on before trusting a hit, and `status`
    (fresh | behind | stale | unknown) — the freshness envelope in one word.
    Cached answers are hash-verified against THIS state on every hit, so
    'current as of git_head' is truthful for them too. Served from a 30 s
    per-namespace cache. Fail-open: provenance must never sink a served
    answer.

    An entry another Loom instance indexes is stale, with `stale_reason:
    shipment_unfinished`, while its state names a shipment whose apply began and has
    not reached its end: rounds of that shipment are live under `commit`, which is
    another commit. Another process applies a shipment, so a cached block of such an
    entry is served only with two rows read on that call (`shipment_marks`): the row
    that names an unfinished shipment, and the head. A replica whose cache is warm says
    stale as soon as the apply begins. When the head read is not the cached block's
    `commit`, or the shipment last applied is not the one the block was built under, a
    shipment reached its end since the block was built: the block is dropped and built
    again from the state, so the replica does not go on calling the index fresh at the
    commit before, nor at the lag before when a complete snapshot of the same commit
    carried another remote tip.

    The block and whether a shipment is unfinished are always of one read. A cached
    block goes with the marks that name its commit and its shipment. A block that is
    built, on a miss or because one of the two differs, goes with what the state it was
    built from says (`_built_as_of`), never with marks read before it: a shipment that
    began in between is in that state, and the block of the head before it is not
    called fresh.

    That is the index at the moment the block is made. An answer reads its rows before
    that, or beside it, and a shipment can write a round in between. So an answer hands
    in `since`, the marks it took before its first read of index rows
    (`shipment_watch`): the block is also stale, with the same reason, when those marks
    named an unfinished shipment or a shipment was applied since them (`moved`). It is
    still the block of the head as it is now. Without `since` the block says what the
    index is and nothing of a read; marks that could not be read give no block."""
    try:
        if since is not None and since.unread:
            return {}  # noted where the marks were read
        hit = _AS_OF_CACHE.get((org, ns))
        now: ShipmentWatch | None = None
        if hit is None:
            hit, now = await _built_as_of(repo, org, ns)
        elif hit[2] is not None:
            now = await shipment_marks(repo, org, ns)
            if (now.head, now.applied) != (hit[0]["commit"], hit[2]):
                hit, now = await _built_as_of(repo, org, ns)
        block, lag_failure = dict(hit[0]), hit[1]
        if since is not None and now is not None:
            since.later.append(now)  # what this block is made from, for the answer
        if lag_failure:  # each answer served from a failed lag read names it
            degradations.partial("git_mirror", "lag_unknown", lag_failure)
        if not block:
            return block
        if now is not None and (now.unfinished or (since is not None and since.moved(now))):
            # stale whatever the lag, which a half-applied shipment leaves unknown, also
            # in a block cached before it began
            block["stale"], block["stale_reason"] = True, "shipment_unfinished"
            block["status"] = "stale"
            if now.unfinished:
                block["lag_commits"] = -1
                if failing := block.get("failing_tiers"):  # the parser tier's row alike
                    block["failing_tiers"] = [
                        {**t, "lag_commits": -1} if t.get("tier") == "ingest" else t
                        for t in failing
                    ]
        # Freshness on the span wherever as_of is emitted (search, ask, grep):
        # "was the index stale when it served this" joins latency and quality.
        set_code_span_attributes(lag_commits=block["lag_commits"], stale=block["stale"])
        return block
    except Exception as err:  # noqa: BLE001 — unknown freshness, not an error
        degradations.partial("code_index", "as_of_unread", err)
        return {}


async def _built_as_of(repo: CodeRepo, org: str, ns: str) -> tuple[_AsOf, ShipmentWatch | None]:
    """(what `index_as_of` caches, the shipment marks of the state it was built from),
    from one read of the entry's state (`_read_as_of`). The first is put in the cache in
    place of what it held, and an empty block is not kept. The second is of that read
    alone and is not cached: the next call reads it again."""
    hit, marks = await _read_as_of(repo, org, ns)
    if hit[0]:
        _AS_OF_CACHE.put((org, ns), hit)
    else:
        _AS_OF_CACHE.pop((org, ns))
    return hit, marks


async def shipment_marks(repo: CodeRepo, org: str, ns: str) -> ShipmentWatch:
    """The shipment marks of an entry another Loom instance indexes (`ShipmentWatch`), as
    one statement reads them, sequentially consistent. The apply writes them on another
    process: the row that names the shipment right before its first write to the index
    (`SHIPMENT_UNFINISHED_KEY`), and at its end the shipment as the last one applied and
    the head, before it empties that row. Read apart, they could straddle that end."""
    from server.code.domain.index.state import SHIPMENT_KEY, SHIPMENT_UNFINISHED_KEY
    from server.core.ch import sequential_reads

    with sequential_reads():
        keys = [SHIPMENT_UNFINISHED_KEY, "git_head", SHIPMENT_KEY]
        return _marks_of(await repo.state_rows(org, ns, keys))


async def _read_as_of(repo: CodeRepo, org: str, ns: str) -> tuple[_AsOf, ShipmentWatch | None]:
    """What `index_as_of` caches, read from the entry's state: (the block, the failed
    lag read's text or "", the shipment that state names as applied last); and the
    shipment marks of that same state. Both are None for an entry this deployment
    indexes itself.
    The block is empty before the entry has a head, and says nothing of an unfinished
    shipment itself: that is of one read and is not kept with the block.

    The state of an entry another Loom instance indexes is read sequentially
    consistent. Another process applies its shipments, and neither the head nor the row
    that names a shipment may be taken from a replica that is behind it."""
    from server.code.app.index.mirrors import present_dir
    from server.code.domain.index.repos import externally_indexed, repo_for_namespace
    from server.core.ch import sequential_reads

    cfg = repo_for_namespace(org, ns)
    shipped = externally_indexed(cfg)
    with sequential_reads() if shipped else contextlib.nullcontext():
        state = await repo.all_state(org, ns)
    marks = _marks_of(state) if shipped else None
    under = marks.applied if marks is not None else None
    head = state.get("git_head") or {}
    commit = str(head.get("value") or "")
    if not commit:
        return ({}, "", under), marks
    updated = head.get("updated_at")
    lag_failure = ""
    if cfg is None:
        lag = -1
    elif await present_dir(cfg):
        lag, lag_failure = await _lag_commits_cached(cfg, commit)
    else:
        lag = _published_lag(state, cfg, commit)
    fetched = (state.get("clone_head") or {}).get("updated_at")
    unfetched = mirror_fetch_overdue(fetched, indexed_at=updated, external=shipped)
    stale = lag > settings.code_stale_after_commits or unfetched
    block = {
        "branch": cfg.git_branch if cfg else "",
        "commit": commit,
        "indexed_at": updated.isoformat() if updated is not None else "",
        "lag_commits": lag,
        "stale": stale,
        "status": freshness_status(lag, stale),
    }
    if unfetched:  # the lag above is against a stale mirror
        block["stale_reason"] = "mirror_not_fetched"
        block["fetched_at"] = fetched.isoformat() if isinstance(fetched, datetime) else ""
    if failing := failing_tiers(state, cfg, ingest_lag=lag):
        # A failing tier stops moving: what it answers may trail the head, and why.
        block["failing_tiers"] = failing
    return (block, lag_failure, under), marks


# What an answer's handler names as its block: `index_as_of`, by the name its own module
# imports it under, so the handler's module still decides which function makes it.
_Block = Callable[..., Awaitable[dict[str, Any]]]


@dataclass(frozen=True)
class AsOfAcross:
    """An answer's freshness block across its reads of index rows: the marks taken
    before the first read (`as_of_watch`), and `after`, which makes the block once the
    last read is done. `watch` is None for an entry this deployment indexes itself: its
    block is made as it always was, with no statement added before the reads. `others`
    holds the marks of each further namespace the answer reads (`also`)."""

    block: _Block
    repo: CodeRepo
    org: str
    ns: str
    watch: ShipmentWatch | None
    others: dict[str, ShipmentWatch] = field(default_factory=dict, compare=False)

    @property
    def applied(self) -> str | None:
        """The shipment the entry had applied last when the marks were taken; None for an
        entry this deployment indexes itself. What an answer keeps for a later call (a
        memo, a ranked pool) is kept under it, since the commit alone does not tell a
        later call that a shipment was applied in between: a complete snapshot of the
        head's own commit ends with the head where it was."""
        return self.watch.applied if self.watch is not None else None

    @property
    def applied_after(self) -> str | None:
        """The shipment the entry had applied last by the marks `after` made its block
        from; `applied` until then, and when that block read no marks. A shipment that
        reached its end between the two reads shows here and not in `applied`."""
        seen = self.watch.later if self.watch is not None else []
        return seen[-1].applied if seen else self.applied

    async def also(self, ns: str) -> None:
        """Take the marks of another namespace of the org before the answer's first read
        of its rows, once. The block stays that of the answer's own namespace, and
        `after` makes it stale when a shipment was applied to this one. A namespace this
        deployment indexes itself reads nothing."""
        if ns != self.ns and ns not in self.others:
            if (watch := await shipment_watch(self.repo, self.org, ns)) is not None:
                self.others[ns] = watch

    async def after(self) -> dict[str, Any]:
        """The block, made after the answer's last read of index rows. It is stale, with
        the reason of an unfinished shipment, also when a shipment was applied to
        another namespace the answer read since that one's marks were taken (`also`).
        Marks of such a namespace that cannot be read leave the answer no block."""
        if self.watch is None:
            block = await self.block(self.repo, self.org, self.ns)
        else:
            block = await self.block(self.repo, self.org, self.ns, since=self.watch)
        if not block:
            return block
        for ns, since in self.others.items():
            later = await shipment_watch(self.repo, self.org, ns)
            if later is None or since.unread or later.unread:
                return {}  # noted where the marks were read
            if since.moved(later):
                block["stale"], block["stale_reason"] = True, "shipment_unfinished"
                block["status"] = "stale"  # the word of every block with this reason
        return block

    def __await__(self) -> Generator[Any, None, dict[str, Any]]:
        return self.after().__await__()


async def as_of_watch(block: _Block, repo: CodeRepo, org: str, ns: str) -> AsOfAcross:
    """Take the shipment marks before an answer's first read of index rows. The answer
    awaits `after()` on what this returns once its last read is done."""
    return AsOfAcross(block, repo, org, ns, await shipment_watch(repo, org, ns))


async def as_of_beside(
    block: _Block, repo: CodeRepo, org: str, ns: str
) -> Awaitable[dict[str, Any]]:
    """An answer's block, started before its reads and awaited after the last of them.
    For an entry this deployment indexes itself the block depends on no row the answer
    reads, so it is read beside them, as it was: it is cached 30 s per namespace and
    fail-open, so a request that errors before awaiting it leaves no failed task
    behind. For an entry another Loom instance indexes the marks are read here and the
    block is made when it is awaited, across the reads between."""
    across = await as_of_watch(block, repo, org, ns)
    if across.watch is None:
        return asyncio.ensure_future(across.after())
    return across


async def as_of_across[T](
    block: _Block, repo: CodeRepo, org: str, ns: str, read: Awaitable[T]
) -> tuple[T, dict[str, Any]]:
    """An answer's read of index rows and the block that holds across it. For an entry
    this deployment indexes itself the two run side by side, as they did. For one
    another Loom instance indexes: the marks, then the read, then the block."""
    try:
        across = await as_of_watch(block, repo, org, ns)
    except BaseException:
        if inspect.iscoroutine(read):
            read.close()  # cancelled at the marks: the read never started
        raise
    if across.watch is None:
        out, as_of = await asyncio.gather(read, across.after())
        return out, as_of
    out = await read
    return out, await across.after()


def failing_tiers(
    state: IndexState, cfg: RepoConfig | None, *, ingest_lag: int = -1
) -> list[dict[str, Any]]:
    """The entry's failing tiers from their health records: tier, kind, failing_since, the
    failed passes in a row, the fix, and for a tier with a watermark how many commits
    that watermark trails the fetched tip by: `ingest_lag` (the block's own count) for the
    parser tier, the published count for a compiler tier; -1 unknown. A tier switched off
    on Lite is left out (`switched_off_tiers`)."""
    from server.code.app.index.tier_health import switched_off_tiers
    from server.code.app.index_status import published_clone_head, published_lags
    from server.code.domain.index import tier_health

    tip = published_clone_head(state, cfg.git_branch) if cfg else ""
    off = switched_off_tiers()
    out: list[dict[str, Any]] = []
    for tier, health in tier_health.from_state(state).items():
        if not health.failing or tier in off:
            continue
        row: dict[str, Any] = {
            "tier": tier,
            "kind": health.kind,
            "failing_since": health.failing_since,
            "failed_passes": health.failed_passes,
            "fix": health.fix,
        }
        if tier == "ingest":
            row["lag_commits"] = ingest_lag
        elif key := tier_health.WATERMARK_FOR_TIER.get(tier):
            mark = str((state.get(key) or {}).get("value") or "")
            row["lag_commits"] = published_lags(state, {key: mark}, tip)[key] if mark else -1
        out.append(row)
    return out


def fetch_freshness(
    fetched_at: Any, now: datetime | None = None, *, indexed_at: Any = None, external: bool = False
) -> tuple[str, bool]:
    """The mirror's last fetch as ISO-8601 UTC ('' when the `clone_head` row is missing)
    and whether it is overdue by `mirror_fetch_overdue`'s rule: what `code.index_status`
    and `code.repos` carry so a client's freshness verdict sees a stalled mirror. For an
    entry another Loom instance indexes (`external`) the time is when its last shipment
    was applied, and it is never overdue."""
    overdue = mirror_fetch_overdue(fetched_at, now, indexed_at=indexed_at, external=external)
    if not isinstance(fetched_at, datetime):
        return "", overdue
    ts = fetched_at if fetched_at.tzinfo else fetched_at.replace(tzinfo=UTC)
    return ts.isoformat(), overdue


def mirror_fetch_overdue(
    fetched_at: Any, now: datetime | None = None, *, indexed_at: Any = None, external: bool = False
) -> bool:
    """The entry's mirror has not fetched for longer than
    `code_fetch_stale_after_seconds`. `fetched_at` is the `clone_head` row's `updated_at`
    (UTC, naive from ClickHouse). Every pass that fetches writes that row, so an entry
    without it has an index no pass ever fetched for (a backfill with no poller and no
    `code.refresh`): `indexed_at`, the `git_head` row's `updated_at`, stands in as the
    last moment the mirror is known to have matched its remote. With neither there is no
    index to be stale.

    Never for an entry another Loom instance indexes (`external`): this deployment keeps
    no mirror of it and fetches nothing, and a quiet repository ships nothing. Such an
    index is stale by how far the remote tip was ahead at its last shipment, not by that
    shipment's age."""
    if external:
        return False
    limit = int(settings.code_fetch_stale_after_seconds)
    at = fetched_at if isinstance(fetched_at, datetime) else indexed_at
    if limit <= 0 or not isinstance(at, datetime):
        return False
    ts = at if at.tzinfo else at.replace(tzinfo=UTC)
    return ((now or datetime.now(UTC)) - ts).total_seconds() > limit


# (git_dir, branch, git_head) -> (lag, failed read's text or ""). One rev-list per
# minute per repo instead of one subprocess per search call.
_LAG_CACHE: TtlCache[tuple[str, str, str], tuple[int, str]] = TtlCache(
    60.0, name="code.lag", maxsize=64
)


def _published_lag(state: Any, cfg: Any, git_head: str) -> int:
    """A host without the mirror has no clone to count with: the lag another process
    published for this same index head and clone tip, else -1 (unknown)."""
    from server.code.app.index_status import published_clone_head, published_lags
    from server.code.domain.index.repos import externally_indexed

    tip = published_clone_head(state, cfg.git_branch)
    marks = {"git_head": git_head}
    return published_lags(state, marks, tip, shipped=externally_indexed(cfg))["git_head"]


async def _lag_commits_cached(cfg: Any, git_head: str) -> tuple[int, str]:
    """(lag, the failed read's text or ""); `index_as_of` names a failure on each
    answer it serves from one."""
    from server.code.app.index import gitrepo

    key = (cfg.git_dir, cfg.git_branch, git_head)
    hit = _LAG_CACHE.get(key)
    if hit is None:
        try:
            tip = await gitrepo.head_sha(cfg.git_dir, cfg.git_branch)
            hit = (await gitrepo.commit_count_between(cfg.git_dir, git_head, tip), "")
        except Exception as e:  # noqa: BLE001 — clone unreadable here: unknown, not stale
            from server.code.app.index_status import _commit_missing

            # A head the clone does not hold yet is unknown, not a failed read.
            missing = await _commit_missing(gitrepo, cfg.git_dir, (git_head,))
            hit = (-1, "" if missing else caller_text(e))
        _LAG_CACHE.put(key, hit)
    return hit


def path_coverage(cfg: RepoConfig | None, path_prefix: str) -> tuple[bool, tuple[str, ...]]:
    """Is `path_prefix` inside (or an ancestor of) the indexed path prefixes?
    Returns (covered, indexed_prefixes). Empty prefix == whole index ==
    covered; an ancestor such as "src" of "src/" is covered too (the index
    simply holds more than was asked for)."""
    prefixes = tuple(cfg.path_prefixes) if cfg is not None else ()
    p = repo_relative(path_prefix or "")
    if not p or not prefixes:
        return True, prefixes
    p_slash = p if p.endswith("/") else p + "/"
    for pre in prefixes:
        if p_slash.startswith(pre) or pre.startswith(p_slash):
            return True, prefixes
    return False, prefixes


def schedule_code_trace(
    *,
    org: str,
    ns: str,
    op: str,
    query: str,
    route: str,
    returned_ids: list[str],
    returned_paths: list[str],
    returned_scores: list[float],
    top_k: int,
    tokens_returned: int,
    abstain: bool,
    retrieval_risk: str,
    embedding_model: str,
    started_monotonic: float,
    trace_run_id: str,
    consumer: str = "",
    agent: str = "-",
    user_id: str = "-",
    returned_via: list[str] | None = None,
    lexical_ranks: list[int] | None = None,
    vector_ranks: list[int] | None = None,
    chunks_matched: int = 0,
    path_prefix: str = "",
    verdict: str = "",
    stage_ms: dict[str, int] | None = None,
    reason: str = "",
    args: dict[str, Any] | None = None,
    error_code: str = "",
    error_text: str = "",
    as_of: dict[str, Any] | None = None,
) -> None:
    """Fire-and-forget insert into loom.code_search_trace (async_insert, never on the
    read path's latency).

    The row is decidable after the fact: `as_of_commit` / `lag_commits` are the index's
    git_head and its lag behind the fetched tip when the op answered, read off the 30 s
    per-namespace `index_as_of` cache INSIDE the write task, never on the request path
    (`as_of` passes a block the handler already holds; `{}` skips the read, for rows that
    name no index). `reason` is why a structural answer is empty beyond `verdict`
    (verify's claim reason, impact's and callers' epistemic causes). `args` is the argument
    set that changes the answer (`answer_args`), stored as compact JSON of at most
    `ARGS_JSON_CAP` bytes; path-shaped values become counts on a restricted namespace.
    `error_code` / `error_text` mark a request that failed (the 422 path writes one through
    `schedule_code_trace_validation_failure`), the text bounded and redacted the same way
    as `agent_events.args.error`.

    `stage_ms` is the op's stage wall: whole milliseconds per stage, the same numbers the
    response carries as `retrieval_work.stage_ms_<stage>`, so "why was THIS call slow" is
    answered from the row; `{}` when the op keeps no wall.

    `verdict` names why a structural op's answer is empty (`no_indexed_paths` /
    `no_seeds_in_hunks` / `no_static_callers` are answers; `not_covered` / `no_match` are
    the abstains), '' when rows were returned. `consumer` falls back to the request's
    resolved consumer (the request ContextVar: the explicit tag, else the token's subject
    class) so a caller that omits the field is attributable in this ledger the way it is
    in `agent_events`.

    chunks_matched / path_prefix are what code.grep's chunk statement returned before the
    line filter and the scope it ran under: abstain=1 with chunks_matched=0 is the
    statement finding nothing INSIDE path_prefix ('' = the whole namespace), the shape a
    recount over the same scope can call wrong. Other ops leave both at their defaults.

    returned_via / lexical_ranks / vector_ranks are aligned with returned_ids: which leg
    found each served unit and where each leg ranked it.

    The row carries the OTel trace/span ids of the request it describes and the span
    carries `loom.code.trace_run_id`, so a HyperDX waterfall and a code_search_trace row
    resolve to each other from either side.

    The session, client, actor and origin are the request's (`code_call_identity`), read
    here, on the request path, before the deferred write."""
    otel_trace_id, otel_span_id = current_otel_ids()
    set_code_span_attributes(trace_run_id=trace_run_id)
    if not settings.code_trace_log_enabled:
        return
    ident = code_call_identity()

    # A read of a restricted namespace stores the query's digest and no returned paths /
    # scope; ids, scores and counts stay so the ledger still measures the plane.
    redacted = 0
    from server.identity.app.namespace_classification import is_restricted_cached

    if is_restricted_cached(org, ns):
        from server.identity.app.restricted_access import digest_text

        query = digest_text(query)
        returned_paths = []
        path_prefix = ""
        redacted = 1

    row = {
        "org": org,
        "namespace": ns,
        "agent": agent or "-",
        "user_id": user_id or "-",
        "op": op,
        "query": query[:2000],
        "route": route,
        "returned_ids": returned_ids[:50],
        "returned_paths": returned_paths[:50],
        "returned_scores": [round(s, 4) for s in returned_scores[:50]],
        "top_k": top_k,
        "result_count": len(returned_ids),
        "tokens_returned": tokens_returned,
        "abstain": 1 if abstain else 0,
        "retrieval_risk": retrieval_risk,
        "embedding_model": embedding_model,
        "latency_ms": int((time.monotonic() - started_monotonic) * 1000),
        "trace_run_id": trace_run_id,
        "consumer": consumer or current_consumer(),
        "otel_trace_id": otel_trace_id,
        "otel_span_id": otel_span_id,
        "returned_via": [str(v)[:16] for v in (returned_via or [])[:50]],
        "lexical_ranks": [max(0, min(int(r), 65535)) for r in (lexical_ranks or [])[:50]],
        "vector_ranks": [max(0, min(int(r), 65535)) for r in (vector_ranks or [])[:50]],
        "chunks_matched": max(0, min(int(chunks_matched or 0), 4_294_967_295)),
        "path_prefix": str(path_prefix or "")[:1000],
        "verdict": str(verdict or "")[:32],
        "redacted": redacted,
        "stage_ms": {
            str(k)[:32]: max(0, min(int(v), 4_294_967_295)) for k, v in (stage_ms or {}).items()
        },
        "reason": str(reason or "")[:64],
        "args_json": bounded_args_json(args, redacted=bool(redacted)),
        "error_code": str(error_code or "")[:32],
        "error_text": bounded_error_text(error_text),
        **{c: getattr(ident, c) for c in _TRACE_IDENTITY_COLS},
    }
    if as_of is not None:
        row.update(as_of_columns(as_of))

    async def _write() -> None:
        try:
            if "as_of_commit" not in row:
                # The row is telemetry, not the answer: its read must not add to `degraded`.
                with degradations.scoped():
                    row.update(as_of_columns(await _trace_as_of(org, ns)))
            from server.core import write_deadline
            from server.core.ch import get_client

            cols = TRACE_COLUMNS
            # The driver's insert skips CHClient's deadline check, so it is made here.
            write_deadline.check("a code search trace insert")
            await get_client().client.insert(
                "loom.code_search_trace",
                [[row[c] for c in cols]],
                column_names=cols,
                settings={"async_insert": 1, "wait_for_async_insert": 0},
            )
        except Exception as e:  # noqa: BLE001 — telemetry must never fail a request
            logger.debug("code trace write failed: %s", e)

    loop = asyncio.get_running_loop()
    # The set holds only live tasks of the running loop. A task whose loop is
    # gone (a test's asyncio.run() closing with the write still pending, an
    # unawaited call in a sync test) can never complete or be discarded by its
    # callback, and a later gather of the set from a new loop raises "future
    # belongs to a different loop" (random-order unit suite).
    for stale in [t for t in _TRACE_TASKS if t.done() or t.get_loop() is not loop]:
        _TRACE_TASKS.discard(stale)
    task = create_deferred_task(_write())
    _TRACE_TASKS.add(task)
    task.add_done_callback(_TRACE_TASKS.discard)


_TRACE_COLS = [
    "org",
    "namespace",
    "agent",
    "user_id",
    "op",
    "query",
    "route",
    "returned_ids",
    "returned_paths",
    "returned_scores",
    "top_k",
    "result_count",
    "tokens_returned",
    "abstain",
    "retrieval_risk",
    "embedding_model",
    "latency_ms",
    "trace_run_id",
    "consumer",
    "otel_trace_id",
    "otel_span_id",
]
# What code.grep's chunk statement returned and the scope it ran under.
_TRACE_GREP_COLS = ["chunks_matched", "path_prefix"]
# Why a structural op's answer is empty.
_TRACE_VERDICT_COLS = ["verdict"]
# Per-hit provenance aligned with returned_ids.
_TRACE_VIA_COLS = ["returned_via", "lexical_ranks", "vector_ranks"]
# The row was written for a restricted namespace (query digested, paths
# and scope dropped).
_TRACE_RESTRICTED_COLS = ["redacted"]
# The op's stage wall, whole ms per stage.
_TRACE_STAGE_COLS = ["stage_ms"]
# The index commit the op answered from and its lag, the abstain reason,
# the answer-changing arguments, the error.
_TRACE_DECIDABLE_COLS = [
    "as_of_commit",
    "lag_commits",
    "reason",
    "args_json",
    "error_code",
    "error_text",
]
# Who made the call: the `CallIdentity` fields, stamped from the request.
_TRACE_IDENTITY_COLS = ["session_id", "client", "actor", "origin"]
# Every column the insert sends, in order.
TRACE_COLUMNS: list[str] = (
    _TRACE_COLS
    + _TRACE_GREP_COLS
    + _TRACE_VERDICT_COLS
    + _TRACE_VIA_COLS
    + _TRACE_RESTRICTED_COLS
    + _TRACE_STAGE_COLS
    + _TRACE_DECIDABLE_COLS
    + _TRACE_IDENTITY_COLS
)


# ---------------------------------------------------------------------------
# The columns that make a trace row decidable after the fact.
# ---------------------------------------------------------------------------

# `args_json` bound: the argument set is a handful of scalars and short
# lists; a body that does not fit is trimmed largest-value-first, never cut
# mid-JSON, so `JSONExtract*` on the column always parses.
ARGS_JSON_CAP = 1024
# List arguments the row stores as a count: their entries are ids or paths
# the answer already carries (returned_ids / returned_paths), not knobs.
_COUNTED_LIST_ARGS = frozenset({"exclude_unit_ids", "files", "exclude_authors", "namespaces"})
# Path-shaped arguments: dropped to their count on a restricted namespace (those rows
# store no paths).
_PATH_ARGS = frozenset({"path_globs", "exclude_globs", "files", "path_prefix", "track_path"})
_ARG_STR_CAP = 200
_ARG_LIST_CAP = 20


def answer_args(inp: Any, *names: str, **extra: Any) -> dict[str, Any]:
    """The argument set that changes an op's answer, read off its validated
    input: `names` are attributes to copy (None, '' and [] = unset, dropped;
    a list of ids/paths in `_COUNTED_LIST_ARGS` becomes `<name>_n`), `extra`
    are effective values the handler resolved (a default the request left
    to the server). Bounded per value; never raises."""
    out: dict[str, Any] = {}
    for name in names:
        try:
            v = getattr(inp, name, None) if not isinstance(inp, dict) else inp.get(name)
        except Exception:  # noqa: BLE001 — trace args are best-effort
            continue
        if v is None or v == "" or (isinstance(v, (list, tuple, set)) and not v):
            continue
        if isinstance(v, (list, tuple, set)):
            if name in _COUNTED_LIST_ARGS:
                out[f"{name}_n"] = len(v)
            else:
                out[name] = [str(x)[:_ARG_STR_CAP] for x in list(v)[:_ARG_LIST_CAP]]
        elif isinstance(v, (bool, int, float)):
            out[name] = v
        else:
            out[name] = str(v)[:_ARG_STR_CAP]
    for k, v in extra.items():
        if v is not None:
            out[k] = v
    return out


def bounded_args_json(args: dict[str, Any] | None, *, redacted: bool = False) -> str:
    """`args` as compact, key-sorted JSON of at most ARGS_JSON_CAP bytes:
    '' for none; path-shaped values reduced to counts when `redacted`; an
    oversized body drops its largest values first and says so with
    `"_trimmed": n`. Always valid JSON or ''; never raises."""
    if not args:
        return ""
    import json

    try:
        body = dict(args)
        if redacted:
            for k in [k for k in body if k in _PATH_ARGS]:
                v = body.pop(k)
                body[f"{k}_n"] = len(v) if isinstance(v, (list, tuple)) else (1 if v else 0)
        text = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
        trimmed = 0
        while len(text.encode("utf-8")) > ARGS_JSON_CAP and body:
            biggest = max(body, key=lambda k: len(json.dumps(body[k], default=str)))
            body.pop(biggest)
            trimmed += 1
            body["_trimmed"] = trimmed
            text = json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)
        return text if len(text.encode("utf-8")) <= ARGS_JSON_CAP else ""
    except Exception:  # noqa: BLE001 — a ledger column never fails a request
        return ""


def bounded_error_text(text: str) -> str:
    """The trace row's `error_text`: first line, quoted spans redacted, at most 200
    characters, the same bound as `agent_events.args.error`, so the two ledgers agree."""
    if not text:
        return ""
    from server.observability.event_args import bounded_error

    return bounded_error(str(text))[1]


def as_of_columns(block: dict[str, Any] | None) -> dict[str, Any]:
    """`{as_of_commit, lag_commits}` from an `index_as_of` block; the unknown
    row ('' / -1) when the block is empty or malformed."""
    try:
        commit = str((block or {}).get("commit") or "")[:64]
        lag = int((block or {}).get("lag_commits", -1))
    except Exception:  # noqa: BLE001 — the unknown row
        commit, lag = "", -1
    return {"as_of_commit": commit, "lag_commits": max(-1, min(lag, 2_147_483_647))}


async def _trace_as_of(org: str, ns: str) -> dict[str, Any]:
    """The index's as_of block for a trace row, from the 30 s per-namespace
    cache (`index_as_of`); one point read per namespace per 30 s at most,
    inside the write task. Fail-open to the unknown block."""
    try:
        from server.code.store.index import CodeRepo

        return await index_as_of(CodeRepo(), org, ns)
    except Exception:  # noqa: BLE001 — the unknown block
        return {}


# Body keys a 422 row copies into args_json: the knobs the validation could
# have refused, as the caller sent them (bounded by answer_args).
_VALIDATION_ARG_KEYS = (
    "mode",
    "regex",
    "case_sensitive",
    "path_globs",
    "exclude_globs",
    "langs",
    "exclude_unit_ids",
    "include_ambiguous",
    "depth",
    "top_k",
    "limit",
    "max_nodes",
    "kind",
    "per_hop_limit",
    "offset",
    "files",
    "summary_only",
    "path_prefix",
    "at_commit",
)


def schedule_code_trace_validation_failure(
    op_name: str, raw_body: dict[str, Any], errors: list[dict[str, Any]]
) -> None:
    """The 422 path's trace row: a code.* request pydantic refused leaves a row with
    `error_code = VALIDATION_FAILED`, the failing field in `error_text`, and the knobs it
    sent in `args_json`, so a request retried unchanged is diagnosable from the ledger.
    The query is stored as its digest (the request was never authorized). Never raises."""
    if not str(op_name).startswith("code.") or not isinstance(raw_body, dict):
        return
    from server.auth import tenancy

    # Refused before the org was checked: on a cell, no row for an org it does not hold.
    if not tenancy.attributable(str(raw_body.get("org") or "-")):
        return
    try:
        from server.identity.app.restricted_access import digest_text
        from server.observability.event_args import validation_error_text

        query = str(
            raw_body.get("query")
            or raw_body.get("pattern")
            or raw_body.get("name")
            or raw_body.get("symbol_id")
            or raw_body.get("subject")
            or ""
        )
        diff = raw_body.get("diff")
        extra = {"diff_bytes": len(diff)} if isinstance(diff, str) and diff else {}
        schedule_code_trace(
            org=str(raw_body.get("org") or "-")[:200],
            ns=str(raw_body.get("namespace") or "-")[:200],
            op=str(op_name),
            query=digest_text(query) if query else "",
            route="validation_failed",
            returned_ids=[],
            returned_paths=[],
            returned_scores=[],
            top_k=0,
            tokens_returned=0,
            abstain=True,
            retrieval_risk="error",
            embedding_model="",
            started_monotonic=time.monotonic(),
            trace_run_id=new_trace_run_id(),
            consumer=str(raw_body.get("consumer") or ""),
            agent=str(raw_body.get("agent") or "-"),
            user_id=str(raw_body.get("user_id") or "-"),
            args=answer_args(raw_body, *_VALIDATION_ARG_KEYS, **extra),
            error_code="VALIDATION_FAILED",
            error_text=validation_error_text(errors),
            as_of={},
        )
    except Exception:
        logger.debug("code trace 422 row not written", exc_info=True)


class UnitProvenance(TypedDict):
    returned_via: list[str]
    lexical_ranks: list[int]
    vector_ranks: list[int]


def unit_provenance(units: list[Any]) -> UnitProvenance:
    """The three aligned provenance arrays for a served unit list — typed so
    `**unit_provenance(...)` binds exactly these keywords of
    `schedule_code_trace`."""
    return {
        "returned_via": [str(getattr(u, "via", "") or "") for u in units],
        "lexical_ranks": [int(getattr(u, "lexical_rank", 0) or 0) for u in units],
        "vector_ranks": [int(getattr(u, "vector_rank", 0) or 0) for u in units],
    }


# ---------------------------------------------------------------------------
# Shunt counters. The plugin's loom-code-shunt hook reports its decisions via
# code.outcome (actions shunt_hit / shunt_pass, tokens_saved); the table row
# is the durable counter, and these OTel counters put the same numbers next
# to latency in the metrics store. Instruments are created lazily on the
# global MeterProvider otel.py installs (a no-op meter when metrics are off)
# so this stays out of metrics.py's init path. Attributes: decision only.
# ---------------------------------------------------------------------------

_SHUNT_COUNTER: Any = None
_SHUNT_TOKENS_COUNTER: Any = None


def record_code_shunt(
    *,
    decision: str,
    count: int,
    tokens_saved: int,
    reason: str = "",
) -> None:
    """Add to `loom.code.shunt` (attrs decision=hit|pass, reason = the pass reason from
    the fixed vocabulary or '') and `loom.code.shunt_tokens_saved` (hit: kept out; pass:
    let in). Never raises."""
    global _SHUNT_COUNTER, _SHUNT_TOKENS_COUNTER
    try:
        from opentelemetry import metrics as _metrics

        if _SHUNT_COUNTER is None:
            meter = _metrics.get_meter("loom.code")
            _SHUNT_COUNTER = meter.create_counter(
                name="loom.code.shunt",
                description="loom-code-shunt hook decisions, by decision (hit|pass)",
                unit="1",
            )
            _SHUNT_TOKENS_COUNTER = meter.create_counter(
                name="loom.code.shunt_tokens_saved",
                description="Estimated tokens the shunt kept out of the model's context",
                unit="1",
            )
        attrs = {
            "decision": decision if decision in ("hit", "pass") else "other",
            "reason": (reason or "")[:32],  # closed set: SHUNT_PASS_REASONS | unattributed | ''
        }
        _SHUNT_COUNTER.add(max(1, int(count)), attributes=attrs)
        if tokens_saved > 0:
            _SHUNT_TOKENS_COUNTER.add(int(tokens_saved), attributes=attrs)
    except Exception:  # noqa: BLE001 — metrics never fail an op
        pass


def reset_shunt_counters_for_tests() -> None:
    global _SHUNT_COUNTER, _SHUNT_TOKENS_COUNTER, _OUTCOME_COUNTER
    _SHUNT_COUNTER = _SHUNT_TOKENS_COUNTER = _OUTCOME_COUNTER = None


_OUTCOME_COUNTER: Any = None


def record_code_outcome(*, action: str, reason: str) -> None:
    """Add to `loom.code.outcome` (attrs action = the retrieval outcome, reason = the
    fell_back_grep / ignored reason from OUTCOME_REASONS or ''). The table row stays the
    durable counter. Never raises."""
    global _OUTCOME_COUNTER
    try:
        from opentelemetry import metrics as _metrics

        if _OUTCOME_COUNTER is None:
            _OUTCOME_COUNTER = _metrics.get_meter("loom.code").create_counter(
                name="loom.code.outcome",
                description="code.outcome retrieval outcomes, by action and reason",
                unit="1",
            )
        _OUTCOME_COUNTER.add(
            1,
            attributes={
                "action": (action or "")[:32],
                "reason": (reason or "")[:32],  # closed set: OUTCOME_REASONS | ''
            },
        )
    except Exception:  # noqa: BLE001 — metrics never fail an op
        pass


_HOOK_EVENTS_COUNTER: Any = None


def record_hook_events(
    client: str, *, decisions: Mapping[str, int], dropped: Mapping[str, int]
) -> None:
    """Add to `loom.code.hook_events` the events one `code.hook_events` call stored, by
    decision, and those it dropped, as decision `dropped` with the dropped reason. Every
    attribute comes from a closed set: `client` a hook client id or `unknown`, `decision`
    one of DECISIONS or `dropped`, `reason` one of DROPPED_REASONS or ''. The table row
    stays the durable counter. Never raises."""
    global _HOOK_EVENTS_COUNTER
    try:
        from opentelemetry import metrics as _metrics

        if _HOOK_EVENTS_COUNTER is None:
            _HOOK_EVENTS_COUNTER = _metrics.get_meter("loom.code").create_counter(
                name="loom.code.hook_events",
                description="Code hook events posted, by client, decision and dropped reason",
                unit="1",
            )
        counts = [((d, ""), n) for d, n in decisions.items()]
        counts += [(("dropped", r), n) for r, n in dropped.items()]
        for (decision, reason), n in counts:
            attrs = {"client": client, "decision": decision, "reason": reason}
            _HOOK_EVENTS_COUNTER.add(n, attributes=attrs)
    except Exception:  # noqa: BLE001 — metrics never fail an op
        pass


_ASK_CACHE_COUNTERS: dict[str, Any] = {}


def cache_outcome_label(cache: str) -> str:
    """The bounded label of a code.ask cache outcome: `reused_from:<ns>`
    counts as `reused`."""
    return "reused" if (cache or "").startswith("reused_from:") else (cache or "miss")[:16]


def record_code_ask_cache(*, cache: str, saved_ms: int = 0, saved_usd: float = 0.0) -> None:
    """Add to `loom.code.ask_cache` (attr outcome = hit | miss | stale | guarded |
    key_mismatch | negative | reused | bypassed) and, on a served entry, to
    `loom.code.ask_cache_saved_ms` / `loom.code.ask_cache_saved_usd`: the stored synthesis
    wall and cost the hit did not pay. Never raises."""
    try:
        from opentelemetry import metrics as _metrics

        if not _ASK_CACHE_COUNTERS:
            meter = _metrics.get_meter("loom.code")
            _ASK_CACHE_COUNTERS["outcome"] = meter.create_counter(
                name="loom.code.ask_cache",
                description="code.ask answer-cache outcomes, by outcome",
                unit="1",
            )
            _ASK_CACHE_COUNTERS["ms"] = meter.create_counter(
                name="loom.code.ask_cache_saved_ms",
                description="synthesis wall a served code.ask cache entry saved",
                unit="ms",
            )
            _ASK_CACHE_COUNTERS["usd"] = meter.create_counter(
                name="loom.code.ask_cache_saved_usd",
                description="synthesis cost a served code.ask cache entry saved",
                unit="USD",
            )
        attrs = {"outcome": cache_outcome_label(cache)}
        _ASK_CACHE_COUNTERS["outcome"].add(1, attributes=attrs)
        if saved_ms > 0:
            _ASK_CACHE_COUNTERS["ms"].add(int(saved_ms), attributes=attrs)
        if saved_usd > 0:
            _ASK_CACHE_COUNTERS["usd"].add(float(saved_usd), attributes=attrs)
    except Exception:  # noqa: BLE001 — metrics never fail an op
        pass
