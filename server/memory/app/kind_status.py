"""A hypothesis's status, derived from its assessments and written to its rows' tags.

`recompute` reads every evidence edge into the keys (`operator_edges.evidence_into`), every
live row at the keys and at the edges' experiments (`reads.kind_heads`, over the whole
namespace: a status is the namespace's, whoever asked; at most `KIND_HEADS_PER_KEY` a key,
the calling writer's row always among them), and the active record of the writer of each
hypothesis row read, which holds the status that writer stated. Each live
hypothesis row gets the status of its latest assessment (`record_kinds.status_from`) as its
`kind-status*` tags. An experiment assesses a row only when every reader of the row can
read the experiment (`record_kinds.reaches`), so no label names an experiment its reader
cannot read.

An experiment assesses only while it is done (`record_kinds.planned_experiment`): the
outcome edges of a planned one stand and set nothing until it is recorded done.

One pass reads, derives and writes, over the heads it read: a head that moved before the
write starts the pass again, so an older pass never overwrites a newer status, and a pass
that wrote is checked by the next. The call ends at the first pass that writes nothing,
whether every row holds its status or the rows it would write are gone, and answers each
status it wrote, though a concurrent write may have set another since. A status that keeps
moving answers 503, retryable, and what was written stands. A status version carries the
head's `source_class`, since the claim is unchanged, and the caller's `actor`.

What calls it: `experiment.record`, `hypothesis.record` and `memory.link` for the keys
they wrote evidence or a status for; and `after_experiments` for every other write that
changes a hypothesis's evidence: a version written over a head (`lifecycle`'s hook, which
this module registers), `memory.set` and bulk set (`after_set`), and the user erasure
saga (`after_erased_user`). A record op and `memory.move` set or carry their hypothesis's
status themselves, so their `memory.set` runs inside `caller_sets_status`, and a record op
answers what the hook set during it beside its own.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import batched
from typing import Any

from server.core.ch import sequential_reads
from server.core.datetimes import end_of_second
from server.core.error_summary import error_summary
from server.core.errors import BackendUnavailableError, LoomServerError
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_kinds import StatusSet
from server.memory.app.provenance import writer_actor
from server.memory.domain.record_kinds import (
    EVIDENCE,
    EVIDENCE_RELATIONS,
    KINDS,
    Assessment,
    KindHead,
    planned_experiment,
    reaches,
    state_of,
    status_from,
    with_status,
    writer_assessment,
)
from server.memory.domain.upstream import Edge
from server.memory.store import (
    KindRecord,
    MemoryRow,
    active_kind_records,
    lifecycle,
    operator_edges,
    pg_memory,
    refusals,
    write_versions_by_ids,
)
from server.memory.store.lifecycle import CONTENDED_TRIES
from server.memory.store.reads import experiment_keys_of_user, kind_heads

log = logging.getLogger(__name__)


class _HeadMoved(Exception):
    """A head was written since the pass read it."""


async def recompute(
    org: str,
    namespace: str,
    keys: Collection[str],
    *,
    actor: str,
    writer: tuple[str, str, str] | None = None,
) -> list[StatusSet]:
    """Write each live hypothesis row at `keys` the status its assessments give, pass by
    pass until one writes nothing; each row written, with the last status this call wrote
    there, which a concurrent write may have changed since. A key's rows past its
    first `KIND_HEADS_PER_KEY` by identity keep their tags, but the row of `writer`
    (agent, user_id, session_id), the caller's own, is always read. At most
    `operator_edges.EDGE_KEYS` keys (ValueError beyond)."""
    wanted = sorted({k for k in keys if k})
    if len(wanted) > operator_edges.EDGE_KEYS:
        raise ValueError(f"a recompute takes at most {operator_edges.EDGE_KEYS} keys")
    written: dict[str, StatusSet] = {}
    for _ in range(CONTENDED_TRIES):
        try:
            batch = await _pass(org, namespace, wanted, actor=actor, writer=writer)
        except (pg_memory.AdmissionContendedError, _HeadMoved):
            # Nothing of this pass was written; the next reads again.
            continue
        if batch is None:
            return list(written.values())
        written |= batch
    raise pg_memory.AdmissionContendedError("hypothesis status kept changing while it was set")


async def _pass(
    org: str, namespace: str, keys: list[str], *, actor: str, writer: tuple[str, str, str] | None
) -> dict[str, StatusSet] | None:
    """One pass: read, derive, and write over the heads read. The rows written, by memory
    id; None when it wrote nothing, every row holding its status or gone by the write.
    Raises `_HeadMoved` before any write when a head was written since the read."""
    at = set(keys)
    with sequential_reads():
        edges = await operator_edges.evidence_into(org, namespace, keys)
        heads = await kind_heads(
            org,
            namespace,
            [*keys, *(e.from_key for e in edges)],
            scope=WHOLE_NAMESPACE,
            first=writer,
        )
        hypotheses = [h for h in heads if h.memory_key in at and h.memory_type == "hypothesis"]
        # The records of the rows read, each its writer's alone, so the read holds one for
        # every row it sets.
        stated = await active_kind_records(
            org,
            namespace,
            KINDS["hypothesis"].schema,
            [(h.memory_key, h.agent, h.user_id, h.session_id) for h in hypotheses],
        )
    tags = {h.memory_id: h.tags for h in heads}
    # Compared as sets: a status already held in another tag order is not written again.
    changed = {
        mid: win
        for mid, win in _winners(hypotheses, edges, heads, stated).items()
        if set(with_status(tags[mid], win)) != set(tags[mid])
    }
    if not changed:
        return None
    # `kind_heads` and the write's re-read both spell an id as str() of the UUID column,
    # and the write re-reads only the ids given here, so `str(row.memory_id)` in `skip`
    # and `update` is always a key of `seen` and `changed`.
    seen = {h.memory_id: h.version for h in heads}
    batch: dict[str, StatusSet] = {}

    def skip(row: MemoryRow) -> bool:
        mid = str(row.memory_id)
        if row.version > seen[mid]:
            raise _HeadMoved
        return set(with_status(row.tags, changed[mid])) == set(row.tags)

    def update(row: MemoryRow) -> dict[str, object]:
        mid = str(row.memory_id)
        new = with_status(row.tags, changed[mid])
        batch[mid] = _status_set(row, new)
        return {"tags": new, "actor": actor}

    await write_versions_by_ids(
        org,
        list(changed),
        update,
        namespace=namespace,
        skip=skip,
        exact=True,
        strong=True,
        carry=("tags", "memory_type"),
    )
    # A pass that wrote nothing leaves nothing for a next pass to check.
    return batch or None


def _winners(
    hypotheses: Iterable[KindHead],
    edges: Sequence[Edge],
    heads: Sequence[KindHead],
    stated: Iterable[KindRecord],
) -> dict[str, Assessment | None]:
    """The assessment that sets each of the live `hypotheses` rows, by memory id."""
    experiments = assessing_experiments(heads)
    # Each writer's stated status, by key and writer.
    told = {
        (r.memory_key, r.identity): a
        for r in stated
        if (a := writer_assessment(r.record_json, r.created_at))
    }
    win: dict[str, Assessment | None] = {}
    for h in hypotheses:
        row = (h.user_id, h.session_id)
        found = [
            edge_assessment(e)
            for e in edges
            if e.to_key == h.memory_key
            and any(reaches(x, row) for x in experiments.get(e.from_key, ()))
        ]
        writer = told.get((h.memory_key, (h.agent, h.user_id, h.session_id)))
        win[h.memory_id] = status_from([*found, writer] if writer else found)
    return win


def assessing_experiments(heads: Iterable[KindHead]) -> dict[str, list[tuple[str, str]]]:
    """The (user_id, session_id) of each experiment row of `heads` that assesses, by key:
    every one that is not planned."""
    experiments: dict[str, list[tuple[str, str]]] = {}
    for h in heads:
        if h.memory_type == "experiment" and not planned_experiment(h.memory_type, h.tags):
            experiments.setdefault(h.memory_key, []).append((h.user_id, h.session_id))
    return experiments


def edge_assessment(edge: Edge) -> Assessment:
    """What an evidence edge from an experiment says of the hypothesis it points at, as of
    its declaration (else the end of the second it was written)."""
    return Assessment(
        "experiment",
        edge.from_key,
        edge.relation,
        EVIDENCE[edge.relation] or "",
        edge.declared or end_of_second(edge.written_at),
        edge.author,
    )


def _status_set(row: MemoryRow, tags: list[str]) -> StatusSet:
    """What a status write of `tags` on `row` sets."""
    state = state_of("hypothesis", tags)
    assert state is not None  # every hypothesis row reads a state
    return StatusSet(
        memory_key=row.memory_key,
        memory_id=str(row.memory_id),
        agent=row.agent,
        user_id=row.user_id,
        session_id=row.session_id,
        status=state.status,
        status_by=state.status_by,
        status_on=state.status_on,
    )


async def after_experiments(
    org: str,
    namespace: str,
    keys: Collection[str],
    *,
    actor: str,
    hypotheses: Collection[str] = (),
) -> list[StatusSet]:
    """Recompute the hypotheses the live evidence edges out of the experiment `keys`
    point at, and the hypothesis keys `hypotheses` (rows made live at their identity, or
    retyped, over status tags set against other evidence), `operator_edges.EDGE_KEYS` keys
    a recompute; each row written, as `recompute` answers it. Nothing while the kinds gate
    is closed: the next evidence write once it opens sets the status."""
    from server.memory.app.kind_records import kinds_open

    if not await kinds_open():
        return []
    targets = set(hypotheses)
    if keys:
        # Read sequentially: a lagging replica could miss an edge linked just before.
        with sequential_reads():
            rows = await operator_edges.edge_rows_out(
                org, namespace, list(keys), relations=EVIDENCE_RELATIONS
            )
        targets |= {str(r["to_key"]) for r in rows if r["tombstoned_at"] is None}
    written: list[StatusSet] = []
    for part in batched(sorted(targets), operator_edges.EDGE_KEYS):
        written += await recompute(org, namespace, part, actor=actor)
    return written


async def _heard(
    org: str, namespace: str, keys: Sequence[str], *, hypotheses: Sequence[str], actor: str
) -> None:
    """`after_experiments` for the writes `lifecycle` hears (`lifecycle.KindChange`), as
    the request's principal; inside `caller_sets_status`, what it wrote is kept for the
    caller's answer."""
    written = await after_experiments(
        org, namespace, keys, hypotheses=hypotheses, actor=writer_actor(fallback=actor)
    )
    if (kept := _CALLER_SETS.get()) is not None:
        kept += written


lifecycle.on_experiment_liveness(_heard)


class WaitsForErasure(BackendUnavailableError):
    """The status `after_erased_user` sets waits for another unfinished erasure that may
    reach the hypothesis rows: the saga runs the step again once it ends, and that erasure
    never waits for this one (`refusals.within_erasure`)."""


async def after_erased_user(org: str, user_id: str, *, actor: str) -> int:
    """Recompute the hypotheses an erased user's experiments assessed, namespace by
    namespace, once the user's rows are tombstoned: their assessments no longer count. The
    rows changed. Called by that user's erasure saga, while the erasure is unfinished: its
    status versions, of other writers' rows, wait for neither it nor another user's
    erasure (`refusals.within_erasure`). A namespace that fails for the moment (a 503: an
    erasure that may reach its rows is unfinished, a store is down) is raised once every
    namespace ran, so the saga runs the step again, `WaitsForErasure` for an erasure;
    another failure is logged."""
    changed, retry = 0, None
    for namespace, keys in await experiment_keys_of_user(org, user_id):
        try:
            with refusals.within_erasure("user_id", user_id):
                changed += len(await after_experiments(org, namespace, keys, actor=actor))
        except Exception as e:  # noqa: BLE001 — one namespace's failure never stops the others
            log.warning(
                "hypothesis status after erasing %s in %s/%s failed: %s",
                user_id,
                org,
                namespace,
                error_summary(e),
            )
            if retry is None and isinstance(e, LoomServerError) and e.status_code == 503:
                retry = e
    if isinstance(retry, refusals.ErasureUnfinished):
        raise WaitsForErasure(str(retry)) from retry
    if retry is not None:
        raise retry
    return changed


# Inside `caller_sets_status`, whose caller sets its hypothesis's status: the status sets
# the liveness hook wrote meanwhile.
_CALLER_SETS: ContextVar[list[StatusSet] | None] = ContextVar(
    "kind_status_caller_sets", default=None
)


@contextmanager
def caller_sets_status() -> Iterator[list[StatusSet]]:
    """Inside, a `memory.set` or bulk set leaves the status of the hypothesis rows it
    writes to its caller: a record op recomputes after its record, and `memory.move`
    carries the source row's. The experiments it makes start or stop counting are still
    heard, and the list yielded collects the status sets that wrote, for the caller's
    answer."""
    kept: list[StatusSet] = []
    token = _CALLER_SETS.set(kept)
    try:
        yield kept
    finally:
        _CALLER_SETS.reset(token)


def merged(*answers: Iterable[StatusSet]) -> list[StatusSet]:
    """The status sets of `answers`, one a row: the last written."""
    by_row = {s.memory_id: s for answer in answers for s in answer}
    return list(by_row.values())


async def after_set(rows: Sequence[Mapping[str, Any]], heads: Sequence[Any]) -> None:
    """What a `memory.set` or bulk set of `rows`, each over its identity's prior head in
    `heads` (None for none), changed of a hypothesis's evidence, recomputed: an experiment
    row that starts or stops counting (a retype, a new row where an older one's edges
    outlived it, a planned experiment recorded done), and a hypothesis row live over no
    live row of its identity (none, deleted, or retired by a later write or a review) or
    over a row of another type, whose status tags were set against other evidence or are
    none. A write of no kind reads nothing."""
    own = _CALLER_SETS.get() is not None
    await lifecycle.hear_kind_changes(
        lifecycle.kind_changes(
            rows,
            heads,
            revives=lambda _row, head: (
                not own
                and (
                    head is None
                    or not lifecycle.is_live(head.status, head.tombstoned_at)
                    or head.memory_type != "hypothesis"
                )
            ),
        )
    )
