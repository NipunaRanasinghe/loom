"""The send of `shared.publish` jobs: what each commit of a shared head owes ClickHouse,
written to loom.shared and its scope='shared' vectors (`pg_shared` holds the payload and
the statements). The delivery worker's publish loop runs it for every job not yet sent;
a writer runs it after its commit. A batch goes in one insert a table, under the batch's
lease, which the caller holds.

Two rules keep a shared vector from outliving its head. A live row's vector is sent only
while its version is still its key's head version; otherwise the row goes alone. A
tombstone's or a version-only head's vector is a retired row at the head's own version
for the current embedding model, whatever ClickHouse holds, and every other live shared
vector of the key below that version is sent again retired: a vector of an older version
that lands later stays below it. A version with no vector of the writer's sends its stub
only where ClickHouse holds no vector of the key at its version or above, so a resend
never lowers what landed.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from typing import Any

from server.core import ch, jobs, pg_lease
from server.core.error_summary import error_summary
from server.embedding.embedder import get_embedder
from server.memory.store import pg_shared
from server.settings import settings

log = logging.getLogger(__name__)


def _model() -> str:
    return get_embedder().model_name


async def send(batch: Sequence[jobs.Job]) -> None:
    """Send what the batch's jobs still carry; raises when a statement fails, and the
    caller retries the batch. A job a scrub emptied, or a vector repair's, sends
    nothing."""
    versions = [v for job in batch if (v := pg_shared.unpack(job)) is not None]
    if not versions:
        return
    client = ch.get_client()
    vectors = await _retired_vectors([v for v in versions if v.row.get("tombstoned_at")], client)
    vectors += await _live_vectors([v for v in versions if not v.row.get("tombstoned_at")], client)
    if vectors:
        await pg_shared.insert_vectors(vectors, ch=client)
    rows = [v.row for v in versions if not pg_shared.version_only(v.row)]
    if rows:
        await pg_shared.insert_rows(rows, ch=client)
    below: dict[tuple[str, str], dict[str, int]] = {}
    for v in versions:
        if pg_shared.version_only(v.row):
            keys = below.setdefault((v.org, v.namespace), {})
            keys[v.row["memory_key"]] = max(int(v.row["version"]), keys.get(v.row["memory_key"], 0))
    for (org, namespace), of_namespace in sorted(below.items()):
        await pg_shared.delete_below(org, namespace, of_namespace, ch=client)


async def send_held(job: jobs.Job) -> None:
    """A writer's send of the job its commit holds (`jobs.enqueue_held`), under the job's
    lease, then the job completed. A send that fails or outruns the lease releases the job
    to the publish loop (`jobs.fail` with a retry, whose `fenced_until` an erasure waits
    out) and raises PUBLICATION_PENDING: the commit stands. A job an erasure, a redaction or
    a demote took while the send ran is left to them: its fence waited the send out. The
    send's statements carry the caller's query tag, as the loop's carry its worker's."""
    try:
        with pg_lease.leased(job.deadline):
            await send([job])
    except Exception as e:  # the commit stands: the publish loop sends it
        await _release(job, e)
        raise pg_lease.PublicationPending.after(e) from e
    try:
        await jobs.complete(job)
    except jobs.JobLost:
        pass  # a fence took the job while the send ran, and waited the send out
    except Exception as e:  # noqa: BLE001 — the rows landed; the loop's resend changes nothing
        log.warning("shared.publish: job %s not completed: %s", job.id, error_summary(e))


async def _release(job: jobs.Job, cause: BaseException) -> None:
    try:
        await jobs.fail(
            job, error_summary(cause), retry_after_s=settings.pg_delivery_interval_seconds
        )
    except jobs.JobLost:
        pass  # taken by a fence, which waits the send out
    except Exception as e:  # noqa: BLE001 — the lease's end releases the job to the loop
        log.warning("shared.publish: job %s not released: %s", job.id, error_summary(e))


async def _live_vectors(versions: Sequence[pg_shared.Version], client: Any) -> list[dict[str, Any]]:
    """The vectors of live rows still at their key's head version: the writer's, or its
    stub where ClickHouse holds no vector of the key at that version or above."""
    heads = await pg_shared.head_versions([v.key for v in versions])
    real: list[dict[str, Any]] = []
    stubs: list[tuple[tuple[str, str, str], dict[str, Any]]] = []
    for v in versions:
        if v.vector is None or heads.get(v.key) != int(v.row["version"]):
            continue
        vector = {**v.vector, "embedding_model": v.vector.get("embedding_model") or _model()}
        if vector["embedding"]:
            real.append(vector)
        else:
            stubs.append((v.key, vector))
    if stubs:
        held = await pg_shared.newest_vectors([key for key, _ in stubs], ch=client)
        real += [s for key, s in stubs if held.get(key, -1) < int(s["version"])]
    return real


async def _retired_vectors(
    versions: Sequence[pg_shared.Version], client: Any
) -> list[dict[str, Any]]:
    """The retired vectors of tombstones and version-only heads: each live shared vector
    of the key below the tombstone's version sent again retired at it, and the current
    model's retired row there when none of those is the current model's."""
    if not versions:
        return []
    model = _model()
    # A key's newest tombstone in the batch: an older one's retired rows are below it.
    pins: dict[tuple[str, str, str], pg_shared.Version] = {}
    for v in sorted(versions, key=lambda v: int(v.row["version"])):
        pins[v.key] = v
    out: list[dict[str, Any]] = []
    covered: set[tuple[str, str, str]] = set()
    for row in await pg_shared.live_vectors(list(pins), ch=client):
        key = (str(row["org"]), str(row["namespace"]), str(row["memory_key"]))
        tomb = pins[key].row
        if int(row["version"]) >= int(tomb["version"]):
            continue  # a newer write's
        out.append(pg_shared.retired_copy(row, tomb["tombstoned_at"], int(tomb["version"])))
        if row["embedding_model"] == model:
            covered.add(key)
    out += [
        pg_shared.retired_vector(v.org, v.namespace, v.row, model)
        for key, v in pins.items()
        if key not in covered
    ]
    return out
