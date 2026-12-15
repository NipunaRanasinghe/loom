"""A claim of one org's queued extractions, for the tests that share the server's database
with other tests: the production claim takes every org's due work under the Postgres
authority, so these tests claim their own org's due jobs by id. Under the ClickHouse
authority the production claim's org and namespace filters scope it."""

from __future__ import annotations

from typing import Any

from server.core import jobs, pg
from server.memory.app import extraction_queue as q
from server.memory.store import pg_extraction_jobs as pg_jobs

# The org's (and namespace's) due extraction jobs, earliest due first.
_DUE = (
    "SELECT j.id, j.created_at FROM loom.jobs j WHERE j.org = $1 AND j.kind = 'extraction' "
    "AND j.state IN ('ready', 'running') AND j.lease_until <= now() "
    "AND ($2::text IS NULL OR j.namespace = $2) "
    "ORDER BY j.lease_until, j.created_at, j.id LIMIT $3"
)


async def claim_org(
    org: str, namespace: str | None = None, *, limit: int, lease_seconds: int
) -> list[dict[str, Any]]:
    """Up to `limit` of the org's due extractions (in `namespace` when given), claimed and
    leased for `lease_seconds`, as the rows the worker reads."""
    if not pg.enabled():
        return await q.claim_batch(
            limit=limit,
            lease_seconds=lease_seconds,
            org_filter=org,
            namespace_filter=namespace,
            exclude_orgs=(),
        )
    due = {r["id"]: r["created_at"] for r in await pg.fetch(_DUE, org, namespace, int(limit))}
    got = await jobs.claim_ids(org, pg_jobs.KIND, list(due), lease_s=max(1, int(lease_seconds)))
    return [q._row_of(job, due[job.id]) for job in got]
