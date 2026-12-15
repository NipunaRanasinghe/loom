"""Postgres retention worker for the knowledge plane: deletes erased documents' ids past
LOOM_PG_ERASURE_EVIDENCE_HOURS, settled deliveries past the insert bound, and the
ingestion jobs no run has saved for 30 days (`loom.knowledge_jobs`, as
loom.knowledge_ingestions' TTL drops them), whether or not the ingest worker runs, in
keyset batches from the cursor its last pass left, until each is caught up or half the
pass deadline has gone (`server.workers.pg_sweep`), then deletes the conversation thread
heads past their thread's window whose turns are all gone, in the rest of that budget
(`server.knowledge.app.thread_retention`). Each pass first reads the swept tables' vacuum
statistics for the gauges. Runs only under the Postgres authority, whatever
LOOM_PG_DELIVERY_ENABLED says.
"""

from __future__ import annotations

from server.workers import pass_context, pg_sweep
from server.workers.status import record_pass

WORKER = "knowledge_pg_retention_sweep"
TABLES = ("erased_documents", "knowledge_deliveries", "knowledge_jobs")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.knowledge.store import pg_documents, pg_jobs

    return [
        pg_sweep.Sweep(
            "expired_evidence",
            "erased_documents",
            pg_documents.sweep_erasure_evidence,
            pg_documents.erasure_evidence_age,
        ),
        pg_sweep.Sweep(
            "swept_settled",
            "knowledge_deliveries",
            pg_documents.sweep_settled,
            pg_documents.settled_age,
        ),
        pg_sweep.Sweep("expired_jobs", "knowledge_jobs", pg_jobs.expire, pg_jobs.expired_age),
    ]


async def run_pass() -> pg_sweep.SweepRun:
    """The statistics read, the sweeps, then the walk over the conversation thread heads
    (`thread_retention`) in what is left of the budget. Idle once nothing was deleted, no
    sweep was left behind and the walk went over every namespace."""
    from server.core.ch import get_client, query_tag
    from server.knowledge.app import thread_retention
    from server.settings import settings

    until = pg_sweep.budget_end(WORKER)
    with record_pass(WORKER) as rec:
        await pg_sweep.read_stats(WORKER, TABLES)
        result = await pg_sweep.run(WORKER, sweeps(), settings.pg_delivery_batch_rows, until)
        with query_tag("worker.thread_retention"):
            expired = await thread_retention.walk(
                get_client(), batch=settings.pg_delivery_batch_rows, until=until
            )
        result.deleted["expired_threads"] = expired.deleted
        rec.outcome = result.outcome()
    if not sum(result.deleted.values()) and not result.behind and not expired.part_way:
        pass_context.mark_idle()
    return result
