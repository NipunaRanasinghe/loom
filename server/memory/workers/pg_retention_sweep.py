"""Postgres retention worker for the memory plane: deletes idempotency keys past their
retention, erased memories' ids past LOOM_PG_ERASURE_EVIDENCE_HOURS, settled deliveries
past the insert bound (`pg_memory.complete`), staged vectors no delivery owes any more
(`pg_memory.sweep_staged`), context offload heads past their expiry with their bucket
objects (`pg_context_offloads.sweep_expired`), and each publish kind's jobs once they
delivered or were cancelled and no run of them may send (`pg_publish_jobs.sweep`), in
keyset batches from the cursor its last pass left, until each is caught up or half the
pass deadline has gone (`server.workers.pg_sweep`). Each pass first reads the swept
tables' vacuum statistics and sizes and the database's transaction id ages and xmin
horizon for the gauges. Runs only under the Postgres authority, whatever
LOOM_PG_DELIVERY_ENABLED says.
"""

from __future__ import annotations

from server.workers import pg_publish_jobs, pg_sweep

WORKER = "pg_retention_sweep"
TABLES = (
    "idempotency",
    "erased_memories",
    "memory_deliveries",
    "memory_vector_stage",
    "context_offloads",
    "jobs",
)


def sweeps() -> list[pg_sweep.Sweep]:
    from server.core import idempotency
    from server.memory.store import pg_context_offloads, pg_memory
    from server.memory.workers import pg_delivery

    return [
        pg_sweep.Sweep(
            "expired_keys", "idempotency", idempotency.sweep_expired, idempotency.expired_age
        ),
        pg_sweep.Sweep(
            "expired_evidence",
            "erased_memories",
            pg_memory.sweep_erasure_evidence,
            pg_memory.erasure_evidence_age,
        ),
        pg_sweep.Sweep(
            "swept_settled", "memory_deliveries", pg_memory.sweep_settled, pg_memory.settled_age
        ),
        pg_sweep.Sweep(
            "swept_staged", "memory_vector_stage", pg_memory.sweep_staged, pg_memory.staged_age
        ),
        pg_sweep.Sweep(
            "expired_offloads",
            "context_offloads",
            pg_context_offloads.sweep_expired,
            pg_context_offloads.expired_age,
        ),
        *(pg_publish_jobs.sweep(publisher) for publisher in pg_delivery.PUBLISHERS),
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps(), database=True)
