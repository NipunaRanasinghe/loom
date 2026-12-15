"""Postgres retention worker for the code plane: deletes compiler-tier uploads and
shipped indexes 30 days after their enqueue, whatever their state.

An upload is a `code_scip` job (`server/code/store/index/pg_scip_jobs.py`) and a shipment
a `code_paths` job (`server/code/store/index/pg_paths_jobs.py`): the sweep deletes each as
loom.code_scip_batches' and loom.code_paths_batches' TTLs drop a batch, with its part hash
rows and header row by the cascade, in keyset batches bounded by rows from the cursor its
last pass left (`server.workers.pg_sweep`); its outcome counts the jobs' rows with those
rows. After each batch it deletes the recorded bucket prefix of each deleted job that kept
its parts in the document bucket, one listing per job (`scip_objects.delete_job_parts`).
Uploads are taken while their applier is off, so the sweep does not ride on it. Each kind
has a gauge label of its own, so one kind's backlog does not hide the other's. Runs only
under the Postgres authority.
"""

from __future__ import annotations

from server.workers import pg_sweep

WORKER = "code_pg_retention_sweep"
TABLES = ("jobs", "job_part_hashes", "job_headers")


def sweeps() -> list[pg_sweep.Sweep]:
    from server.code.store.index import pg_paths_jobs, pg_scip_jobs

    return [
        pg_sweep.Sweep(
            "expired_scip_rows", "jobs:code_scip", pg_scip_jobs.sweep, pg_scip_jobs.due_age
        ),
        pg_sweep.Sweep(
            "expired_paths_rows", "jobs:code_paths", pg_paths_jobs.sweep, pg_paths_jobs.due_age
        ),
    ]


async def run_pass() -> pg_sweep.SweepRun:
    return await pg_sweep.run_worker(WORKER, TABLES, sweeps())
