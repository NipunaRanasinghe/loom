-- The header a job of a shipped index carries (`code_paths`,
-- server/code/store/index/pg_paths_jobs.py): the shipment's header as part 0 sent it, up
-- to a few hundred KB. It is written once, when the upload starts the job, and read by the
-- apply, so neither a part's record nor a round's save rewrites it with the payload. It
-- holds the indexer's build, settings and stamps, no memory content. The row leaves with
-- its job.
CREATE TABLE IF NOT EXISTS loom.job_headers (
    org text COLLATE "C" NOT NULL,
    job_id uuid NOT NULL,
    header text NOT NULL,
    PRIMARY KEY (org, job_id),
    FOREIGN KEY (org, job_id) REFERENCES loom.jobs (org, id) ON DELETE CASCADE
);
