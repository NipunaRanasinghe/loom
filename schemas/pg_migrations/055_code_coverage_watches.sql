-- Under the Postgres authority, one row per coverage watch
-- (server/code/store/pg_coverage_watches.py): a task inbox waiting for every index tier of
-- a code namespace to cover a commit, with loom.code_coverage_watches' columns but its
-- version and deletion flag. A watch is upserted and read by its key, unwatched by a
-- delete, and marked delivered once. Each notify pass deletes the watches delivered more
-- than 3 days ago and those still undelivered 30 days after they were last watched
-- (`created_at`, which a watch of an undelivered key sets again). The first boot under the
-- Postgres authority copies the ClickHouse watches still undelivered
-- (`server/code/app/watches_boot.py`).
CREATE TABLE IF NOT EXISTS loom.code_coverage_watches (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    commit_sha text COLLATE "C" NOT NULL,
    inbox text COLLATE "C" NOT NULL,
    created_by text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    PRIMARY KEY (org, namespace, commit_sha, inbox)
);
-- The notify walk: the undelivered watches by key, from the key it read last.
CREATE INDEX IF NOT EXISTS code_coverage_watches_undelivered
    ON loom.code_coverage_watches (org, namespace, commit_sha, inbox)
    WHERE delivered_at IS NULL;
-- The undelivered watches by age, for the 30-day deadline.
CREATE INDEX IF NOT EXISTS code_coverage_watches_undelivered_by_age
    ON loom.code_coverage_watches (created_at)
    WHERE delivered_at IS NULL;
-- The delivered watches by delivery, for the 3-day sweep.
CREATE INDEX IF NOT EXISTS code_coverage_watches_delivered
    ON loom.code_coverage_watches (delivered_at)
    WHERE delivered_at IS NOT NULL;
