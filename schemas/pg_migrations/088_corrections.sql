-- Under the Postgres authority, the corrections (docs/architecture/corrections.md;
-- server/knowledge/store/pg_corrections.py): one row per correction, its head, changed in
-- place by an update conditional on the version it read. Text columns sort as ClickHouse
-- compares bytes (COLLATE "C"). The canceller's and the reviewer's words (`reason`,
-- `decision_reason`) hold json.dumps of their text, so a NUL they may hold round-trips;
-- `inputs`, `limits`, `stages`, `plan` and `outcomes` are the JSON text the writer stores,
-- unwrapped and never jsonb, which would rewrite the plan text `plan_sha256` is taken over.
-- `person_keys` holds '<org>/<name>' for each name the user erasure reads (each of
-- `people`, `user_id` and `decided_by`, lower-cased, '' and '-' left out), written with
-- those columns on every write. `copied_at` is set by the first boot's copy of a ClickHouse
-- row, by no writer. Every update changes `updated_at`, which the list indexes hold, so no
-- update is HOT: fillfactor 90 keeps a row's new version on its page, and a small scale
-- factor renews the visibility map of the rows the index-only reads walk.
CREATE TABLE IF NOT EXISTS loom.corrections (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL DEFAULT '-',
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    session_id text COLLATE "C" NOT NULL DEFAULT '-',
    correction_id text COLLATE "C" NOT NULL,
    version bigint NOT NULL CHECK (version >= 0),
    attempt bigint NOT NULL CHECK (attempt BETWEEN 0 AND 4294967295),
    opened_by text COLLATE "C" NOT NULL,
    people text[] COLLATE "C" NOT NULL DEFAULT '{}',
    report_ids text[] COLLATE "C" NOT NULL DEFAULT '{}',
    run_id text COLLATE "C" NOT NULL DEFAULT '',
    inputs text NOT NULL,
    limits text NOT NULL,
    max_idle_s bigint NOT NULL CHECK (max_idle_s BETWEEN 0 AND 4294967295),
    state text COLLATE "C" NOT NULL
        CHECK (state IN ('open', 'closed', 'cancelled')),
    result text COLLATE "C" NOT NULL DEFAULT ''
        CHECK (result IN (
            '', 'no_correction_needed', 'evidence_unavailable', 'budget_exhausted',
            'awaiting_review'
        )),
    reason text NOT NULL DEFAULT '""',
    stages text NOT NULL DEFAULT '[]',
    cost_usd double precision NOT NULL DEFAULT 0,
    plan text NOT NULL DEFAULT '',
    plan_sha256 text COLLATE "C" NOT NULL DEFAULT '',
    plan_state text COLLATE "C" NOT NULL DEFAULT ''
        CHECK (plan_state IN (
            '', 'awaiting_review', 'rejected', 'applied', 'partly_applied', 'stale'
        )),
    plan_items smallint NOT NULL DEFAULT 0 CHECK (plan_items BETWEEN 0 AND 255),
    applied_items smallint NOT NULL DEFAULT 0 CHECK (applied_items BETWEEN 0 AND 255),
    outcomes text NOT NULL DEFAULT '[]',
    decided_by text COLLATE "C" NOT NULL DEFAULT '',
    decision_reason text NOT NULL DEFAULT '""',
    actor text COLLATE "C" NOT NULL DEFAULT '',
    source_class text COLLATE "C" NOT NULL DEFAULT '',
    opened_at timestamptz(3) NOT NULL,
    updated_at timestamptz(3) NOT NULL,
    person_keys text[] COLLATE "C" NOT NULL DEFAULT '{}',
    copied_at timestamptz,
    PRIMARY KEY (org, namespace, correction_id)
) WITH (
    fillfactor = 90,
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_insert_scale_factor = 0.02,
    autovacuum_analyze_scale_factor = 0.02
);
-- The list, newest change first.
CREATE INDEX IF NOT EXISTS corrections_queue
    ON loom.corrections (org, namespace, updated_at DESC, correction_id DESC);
-- An opener's corrections, newest change first: every list a non-admin reads.
CREATE INDEX IF NOT EXISTS corrections_by_opener
    ON loom.corrections (org, namespace, opened_by, updated_at DESC, correction_id DESC);
-- The corrections that wait for a person, oldest change first: the open ones, which an
-- interrupted one is among, and those whose plan awaits review or is applied in part.
CREATE INDEX IF NOT EXISTS corrections_waiting
    ON loom.corrections (org, namespace, updated_at, correction_id)
    WHERE state = 'open' OR plan_state IN ('awaiting_review', 'partly_applied');
-- A report's corrections. A report id hashes its org and namespace, and a correction names
-- only reports of its own namespace, so its values need no org.
CREATE INDEX IF NOT EXISTS corrections_report_ids
    ON loom.corrections USING gin (report_ids);
-- A user erasure's rows: those whose `person_keys` hold one of the user's spellings. A GIN
-- index cannot lead with `org`, so each key carries it.
CREATE INDEX IF NOT EXISTS corrections_person_keys
    ON loom.corrections USING gin (person_keys);
