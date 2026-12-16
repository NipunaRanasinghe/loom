-- The namespace registry under the Postgres authority (server/core/pg_registry.py): the
-- head of every namespace's row, whose ClickHouse table `loom.namespaces` becomes a
-- security mirror its sender writes from `loom.mirror_deliveries`. The columns are the
-- ClickHouse table's, under the same names and defaults (tests/unit/test_pg_registry.py
-- keeps the two alike); each unsigned column carries the range its mirror column holds,
-- so a head never holds a row its mirror refuses. `updated_at` is the mirror's version,
-- in whole seconds, set by Postgres under the row lock (`pg_registry`).
CREATE TABLE IF NOT EXISTS loom.namespaces (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    owner_email text NOT NULL DEFAULT '',
    description text NOT NULL DEFAULT '',
    title text NOT NULL DEFAULT '',
    tags text[] NOT NULL DEFAULT '{}',
    active boolean NOT NULL DEFAULT true,
    auto_promote_enabled boolean NOT NULL DEFAULT false,
    created_at timestamptz(0) NOT NULL DEFAULT date_trunc('second', now()),
    updated_at timestamptz(0) NOT NULL DEFAULT date_trunc('second', clock_timestamp()),
    learnings_review_enabled boolean NOT NULL DEFAULT false,
    conflict_threshold real,
    retention_days integer NOT NULL DEFAULT 0 CHECK (retention_days BETWEEN 0 AND 65535),
    warm_days integer NOT NULL DEFAULT 0 CHECK (warm_days BETWEEN 0 AND 65535),
    conversation_seeder_enabled boolean NOT NULL DEFAULT false,
    duplicate_threshold real,
    visibility text NOT NULL DEFAULT 'private' CHECK (visibility IN ('private', 'public')),
    kind text NOT NULL DEFAULT 'memory',
    rerank_endpoint text NOT NULL DEFAULT '',
    rerank_prompt_template text NOT NULL DEFAULT '',
    default_conflict_policy text NOT NULL DEFAULT 'auto_reinforce',
    auto_promote_gate text NOT NULL DEFAULT 'k_supporters',
    evidence_threshold bigint NOT NULL DEFAULT 5
        CHECK (evidence_threshold BETWEEN 0 AND 4294967295),
    classify_endpoint text NOT NULL DEFAULT '',
    classify_prompt_template text NOT NULL DEFAULT '',
    password_hash text NOT NULL DEFAULT '',
    requires_approval boolean NOT NULL DEFAULT false,
    daily_cost_cap_usd real NOT NULL DEFAULT 0,
    consolidation_enabled boolean NOT NULL DEFAULT false,
    contact_email text NOT NULL DEFAULT '',
    conversation_logging_enabled boolean NOT NULL DEFAULT false,
    capture_generation_io boolean,
    coverage_sweep boolean,
    classification text NOT NULL DEFAULT 'standard'
        CHECK (classification IN ('standard', 'restricted')),
    join_policy text NOT NULL DEFAULT 'inherit'
        CHECK (join_policy IN ('inherit', 'open', 'approval', 'closed')),
    retrieval_defaults text NOT NULL DEFAULT '',
    proposal_policy text NOT NULL DEFAULT '',
    code_change_policy text NOT NULL DEFAULT '',
    released_aliases text[] NOT NULL DEFAULT '{}',
    daily_user_cost_cap_usd double precision NOT NULL DEFAULT 0,
    budget_alert_inbox text NOT NULL DEFAULT '',
    curator_mode text NOT NULL DEFAULT '',
    reminder_inbox text NOT NULL DEFAULT '',
    retention_changed_at timestamptz(3) NOT NULL DEFAULT 'epoch',
    retention_lowered_at timestamptz(3) NOT NULL DEFAULT 'epoch',
    retention_lengthened_at timestamptz(3) NOT NULL DEFAULT 'epoch',
    captured_conflict_policy text NOT NULL DEFAULT 'manual_review',
    captured_conflict_confidence double precision NOT NULL DEFAULT 0.98,
    review_policy text NOT NULL DEFAULT '',
    conversation_logging_set_at bigint NOT NULL DEFAULT 0
        CHECK (conversation_logging_set_at >= 0),
    user_corrections boolean,
    link_suggestions boolean,
    PRIMARY KEY (org, namespace)
) WITH (fillfactor = 90);
-- Reads by name across orgs (an agent's claim, the instance commands' address maps) and a
-- prefix of the name (LIKE 'p%' on a "C" collation).
CREATE INDEX IF NOT EXISTS namespaces_by_name ON loom.namespaces (namespace);
-- An org's restricted and closed rows, which the authorization gate's snapshot reads.
CREATE INDEX IF NOT EXISTS namespaces_restricted ON loom.namespaces (org)
WHERE classification = 'restricted' OR join_policy = 'closed';
-- The rows with a retention of their own, which the TTL clause is built from.
CREATE INDEX IF NOT EXISTS namespaces_retention ON loom.namespaces (org, namespace)
WHERE retention_days > 0 OR warm_days > 0;
