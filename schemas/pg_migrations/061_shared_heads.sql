-- Shared copies under the Postgres authority (server/memory/store/pg_shared.py): one head a
-- shared key, holding its current loom.shared row, and the sources that row was promoted
-- from. Each commit's rows reach ClickHouse's loom.shared, its projection, through a
-- `shared.publish` job of loom.jobs.

-- `row` is the loom.shared row as stored (NULL only in a writer's placeholder, which its
-- commit fills and its abort removes). `memory_id` is the key's identity, kept by every
-- later promotion, which its publish jobs are indexed by. The primary key also serves the
-- definition reads, a `definition/` prefix range under COLLATE "C".
CREATE TABLE IF NOT EXISTS loom.shared_current (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    memory_key text COLLATE "C" NOT NULL,
    memory_id uuid NOT NULL,
    version bigint NOT NULL,
    content_sha256 text NOT NULL DEFAULT '',
    row jsonb,
    actor text NOT NULL,
    source_class text NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace, memory_key),
    UNIQUE (org, memory_id)
);

-- One `promoted_from` entry of a head's current row, under the user it names (its fourth
-- field) and with the promoted memory's own id (`source_id`, NULL when no memory head held
-- it). A head's delete takes its sources.
CREATE TABLE IF NOT EXISTS loom.shared_sources (
    org text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    memory_key text COLLATE "C" NOT NULL,
    entry text COLLATE "C" NOT NULL,
    source_id uuid,
    PRIMARY KEY (org, user_id, namespace, memory_key, entry),
    FOREIGN KEY (org, namespace, memory_key)
        REFERENCES loom.shared_current (org, namespace, memory_key) ON DELETE CASCADE
);

-- The foreign key's referencing columns, which a head's delete and a writer's replacement
-- of its sources read.
CREATE INDEX IF NOT EXISTS shared_sources_by_head
    ON loom.shared_sources (org, namespace, memory_key);

-- The copies of a source by its entry: a redaction's and a summary's erasure.
CREATE INDEX IF NOT EXISTS shared_sources_by_entry ON loom.shared_sources (org, entry);

-- The heads a user erasure's Postgres pages removed, as [namespace, memory_key, version],
-- and the `promoted_from` entries of the summaries they deleted, which its ClickHouse
-- steps delete; the saga's completion or abandonment empties it. A constant default: no
-- rewrite.
ALTER TABLE loom.erasure_ledger
    ADD COLUMN IF NOT EXISTS shared_erased jsonb NOT NULL DEFAULT '{}';
