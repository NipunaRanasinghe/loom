-- The conflict allowlist under the Postgres authority
-- (server/memory/store/pg_conflict_allowlist.py): one row a live pair of memory keys,
-- in (min, max) order, written in one transaction and read by key. A remove deletes the
-- row, so no tombstone is kept.
CREATE TABLE IF NOT EXISTS loom.conflict_allowlist (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    memory_key_a text COLLATE "C" NOT NULL,
    memory_key_b text COLLATE "C" NOT NULL,
    allowed_at timestamptz NOT NULL,
    allowed_by text NOT NULL DEFAULT '',
    reason text NOT NULL DEFAULT '',
    content_sha256_a text NOT NULL DEFAULT '',
    content_sha256_b text NOT NULL DEFAULT '',
    confirmed_sha256_a text NOT NULL DEFAULT '',
    confirmed_sha256_b text NOT NULL DEFAULT '',
    PRIMARY KEY (org, namespace, memory_key_a, memory_key_b)
);

-- The pairs whose second key is a key the conflict check reads: the primary key serves
-- the first.
CREATE INDEX IF NOT EXISTS conflict_allowlist_by_key_b
    ON loom.conflict_allowlist (org, namespace, memory_key_b);
