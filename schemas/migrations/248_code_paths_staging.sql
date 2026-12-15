-- An index another Loom instance ships for an entry this deployment does not index itself
-- (docs/architecture/code-index-architecture.md, "An index shipped by another instance"):
-- `code.paths_ingest` stages a shipment in these two tables and the `code_paths_apply`
-- worker merges it into the index tables.
--
-- loom.code_paths_batches: one row per version of a shipment, read with FINAL. The
-- upload's part 0, which carries the shipment's header, writes the first version; the
-- apply worker alone writes every later one (its cursor, the paths applied, the outcome).
-- Every version carries the first one's created_at, so a batch stays in one partition.
--
-- loom.code_paths_parts: the uploaded parts as sent, each the base64 text of one gzip
-- member of a slice of the shipment's JSON Lines body. A part holds chunked source text
-- until it expires.
--
-- Older builds neither read nor write these tables. The server accepts a part only once
-- every live replica runs this migration.
CREATE TABLE IF NOT EXISTS loom.code_paths_batches
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `batch_id` UUID,
    -- The commit the shipped rows are at.
    `commit_sha` FixedString(40) DEFAULT '',
    -- The commit a delta follows; '' for a complete snapshot.
    `base_sha` FixedString(40) DEFAULT '',
    -- Every live path is in the batch.
    `complete` Bool DEFAULT false,
    `total_parts` UInt32 DEFAULT 0,
    -- The header of part 0, as JSON.
    `header` String DEFAULT '' CODEC(ZSTD(3)),
    `status` Enum8('pending' = 1, 'applied' = 2, 'failed' = 3) DEFAULT 'pending',
    `error` String DEFAULT '',
    -- '<part>:<offset>:<digest>': where the first line not applied yet starts, and a
    -- digest of the paths of the records applied before it.
    `cursor` String DEFAULT '',
    `paths_applied` UInt32 DEFAULT 0,
    `applied_at` Nullable(DateTime) DEFAULT NULL,
    `created_at` DateTime DEFAULT now(),
    `version` UInt64 DEFAULT toUInt64(toUnixTimestamp64Nano(now64(9)))
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(created_at)
ORDER BY (org, namespace, batch_id)
TTL created_at + toIntervalDay(30)
SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 1000;

CREATE TABLE IF NOT EXISTS loom.code_paths_parts
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `batch_id` UUID,
    `seq` UInt32,
    -- Base64 of one gzip member, as uploaded.
    `payload` String CODEC(ZSTD(3)),
    `payload_hash` FixedString(64) DEFAULT '',
    `created_at` DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(created_at)
ORDER BY (org, namespace, batch_id, seq)
TTL created_at + toIntervalDay(7)
SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 1000;
