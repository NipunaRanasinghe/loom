-- The projection of the Postgres authority's conversation message heads
-- (docs/architecture/storage-layout.md, "Conversation state"): each head at each version it
-- published, and the only copy of a tombstone nobody claimed or released once its head
-- left. `released` says whether the head holds a release, not whose. It exists in both
-- modes and stays empty without the Postgres authority. No TTL: its rows leave by the
-- retention walk's deletes once loom.conversations holds no row of their message, and by
-- erasure. No build before this one reads or writes the table.
CREATE TABLE IF NOT EXISTS loom.conversation_states
(
    `org` LowCardinality(String),
    `namespace` LowCardinality(String),
    `thread_id` String,
    `agent` String,
    `msg_id` String,
    `user_id` String DEFAULT '-',
    `is_saved` Bool DEFAULT false,
    `saved_at` Nullable(DateTime64(3, 'UTC')) DEFAULT NULL,
    `tombstoned_at` Nullable(DateTime) DEFAULT NULL,
    `summary_msg_id` String DEFAULT '',
    `released` Bool DEFAULT false,
    `ts` DateTime64(3, 'UTC'),
    `version` UInt64,
    INDEX saver user_id TYPE bloom_filter GRANULARITY 1,
    INDEX saved is_saved TYPE minmax GRANULARITY 1,
    INDEX gone tombstoned_at TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(ts)
ORDER BY (org, namespace, thread_id, agent, msg_id)
SETTINGS non_replicated_deduplication_window = 1000, enable_block_number_column = 1,
    enable_block_offset_column = 1;
