-- The first Postgres-mode boot's copy of the saved state ClickHouse's loom.conversations
-- holds into the conversation message heads (server/knowledge/app/saved_boot.py): one row,
-- holding the last (org, namespace, thread_id) a committed page copied, each part as JSON,
-- until the copy ends and `copied_through` is set.
CREATE TABLE IF NOT EXISTS loom.saved_states_backfill (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    copied_through timestamptz,
    walk_org text COLLATE "C" NOT NULL DEFAULT '',
    walk_namespace text COLLATE "C" NOT NULL DEFAULT '',
    walk_thread text COLLATE "C" NOT NULL DEFAULT ''
);
