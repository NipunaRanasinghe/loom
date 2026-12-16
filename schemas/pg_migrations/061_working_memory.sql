-- Working-memory blocks under the Postgres authority (server/memory/store/pg_working_memory.py):
-- one row a live block, read and written by its key. A delete removes the row, so no
-- tombstone keeps the text it deleted. 16384 is MAX_CHAR_LIMIT in
-- server/memory/api/models_working_memory.py. No index holds a column a write changes, so a
-- write whose row fits its page is a heap-only update.
CREATE TABLE IF NOT EXISTS loom.working_memory (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL,
    session_id text COLLATE "C" NOT NULL,
    run_id text COLLATE "C" NOT NULL,
    block_key text COLLATE "C" NOT NULL,
    content text NOT NULL,
    char_limit integer NOT NULL CHECK (char_limit BETWEEN 1 AND 16384),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (org, namespace, agent, user_id, session_id, run_id, block_key)
) WITH (fillfactor = 80);

-- A run's blocks, which memory.ask, memory.search and context.pack read by run id.
CREATE INDEX IF NOT EXISTS working_memory_by_run
    ON loom.working_memory (org, namespace, run_id) WHERE run_id <> '-';

-- The blocks written without a run, read by session, then by the user and the agent when
-- the caller names them.
CREATE INDEX IF NOT EXISTS working_memory_by_session
    ON loom.working_memory (org, namespace, session_id, user_id, agent) WHERE run_id = '-';

-- A user's blocks in every namespace, which a user erasure deletes.
CREATE INDEX IF NOT EXISTS working_memory_by_user ON loom.working_memory (org, user_id);
