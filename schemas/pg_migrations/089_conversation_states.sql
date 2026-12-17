-- Conversation message heads under the Postgres authority: one per message key, holding
-- its saved state, a release or a tombstone (docs/architecture/storage-layout.md,
-- "Conversation state"). A tombstone head is deleted once its row lands in ClickHouse, so
-- autovacuum runs on a fixed count of dead rows.
CREATE TABLE IF NOT EXISTS loom.conversation_states (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    thread_id text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    msg_id text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    is_saved boolean NOT NULL DEFAULT false,
    saved_at timestamptz,
    tombstoned_at timestamptz,
    summary_msg_id text COLLATE "C" NOT NULL DEFAULT '',
    released boolean NOT NULL DEFAULT false,
    -- The user whose removing unsave left the release, and the head's ts then; both NULL
    -- for a release that names no user.
    released_by text COLLATE "C",
    released_ts timestamptz,
    ts timestamptz NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (org, namespace, thread_id, agent, msg_id),
    CHECK (released OR released_by IS NULL),
    CHECK ((released_by IS NULL) = (released_ts IS NULL))
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The heads a user saved or claims, in key order: the user's erasure and census.
CREATE INDEX IF NOT EXISTS conversation_states_by_user
    ON loom.conversation_states (org, user_id, namespace, thread_id, agent, msg_id)
    WHERE user_id <> '-';
-- The heads a user released: the user's erasure and census.
CREATE INDEX IF NOT EXISTS conversation_states_released
    ON loom.conversation_states (org, released_by, namespace, thread_id, agent, msg_id)
    WHERE released_by IS NOT NULL;
-- A namespace's heads by age: the retention walk.
CREATE INDEX IF NOT EXISTS conversation_states_by_age
    ON loom.conversation_states (org, namespace, ts);

-- The message keys a user erasure took, with the release's ts for a key the user released:
-- its ClickHouse step deletes by them, and a save of one is refused until it completes.
CREATE TABLE IF NOT EXISTS loom.erased_messages (
    org text COLLATE "C" NOT NULL,
    erasure_id uuid NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    thread_id text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    msg_id text COLLATE "C" NOT NULL,
    released_ts timestamptz,
    PRIMARY KEY (org, erasure_id, namespace, thread_id, agent, msg_id),
    FOREIGN KEY (org, erasure_id) REFERENCES loom.erasure_ledger (org, id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS erased_messages_by_key
    ON loom.erased_messages (org, namespace, thread_id, agent, msg_id);

-- When a state publication last landed in a namespace, for read-your-writes; written at most
-- once a second per namespace.
CREATE TABLE IF NOT EXISTS loom.conversation_marks (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    written_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
