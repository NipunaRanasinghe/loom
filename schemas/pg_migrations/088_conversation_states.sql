-- A conversation message's saved state and tombstone under the Postgres authority
-- (docs/architecture/storage-layout.md, "Conversation state";
-- server/knowledge/store/pg_conversation_states.py).
--
-- One head per message key: a message a user saved, the claim a flag-clearing unsave keeps,
-- the release a removing unsave leaves (`released_by`, with the head's `ts` at the release
-- as `released_ts`; '-' with no `ts` for one that names no user: what the releaser's
-- erasure leaves, the saver '-' keeps for its claim, or a restore writes back), and, until
-- its publication to ClickHouse's `loom.conversation_states` lands, a tombstone nobody
-- claimed or released. `ts` is the newest `ts` of the message's rows, `version` the
-- commit's clock in microseconds, rising with every write of the head. Such a tombstone
-- head is inserted, then deleted once its row lands: the table is vacuumed by a fixed count
-- of dead rows.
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
    released_by text COLLATE "C" NOT NULL DEFAULT '',
    released_ts timestamptz,
    ts timestamptz NOT NULL,
    version bigint NOT NULL,
    PRIMARY KEY (org, namespace, thread_id, agent, msg_id),
    CHECK (released_by <> '' OR released_ts IS NULL),
    CHECK (released_by IN ('', '-') OR released_ts IS NOT NULL)
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
-- The heads a user saved or claims, in key order: the user's erasure and census.
CREATE INDEX IF NOT EXISTS conversation_states_by_user
    ON loom.conversation_states (org, user_id, namespace, thread_id, agent, msg_id)
    WHERE user_id <> '-';
-- The heads a user released: the user's erasure and census.
CREATE INDEX IF NOT EXISTS conversation_states_released
    ON loom.conversation_states (org, released_by, namespace, thread_id, agent, msg_id)
    WHERE released_by <> '';
-- A namespace's heads by age: the retention walk.
CREATE INDEX IF NOT EXISTS conversation_states_by_age
    ON loom.conversation_states (org, namespace, ts);

-- The message keys a user erasure took from the heads, with its ledger row: a key the user
-- saved or claimed (`released_ts` NULL), or released (the head's `released_ts`). The
-- erasure's ClickHouse step deletes the messages by these keys, and a save of one is
-- refused while the erasure runs. Ids only.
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

-- When a conversation-state publication last landed in a namespace: a read within the
-- read-your-writes window reads the projection sequentially. Written at most once a
-- second per namespace, so vacuumed by a fixed count of dead rows.
CREATE TABLE IF NOT EXISTS loom.conversation_marks (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    written_at timestamptz NOT NULL,
    PRIMARY KEY (org, namespace)
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
