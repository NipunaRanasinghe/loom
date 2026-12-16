-- A context offload under the Postgres authority (docs/architecture/storage-layout.md,
-- "Context offloads"; server/memory/store/pg_context_offloads.py): one head per
-- (org, namespace, blob_key), its metadata and where its bytes are. The bytes are never
-- here: `location` is an object in the document bucket ('s3://<bucket>/<key>', the key
-- ending in `write_id`) or a ClickHouse `loom.context_blobs` row ('ch:<blob_key>'), whose
-- own expiry is `bytes_expires_at` (NULL for an object). A repeat of the same content
-- moves the head's expiry in place; a write of other content replaces `write_id` and
-- `location`. The retention sweep deletes a head once it expires.
CREATE TABLE IF NOT EXISTS loom.context_offloads (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    blob_key text COLLATE "C" NOT NULL,
    agent text COLLATE "C" NOT NULL,
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    session_id text COLLATE "C" NOT NULL DEFAULT '-',
    run_id text COLLATE "C" NOT NULL DEFAULT '-',
    summary text NOT NULL DEFAULT '',
    content_type text NOT NULL DEFAULT '',
    sha256 text NOT NULL,
    content_bytes bigint NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    write_id uuid NOT NULL,
    location text NOT NULL,
    bytes_expires_at timestamptz,
    PRIMARY KEY (org, namespace, blob_key)
) WITH (fillfactor = 90);
-- An object's head by the write id its key ends in: the bucket walk's lookup.
CREATE UNIQUE INDEX IF NOT EXISTS context_offloads_by_write
    ON loom.context_offloads (org, namespace, write_id);
-- A user's heads: the user's erasure and census.
CREATE INDEX IF NOT EXISTS context_offloads_by_user
    ON loom.context_offloads (org, user_id);
-- Heads by expiry: the retention sweep.
CREATE INDEX IF NOT EXISTS context_offloads_by_expiry
    ON loom.context_offloads (expires_at);

-- The first Postgres-mode boot's copy of ClickHouse's live `loom.context_blobs` offloads
-- into heads (server/memory/app/offloads_boot.py): one row, holding the last
-- (org, namespace, blob_key) a committed page copied, each part as JSON, until the copy
-- ends and `copied_through` is set.
CREATE TABLE IF NOT EXISTS loom.offloads_backfill (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    copied_through timestamptz,
    walk_org text COLLATE "C" NOT NULL DEFAULT '',
    walk_namespace text COLLATE "C" NOT NULL DEFAULT '',
    walk_key text COLLATE "C" NOT NULL DEFAULT ''
);
