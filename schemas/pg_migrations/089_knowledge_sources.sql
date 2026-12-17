-- Under the Postgres authority, the document-source registry, each source's push setup and
-- each namespace's mirrors (server/knowledge/store/pg_sources.py, pg_source_push.py,
-- pg_knowledge_mirrors.py): one row a key, rewritten in place where ClickHouse appends a
-- version row. The JSON columns hold the text the writer stores, not jsonb, and the sealed
-- columns the sealed text. The first boot under the Postgres authority copies each key's
-- newest ClickHouse row (server/knowledge/app/sources_boot.py) and leaves the ClickHouse
-- rows in place.
--
-- knowledge_sources: a sync never rewrites this row (its state is a loom.cursors head), so
-- an update keeps room on the page. `version` keeps ClickHouse's order: a copied row keeps
-- its version, and every write raises it. `org_cursor` is the org's SHA-256 in upper-case
-- hex, as ClickHouse spells `hex(SHA256(org))`, which the retirement worker's walk of the
-- assigned sources orders and resumes by.
CREATE TABLE IF NOT EXISTS loom.knowledge_sources (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    name text COLLATE "C" NOT NULL,
    source_id uuid NOT NULL,
    kind text COLLATE "C" NOT NULL DEFAULT '',
    source_kind text COLLATE "C" NOT NULL DEFAULT '',
    config_json text NOT NULL DEFAULT '{}',
    items_json text NOT NULL DEFAULT '[]',
    credential_enc text NOT NULL DEFAULT '',
    secret_enc text NOT NULL DEFAULT '',
    access text COLLATE "C" NOT NULL DEFAULT 'namespace',
    credential_mode text COLLATE "C" NOT NULL DEFAULT 'shared',
    owner_subject text COLLATE "C" NOT NULL DEFAULT '',
    connection_id text COLLATE "C" NOT NULL DEFAULT '',
    options_json text NOT NULL DEFAULT '{}',
    registrant_subject text COLLATE "C" NOT NULL DEFAULT '',
    approval_enc text NOT NULL DEFAULT '',
    crawl_generation text COLLATE "C" NOT NULL DEFAULT '',
    crawl_customer_id text COLLATE "C" NOT NULL DEFAULT '',
    crawl_credential_hash text COLLATE "C" NOT NULL DEFAULT '',
    worker_subject text COLLATE "C" NOT NULL DEFAULT '',
    created_by text COLLATE "C" NOT NULL DEFAULT '',
    active boolean NOT NULL DEFAULT true,
    pending_delete boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    version bigint NOT NULL,
    org_cursor text COLLATE "C" NOT NULL,
    PRIMARY KEY (org, namespace, name)
) WITH (fillfactor = 90);
CREATE UNIQUE INDEX IF NOT EXISTS knowledge_sources_by_id
    ON loom.knowledge_sources (org, source_id);
-- A person's connected sources, and the worker subject's assigned ones.
CREATE INDEX IF NOT EXISTS knowledge_sources_by_owner
    ON loom.knowledge_sources (org, owner_subject) WHERE credential_mode = 'connected';
CREATE INDEX IF NOT EXISTS knowledge_sources_by_worker
    ON loom.knowledge_sources (org, worker_subject) WHERE worker_subject <> '';
-- The sync worker's list of every active source and the retirement of removed ones, both
-- across orgs in (org, namespace, name) order.
CREATE INDEX IF NOT EXISTS knowledge_sources_active
    ON loom.knowledge_sources (org, namespace, name) WHERE active;
CREATE INDEX IF NOT EXISTS knowledge_sources_pending_delete
    ON loom.knowledge_sources (org, namespace, name) WHERE NOT active AND pending_delete;
-- The retirement worker's walk of the active assigned sources across orgs: by the org's
-- hash, not the org, so it resumes from a cursor that names no org.
CREATE INDEX IF NOT EXISTS knowledge_sources_assigned_walk
    ON loom.knowledge_sources (org_cursor, namespace, name)
    WHERE active AND credential_mode = 'worker' AND access = 'namespace' AND worker_subject <> '';

-- knowledge_source_push: one row per source with push hints set up, its secret sealed.
CREATE TABLE IF NOT EXISTS loom.knowledge_source_push (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    source_id text COLLATE "C" NOT NULL,
    name text COLLATE "C" NOT NULL,
    provider text COLLATE "C" NOT NULL,
    generation text COLLATE "C" NOT NULL,
    fingerprint text COLLATE "C" NOT NULL,
    provider_id text COLLATE "C" NOT NULL DEFAULT '',
    status text COLLATE "C" NOT NULL DEFAULT 'pending',
    secret_enc text NOT NULL DEFAULT '',
    agent text COLLATE "C" NOT NULL DEFAULT '-',
    user_id text COLLATE "C" NOT NULL DEFAULT '-',
    session_id text COLLATE "C" NOT NULL DEFAULT '-',
    actor text COLLATE "C" NOT NULL DEFAULT '',
    source_class text COLLATE "C" NOT NULL DEFAULT 'derived',
    updated_at timestamptz(3) NOT NULL DEFAULT now(),
    PRIMARY KEY (org, namespace, source_id)
);

-- knowledge_mirrors: the `acl-` namespaces that hold a namespace's mirrored documents. A
-- forgotten mirror keeps its row, `deleted`, until the namespace's erasure. `written_at`
-- dates the row's last write, which a restore's replay counts.
CREATE TABLE IF NOT EXISTS loom.knowledge_mirrors (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    mirror text COLLATE "C" NOT NULL,
    deleted boolean NOT NULL DEFAULT false,
    written_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org, namespace, mirror)
);
