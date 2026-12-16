-- The repository registry under the Postgres authority (server/core/pg_code_repos.py): the
-- head of every self-service repository entry, with its sealed fetch token. Its ClickHouse
-- table `loom.code_repos` becomes a security mirror without `github_token_enc`, which its
-- sender writes from `loom.mirror_deliveries`; the first boot copies ClickHouse's rows here
-- and rebuilds that table without the column (the one-time step head_copied:code_repos).
-- The columns are the ClickHouse table's, under the same names and defaults
-- (tests/unit/test_pg_code_repos.py keeps the two alike). `version` is the mirror's version:
-- a copied row keeps its ClickHouse one, and Postgres sets every later one under the row
-- lock, above both the row's last version and the clock in nanoseconds.
CREATE TABLE IF NOT EXISTS loom.code_repos (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    repo text NOT NULL DEFAULT '',
    git_remote text NOT NULL DEFAULT '',
    git_branch text NOT NULL DEFAULT '',
    path_prefixes text[] NOT NULL DEFAULT '{}',
    exclude text[] NOT NULL DEFAULT '{}',
    classification text NOT NULL DEFAULT 'standard',
    join_policy text NOT NULL DEFAULT 'open',
    github_token_enc text NOT NULL DEFAULT '',
    created_by text NOT NULL DEFAULT '',
    active boolean NOT NULL DEFAULT true,
    created_at timestamptz(0) NOT NULL DEFAULT now(),
    updated_at timestamptz(0) NOT NULL DEFAULT now(),
    version bigint NOT NULL CHECK (version >= 0),
    exclude_generated boolean NOT NULL DEFAULT false,
    scip_producer text NOT NULL DEFAULT '',
    row_kind text NOT NULL DEFAULT '',
    git_proxy_identity text NOT NULL DEFAULT '',
    base_namespace text NOT NULL DEFAULT '',
    embed_exclude text[] NOT NULL DEFAULT '{}',
    forge text NOT NULL DEFAULT '',
    depends_on text[] NOT NULL DEFAULT '{}',
    scip_extra_producers text[] NOT NULL DEFAULT '{}',
    scip_ts_projects text[] NOT NULL DEFAULT '{}',
    include_contrib smallint NOT NULL DEFAULT 0 CHECK (include_contrib BETWEEN 0 AND 255),
    include_contrib_paths text[] NOT NULL DEFAULT '{}',
    ignore_file text,
    PRIMARY KEY (org, namespace)
) WITH (fillfactor = 90);
