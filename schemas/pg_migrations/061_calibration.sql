-- The similarity calibrations under the Postgres authority
-- (server/memory/store/pg_calibration.py): a namespace's thresholds and the cluster's, one
-- row each, replaced by a write of a higher or equal version, as a ReplacingMergeTree(version)
-- row is. Neither holds memory content: numbers and an embedding space's key.
CREATE TABLE IF NOT EXISTS loom.namespace_calibration (
    org text COLLATE "C" NOT NULL,
    namespace text COLLATE "C" NOT NULL,
    embedder_model text NOT NULL,
    similar_p10 real NOT NULL,
    similar_p25 real NOT NULL,
    similar_p50 real NOT NULL,
    similar_p75 real NOT NULL,
    distractor_p50 real NOT NULL,
    distractor_p90 real NOT NULL,
    noise_floor real NOT NULL,
    rerank_skip_above real NOT NULL,
    hyde_fallback_threshold real NOT NULL,
    query_rewrite_threshold real NOT NULL,
    abstain_threshold real NOT NULL,
    conflict_threshold real NOT NULL,
    duplicate_threshold real NOT NULL,
    rule_paraphrase_p10 real NOT NULL DEFAULT 0,
    rule_distractor_p90 real NOT NULL DEFAULT 0,
    instruction_close_threshold real NOT NULL DEFAULT 0,
    similar_pairs_n integer NOT NULL,
    distractor_pairs_n integer NOT NULL,
    calibrated_at timestamptz NOT NULL DEFAULT now(),
    version bigint NOT NULL,
    PRIMARY KEY (org, namespace)
);

-- One row per embedding space (`embedder_calibration.shared_key`), adopted by every process
-- of the deployment.
CREATE TABLE IF NOT EXISTS loom.embedder_calibration (
    embedder_model text COLLATE "C" NOT NULL PRIMARY KEY,
    thresholds_json text NOT NULL,
    calibration_hash text NOT NULL DEFAULT '',
    calibrated_by text NOT NULL DEFAULT '',
    calibrated_at timestamptz NOT NULL DEFAULT now(),
    version bigint NOT NULL
);
