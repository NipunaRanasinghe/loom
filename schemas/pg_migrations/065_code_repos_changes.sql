-- The repository registry's last change per org under the Postgres authority
-- (server/core/pg_code_repos.py): every write of loom.code_repos, and org deletion's batch
-- that deletes an org's rows, sets its org's change_seq in its own transaction, taken from
-- loom.code_repos_change_seq under one advisory lock held to the commit, so seqs commit in
-- order. A process reads the whole registry once, then only the orgs whose change_seq
-- passed its cursor (server/code/app/index/repo_registry.py). No content: an org and a
-- number. Org deletion keeps the rows, so a process that reads after it drops the org.
CREATE SEQUENCE IF NOT EXISTS loom.code_repos_change_seq;

CREATE TABLE IF NOT EXISTS loom.code_repos_changes (
    org text COLLATE "C" NOT NULL,
    change_seq bigint NOT NULL,
    PRIMARY KEY (org)
) WITH (fillfactor = 90);

CREATE INDEX IF NOT EXISTS code_repos_changes_by_seq ON loom.code_repos_changes (change_seq);
