-- Revocation delta reads under the Postgres authority (server/auth/revocation.py): every
-- revocation write takes the next value of the one `revocation_seq` row in its own
-- statement and stores it as its row's `seq` (a `revoked_tokens` row, or an owed revocation
-- of `oauth_state`). The counter row's lock is held to the write's commit, so seqs have no
-- gaps and commit in order: a read that sees seq n has seen every row at or below it, and
-- each process reads only the rows past the last seq it applied. The first write inserts
-- the row. A copied row keeps seq 0 and is read by every process's full read.
CREATE TABLE IF NOT EXISTS loom.revocation_seq (
    one boolean PRIMARY KEY DEFAULT true CHECK (one),
    seq bigint NOT NULL
);

-- A constant default: neither ALTER rewrites a row.
ALTER TABLE loom.revoked_tokens ADD COLUMN IF NOT EXISTS seq bigint NOT NULL DEFAULT 0;
ALTER TABLE loom.oauth_state ADD COLUMN IF NOT EXISTS seq bigint NOT NULL DEFAULT 0;
