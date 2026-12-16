-- loom:online-index loom.revoked_tokens_seq ON loom.revoked_tokens (seq)
CREATE INDEX CONCURRENTLY revoked_tokens_seq ON loom.revoked_tokens
USING btree (seq);
