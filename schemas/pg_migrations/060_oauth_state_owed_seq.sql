-- loom:online-index loom.oauth_state_owed_seq ON loom.oauth_state (seq) WHERE record_type = 'revocation_owed'
CREATE INDEX CONCURRENTLY oauth_state_owed_seq ON loom.oauth_state
USING btree (seq)
WHERE record_type = 'revocation_owed';
