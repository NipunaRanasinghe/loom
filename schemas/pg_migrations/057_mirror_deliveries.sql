-- What ClickHouse is owed of the security mirrors under the Postgres authority
-- (server/core/pg_mirrors.py): a ClickHouse table that Loom's statements admit or filter
-- rows through, whose head is a Postgres table. The transaction that changes a head row
-- inserts a delivery naming the row's table (`tbl`) and its key after the org (`row_key`);
-- the table's one sender claims due deliveries, sends the current head rows and deletes
-- the deliveries that landed. A delivery ClickHouse refused alone
-- `pg_delivery_max_attempts` times parks (`lease_until = 'infinity'`) and stays owed, so a
-- barriered read of its org and table keeps refusing until `loom deliveries release`.
-- `fenced_until` is the last moment a send that got no outcome, or the parked delivery's
-- last send, can still land. No content: an org, a table name, key values and a bounded
-- error text.
CREATE TABLE IF NOT EXISTS loom.mirror_deliveries (
    org text COLLATE "C" NOT NULL,
    seq bigint GENERATED ALWAYS AS IDENTITY,
    committed_at timestamptz NOT NULL DEFAULT now(),
    tbl text COLLATE "C" NOT NULL,
    row_key text[] COLLATE "C" NOT NULL,
    lease_token bigint NOT NULL DEFAULT 0,
    lease_until timestamptz NOT NULL DEFAULT now(),
    fenced_until timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error text NOT NULL DEFAULT '',
    PRIMARY KEY (org, seq),
    -- A parked delivery has no lease of its own: `fenced_until` is what a wait covers.
    CHECK (lease_until <> 'infinity' OR fenced_until IS NOT NULL)
) WITH (fillfactor = 90);
-- Each row is inserted, claimed and deleted within seconds: vacuumed by fixed counts.
ALTER TABLE loom.mirror_deliveries
    SET (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000,
         autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = 5000);
-- A sender's claim of its table's due deliveries.
CREATE INDEX IF NOT EXISTS mirror_deliveries_due ON loom.mirror_deliveries (tbl, lease_until)
WHERE lease_until <> 'infinity';
-- A barriered read's check of its orgs, and the orgs owing rows of given tables.
CREATE INDEX IF NOT EXISTS mirror_deliveries_owed
ON loom.mirror_deliveries (org, tbl, committed_at);
-- An undeclared read's check of every org.
CREATE INDEX IF NOT EXISTS mirror_deliveries_owed_cell
ON loom.mirror_deliveries (tbl, committed_at);
