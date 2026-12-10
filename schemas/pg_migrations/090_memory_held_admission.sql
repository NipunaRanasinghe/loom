-- The admission of held writes (docs/architecture/storage-authority.md#held-writes): a
-- worker leases one namespace's held writes at a time, the namespace whose write came due
-- first, commits each through the write path or records why not, and a sweep removes the
-- held writes an erasure covers and the verdicts past their retention.
--
-- The lease fences a worker that lost it: its commit checks `lease_token` and
-- `lease_until` on the held row it decides, under that row's lock. A token of 0 and a
-- NULL `lease_until`: never leased; a released lease ends when it is released.
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS lease_token bigint NOT NULL DEFAULT 0;
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS lease_until timestamptz;
-- Admissions that failed in a way no wait clears (not an outage, contention or a setting):
-- past LOOM_PG_HELD_ADMISSION_MAX_ATTEMPTS the write is refused, so one never holds back
-- its key's newer writes for good.
ALTER TABLE loom.memory_held_writes ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
-- The admission's queue across tenants: the writes by when each could next be leased,
-- when it was held or when its last lease ended.
CREATE INDEX IF NOT EXISTS memory_held_writes_queue ON loom.memory_held_writes
    ((coalesce(lease_until, held_at)), held_at, held_id)
    WHERE verdict = 'held';
-- One namespace's queue: a pass's batch.
CREATE INDEX IF NOT EXISTS memory_held_writes_namespace_due
    ON loom.memory_held_writes
    (org, namespace, (coalesce(lease_until, held_at)), held_at, held_id)
    WHERE verdict = 'held';
-- The verdicts the sweep removes once their retention has passed.
CREATE INDEX IF NOT EXISTS memory_held_writes_decided ON loom.memory_held_writes (verdict_at)
    WHERE verdict <> 'held';
-- When Postgres recorded an erasure's end, on its own clock: the admission and the sweep
-- compare a hold, which Postgres stamps, with the earlier of this and the end the saga's
-- replica stamps (`completed_at`, `abandoned_at`), so a replica clock running ahead reaches
-- no write held after the erasure ended. A trigger keeps it, so an end a build without the
-- column writes is stamped too; NULL while the erasure runs.
ALTER TABLE loom.erasure_ledger ADD COLUMN IF NOT EXISTS end_recorded_at timestamptz;
CREATE OR REPLACE FUNCTION loom.erasure_end_recorded() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF coalesce(NEW.completed_at, NEW.abandoned_at) IS NULL THEN
        NEW.end_recorded_at := NULL;
    ELSIF TG_OP = 'INSERT' THEN
        NEW.end_recorded_at := clock_timestamp();
    ELSIF NEW.completed_at IS DISTINCT FROM OLD.completed_at
        OR NEW.abandoned_at IS DISTINCT FROM OLD.abandoned_at THEN
        NEW.end_recorded_at := clock_timestamp();
    END IF;
    RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS erasure_end_recorded ON loom.erasure_ledger;
CREATE TRIGGER erasure_end_recorded BEFORE INSERT OR UPDATE OF completed_at, abandoned_at
    ON loom.erasure_ledger FOR EACH ROW EXECUTE FUNCTION loom.erasure_end_recorded();
-- An end recorded before this file ran is stamped with the time it runs, which comes before
-- any hold: only a build that has run it holds. The trigger does not fire, since no end
-- changes, and a second run finds no row.
UPDATE loom.erasure_ledger SET end_recorded_at = now()
WHERE end_recorded_at IS NULL AND coalesce(completed_at, abandoned_at) IS NOT NULL;
