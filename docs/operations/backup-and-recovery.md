# Backup and recovery

A Loom backup is a ClickHouse backup, plus the document bucket while any catalog row
names an object in it, and under the Postgres authority a backup of Postgres too.
ClickHouse holds the originals' catalog (`loom.document_blobs`, and on the default store
their bytes), the token signing keys (`loom.signing_keys`, in Postgres under the Postgres
authority) and the admin runtime overrides (`loom.runtime_overrides`). These sit outside
ClickHouse:

- `LOOM_JWT_SECRET`, the root secret. It seals the stored credentials and the signing
  keys, so a backup restored without it opens neither. Keep it with the env config.
- the code index's git mirrors under `var/code_repos`, a cache of the remotes recorded in
  ClickHouse. A host without a mirror clones it again.
- `LOOM_DOCUMENT_S3_BUCKET`, holding the bytes of the originals written while
  `LOOM_DOCUMENT_OBJECT_STORE=s3` (switching back keeps them there); ClickHouse keeps
  each object's location.

Loom Lite keeps all of it in one data directory: [Loom Lite](#loom-lite).

## Choosing a backup

| Method                                                                  | Covers                                                    | Consistent snapshot                                                | Use for                                                                                                      |
| ----------------------------------------------------------------------- | --------------------------------------------------------- | ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| ClickHouse Cloud backups                                                | every table of the service                                | yes (service-level)                                                | disaster recovery on Cloud                                                                                   |
| `BACKUP DATABASE loom TO Disk(...)` / `S3(...)`, or `clickhouse-backup` | every `loom.*` table                                      | yes, after [folding patch parts](#patch-parts-and-a-native-backup) | disaster recovery on self-managed OSS                                                                        |
| `BACKUP DATABASE loom_telemetry TO ...`                                 | the SLI rollup (`loom_telemetry.sli_minute`)              | yes                                                                | keeping SLO history past the 31 days a refold of the ledger recovers                                         |
| `dev/backup_loom.py` portable dump                                      | every Loom table (below)                                  | per table, not across tables                                       | moving a deployment, an org or a namespace (originals in a bucket: [below](#the-portable-dump)); cold copies |
| `namespace.snapshot`                                                    | one namespace's curated memory, types, grants, audit tail | one call                                                           | copying or freezing a namespace through the API                                                              |

## The portable dump

`dev/backup_loom.py` writes one `JSONEachRow` file per table, then a `manifest.json`
with the source database and, per table, the file, row count, byte size, SHA-256 and
`CREATE` statement (or the error that stopped it). Exit 1 means a table failed
(`complete: false`); exit 2 means bad arguments, no ClickHouse target, or an out-dir
that already holds a backup.

It dumps every MergeTree-family table of the database, read from `system.tables`. It
leaves out the migration runner's `_`-prefixed tables, `.inner` tables, the KeeperMap
leases (live coordination, not data) and views, which `loom migrate` creates. The
manifest's `backup_version` is 3. `--org` filters every table with an `org` column and
skips the tables without one (`idempotency`, `signing_keys`, ...), which hold every org's
rows.

`dev/restore_loom.py` verifies every file against the manifest (size, row count,
SHA-256), prints the plan, creates the target database and missing tables from the
recorded `CREATE` statements, then loads each file into a staging copy of its table and
attaches the staged parts to the table. An attach fires no materialized view, so a
restored row is not copied again into a table the backup also restores (`memory_versions`
would otherwise hold every version twice), and the views keep running for the writes of a
live database. Restore into a database `loom migrate` prepared (the views exist) or into a
scratch database (tables are created from the recorded DDL). A backup holding a coded
vector table (`Quantized(` in its recorded `CREATE`) is refused before anything is
written, `--dry-run` included, where the target's codec settings cannot be read or
`enable_quantized_codec` cannot be on; where it can, the table loses a general codec after
`Quantized` if `allow_suspicious_codecs` cannot be on
([gated settings](../architecture/clickhouse.md#gated-clickhouse-settings)). The insert runs with
`optimize_on_insert = 0`, so every dumped row lands, duplicates of a
`ReplacingMergeTree` key included, and the table collapses them at its own merges.
Each table prints `… attaching <table>` before its attach and `✓` after it: if a run
is cut off, its last line names the table it was in; check that table's count before a
rerun with `--into-nonempty`, which would append it again.

The manifest records each insert-fired materialized view's source and target table.
Because an attach fires no view, restore refuses a selection that holds one end of a view
without the other: `memory` without `memory_versions` (and, in ClickHouse-only,
`memory_code_link_queue`, whose view the Postgres authority drops once the code-link
worker's first pass has run) would leave `memory.history`, `memory.redact` and
`namespace.rollback` blind to the restored versions, and `code_term_freq` without
`code_chunks` would be filled again when the code is re-ingested. No view joins `documents`
and `document_blobs`, but restore refuses one without the other too: documents without their
originals answer 410 on every download, and originals without their documents are what the
originals sweep deletes. Both tools take `documents` before every other table, so with
`--into-live` and workers running, the sweep never sees a restored original row before the
document that names it (for the bucket's objects, see below). Select both ends, or pass
`--allow-view-split` when the target already holds the rows.
`dev/backup_loom.py --exclude t1,t2` leaves out tables a pass rebuilds, together with every
table a view fills from them (`code_chunks` takes `code_term_freq` and `code_doc_stats` with
it); `restore_loom.py --exclude` leaves tables of a backup out.

Document originals (`document_blobs`) are binary. The dump writes them as raw bytes and
sets `output_format_json_validate_utf8 = 0` itself, so a profile that validates UTF-8
cannot replace them; a binary original takes about 1.6 times its size in the dump.

A row written with `LOOM_DOCUMENT_OBJECT_STORE=s3` holds only the object's location, and
the bytes are in the bucket. Back the bucket up with its own versioning or replication,
and restore it, into the bucket of the same name (each row names it), after the
ClickHouse backup that names its objects, or with `LOOM_DOCUMENT_BLOB_GC_ENABLED=false`
until both are back: a restored object may keep its old modification time (it depends on
how it is restored), so the bucket walk would delete each one whose `document_blobs` row
has not landed yet.

A versioned bucket keeps every deleted object as a noncurrent version, and replication
does not replicate deletes by default, so erased and swept originals stay in the bucket
(or its replica) until a lifecycle rule (`NoncurrentVersionExpiration`, and expiry on the
replica) removes them. That rule's window is how long an erased original can still be
restored, as a ClickHouse backup's retention is for rows.

A dump carries no original's bytes for such rows, so it cannot move them: rows restored
into another deployment still name the source bucket, its erasure refuses them as outside
its bucket and prefix, the source's sweep deletes the objects once the source's rows are
gone, and a target pointed at the source's bucket and prefix would sweep every object of
the source that the target's catalog does not name. Move them by re-uploading the
documents into the target, or move the whole deployment with the source stopped.

The staging copy repeats its table's engine, except that a replicated engine in a
database that is not `Replicated` becomes its local form with the same parameters (a
copy would claim the table's Keeper path again); the attach then replicates the parts.
A replicated table the restore creates keeps its recorded Keeper path only in the
backup's own database, and only once nothing replicates on that path any more (it refuses
while live replicas remain). In another database it gets an independent one: the server's
`default_replica_path` under a fresh UUID, or the database's own in a Replicated database.
It refuses when the server lacks the macros that default needs.
Each run names its staging tables `_restore_<run id>_<table>` and prints the run id
first, and each drops only its own. Restores into one database (say, two orgs) run one
at a time: a run claims `default._loom_restore_lock_<db>` (waiting up to five minutes
for another run's claim), looks at the target again, and applies the refusals below to
what the previous run left, so a second restore of the same scope refuses instead of
attaching rows that fold into the first's. The claim is a table in `default`, so on a
self-managed cluster it only orders runs through the same server: point every restore
at one. A run that crashed leaves its staging tables and its claim behind;
`restore_loom.py --database <db> --drop-staging <run id>` drops them, once no process of
that run is left.
Nothing is written before the insert step; `--dry-run` stops after the
plan. It refuses:

- the live database (`loom`, or the database the server config names) without
  `--into-live`;
- a table that already holds rows in the backup's scope without `--into-nonempty`. Inserts
  append, so the plain MergeTree tables (`audit_log`, `agent_events`) would hold every row
  twice.

Both tools resolve their ClickHouse target like the server (`LOOM_CH_*` from the
environment or `.env`, each overridable by `--host`, `--port`, `--user`, `--database`,
`--secure`), refuse to run when no host is named, and read the password from
`LOOM_CH_PASSWORD` only.

```bash
python dev/backup_loom.py --out-dir ./backups/$(date +%F) [--org acme] [--tables memory,namespaces]
python dev/restore_loom.py --in-dir ./backups/<date> --database loom_restore --dry-run
python dev/restore_loom.py --in-dir ./backups/<date> --database loom_restore --skip-idempotency
python dev/restore_loom.py --in-dir ./backups/<date> --into-live \
  --tables memory,memory_versions,memory_code_link_queue   # one end of a view needs the other (the queue pair: ClickHouse-only)
./scripts/ops/backup_drill.sh [--full-restore] [--postgres]   # round trip into scratch databases
```

`scripts/ops/backup_drill.sh`, which needs bash 5 or later and `jq`, dumps the live
database to a temporary directory and checks the manifest against a row-count snapshot.
With `--full-restore` it restores into a scratch database `<db>_drill`, compares every
table's row count, and drops the scratch database on exit. A table that collapses rows of
one key (`ReplacingMergeTree`, `AggregatingMergeTree`, ...) may merge in the scratch
database right after its attach; fewer rows there is a warning once a merge has run, and
a failure otherwise. It only reads the live database. Run the drill on a schedule.

The dump is per table, not a snapshot across tables. Use it to move data between
clusters, not for disaster recovery.

With `--postgres` the drill also times a dump and restore of a cell's Postgres. It runs
against a restored copy or point-in-time clone of that Postgres named by
`LOOM_PG_DRILL_DSN`, never the serving database: a dump holds a lock on every table and one
snapshot until it ends, which fails a rollout's migrations and holds back vacuum. In one
repeatable-read snapshot it counts every table of schema `loom`, dumps that snapshot with
`pg_dump --schema=loom`, restores it with the cell's tenancy marker into `<dbname>_drill` on
the copy's server (the logical restore of [restoring one store](#restoring-one-store)),
compares every count and drops the scratch database on exit. It refuses a
`LOOM_PG_DRILL_DSN` with the host, port and database of `LOOM_PG_DSN` (of any of its hosts),
and a database another session is connected to. Its role needs `CREATEDB`, the privileges of
`pg_read_all_stats` (`GRANT pg_read_all_stats TO <role>`, or `pg_monitor`), without which
other roles' sessions are hidden from it, and read access to schema `loom`, its sequences
included, which `pg_dump` reads:

```sql
GRANT USAGE ON SCHEMA loom TO <role>;
GRANT SELECT ON ALL TABLES IN SCHEMA loom TO <role>;
GRANT SELECT ON ALL SEQUENCES IN SCHEMA loom TO <role>;
```

`psql`, `pg_dump` and `pg_restore` at least as new as the server must be on `PATH`;
`PG_JOBS` sets their parallel jobs (default 4). The ClickHouse dump is removed before
`pg_dump` starts, so the temporary directory (`TMPDIR`) needs room for the larger of the
two dumps, not both. The drill ends with one line per stage giving its time.

## Connected-account authority after a restore

Stop every server and worker before restoring a deployment. Under the Postgres authority,
`loom reconcile --apply` clears restored connection authority before publishing held
documents, for either restored store; a cleanup failure leaves publication held. Its
live override does not skip the connected-account offline check.

For a ClickHouse-only deployment, record the removals to issue again while the current
store still serves, before the stop above, as [step 1 of restoring Lite](#restoring-lite)
does. Then restore the configured stores and run the following (Loom Lite runs it as
`loom lite --restore-cleanup`, [below](#loom-lite)):

```bash
loom restore-cleanup
loom restore-cleanup --apply
```

Use the deployment's normal configuration. This maintenance entry accepts no arbitrary
host or database remapping: a generic loader's scratch restore must not clear another
deployment's accounts. Dry run validates the bounded history inventory without changing
it. Apply fences historical connection keys, queues owned source ids, clears credentials
and verifies deletion of historical account and source rows. Failure refuses completion;
keep the deployment stopped and rerun after resolving the cause. Owners establish their
connections again. Remote revocation is bounded and best effort after all local cleanup.

Both commands run a worker-source step before this cleanup. A source assigned to a
worker subject names no owner, so no owner's deletion can have removed it: no restore
check counts it, and it is left as restored. Every other source worker row is verified
against the store the restore did not touch
([document sources](../architecture/document-sources.md)):

- `loom reconcile --restored clickhouse` reads, for each registration in the restored
  registry, whether Postgres holds its worker account. An account row stays, active or
  revoked, until an erasure deletes it, so a registration whose account Postgres does not
  hold is ended for good: its copies are queued for retirement and every version of its
  registry rows is deleted, in the cleanup step, before any erasure runs again and before
  publication. A registration whose account exists is kept untouched. A row left after
  the delete fails the step with publication held, and a rerun finishes it.
- `loom reconcile --restored postgres` neither reads nor changes the registry. For each
  owner the identity provider deleted over SCIM who holds a worker account, an enrollment
  challenge or a reader link in the restored copy, it deletes those rows again by the
  rule the deletion ran under: an outright revocation deletes every row, a cutoff the
  rows written before it. An owner who was only deactivated, and one with no revocation,
  keeps every row. No worker is asked to delete a token.
- `loom restore-cleanup` has no second store, so it refuses, dry run included, a
  deployment that holds a worker row naming an owner, and no rerun clears it. Under the
  Postgres authority run `loom reconcile`.

The dry run prints `worker sources whose owner's account is gone, to remove: <n> in <m>
namespaces`, or after a Postgres restore `worker rows of deleted owners, to delete again:
<n> owners`; `--apply` prints one line for each namespace it cleared and the total, or
the rows it deleted. The lines hold counts, organizations and namespaces, never an owner,
a source name or a connection.

After a ClickHouse restore the reconcile refuses, before it holds anything and in its dry
run too, when a worker row that is no assignment names no owner, or a connection id that
is not the id of a worker account as a registration writes it; the refusal gives the
count, and no rerun clears it, since no account can vouch for such a row. It refuses the
same way when the worker rows or the accounts cannot be read, which a rerun clears once
the store answers, and when the registry names more accounts than
`LOOM_KNOWLEDGE_CONNECTED_REGISTRY_SCAN_LIMIT` reads, which a higher limit clears. After a
Postgres restore it refuses when the worker tables, the directory or the revocations
cannot be read, and when more owners hold a worker row than that limit reads.

A registration the reconcile removes may be one its owner made after their cutoff on an
account the deletion removed, or one whose account was linked after the point of an
earlier Postgres restore: either way the account is gone, the copies are retired, and the
owner registers again on a new account. Two cases are left to what follows the
reconcile. An account its owner disconnected while the deletion ran is kept by that
deletion, so after a ClickHouse restore its registration is kept too, unserved, until the
identity provider sends its delete again. After a Postgres restore a person the provider
deleted after the point and provisioned again before the reconcile keeps the worker rows
of the restored copy, whose accounts answer `reconnect` because their tokens are deleted
at the worker.

No step completes or undoes a person's account link whose row Postgres holds in flight,
restored or not: its row counts as an account row, so after a ClickHouse restore it is an
account Postgres holds, after a Postgres restore a deleted owner's is deleted again with
the owner's other rows, and any other is left for the `worker_account_link_sweep` worker,
which undoes a link past its deadline once the workers run
([worker account stores](../architecture/mcp-source-worker-boundary.md#worker-account-stores)).

After a Postgres restore the reconcile cannot tell a deletion a worker never confirmed
from a finished one. When the provider's delete was still failing on an unreachable
worker at the restore, the reconcile deletes that owner's account rows, the only record
of where the worker holds the token, and the provider's retry then asks no worker. The
token record is then one no account in Loom names: delete it in the worker's mount
([source worker](../../source_worker/README.md#a-persons-own-authorization)).

This step does not certify erasure of every mirror document, chunk, head or original.
The [mirror restore procedure](../architecture/document-sources.md#rolling-upgrades)
remains required before serving mirrored content.

`loom restore-cleanup` ends restored connections and crawl sources. A `memory.delete`
or `memory.clear` made after the backup is not in the copy: the value is served again
and its refusal is absent. A `blacklist.add`, an erasure or a `grants.revoke` made
after the backup is absent from the copy too. After the cleanup, start the server with its
workers off (`LOOM_BACKGROUND_WORKERS=off`), on an address no client is configured for,
and issue each recorded removal again as [step 4 of restoring Lite](#restoring-lite)
does: the same delete, an `erasure.request` with the same scope, a `blacklist.add` with
the same pattern, a `grants.revoke`. With the workers off, none acts on a restored row
before that removal is issued. Stop the process and start the deployment as usual once
they are issued.

Token revocations and bots live in ClickHouse under either authority, and signing keys under
ClickHouse-only (in Postgres under the Postgres authority), so a restore of the store that
holds one loses those written after the backup: a revoked token, a disabled or replaced bot
and a retired key work again, and so do the tokens a subject cutoff (an SSO adopt, an admin
revoke, an org admin removal) or a SCIM deactivation ended. With sign-in on, once every
process has stopped and before the restore, record them with the deployment's configuration
as [step 2 of restoring Lite](#restoring-lite) does: `loom revoke-token --list --json` and
`loom bot list` before a ClickHouse restore, and `loom signing-key list` before a restore of
the store that holds the signing keys (under the Postgres authority a Postgres restore, a
point-in-time restore included). After the restore, before the deployment serves, issue each
again by its `kind`, as steps 3 and 4 there do: `loom revoke-token`, `loom bot disable` or
the bot's last `loom bot create`, and `loom signing-key retire` from the command line, then
each other cutoff, SCIM deactivation and org admin removal through the server started with
its workers off on an address no client is configured for, as above.

## Verifying the audit log after a restore

`python dev/verify_audit_chain.py [--org X] [--ts-since YYYY-MM-DD] [--json]` recomputes
every `audit_log` row's content hash and exits 1 on a mismatch, 2 when it could not
verify (bad arguments, no target, a failed query), 0 otherwise (zero rows is a pass). A
mismatch report names the row by partition, timestamp and request id, never its actor,
subject or namespace. The `audit_verifier` worker runs the same per-row check on a
schedule. The check is per-row tamper detection, not a hash chain over rows; the hourly
checkpoints are chained separately ([audit](../features/observability/audit.md)).

## Undoing changes inside a namespace

These operations undo a bad write, a misbehaving agent or a wrong import without a
ClickHouse restore. Each is scoped to one namespace. `namespace.snapshot`,
`namespace.restore` and `namespace.rollback` are not on the MCP `all` listing; call them
by name or over HTTP, or use **Repairs** on the [dashboard](../features/dashboard.md)'s
Health page (`/admin/health?tab=repairs`), where a namespace admin downloads a snapshot,
restores one and rolls back.

| Operation            | Role                                                   | Does                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| -------------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory.restore`     | `WRITER`                                               | reverses one automatic tombstone when no refusal exists                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `namespace.snapshot` | `ADMIN`                                                | freezes a namespace's memories, types, grants and an audit tail (`include_audit_tail_n`, default 1000) as a JSON payload; `include_embeddings=false` (the default) lets the target re-embed under its own model                                                                                                                                                                                                                                                                                             |
| `namespace.restore`  | `VIEWER` on a fresh target, `ADMIN` on an existing one | writes a snapshot payload into `target_namespace` (optionally `rebind_agent`); idempotent by `snapshot_id`. Rows keep `version`, `content_sha256` and the attestation columns, so `verified_by` stays; a payload value its column cannot hold (a memory id that is not a UUID) is refused with 422, and so is a memory value nested more than 100 arrays and objects deep, which `memory.set` refuses too: that 422 names the memory. A collection is refused: its snapshot restores into a plain namespace |
| `namespace.rollback` | `ADMIN`                                                | returns every memory head (or `memory_keys`) to the version it had at `as_of`: reinstates the older version as the new head, tombstones keys created after it. Dry run by default (`dry_run=false` applies); at most `max_keys` per call (`truncated` says when to call again)                                                                                                                                                                                                                              |

Under the Postgres authority a restore leaves out a memory an erasure removed from the
target while its [deletion evidence](../architecture/storage-authority.md) is kept, and
counts it in `counts.erased_skipped`. The evidence covers only the namespaces the
erasure removed the memory from, so a snapshot from before an erasure restored
elsewhere brings the erased memories back: re-run the same erasure (its scope) after
such a restore.

`namespace.rollback` and `memory.history` read `loom.memory_versions`, the mirror of
every insert into `loom.memory` (merges drop superseded versions from `loom.memory`
itself). The mirror keeps every version unless a
[memory retention window](../features/memory/retention-and-erasure.md#configured-retention)
is in force, which removes a key's versions one window after the key's first write.
Rollback:

- refuses an `as_of` older than the namespace's retained history or in the future;
- refuses an `as_of` before the start of the retention window in force, and names the
  earliest instant it accepts;
- leaves a key the retention window has passed
  ([the plan under a window](../features/memory/history-and-provenance.md#rolling-a-namespace-back-namespacerollback));
- skips hard-deleted keys (`skipped_no_head`);
- leaves the embedding worker to re-embed the reinstated heads.

```bash
AS_OF=$(date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)   # GNU date; the instant before the bad writes
curl -s -XPOST http://localhost:7777/v1/namespace.rollback -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"org":"acme","namespace":"support","as_of":"'"$AS_OF"'"}' | jq '{dry_run, reinstate, remove, truncated}'
```

## Under the Postgres authority

With `LOOM_STORAGE_AUTHORITY=postgres`, live memory, its revision journal, the
knowledge heads, the ingestion jobs and the dataset catalog are in Postgres ([storage authority](../architecture/storage-authority.md)),
and a deployment has two stores to back up: Postgres and ClickHouse.

| Store      | Holds alone                                                                                                                                                                                                   | RPO                                                                                                                                                                                                                                                                                                                                                                                                  | Backed up by                                                   |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------- |
| Postgres   | every memory head and revision, knowledge heads, ingestion jobs, the dataset catalog, idempotency answers                                                                                                     | 0 for acknowledged writes across a failover to the synchronous standby; a point-in-time restore loses what followed its point                                                                                                                                                                                                                                                                        | the HA manager's or the service's base backups and WAL archive |
| ClickHouse | search documents and vectors, the chunks of knowledge documents and of long memory values, history past what Postgres keeps, analytics, traces, audit rows, the marks of document sections whose code changed | the time since its last backup, for what only it holds; memory revisions and knowledge documents Postgres holds are published again, but not their chunks nor their datasets' rows: `loom reconcile` names each knowledge source to re-chunk, or past 20 its namespace (`loom rechunk`), and each source to ingest again, and a long memory value is searchable by its excerpt until it is set again | the methods above                                              |

The recovery time of a restore is the store's own restore time plus `loom reconcile`,
which runs again what the restored store lost of the other's record. For Postgres, the
store's restore time is what the chosen restore takes on the cell's size: the drill's
`postgres restore:` line on a copy of the cell for a logical restore, and the service's
time from the request until the new instance accepts connections for a managed
point-in-time restore. The total adds every step of
[restoring one store](#restoring-one-store), `loom migrate`, `loom cell restore` and
`loom reconcile` included. `loom reconcile` ends with `step times:`, a line for each step it
ran with its seconds and, where it counts them, the rows it handled. With `--json` it prints
them as one JSON object on stdout, each step with its start and end too, and the report on
stderr; a step that fails still prints the times of the steps before it.

### Patch parts and a native backup

The retention restamp writes a retention change onto older rows as a lightweight `UPDATE`
([retention stamps](../architecture/clickhouse.md#retention-stamps)), which leaves a patch
part beside the parts it changes until a merge or a mutation folds it in. `BACKUP`, and the
tools built on `ALTER TABLE … FREEZE` such as `clickhouse-backup`, copy no patch part
([ClickHouse issue 136109](https://github.com/ClickHouse/ClickHouse/issues/136109)). A
table restored from such a backup answers the stamps from before the restamp, while the
restored `loom.retention_restamps` records the restamp as done. The worker does not send it
again, and the table's TTL reads the old stamps, so rows leave early where retention was
lengthened and late where it was shortened. The worker folds a table's patch parts when
the next restamp would take them past half of `max_uncompressed_bytes_in_patches`, or once
they are `LOOM_RETENTION_PATCH_FOLD_AGE_S` old, so a stamp can live in a patch part alone
for that long. A ClickHouse-only deployment runs no restamp and writes no patch part.

Before a native backup, run the steps below. In each statement, `loom` is your
`LOOM_CH_DATABASE`: the `loom.` prefix, the `'loom'` string and the cluster name. Where
the database has another name, steps 2 and 6 left with `'loom'` list nothing and raise no
error.

1. Note the ClickHouse server's time: `SELECT now()`.
2. List the tables that hold a patch part:

   ```sql
   SELECT table FROM system.parts
   WHERE database = 'loom' AND active AND startsWith(name, 'patch-')
   GROUP BY table
   ```

3. Fold the patches of each table into its parts, a mutation of every part a patch
   changes. With `mutations_sync = 2` the statement returns once every replica has applied
   it:

   ```sql
   ALTER TABLE loom.<table> APPLY PATCHES SETTINGS mutations_sync = 2
   ```

4. Check each table: run this once with `apply_patch_parts = 0`, which reads the parts
   without their patches, and once with `apply_patch_parts = 1`. A part in both lists has
   the same sum in both; one whose sums differ still has an unfolded patch, so fold that
   table again (step 3) and check it again. A part written or merged between the two reads
   is in one list only. A patch part stays active for a while after its fold, so the count
   of patch parts is no check.

   ```sql
   SELECT _part, sum(cityHash64(retention_days, org_retention_days, warm_days))
   FROM loom.<table>
   GROUP BY _part ORDER BY _part
   SETTINGS apply_patch_parts = 0
   ```

5. Take the backup.
6. Run `SYSTEM FLUSH LOGS`, then list the patch parts written since step 1. Each row is a
   patch part that a restamp wrote during these steps, and the backup may lack it: delete
   that backup and start again from step 1. `system.part_log` keeps the row of a patch
   part that a merge has applied during the backup, which `system.parts` no longer lists
   once the server removes that part.

   ```sql
   SELECT table, part_name FROM system.part_log
   WHERE database = 'loom' AND event_type = 'NewPart' AND startsWith(part_name, 'patch-')
     AND event_time >= '<the time from step 1>'
   ```

With `LOOM_CH_REPLICATED_MERGETREE=true`, two steps read every replica. The cluster and
the grants on `system.parts` are the ones [replicated MergeTree
tables](deployment.md#replicated-mergetree-tables) set up.

A server lists only the parts it holds, and a patch part reaches the other replicas only
when they fetch it, so step 2 reads `clusterAllReplicas('loom', system.parts)` in place of
`system.parts`.

Only the replica that wrote a patch part logs its `NewPart` row, and `BACKUP … ON CLUSTER`
can copy a table's parts from any replica, so step 6 runs `SYSTEM FLUSH LOGS ON CLUSTER
'loom'` and reads every replica's `system.part_log`. That replica stamps `event_time` by
its own clock, which can run behind the clock of the server that answered step 1, so
step 6 compares it with step 1's time less 5 seconds, the clock difference between
replicas that Loom's retention workers allow for. This needs `SELECT` on `system.part_log`
and the `SYSTEM FLUSH LOGS` privilege on every replica:

```sql
SELECT table, part_name FROM clusterAllReplicas('loom', system.part_log)
WHERE database = 'loom' AND event_type = 'NewPart' AND startsWith(part_name, 'patch-')
  AND event_time >= toDateTime('<the time from step 1>') - INTERVAL 5 SECOND
```

The [portable dump](#the-portable-dump) reads every table through `SELECT`, which applies
the patch parts, and needs no fold.

### Compiler-tier upload parts

Under the Postgres authority with `LOOM_DOCUMENT_OBJECT_STORE=s3`, the parts of a
compiler-tier upload (`code.scip_ingest`) are objects in the document bucket under
`<LOOM_DOCUMENT_S3_PREFIX>-scip/`, beside the originals' prefix and outside it. Give that
prefix a lifecycle rule that expires an object 7 days after it is written, as
`code_scip_parts`' TTL drops a part kept in ClickHouse. Loom deletes a part with its batch
30 days after the batch's upload, and when an erasure or an org deletion reaches it. A put
that lands later than its upload's lease's end plus the insert bound, which an erasure
waits out, deletes its own object. Only the rule removes an object when the process stops
before that delete, the bucket refuses it (logged at ERROR with the key), or the bucket
fails the retention sweep's delete after the sweep has deleted the batch; without the rule
such an object stays. A backup need not keep the parts: a batch whose part is gone fails at
its apply, naming the part, and its producer uploads it again.

Each upload records the bucket and prefix it placed its parts under, and its apply and
retention go there. A change of `LOOM_DOCUMENT_S3_BUCKET` or `LOOM_DOCUMENT_S3_PREFIX`
while uploads keep parts under the old ones fails the erasure of their namespaces, as an
original under the old ones does, until the uploads pass their 30 days or the settings
are set back.

### Restoring one store

Under the Postgres authority, choose a ClickHouse backup as
[the Postgres journal and a ClickHouse restore](#the-postgres-journal-and-a-clickhouse-restore)
says; then:

1. Stop every server and worker of the deployment. With sign-in on, record the revocations,
   bots and signing keys the restored store loses
   ([after a restore](#connected-account-authority-after-a-restore)): under the Postgres
   authority a Postgres restore loses the signing keys' retirements.
2. Restore the store from its backup, and note the backup's time from the backup's own
   metadata (for ClickHouse, the start of `BACKUP`; for Postgres, the recovery target).
   A native ClickHouse backup taken without the steps in
   [patch parts and a native backup](#patch-parts-and-a-native-backup) restores the
   retention stamps from before each restamp whose patch parts it lacks, and neither
   `loom reconcile` nor the restamp worker writes them again.
3. Run `loom migrate` with the build step 5 starts: a store restored to a point before a
   migration lacks it, and `loom reconcile` reads the tables that build's migrations
   create. For a cell, run it with the cell's configuration, run `loom router migrate`
   with the router's, close the cell to new orgs with
   `loom cell limit --cell <cell> --closed` if it is open, then run
   `loom cell restore --cell <cell>` with its configuration and the router operator
   credential, keeping every process stopped. It repairs cell metadata and pending cell
   Postgres schema before reconciliation
   ([cell restore](../architecture/cells.md#restoring-a-cell)). A backup taken while a
   model change was pending restores that change, and `loom migrate` on a later build
   then refuses: restore with the build the backup was taken on, settle the change in
   Admin › Models once the restore is done, then upgrade. A failed one that stopped
   before publication can instead be discarded by
   `loom migrate --discard-failed-model-change`.
4. Run `loom reconcile --restored clickhouse --point <time>` (or `--restored postgres`),
   which prints what it would run again; then the same with `--apply`. After a Postgres
   restore, `--apply` first empties `loom.leases`, since no process holds a lease across the
   restore, and moves its token sequence above every token drawn before it
   ([leases](../architecture/storage-layout.md#leases)). It then sets the knowledge mirror
   latch again while ClickHouse holds a live mirror, since the restore may have taken back
   a latch set after its point
   ([the session rule](../architecture/document-sources.md#the-latch-under-the-postgres-authority)).
5. With sign-in on, issue again what step 1 recorded, as
   [after a restore](#connected-account-authority-after-a-restore) says. Start the
   deployment. For a cell step 3 closed, reopen it with
   `loom cell limit --cell <cell> --open` with the router operator credential, after attach
   for a cell that is still attaching
   ([when to reopen](../architecture/cells.md#restoring-a-cell)).
6. After a ClickHouse restore, run each `loom rechunk` the reconcile printed, and upload and
   ingest again each source it names under "to ingest again": a knowledge document's chunks
   and a dataset's rows live in ClickHouse alone.

A [cell](../architecture/cells.md)'s Postgres carries org triggers that refuse a row for an
org the cell holds no tenancy row for, and a `loom.tenancy` guard that refuses a tenancy
row, from a session that does not mark itself. A logical restore into a cell is such a
session: with every process of the cell stopped, run it as one command with the marker,
`PGOPTIONS='-c loom.tenancy_checked=on' pg_restore ...`, then run `loom cell restore` while
it stays stopped. That command applies pending Postgres schema and verifies the triggers
before reconciliation and startup. A data-only `pg_restore --disable-triggers` into an
existing schema ends by enabling every trigger as an origin trigger, which leaves
`loom.cell_first`'s two triggers off under `session_replication_role = replica`;
`loom cell restore` sets them back to `ALWAYS`, and `loom doctor` names them until it does.

On the Helm chart ([Kubernetes](kubernetes.md)), with release `loom`:

1. Stop it: `kubectl scale deploy/loom --replicas=0`, and with `workers.enabled`
   `kubectl scale statefulset/loom-workers --replicas=0`, which deletes the workers' claims
   (they clone their mirrors again after the restore); suspend the analytics export, if it
   is on: `kubectl patch cronjob loom-analytics-export -p '{"spec":{"suspend":true}}'`.
2. A managed service restores into a new service: point the release at it with
   `helm upgrade ... --set replicaCount=0 --set workers.replicaCount=0 --set autoscaling.enabled=false`
   (and the new `clickhouse.host` or `postgres.host`), so no pod starts. The point is the
   start time the service lists for the backup, or the Postgres recovery target.
3. The Job below runs the release's image. Run the reconcile in a Job made from the web
   pod's own spec, so it has the release's environment, Secret and Postgres CA, its own
   component label (the NetworkPolicy selects it, the Service does not), and no probes.
   First run `loom migrate` in the same kind of Job, since the chart migrates only as a pod
   boots: a store restored to a point before a migration lacks it, and the reconcile reads
   the tables the image's migrations create. For a cell, also run `loom router migrate`
   where the router runs, with its configuration, then
   `loom cell limit --cell <cell> --closed` if the cell is open, and `loom cell restore`,
   each in the same kind of Job with the router operator credential
   (`LOOM_ROUTER_OPERATOR_TOKEN`) added from a Secret, while every process stays stopped:

   ```bash
   kubectl get deploy/loom -o json | jq '{apiVersion: "batch/v1", kind: "Job",
     metadata: {name: "loom-cell-restore"}, spec: {backoffLimit: 0, template: {
     metadata: {labels: (.spec.selector.matchLabels
       | .["app.kubernetes.io/component"] = "reconcile")},
     spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
       | del(.livenessProbe, .readinessProbe, .startupProbe)
       | .env += [{name: "LOOM_ROUTER_OPERATOR_TOKEN", valueFrom: {secretKeyRef:
           {name: "<operator-secret>", key: "<key>"}}}]
       | .command = ["loom", "cell", "restore", "--cell", "<cell>"]])}}}' \
     | kubectl apply -f -
   kubectl logs -f --pod-running-timeout=10m job/loom-cell-restore
   kubectl wait --for=condition=complete --timeout=10s job/loom-cell-restore
   ```

   Follow and rerun it as the reconcile Job's notes below describe. Then run the reconcile:

   ```bash
   kubectl get deploy/loom -o json | jq '{apiVersion: "batch/v1", kind: "Job",
     metadata: {name: "loom-reconcile"}, spec: {backoffLimit: 0, template: {
     metadata: {labels: (.spec.selector.matchLabels
       | .["app.kubernetes.io/component"] = "reconcile")},
     spec: (.spec.template.spec | .restartPolicy = "Never" | .containers |= [.[0]
       | del(.livenessProbe, .readinessProbe, .startupProbe)
       | .command = ["loom", "reconcile", "--restored", "clickhouse", "--point", "<time>"]])}}}' \
     | kubectl apply -f -
   kubectl logs -f --pod-running-timeout=10m job/loom-reconcile
   kubectl wait --for=condition=complete --timeout=10s job/loom-reconcile
   ```

   Use `"postgres"` after a Postgres restore. A `wait` that fails while the Job is still
   active (`kubectl get job loom-reconcile -o jsonpath='{.status.active}'` reads `1`; a
   dropped log stream ends `logs -f` early) means it is still running: follow its logs
   again. A Job that failed (`.status.failed` reads `1`) exited non-zero: read its
   output, delete the Job, and run it again. After a clean dry run, run it with
   `"--apply"` appended.

4. Start it again: `helm upgrade` with the release's values file, carrying step 2's new host
   and without step 2's three `--set` overrides, and resume the analytics export. Run each
   `loom rechunk` the reconcile printed with `kubectl exec deploy/loom -- loom rechunk ...`,
   and upload and ingest again each source it names under "to ingest again". For a cell
   step 3 closed, reopen it with `loom cell limit --cell <cell> --open`, after attach for a
   cell that is still attaching
   ([when to reopen](../architecture/cells.md#restoring-a-cell)).

`loom reconcile --apply`:

- runs again every erasure the other store records as completed after the point (from
  the point's whole second, as the ledgers keep whole seconds), with no census (the
  other store holds what the user wrote after the erasure), and without the steps the
  restored copy shows ran before the point: the steps of the last ClickHouse checkpoint
  written before the point (a `BACKUP` copies its tables one after another from its
  start, so only those deletes are in every table it copied; a row merged away leaves
  every step to run) less those its census reopened, or the Postgres steps the ledger
  row records in the transaction each committed in (a step a process of the previous
  build ran is not recorded, and runs again), which run again would delete what the user
  wrote after them. Its restored ledger row reads completed once every step ran; until
  then, after a ClickHouse restore, it reads `failed` with "replay after a restore
  pending", a row neither the recovery worker nor `loom erasure-re-verify --resume`
  runs. One whose restored row read completed before the point, or that an earlier run
  completed, is not run again. Its replay answers' step drops the org's whole replay
  cache in both stores, as any erasure does. An erasure with no terminal state is left
  to the recovery worker, its checkpoint written again with the steps the restore undid
  reopened; after a ClickHouse restore, one whose restored row shows it completed or
  abandoned has its Postgres ledger row marked so instead. The resumed saga runs as any
  does, its census included, which counts what the user wrote in its scope since; so
  does one that completed after the point while its Postgres ledger row missed the
  completion, an edge the recovery pass closes at its first pass ten minutes after the
  request, or after the completion if that is later. An abandoned one is never run
  (`loom erasure-re-verify` owns it). A session erasure runs again after a ClickHouse
  restore, which holds the session's turns, and after a Postgres restore runs its
  extraction jobs step and its thread and message head steps (`pg_cell_jobs.delete`,
  `pg_threads.delete`, `pg_conversation_states.delete`) alone; `loom erasure-re-verify`
  counts a failed one by its session, and `--resume` runs it again;
- after a ClickHouse restore: first holds, as deliveries that are not yet due, every
  knowledge head committed after the point (less a writer's lease and an insert's bound, the
  margin a write drawn before the point may still commit after it) and every knowledge head
  ClickHouse holds at an older version; then runs the erasures, skipping their Postgres
  steps (they hold, and running them again would delete what the user wrote after the
  erasure); republishes the memory revisions ClickHouse may lack, in bulk
  ([republication](#republication)), and publishes the held knowledge deliveries; then runs
  again every redaction Postgres records after the point, which scrubs what ClickHouse
  restored and the cached answers and precedents quoting it;
- after a ClickHouse restore, in the cleanup step: removes again each source worker
  registration whose account Postgres does not hold
  ([above](#connected-account-authority-after-a-restore));
- after a Postgres restore with a document bucket, first, before the lease rows are
  emptied (step `originals`): relinks each catalog row that places its original's bytes in
  ClickHouse while ClickHouse holds none, the sweep having freed them after a move to the
  bucket the restore lost, to the object under its original's prefix, unless a write
  restamped the row since; and refuses, changing nothing, while the restored Postgres has not passed the
  first boot's `heads_copied:document_catalog` step and the bucket holds an object of an
  original no `loom.document_blobs` row holds, which the next boot would not copy and the
  bucket walk would then delete: restore a Postgres backup taken after that boot. The dry
  run counts both;
- after a Postgres restore, then (step `source_states`, right after the lease rows are
  emptied): runs the copy of the document sources' sync states from ClickHouse, which reads
  only its record when the restored Postgres holds its end, and after a restore to a point
  before the copy ended copies the frozen ClickHouse rows again; nothing reads or erases a
  sync state before it has ended;
- after a Postgres restore, in the cleanup step: deletes again the worker accounts,
  enrollment challenges and reader links of each owner the identity provider deleted;
- after a Postgres restore, after the cleanup step (step `source_requests`): records a
  full sync request, under each source's lock, for every active native or assigned
  source whose registry row, exclusion list or ClickHouse sync row was written after the
  point (less the same margin): an update's new items or an exclusion's removal survive in
  ClickHouse while the full request recorded with them was lost, so its documents' older
  files would otherwise wait for the next full listing. A request that already waits is
  kept. The dry run prints the count;
- after a Postgres restore, before any erasure runs again: copies back into Postgres the
  refusal rows the captures of each erasure it lists recorded, and of each abandoned since
  the point or left pending by a replay, from ClickHouse's `loom.memory_refusals`, where
  each capture page writes them. It reads every row of the erasure's scope, whatever its
  time, and keeps a row Postgres holds. A capture run again reads only what ClickHouse still
  holds, so without these rows the value of a memory written after the point and then erased
  could be written again. If the copy fails, nothing else runs, and the reconcile exits 1. A
  ClickHouse restore loses the twin rows written after its point, and nothing writes them
  again: a memory written and erased after that point keeps its refusals in Postgres alone,
  which a later Postgres restore to a point between the write and the erasure loses
  ([rolling-upgrade rule 265](../architecture/rolling-upgrades.md#the-rules));
- after a Postgres restore: runs the erasures' Postgres steps and the replay answers'
  on the restored copy, and every redaction ClickHouse records after the point; a
  redacted version that is the copy's live head again (the write that replaced it was
  lost) is scrubbed in place. What was written after the point is lost, as with any
  point-in-time restore; ClickHouse still holds copies of it. Search serves none under a
  key Postgres no longer holds; under a key it still holds, a hit and `memory.history`
  can show the lost rewrite
  ([storage authority](../architecture/storage-authority.md#erasure));
- after a restore of either store, once the erasures ran: resets every document vector index
  with the reason `restore`, in one Postgres statement; the listing, in the dry run too,
  prints how many. The index's state is in Postgres and its partitions in ClickHouse, so a
  restore of one leaves the other out of step; searches scan until each index is built
  again ([the state table](../architecture/clickhouse.md#the-index-row-is-written-first)).
  The reset is written over a user erasure's `drop: pending` reset too, which a Postgres
  restore brings back when its point falls between the erasure's two resets: the build
  drops every partition of the namespace before it copies the chunks again, as that drop
  would. An open erasure's resumed drop still finds the user's namespaces by the user's
  rows in `loom.chunk_vectors`;
- under the Postgres authority, after a restore of either store, once every other step
  completed: rebuilds ClickHouse's conversation thread projection from the thread
  heads that show the titler's work, in a twin table it then exchanges in (the
  `thread_projection` step), so no row of a thread the restore lost or rewound is left. A
  rebuild after a failed erasure would copy a head it left. Until the copy of the thread
  rows into Postgres has ended, it leaves the table as it is and starts that copy again,
  which `loom migrate` or the next boot runs. Under `--allow-live` it does not rebuild and
  exits 1, naming the step: run it again with every server and worker stopped;
- under the Postgres authority, after that rebuild, last: brings the conversation message
  heads and their projection together (the `conversation_states` step); when a step before
  it failed, it prints that the states were not reconciled. After a Postgres restore
  it writes back into the heads each message's newer projection version from the point less
  the margin, deletes a restored head whose message's latest version is a tombstone nobody
  claimed or released (the projection is its only copy), and sends every head the projection
  lacks. The projection says whether a version holds a release but not whose, so a version
  that holds one keeps the head's release or takes one that names no user. After a
  ClickHouse restore it takes back each compaction whose summary the restore lost, so its
  turns read live as in ClickHouse-only. In each namespace where a publication landed since
  the point less the margin (Postgres `conversation_marks`), for each summary it kept, it
  tombstones again every turn the summary names that holds no tombstone and no head, since a
  tombstone can land long after its compaction. Then it sends every head again and runs each
  removing unsave after the point again, up to the `ts` the release recorded.

A dataset's rows are in ClickHouse alone, and only an ingest builds them: after a
ClickHouse restore, a dataset whose rows were written after the point (a publish, or an
approval that retyped a column) reads with rows missing, since its catalog row, in
Postgres, names them. `loom reconcile` names, in its dry run too, each source with a
catalog row written after the point, to upload and ingest again; that includes a row
an approval or a metadata edit wrote over rows that survived.

Knowledge ingestion jobs need no step of their own: a job's status, cancel and run read
Postgres's row, and an open job's next save projects it into ClickHouse again. The
projection of a job that ended after the restore point stays behind until the job
expires: `knowledge.inspect`, which reads ClickHouse, shows it at its restored state or
not at all, and its `ingestions.projection` line counts it.

A replay that did not finish leaves its ClickHouse row `failed` with "replay after a
restore pending"; run `loom reconcile` again until it exits 0 before starting the
deployment, and before rolling back to a build that predates the reconcile, whose
recovery worker would resume that row with a census.

It refuses before writing anything when the point is later than now, when a worker reported
a pass within two workers-lease terms (`LOOM_SUPERVISOR_LEASE_TTL_S`, a minute by default;
`--allow-live` runs anyway, and after a Postgres restore it then empties `loom.leases` under
live processes, so a second process can take the workers election and run the workers beside
its holder until the holder's next renewal finds no row), with `--allow-live` after a
ClickHouse restore (the republication holds no lease an erasure waits on) or on a cell, when
the point is older than `LOOM_ERASURE_LEDGER_DAYS` (ClickHouse's ledger reads keep 89 days),
when a source worker row cannot be verified or read
([above](#connected-account-authority-after-a-restore)), after a Postgres restore when
Postgres holds a write committed after an erasure it would run again completed, in that
erasure's scope, or its journal dropped a memory write of that scope committed then
([after a Postgres failover](#after-a-postgres-failover)), and for
`--restored both`: erasures and redactions made after both restore points are in neither
store, and must be issued again from the audit export. Both ledgers keep an erasure by when
it was requested, so a point within the longest an erasure runs of that edge can miss one
requested before the edge and completed after the point: keep backups younger than the
ledger's days by that much. It reads the code repository registry before it writes, and
refuses when that read fails. Every step it runs is idempotent, so a reconcile cut off, or
one that exits 1, is run again whole before the deployment starts; the knowledge deliveries
it held are listed as parked by `GET /v1/health?include=postgres` until a run completes.

### Republication

After a ClickHouse restore, once the erasures ran again (a row republished before one ran
would be deleted with it), `loom reconcile --apply` republishes memory from the Postgres
journal in bulk:

1. One `COPY` streams the journal's rows a restored copy may lack into the scratch table
   `loom.restore_backlog`: those committed after the point less the margin and 15 minutes,
   and those delivered late after the point less the margin. A delivery more than 15 minutes
   after its commit stamps the journal row, and the partition worker carries a stamped row
   into the current hour while its stamp is within the journal's horizon. A row whose
   delivery is parked owing its memory row is left out: ClickHouse refused it before the
   restore too, and `loom deliveries release` sends it once what refused it is fixed.
2. `INSERT ... SELECT` statements of up to 100 partitions each publish them: the memory rows
   (`loom.memory_versions` follows through its view); for each head that serves a search
   document ClickHouse lacks at the head's version, the document it holds of the head's
   content copied with the head's status, tags and other mirrored columns, or else a stub
   without a vector; and each revision's audit row ClickHouse lacks, its verifier window
   queued again first, since a republished row keeps the time of its first commit
   ([verifier](../features/observability/audit.md#the-verifier-worker)). Those of the search
   documents, and the retirements of step 3, run per batch of namespaces of up to a million
   rows. The embedding worker embeds the stubs once the deployment starts, so search can
   miss a republished memory until it has. With the conflict resolver on, each stub of the
   window owes it a judgement, as a delivery's does.
3. Each head that serves no search document (deleted, redacted, of high sensitivity or of a
   type search leaves out) has the vectors ClickHouse holds below it retired, and a deleted
   requirement, hypothesis, experiment or decision its record.

When the journal may lack part of that window, every head Postgres holds is republished too,
in the same way, a deleted one included; its stubs owe the conflict resolver nothing. Each
namespace's floor (`loom.memory_journal_floor.through_at`) holds the latest time a dropped
partition may have held a commit or a late delivery of, or the upgrade's time for a floor
the journal started with: the window is covered when it starts at or after the latest of
them. The dry run says which it does.

The run drops the table when it starts and when it ends, and each of its statements has six
hours. A run cut off leaves the table with the rows it copied, which `loom doctor` reports
until the next run, or the next server's boot, drops it; no erasure step reaches it, since
it holds memory content only while no erasure runs.

### After a Postgres failover

A failover promotes a standby. It keeps every write Loom answered only when three things
held: the synchronous requirement stayed in place through it, the promoted standby held
every acknowledged commit, and a standby, not the primary alone, acknowledged each commit.
Only the service's or the HA manager's own record shows that for the whole window:
`LoomSyncStandbysDropped` ([alerts](alerts.md#loomsyncstandbysdropped)) is sampled once an
export period and misses a shorter drop. Unless the service or the HA manager confirms all
three for this failover, treat it as a restore of Postgres to the promoted node's last
replayed commit:

1. Stop every server and worker of the deployment. Loom's `LOOM_PG_DSN` follows the
   manager's primary endpoint, so the deployment commits on the promoted node from the
   promotion until this stop. The stop also ends the publication lanes, which would
   otherwise keep publishing revisions whose erasure the failover lost.
2. On the promoted node, before anything restarts it, read the time of the last commit it
   replayed, `SELECT pg_last_xact_replay_timestamp()`, which the promotion leaves as it was:
   that is the restore point. If it reads NULL, use the time of the last backup: an earlier
   point only runs more again.
3. Run `loom reconcile --restored postgres --point <that time>`, which names each erasure it
   would run again with its scope, then the same with `--apply`. `loom reconcile` refuses
   while a worker reported a pass within two workers-lease terms.
4. Start the deployment.

The promoted node keeps what the deployment committed on it between the promotion and the
stop. The reconcile refuses when one of those writes is in the scope of an erasure it would
run again and was committed after that erasure completed: running the erasure again would
delete the write, which no writer asked for. The refusal names each such erasure. Then
restore Postgres to the restore point from a backup instead ([restoring one
store](#restoring-one-store)) and run the reconcile on that copy: what was written after the
point is lost, as after any restore. The count dates a memory revision by its oldest row in
`loom.memory_journal` or `loom.memory_revisions`. A revision committed before the erasure
that the journal copied after it (a drop's carry-forward, a late delivery's among them)
keeps only that copy, dated then, once the partition of its commit hour has dropped, so it
counts. Its `payload->'audit'->>'ts'`, the time it was written, tells it apart: check the
counted rows before you restore. A revision `loom authority migrate` copied from ClickHouse
has no `ts` (its `audit` in `loom.memory_revisions` is `{"migrated": true}`) and is never
such a copy: its `committed_at` is its version's time, when it was written. The journal is
the only dated record of a memory write, and its partitions drop past the
[horizon](#the-postgres-journal-and-a-clickhouse-restore). Once it dropped a row of an
erasure's scope dated after the erasure, of any namespace of the org for a user's erasure,
those writes cannot be counted: the refusal names the erasure with
`writes the journal dropped`. After a failover the deployment ran on for longer than the
horizon, expect to restore from a backup. A source worker approval keeps no write time, so
the reconcile sees one given on the promoted node only through the worker's enrolment that
followed it, and an erasure run again can delete every approval of its namespaces. Before
`--apply`, list on the promoted node the `loom.mcp_worker_approvals` rows (`org`,
`namespace`, `worker_id`) of the namespaces of each `namespace` or `namespace_list` erasure
the dry run names; after the reconcile, approve again those that should stay.

ClickHouse may hold rows of answered commits that Postgres lost. The reconcile removes none
of them, and an erasure still reaches them, since its ClickHouse deletes select by user or
by id. The deployment serves nothing from step 1 to step 4. With an asynchronous standby
(`LOOM_PG_DURABILITY=local`) every failover takes these steps.

## What is and is not recoverable

| Situation                                                | Recoverable?                     | How                                                                                                                                                                                      |
| -------------------------------------------------------- | -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A memory tombstoned by `memory.delete` or `memory.clear` | no, while the refusal remains    | `memory.restore`, `namespace.restore` and a reimport of the value stay refused. A backup from before the delete restores the value ([below](#a-backup-from-before-a-delete))             |
| A memory overwritten by a later version                  | yes                              | `memory.history` shows the versions; `namespace.rollback` reinstates one                                                                                                                 |
| An erasure, or an erased bench namespace                 | no, while the ledger row remains | the erasure deleted the stored content; the refusal blocks `memory.restore` and `namespace.restore`. A backup from before it is [below](#a-backup-from-before-a-delete)                  |
| A newer build's schema, after rolling back the image     | not needed                       | migrations are additive; the previous build reads the newer schema ([upgrades](./upgrades.md#rollback))                                                                                  |
| An earlier schema                                        | from a backup                    | there are no down-migrations; restore a backup taken before the upgrade                                                                                                                  |
| A single-node ClickHouse OSS server's disk               | from a backup                    | no replication and no point-in-time recovery: the node is durable only to its own disk                                                                                                   |
| Code index tables                                        | rebuildable                      | `loom code backfill` re-derives them from the git mirror ([code index operations](./code-index-operations.md#first-index))                                                               |
| Document parse records and anchors                       | rebuildable                      | the `code_doc_anchors_reconcile` worker parses every document again whose record is missing or behind its text                                                                           |
| Marks of document sections whose code changed            | from a backup                    | `loom.document_open_marks`, `document_marks` and `document_mark_events` record what code did while nobody looked and who handled it; a re-parse raises no mark, so nothing rebuilds them |
| The documents a page was built from                      | from a backup                    | `loom.document_links` records each page's sources and the revisions it used, which no text holds; `document_link_targets` comes back with it                                             |
| Rows removed by an opt-in retention TTL                  | no                               | TTL deletes are final; only a backup taken before them                                                                                                                                   |
| An org `org.delete` deleted, on a cell                   | no                               | the router keeps its name retired, and `loom reconcile` erases again the rows a restore brought back ([cells](../architecture/cells.md#restoring-a-cell))                                |
| An org `org.delete` deleted, with no router              | from a backup                    | a restore from before the deletion rewinds the org's directory row with its rows; delete it again                                                                                        |

On a single self-managed OSS node, schedule `BACKUP DATABASE` (or `clickhouse-backup`)
to storage off the host, after [folding patch parts](#patch-parts-and-a-native-backup)
under the Postgres authority. ClickHouse Cloud replicates and backs up the service itself, so
the portable dump there is for moving data, not for durability.

## A backup from before a delete

`memory.delete` and `memory.clear` write the refusal into the same store as the
tombstone. While that refusal is present, `memory.restore`, `namespace.restore`,
`memory.set`, `memory.bulk_set` and `memory.import` refuse the value. A backup taken
before the delete holds the value and holds no refusal for it, so restoring that store
brings the value back as of the backup.

Under the Postgres authority the refusal and the tombstone revision are in Postgres. A
ClickHouse restore leaves both in Postgres. `loom reconcile`
([restoring one store](#restoring-one-store)) publishes that tombstone into the restored
ClickHouse again. A Postgres restore to before the delete holds neither that revision
nor its refusal. `loom reconcile` runs again the erasures and redactions the other
store records, and a point deletion is not among them: issue the delete again.

On Loom Lite, issue the removal again in [step 4 of restoring Lite](#restoring-lite).

On a ClickHouse-only server, issue deletes, refusals and erasures again by hand, the
same way as that step
([connected-account authority after a restore](#connected-account-authority-after-a-restore)).

An erasure's ledger row and its refusal sit in the stores the erasure wrote. Under the
Postgres authority `loom reconcile` runs again an erasure the other store records as
completed after the point, and after a Postgres restore copies its refusals back from
ClickHouse first. On a ClickHouse-only server and on Lite, a backup from before the erasure
brings the scope back until `erasure.request` is sent again with the same scope.

## The Postgres journal and a ClickHouse restore

Under the Postgres authority, the journal (`loom.memory_journal`) holds each revision for
at least the horizon below after its commit, and every revision that still owes ClickHouse
a delivery
([the journal](../architecture/storage-authority.md#the-journal-and-the-vector-stage)).
A delivery more than 15 minutes after its commit, after a ClickHouse outage for one, stamps
its revision's journal row, and the partition worker carries a stamped row forward while the
stamp is within the horizon, so the horizon of that revision counts from its delivery.
After a ClickHouse restore, the versions committed since the backup are in the journal
and not in the restored `memory_versions`, and `loom reconcile` publishes them again from
the journal. The journal's partition worker stops with the deployment at step 1 of
[restoring one store](#restoring-one-store), so choose a backup that started less than the
horizon minus 60 minutes before that stop. Older history is in ClickHouse alone.

**The horizon.** Set `LOOM_CH_BACKUP_INTERVAL_MINUTES` to how often a ClickHouse backup
starts. The journal keeps a revision for the horizon after its commit, or after its
delivery when that came more than 15 minutes later. The horizon is
`LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES`:

- At 0 (the default), it is twice the interval plus 60. A restore can then fall back one
  backup when the newest one failed, if the one before started on schedule.
- It is never under the interval plus 60, nor under the insert bound plus 60. A value set
  lower is raised to the larger of the two.
- A value from the interval plus 60 to just under twice the interval plus 60 covers the
  newest backup only, if it started on schedule.

Both settings are LIVE. A change takes effect at the partition worker's first pass after the
process re-reads the overrides (every `LOOM_RUNTIME_OVERRIDES_REFRESH_SECONDS`). A
ClickHouse that keeps only its newest backup (ClickHouse Cloud's default) has no backup left
to restore from when that one fails.

**Why the margin.** The 60 minutes cover what the horizon and a backup's start time do not
show:

- up to 15 minutes from a revision's commit to its delivery, since a delivery within 15
  minutes leaves no stamp;
- the replica a backup reads lagging the replica that took the insert;
- clock skew between Postgres and the backup host.

A backup that started less than the horizon minus 60 minutes before the deployment stopped
holds every revision the journal no longer holds while lag and skew together stay under 45
minutes. A backup that started late shows it in its own start time: at the smallest horizon
the newest backup passes when it started on schedule, and a late one may not. If the horizon
was lowered, use the smallest horizon that was in force at any time in the last horizon.
`BACKUP ... ON CLUSTER` takes every shard at once. With a per-node tool, count a backup's
start as its earliest node's start.

When the deployment starts again at step 5 of [restoring one store](#restoring-one-store),
check `LOOM_CH_BACKUP_INTERVAL_MINUTES` and `LOOM_PG_PAYLOAD_RESTORE_HORIZON_MINUTES`
against the backup schedule: the restore brought back their overrides from the backup's
time, so re-apply any changed since. A restore from an older backup loses the versions
committed between the backup and the oldest revision the journal still holds.

## The rollback colour

In a [zero-downtime pair](./deployment.md#zero-downtime-pair), `redeploy.sh` stops the
previous colour's containers (`loom-<colour>`, `loom-<colour>-workers`) instead of
removing them, and tags the previous image `loom:prev`. `./redeploy.sh --rollback`
starts them, health-checks them and swaps the proxy back. If the previous colour's
container is gone, the rollback refuses ("the previous build is gone"); redeploy a
known-good commit instead.

> **Warning.** Never run `docker container prune` or `docker system prune` on a host
> that runs the pair: it removes the stopped rollback colour. Free disk with
> `docker builder prune` and `docker image prune`. Never name a throwaway container
> `loom-blue` or `loom-green`: removing it by name removes a colour.

After a rollback, the rolled-forward colour's web container keeps running until you stop
it (`docker stop -t 75 loom-<colour>`, as the rollback prints). Its workers container was
already stopped before the swap, so the workers lease is with the rolled-back colour; only
when that colour has no workers container does the rolled-forward one keep running them.

## Moving a deployment

A new Loom process pointed at the same ClickHouse (and Postgres, under
`LOOM_STORAGE_AUTHORITY=postgres`), or at a moved or restored one, gets back every
feature. To land some orgs in another deployment that keeps serving its own, see
[moving orgs into another deployment](consolidation.md). Under the Postgres authority,
stop the source before copying either store; restoring one store from a backup taken at
another time is a [one-store restore](#restoring-one-store). Carry these:

- ClickHouse: the same service, a copy with its Keeper state, or a `dev/backup_loom.py`
  dump restored into a ClickHouse that `loom migrate` prepared;
- Postgres, under `LOOM_STORAGE_AUTHORITY=postgres`: the same service, or a copy;
- the env config (`.env` or the container environment);
- `LOOM_JWT_SECRET`. Without it no token verifies, and the stored credentials and
  signing keys do not open;
- while any catalog row names an object in it, `LOOM_DOCUMENT_S3_BUCKET` under the same
  name and prefix: the same bucket reached from the new host, or a bucket of that name on
  another endpoint (`LOOM_DOCUMENT_S3_ENDPOINT_URL` is not part of a row's location).
  Every row names its bucket, and Loom has no tool to rewrite it: a copy under another
  name leaves every download and erasure pointed at the old one.

Everything else comes back from the stores: from ClickHouse, document originals stored in
it, runtime overrides and revocations; the supervisor lease, signing keys, sign-in
attempt counts and graph-walk invalidation marks from ClickHouse, or from Postgres under
the Postgres authority. Git mirrors re-clone from their recorded remotes on the next ingest
pass, or on the first history read on the new host.

Bounded exceptions:

- The events stream (budget violations) is drained on `SIGTERM`. A `SIGKILL` or OOM loses
  at most one flush interval of that telemetry, never audit or memory rows.
- Provider reconfiguration waits on a process until guarded retirement or exact
  physical-death proof with settled queries. On its trusted host, run
  `loom participant retire --participant <id>`. Pod deletion and heartbeat expiry
  are insufficient. If its identity is unknown, keep the row until the
  [physically quiescent lifecycle recovery](../architecture/cells.md#participant-lifecycle-baseline).
- Rate-limit bucket fill is per host. It refills in seconds, so a new host starts with
  full buckets.

## Loom Lite

Loom Lite keeps everything in one data directory (`--path`, else `LOOM_CHDB_PATH`, else
`~/.loom/lite`): the engine's tables with its Keeper's log and snapshots, the document
originals while `LOOM_DOCUMENT_OBJECT_STORE` keeps its default, and `loom.key`, the root
secret that signs Lite's tokens and seals the provider keys saved in the dashboard. A
backup is a copy of the whole directory taken with Lite stopped: the tables alone lose
the Keeper's rows, and a directory without its key opens none of the saved keys.

The settings Lite starts with belong to the backup when they live outside the directory:
the settings file it reads (`<dir>/loom.env`, or the file `LOOM_ENV_FILE` names in its
place) and the `LOOM_*` variables of the shell or application that starts it. A set
`LOOM_JWT_SECRET` is the root secret, and Lite then writes no `loom.key`. A restore
needs the embedding model and width of the stored vectors, the document store that holds
the originals and the root secret that sealed the keys. With
`LOOM_DOCUMENT_OBJECT_STORE=s3`, the bucket belongs to the backup as on a server. The
local embedding model in `~/.loom/models` does not: a start fetches it again.

### Backing up Lite

1. Press Ctrl-C in the terminal that runs `loom lite`. If an application started Lite
   with `loom.lite.start`, send SIGTERM to the `pid` in `<dir>/lite.json` on Linux or
   macOS. On Windows create an empty `lite.stop` beside `lite.json`. For the default
   directory, run `New-Item -ItemType File "$HOME/.loom/lite/lite.stop"` in PowerShell.
   Wait for `lite.json` to disappear. Lite removes it after the server and extractor exit.
2. Check that no process holds the directory. On Linux and macOS, `lsof +D ~/.loom/lite`
   prints nothing. On Windows search for the directory path under Associated Handles
   in the CPU tab of Resource Monitor. The
   engine keeps its files open while it runs, so this also finds a server still
   starting, which has no `lite.json` yet, and one that a killed `loom lite` left
   running. Stop any process it lists and check again. `loom lite --path <dir>` is not
   that check: it waits for a start in progress, and on a free directory it starts Lite,
   which writes to it.
3. Copy the whole directory and its settings to private storage off the machine.
   Preserve links to the table directories under `store/`. On Linux and macOS use

   ```bash
   cp -a ~/.loom/lite ~/loom-lite-backup-$(date +%F)
   ```

   On Windows, prepare an empty destination that only your account, administrators
   and the system can access. Copy the links themselves with
   [Robocopy](https://learn.microsoft.com/en-us/windows-server/administration/windows-commands/robocopy).
   In PowerShell, with `$backup` set to that directory, run

   ```powershell
   robocopy "$HOME/.loom/lite" $backup /E /SL /SJ /R:1 /W:1
   if ($LASTEXITCODE -ne 1) { throw "Check the backup before using it" }
   ```

   `lite.json`, `lite.lock`, the logs and `tmp/` may come along: a start ignores a
   `lite.json` that names no running server and empties `tmp/`. `var/code_repos` is a
   cache of the remotes the tables record, as on a server, and may be left out.

A directory copy is Lite's whole-state backup; the ClickHouse methods
[above](#choosing-a-backup) need a server. `namespace.snapshot` copies one namespace
through the API, and `loom instance export` and `import`, run with Lite stopped, move
its orgs into a server or another Lite ([moving orgs](consolidation.md)).

### Restoring Lite

A copy holds the state of its time. Restored, it brings back what was deleted, erased,
refused or revoked after it was taken, and the connections and crawl sources an owner
removed since. The restore ends both before any client reaches it:

1. While the current directory still starts, record what to issue again. For each org it
   holds (the sign-up org, `LOOM_SELF_SIGNUP_ORG`, `dev` by default, and any org an
   import brought in), list its namespaces (`namespace.list`, every page) and read in
   each the refusals (`blacklist.list`) and the grants (`grants.list`, every page); then
   read the org's erasures (`erasure.list`) and its audit since the backup (`audit.list`
   with `since`, every page). Read as the caller that sees the whole org: with sign-in
   off, any caller; with it on, an org admin whose namespace claim is `*`. Another
   member sees only its own namespaces. A restricted namespace is listed to an org
   admin only when the token names it and its subject holds a direct grant there, so a
   token whose claim is `*` lists none: its own admin reads it by name. The audit names
   the memories and documents an op removed, but it keeps a refusal's pattern and an
   erasure's scope value only as digests, and its rows are written best effort, so the
   values come from the current state and from the writer's own record of what it
   removed; the audit is a cross-check. When the current directory is lost, the writer's
   record is all there is.
2. Stop Lite and check that no process holds the directory, as for a backup. With sign-in
   on, record the token revocations, the signing keys and the bots too:
   `loom revoke-token --list --json` prints every unexpired revocation,
   `loom signing-key list` every key with its `retired_at` and `loom bot list` every bot,
   active or disabled, run on the directory with the settings file Lite reads (a
   `LOOM_ENV_FILE` you set in place of `loom.env`); none needs the root secret. The `loom`
   command comes with Lite, and uvx runs it as
   `uvx --python 3.13 --from clickhouse-loom-lite loom`:

   ```bash
   export LOOM_STORAGE=chdb LOOM_CHDB_PATH=~/.loom/lite LOOM_ENV_FILE=~/.loom/lite/loom.env
   loom revoke-token --list --json
   loom signing-key list
   loom bot list
   ```

   Move the directory aside. On Linux and macOS, copy the backup to its path with
   `cp -a`. On Windows create a private destination with access limited to your account,
   administrators and the system. Use the same Robocopy command with the backup as
   the source and the empty directory as the destination. Include the key and
   coordination directory. Put the settings back.

3. With Lite still stopped, run the restore cleanup, then the same with `--apply`. The
   `loom lite` command takes the same flags:

   ```bash
   clickhouse-loom-lite --path ~/.loom/lite --restore-cleanup
   clickhouse-loom-lite --path ~/.loom/lite --restore-cleanup --apply
   ```

   It migrates the copy to this release first, dry run included, as a start would, then runs
   [the ClickHouse-only cleanup](#connected-account-authority-after-a-restore) under
   Lite's settings and `loom.key`: the connections and crawl sources that came back stop
   working, and their owners connect and register them again. It refuses while another
   `loom lite` holds the directory, and on a directory with no `loom.key` when no
   `LOOM_JWT_SECRET` is set. Just after a stop it refuses while a worker's last pass is
   within two lease terms (a minute by default): run it again. A directory whose worker
   sources are all assigned to a worker subject is cleaned up, and those sources are left
   as restored. A directory with a source worker row that names an owner is refused and
   no rerun clears it, as on a server, so this procedure cannot restore it. A copy taken
   while a model change was pending refuses the migration
   on a later release: restore it with the release it was taken on, settle the change in
   Admin › Models, then upgrade. A Lite that turned mirrored sources on follows the [mirror restore
   procedure](../architecture/document-sources.md#rolling-upgrades) before serving.

   Then, with sign-in on, issue again under the same settings each revocation step 2
   recorded whose `revoked_at` is later than the backup (the list also holds the rows
   the copy has), each by its `kind` ([revoke and
   rotate](../guides/tokens-and-grants.md#revoke-and-rotate)):

   - `revocation`: `loom revoke-token` with its jti or subject, its `issued_before` when
     it has one, and its `expires_at` unless that reads 2105-12-31, the date of a
     revocation for good, which takes no `--expires-at`.
   - `cutoff`: written by a bot disable or replace, an SSO adopt, or an admin revoke up to
     an instant, as its `reason` says. Never issue it with `loom revoke-token`, which writes
     the subject's own row and would replace it. The copy holds each bot as it was at the
     backup: compare its `loom bot list` with the one step 2 recorded. For a `sa:<name>` row
     with reason `bot disabled`, run `loom bot disable --name <name>` when the copy holds
     that bot; a bot it does not hold needs no disable. With reason `bot replaced`, run
     again, from your own record, the exact `loom bot create` command that last saved the
     bot, with `--replace` added when it had none, every flag included, and
     `--public-key <its public key PEM file>` in place of `--generate-key`
     (`openssl pkey -in <its private key> -pubout` prints that key). A flag left out takes
     its default, and without the replace the key or trust it replaced proves again. Each
     writes its own cutoff. A bot active in the recorded list that the copy does not hold
     was created after the backup: register it again the same way, with the last command
     that created or replaced it. A platform admin sends every other cutoff again in the
     next step.
   - `scim`: a SCIM deactivation. The identity provider's SCIM connection points at the live
     URL, so until the copy serves there it holds the user active. A platform admin ends the
     user's tokens in the next step; once the copy serves on its URL, an admin pushes that
     user from the identity provider again, or reactivates and then deactivates the user
     there, so the provider sends the deactivation again and the copy holds the `scim` row.
   - `org_admin`: an org admin removal, issued again in the next step.

   Then, for each key the copy holds whose `retired_at` is later than the backup,
   `default` included, run `loom signing-key retire <kid>`, or every token it signed
   verifies again. It needs the root secret: when the settings set no `LOOM_JWT_SECRET`,
   pass `LOOM_JWT_SECRET="$(cat ~/.loom/lite/loom.key)"`. A retire that would leave the
   copy no key to sign with is refused: `loom signing-key rotate` first, and retire once
   the new key signs (after `--activate-in`, five minutes by default). A key rotated in
   after the backup is not in the copy: the tokens it signed stop verifying, and their
   holders get new ones.

4. Start the copy with its workers off, on a port no client is configured for, and issue
   again every delete, erasure, refusal and grant revocation recorded in step 1: the same
   delete, an `erasure.request` with the same scope, a `blacklist.add` with the same
   pattern, a `grants.revoke`. A platform admin, a handle in `LOOM_PLATFORM_ADMINS` or a
   token from `loom mint-token --platform-admin` ([platform
   admins](sso.md#platform-admins)), sends each other `cutoff` row of step 2 again with
   `POST /v1/admin/revoke_subject`, its subject, `org` an org the subject signs in to, and
   `issued_before` six seconds before the recorded one: the route adds six seconds for clock
   skew, so this writes the recorded cutoff beside the subject's own row. For each `scim`
   row it sends the same route with its subject, `org` an org the user signs in to, and
   `issued_before` set to now, which ends every token the user holds on a cutoff that a
   later SCIM reactivation does not lift. For each `org_admin` row it reads the org's
   `version` with `org.get`, then calls `org.update` with that `version` and the same
   `remove_org_admin`.

   ```bash
   LOOM_BACKGROUND_WORKERS=off clickhouse-loom-lite --path ~/.loom/lite --port 7799
   ```

   With the workers off, none acts on a restored row before its removal is issued again
   (a scheduled copy rule would copy a memory deleted after the backup); an erasure runs
   within its request. Keep stopped any application that starts Lite with
   `loom.lite.start` on this directory: it returns the server `lite.json` names,
   whatever its port. Run the release that wrote the backup or a newer one, which
   migrates the copy; with no down-migrations, the directory keeps the newer schema. The
   refusal and erasure rows of the [table above](#what-is-and-is-not-recoverable) hold
   for a restored copy only once its removals are issued again.

5. Stop it as for a backup, and start Lite as usual.

Loom never reaches a copy outside its directory: an erasure's
[receipt](../features/memory/retention-and-erasure.md#the-receipt) does not cover
backups, so a copy keeps what was later erased until it is deleted.

## Related

- [Upgrades](./upgrades.md): the rollback procedure and the additive-migration rule
- [Maintenance](./maintenance.md#erasure): erasure sagas and their recovery
- [History and provenance](../features/memory/history-and-provenance.md): what
  `memory.history` returns
- [Failure and recovery](../architecture/failure-and-recovery.md): how the system
  behaves when a component fails
